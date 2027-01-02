/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.trino.server.ha;

import com.google.common.collect.ImmutableMap;
import com.google.errorprone.annotations.ThreadSafe;
import com.google.inject.Inject;
import io.airlift.log.Logger;
import io.trino.dispatcher.DispatchManager;
import io.trino.execution.QueryIdGenerator;
import io.trino.node.Cohort;
import io.trino.node.InternalNodeManager;
import io.trino.node.PeerCoordinator;
import io.trino.server.ha.CohortInfo.CohortState;
import io.trino.server.ha.CohortTraffic.CohortShare;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ScheduledExecutorService;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.trino.node.NodeState.GONE;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static java.util.concurrent.TimeUnit.SECONDS;

/**
 * Shows the cohorts of the cluster, and keeps the overrides of the operator the same on all coordinators.
 * The overrides are only in memory. A coordinator that starts gets them from the others.
 */
@ThreadSafe
public class CohortManager
{
    private static final Logger log = Logger.get(CohortManager.class);

    private final CohortTraffic traffic;
    private final PeerCoordinatorClient peers;
    private final InternalNodeManager nodeManager;
    private final DispatchManager dispatchManager;
    private final Cohort localCohort;
    private final String localCoordinatorId;
    private final ScheduledExecutorService executor = newSingleThreadScheduledExecutor(daemonThreadsNamed("cohort-overrides-%s"));

    @Inject
    public CohortManager(
            CohortTraffic traffic,
            PeerCoordinatorClient peers,
            InternalNodeManager nodeManager,
            DispatchManager dispatchManager,
            Cohort localCohort,
            QueryIdGenerator queryIdGenerator)
    {
        this.traffic = requireNonNull(traffic, "traffic is null");
        this.peers = requireNonNull(peers, "peers is null");
        this.nodeManager = requireNonNull(nodeManager, "nodeManager is null");
        this.dispatchManager = requireNonNull(dispatchManager, "dispatchManager is null");
        this.localCohort = requireNonNull(localCohort, "localCohort is null");
        this.localCoordinatorId = queryIdGenerator.getCoordinatorId();
    }

    @PostConstruct
    public void start()
    {
        executor.scheduleWithFixedDelay(() -> {
            try {
                refreshOverrides();
            }
            catch (Exception e) {
                log.error(e, "Error reading the cohort overrides of the other coordinators");
            }
        }, 1, 1, SECONDS);
    }

    @PreDestroy
    public void stop()
    {
        executor.shutdownNow();
    }

    private void refreshOverrides()
    {
        traffic.forgetAbsentCohorts();
        // also heals an update that did not reach all coordinators
        Map<String, CoordinatorStatus> statuses = getStatuses();
        statuses.values().forEach(status -> traffic.updateOverrides(status.cohortOverrides()));
        traffic.updateConfirmedDrains(traffic.getShares().stream()
                .map(CohortShare::cohort)
                .filter(cohort -> isDrainKnownByCohort(cohort, statuses))
                .map(Cohort::id)
                .collect(toImmutableSet()));
    }

    private Map<String, CoordinatorStatus> getStatuses()
    {
        Map<String, CoordinatorStatus> statuses = new HashMap<>();
        statuses.put(localCoordinatorId, getLocalStatus());
        peers.getStatuses().forEach((peer, status) -> statuses.put(peer.coordinatorId(), status));
        return statuses;
    }

    public CoordinatorStatus getLocalStatus()
    {
        return new CoordinatorStatus(dispatchManager.getActiveQueryCount(), traffic.getOverrides());
    }

    void updateOverrides(Map<String, CohortOverride> overrides)
    {
        traffic.updateOverrides(overrides);
    }

    /**
     * Returns the cohorts, including the ones that only have nodes that are not active.
     */
    public List<CohortInfo> getCohorts()
    {
        Map<String, CoordinatorStatus> statuses = getStatuses();
        return traffic.getShares().stream()
                .map(share -> createCohortInfo(share, statuses))
                .collect(toImmutableList());
    }

    /**
     * Replaces the override of a cohort on all coordinators that can be reached. The others get it later.
     * Returns empty when the cluster has no such cohort.
     */
    public Optional<CohortInfo> setOverride(String cohortId, Optional<Integer> weight, boolean draining)
    {
        if (traffic.getShares().stream().noneMatch(share -> share.cohort().id().equals(cohortId))) {
            return Optional.empty();
        }
        CohortOverride override = traffic.setOverride(cohortId, weight, draining);
        peers.sendOverrides(ImmutableMap.of(cohortId, override));
        log.info("Cohort %s was set to weight %s, draining: %s", cohortId, weight.map(Object::toString).orElse("automatic"), draining);
        return getCohorts().stream()
                .filter(cohort -> cohort.id().equals(cohortId))
                .findFirst();
    }

    private CohortInfo createCohortInfo(CohortShare share, Map<String, CoordinatorStatus> statuses)
    {
        Cohort cohort = share.cohort();
        Optional<Long> activeQueries = countActiveQueries(cohort, statuses);
        return new CohortInfo(
                cohort.id(),
                cohort.version().version(),
                cohort.label(),
                share.coordinators().size(),
                share.workers(),
                activeQueries,
                share.override().flatMap(CohortOverride::weight),
                share.effectiveWeight(),
                getState(share, activeQueries, statuses));
    }

    private Optional<Long> countActiveQueries(Cohort cohort, Map<String, CoordinatorStatus> statuses)
    {
        long activeQueries = 0;
        if (cohort.equals(localCohort)) {
            activeQueries += statuses.get(localCoordinatorId).activeQueries();
        }
        for (PeerCoordinator peer : nodeManager.getPeerCoordinators()) {
            if (!peer.cohort().equals(cohort) || peer.state() == GONE) {
                continue;
            }
            CoordinatorStatus status = statuses.get(peer.coordinatorId());
            if (status == null) {
                // an operator must not take the cohort for idle
                return Optional.empty();
            }
            activeQueries += status.activeQueries();
        }
        return Optional.of(activeQueries);
    }

    /**
     * Returns whether all coordinators of the cohort know that it drains. Until then, they still take queries.
     */
    private boolean isDrainKnownByCohort(Cohort cohort, Map<String, CoordinatorStatus> statuses)
    {
        CohortOverride override = traffic.getOverrides().get(cohort.id());
        if (override == null || !override.draining()) {
            return false;
        }
        return nodeManager.getPeerCoordinators().stream()
                .filter(peer -> peer.cohort().equals(cohort) && peer.state() != GONE)
                .map(peer -> Optional.ofNullable(statuses.get(peer.coordinatorId())))
                .allMatch(status -> status
                        .flatMap(known -> Optional.ofNullable(known.cohortOverrides().get(cohort.id())))
                        .filter(CohortOverride::draining)
                        .isPresent());
    }

    private CohortState getState(CohortShare share, Optional<Long> activeQueries, Map<String, CoordinatorStatus> statuses)
    {
        if (share.override().filter(CohortOverride::draining).isPresent()) {
            if (activeQueries.equals(Optional.of(0L)) &&
                    traffic.isDrainSettled(share.cohort().id()) &&
                    isDrainKnownByCohort(share.cohort(), statuses)) {
                return CohortState.DRAINED;
            }
            return CohortState.DRAINING;
        }
        if (share.coordinators().isEmpty() || share.workers() == 0) {
            return CohortState.UNAVAILABLE;
        }
        return CohortState.ACTIVE;
    }
}
