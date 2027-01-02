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

import com.google.common.base.Ticker;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.errorprone.annotations.ThreadSafe;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import com.google.inject.Inject;
import io.airlift.log.Logger;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.trino.execution.QueryIdGenerator;
import io.trino.execution.QueryState;
import io.trino.execution.StateMachine.StateChangeListener;
import io.trino.execution.resourcegroups.InternalResourceGroupManager;
import io.trino.execution.resourcegroups.ResourceGroupQuery;
import io.trino.node.InternalNodeManager;
import io.trino.node.PeerCoordinator;
import io.trino.server.QueryStateInfo;
import io.trino.server.ha.AdmissionDecisions.Decision;
import io.trino.server.ha.AdmissionDecisions.QueryDecision;
import io.trino.server.ha.AdmissionReport.AdmissionRequest;
import io.trino.server.ha.AdmissionReport.ReportedQuery;
import io.trino.spi.QueryId;
import io.trino.spi.TrinoException;
import io.trino.spi.resourcegroups.ResourceGroupId;
import io.trino.spi.resourcegroups.SelectionContext;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongConsumer;
import java.util.function.Supplier;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.trino.execution.QueryState.FINISHED;
import static io.trino.node.NodeState.GONE;
import static io.trino.server.ha.AdmissionDecisions.Decision.REJECT;
import static io.trino.server.ha.AdmissionDecisions.Decision.RUN;
import static io.trino.server.ha.AdmissionDecisions.Decision.WAIT;
import static io.trino.server.ha.AdmissionReport.ReportedState.RUNNING;
import static io.trino.spi.StandardErrorCode.QUERY_REJECTED;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static java.util.stream.Collectors.toMap;

/**
 * Applies the resource groups of this coordinator to the queries of all coordinators that report to it.
 * Every coordinator runs one, but only the one of the owner receives reports.
 */
@ThreadSafe
public class ClusterAdmissionManager
        implements AdmissionOwner
{
    private static final Logger log = Logger.get(ClusterAdmissionManager.class);

    static final long MAX_DECISION_WAIT_MILLIS = 1_000;
    // Longer than a coordinator takes to notice that the owner changed
    private static final long HANDOVER_TIMEOUT_NANOS = SECONDS.toNanos(7);

    private final InternalResourceGroupManager<?> resourceGroupManager;
    private final String localCoordinatorId;
    private final Supplier<Set<PeerCoordinator>> peerCoordinators;
    private final LongConsumer clusterMemoryListener;
    private final long leaseNanos;
    private final Ticker ticker;
    private final ScheduledExecutorService executor = newSingleThreadScheduledExecutor(daemonThreadsNamed("admission-leases-%s"));

    // Lock order is this, then the root of a resource group, then a lease or a query
    @GuardedBy("this")
    private final Map<String, CoordinatorLease> leases = new HashMap<>();
    @GuardedBy("this")
    private final List<PeerQuery> unsubmittedQueries = new ArrayList<>();
    @GuardedBy("this")
    private long ownerSince;
    // shared by all leases, so that a coordinator whose lease expired notices the decisions of its next lease
    private final AtomicLong lastVersion = new AtomicLong();

    @SuppressWarnings("rawtypes")
    @Inject
    public ClusterAdmissionManager(
            InternalResourceGroupManager resourceGroupManager,
            QueryIdGenerator queryIdGenerator,
            InternalNodeManager nodeManager,
            CohortMemoryPools memoryPools,
            CoordinatorHighAvailabilityConfig config)
    {
        this(resourceGroupManager, queryIdGenerator.getCoordinatorId(), nodeManager::getPeerCoordinators, memoryPools::setBytesOfAllCohorts, config.getAdmissionLeaseDuration(), Ticker.systemTicker());
    }

    ClusterAdmissionManager(
            InternalResourceGroupManager<?> resourceGroupManager,
            String localCoordinatorId,
            Supplier<Set<PeerCoordinator>> peerCoordinators,
            LongConsumer clusterMemoryListener,
            Duration leaseDuration,
            Ticker ticker)
    {
        this.resourceGroupManager = requireNonNull(resourceGroupManager, "resourceGroupManager is null");
        this.localCoordinatorId = requireNonNull(localCoordinatorId, "localCoordinatorId is null");
        this.peerCoordinators = requireNonNull(peerCoordinators, "peerCoordinators is null");
        this.clusterMemoryListener = requireNonNull(clusterMemoryListener, "clusterMemoryListener is null");
        this.leaseNanos = leaseDuration.roundTo(NANOSECONDS);
        this.ticker = requireNonNull(ticker, "ticker is null");
    }

    @PostConstruct
    public void start()
    {
        executor.scheduleWithFixedDelay(() -> {
            try {
                checkLeases();
            }
            catch (Exception e) {
                log.error(e, "Error checking the admission leases");
            }
        }, 500, 500, MILLISECONDS);
    }

    @PreDestroy
    public void stop()
    {
        executor.shutdownNow();
    }

    @Override
    public AdmissionDecisions report(AdmissionReport report)
    {
        // A selector can take long, for example because it asks a database. A coordinator that did not wait for the
        // previous answer describes its queries again, and their groups must not be selected again.
        Set<QueryId> knownQueries = getKnownQueries(report.coordinatorId());
        Map<QueryId, GroupSelection<?>> selections = report.queries().stream()
                .filter(query -> query.request().isPresent() && query.state() != AdmissionReport.ReportedState.FINISHED)
                .filter(query -> !knownQueries.contains(query.queryId()))
                .collect(toImmutableMap(ReportedQuery::queryId, query -> selectGroup(resourceGroupManager, query.request().get())));

        CoordinatorLease lease;
        synchronized (this) {
            // The first report of another coordinator starts the wait again, because the others may only now learn of this owner
            if (leases.isEmpty() || (leases.keySet().equals(Set.of(localCoordinatorId)) && !report.coordinatorId().equals(localCoordinatorId))) {
                ownerSince = ticker.read();
            }
            lease = leases.computeIfAbsent(report.coordinatorId(), _ -> new CoordinatorLease(lastVersion));
            if (report.sequence() > lease.sequence) {
                lease.sequence = report.sequence();
                lease.renewedAt = ticker.read();
                lease.cohort = report.cohort();
                lease.cohortMemoryBytes = report.cohortMemoryBytes();
                updateClusterMemory();
                update(lease, report.queries(), selections);
            }
            submitQueries();
        }
        return lease.getDecisions();
    }

    private synchronized Set<QueryId> getKnownQueries(String coordinatorId)
    {
        CoordinatorLease lease = leases.get(coordinatorId);
        if (lease == null) {
            return ImmutableSet.of();
        }
        return lease.getQueries().stream()
                .map(query -> query.queryId)
                .collect(toImmutableSet());
    }

    @Override
    public Optional<AdmissionDecisions> awaitDecisions(String coordinatorId, long version)
            throws InterruptedException
    {
        CoordinatorLease lease;
        synchronized (this) {
            lease = leases.get(coordinatorId);
        }
        if (lease == null) {
            return Optional.empty();
        }
        lease.awaitNewerThan(version);
        return Optional.of(lease.getDecisions());
    }

    synchronized void checkLeases()
    {
        long now = ticker.read();
        Set<String> gonePeers = peerCoordinators.get().stream()
                .filter(peer -> peer.state() == GONE)
                .map(PeerCoordinator::coordinatorId)
                .collect(toImmutableSet());
        for (Iterator<Map.Entry<String, CoordinatorLease>> iterator = leases.entrySet().iterator(); iterator.hasNext(); ) {
            Map.Entry<String, CoordinatorLease> entry = iterator.next();
            if (gonePeers.contains(entry.getKey()) || now - entry.getValue().renewedAt > leaseNanos) {
                iterator.remove();
                List<PeerQuery> queries = entry.getValue().removeAllQueries();
                unsubmittedQueries.removeAll(queries);
                queries.forEach(PeerQuery::finish);
                log.info("Coordinator %s no longer reports to this coordinator. Released its %s queries.", entry.getKey(), queries.size());
            }
        }
        if (!leases.isEmpty()) {
            updateClusterMemory();
        }
        submitQueries();
    }

    @GuardedBy("this")
    private void updateClusterMemory()
    {
        // all coordinators of a cohort see the same workers
        clusterMemoryListener.accept(leases.values().stream()
                .collect(toMap(lease -> lease.cohort, lease -> lease.cohortMemoryBytes, Math::max))
                .values().stream()
                .mapToLong(Long::longValue)
                .sum());
    }

    @GuardedBy("this")
    private void update(CoordinatorLease lease, List<ReportedQuery> reportedQueries, Map<QueryId, GroupSelection<?>> selections)
    {
        Map<QueryId, ReportedQuery> reported = new HashMap<>();
        reportedQueries.forEach(query -> reported.put(query.queryId(), query));
        for (PeerQuery query : lease.getQueries()) {
            ReportedQuery report = reported.get(query.queryId);
            if (report != null) {
                query.updateUsage(report);
            }
            // A query can be running although it waits here, when another coordinator was the owner for a moment
            boolean outdated = report != null && report.state() == RUNNING && query.getDecision() != RUN;
            if (report == null || report.state() == AdmissionReport.ReportedState.FINISHED || outdated) {
                lease.removeQuery(query);
                unsubmittedQueries.remove(query);
                query.finish();
            }
        }

        for (ReportedQuery report : reportedQueries) {
            GroupSelection<?> selection = selections.get(report.queryId());
            if (selection == null || lease.contains(report.queryId())) {
                continue;
            }
            PeerQuery query = new PeerQuery(lease, report, selection);
            lease.addQuery(query);
            if (report.state() == RUNNING) {
                selection.addRunning(query);
            }
            else {
                unsubmittedQueries.add(query);
            }
        }
    }

    @GuardedBy("this")
    private void submitQueries()
    {
        if (unsubmittedQueries.isEmpty() || !knowsRunningQueries()) {
            return;
        }
        // a new owner gets the waiting queries of all coordinators at once, and the oldest ones are first in the queues
        List<PeerQuery> queries = unsubmittedQueries.stream()
                .sorted(Comparator.comparingLong((PeerQuery query) -> query.request.createTimeMillis()).thenComparing(query -> query.queryId.id()))
                .collect(toImmutableList());
        unsubmittedQueries.clear();
        queries.forEach(query -> query.selection.submit(query));
    }

    /**
     * Returns whether all coordinators told this new owner which queries they already run. Until then, the
     * owner would admit too many queries.
     */
    @GuardedBy("this")
    private boolean knowsRunningQueries()
    {
        if (ticker.read() - ownerSince >= HANDOVER_TIMEOUT_NANOS) {
            return true;
        }
        Set<String> coordinators = new HashSet<>();
        coordinators.add(localCoordinatorId);
        Set<String> coordinatorsWithQueries = new HashSet<>();
        coordinatorsWithQueries.add(localCoordinatorId);
        for (PeerCoordinator peer : peerCoordinators.get()) {
            coordinators.add(peer.coordinatorId());
            if (canRunQueries(peer)) {
                coordinatorsWithQueries.add(peer.coordinatorId());
            }
        }
        // a report of a coordinator that the discovery does not show yet means that others can also be missing
        return leases.keySet().containsAll(coordinatorsWithQueries) && coordinators.containsAll(leases.keySet());
    }

    private static boolean canRunQueries(PeerCoordinator peer)
    {
        return switch (peer.state()) {
            case ACTIVE, DRAINING, SHUTTING_DOWN -> true;
            case INACTIVE, DRAINED, INVALID, GONE -> false;
        };
    }

    private static <C> GroupSelection<C> selectGroup(InternalResourceGroupManager<C> resourceGroupManager, AdmissionRequest request)
    {
        try {
            return new GroupSelection<>(resourceGroupManager, Optional.of(resourceGroupManager.selectGroup(request.toSelectionCriteria())), Optional.empty());
        }
        catch (RuntimeException e) {
            return new GroupSelection<>(resourceGroupManager, Optional.empty(), Optional.of(e));
        }
    }

    /**
     * The resource group of a query, or the reason why there is none.
     */
    private record GroupSelection<C>(InternalResourceGroupManager<C> resourceGroupManager, Optional<SelectionContext<C>> context, Optional<RuntimeException> failure)
    {
        void submit(PeerQuery query)
        {
            try {
                resourceGroupManager.submit(query, getContext(), directExecutor());
            }
            catch (RuntimeException e) {
                query.fail(e);
            }
        }

        void addRunning(PeerQuery query)
        {
            try {
                resourceGroupManager.addRunning(query, getContext(), directExecutor());
            }
            catch (RuntimeException e) {
                log.warn(e, "Running query %s is not counted in any resource group", query.queryId);
            }
        }

        private SelectionContext<C> getContext()
        {
            if (failure.isPresent()) {
                throw failure.get();
            }
            return context.orElseThrow();
        }
    }

    private static class CoordinatorLease
    {
        // guarded by the admission manager
        private long sequence = -1;
        private long renewedAt;
        private String cohort;
        private long cohortMemoryBytes;

        @GuardedBy("this")
        private final Map<QueryId, PeerQuery> queries = new LinkedHashMap<>();
        private final AtomicLong lastVersion;
        @GuardedBy("this")
        private long version;

        CoordinatorLease(AtomicLong lastVersion)
        {
            this.lastVersion = requireNonNull(lastVersion, "lastVersion is null");
            this.version = lastVersion.incrementAndGet();
        }

        synchronized boolean contains(QueryId queryId)
        {
            return queries.containsKey(queryId);
        }

        synchronized List<PeerQuery> getQueries()
        {
            return ImmutableList.copyOf(queries.values());
        }

        synchronized void addQuery(PeerQuery query)
        {
            queries.put(query.queryId, query);
        }

        synchronized void removeQuery(PeerQuery query)
        {
            queries.remove(query.queryId);
        }

        synchronized List<PeerQuery> removeAllQueries()
        {
            List<PeerQuery> removed = ImmutableList.copyOf(queries.values());
            queries.clear();
            decisionChanged();
            return removed;
        }

        synchronized void decisionChanged()
        {
            version = lastVersion.incrementAndGet();
            notifyAll();
        }

        synchronized void awaitNewerThan(long knownVersion)
                throws InterruptedException
        {
            long deadline = System.nanoTime() + MILLISECONDS.toNanos(MAX_DECISION_WAIT_MILLIS);
            while (version <= knownVersion) {
                long remainingMillis = NANOSECONDS.toMillis(deadline - System.nanoTime());
                if (remainingMillis <= 0) {
                    return;
                }
                wait(remainingMillis);
            }
        }

        synchronized AdmissionDecisions getDecisions()
        {
            return new AdmissionDecisions(version, queries.values().stream()
                    .map(PeerQuery::toDecision)
                    .collect(toImmutableList()));
        }
    }

    /**
     * Stands for a query of a coordinator in the resource groups of the owner.
     */
    private static class PeerQuery
            implements ResourceGroupQuery
    {
        private final CoordinatorLease lease;
        private final QueryId queryId;
        private final AdmissionRequest request;
        private final GroupSelection<?> selection;
        // The groups count only what the query uses from now on, because a previous owner already counted the rest
        private final long countedCpuMillis;
        private final long countedPhysicalInputBytes;

        private volatile ReportedQuery usage;
        private volatile QueryDecision decision;
        private final List<StateChangeListener<QueryState>> listeners = new ArrayList<>();
        private boolean finished;

        PeerQuery(CoordinatorLease lease, ReportedQuery report, GroupSelection<?> selection)
        {
            this.lease = requireNonNull(lease, "lease is null");
            this.queryId = report.queryId();
            this.request = report.request().orElseThrow();
            this.selection = requireNonNull(selection, "selection is null");
            this.countedCpuMillis = report.cpuMillis();
            this.countedPhysicalInputBytes = report.physicalInputBytes();
            this.usage = report;
            Decision initialDecision = WAIT;
            if (report.state() == RUNNING) {
                initialDecision = RUN;
            }
            this.decision = new QueryDecision(queryId, initialDecision, Optional.empty(), Optional.empty());
        }

        Decision getDecision()
        {
            return decision.decision();
        }

        QueryDecision toDecision()
        {
            return decision;
        }

        void updateUsage(ReportedQuery report)
        {
            usage = report;
        }

        @Override
        public void startWaitingForResources()
        {
            decide(new QueryDecision(queryId, RUN, Optional.empty(), Optional.empty()));
        }

        @Override
        public void fail(Throwable cause)
        {
            String errorName = QUERY_REJECTED.name();
            if (cause instanceof TrinoException trinoException) {
                errorName = trinoException.getErrorCode().getName();
            }
            else {
                log.error(cause, "Unexpected error selecting the resource group of query %s", queryId);
            }
            decide(new QueryDecision(queryId, REJECT, Optional.of(errorName), Optional.ofNullable(cause.getMessage())));
        }

        private void decide(QueryDecision newDecision)
        {
            synchronized (lease) {
                if (decision.decision() != WAIT) {
                    return;
                }
                decision = newDecision;
                lease.decisionChanged();
            }
        }

        void finish()
        {
            List<StateChangeListener<QueryState>> finishedListeners;
            synchronized (listeners) {
                finished = true;
                finishedListeners = ImmutableList.copyOf(listeners);
            }
            finishedListeners.forEach(listener -> listener.stateChanged(FINISHED));
        }

        @Override
        public void addStateChangeListener(StateChangeListener<QueryState> listener)
        {
            synchronized (listeners) {
                if (!finished) {
                    listeners.add(listener);
                    return;
                }
            }
            listener.stateChanged(FINISHED);
        }

        @Override
        public int getQueryPriority()
        {
            return request.priority();
        }

        @Override
        public DataSize getTotalMemoryReservation()
        {
            return DataSize.ofBytes(usage.memoryBytes());
        }

        @Override
        public Duration getTotalCpuTime()
        {
            return new Duration(Math.max(0, usage.cpuMillis() - countedCpuMillis), MILLISECONDS);
        }

        @Override
        public DataSize getPhysicalInputDataSize()
        {
            return DataSize.ofBytes(Math.max(0, usage.physicalInputBytes() - countedPhysicalInputBytes));
        }

        @Override
        public QueryStateInfo getQueryStateInfo(ResourceGroupId resourceGroupId)
        {
            QueryState state = QueryState.QUEUED;
            if (getDecision() == RUN) {
                state = QueryState.RUNNING;
            }
            return new QueryStateInfo(
                    queryId,
                    state,
                    Optional.of(resourceGroupId),
                    request.queryText(),
                    Instant.ofEpochMilli(request.createTimeMillis()),
                    request.user(),
                    request.source(),
                    Optional.empty(),
                    Optional.empty(),
                    Optional.empty(),
                    Optional.empty(),
                    Optional.empty());
        }
    }
}
