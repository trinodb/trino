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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Sets;
import com.google.errorprone.annotations.ThreadSafe;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import com.google.inject.Inject;
import io.trino.node.Cohort;
import io.trino.node.CohortNode;
import io.trino.node.InternalNode;
import io.trino.node.InternalNodeManager;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Supplier;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.node.NodeState.ACTIVE;
import static io.trino.node.NodeState.GONE;
import static java.util.Comparator.comparingDouble;
import static java.util.Objects.requireNonNull;
import static java.util.stream.Collectors.groupingBy;
import static java.util.stream.Collectors.toList;

/**
 * Distributes new queries over the cohorts in proportion to their workers, unless an operator decided otherwise.
 * Every coordinator does this for the queries it receives, so it does not matter how a load balancer spreads them.
 */
@ThreadSafe
public class CohortTraffic
{
    private final Supplier<Set<CohortNode>> nodes;
    private final InternalNode currentNode;
    private final Cohort localCohort;

    @GuardedBy("this")
    private final Map<String, CohortOverride> overrides = new HashMap<>();
    // Smooth weighted round robin: every cohort gains its weight with every query, and the one that is ahead gets the query
    @GuardedBy("this")
    private final Map<Cohort, Double> credits = new HashMap<>();
    @GuardedBy("this")
    private long nextCoordinator;

    @Inject
    public CohortTraffic(InternalNodeManager nodeManager, InternalNode currentNode, Cohort localCohort)
    {
        this(nodeManager::getNodesOfAllCohorts, currentNode, localCohort);
    }

    CohortTraffic(Supplier<Set<CohortNode>> nodes, InternalNode currentNode, Cohort localCohort)
    {
        this.nodes = requireNonNull(nodes, "nodes is null");
        this.currentNode = requireNonNull(currentNode, "currentNode is null");
        this.localCohort = requireNonNull(localCohort, "localCohort is null");
    }

    /**
     * @param coordinators active coordinators
     * @param workers number of active workers
     * @param effectiveWeight percentage of the new queries that the cohort gets
     */
    public record CohortShare(Cohort cohort, List<InternalNode> coordinators, int workers, Optional<CohortOverride> override, double effectiveWeight)
    {
        public CohortShare
        {
            requireNonNull(cohort, "cohort is null");
            coordinators = ImmutableList.copyOf(coordinators);
            requireNonNull(override, "override is null");
        }

        boolean acceptsNewQueries()
        {
            return override.map(CohortOverride::acceptsNewQueries).orElse(true);
        }

        private CohortShare withEffectiveWeight(double newWeight)
        {
            return new CohortShare(cohort, coordinators, workers, override, newWeight);
        }
    }

    public synchronized Map<String, CohortOverride> getOverrides()
    {
        return ImmutableMap.copyOf(overrides);
    }

    /**
     * Takes over the overrides that are newer than the known ones.
     */
    public synchronized void updateOverrides(Map<String, CohortOverride> updates)
    {
        updates.forEach((cohortId, update) -> overrides.merge(cohortId, update, (known, candidate) -> {
            if (candidate.updateTimeMillis() > known.updateTimeMillis()) {
                return candidate;
            }
            return known;
        }));
    }

    public List<CohortShare> getShares()
    {
        Map<String, List<CohortNode>> nodesByCohort = nodes.get().stream()
                .filter(node -> node.state() != GONE)
                .collect(groupingBy(node -> node.cohort().id(), TreeMap::new, toList()));
        Map<String, CohortOverride> overrides = getOverrides();
        List<CohortShare> shares = nodesByCohort.entrySet().stream()
                .map(entry -> createShare(entry.getValue(), Optional.ofNullable(overrides.get(entry.getKey()))))
                .collect(toImmutableList());

        List<CohortShare> usable = shares.stream()
                .filter(CohortTraffic::canRunNewQueries)
                .collect(toImmutableList());
        double pinnedWeight = usable.stream()
                .mapToInt(share -> explicitWeight(share).orElse(0))
                .sum();
        int unpinnedWorkers = usable.stream()
                .filter(share -> explicitWeight(share).isEmpty())
                .mapToInt(CohortShare::workers)
                .sum();
        // The cohorts without an explicit weight share what is left. The explicit weights are scaled when they do not
        // add up to 100, and nothing else takes the rest.
        double remainingWeight = Math.max(0, 100 - pinnedWeight);
        double pinnedScale = 1;
        if (pinnedWeight > 100 || unpinnedWorkers == 0) {
            pinnedScale = 100 / Math.max(1, pinnedWeight);
        }

        ImmutableList.Builder<CohortShare> result = ImmutableList.builder();
        for (CohortShare share : shares) {
            double weight = 0;
            if (usable.contains(share)) {
                Optional<Integer> explicitWeight = explicitWeight(share);
                if (explicitWeight.isPresent()) {
                    weight = explicitWeight.get() * pinnedScale;
                }
                else {
                    weight = remainingWeight * share.workers() / unpinnedWorkers;
                }
            }
            result.add(share.withEffectiveWeight(weight));
        }
        return result.build();
    }

    /**
     * Returns the coordinators that can take the next query, or empty when the cohort of this coordinator should
     * run it. The result has no coordinators when an operator excluded all cohorts that could run the query.
     *
     * @param localAcceptsQueries whether this coordinator can take the query
     * @param unreachable coordinators that did not answer
     */
    Optional<List<InternalNode>> chooseCoordinators(boolean localAcceptsQueries, Set<InternalNode> unreachable)
    {
        List<CohortShare> shares = getShares().stream()
                // this coordinator never forwards to itself, even while others do not know yet that it shuts down
                .map(share -> withoutCoordinators(share, Sets.union(unreachable, ImmutableSet.of(currentNode))))
                .collect(toImmutableList());
        List<CohortShare> candidates = shares.stream()
                .filter(share -> share.effectiveWeight() > 0)
                .filter(share -> !share.coordinators().isEmpty() || (localAcceptsQueries && share.cohort().equals(localCohort)))
                .collect(toImmutableList());
        if (candidates.isEmpty()) {
            candidates = shares.stream()
                    .filter(share -> share.cohort().equals(localCohort) && canKeepNewQueries(share, shares))
                    .collect(toImmutableList());
        }
        if (candidates.isEmpty()) {
            return Optional.of(ImmutableList.of());
        }

        CohortShare chosen = choose(candidates);
        if (chosen.cohort().equals(localCohort) && localAcceptsQueries) {
            return Optional.empty();
        }
        return Optional.of(rotate(chosen.coordinators()));
    }

    /**
     * Returns whether this coordinator can take a query that another coordinator sent here. The other coordinator
     * may not know yet that an operator drains this cohort, or that its last worker is gone.
     */
    boolean acceptsForwardedQueries()
    {
        List<CohortShare> shares = getShares();
        return shares.stream()
                .filter(share -> share.cohort().equals(localCohort))
                .anyMatch(share -> canKeepNewQueries(share, shares));
    }

    /**
     * Returns whether an operator lets the cohort of this coordinator take new queries.
     */
    synchronized boolean acceptsLocalQueries()
    {
        CohortOverride override = overrides.get(localCohort.id());
        return override == null || override.acceptsNewQueries();
    }

    private synchronized CohortShare choose(List<CohortShare> candidates)
    {
        if (candidates.size() == 1) {
            return candidates.getFirst();
        }
        credits.keySet().retainAll(candidates.stream().map(CohortShare::cohort).collect(toImmutableSet()));
        double total = 0;
        for (CohortShare candidate : candidates) {
            credits.merge(candidate.cohort(), candidate.effectiveWeight(), Double::sum);
            total += candidate.effectiveWeight();
        }
        CohortShare chosen = candidates.stream()
                .max(comparingDouble(candidate -> credits.get(candidate.cohort())))
                .orElseThrow();
        credits.merge(chosen.cohort(), -total, Double::sum);
        return chosen;
    }

    private synchronized List<InternalNode> rotate(List<InternalNode> coordinators)
    {
        if (coordinators.size() < 2) {
            return coordinators;
        }
        int start = (int) (nextCoordinator++ % coordinators.size());
        return ImmutableList.<InternalNode>builder()
                .addAll(coordinators.subList(start, coordinators.size()))
                .addAll(coordinators.subList(0, start))
                .build();
    }

    private static CohortShare createShare(List<CohortNode> nodes, Optional<CohortOverride> override)
    {
        List<InternalNode> activeNodes = nodes.stream()
                .filter(node -> node.state() == ACTIVE)
                .map(CohortNode::node)
                .collect(toImmutableList());
        List<InternalNode> coordinators = activeNodes.stream()
                .filter(InternalNode::isCoordinator)
                .collect(toImmutableList());
        return new CohortShare(nodes.getFirst().cohort(), coordinators, activeNodes.size() - coordinators.size(), override, 0);
    }

    private static CohortShare withoutCoordinators(CohortShare share, Set<InternalNode> excluded)
    {
        List<InternalNode> coordinators = share.coordinators().stream()
                .filter(coordinator -> !excluded.contains(coordinator))
                .collect(toImmutableList());
        return new CohortShare(share.cohort(), coordinators, share.workers(), share.override(), share.effectiveWeight());
    }

    private static boolean canRunNewQueries(CohortShare share)
    {
        return share.acceptsNewQueries() && !share.coordinators().isEmpty() && share.workers() > 0;
    }

    /**
     * When no cohort has workers, a query waits for them in any cohort, like in a cluster with one cohort. Otherwise, a
     * cohort without workers must not keep the query, because the workers of a cohort that was replaced never come back.
     */
    private static boolean canKeepNewQueries(CohortShare share, List<CohortShare> shares)
    {
        return share.acceptsNewQueries() &&
                (share.workers() > 0 || shares.stream().allMatch(other -> other.workers() == 0));
    }

    private static Optional<Integer> explicitWeight(CohortShare share)
    {
        return share.override().flatMap(CohortOverride::weight);
    }
}
