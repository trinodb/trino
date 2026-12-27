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
package io.trino.execution;

import com.google.common.collect.Comparators;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Multiset;
import com.google.common.collect.Streams;
import com.google.common.graph.Traverser;
import io.airlift.units.DataSize;
import io.trino.Session;
import io.trino.cost.PlanCostEstimate;
import io.trino.cost.PlanNodeStatsEstimate;
import io.trino.cost.StatsAndCosts;
import io.trino.execution.v2.V2LocalExecutionPlanner;
import io.trino.execution.v2.V2LocalExecutionPlanner.Prepared;
import io.trino.operator.RetryPolicy;
import io.trino.spi.type.Type;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.OptimizerConfig.JoinDistributionType;
import io.trino.sql.planner.Partitioning;
import io.trino.sql.planner.PartitioningHandle;
import io.trino.sql.planner.PartitioningScheme;
import io.trino.sql.planner.PlanFragment;
import io.trino.sql.planner.SubPlan;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolsExtractor;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.DynamicFilterId;
import io.trino.sql.planner.plan.ExchangeNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.JoinNode.DistributionType;
import io.trino.sql.planner.plan.JoinNode.EquiJoinClause;
import io.trino.sql.planner.plan.LimitNode;
import io.trino.sql.planner.plan.PlanFragmentId;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.RemoteSourceNode;
import io.trino.sql.planner.plan.SemiJoinNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.TopNNode;
import io.trino.sql.planner.plan.UnnestNode;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMultiset.toImmutableMultiset;
import static com.google.common.collect.Iterables.getLast;
import static com.google.common.collect.Iterables.getOnlyElement;
import static com.google.common.collect.MoreCollectors.onlyElement;
import static com.google.common.collect.Sets.union;
import static io.trino.SystemSessionProperties.getJoinDistributionType;
import static io.trino.SystemSessionProperties.getJoinMaxBroadcastTableSize;
import static io.trino.SystemSessionProperties.getRetryPolicy;
import static io.trino.execution.v2.V2SessionProperties.getV2AdaptiveJoinBroadcastPromotionMaxSize;
import static io.trino.execution.v2.V2SessionProperties.isV2AdaptiveJoinEnabled;
import static io.trino.execution.v2.V2SessionProperties.isV2ExecutionEnabled;
import static io.trino.server.DynamicFilterService.getOutboundDynamicFilters;
import static io.trino.server.DynamicFilterService.getProducedDynamicFilters;
import static io.trino.sql.planner.SchedulingOrderVisitor.scheduleOrder;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_BROADCAST_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_HASH_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.SOURCE_DISTRIBUTION;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static io.trino.sql.planner.plan.ExchangeNode.Scope.LOCAL;
import static io.trino.sql.planner.plan.ExchangeNode.Type.REPARTITION;
import static io.trino.sql.planner.plan.ExchangeNode.Type.REPLICATE;
import static io.trino.sql.planner.plan.JoinNode.DistributionType.PARTITIONED;
import static io.trino.sql.planner.plan.JoinNode.DistributionType.REPLICATED;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.plan.JoinType.LEFT;
import static java.lang.Double.isNaN;
import static java.util.Comparator.comparingDouble;
import static java.util.Objects.requireNonNull;
import static java.util.function.Function.identity;

/**
 * A plan with one join that can still choose between broadcasting and partitioning its build side once the build
 * stage has run, and the complete plan for either choice.
 * <p>
 * The plans differ in the build stage, which sends its rows another way, in the join stage, and in the probe stage,
 * which only the partitioned plan has. Without it, the join stage scans the probe side itself. All other fragments are
 * the same objects in both plans.
 *
 * @param joinId the {@link JoinNode} or {@link SemiJoinNode}
 * @param buildFragmentId the stage that produces the build rows
 * @param joinFragmentId the stage that runs the join, in both plans
 * @param probeFragmentId the stage that produces the probe rows, only in the partitioned plan
 * @param plannedDistribution the choice of the optimizer, whose plan is the original one
 * @param broadcastLimit the build size above which the join must partition
 */
public record AdaptiveJoinPlan(
        PlanNodeId joinId,
        PlanFragmentId buildFragmentId,
        PlanFragmentId joinFragmentId,
        PlanFragmentId probeFragmentId,
        DistributionType plannedDistribution,
        DataSize broadcastLimit,
        SubPlan partitionedPlan,
        SubPlan broadcastPlan)
{
    public AdaptiveJoinPlan
    {
        requireNonNull(joinId, "joinId is null");
        requireNonNull(buildFragmentId, "buildFragmentId is null");
        requireNonNull(joinFragmentId, "joinFragmentId is null");
        requireNonNull(probeFragmentId, "probeFragmentId is null");
        requireNonNull(plannedDistribution, "plannedDistribution is null");
        requireNonNull(broadcastLimit, "broadcastLimit is null");
        requireNonNull(partitionedPlan, "partitionedPlan is null");
        requireNonNull(broadcastPlan, "broadcastPlan is null");
    }

    /**
     * Chooses the join with the largest probe side among those that can broadcast or partition with the same result.
     * A broadcast join is left alone when its build side is known to be well below the limit. A plan node this does not
     * know rules its fragment out, and so does a shared fragment next to the join. The session must have the V2 properties,
     * which exist only when the cluster enables V2.
     */
    public static Optional<AdaptiveJoinPlan> create(Session session, SubPlan plan)
    {
        if (!isV2ExecutionEnabled(session) || !isV2AdaptiveJoinEnabled(session) ||
                getRetryPolicy(session) != RetryPolicy.NONE ||
                getJoinDistributionType(session) != JoinDistributionType.AUTOMATIC) {
            return Optional.empty();
        }
        Multiset<PlanFragmentId> consumers = plan.getAllFragments().stream()
                .flatMap(AdaptiveJoinPlan::sourceFragments)
                .collect(toImmutableMultiset());
        // Skips the root stage, because findProbePath does not accept the output node above its joins
        return stages(plan.getChildren())
                .flatMap(stage -> findCandidates(session, stage).stream())
                .filter(candidate -> hasOnlyOwnStages(candidate, consumers))
                .filter(candidate -> canDeferDecision(session, candidate))
                // An unknown size sorts first, and max keeps the first of equal candidates
                .max(comparingDouble(candidate -> isNaN(candidate.probeSize()) ? -1 : candidate.probeSize()))
                .map(candidate -> candidate.probeStage().isPresent() ? planBroadcast(session, plan, candidate) : planPartitioned(session, plan, candidate));
    }

    /**
     * A join whose distribution can change.
     *
     * @param path the nodes of the join stage from its root to the scan or exchange that provides the probe rows
     * @param probeStage the stage that produces the probe rows, if the join is planned as partitioned
     * @param probeSize the estimated size of the probe rows, NaN if unknown
     */
    private record Candidate(SubPlan joinStage, List<PlanNode> path, HashJoin join, BuildInput build, SubPlan buildStage, Optional<SubPlan> probeStage, double probeSize) {}

    private static List<Candidate> findCandidates(Session session, SubPlan stage)
    {
        List<PlanNode> path = findProbePath(stage.getFragment().getRoot());
        if (path.isEmpty()) {
            return ImmutableList.of();
        }
        List<HashJoin> joins = path.stream()
                .flatMap(node -> HashJoin.of(node).stream())
                .collect(toImmutableList());
        if (getLast(path) instanceof RemoteSourceNode probeSource) {
            List<HashJoin> partitionedJoins = joins.stream().filter(HashJoin::partitioned).collect(toImmutableList());
            if (partitionedJoins.size() != 1 || !stage.getFragment().getPartitioning().equals(FIXED_HASH_DISTRIBUTION)) {
                return ImmutableList.of();
            }
            return findPromotion(stage, path, getOnlyElement(partitionedJoins), probeSource).stream().collect(toImmutableList());
        }
        // Splits of a connector partitioning go to fixed nodes, which this does not try to preserve
        if (joins.stream().anyMatch(HashJoin::partitioned) || !stage.getFragment().getPartitioning().equals(SOURCE_DISTRIBUTION)) {
            return ImmutableList.of();
        }
        return joins.stream()
                .flatMap(join -> findFallback(session, stage, path, join).stream())
                .collect(toImmutableList());
    }

    // A join planned as partitioned, whose probe stage is a scan that can move into the join stage
    private static Optional<Candidate> findPromotion(SubPlan stage, List<PlanNode> path, HashJoin join, RemoteSourceNode probeSource)
    {
        if (!isPlainExchange(probeSource, REPARTITION) || probeSource.getSourceFragmentIds().size() != 1) {
            return Optional.empty();
        }
        SubPlan probeStage = child(stage, getOnlyElement(probeSource.getSourceFragmentIds()));
        PlanFragment probe = probeStage.getFragment();
        PartitioningScheme probeOutput = probe.getOutputPartitioningScheme();
        List<PlanNode> probePath = findProbePath(probe.getRoot());
        if (!probe.getPartitioning().equals(SOURCE_DISTRIBUTION)
                || !isHashPartitioned(probe)
                || probeOutput.isReplicateNullsAndAny()
                // The nodes above the exchange have to find the same columns without it
                || !probeSource.getOutputSymbols().equals(probeOutput.getOutputLayout())
                || !ImmutableSet.copyOf(probe.getRoot().getOutputSymbols()).equals(ImmutableSet.copyOf(probeOutput.getOutputLayout()))
                || probePath.isEmpty()
                || !(getLast(probePath) instanceof TableScanNode)
                || probePath.stream().flatMap(node -> HashJoin.of(node).stream()).anyMatch(HashJoin::partitioned)) {
            return Optional.empty();
        }
        return findBuildStage(stage, join)
                .filter(build -> isHashPartitioned(build.stage().getFragment()))
                .map(build -> new Candidate(
                        stage,
                        path,
                        join,
                        build.input(),
                        build.stage(),
                        Optional.of(probeStage),
                        estimateSize(probe, probe.getRoot(), probeOutput.getOutputLayout())));
    }

    // A join planned as broadcast, whose build side may turn out to be too large
    private static Optional<Candidate> findFallback(Session session, SubPlan stage, List<PlanNode> path, HashJoin join)
    {
        // Both sides have to hash equal keys to the same partition
        if (!types(join.probeKeys()).equals(types(join.buildKeys()))) {
            return Optional.empty();
        }
        return findBuildStage(stage, join)
                .filter(build -> build.stage().getFragment().getOutputPartitioningScheme().getPartitioning().getHandle().equals(FIXED_BROADCAST_DISTRIBUTION))
                .filter(build -> {
                    PlanFragment fragment = build.stage().getFragment();
                    double buildSize = estimateSize(fragment, fragment.getRoot(), fragment.getOutputPartitioningScheme().getOutputLayout());
                    return isNaN(buildSize) || buildSize > getJoinMaxBroadcastTableSize(session).toBytes() / 4.0;
                })
                .map(build -> new Candidate(
                        stage,
                        path,
                        join,
                        build.input(),
                        build.stage(),
                        Optional.empty(),
                        estimateSize(stage.getFragment(), join.probe(), join.probe().getOutputSymbols())));
    }

    private record BuildStage(BuildInput input, SubPlan stage) {}

    private static Optional<BuildStage> findBuildStage(SubPlan stage, HashJoin join)
    {
        // A join without keys can only broadcast
        if (join.probeKeys().isEmpty()) {
            return Optional.empty();
        }
        return findBuildInput(join.build(), join.buildKeys())
                .filter(input -> input.source().getSourceFragmentIds().size() == 1)
                .map(input -> new BuildStage(input, child(stage, getOnlyElement(input.source().getSourceFragmentIds()))));
    }

    /**
     * The output of the build stage has no type before the choice, but another consumer needs one from the start. The other
     * stages around the join change their consumer with the choice, so nothing else can read them.
     */
    private static boolean hasOnlyOwnStages(Candidate candidate, Multiset<PlanFragmentId> consumers)
    {
        PlanFragment joinFragment = candidate.joinStage().getFragment();
        return Stream.of(
                        Stream.of(joinFragment.getId()),
                        sourceFragments(joinFragment),
                        candidate.probeStage().stream().flatMap(probeStage -> sourceFragments(probeStage.getFragment())))
                .flatMap(identity())
                .allMatch(fragmentId -> consumers.count(fragmentId) == 1);
    }

    private static Stream<PlanFragmentId> sourceFragments(PlanFragment fragment)
    {
        return fragment.getRemoteSourceNodes().stream().flatMap(source -> source.getSourceFragmentIds().stream());
    }

    private static boolean canDeferDecision(Session session, Candidate candidate)
    {
        // The join stage starts after the build stage, so nothing the build stage needs can wait for the join stage
        Set<DynamicFilterId> joinStageFilters = getProducedDynamicFilters(candidate.joinStage().getFragment().getRoot());
        Set<DynamicFilterId> probeStageFilters = candidate.probeStage()
                .map(probeStage -> getProducedDynamicFilters(probeStage.getFragment().getRoot()))
                .orElse(ImmutableSet.of());
        Set<DynamicFilterId> filters = union(joinStageFilters, probeStageFilters);
        if (stages(ImmutableList.of(candidate.buildStage())).anyMatch(stage -> !Collections.disjoint(getOutboundDynamicFilters(stage.getFragment()), filters))) {
            return false;
        }
        PlanFragment build = candidate.buildStage().getFragment();
        // Only V2 can hold back the output. The scheduler assigns the partitions later, and the check only needs to see some.
        return build.getOutputSkewedBucketCount().isEmpty() &&
                V2LocalExecutionPlanner.prepare(session, build.withOutputPartitioning(Optional.of(new int[1]), OptionalInt.empty(), false)) instanceof Prepared;
    }

    private static AdaptiveJoinPlan planBroadcast(Session session, SubPlan plan, Candidate candidate)
    {
        SubPlan joinStage = candidate.joinStage();
        SubPlan probeStage = candidate.probeStage().orElseThrow();
        PlanFragment probe = probeStage.getFragment();
        PlanNode root = replaceProbe(candidate, probe.getRoot(), REPLICATED);

        PlanFragment buildFragment = candidate.buildStage().getFragment();
        SubPlan build = new SubPlan(
                withOutput(buildFragment, new PartitioningScheme(
                        Partitioning.create(FIXED_BROADCAST_DISTRIBUTION, ImmutableList.of()),
                        buildFragment.getOutputPartitioningScheme().getOutputLayout())),
                candidate.buildStage().getChildren());
        PlanFragment join = withPlan(
                joinStage.getFragment(),
                root,
                probe.getPartitioning(),
                probe.getPartitionCount(),
                combine(joinStage.getFragment().getStatsAndCosts(), probe.getStatsAndCosts()));
        SubPlan broadcastJoinStage = createStage(join, ImmutableList.<SubPlan>builder()
                .add(build)
                .addAll(joinStage.getChildren())
                .addAll(probeStage.getChildren())
                .build());
        return new AdaptiveJoinPlan(
                candidate.join().node().getId(),
                buildFragment.getId(),
                join.getId(),
                probe.getId(),
                PARTITIONED,
                Comparators.min(getV2AdaptiveJoinBroadcastPromotionMaxSize(session), getJoinMaxBroadcastTableSize(session)),
                plan,
                replaceStage(plan, broadcastJoinStage));
    }

    private static AdaptiveJoinPlan planPartitioned(Session session, SubPlan plan, Candidate candidate)
    {
        SubPlan joinStage = candidate.joinStage();
        PlanFragment fragment = joinStage.getFragment();
        HashJoin join = candidate.join();
        PlanNode probeRoot = join.probe();
        List<PlanFragment> fragments = plan.getAllFragments();
        PlanFragmentId probeId = new PlanFragmentId(Integer.toString(1 + fragments.stream()
                .mapToInt(existing -> Integer.parseInt(existing.getId().toString()))
                .max()
                .orElseThrow()));
        PlanNodeId probeSourceId = new PlanNodeId(Integer.toString(1 + fragments.stream()
                .flatMap(existing -> searchFrom(existing.getRoot()).findAll().stream())
                .mapToInt(node -> Integer.parseInt(node.getId().toString()))
                .max()
                .orElseThrow()));

        // The partition count of other exchanges comes from estimates like the one that just turned out wrong,
        // so these exchanges use as many partitions as the session allows
        PlanFragment probe = new PlanFragment(
                probeId,
                probeRoot,
                SymbolsExtractor.extractOutputSymbols(probeRoot),
                fragment.getPartitioning(),
                fragment.getPartitionCount(),
                scheduleOrder(probeRoot),
                new PartitioningScheme(Partitioning.create(FIXED_HASH_DISTRIBUTION, join.probeKeys()), probeRoot.getOutputSymbols()),
                OptionalInt.empty(),
                fragment.getStatsAndCosts().getForSubplan(probeRoot),
                fragment.getActiveCatalogs(),
                fragment.getLanguageFunctions());
        PlanFragment buildFragment = candidate.buildStage().getFragment();
        List<Symbol> buildLayout = buildFragment.getOutputPartitioningScheme().getOutputLayout();
        SubPlan build = new SubPlan(
                withOutput(buildFragment, new PartitioningScheme(
                        Partitioning.create(FIXED_HASH_DISTRIBUTION, candidate.build().keyChannels().stream()
                                .map(buildLayout::get)
                                .collect(toImmutableList())),
                        buildLayout,
                        // Every task has to know whether the filtering side has a null or any row at all
                        join.node() instanceof SemiJoinNode,
                        Optional.empty(),
                        OptionalInt.empty(),
                        OptionalInt.empty())),
                candidate.buildStage().getChildren());

        RemoteSourceNode probeSource = new RemoteSourceNode(probeSourceId, probeId, probeRoot.getOutputSymbols(), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        PlanNode root = replaceProbe(candidate, probeSource, PARTITIONED);
        PlanNodeStatsEstimate probeStats = fragment.getStatsAndCosts().getStats().getOrDefault(probeRoot.getId(), PlanNodeStatsEstimate.unknown());
        PlanFragment joinFragment = withPlan(
                fragment,
                root,
                FIXED_HASH_DISTRIBUTION,
                OptionalInt.empty(),
                combine(fragment.getStatsAndCosts(), new StatsAndCosts(ImmutableMap.of(probeSourceId, probeStats), ImmutableMap.of())));
        List<SubPlan> children = ImmutableList.<SubPlan>builder()
                .add(build)
                .addAll(joinStage.getChildren())
                .build();
        SubPlan partitionedJoinStage = createStage(joinFragment, ImmutableList.<SubPlan>builder()
                .add(createStage(probe, children))
                .addAll(children)
                .build());
        return new AdaptiveJoinPlan(
                join.node().getId(),
                buildFragment.getId(),
                fragment.getId(),
                probeId,
                REPLICATED,
                getJoinMaxBroadcastTableSize(session),
                replaceStage(plan, partitionedJoinStage),
                plan);
    }

    // Rebuilds the join stage from its root down to the join, on top of another provider of the probe rows
    private static PlanNode replaceProbe(Candidate candidate, PlanNode probe, DistributionType distribution)
    {
        List<PlanNode> path = candidate.path();
        // The probe of a promoted join replaces the exchange, which may be further down than the join's direct source
        int end = distribution == REPLICATED ? path.size() - 1 : path.indexOf(candidate.join().node()) + 1;
        PlanNode result = probe;
        for (PlanNode node : path.subList(0, end).reversed()) {
            List<PlanNode> sources = node.getSources();
            List<PlanNode> otherSources = sources.subList(1, sources.size());
            if (node == candidate.join().node()) {
                otherSources = otherSources.stream()
                        .map(build -> replaceBuildSource(build, candidate.build().source(), distribution))
                        .collect(toImmutableList());
            }
            // The probe side is the first source of a join
            result = node.replaceChildren(ImmutableList.<PlanNode>builder().add(result).addAll(otherSources).build());
            if (node == candidate.join().node()) {
                result = withDistribution(result, distribution);
            }
            // The stock engine spills a join only if a fixed number of drivers probes it, which an exchange gives and splits do not
            if (result instanceof JoinNode join && join.isSpillable().isPresent()) {
                result = join.withSpillable(distribution == PARTITIONED);
            }
        }
        return result;
    }

    private static PlanNode replaceBuildSource(PlanNode build, RemoteSourceNode source, DistributionType distribution)
    {
        return searchFrom(build)
                .where(node -> node == source)
                .replaceAll(new RemoteSourceNode(
                        source.getId(),
                        source.getSourceFragmentIds(),
                        source.getOutputSymbols(),
                        source.getOrderingScheme(),
                        distribution == REPLICATED ? REPLICATE : REPARTITION,
                        source.getRetryPolicy()));
    }

    private static PlanNode withDistribution(PlanNode node, DistributionType distribution)
    {
        return switch (node) {
            case JoinNode join -> join.withDistributionType(distribution);
            case SemiJoinNode semiJoin -> semiJoin.withDistributionType(distribution == REPLICATED ? SemiJoinNode.DistributionType.REPLICATED : SemiJoinNode.DistributionType.PARTITIONED);
            default -> throw new IllegalArgumentException("Not a join: " + node);
        };
    }

    private static PlanFragment withPlan(PlanFragment fragment, PlanNode root, PartitioningHandle partitioning, OptionalInt partitionCount, StatsAndCosts statsAndCosts)
    {
        return new PlanFragment(
                fragment.getId(),
                root,
                SymbolsExtractor.extractOutputSymbols(root),
                partitioning,
                partitionCount,
                scheduleOrder(root),
                fragment.getOutputPartitioningScheme(),
                fragment.getOutputSkewedBucketCount(),
                statsAndCosts.getForSubplan(root),
                fragment.getActiveCatalogs(),
                fragment.getLanguageFunctions());
    }

    private static PlanFragment withOutput(PlanFragment fragment, PartitioningScheme output)
    {
        return new PlanFragment(
                fragment.getId(),
                fragment.getRoot(),
                fragment.getSymbols(),
                fragment.getPartitioning(),
                fragment.getPartitionCount(),
                fragment.getPartitionedSources(),
                output,
                fragment.getOutputSkewedBucketCount(),
                fragment.getStatsAndCosts(),
                fragment.getActiveCatalogs(),
                fragment.getLanguageFunctions());
    }

    private static StatsAndCosts combine(StatsAndCosts first, StatsAndCosts second)
    {
        return new StatsAndCosts(
                ImmutableMap.<PlanNodeId, PlanNodeStatsEstimate>builder().putAll(first.getStats()).putAll(second.getStats()).buildOrThrow(),
                ImmutableMap.<PlanNodeId, PlanCostEstimate>builder().putAll(first.getCosts()).putAll(second.getCosts()).buildOrThrow());
    }

    // Picks the children the fragment reads, the first one if a stage is given twice
    private static SubPlan createStage(PlanFragment fragment, List<SubPlan> stages)
    {
        return new SubPlan(fragment, sourceFragments(fragment)
                .map(id -> stages.stream().filter(stage -> stage.getFragment().getId().equals(id)).findFirst().orElseThrow())
                .collect(toImmutableList()));
    }

    // A shared stage stays one object, also if both the replacement and another stage read it
    private static SubPlan replaceStage(SubPlan plan, SubPlan replacement)
    {
        Map<SubPlan, SubPlan> replaced = new HashMap<>();
        for (SubPlan stage : Traverser.forGraph(SubPlan::getChildren).depthFirstPostOrder(plan)) {
            if (stage.getFragment().getId().equals(replacement.getFragment().getId())) {
                replaced.put(stage, replacement);
                continue;
            }
            List<SubPlan> children = stage.getChildren().stream()
                    .map(replaced::get)
                    .collect(toImmutableList());
            replaced.put(stage, children.equals(stage.getChildren()) ? stage : new SubPlan(stage.getFragment(), children));
        }
        return replaced.get(plan);
    }

    // Has a stage with several consumers once
    private static Stream<SubPlan> stages(List<SubPlan> plans)
    {
        return Streams.stream(Traverser.forGraph(SubPlan::getChildren).depthFirstPreOrder(plans));
    }

    private static SubPlan child(SubPlan stage, PlanFragmentId id)
    {
        return stage.getChildren().stream()
                .filter(child -> child.getFragment().getId().equals(id))
                .collect(onlyElement());
    }

    private static double estimateSize(PlanFragment fragment, PlanNode node, List<Symbol> symbols)
    {
        return fragment.getStatsAndCosts().getStats()
                .getOrDefault(node.getId(), PlanNodeStatsEstimate.unknown())
                .getOutputSizeInBytes(symbols);
    }

    // Walks from the root to the source of the probe rows through nodes that treat each row alone, or whose result a
    // later stage completes, so that it does not matter which task gets a row. Empty if there is any other node.
    private static List<PlanNode> findProbePath(PlanNode root)
    {
        ImmutableList.Builder<PlanNode> path = ImmutableList.builder();
        PlanNode node = root;
        while (!(node instanceof TableScanNode) && !(node instanceof RemoteSourceNode)) {
            path.add(node);
            Optional<PlanNode> input = switch (node) {
                case ProjectNode project -> Optional.of(project.getSource());
                case FilterNode filter -> Optional.of(filter.getSource());
                case UnnestNode unnest -> Optional.of(unnest.getSource());
                case ExchangeNode exchange when isLocalPassThrough(exchange) -> Optional.of(getOnlyElement(exchange.getSources()));
                // Grouped input would lose its order in an exchange
                case AggregationNode aggregation when aggregation.getStep().isOutputPartial() && aggregation.getPreGroupedSymbols().isEmpty() -> Optional.of(aggregation.getSource());
                case LimitNode limit when limit.isPartial() && !limit.isWithTies() && !limit.requiresPreSortedInputs() -> Optional.of(limit.getSource());
                case TopNNode topN when topN.getStep() == TopNNode.Step.PARTIAL -> Optional.of(topN.getSource());
                case JoinNode _, SemiJoinNode _ -> HashJoin.of(node)
                        .filter(join -> findBuildInput(join.build(), ImmutableList.of())
                                .filter(buildInput -> isPlainExchange(buildInput.source(), join.partitioned() ? REPARTITION : REPLICATE))
                                .isPresent())
                        .map(HashJoin::probe);
                default -> Optional.empty();
            };
            if (input.isEmpty()) {
                return ImmutableList.of();
            }
            node = input.orElseThrow();
        }
        return path.add(node).build();
    }

    /**
     * An INNER or LEFT join or a semi join, with its keys in the order of the join criteria.
     */
    private record HashJoin(PlanNode node, PlanNode probe, PlanNode build, List<Symbol> probeKeys, List<Symbol> buildKeys, boolean partitioned)
    {
        static Optional<HashJoin> of(PlanNode node)
        {
            return switch (node) {
                case JoinNode join when (join.getType() == INNER || join.getType() == LEFT) && join.getDistributionType().isPresent() -> Optional.of(new HashJoin(
                        join,
                        join.getLeft(),
                        join.getRight(),
                        join.getCriteria().stream().map(EquiJoinClause::getLeft).collect(toImmutableList()),
                        join.getCriteria().stream().map(EquiJoinClause::getRight).collect(toImmutableList()),
                        join.getDistributionType().orElseThrow() == PARTITIONED));
                case SemiJoinNode join when join.getDistributionType().isPresent() -> Optional.of(new HashJoin(
                        join,
                        join.getSource(),
                        join.getFilteringSource(),
                        ImmutableList.of(join.getSourceJoinSymbol()),
                        ImmutableList.of(join.getFilteringSourceJoinSymbol()),
                        join.getDistributionType().orElseThrow() == SemiJoinNode.DistributionType.PARTITIONED));
                default -> Optional.empty();
            };
        }
    }

    /**
     * The exchange that feeds the build side of a join, and the positions of the build keys in its columns.
     */
    private record BuildInput(RemoteSourceNode source, List<Integer> keyChannels) {}

    private static Optional<BuildInput> findBuildInput(PlanNode build, List<Symbol> buildKeys)
    {
        PlanNode node = build;
        // The key symbols as the current node outputs them
        List<Symbol> keys = buildKeys;
        while (!(node instanceof RemoteSourceNode source)) {
            List<Symbol> outputKeys = keys;
            switch (node) {
                case ProjectNode project -> {
                    if (!outputKeys.stream().allMatch(key -> project.getAssignments().get(key) instanceof Reference)) {
                        return Optional.empty();
                    }
                    keys = outputKeys.stream().map(key -> Symbol.from(project.getAssignments().get(key))).collect(toImmutableList());
                    node = project.getSource();
                }
                case ExchangeNode exchange when isLocalPassThrough(exchange) -> {
                    List<Symbol> inputs = getOnlyElement(exchange.getInputs());
                    keys = outputKeys.stream().map(key -> inputs.get(exchange.getOutputSymbols().indexOf(key))).collect(toImmutableList());
                    node = getOnlyElement(exchange.getSources());
                }
                default -> {
                    return Optional.empty();
                }
            }
        }
        return Optional.of(new BuildInput(source, keys.stream().map(source.getOutputSymbols()::indexOf).collect(toImmutableList())));
    }

    private static List<Type> types(List<Symbol> symbols)
    {
        return symbols.stream().map(Symbol::type).collect(toImmutableList());
    }

    private static boolean isPlainExchange(RemoteSourceNode source, ExchangeNode.Type type)
    {
        return source.getExchangeType() == type && source.getOrderingScheme().isEmpty();
    }

    private static boolean isLocalPassThrough(ExchangeNode exchange)
    {
        return exchange.getScope() == LOCAL && exchange.getType() != REPLICATE && exchange.getOrderingScheme().isEmpty() && exchange.getSources().size() == 1;
    }

    private static boolean isHashPartitioned(PlanFragment fragment)
    {
        return fragment.getOutputPartitioningScheme().getPartitioning().getHandle().equals(FIXED_HASH_DISTRIBUTION);
    }
}
