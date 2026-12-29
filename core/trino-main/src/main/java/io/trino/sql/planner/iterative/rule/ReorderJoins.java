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

package io.trino.sql.planner.iterative.rule;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.VerifyException;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Ordering;
import io.airlift.log.Logger;
import io.trino.Session;
import io.trino.cost.CostComparator;
import io.trino.cost.CostProvider;
import io.trino.cost.PlanCostEstimate;
import io.trino.cost.PlanNodeStatsAndCostSummary;
import io.trino.cost.PlanNodeStatsEstimate;
import io.trino.cost.StatsProvider;
import io.trino.matching.Captures;
import io.trino.matching.Pattern;
import io.trino.metadata.Metadata;
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.IrExpressions.Comparison;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.EqualityInference;
import io.trino.sql.planner.OptimizerConfig.JoinDistributionType;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.iterative.Lookup;
import io.trino.sql.planner.iterative.Rule;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.JoinNode.DistributionType;
import io.trino.sql.planner.plan.JoinNode.EquiJoinClause;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import it.unimi.dsi.fastutil.longs.Long2ObjectMap;
import it.unimi.dsi.fastutil.longs.Long2ObjectOpenHashMap;
import it.unimi.dsi.fastutil.longs.LongArrayList;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Predicate;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Verify.verify;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.SystemSessionProperties.getJoinDistributionType;
import static io.trino.SystemSessionProperties.getJoinReorderingStrategy;
import static io.trino.SystemSessionProperties.getMaxReorderedJoins;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.ir.IrExpressions.matchComparison;
import static io.trino.sql.ir.IrExpressions.mayFail;
import static io.trino.sql.ir.IrUtils.and;
import static io.trino.sql.ir.IrUtils.combineConjuncts;
import static io.trino.sql.ir.IrUtils.extractConjuncts;
import static io.trino.sql.planner.DeterminismEvaluator.isDeterministic;
import static io.trino.sql.planner.EqualityInference.isInferenceCandidate;
import static io.trino.sql.planner.OptimizerConfig.JoinReorderingStrategy.AUTOMATIC;
import static io.trino.sql.planner.SymbolsExtractor.extractAll;
import static io.trino.sql.planner.SymbolsExtractor.extractUnique;
import static io.trino.sql.planner.iterative.rule.DetermineJoinDistributionType.canReplicate;
import static io.trino.sql.planner.iterative.rule.PushProjectionThroughJoin.pushProjectionThroughJoin;
import static io.trino.sql.planner.iterative.rule.ReorderJoins.JoinEnumerationResult.INFINITE_COST_RESULT;
import static io.trino.sql.planner.iterative.rule.ReorderJoins.JoinEnumerationResult.UNKNOWN_COST_RESULT;
import static io.trino.sql.planner.iterative.rule.ReorderJoins.MultiJoinNode.toMultiJoinNode;
import static io.trino.sql.planner.optimizations.QueryCardinalityUtil.isAtMostScalar;
import static io.trino.sql.planner.plan.JoinNode.DistributionType.PARTITIONED;
import static io.trino.sql.planner.plan.JoinNode.DistributionType.REPLICATED;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.plan.Patterns.join;
import static java.util.Objects.requireNonNull;

public class ReorderJoins
        implements Rule<JoinNode>
{
    private static final Logger log = Logger.get(ReorderJoins.class);

    // Join order enumeration is driven by 64-bit masks over the sources, so at most 63 of them can
    // be reordered as one group. JoinNodeFlattener turns max-reordered-joins into that many sources
    // plus one, so the property is bounded to 62 and the enumerator only asserts the invariant.
    private static final int MAX_ENUMERATED_SOURCES = 63;

    // We check that join distribution type is absent because we only want
    // to do this transformation once (reordered joins will have distribution type already set).
    private final Pattern<JoinNode> pattern;

    private final PlannerContext plannerContext;
    private final CostComparator costComparator;

    public ReorderJoins(PlannerContext plannerContext, CostComparator costComparator)
    {
        this.plannerContext = plannerContext;
        this.costComparator = requireNonNull(costComparator, "costComparator is null");
        this.pattern = join().matching(
                joinNode -> joinNode.getDistributionType().isEmpty()
                        && joinNode.getType() == INNER
                        && isDeterministic(joinNode.getFilter().orElse(TRUE)));
    }

    @Override
    public Pattern<JoinNode> getPattern()
    {
        return pattern;
    }

    @Override
    public boolean isEnabled(Session session)
    {
        return getJoinReorderingStrategy(session) == AUTOMATIC;
    }

    @Override
    public Result apply(JoinNode joinNode, Captures captures, Context context)
    {
        // try reorder joins with projection pushdown first
        MultiJoinNode multiJoinNode = toMultiJoinNode(joinNode, context, true, plannerContext.getMetadata());
        JoinEnumerationResult resultWithProjectionPushdown = chooseJoinOrder(multiJoinNode, context);
        if (resultWithProjectionPushdown.getPlanNode().isEmpty()) {
            return Result.empty();
        }

        if (!multiJoinNode.isPushedProjectionThroughJoin()) {
            return Result.ofPlanNode(resultWithProjectionPushdown.getPlanNode().get());
        }

        // try reorder joins without projection pushdown
        multiJoinNode = toMultiJoinNode(joinNode, context, false, plannerContext.getMetadata());
        JoinEnumerationResult resultWithoutProjectionPushdown = chooseJoinOrder(multiJoinNode, context);
        if (resultWithoutProjectionPushdown.getPlanNode().isEmpty()
                || costComparator.compare(context.getSession(), resultWithProjectionPushdown.cost, resultWithoutProjectionPushdown.cost) < 0) {
            return Result.ofPlanNode(resultWithProjectionPushdown.getPlanNode().get());
        }

        return Result.ofPlanNode(resultWithoutProjectionPushdown.getPlanNode().get());
    }

    private JoinEnumerationResult chooseJoinOrder(MultiJoinNode multiJoinNode, Context context)
    {
        JoinEnumerator joinEnumerator = new JoinEnumerator(
                costComparator,
                multiJoinNode.getFilter(),
                multiJoinNode.getSources(),
                context,
                plannerContext);
        return joinEnumerator.choose(multiJoinNode.getOutputSymbols());
    }

    @VisibleForTesting
    static class JoinEnumerator
    {
        private final Session session;
        private final StatsProvider statsProvider;
        private final CostProvider costProvider;
        private final PlannerContext plannerContext;
        // Using Ordering to facilitate rule determinism
        private final Ordering<JoinEnumerationResult> resultComparator;
        private final PlanNodeIdAllocator idAllocator;
        private final EqualityInference allFilterInference;
        private final Lookup lookup;
        private final Context context;

        private final Long2ObjectMap<JoinEnumerationResult> memo = new Long2ObjectOpenHashMap<>();
        private final Long2ObjectMap<Set<Symbol>> memoOutputInferenceSymbols = new Long2ObjectOpenHashMap<>();
        private final Long2ObjectMap<EqualityInference> joinInferences = new Long2ObjectOpenHashMap<>();
        private final Long2ObjectMap<Set<Symbol>> inferenceSymbolsCache = new Long2ObjectOpenHashMap<>();
        private final List<Expression> residuals;
        // sources indexed by their position in the bit masks used to drive the enumeration
        private final List<PlanNode> sources;
        // for each source, the mask of sources it can be joined with directly
        private final long[] neighbors;
        // only symbols referenced by equality inference can appear in join predicates or single-source
        // scope equalities; tracking them separately avoids O(width) set rebuilds per DP partition
        private final Set<Symbol> allInferenceSymbols;
        private final List<Set<Symbol>> sourceInferenceSymbols;
        private final JoinEnumerationResult[] unfilteredSourceResults;
        // populated by choose() for fast O(1) output symbol retention across DP splits
        private Set<Symbol> rootRequiredOutputs;
        private boolean[] sourceAllNonInferenceInRootRequired;
        private List<List<Symbol>> sourceRootOutputs;

        @VisibleForTesting
        JoinEnumerator(CostComparator costComparator, Expression filter, LinkedHashSet<PlanNode> sources, Context context, PlannerContext plannerContext)
        {
            this.context = requireNonNull(context);
            this.session = requireNonNull(context.getSession(), "session is null");
            this.statsProvider = requireNonNull(context.getStatsProvider(), "statsProvider is null");
            this.costProvider = requireNonNull(context.getCostProvider(), "costProvider is null");
            this.plannerContext = requireNonNull(plannerContext, "plannerContext is null");
            this.resultComparator = costComparator.forSession(session).onResultOf(result -> result.cost);
            this.idAllocator = requireNonNull(context.getIdAllocator(), "idAllocator is null");
            this.lookup = requireNonNull(context.getLookup(), "lookup is null");

            ImmutableList.Builder<Expression> residuals = ImmutableList.builder();
            List<Expression> inferenceCandidates = new ArrayList<>();
            for (Expression conjunct : extractConjuncts(filter)) {
                if (isInferenceCandidate(plannerContext, getCharVarcharCoercion(session), conjunct) && !mayFail(plannerContext, getCharVarcharCoercion(session), conjunct)) {
                    inferenceCandidates.add(conjunct);
                }
                else {
                    residuals.add(conjunct);
                }
            }

            this.residuals = residuals.build();
            this.allFilterInference = new EqualityInference(plannerContext, getCharVarcharCoercion(session), inferenceCandidates);
            this.sources = ImmutableList.copyOf(sources);
            checkArgument(this.sources.size() <= MAX_ENUMERATED_SOURCES, "too many sources to enumerate: %s", this.sources.size());
            this.neighbors = buildJoinGraph(this.sources, allFilterInference);

            ImmutableSet.Builder<Symbol> inferenceSymbolsBuilder = ImmutableSet.builder();
            for (Collection<Expression> equalitySet : allFilterInference.getEqualitySets()) {
                for (Expression expression : equalitySet) {
                    inferenceSymbolsBuilder.addAll(extractUnique(expression));
                }
            }
            this.allInferenceSymbols = inferenceSymbolsBuilder.build();

            ImmutableList.Builder<Set<Symbol>> sourceInferenceBuilder = ImmutableList.builderWithExpectedSize(this.sources.size());
            for (int i = 0; i < this.sources.size(); i++) {
                ImmutableSet.Builder<Symbol> perSource = ImmutableSet.builder();
                List<Symbol> sourceOutputSymbols = this.sources.get(i).getOutputSymbols();
                if (!this.allInferenceSymbols.isEmpty()) {
                    for (int j = 0; j < sourceOutputSymbols.size(); j++) {
                        Symbol symbol = sourceOutputSymbols.get(j);
                        if (this.allInferenceSymbols.contains(symbol)) {
                            perSource.add(symbol);
                        }
                    }
                }
                sourceInferenceBuilder.add(perSource.build());
            }
            this.sourceInferenceSymbols = sourceInferenceBuilder.build();
            this.unfilteredSourceResults = new JoinEnumerationResult[this.sources.size()];
        }

        /**
         * Derives the join graph: two sources are adjacent when an equality is known between
         * expressions over their symbols, which is what {@link #createJoin} needs to produce an
         * equi-join clause. Every source referenced by an equivalence class is connected to every
         * other one, because equality is transitive.
         * <p>
         * The graph is deliberately permissive: it connects sources whose symbols merely appear in
         * the same class, even when no plain symbol-to-symbol equality can be derived across a
         * particular cut. Over-approximating only costs a partition that is evaluated and rejected,
         * whereas missing an edge would drop join orders from the search space.
         * <p>
         * No edge is missed because a derived equality only ever equates members of one equality
         * class: whenever {@link #createJoin} can derive an equi-join clause between two sources,
         * some class mentions a symbol of each, and this connects them.
         */
        @VisibleForTesting
        static long[] buildJoinGraph(List<PlanNode> sources, EqualityInference inference)
        {
            Map<Symbol, Integer> sourceIndexes = new HashMap<>();
            for (int index = 0; index < sources.size(); index++) {
                for (Symbol symbol : sources.get(index).getOutputSymbols()) {
                    Integer previous = sourceIndexes.put(symbol, index);
                    checkState(previous == null, "symbol %s is produced by more than one source", symbol);
                }
            }

            long[] neighbors = new long[sources.size()];
            for (Collection<Expression> equalitySet : inference.getEqualitySets()) {
                long referenced = 0;
                for (Expression expression : equalitySet) {
                    for (Symbol symbol : extractUnique(expression)) {
                        Integer index = sourceIndexes.get(symbol);
                        if (index != null) {
                            referenced |= 1L << index;
                        }
                    }
                }

                for (long remaining = referenced; remaining != 0; remaining &= remaining - 1) {
                    int index = Long.numberOfTrailingZeros(remaining);
                    neighbors[index] |= referenced & ~(1L << index);
                }
            }
            return neighbors;
        }

        public JoinEnumerationResult choose(List<Symbol> outputSymbols)
        {
            Set<Symbol> requiredOutputs = ImmutableSet.<Symbol>builder()
                    .addAll(outputSymbols)
                    .addAll(residuals.stream().flatMap(e -> extractAll(e).stream()).toList())
                    .build();
            initRootRequiredOutputs(requiredOutputs);

            JoinEnumerationResult result = chooseJoinOrder(
                    allNodes(sources.size()),
                    intersectSymbols(requiredOutputs, allInferenceSymbols));

            if (result.getPlanNode().isPresent()) {
                PlanNode plan = result.getPlanNode().get();

                if (!residuals.isEmpty()) {
                    plan = new FilterNode(idAllocator.getNextId(), result.getPlanNode().get(), combineConjuncts(residuals));
                }

                result = new JoinEnumerationResult(
                        Optional.of(new ProjectNode(
                                idAllocator.getNextId(),
                                plan,
                                Assignments.builder()
                                        .putIdentities(outputSymbols)
                                        .build())),
                        result.getCost());
            }

            return result;
        }

        private void initRootRequiredOutputs(Set<Symbol> requiredOutputs)
        {
            this.rootRequiredOutputs = requiredOutputs;
            this.sourceAllNonInferenceInRootRequired = new boolean[sources.size()];
            ImmutableList.Builder<List<Symbol>> sourceRootOutputsBuilder = ImmutableList.builderWithExpectedSize(sources.size());
            for (int i = 0; i < sources.size(); i++) {
                List<Symbol> sourceSymbols = sources.get(i).getOutputSymbols();
                boolean allNonInferenceRequired = true;
                boolean allRequired = true;
                for (int j = 0; j < sourceSymbols.size(); j++) {
                    Symbol symbol = sourceSymbols.get(j);
                    if (!requiredOutputs.contains(symbol)) {
                        allRequired = false;
                        if (!allInferenceSymbols.contains(symbol)) {
                            allNonInferenceRequired = false;
                        }
                    }
                }
                sourceAllNonInferenceInRootRequired[i] = allNonInferenceRequired;
                if (allRequired) {
                    sourceRootOutputsBuilder.add(sourceSymbols);
                }
                else {
                    sourceRootOutputsBuilder.add(retainRequired(sourceSymbols, requiredOutputs));
                }
            }
            this.sourceRootOutputs = sourceRootOutputsBuilder.build();
        }

        private JoinEnumerationResult chooseJoinOrder(long nodes, Set<Symbol> requiredInferenceOutputs)
        {
            context.checkTimeoutNotExhausted();

            JoinEnumerationResult bestResult = memo.get(nodes);
            if (bestResult == null) {
                checkState(Long.bitCount(nodes) > 1, "sources size is less than or equal to one");
                ImmutableList.Builder<JoinEnumerationResult> resultBuilder = ImmutableList.builder();
                for (long partition : generatePartitions(nodes, neighbors)) {
                    JoinEnumerationResult result = createJoin(partition, nodes & ~partition, requiredInferenceOutputs);
                    if (result.equals(UNKNOWN_COST_RESULT)) {
                        memo.put(nodes, result);
                        return result;
                    }
                    if (!result.equals(INFINITE_COST_RESULT)) {
                        resultBuilder.add(result);
                    }
                }

                List<JoinEnumerationResult> results = resultBuilder.build();
                if (results.isEmpty()) {
                    memo.put(nodes, INFINITE_COST_RESULT);
                    return INFINITE_COST_RESULT;
                }

                bestResult = resultComparator.min(results);
                memo.put(nodes, bestResult);
                memoOutputInferenceSymbols.put(nodes, intersectSymbols(requiredInferenceOutputs, inferenceSymbols(nodes)));
            }

            bestResult.planNode.ifPresent(planNode -> log.debug("Least cost join was: %s", planNode));
            return bestResult;
        }

        /**
         * Generates the ways of dividing {@code nodes} into two sets, each containing at least one
         * node and each connected in the join graph. Only the set containing the lowest node is
         * returned; the other one is implied by the absent nodes.
         * <p>
         * Requiring both sides to be connected does not remove any join order: a set of sources
         * that is disconnected cannot be joined without a cross join at some level, and
         * {@link #createJoin} rejects those with {@link JoinEnumerationResult#INFINITE_COST_RESULT}.
         * Skipping them turns enumeration of all {@code 2^n} partitions of every subset into an
         * enumeration of the connected subgraph pairs only, which for anything sparser than a clique
         * is dramatically fewer. A clique — the shape that joining several tables on one shared key
         * produces — is not improved at all.
         * <p>
         * Partitions are returned in ascending mask order, which is the order in which a plain
         * enumeration of all subsets would have evaluated them.
         */
        @VisibleForTesting
        static long[] generatePartitions(long nodes, long[] neighbors)
        {
            checkArgument(Long.bitCount(nodes) > 1, "nodes must contain more than one node");

            long seed = Long.lowestOneBit(nodes);
            LongArrayList subgraphs = new LongArrayList();
            subgraphs.add(seed);
            expandConnectedSubgraphs(seed, seed, nodes, neighbors, subgraphs);

            LongArrayList partitions = new LongArrayList();
            for (int i = 0; i < subgraphs.size(); i++) {
                long subgraph = subgraphs.getLong(i);
                long complement = nodes & ~subgraph;
                // the complement is reachable from the subgraph unless nodes itself is disconnected,
                // which can only happen for the complete set of sources
                if (complement != 0 && (neighborhood(subgraph, neighbors) & complement) != 0 && isConnected(complement, neighbors)) {
                    partitions.add(subgraph);
                }
            }

            long[] result = partitions.toLongArray();
            Arrays.sort(result);
            return result;
        }

        /**
         * Grows a connected subgraph by every non-empty subset of its neighborhood, recursively.
         * Nodes already offered as growth candidates are excluded from deeper levels, so that every
         * connected subgraph containing the initial one is produced exactly once.
         */
        private static void expandConnectedSubgraphs(long subgraph, long excluded, long nodes, long[] neighbors, LongArrayList result)
        {
            long candidates = neighborhood(subgraph, neighbors) & nodes & ~excluded;
            for (long subset = candidates; subset != 0; subset = (subset - 1) & candidates) {
                result.add(subgraph | subset);
            }
            for (long subset = candidates; subset != 0; subset = (subset - 1) & candidates) {
                expandConnectedSubgraphs(subgraph | subset, excluded | candidates, nodes, neighbors, result);
            }
        }

        private static long neighborhood(long nodes, long[] neighbors)
        {
            long result = 0;
            for (long remaining = nodes; remaining != 0; remaining &= remaining - 1) {
                result |= neighbors[Long.numberOfTrailingZeros(remaining)];
            }
            return result & ~nodes;
        }

        @VisibleForTesting
        static boolean isConnected(long nodes, long[] neighbors)
        {
            long reached = Long.lowestOneBit(nodes);
            long frontier = reached;
            while (frontier != 0) {
                frontier = neighborhood(reached, neighbors) & nodes;
                reached |= frontier;
            }
            return reached == nodes;
        }

        private static long allNodes(int count)
        {
            return (1L << count) - 1;
        }

        @VisibleForTesting
        JoinEnumerationResult createJoinAccordingToPartitioning(long nodes, Set<Symbol> requiredOutputs, long partitioning)
        {
            if (rootRequiredOutputs == null) {
                initRootRequiredOutputs(requiredOutputs);
            }
            return createJoin(partitioning, nodes & ~partitioning, intersectSymbols(requiredOutputs, allInferenceSymbols));
        }

        private JoinEnumerationResult createJoin(long leftSources, long rightSources, Set<Symbol> requiredInferenceOutputs)
        {
            Set<Symbol> leftInferenceSymbols = inferenceSymbols(leftSources);
            Set<Symbol> rightInferenceSymbols = inferenceSymbols(rightSources);

            List<Expression> joinPredicates = getJoinPredicates(leftSources | rightSources, leftInferenceSymbols);
            ImmutableList.Builder<EquiJoinClause> joinConditionsBuilder = ImmutableList.builder();
            ImmutableList.Builder<Expression> joinFiltersBuilder = ImmutableList.builder();
            for (int i = 0; i < joinPredicates.size(); i++) {
                Expression predicate = joinPredicates.get(i);
                Optional<Comparison.Equal> equality = asJoinEqualityCondition(predicate);
                if (equality.isPresent()) {
                    joinConditionsBuilder.add(toEquiJoinClause(equality.get(), leftInferenceSymbols));
                }
                else {
                    joinFiltersBuilder.add(predicate);
                }
            }
            List<EquiJoinClause> joinConditions = joinConditionsBuilder.build();
            if (joinConditions.isEmpty()) {
                return INFINITE_COST_RESULT;
            }
            List<Expression> joinFilters = joinFiltersBuilder.build();

            JoinEnumerationResult leftResult = getJoinSourceLazy(leftSources, leftInferenceSymbols, requiredInferenceOutputs, joinPredicates);
            if (leftResult.equals(UNKNOWN_COST_RESULT)) {
                return UNKNOWN_COST_RESULT;
            }
            if (leftResult.equals(INFINITE_COST_RESULT)) {
                return INFINITE_COST_RESULT;
            }

            PlanNode left = leftResult.planNode.orElseThrow(() -> new VerifyException("Plan node is not present"));

            JoinEnumerationResult rightResult = getJoinSourceLazy(rightSources, rightInferenceSymbols, requiredInferenceOutputs, joinPredicates);
            if (rightResult.equals(UNKNOWN_COST_RESULT)) {
                return UNKNOWN_COST_RESULT;
            }
            if (rightResult.equals(INFINITE_COST_RESULT)) {
                return INFINITE_COST_RESULT;
            }

            PlanNode right = rightResult.planNode.orElseThrow(() -> new VerifyException("Plan node is not present"));

            List<Symbol> leftOutputSymbols = retainRequiredForChild(leftSources, left, leftInferenceSymbols, requiredInferenceOutputs);
            List<Symbol> rightOutputSymbols = retainRequiredForChild(rightSources, right, rightInferenceSymbols, requiredInferenceOutputs);

            return setJoinNodeProperties(new JoinNode(
                    idAllocator.getNextId(),
                    INNER,
                    left,
                    right,
                    joinConditions,
                    leftOutputSymbols,
                    rightOutputSymbols,
                    false,
                    joinFilters.isEmpty() ? Optional.empty() : Optional.of(and(joinFilters)),
                    Optional.empty(),
                    Optional.empty(),
                    ImmutableMap.of(),
                    Optional.empty()));
        }

        private JoinEnumerationResult getJoinSourceLazy(
                long childSources,
                Set<Symbol> childInferenceSymbols,
                Set<Symbol> parentRequiredInferenceOutputs,
                List<Expression> joinPredicates)
        {
            if (Long.bitCount(childSources) > 1) {
                JoinEnumerationResult cached = memo.get(childSources);
                if (cached != null) {
                    return cached;
                }
            }

            ImmutableSet.Builder<Symbol> childRequired = ImmutableSet.builder();
            for (Symbol symbol : parentRequiredInferenceOutputs) {
                if (childInferenceSymbols.contains(symbol)) {
                    childRequired.add(symbol);
                }
            }
            for (Symbol symbol : extractUnique(joinPredicates)) {
                if (childInferenceSymbols.contains(symbol)) {
                    childRequired.add(symbol);
                }
            }
            return getJoinSource(childSources, childRequired.build());
        }

        private List<Symbol> retainRequiredForChild(
                long childSources,
                PlanNode child,
                Set<Symbol> childInferenceSymbols,
                Set<Symbol> requiredInferenceOutputs)
        {
            List<Symbol> childOutputs = child.getOutputSymbols();
            if (Long.bitCount(childSources) > 1) {
                // Every non-inference symbol output by a DP JoinNode is already in rootRequiredOutputs.
                // Only inference symbols present in the child and absent from requiredInferenceOutputs can be dropped.
                Set<Symbol> presentInference = memoOutputInferenceSymbols.getOrDefault(childSources, childInferenceSymbols);
                Symbol singleDropped = null;
                Set<Symbol> multiDropped = null;
                for (Symbol symbol : presentInference) {
                    if (!requiredInferenceOutputs.contains(symbol)) {
                        if (singleDropped == null) {
                            singleDropped = symbol;
                        }
                        else {
                            if (multiDropped == null) {
                                multiDropped = new LinkedHashSet<>();
                                multiDropped.add(singleDropped);
                            }
                            multiDropped.add(symbol);
                        }
                    }
                }
                if (singleDropped == null) {
                    return childOutputs;
                }
                if (multiDropped == null) {
                    return dropSingleSymbol(childOutputs, singleDropped);
                }
                return dropSymbols(childOutputs, multiDropped);
            }

            int sourceIndex = Long.numberOfTrailingZeros(childSources);
            if (sourceAllNonInferenceInRootRequired[sourceIndex] && requiredInferenceOutputs.containsAll(childInferenceSymbols)) {
                return childOutputs;
            }
            boolean extraInferenceRequired = false;
            for (Symbol symbol : childInferenceSymbols) {
                if (requiredInferenceOutputs.contains(symbol) && !rootRequiredOutputs.contains(symbol)) {
                    extraInferenceRequired = true;
                    break;
                }
            }
            if (!extraInferenceRequired) {
                return sourceRootOutputs.get(sourceIndex);
            }
            return retainRequired(childOutputs, rootRequiredOutputs, requiredInferenceOutputs);
        }

        private static List<Symbol> dropSingleSymbol(List<Symbol> symbols, Symbol toDrop)
        {
            int index = symbols.indexOf(toDrop);
            if (index < 0) {
                return symbols;
            }
            int size = symbols.size();
            ImmutableList.Builder<Symbol> result = ImmutableList.builderWithExpectedSize(size - 1);
            if (index > 0) {
                result.addAll(symbols.subList(0, index));
            }
            if (index + 1 < size) {
                result.addAll(symbols.subList(index + 1, size));
            }
            return result.build();
        }

        private static List<Symbol> dropSymbols(List<Symbol> symbols, Set<Symbol> toDrop)
        {
            ImmutableList.Builder<Symbol> result = ImmutableList.builderWithExpectedSize(symbols.size());
            boolean droppedAny = false;
            for (int i = 0; i < symbols.size(); i++) {
                Symbol symbol = symbols.get(i);
                if (!toDrop.contains(symbol)) {
                    result.add(symbol);
                }
                else {
                    droppedAny = true;
                }
            }
            return droppedAny ? result.build() : symbols;
        }

        private static List<Symbol> retainRequired(List<Symbol> symbols, Set<Symbol> requiredOutputs)
        {
            ImmutableList.Builder<Symbol> required = ImmutableList.builderWithExpectedSize(symbols.size());
            for (int i = 0; i < symbols.size(); i++) {
                Symbol symbol = symbols.get(i);
                if (requiredOutputs.contains(symbol)) {
                    required.add(symbol);
                }
            }
            return required.build();
        }

        private static List<Symbol> retainRequired(List<Symbol> symbols, Set<Symbol> rootRequired, Set<Symbol> requiredInference)
        {
            ImmutableList.Builder<Symbol> required = ImmutableList.builderWithExpectedSize(symbols.size());
            boolean droppedAny = false;
            for (int i = 0; i < symbols.size(); i++) {
                Symbol symbol = symbols.get(i);
                if (rootRequired.contains(symbol) || requiredInference.contains(symbol)) {
                    required.add(symbol);
                }
                else {
                    droppedAny = true;
                }
            }
            return droppedAny ? required.build() : symbols;
        }

        private static Set<Symbol> intersectSymbols(Set<Symbol> a, Set<Symbol> b)
        {
            if (a.isEmpty() || b.isEmpty()) {
                return ImmutableSet.of();
            }
            Set<Symbol> smaller = a.size() <= b.size() ? a : b;
            Set<Symbol> larger = a.size() <= b.size() ? b : a;
            ImmutableSet.Builder<Symbol> result = ImmutableSet.builder();
            for (Symbol symbol : smaller) {
                if (larger.contains(symbol)) {
                    result.add(symbol);
                }
            }
            return result.build();
        }

        private List<Expression> getJoinPredicates(long nodes, Set<Symbol> leftInferenceSymbols)
        {
            // TODO: make generateEqualitiesPartitionedBy take left and right scope
            return joinInference(nodes).generateEqualitiesPartitionedBy(leftInferenceSymbols).scopeStraddlingEqualities();
        }

        /**
         * The equalities available to join a set of sources depend only on which sources are
         * present, not on how they are split. Every partition of a set would otherwise re-derive
         * them, and building an inference is far from free.
         */
        private EqualityInference joinInference(long nodes)
        {
            return joinInferences.computeIfAbsent(nodes, mask ->
                    new EqualityInference(plannerContext, getCharVarcharCoercion(session), allFilterInference.generateScopeEqualities(inferenceSymbols(mask))));
        }

        private Set<Symbol> inferenceSymbols(long nodes)
        {
            return inferenceSymbolsCache.computeIfAbsent(nodes, mask -> {
                if (Long.bitCount(mask) == 1) {
                    return sourceInferenceSymbols.get(Long.numberOfTrailingZeros(mask));
                }
                ImmutableSet.Builder<Symbol> symbols = ImmutableSet.builder();
                for (long remaining = mask; remaining != 0; remaining &= remaining - 1) {
                    symbols.addAll(sourceInferenceSymbols.get(Long.numberOfTrailingZeros(remaining)));
                }
                return symbols.build();
            });
        }

        private JoinEnumerationResult getJoinSource(long nodes, Set<Symbol> requiredInferenceOutputs)
        {
            if (Long.bitCount(nodes) == 1) {
                int sourceIndex = Long.numberOfTrailingZeros(nodes);
                PlanNode planNode = sources.get(sourceIndex);
                Expression filter = combineConjuncts(allFilterInference.generateScopeEqualities(requiredInferenceOutputs));
                if (TRUE.equals(filter)) {
                    JoinEnumerationResult cached = unfilteredSourceResults[sourceIndex];
                    if (cached == null) {
                        cached = createJoinEnumerationResult(planNode);
                        unfilteredSourceResults[sourceIndex] = cached;
                    }
                    return cached;
                }
                planNode = new FilterNode(idAllocator.getNextId(), planNode, filter);
                return createJoinEnumerationResult(planNode);
            }
            return chooseJoinOrder(nodes, requiredInferenceOutputs);
        }

        private static Optional<Comparison.Equal> asJoinEqualityCondition(Expression expression)
        {
            if (matchComparison(expression) instanceof Comparison.Equal(Reference left, Reference right)) {
                return Optional.of(new Comparison.Equal(left, right));
            }
            return Optional.empty();
        }

        private static EquiJoinClause toEquiJoinClause(Comparison.Equal equality, Set<Symbol> leftSymbols)
        {
            Symbol leftSymbol = Symbol.from(equality.left());
            Symbol rightSymbol = Symbol.from(equality.right());
            EquiJoinClause equiJoinClause = new EquiJoinClause(leftSymbol, rightSymbol);
            return leftSymbols.contains(leftSymbol) ? equiJoinClause : equiJoinClause.flip();
        }

        private JoinEnumerationResult setJoinNodeProperties(JoinNode joinNode)
        {
            if (isAtMostScalar(joinNode.getRight(), lookup)) {
                return createJoinEnumerationResult(joinNode.withDistributionType(REPLICATED));
            }
            if (isAtMostScalar(joinNode.getLeft(), lookup)) {
                return createJoinEnumerationResult(joinNode.flipChildren().withDistributionType(REPLICATED));
            }
            List<JoinEnumerationResult> possibleJoinNodes = getPossibleJoinNodes(joinNode, getJoinDistributionType(session));
            verify(!possibleJoinNodes.isEmpty(), "possibleJoinNodes is empty");
            for (JoinEnumerationResult possibleJoinNode : possibleJoinNodes) {
                if (possibleJoinNode.equals(UNKNOWN_COST_RESULT)) {
                    return UNKNOWN_COST_RESULT;
                }
            }
            return resultComparator.min(possibleJoinNodes);
        }

        private List<JoinEnumerationResult> getPossibleJoinNodes(JoinNode joinNode, JoinDistributionType distributionType)
        {
            checkArgument(joinNode.getType() == INNER, "unexpected join node type: %s", joinNode.getType());

            JoinNode flipped = joinNode.flipChildren();

            if (joinNode.isCrossJoin()) {
                return getPossibleJoinNodes(joinNode, flipped, REPLICATED);
            }

            return switch (distributionType) {
                case PARTITIONED -> getPossibleJoinNodes(joinNode, flipped, PARTITIONED);
                case BROADCAST -> getPossibleJoinNodes(joinNode, flipped, REPLICATED);
                case AUTOMATIC -> ImmutableList.<JoinEnumerationResult>builder()
                        .addAll(getPossibleJoinNodes(joinNode, flipped, PARTITIONED))
                        .addAll(getPossibleJoinNodes(joinNode, flipped, REPLICATED, node -> canReplicate(node, context)))
                        .build();
            };
        }

        private List<JoinEnumerationResult> getPossibleJoinNodes(JoinNode joinNode, JoinNode flipped, DistributionType distributionType)
        {
            return getPossibleJoinNodes(joinNode, flipped, distributionType, _ -> true);
        }

        private List<JoinEnumerationResult> getPossibleJoinNodes(JoinNode joinNode, JoinNode flipped, DistributionType distributionType, Predicate<JoinNode> isAllowed)
        {
            ImmutableList.Builder<JoinEnumerationResult> results = ImmutableList.builder();
            for (JoinNode node : ImmutableList.of(joinNode.withDistributionType(distributionType), flipped.withDistributionType(distributionType))) {
                if (isAllowed.test(node)) {
                    results.add(createJoinEnumerationResult(node));
                }
            }
            return results.build();
        }

        private JoinEnumerationResult createJoinEnumerationResult(JoinNode joinNode)
        {
            PlanCostEstimate costEstimate = costProvider.getCost(joinNode);
            PlanNodeStatsEstimate statsEstimate = statsProvider.getStats(joinNode);
            return JoinEnumerationResult.createJoinEnumerationResult(
                    Optional.of(joinNode.withReorderJoinStatsAndCost(new PlanNodeStatsAndCostSummary(
                            statsEstimate.getOutputRowCount(),
                            statsEstimate.getOutputSizeInBytes(joinNode.getOutputSymbols()),
                            costEstimate.getCpuCost(),
                            costEstimate.getMaxMemory(),
                            costEstimate.getNetworkCost()))),
                    costEstimate);
        }

        private JoinEnumerationResult createJoinEnumerationResult(PlanNode planNode)
        {
            return JoinEnumerationResult.createJoinEnumerationResult(Optional.of(planNode), costProvider.getCost(planNode));
        }
    }

    /**
     * This class represents a set of inner joins that can be executed in any order.
     */
    @VisibleForTesting
    static class MultiJoinNode
    {
        // Use a linked hash set to ensure optimizer is deterministic
        private final LinkedHashSet<PlanNode> sources;
        private final Expression filter;
        private final List<Symbol> outputSymbols;
        private final boolean pushedProjectionThroughJoin;

        MultiJoinNode(LinkedHashSet<PlanNode> sources, Expression filter, List<Symbol> outputSymbols, boolean pushedProjectionThroughJoin)
        {
            requireNonNull(sources, "sources is null");
            checkArgument(sources.size() > 1, "sources size is <= 1");
            requireNonNull(filter, "filter is null");
            requireNonNull(outputSymbols, "outputSymbols is null");

            this.sources = sources;
            this.filter = filter;
            this.outputSymbols = ImmutableList.copyOf(outputSymbols);
            this.pushedProjectionThroughJoin = pushedProjectionThroughJoin;

            List<Symbol> inputSymbols = sources.stream().flatMap(source -> source.getOutputSymbols().stream()).collect(toImmutableList());
            checkArgument(inputSymbols.containsAll(outputSymbols), "inputs do not contain all output symbols");
        }

        public Expression getFilter()
        {
            return filter;
        }

        public LinkedHashSet<PlanNode> getSources()
        {
            return sources;
        }

        public List<Symbol> getOutputSymbols()
        {
            return outputSymbols;
        }

        public boolean isPushedProjectionThroughJoin()
        {
            return pushedProjectionThroughJoin;
        }

        public static Builder builder()
        {
            return new Builder();
        }

        @Override
        public int hashCode()
        {
            return Objects.hash(sources, ImmutableSet.copyOf(extractConjuncts(filter)), outputSymbols, pushedProjectionThroughJoin);
        }

        @Override
        public boolean equals(Object obj)
        {
            if (!(obj instanceof MultiJoinNode other)) {
                return false;
            }

            return this.sources.equals(other.sources)
                    && ImmutableSet.copyOf(extractConjuncts(this.filter)).equals(ImmutableSet.copyOf(extractConjuncts(other.filter)))
                    && this.outputSymbols.equals(other.outputSymbols)
                    && this.pushedProjectionThroughJoin == other.pushedProjectionThroughJoin;
        }

        static MultiJoinNode toMultiJoinNode(JoinNode joinNode, Context context, boolean pushProjectionsThroughJoin, Metadata metadata)
        {
            return toMultiJoinNode(
                    joinNode,
                    context.getLookup(),
                    context.getIdAllocator(),
                    getMaxReorderedJoins(context.getSession()),
                    pushProjectionsThroughJoin,
                    context.getSession(),
                    metadata);
        }

        static MultiJoinNode toMultiJoinNode(
                JoinNode joinNode,
                Lookup lookup,
                PlanNodeIdAllocator planNodeIdAllocator,
                int joinLimit,
                boolean pushProjectionsThroughJoin,
                Session session,
                Metadata metadata)
        {
            // the number of sources is the number of joins + 1
            return new JoinNodeFlattener(joinNode, lookup, planNodeIdAllocator, joinLimit + 1, pushProjectionsThroughJoin, session, metadata)
                    .toMultiJoinNode();
        }

        private static class JoinNodeFlattener
        {
            private final Lookup lookup;
            private final PlanNodeIdAllocator planNodeIdAllocator;

            private final LinkedHashSet<PlanNode> sources = new LinkedHashSet<>();
            private final List<Expression> filters = new ArrayList<>();
            private final List<Symbol> outputSymbols;
            private final boolean pushProjectionsThroughJoin;
            private final Session session;
            private final Metadata metadata;

            // if projection was pushed through join during join graph flattening?
            private boolean pushedProjectionThroughJoin;

            JoinNodeFlattener(
                    JoinNode node,
                    Lookup lookup,
                    PlanNodeIdAllocator planNodeIdAllocator,
                    int sourceLimit,
                    boolean pushProjectionsThroughJoin,
                    Session session,
                    Metadata metadata)
            {
                requireNonNull(node, "node is null");
                checkState(node.getType() == INNER, "join type must be INNER");
                this.outputSymbols = node.getOutputSymbols();
                this.lookup = requireNonNull(lookup, "lookup is null");
                this.planNodeIdAllocator = requireNonNull(planNodeIdAllocator, "planNodeIdAllocator is null");
                this.pushProjectionsThroughJoin = pushProjectionsThroughJoin;
                this.session = requireNonNull(session, "session is null");
                this.metadata = requireNonNull(metadata, "metadata is null");

                flattenNode(node, sourceLimit);
            }

            private void flattenNode(PlanNode node, int limit)
            {
                PlanNode resolved = lookup.resolve(node);

                if (resolved instanceof ProjectNode projectNode) {
                    if (!pushProjectionsThroughJoin) {
                        sources.add(node);
                        return;
                    }

                    Optional<PlanNode> rewrittenNode = pushProjectionThroughJoin(projectNode, lookup, planNodeIdAllocator);
                    if (rewrittenNode.isEmpty()) {
                        sources.add(node);
                        return;
                    }

                    pushedProjectionThroughJoin = true;
                    flattenNode(rewrittenNode.get(), limit);
                    return;
                }

                // (limit - 2) because you need to account for adding left and right side
                if (!(resolved instanceof JoinNode joinNode) || (sources.size() > (limit - 2))) {
                    sources.add(node);
                    return;
                }

                if (joinNode.getType() != INNER || !isDeterministic(joinNode.getFilter().orElse(TRUE)) || joinNode.getDistributionType().isPresent()) {
                    sources.add(node);
                    return;
                }

                // we set the left limit to limit - 1 to account for the node on the right
                flattenNode(joinNode.getLeft(), limit - 1);
                flattenNode(joinNode.getRight(), limit);
                joinNode.getCriteria().stream()
                        .map(clause -> clause.toExpression(metadata, getCharVarcharCoercion(session)))
                        .forEach(filters::add);
                joinNode.getFilter().ifPresent(filters::add);
            }

            MultiJoinNode toMultiJoinNode()
            {
                return new MultiJoinNode(sources, and(filters), outputSymbols, pushedProjectionThroughJoin);
            }
        }

        static class Builder
        {
            private List<PlanNode> sources;
            private Expression filter;
            private List<Symbol> outputSymbols;

            public Builder setSources(PlanNode... sources)
            {
                this.sources = ImmutableList.copyOf(sources);
                return this;
            }

            public Builder setFilter(Expression filter)
            {
                this.filter = filter;
                return this;
            }

            public Builder setOutputSymbols(Symbol... outputSymbols)
            {
                this.outputSymbols = ImmutableList.copyOf(outputSymbols);
                return this;
            }

            public MultiJoinNode build()
            {
                return new MultiJoinNode(new LinkedHashSet<>(sources), filter, outputSymbols, false);
            }
        }
    }

    @VisibleForTesting
    static class JoinEnumerationResult
    {
        static final JoinEnumerationResult UNKNOWN_COST_RESULT = new JoinEnumerationResult(Optional.empty(), PlanCostEstimate.unknown());
        static final JoinEnumerationResult INFINITE_COST_RESULT = new JoinEnumerationResult(Optional.empty(), PlanCostEstimate.infinite());

        private final Optional<PlanNode> planNode;
        private final PlanCostEstimate cost;

        private JoinEnumerationResult(Optional<PlanNode> planNode, PlanCostEstimate cost)
        {
            this.planNode = requireNonNull(planNode, "planNode is null");
            this.cost = requireNonNull(cost, "cost is null");
            checkArgument(((cost.hasUnknownComponents() || cost.equals(PlanCostEstimate.infinite())) && planNode.isEmpty())
                            || ((!cost.hasUnknownComponents() || !cost.equals(PlanCostEstimate.infinite())) && planNode.isPresent()),
                    "planNode should be present if and only if cost is known");
        }

        public Optional<PlanNode> getPlanNode()
        {
            return planNode;
        }

        public PlanCostEstimate getCost()
        {
            return cost;
        }

        static JoinEnumerationResult createJoinEnumerationResult(Optional<PlanNode> planNode, PlanCostEstimate cost)
        {
            if (cost.hasUnknownComponents()) {
                return UNKNOWN_COST_RESULT;
            }
            if (cost.equals(PlanCostEstimate.infinite())) {
                return INFINITE_COST_RESULT;
            }
            return new JoinEnumerationResult(planNode, cost);
        }
    }
}
