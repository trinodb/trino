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
package io.trino.sql.planner.v2.normalization;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.OrderingScheme;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.optimizations.Cardinality;
import io.trino.sql.planner.optimizations.SymbolMapper;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.DistinctLimitNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.LimitNode;
import io.trino.sql.planner.plan.MarkDistinctNode;
import io.trino.sql.planner.plan.OffsetNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.SampleNode;
import io.trino.sql.planner.plan.SemiJoinNode;
import io.trino.sql.planner.plan.SortNode;
import io.trino.sql.planner.plan.TopNNode;
import io.trino.sql.planner.plan.UnionNode;
import io.trino.sql.planner.plan.ValuesNode;
import io.trino.sql.planner.rewrite.Dereferences;
import io.trino.sql.planner.rewrite.PlanNodeRewrites;

import java.util.List;
import java.util.Optional;
import java.util.Set;

import static com.google.common.math.LongMath.saturatedAdd;
import static io.trino.sql.planner.optimizations.QueryCardinalityUtil.extractCardinality;
import static io.trino.sql.planner.optimizations.QueryCardinalityUtil.extractTotalCardinality;
import static io.trino.sql.planner.plan.AggregationNode.singleGroupingSet;
import static io.trino.sql.planner.plan.JoinType.LEFT;
import static io.trino.sql.planner.plan.JoinType.RIGHT;
import static java.lang.Math.addExact;
import static java.util.function.Predicate.isEqual;

/**
 * Merges, removes and moves down the nodes that limit, sort and sample rows.
 */
final class LimitCleanup
{
    private LimitCleanup() {}

    static Optional<PlanNode> simplify(LimitNode limit, NormalizationContext context)
    {
        Optional<PlanNode> result = removeLimit(limit, context);
        if (result.isPresent()) {
            return result;
        }
        // The projection only drops columns, so it does not keep the limit from what is below
        if (limit.getSource() instanceof ProjectNode project && project.isIdentity()) {
            return simplify((LimitNode) limit.replaceChildren(ImmutableList.of(project.getSource())), context)
                    .map(simplified -> project.replaceChildren(ImmutableList.of(simplified)));
        }
        boolean preSorted = limit.requiresPreSortedInputs();
        if (limit.isWithTies()) {
            return switch (limit.getSource()) {
                case TopNNode topN -> mergeWithTopN(limit, topN);
                case SortNode sort when !preSorted -> removeSortBelowLimitWithTies(limit, sort);
                case ProjectNode project -> pushThroughProject(limit, project);
                case OffsetNode offset -> pushThroughOffset(limit, offset);
                case MarkDistinctNode markDistinct -> pushThroughMarkDistinct(limit, markDistinct);
                case SemiJoinNode semiJoin -> pushThroughSemiJoin(limit, semiJoin);
                default -> Optional.empty();
            };
        }
        return switch (limit.getSource()) {
            case LimitNode child -> mergeLimits(limit, child);
            case SortNode sort -> mergeWithSort(limit, sort);
            case TopNNode topN -> mergeWithTopN(limit, topN);
            case ProjectNode project -> pushThroughProject(limit, project);
            case AggregationNode aggregation when !preSorted && aggregation.producesDistinctRows() -> mergeWithDistinct(limit, aggregation);
            case OffsetNode offset -> pushThroughOffset(limit, offset);
            case MarkDistinctNode markDistinct -> pushThroughMarkDistinct(limit, markDistinct);
            case JoinNode join -> pushThroughOuterJoin(limit, join, context);
            case SemiJoinNode semiJoin -> pushThroughSemiJoin(limit, semiJoin);
            case UnionNode union when !preSorted -> pushThroughUnion(limit, union, context);
            default -> Optional.empty();
        };
    }

    static Optional<PlanNode> simplify(OffsetNode offset)
    {
        return removeOffset(offset)
                .or(() -> offset.getSource() instanceof ProjectNode project ? Optional.of(PlanNodeRewrites.transpose(offset, project)) : Optional.empty());
    }

    static Optional<PlanNode> simplify(SampleNode sample)
    {
        if (sample.getSampleRatio() == 1) {
            return Optional.of(sample.getSource());
        }
        if (sample.getSampleRatio() == 0) {
            return Optional.of(new ValuesNode(sample.getId(), sample.getOutputSymbols()));
        }
        return Optional.empty();
    }

    private static Optional<PlanNode> pushThroughOffset(LimitNode parent, OffsetNode child)
    {
        if (parent.isWithTies() && !(child.getSource() instanceof SortNode sort && sort.getOrderingScheme().equals(parent.getTiesResolvingScheme().orElseThrow()))) {
            // The offset skips the first rows of another order, so they are not the first rows of the limit
            return Optional.empty();
        }
        long count;
        try {
            count = addExact(parent.getCount(), child.getCount());
        }
        catch (ArithmeticException e) {
            return Optional.empty();
        }

        return Optional.of(
                child.replaceChildren(ImmutableList.of(
                        new LimitNode(
                                parent.getId(),
                                child.getSource(),
                                count,
                                parent.getTiesResolvingScheme(),
                                parent.isPartial(),
                                parent.getPreSortedInputs()))));
    }

    /**
     * Handles both LimitNode with ties and LimitNode without ties.
     * The parent LimitNode is without ties.
     * <p>
     * If the child LimitNode is without ties, both nodes are merged
     * into a single LimitNode with row count being the minimum
     * of their row counts:
     * </p>
     * <pre>
     *    - Limit (3)
     *       - Limit (5)
     * </pre>
     * is transformed into:
     * <pre>
     *     - Limit (3)
     * </pre>
     * <p>
     * If the child LimitNode is with ties, it returns the first rows
     * of an order, and its source does not have to be sorted. The
     * parent LimitNode becomes a TopNNode with that order.
     * If parent row count is lower or equal to child row count,
     * child node is removed from the plan:
     * </p>
     * <pre>
     *     - Limit (3)
     *        - Limit (5, withTies)
     * </pre>
     * is transformed into:
     * <pre>
     *     - TopN (3)
     * </pre>
     * <p>
     * If parent row count is greater than child row count, both nodes
     * remain in the plan, but they are rearranged in the way that
     * the LimitNode with ties is the root:
     * </p>
     * <pre>
     *     - Limit (5)
     *        - Limit (3, withTies)
     * </pre>
     * is transformed into:
     * <pre>
     *     - Limit (3, withTies)
     *        - TopN (5)
     * </pre>
     */
    private static Optional<PlanNode> mergeLimits(LimitNode parent, LimitNode child)
    {
        List<Symbol> sortedInputs = ImmutableList.of();
        if (child.requiresPreSortedInputs()) {
            sortedInputs = child.getPreSortedInputs();
        }
        else if (parent.requiresPreSortedInputs()) {
            sortedInputs = parent.getPreSortedInputs();
        }

        // parent and child are without ties
        if (!child.isWithTies()) {
            return Optional.of(
                    new LimitNode(
                            parent.getId(),
                            child.getSource(),
                            Math.min(parent.getCount(), child.getCount()),
                            parent.getTiesResolvingScheme(),
                            parent.isPartial(),
                            sortedInputs));
        }

        // parent is without ties and child is with ties
        TopNNode topN = new TopNNode(
                parent.getId(),
                child.getSource(),
                parent.getCount(),
                child.getTiesResolvingScheme().orElseThrow(),
                TopNNode.Step.SINGLE);
        return Optional.of(parent.getCount() > child.getCount() ? child.replaceChildren(ImmutableList.of(topN)) : topN);
    }

    private static Optional<PlanNode> mergeWithSort(LimitNode parent, SortNode child)
    {
        return Optional.of(
                new TopNNode(
                        parent.getId(),
                        child.getSource(),
                        parent.getCount(),
                        child.getOrderingScheme(),
                        // The sort has all rows, even if the limit is partial
                        TopNNode.Step.SINGLE));
    }

    /**
     * Handles both LimitNode with ties and LimitNode without ties.
     * In the case of LimitNode with ties, the LimitNode is removed
     * if only its row count equals or exceeds TopNNode's row count:
     * <pre>
     *     - Limit (5, with ties)
     *        - TopN (3)
     * </pre>
     * is transformed into:
     * <pre>
     *     - TopN (3)
     * </pre>
     * In the case of LimitNode without ties, the LimitNode is removed,
     * and the TopNNode's row count is updated to minimum row count
     * of both nodes:
     * <pre>
     *     - Limit (3)
     *        - TopN (5)
     * </pre>
     * is transformed into:
     * <pre>
     *     - TopN (3)
     * </pre>
     */
    private static Optional<PlanNode> mergeWithTopN(LimitNode parent, TopNNode child)
    {
        if (parent.isWithTies()) {
            if (parent.getCount() < child.getCount()) {
                return Optional.empty();
            }
            return Optional.of(child);
        }

        return Optional.of(
                new TopNNode(
                        parent.getId(),
                        child.getSource(),
                        Math.min(parent.getCount(), child.getCount()),
                        child.getOrderingScheme(),
                        // The first rows of each part would not be the first rows, even if the limit is partial
                        child.getStep()));
    }

    private static Optional<PlanNode> mergeWithDistinct(LimitNode parent, AggregationNode child)
    {
        return Optional.of(
                new DistinctLimitNode(
                        parent.getId(),
                        child.getSource(),
                        parent.getCount(),
                        false,
                        child.getGroupingKeys()));
    }

    /**
     * Remove Limit node when the subplan is guaranteed to produce fewer rows than the limit and
     * replace the plan with empty values if the limit count is 0.
     * A limit with ties also sorts its rows, so a Sort node replaces it.
     */
    private static Optional<PlanNode> removeLimit(LimitNode limit, NormalizationContext context)
    {
        if (limit.getCount() == 0) {
            return Optional.of(new ValuesNode(limit.getId(), limit.getOutputSymbols()));
        }
        Cardinality sourceCardinality = extractTotalCardinality(limit.getSource());
        if (!sourceCardinality.isAtMost(limit.getCount())) {
            return Optional.empty();
        }
        if (limit.isWithTies() && !sourceCardinality.isAtMostScalar()) {
            return Optional.of(new SortNode(context.idAllocator().getNextId(), limit.getSource(), limit.getTiesResolvingScheme().orElseThrow(), false));
        }
        return Optional.of(limit.getSource());
    }

    /**
     * Remove Offset node and its subplan when the subplan is guaranteed to produce no more rows than the offset
     * and replace the plan with empty values.
     * Remove Offset node from the plan if the offset is 0.
     */
    private static Optional<PlanNode> removeOffset(OffsetNode offset)
    {
        if (extractTotalCardinality(offset.getSource()).isAtMost(offset.getCount())) {
            return Optional.of(new ValuesNode(offset.getId(), offset.getOutputSymbols()));
        }
        if (offset.getCount() == 0) {
            return Optional.of(offset.getSource());
        }
        return Optional.empty();
    }

    static Optional<PlanNode> removeSort(SortNode node)
    {
        Cardinality cardinality = extractTotalCardinality(node.getSource());
        if (cardinality.isEmpty()) {
            return Optional.of(new ValuesNode(node.getId(), node.getOutputSymbols()));
        }
        if (cardinality.isScalar()) {
            return Optional.of(node.getSource());
        }
        return Optional.empty();
    }

    /**
     * Removes SortNode being a source of LimitNode with ties.
     * LimitNode with ties performs sorting, so the SortNode is redundant.
     * <p>
     * Transforms:
     * <pre>
     * - LimitNode
     *      count: n
     *      tiesResolvingScheme: (x)
     *      - SortNode: order by (y)
     *           - source
     * </pre>
     * into:
     * <pre>
     * - LimitNode
     *      count: n
     *      tiesResolvingScheme: (x)
     *      - source
     * </pre>
     */
    private static Optional<PlanNode> removeSortBelowLimitWithTies(LimitNode node, SortNode sortNode)
    {
        return Optional.of(node.replaceChildren(ImmutableList.of(sortNode.getSource())));
    }

    /**
     * Replace TopN node
     * 1. With a Sort node when the subplan is guaranteed to produce fewer rows than N
     * 2. With its source when the subplan produces only one row
     * 3. With a empty ValuesNode when N is 0
     */
    static Optional<PlanNode> removeTopN(TopNNode node, NormalizationContext context)
    {
        if (node.getCount() == 0) {
            return Optional.of(new ValuesNode(node.getId(), node.getOutputSymbols()));
        }
        Cardinality sourceCardinality = extractTotalCardinality(node.getSource());
        if (sourceCardinality.isScalar()) {
            return Optional.of(node.getSource());
        }
        if (sourceCardinality.isAtMost(node.getCount())) {
            return Optional.of(new SortNode(context.idAllocator().getNextId(), node.getSource(), node.getOrderingScheme(), false));
        }
        return Optional.empty();
    }

    /**
     * Replace DistinctLimit node
     * 1. With a empty ValuesNode when count is 0
     * 2. With a Distinct node when the subplan is guaranteed to produce fewer rows than count
     * 3. With its source when the subplan produces only one row
     */
    static Optional<PlanNode> removeDistinctLimit(DistinctLimitNode node)
    {
        if (node.getLimit() == 0) {
            return Optional.of(new ValuesNode(node.getId(), node.getOutputSymbols()));
        }
        Cardinality sourceCardinality = extractTotalCardinality(node.getSource());
        if (sourceCardinality.isScalar()) {
            return Optional.of(node.getSource());
        }
        if (sourceCardinality.isAtMost(node.getLimit())) {
            return Optional.of(new AggregationNode(
                    node.getId(),
                    node.getSource(),
                    ImmutableMap.of(),
                    singleGroupingSet(node.getDistinctSymbols()),
                    ImmutableList.of(),
                    AggregationNode.Step.SINGLE,
                    Optional.empty()));
        }
        return Optional.empty();
    }

    private static Optional<PlanNode> pushThroughMarkDistinct(LimitNode parent, MarkDistinctNode child)
    {
        if (parent.getPreSortedInputs().stream().anyMatch(isEqual(child.getMarkerSymbol()))) {
            return Optional.empty();
        }
        return Optional.of(PlanNodeRewrites.transpose(parent, child));
    }

    /**
     * Transforms:
     * <pre>
     * - Limit
     *    - Join
     *       - left source
     *       - right source
     * </pre>
     * Into:
     * <pre>
     * - Limit
     *    - Join
     *       - Limit (present if Join is left)
     *          - left source
     *       - Limit (present if Join is right)
     *          - right source
     * </pre>
     * Applies only to a limit without ties, because a partial limit would drop the rows that tie with its last one.
     */
    private static Optional<PlanNode> pushThroughOuterJoin(LimitNode parent, JoinNode joinNode, NormalizationContext context)
    {
        PlanNode left = joinNode.getLeft();
        PlanNode right = joinNode.getRight();

        if (joinNode.getType() == LEFT && !isAlreadyLimited(left, parent.getCount())) {
            if (!ImmutableSet.copyOf(left.getOutputSymbols()).containsAll(parent.getPreSortedInputs())) {
                return Optional.empty();
            }
            return Optional.of(
                    parent.replaceChildren(ImmutableList.of(
                            joinNode.replaceChildren(ImmutableList.of(
                                    new LimitNode(context.idAllocator().getNextId(), left, parent.getCount(), Optional.empty(), true, parent.getPreSortedInputs()),
                                    right)))));
        }

        if (joinNode.getType() == RIGHT && !isAlreadyLimited(right, parent.getCount())) {
            if (!ImmutableSet.copyOf(right.getOutputSymbols()).containsAll(parent.getPreSortedInputs())) {
                return Optional.empty();
            }
            return Optional.of(
                    parent.replaceChildren(ImmutableList.of(
                            joinNode.replaceChildren(ImmutableList.of(
                                    left,
                                    new LimitNode(context.idAllocator().getNextId(), right, parent.getCount(), Optional.empty(), true, parent.getPreSortedInputs()))))));
        }

        return Optional.empty();
    }

    private static Optional<PlanNode> pushThroughProject(LimitNode parent, ProjectNode projectNode)
    {
        // Do not push down if the projection is made up of symbol references and exclusive dereferences,
        // which are cheaper to carry through the limit than the rows that they come from
        Set<Expression> projections = ImmutableSet.copyOf(projectNode.getAssignments().expressions());
        if (!Dereferences.extractRowSubscripts(projections, false).isEmpty()
                && Dereferences.exclusiveDereferences(projections)) {
            return Optional.empty();
        }

        // for a LimitNode without ties and pre-sorted inputs, simply reorder the nodes
        if (!parent.isWithTies() && !parent.requiresPreSortedInputs()) {
            return Optional.of(PlanNodeRewrites.transpose(parent, projectNode));
        }

        // for a LimitNode with ties, the tiesResolvingScheme must be rewritten in terms of symbols before projection
        SymbolMapper.Builder symbolMapper = SymbolMapper.builder();
        Set<Symbol> symbolsForRewrite = ImmutableSet.<Symbol>builder()
                .addAll(parent.getPreSortedInputs())
                .addAll(parent.getTiesResolvingScheme().map(OrderingScheme::orderBy).orElse(ImmutableList.of()))
                .build();
        for (Symbol symbol : symbolsForRewrite) {
            Expression expression = projectNode.getAssignments().get(symbol);
            // if a symbol results from some computation, the translation fails
            if (!(expression instanceof Reference reference)) {
                return Optional.empty();
            }
            symbolMapper.put(symbol, Symbol.from(reference));
        }

        LimitNode mappedLimitNode = symbolMapper.build().map(parent, projectNode.getSource());
        return Optional.of(projectNode.replaceChildren(ImmutableList.of(mappedLimitNode)));
    }

    private static Optional<PlanNode> pushThroughSemiJoin(LimitNode parent, SemiJoinNode semiJoinNode)
    {
        if (parent.isWithTies()) {
            // do not push down Limit if ties depend on symbol produced by SemiJoin
            if (parent.getTiesResolvingScheme().get().orderBy().contains(semiJoinNode.getSemiJoinOutput())) {
                return Optional.empty();
            }
        }
        // Do not push down Limit with pre-sorted inputs if input ordering depends on symbol produced by SemiJoin
        if (parent.getPreSortedInputs().contains(semiJoinNode.getSemiJoinOutput())) {
            return Optional.empty();
        }
        return Optional.of(
                semiJoinNode.replaceChildren(ImmutableList.of(
                        parent.replaceChildren(ImmutableList.of(semiJoinNode.getSource())),
                        semiJoinNode.getFilteringSource())));
    }

    /**
     * Transforms:
     * <pre>
     * - Limit
     *    - Union
     *       - relation1
     *       - relation2
     *       ..
     * </pre>
     * Into:
     * <pre>
     * - Limit
     *    - Union
     *       - Limit
     *          - relation1
     *       - Limit
     *          - relation2
     *       ..
     * </pre>
     * Applies only to a limit without ties, because a partial limit would drop the rows that tie with its last one.
     */
    private static Optional<PlanNode> pushThroughUnion(LimitNode parent, UnionNode unionNode, NormalizationContext context)
    {
        ImmutableList.Builder<PlanNode> builder = ImmutableList.builder();
        boolean shouldApply = false;
        for (PlanNode source : unionNode.getSources()) {
            // The partial limit that an earlier visit left behind is still there
            if (isAlreadyLimited(source, parent.getCount())) {
                builder.add(source);
            }
            else {
                shouldApply = true;
                builder.add(new LimitNode(context.idAllocator().getNextId(), source, parent.getCount(), true));
            }
        }

        if (!shouldApply) {
            return Optional.empty();
        }

        return Optional.of(
                parent.replaceChildren(ImmutableList.of(
                        unionNode.replaceChildren(builder.build()))));
    }

    /**
     * Returns whether another partial limit above a plan would have no effect. A limit that moves below a join or union
     * leaves a partial limit behind, so without this check it would move there again and again.
     */
    static boolean isAlreadyLimited(PlanNode plan, long count)
    {
        return switch (plan) {
            // A limit moves below these nodes, so it is not above them anymore
            case ProjectNode project -> isAlreadyLimited(project.getSource(), count);
            case SemiJoinNode semiJoin -> isAlreadyLimited(semiJoin.getSource(), count);
            case MarkDistinctNode markDistinct -> isAlreadyLimited(markDistinct.getSource(), count);
            case OffsetNode offset -> isAlreadyLimited(offset.getSource(), saturatedAdd(count, offset.getCount()));
            // A limit above a sort is dropped if there are only a few rows to sort
            case SortNode sort -> isAlreadyLimited(sort.getSource(), count);
            // The partial limit of each driver is what matters here, not the total number of rows
            default -> extractCardinality(plan).isAtMost(count);
        };
    }
}
