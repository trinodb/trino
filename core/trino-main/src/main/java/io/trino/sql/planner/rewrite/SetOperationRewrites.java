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
package io.trino.sql.planner.rewrite;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableListMultimap;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ListMultimap;
import io.trino.Session;
import io.trino.metadata.Metadata;
import io.trino.metadata.ResolvedFunction;
import io.trino.spi.function.OperatorType;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolAllocator;
import io.trino.sql.planner.optimizations.Cardinality;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.ExceptNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.IntersectNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.PlanVisitor;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.UnionNode;
import io.trino.sql.planner.plan.ValuesNode;

import java.util.List;
import java.util.Optional;
import java.util.function.Function;
import java.util.function.UnaryOperator;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN_OR_EQUAL;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN_OR_EQUAL;
import static io.trino.sql.ir.IrExpressions.comparison;
import static io.trino.sql.ir.IrUtils.and;
import static io.trino.sql.planner.plan.AggregationNode.singleAggregation;
import static io.trino.sql.planner.plan.AggregationNode.singleGroupingSet;
import static io.trino.sql.planner.plan.ChildReplacer.replaceChildren;

/**
 * Merges nested set operations, and computes INTERSECT and EXCEPT with unions and aggregations.
 */
public final class SetOperationRewrites
{
    private SetOperationRewrites() {}

    /**
     * Removes branches from a UnionNode that are guaranteed to produce 0 rows.
     *
     * If there's only one branch left, it replaces the UnionNode with a projection
     * to preserve the outputs of the union.
     *
     * If all branches are empty, it replaces the UnionNode with an empty ValuesNode
     */
    public static Optional<PlanNode> removeEmptyUnionBranches(UnionNode node, Function<PlanNode, Cardinality> cardinality)
    {
        int emptyBranches = 0;
        ImmutableList.Builder<PlanNode> newSourcesBuilder = ImmutableList.builder();
        ImmutableListMultimap.Builder<Symbol, Symbol> outputsToInputsBuilder = ImmutableListMultimap.builder();
        for (int i = 0; i < node.getSources().size(); i++) {
            PlanNode source = node.getSources().get(i);
            if (!cardinality.apply(source).isEmpty()) {
                newSourcesBuilder.add(source);

                for (Symbol column : node.getOutputSymbols()) {
                    outputsToInputsBuilder.put(column, node.getSymbolMapping().get(column).get(i));
                }
            }
            else {
                emptyBranches++;
            }
        }

        if (emptyBranches == 0) {
            return Optional.empty();
        }

        if (emptyBranches == node.getSources().size()) {
            return Optional.of(new ValuesNode(node.getId(), node.getOutputSymbols()));
        }

        List<PlanNode> newSources = newSourcesBuilder.build();
        ListMultimap<Symbol, Symbol> outputsToInputs = outputsToInputsBuilder.build();

        if (newSources.size() == 1) {
            Assignments.Builder assignments = Assignments.builder();

            outputsToInputs.entries()
                    .forEach(entry -> assignments.put(entry.getKey(), entry.getValue().toSymbolReference()));

            return Optional.of(
                    new ProjectNode(
                            node.getId(),
                            newSources.get(0),
                            assignments.build()));
        }

        return Optional.of(new UnionNode(node.getId(), newSources, outputsToInputs, node.getOutputSymbols()));
    }

    /**
     * Converts an Intersect node with at least one empty branch to an empty Values node.
     */
    public static Optional<PlanNode> evaluateEmptyIntersect(IntersectNode node, Function<PlanNode, Cardinality> cardinality)
    {
        boolean hasEmptyBranches = node.getSources().stream().anyMatch(source -> cardinality.apply(source).isEmpty());

        if (hasEmptyBranches) {
            return Optional.of(new ValuesNode(node.getId(), node.getOutputSymbols()));
        }

        return Optional.empty();
    }

    /**
     * Removes branches from an ExceptNode that are guaranteed to produce 0 rows.
     *
     * <code>A EXCEPT E1 EXCEPT E2 ... EXCEPT En</code> is equivalent to <code>A - (E1 + ... + En)</code>.
     * If any of the Ei sets is empty, it can be removed. If only A is left and it's empty, it gets replaced with
     * an empty Values node. Otherwise:
     * <ul>
     * <li>a projection to preserve the outputs symbols, in the case of EXCEPT ALL.</li>
     * <li>an aggregation to remove duplicates, in case of EXCEPT DISTINCT</li>
     * </ul>
     */
    public static Optional<PlanNode> removeEmptyExceptBranches(ExceptNode node, Function<PlanNode, Cardinality> cardinality, PlanNodeIdAllocator idAllocator)
    {
        if (cardinality.apply(node.getSources().get(0)).isEmpty()) {
            return Optional.of(new ValuesNode(node.getId(), node.getOutputSymbols()));
        }

        boolean hasEmptyBranches = false;
        ImmutableList.Builder<PlanNode> newSourcesBuilder = ImmutableList.builder();
        ImmutableListMultimap.Builder<Symbol, Symbol> outputsToInputsBuilder = ImmutableListMultimap.builder();
        for (int i = 0; i < node.getSources().size(); i++) {
            PlanNode source = node.getSources().get(i);
            // first source is the set we're excluding rows from, so treat it separately
            if (i == 0 || !cardinality.apply(source).isEmpty()) {
                newSourcesBuilder.add(source);

                for (Symbol column : node.getOutputSymbols()) {
                    outputsToInputsBuilder.put(column, node.getSymbolMapping().get(column).get(i));
                }
            }
            else {
                hasEmptyBranches = true;
            }
        }

        if (!hasEmptyBranches) {
            return Optional.empty();
        }

        List<PlanNode> newSources = newSourcesBuilder.build();
        ListMultimap<Symbol, Symbol> outputsToInputs = outputsToInputsBuilder.build();

        if (newSources.size() == 1) {
            Assignments.Builder assignments = Assignments.builder();

            outputsToInputs.entries()
                    .forEach(entry -> assignments.put(entry.getKey(), entry.getValue().toSymbolReference()));

            if (node.isDistinct()) {
                return Optional.of(
                        singleAggregation(
                                node.getId(),
                                new ProjectNode(
                                        idAllocator.getNextId(),
                                        newSources.get(0),
                                        assignments.build()),
                                ImmutableMap.of(),
                                singleGroupingSet(node.getOutputSymbols())));
            }

            return Optional.of(
                    new ProjectNode(
                            node.getId(),
                            newSources.get(0),
                            assignments.build()));
        }

        return Optional.of(new ExceptNode(node.getId(), newSources, outputsToInputs, node.getOutputSymbols(), node.isDistinct()));
    }

    /**
     * Transforms:
     * <pre>
     * - Union
     *   - Union
     *     - Relation1
     *     - Relation2
     *   - Union
     *     - Relation3
     *     - Relation4
     * </pre>
     * Into
     * <pre>
     * - Union
     *   - Relation1
     *   - Relation2
     *   - Relation3
     *   - Relation4
     * </pre>
     */
    public static Optional<PlanNode> mergeUnion(UnionNode node, UnaryOperator<PlanNode> resolver)
    {
        return new SetOperationMerge(node, resolver).merge()
                .map(PlanNode.class::cast);
    }

    /**
     * Transforms:
     * <pre>
     * - Intersect
     *   - Intersect
     *     - Relation1
     *     - Relation2
     *   - Intersect
     *     - Relation3
     *     - Relation4
     * </pre>
     * Into
     * <pre>
     * - Intersect
     *   - Relation1
     *   - Relation2
     *   - Relation3
     *   - Relation4
     * </pre>
     */
    public static Optional<PlanNode> mergeIntersect(IntersectNode node, UnaryOperator<PlanNode> resolver)
    {
        return new SetOperationMerge(node, resolver).merge()
                .map(PlanNode.class::cast);
    }

    public static Optional<PlanNode> mergeExcept(ExceptNode node, UnaryOperator<PlanNode> resolver)
    {
        return new SetOperationMerge(node, resolver).mergeFirstSource()
                .map(PlanNode.class::cast);
    }

    /**
     * Converts INTERSECT DISTINCT queries into UNION ALL..GROUP BY...WHERE
     * E.g.:
     * <pre>
     *     SELECT a FROM foo
     *     INTERSECT DISTINCT
     *     SELECT x FROM bar
     * </pre>
     * =>
     * <pre>
     *     SELECT a
     *     FROM
     *     (
     *         SELECT a,
     *         COUNT(foo_marker) AS foo_count,
     *         COUNT(bar_marker) AS bar_count
     *         FROM
     *         (
     *             SELECT a, true as foo_marker, null as bar_marker
     *             FROM foo
     *             UNION ALL
     *             SELECT x, null as foo_marker, true as bar_marker
     *             FROM bar
     *         ) T1
     *     GROUP BY a
     *     ) T2
     *     WHERE foo_count >= 1 AND bar_count >= 1;
     * </pre>
     */
    public static Optional<PlanNode> implementIntersectDistinct(IntersectNode node, Metadata metadata, Session session, SymbolAllocator symbolAllocator, PlanNodeIdAllocator idAllocator)
    {
        SetOperationNodeTranslator translator = new SetOperationNodeTranslator(session, metadata, symbolAllocator, idAllocator);
        SetOperationNodeTranslator.TranslationResult result = translator.makeSetContainmentPlanForDistinct(node);

        // intersect predicate: the row must be present in every source
        Expression predicate = and(result.countSymbols().stream()
                .map(symbol -> comparison(metadata, getCharVarcharCoercion(session), GREATER_THAN_OR_EQUAL, symbol.toSymbolReference(), new Constant(BIGINT, 1L)))
                .collect(toImmutableList()));

        return Optional.of(
                new ProjectNode(
                        idAllocator.getNextId(),
                        new FilterNode(idAllocator.getNextId(), result.planNode(), predicate),
                        Assignments.identity(node.getOutputSymbols())));
    }

    /**
     * Converts EXCEPT DISTINCT queries into UNION ALL..GROUP BY...WHERE
     * E.g.:
     * <pre>
     *     SELECT a FROM foo
     *     EXCEPT DISTINCT
     *     SELECT x FROM bar
     * </pre>
     * =>
     * <pre>
     *     SELECT a
     *     FROM
     *     (
     *         SELECT a,
     *         COUNT(foo_marker) AS foo_count,
     *         COUNT(bar_marker) AS bar_count
     *         FROM
     *         (
     *             SELECT a, true as foo_marker, null as bar_marker
     *             FROM foo
     *             UNION ALL
     *             SELECT x, null as foo_marker, true as bar_marker
     *             FROM bar
     *         ) T1
     *     GROUP BY a
     *     ) T2
     *     WHERE foo_count >= 1 AND bar_count = 0;
     * </pre>
     */
    public static Optional<PlanNode> implementExceptDistinct(ExceptNode node, Metadata metadata, Session session, SymbolAllocator symbolAllocator, PlanNodeIdAllocator idAllocator)
    {
        SetOperationNodeTranslator translator = new SetOperationNodeTranslator(session, metadata, symbolAllocator, idAllocator);
        SetOperationNodeTranslator.TranslationResult result = translator.makeSetContainmentPlanForDistinct(node);

        // except predicate: the row must be present in the first source and absent in all the other sources
        ImmutableList.Builder<Expression> predicatesBuilder = ImmutableList.builder();
        predicatesBuilder.add(comparison(metadata, getCharVarcharCoercion(session), GREATER_THAN_OR_EQUAL, result.countSymbols().get(0).toSymbolReference(), new Constant(BIGINT, 1L)));
        for (int i = 1; i < node.getSources().size(); i++) {
            predicatesBuilder.add(comparison(metadata, getCharVarcharCoercion(session), EQUAL, result.countSymbols().get(i).toSymbolReference(), new Constant(BIGINT, 0L)));
        }
        return Optional.of(
                new ProjectNode(
                        idAllocator.getNextId(),
                        new FilterNode(idAllocator.getNextId(), result.planNode(), and(predicatesBuilder.build())),
                        Assignments.identity(node.getOutputSymbols())));
    }

    /**
     * Implement INTERSECT ALL using union, window and filter.
     * <p>
     * Transforms:
     * <pre>{@code
     * - Intersect all
     *   output: a, b
     *     - Source1 (a1, b1)
     *     - Source2 (a2, b2)
     *     - Source3 (a3, b3)
     * }</pre>
     * Into:
     * <pre>{@code
     * - Project (prune helper symbols)
     *   output: a, b
     *     - Filter (row_number <= least(least(count1, count2), count3))
     *         - Window (partition by a, b)
     *           count1 <- count(marker1)
     *           count2 <- count(marker2)
     *           count3 <- count(marker3)
     *           row_number <- row_number()
     *               - Union
     *                 output: a, b, marker1, marker2, marker3
     *                   - Project (marker1 <- true, marker2 <- null, marker3 <- null)
     *                       - Source1 (a1, b1)
     *                   - Project (marker1 <- null, marker2 <- true, marker3 <- null)
     *                       - Source2 (a2, b2)
     *                   - Project (marker1 <- null, marker2 <- null, marker3 <- true)
     *                       - Source3 (a3, b3)
     * }</pre>
     */
    public static Optional<PlanNode> implementIntersectAll(IntersectNode node, Metadata metadata, Session session, SymbolAllocator symbolAllocator, PlanNodeIdAllocator idAllocator)
    {
        SetOperationNodeTranslator translator = new SetOperationNodeTranslator(session, metadata, symbolAllocator, idAllocator);
        SetOperationNodeTranslator.TranslationResult result = translator.makeSetContainmentPlanForAll(node);

        // compute expected multiplicity for every row
        checkState(result.countSymbols().size() > 0, "IntersectNode translation result has no count symbols");
        ResolvedFunction least = metadata.resolveBuiltinFunction(getCharVarcharCoercion(session), "least", ImmutableList.of(BIGINT, BIGINT));

        Expression minCount = result.countSymbols().get(0).toSymbolReference();
        for (int i = 1; i < result.countSymbols().size(); i++) {
            minCount = new Call(least, ImmutableList.of(minCount, result.countSymbols().get(i).toSymbolReference()));
        }

        // filter rows so that expected number of rows remains
        Expression removeExtraRows = comparison(metadata, getCharVarcharCoercion(session), LESS_THAN_OR_EQUAL, result.rowNumberSymbol().orElseThrow().toSymbolReference(), minCount);
        FilterNode filter = new FilterNode(
                idAllocator.getNextId(),
                result.planNode(),
                removeExtraRows);

        // prune helper symbols
        ProjectNode project = new ProjectNode(
                idAllocator.getNextId(),
                filter,
                Assignments.identity(node.getOutputSymbols()));

        return Optional.of(project);
    }

    /**
     * Implement EXCEPT ALL using union, window and filter.
     * <p>
     * Transforms:
     * <pre>{@code
     * - Except all
     *   output: a, b
     *     - Source1 (a1, b1)
     *     - Source2 (a2, b2)
     *     - Source3 (a3, b3)
     * }</pre>
     * Into:
     * <pre>{@code
     * - Project (prune helper symbols)
     *   output: a, b
     *     - Filter (row_number <= greatest(greatest(count1 - count2, 0) - count3, 0))
     *         - Window (partition by a, b)
     *           count1 <- count(marker1)
     *           count2 <- count(marker2)
     *           count3 <- count(marker3)
     *           row_number <- row_number()
     *               - Union
     *                 output: a, b, marker1, marker2, marker3
     *                   - Project (marker1 <- true, marker2 <- null, marker3 <- null)
     *                       - Source1 (a1, b1)
     *                   - Project (marker1 <- null, marker2 <- true, marker3 <- null)
     *                       - Source2 (a2, b2)
     *                   - Project (marker1 <- null, marker2 <- null, marker3 <- true)
     *                       - Source3 (a3, b3)
     * }</pre>
     */
    public static Optional<PlanNode> implementExceptAll(ExceptNode node, Metadata metadata, Session session, SymbolAllocator symbolAllocator, PlanNodeIdAllocator idAllocator)
    {
        SetOperationNodeTranslator translator = new SetOperationNodeTranslator(session, metadata, symbolAllocator, idAllocator);
        SetOperationNodeTranslator.TranslationResult result = translator.makeSetContainmentPlanForAll(node);

        // compute expected multiplicity for every row
        checkState(result.countSymbols().size() > 0, "ExceptNode translation result has no count symbols");
        ResolvedFunction greatest = metadata.resolveBuiltinFunction(getCharVarcharCoercion(session), "greatest", ImmutableList.of(BIGINT, BIGINT));

        Expression count = result.countSymbols().get(0).toSymbolReference();
        for (int i = 1; i < result.countSymbols().size(); i++) {
            count = new Call(
                    greatest,
                    ImmutableList.of(
                            new Call(
                                    metadata.resolveOperator(getCharVarcharCoercion(session), OperatorType.SUBTRACT, ImmutableList.of(BIGINT, BIGINT)),
                                    ImmutableList.of(count, result.countSymbols().get(i).toSymbolReference())),
                            new Constant(BIGINT, 0L)));
        }

        // filter rows so that expected number of rows remains
        Expression removeExtraRows = comparison(metadata, getCharVarcharCoercion(session), LESS_THAN_OR_EQUAL, result.rowNumberSymbol().orElseThrow().toSymbolReference(), count);
        FilterNode filter = new FilterNode(
                idAllocator.getNextId(),
                result.planNode(),
                removeExtraRows);

        // prune helper symbols
        ProjectNode project = new ProjectNode(
                idAllocator.getNextId(),
                filter,
                Assignments.identity(node.getOutputSymbols()));

        return Optional.of(project);
    }

    public static Optional<PlanNode> pruneDistinct(AggregationNode node, UnaryOperator<PlanNode> resolver)
    {
        DistinctAggregationRewriter rewriter = new DistinctAggregationRewriter(resolver);

        List<PlanNode> newSources = node.getSources().stream()
                .map(resolver)
                .map(source -> source.accept(rewriter, true))
                .collect(toImmutableList());

        if (rewriter.isRewritten()) {
            return Optional.of(replaceChildren(node, newSources));
        }
        return Optional.empty();
    }

    private static boolean isDistinctOperator(AggregationNode node)
    {
        return node.getAggregations().isEmpty();
    }

    private static class DistinctAggregationRewriter
            extends PlanVisitor<PlanNode, Boolean>
    {
        private final UnaryOperator<PlanNode> resolver;
        private boolean rewritten;

        public DistinctAggregationRewriter(UnaryOperator<PlanNode> resolver)
        {
            this.resolver = resolver;
        }

        public boolean isRewritten()
        {
            return rewritten;
        }

        private PlanNode rewriteChildren(PlanNode node, Boolean context)
        {
            List<PlanNode> newSources = node.getSources().stream()
                    .map(resolver)
                    .map(source -> source.accept(this, context))
                    .collect(toImmutableList());

            return replaceChildren(node, newSources);
        }

        @Override
        protected PlanNode visitPlan(PlanNode node, Boolean context)
        {
            // Unable to remove distinct aggregation anymore.
            return rewriteChildren(node, false);
        }

        @Override
        public PlanNode visitUnion(UnionNode node, Boolean context)
        {
            return rewriteChildren(node, context);
        }

        @Override
        public PlanNode visitIntersect(IntersectNode node, Boolean context)
        {
            if (node.isDistinct()) {
                return rewriteChildren(node, context);
            }
            return visitPlan(node, context);
        }

        @Override
        public PlanNode visitExcept(ExceptNode node, Boolean context)
        {
            if (node.isDistinct()) {
                return rewriteChildren(node, context);
            }
            return visitPlan(node, context);
        }

        @Override
        public PlanNode visitAggregation(AggregationNode node, Boolean context)
        {
            boolean distinct = isDistinctOperator(node);

            PlanNode rewrittenNode = resolver.apply(node.getSource()).accept(this, distinct);

            if (context && distinct) {
                this.rewritten = true;
                // Assumes underlying node has same output symbols as this distinct node
                return rewrittenNode;
            }

            return AggregationNode.builderFrom(node)
                    .setSource(rewrittenNode)
                    .setPreGroupedSymbols(ImmutableList.of())
                    .build();
        }
    }
}
