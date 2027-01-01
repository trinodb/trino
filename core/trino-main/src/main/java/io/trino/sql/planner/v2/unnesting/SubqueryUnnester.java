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
package io.trino.sql.planner.v2.unnesting;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.airlift.log.Logger;
import io.trino.Session;
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.Coalesce;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.IsNull;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolAllocator;
import io.trino.sql.planner.optimizations.SymbolMapper;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.AggregationNode.Aggregation;
import io.trino.sql.planner.plan.ApplyNode;
import io.trino.sql.planner.plan.ApplyNode.QuantifiedComparison;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.CorrelatedJoinNode;
import io.trino.sql.planner.plan.DistinctLimitNode;
import io.trino.sql.planner.plan.EnforceSingleRowNode;
import io.trino.sql.planner.plan.JoinType;
import io.trino.sql.planner.plan.LimitNode;
import io.trino.sql.planner.plan.MarkDistinctNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.RowNumberNode;
import io.trino.sql.planner.plan.SampleNode;
import io.trino.sql.planner.plan.SemiJoinNode;
import io.trino.sql.planner.plan.SortNode;
import io.trino.sql.planner.plan.TopNNode;
import io.trino.sql.planner.plan.TopNRankingNode;
import io.trino.sql.planner.plan.ValuesNode;
import io.trino.sql.planner.plan.WindowNode;
import io.trino.sql.planner.rewrite.SymbolDefinitions;
import io.trino.sql.planner.v2.unnesting.BindingJoins.Side;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.function.Supplier;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterables.getOnlyElement;
import static com.google.common.collect.Sets.union;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.sql.ir.Booleans.FALSE;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.ir.IrExpressions.constantNull;
import static io.trino.sql.ir.IrExpressions.ifExpression;
import static io.trino.sql.ir.IrUtils.combineConjuncts;
import static io.trino.sql.ir.IrUtils.extractConjuncts;
import static io.trino.sql.planner.DeterminismEvaluator.isDeterministic;
import static io.trino.sql.planner.ExpressionExtractor.extractExpressionsNonRecursive;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static io.trino.sql.planner.optimizations.QueryCardinalityUtil.extractTotalCardinality;
import static io.trino.sql.planner.plan.AggregationNode.globalAggregation;
import static io.trino.sql.planner.plan.AggregationNode.singleAggregation;
import static io.trino.sql.planner.plan.ChildReplacer.replaceChildren;
import static io.trino.sql.planner.plan.JoinType.FULL;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.plan.JoinType.LEFT;
import static io.trino.sql.planner.plan.JoinType.RIGHT;
import static io.trino.sql.planner.v2.analysis.Correlations.findCorrelation;
import static io.trino.sql.planner.v2.unnesting.BindingJoins.keyMapper;
import static io.trino.sql.planner.v2.unnesting.BindingJoins.withoutColumns;
import static io.trino.sql.planner.v2.unnesting.UnnestingContext.inline;
import static java.util.Objects.requireNonNull;
import static java.util.stream.Collectors.partitioningBy;

/**
 * Replaces subqueries in a plan by joins.
 * <p>
 * A correlated subquery reads columns of the query around it, the outer query. A combination of values for these columns
 * is a binding. Instead of running the subquery again for every binding, the unnested plan runs once, and returns the
 * rows for all bindings, each with the binding it belongs to. There are four ways to do this, tried in this order. The
 * examples are subqueries of {@code SELECT ... FROM t}, where {@code t.id} tells the rows of {@code t} apart.
 * <ol>
 *     <li>Join the outer query with the source of the subquery ({@link PulledUpCorrelation}). The subquery must only
 *         filter, join and compute columns. This is the best way, because the optimizer can reorder a plain join.
 *         {@code LATERAL (SELECT r.x + t.v AS y FROM r WHERE r.x > t.k)} becomes
 *         <pre>{@code SELECT r.x + t.v AS y FROM t JOIN r ON r.x > t.k}</pre></li>
 *     <li>Run the subquery for all values of its own columns ({@link SubqueryKeys}). It must compare them for equality with
 *         everything that it reads from the outer query. {@code (SELECT sum(x) FROM r WHERE r.k = t.k)} becomes
 *         <pre>{@code t LEFT JOIN (SELECT k, sum(x) FROM r GROUP BY k) s ON s.k = t.k}</pre>
 *         This aggregates before the join. But it also runs for keys that the outer query does not have, so it is
 *         usually not possible if the subquery can fail for some values.</li>
 *     <li>Run the subquery for each row of the outer query ({@link OuterRows}). Only one part of the subquery can read the
 *         outer query, so not both sides of a union. {@code (SELECT count(r.x) FROM r WHERE r.x > t.v)} becomes
 *         <pre>{@code SELECT t.id, count(r.x) FROM t LEFT JOIN r ON r.x > t.v GROUP BY t.id}</pre>
 *         The join returns all matching pairs of rows, and equal rows of the outer query repeat the work.</li>
 *     <li>Run the subquery for the distinct bindings ({@link DistinctBindings}).
 *         {@code (SELECT sum(x) FROM (SELECT x FROM r WHERE r.x > t.v UNION ALL SELECT t.v))} becomes
 *         <pre>{@code
 * WITH b AS (SELECT DISTINCT v FROM t)
 * t LEFT JOIN (
 *     SELECT v, sum(x) FROM (SELECT b.v, r.x FROM b JOIN r ON r.x > b.v UNION ALL SELECT v, v FROM b) GROUP BY v
 * ) s ON s.v IS NOT DISTINCT FROM t.v}</pre>
 *         This computes the outer query twice. It must return the same rows both times, and the subquery must not be
 *         random, because equal rows share a result.</li>
 * </ol>
 * The last three all use {@link DependentJoinPushDown}. Before them, columns at the top of the subquery that read the
 * outer query or may fail are removed. They are computed after the join, only for the rows that it returns, unless the
 * condition of the join reads them.
 * <p>
 * A predicate over a subquery becomes a join with a subquery that has one row. For {@code EXISTS}, this is any row of the
 * subquery, or an aggregation that tells whether there is one. {@code IN}, {@code ANY} and {@code ALL} become an
 * aggregation as well, see {@link QuantifiedComparisons}, except for an uncorrelated {@code IN}, which is a semi join.
 * <p>
 * A subquery that no way works for stays in the plan, and the query fails because it is not supported.
 */
public final class SubqueryUnnester
{
    private static final Logger log = Logger.get(SubqueryUnnester.class);

    private final UnnestingContext context;

    private SubqueryUnnester(UnnestingContext context)
    {
        this.context = requireNonNull(context, "context is null");
    }

    /**
     * Unnests all subqueries of a query. One that is not supported stays as it is.
     */
    public static PlanNode unnestSubqueries(PlanNode plan, PlannerContext plannerContext, Session session, SymbolAllocator symbolAllocator, PlanNodeIdAllocator idAllocator)
    {
        UnnestingContext context = new UnnestingContext(plannerContext, session, symbolAllocator, idAllocator);
        return new SubqueryUnnester(context).rewrite(CorrelatedInPredicates.replaceByExists(plan, context));
    }

    /**
     * Unnests the subqueries of a plan that does not read any columns of an outer query.
     */
    PlanNode rewrite(PlanNode node)
    {
        return switch (node) {
            case CorrelatedJoinNode join when canReplaceRightOrFullJoin(join) -> {
                PlanNode unnested = rewrite(replaceRightOrFullJoin(join, context));
                // The columns of the input have other values above the join. A subquery that stays fails the query later.
                yield containsSubquery(unnested) ? unnested : SymbolDefinitions.defineOnce(unnested, context.idAllocator(), context::withNewSymbols);
            }
            case CorrelatedJoinNode join -> {
                PlanNode input = rewrite(join.getInput());
                yield tryUnnest(() -> unnestJoin(input, join.getSubquery(), join.getType(), join.getFilter()))
                        .orElseGet(() -> join.replaceChildren(ImmutableList.of(input, join.getSubquery())));
            }
            case ApplyNode apply -> {
                ApplyNode rewritten = (ApplyNode) apply.replaceChildren(ImmutableList.of(rewrite(apply.getInput()), apply.getSubquery()));
                yield tryUnnest(() -> unnest(rewritten)).orElse(rewritten);
            }
            default -> replaceChildren(node, node.getSources().stream()
                    .map(this::rewrite)
                    .collect(toImmutableList()));
        };
    }

    private static boolean containsSubquery(PlanNode plan)
    {
        return searchFrom(plan)
                .whereIsInstanceOfAny(ApplyNode.class, CorrelatedJoinNode.class)
                .matches();
    }

    private static Optional<PlanNode> tryUnnest(Supplier<PlanNode> unnesting)
    {
        try {
            return Optional.of(unnesting.get());
        }
        catch (UnsupportedSubqueryException e) {
            log.debug("Subquery is not unnested: %s", e.getMessage());
            return Optional.empty();
        }
    }

    static boolean canReplaceRightOrFullJoin(CorrelatedJoinNode join)
    {
        return join.getType() == RIGHT || (join.getType() == FULL && join.getFilter().equals(TRUE));
    }

    /**
     * Turns a right or full join into an inner or left join. The subquery runs once for each row of the input, so there
     * is no row of it that has no row of the input. A right join sets the columns of the input to null if the condition
     * does not match.
     */
    static PlanNode replaceRightOrFullJoin(CorrelatedJoinNode join, UnnestingContext context)
    {
        CorrelatedJoinNode replacement = new CorrelatedJoinNode(
                context.nextId(),
                join.getInput(),
                join.getSubquery(),
                join.getCorrelation(),
                join.getType() == RIGHT ? INNER : LEFT,
                TRUE,
                join.getOriginSubquery());
        if (join.getFilter().equals(TRUE)) {
            return replacement;
        }
        Symbol matches = context.symbolAllocator().newSymbol("matches", BOOLEAN);
        Assignments.Builder assignments = Assignments.builder()
                .putIdentities(join.getSubquery().getOutputSymbols());
        for (Symbol column : join.getInput().getOutputSymbols()) {
            assignments.put(column, ifExpression(matches.toSymbolReference(), column.toSymbolReference(), constantNull(column.type())));
        }
        return context.project(context.append(replacement, ImmutableMap.of(matches, join.getFilter())), assignments.build());
    }

    /**
     * Joins a plan with a subquery that only reads columns of this plan.
     */
    PlanNode unnestJoin(PlanNode input, PlanNode originalSubquery, JoinType type, Expression filter)
    {
        PlanNode subquery = restoreOuterColumns(originalSubquery, input.getOutputSymbols());
        Set<Symbol> correlation = findCorrelation(subquery, input.getOutputSymbols());
        if (correlation.isEmpty()) {
            return joinUncorrelated(input, rewrite(subquery), type, filter);
        }
        requireUnchanged(correlation, subquery);
        return unnestJoin(input, subquery, correlation, type, filter);
    }

    private PlanNode joinUncorrelated(PlanNode input, PlanNode subquery, JoinType type, Expression filter)
    {
        if (type != INNER && type != LEFT) {
            throw new UnsupportedSubqueryException("Join of type " + type + " with a subquery on a condition");
        }
        boolean alwaysMatches = filter.equals(TRUE) && extractTotalCardinality(subquery).isAtLeastScalar();
        return BindingJoins.joinOnFilter(
                alwaysMatches ? INNER : type,
                input,
                subquery,
                filter,
                context);
    }

    /**
     * Reads the columns of the outer query from the outer query again. A subquery can return such a column as it is,
     * and if it has no rows, other rules replace it by an empty relation that defines the column a second time.
     */
    private PlanNode restoreOuterColumns(PlanNode subquery, Collection<Symbol> columns)
    {
        if (subquery instanceof ValuesNode values && values.getRowCount() == 0 && values.getOutputSymbols().stream().anyMatch(columns::contains)) {
            List<Symbol> ownColumns = withoutColumns(values.getOutputSymbols(), ImmutableSet.copyOf(columns));
            return context.project(
                    ownColumns.isEmpty() ? new ValuesNode(context.nextId(), 0) : new ValuesNode(context.nextId(), ownColumns),
                    Assignments.identity(values.getOutputSymbols()));
        }
        return replaceChildren(subquery, subquery.getSources().stream()
                .map(source -> restoreOuterColumns(source, columns))
                .collect(toImmutableList()));
    }

    /**
     * Unnests a predicate over a subquery that only reads columns of its input.
     */
    PlanNode unnest(ApplyNode node)
    {
        if (node.getSubqueryAssignments().isEmpty()) {
            return node.getInput();
        }
        checkArgument(node.getSubqueryAssignments().size() == 1, "Expected one predicate over a subquery, but found %s", node.getSubqueryAssignments().size());
        PlanNode input = node.getInput();
        PlanNode subquery = restoreOuterColumns(node.getSubquery(), input.getOutputSymbols());
        Set<Symbol> correlation = findCorrelation(subquery, input.getOutputSymbols());
        requireUnchanged(correlation, subquery);
        Symbol output = getOnlyElement(node.getSubqueryAssignments().keySet());
        return switch (getOnlyElement(node.getSubqueryAssignments().values())) {
            case ApplyNode.Exists _ -> unnestExists(input, subquery, correlation, output);
            case ApplyNode.In(Symbol value, Symbol reference) when correlation.isEmpty() -> new SemiJoinNode(
                    node.getId(),
                    input,
                    rewrite(subquery),
                    value,
                    reference,
                    output,
                    Optional.empty(),
                    Optional.empty());
            case ApplyNode.In(Symbol value, Symbol reference) -> unnestComparison(input, subquery, output, new QuantifiedComparison(ApplyNode.Operator.EQUAL, ApplyNode.Quantifier.ANY, value, reference));
            case QuantifiedComparison comparison when QuantifiedComparisons.isDecidedByBounds(comparison) -> unnestComparisonWithBounds(input, subquery, output, comparison);
            case QuantifiedComparison comparison -> unnestComparison(input, subquery, output, comparison);
        };
    }

    /**
     * A node that computes another value for a column of the outer query would hide it from the nodes above.
     */
    private static void requireUnchanged(Set<Symbol> columns, PlanNode subquery)
    {
        boolean changed = searchFrom(subquery)
                .where(node -> node instanceof ProjectNode project && project.getAssignments().entrySet().stream()
                        .anyMatch(assignment -> columns.contains(assignment.getKey()) && !assignment.getValue().equals(assignment.getKey().toSymbolReference())))
                .matches();
        if (changed) {
            throw new UnsupportedSubqueryException("Subquery changes a column of the outer query");
        }
    }

    private PlanNode unnestJoin(PlanNode input, PlanNode subquery, Set<Symbol> correlation, JoinType type, Expression filter)
    {
        if (type != INNER && type != LEFT) {
            throw new UnsupportedSubqueryException("Correlated join of type " + type);
        }
        // A subquery can return a column of the outer query as it is. The output of the join has this column already,
        // but it would have to be null for a row without a match.
        if (type == LEFT && subquery.getOutputSymbols().stream().anyMatch(correlation::contains)) {
            throw new UnsupportedSubqueryException("Left join with a subquery that returns a column of the outer query");
        }
        List<Symbol> outputs = withoutColumns(subquery.getOutputSymbols(), correlation);
        CorrelatedNodes correlatedNodes = new CorrelatedNodes(correlation);
        CorrelationPullUp pullUp = new CorrelationPullUp(correlatedNodes, context);
        Optional<PulledUpCorrelation> pulledUp = pullUp.pullUp(subquery);
        if (pulledUp.isPresent()) {
            return joinAndComputeColumns(input, pulledUp.get(), outputs, type, filter, (source, condition) -> BindingJoins.joinOnFilter(
                    type,
                    input,
                    rewrite(source),
                    condition,
                    context));
        }
        Optional<PulledUpCorrelation> pulledUpColumns = pullUp.pullUpColumns(subquery);
        if (pulledUpColumns.isPresent()) {
            return joinAndComputeColumns(input, pulledUpColumns.get(), outputs, type, filter, (source, condition) -> unnestJoin(input, source, type, condition));
        }

        PlanNode preparedSubquery = rewriteUncorrelated(subquery, correlatedNodes);
        return joinOnSubqueryKeys(input, preparedSubquery, correlation, type, filter)
                .orElseGet(() -> runForOuterQuery(input, preparedSubquery, correlation, type, filter));
    }

    /**
     * Unnests the parts of a subquery that do not depend on the outer query. Otherwise each way to unnest the subquery would
     * do this again, also at each level of the subqueries inside of it.
     */
    private PlanNode rewriteUncorrelated(PlanNode node, CorrelatedNodes correlatedNodes)
    {
        if (!correlatedNodes.isCorrelated(node)) {
            return rewrite(node);
        }
        return switch (node) {
            // The subquery depends on the input
            case ApplyNode apply -> replaceChildren(apply, ImmutableList.of(rewriteUncorrelated(apply.getInput(), correlatedNodes), apply.getSubquery()));
            case CorrelatedJoinNode join -> replaceChildren(join, ImmutableList.of(rewriteUncorrelated(join.getInput(), correlatedNodes), join.getSubquery()));
            default -> replaceChildren(node, node.getSources().stream()
                    .map(source -> rewriteUncorrelated(source, correlatedNodes))
                    .collect(toImmutableList()));
        };
    }

    /**
     * Runs a subquery for all values of its own columns, and returns empty if that is not possible, or if it could fail.
     */
    private Optional<PlanNode> joinOnSubqueryKeys(PlanNode input, PlanNode subquery, Set<Symbol> correlation, JoinType type, Expression filter)
    {
        if (!isDeterministicPlan(subquery, new CorrelatedNodes(correlation))) {
            return Optional.empty();
        }
        OuterExpressions expressions = OuterExpressions.compute(input, subquery, correlation, context);
        PlanNode rewrittenSubquery = expressions.subquery();
        Set<Symbol> rewrittenCorrelation = findCorrelation(rewrittenSubquery, expressions.outerQuery().getOutputSymbols());
        // A query should not fail because of a key that only the subquery has. But if a node has to stay above the join with the
        // rows of the outer query, that would be much slower. The default optimizer accepts the same failures in this case.
        if (mayFailForOtherBindings(rewrittenSubquery) && !hasNodeThatStaysAboveJoin(rewrittenSubquery, rewrittenCorrelation)) {
            return Optional.empty();
        }
        // The default optimizer does not support these, and most keys can have several rows
        if (checksSingleRowForEachKey(rewrittenSubquery, rewrittenCorrelation)) {
            return Optional.empty();
        }
        return tryUnnest(() -> joinOnBindings(SubqueryKeys.create(expressions, rewrittenCorrelation), expressions.outerQuery(), input, rewrittenSubquery, type, filter));
    }

    private PlanNode runForOuterQuery(PlanNode input, PlanNode subquery, Set<Symbol> correlation, JoinType type, Expression filter)
    {
        return tryUnnest(() -> runForOuterRows(input, subquery, correlation, type, filter))
                .orElseGet(() -> runForDistinctBindings(input, subquery, correlation, type, filter));
    }

    private PlanNode runForDistinctBindings(PlanNode input, PlanNode subquery, Set<Symbol> correlation, JoinType type, Expression filter)
    {
        if (!isDeterministicPlan(subquery, new CorrelatedNodes(correlation))) {
            throw new UnsupportedSubqueryException("Rows of the outer query with the same values would share a random result");
        }
        DistinctBindings bindings = DistinctBindings.create(input, subquery, correlation, mayFailForOtherBindings(subquery), context);
        return joinOnBindings(bindings, bindings.outerQuery(), input, subquery, type, filter);
    }

    private PlanNode runForOuterRows(PlanNode input, PlanNode subquery, Set<Symbol> correlation, JoinType type, Expression filter)
    {
        OuterRows bindings = new OuterRows(input, correlation, context);
        boolean keepsUnmatchedRows = type == LEFT || returnsRowForNoInput(subquery, correlation);
        DependentPlan dependent = new OuterRowPushDown(this, context, bindings, keepsUnmatchedRows).push(subquery);
        Expression condition = keyMapper(bindings.columns(), dependent.keys()).map(filter);
        List<Symbol> outputs = withoutColumns(subquery.getOutputSymbols(), correlation);
        if (type == INNER) {
            Expression predicate = dependent.padding()
                    .map(padding -> filterPresentRows(padding.present().toSymbolReference(), condition))
                    .orElse(condition);
            dependent = dependent.withPlan(context.filter(dependent.plan(), predicate));
        }
        else {
            if (!condition.equals(TRUE)) {
                dependent = PaddingRows.filter(dependent, condition, extractTotalCardinality(subquery).isAtMostScalar(), context);
            }
            dependent = PaddingRows.replaceByNulls(PaddingRows.removeRepeated(dependent, bindings.identifyingKeys(dependent.keys()), context), outputs, context);
        }
        SymbolMapper mapper = keyMapper(bindings.columns(), dependent.keys());
        Assignments.Builder assignments = Assignments.builder()
                .putIdentities(outputs);
        input.getOutputSymbols().forEach(column -> assignments.put(column, mapper.map(column).toSymbolReference()));
        return context.project(dependent.plan(), assignments.build());
    }

    /**
     * Returns a predicate for the rows that are present and match a condition. The parts of a filter can move away from
     * each other, so each part that could fail for a row that is not present has to check that itself.
     */
    private Expression filterPresentRows(Expression present, Expression condition)
    {
        Map<Boolean, List<Expression>> conjuncts = extractConjuncts(condition).stream()
                .collect(partitioningBy(context::mayFail));
        ImmutableList.Builder<Expression> predicates = ImmutableList.<Expression>builder()
                .add(present)
                .addAll(conjuncts.get(false));
        if (!conjuncts.get(true).isEmpty()) {
            predicates.add(ifExpression(present, combineConjuncts(conjuncts.get(true)), FALSE));
        }
        return combineConjuncts(predicates.build());
    }

    /**
     * Returns whether a node of a subquery has a row for the rows of the outer query that nothing below it matches.
     */
    private static boolean returnsRowForNoInput(PlanNode subquery, Set<Symbol> correlation)
    {
        CorrelatedNodes correlatedNodes = new CorrelatedNodes(correlation);
        return searchFrom(subquery)
                .where(node -> (node instanceof EnforceSingleRowNode || (node instanceof AggregationNode aggregation && aggregation.hasEmptyGroupingSet())) &&
                        correlatedNodes.isCorrelated(node))
                .matches();
    }

    /**
     * Runs a subquery for its bindings, and joins the outer query with the result.
     *
     * @param outerQuery the input with all {@link SubqueryBindings#columns()}
     */
    private PlanNode joinOnBindings(BindingDomain bindings, PlanNode outerQuery, PlanNode input, PlanNode subquery, JoinType type, Expression filter)
    {
        List<Symbol> outputs = withoutColumns(subquery.getOutputSymbols(), ImmutableSet.copyOf(bindings.correlatedColumns()));
        DependentPlan dependent = new BindingDomainPushDown(this, context, bindings).push(subquery);
        Side left = new Side(outerQuery, bindings.columns(), input.getOutputSymbols());
        if (dependent.defaultRow().isEmpty()) {
            return BindingJoins.join(
                    type,
                    left,
                    new Side(dependent.plan(), dependent.keys(), outputs),
                    bindings,
                    dependent.nonNullKeys(),
                    ImmutableList.of(),
                    filter,
                    context);
        }
        if (type == LEFT) {
            return DefaultRows.joinSingleRow(left, dependent, outputs, bindings, filter, context);
        }
        return context.filter(DefaultRows.joinSingleRow(left, dependent, outputs, bindings, TRUE, context), filter);
    }

    /**
     * Joins the outer query with the source of a subquery, and computes the columns of the subquery for the joined rows.
     * If the filter reads such a column, the join computes it as part of its condition. The condition can move below the
     * join, and can then also fail for a row of the subquery without a match.
     *
     * @param join joins the outer query with a plan on a condition
     */
    private PlanNode joinAndComputeColumns(PlanNode input, PulledUpCorrelation subquery, List<Symbol> outputs, JoinType type, Expression filter, BiFunction<PlanNode, Expression, PlanNode> join)
    {
        Map<Symbol, Expression> columns = subquery.outputs(outputs);
        PlanNode source = subquery.source();
        ImmutableList.Builder<Expression> conditions = ImmutableList.<Expression>builder()
                .addAll(subquery.predicates())
                .add(inline(columns, filter));
        Assignments.Builder assignments = Assignments.builder()
                .putIdentities(input.getOutputSymbols());
        if (type == INNER || subquery.columns().isEmpty()) {
            assignments.putAll(columns);
        }
        else {
            // The columns must be null in a row that has no match
            Symbol marker = context.symbolAllocator().newSymbol("has_match", BOOLEAN);
            source = context.append(source, ImmutableMap.of(marker, TRUE));
            columns.forEach((output, column) -> {
                boolean isColumnOfSource = column.equals(output.toSymbolReference());
                assignments.put(output, isColumnOfSource ? column : ifExpression(new IsNull(marker.toSymbolReference()), constantNull(output.type()), column));
            });
        }
        return context.project(join.apply(source, combineConjuncts(conditions.build())), assignments.build());
    }

    /**
     * Returns whether a subquery always has the same result for a binding, so that the rows of the outer query with
     * this binding can share it. What does not depend on the outer query is only computed once, even if it is random.
     */
    private static boolean isDeterministicPlan(PlanNode node, CorrelatedNodes correlatedNodes)
    {
        if (!correlatedNodes.isCorrelated(node)) {
            return true;
        }
        return switch (node) {
            case SampleNode _ -> false;
            case ApplyNode apply -> isDeterministicPlan(apply.getInput(), apply.getSubquery(), correlatedNodes);
            case CorrelatedJoinNode join -> isDeterministic(join.getFilter()) && isDeterministicPlan(join.getInput(), join.getSubquery(), correlatedNodes);
            default -> extractExpressionsNonRecursive(node).stream().allMatch(expression -> isDeterministic(expression)) &&
                    node.getSources().stream().allMatch(source -> isDeterministicPlan(source, correlatedNodes));
        };
    }

    private static boolean isDeterministicPlan(PlanNode input, PlanNode subquery, CorrelatedNodes correlatedNodes)
    {
        return isDeterministicPlan(input, correlatedNodes) &&
                // The subquery is computed for each row of the input
                isDeterministicPlan(subquery, new CorrelatedNodes(union(correlatedNodes.columns(), ImmutableSet.copyOf(input.getOutputSymbols()))));
    }

    /**
     * Returns whether a subquery can fail for a binding that the outer query does not have. A query must not fail
     * because of a row that it does not have.
     */
    private boolean mayFailForOtherBindings(PlanNode subquery)
    {
        PlanNode node = subquery;
        while (node instanceof ProjectNode project) {
            if (project.getAssignments().expressions().stream().anyMatch(context::mayFail)) {
                return true;
            }
            node = project.getSource();
        }
        return context.mayFail(withoutSingleRowCheck(node));
    }

    /**
     * Returns whether a scalar subquery inside of a subquery reads the outer query, and would fail for a key that has
     * several rows, whether the outer query has this key or not.
     */
    private static boolean checksSingleRowForEachKey(PlanNode subquery, Set<Symbol> correlation)
    {
        CorrelatedNodes correlatedNodes = new CorrelatedNodes(correlation);
        PlanNode node = subquery;
        while (node instanceof ProjectNode project) {
            node = project.getSource();
        }
        return searchFrom(withoutSingleRowCheck(node))
                .where(source -> source instanceof EnforceSingleRowNode enforce &&
                        !extractTotalCardinality(enforce.getSource()).isAtMostScalar() &&
                        correlatedNodes.isCorrelated(enforce))
                .matches();
    }

    /**
     * Removes the check at the top of a subquery, which only counts the rows after the join with the outer query.
     */
    private static PlanNode withoutSingleRowCheck(PlanNode node)
    {
        return node instanceof EnforceSingleRowNode enforce ? enforce.getSource() : node;
    }

    /**
     * Returns whether a subquery has a node that needs all rows of a binding together, like a limit or a grouping. If the
     * subquery ran for the rows of the outer query, such a node could not move below their join, and the join would
     * return all pairs of rows. An aggregation without grouping keys can move, because the optimizer splits it.
     */
    private static boolean hasNodeThatStaysAboveJoin(PlanNode subquery, Set<Symbol> correlation)
    {
        CorrelatedNodes correlatedNodes = new CorrelatedNodes(correlation);
        return searchFrom(subquery)
                .where(node -> switch (node) {
                    case AggregationNode aggregation -> !aggregation.hasSingleGlobalAggregation() || aggregation.getAggregations().values().stream().anyMatch(Aggregation::isDistinct);
                    case DistinctLimitNode _, LimitNode _, MarkDistinctNode _, RowNumberNode _, SortNode _, TopNNode _, TopNRankingNode _, WindowNode _ -> true;
                    default -> false;
                } && correlatedNodes.isCorrelated(node))
                .matches();
    }

    private PlanNode unnestExists(PlanNode input, PlanNode subquery, Set<Symbol> correlation, Symbol output)
    {
        Symbol hasRow = context.symbolAllocator().newSymbol("subquery_true", BOOLEAN);
        PlanNode rows = rewriteUncorrelated(context.restrictOutputs(subquery, ImmutableSet.of()), new CorrelatedNodes(correlation));
        if (!correlation.isEmpty()) {
            // The distinct keys of the subquery are enough to know which rows of the outer query have a match
            PlanNode anyRow = context.project(new LimitNode(context.nextId(), rows, 1, false), Assignments.of(hasRow, TRUE));
            Optional<PlanNode> joined = joinOnSubqueryKeys(input, anyRow, correlation, LEFT, TRUE);
            if (joined.isPresent()) {
                return context.project(joined.get(), Assignments.builder()
                        .putIdentities(input.getOutputSymbols())
                        .put(output, new Coalesce(ImmutableList.of(hasRow.toSymbolReference(), FALSE)))
                        .build());
            }
        }
        Symbol anyRow = context.symbolAllocator().newSymbol("any_row", BOOLEAN);
        PlanNode aggregation = singleAggregation(
                context.nextId(),
                context.project(rows, Assignments.of(hasRow, TRUE)),
                ImmutableMap.of(anyRow, context.aggregation("bool_or", hasRow)),
                globalAggregation());
        PlanNode exists = context.project(aggregation, Assignments.of(output, new Coalesce(ImmutableList.of(anyRow.toSymbolReference(), FALSE))));
        if (correlation.isEmpty()) {
            return joinUncorrelated(input, exists, INNER, TRUE);
        }
        return runForOuterQuery(input, exists, correlation, INNER, TRUE);
    }

    private PlanNode unnestComparisonWithBounds(PlanNode input, PlanNode subquery, Symbol output, QuantifiedComparison comparison)
    {
        QuantifiedComparisons.Bounds bounds = QuantifiedComparisons.computeBounds(subquery, comparison, context);
        PlanNode joined = unnestJoin(input, bounds.plan(), INNER, TRUE);
        return context.project(joined, Assignments.builder()
                .putIdentities(input.getOutputSymbols())
                .put(output, bounds.result())
                .build());
    }

    PlanNode unnestComparison(PlanNode input, PlanNode subquery, Symbol output, QuantifiedComparison comparison)
    {
        return unnestJoin(input, QuantifiedComparisons.compareAllRows(subquery, comparison, output, context), INNER, TRUE);
    }
}
