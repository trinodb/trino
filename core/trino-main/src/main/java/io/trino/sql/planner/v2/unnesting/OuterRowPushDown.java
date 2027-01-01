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

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.sql.ir.Expression;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolsExtractor;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.CorrelatedJoinNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.JoinType;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.SampleNode;
import io.trino.sql.planner.plan.UnnestNode;
import io.trino.sql.planner.v2.unnesting.DependentPlan.Padding;
import io.trino.sql.planner.v2.unnesting.PaddingRows.MaskedAggregations;
import io.trino.sql.planner.v2.unnesting.SubqueryBindings.BindingPlan;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.collect.Sets.union;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.sql.ir.Booleans.FALSE;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.ir.IrUtils.combineConjuncts;
import static io.trino.sql.planner.optimizations.QueryCardinalityUtil.extractTotalCardinality;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.plan.JoinType.LEFT;
import static io.trino.sql.planner.plan.JoinType.RIGHT;
import static io.trino.sql.planner.v2.analysis.Correlations.findCorrelation;

/**
 * Runs a subquery for each row of the outer query, see {@link OuterRows}. The result has the columns of these rows, so there
 * is no join with the outer query afterwards.
 * <p>
 * Only one part of the subquery can use the rows of the outer query, because a second copy could not be told to belong to
 * the same rows. If both sides of a join depend on them, the right side becomes a subquery of the left one.
 * <p>
 * A row of the outer query that has no match must not get lost if a node above still has a result for it. It stays in the plan
 * as a padding row, see {@link Padding}, so no plan here has a default row.
 */
final class OuterRowPushDown
        extends DependentJoinPushDown
{
    private final OuterRows bindings;
    private final boolean keepsUnmatchedRows;

    /**
     * @param unnester plans the subqueries inside of this one
     * @param keepsUnmatchedRows whether the plan must have rows for the bindings that the subquery returns none for
     */
    OuterRowPushDown(SubqueryUnnester unnester, UnnestingContext context, OuterRows bindings, boolean keepsUnmatchedRows)
    {
        super(unnester, context, bindings);
        this.bindings = bindings;
        this.keepsUnmatchedRows = keepsUnmatchedRows;
    }

    @Override
    protected DependentPlan addDescribedRows(DependentPlan dependent, List<Symbol> outputs)
    {
        // Padding rows are part of the plan
        return dependent;
    }

    @Override
    protected DependentPlan joinBindings(List<Expression> predicates, PlanNode source)
    {
        BindingPlan bindingPlan = bindings.createPlan();
        List<Expression> conjuncts = mapToKeys(predicates, bindingPlan.keys());
        Expression filter = combineConjuncts(conjuncts);
        if (!keepsUnmatchedRows || (filter.equals(TRUE) && extractTotalCardinality(source).isAtLeastScalar())) {
            return joinMatches(bindingPlan, conjuncts, source);
        }
        DependentPlan rows = new DependentPlan(bindingPlan.plan(), bindingPlan.keys(), ImmutableSet.of());
        return isSingleEmptyRow(source) ? PaddingRows.filter(rows, filter, true, context) : keepRowsWithoutMatch(rows, source, filter);
    }

    /**
     * Joins the rows of the outer query with a part of the subquery that does not depend on them.
     */
    private DependentPlan keepRowsWithoutMatch(DependentPlan rows, PlanNode source, Expression filter)
    {
        Symbol present = context.symbolAllocator().newSymbol("present", BOOLEAN);
        PlanNode marked = context.append(source, ImmutableMap.of(present, TRUE));
        return rows
                .withPlan(BindingJoins.joinOnFilter(LEFT, rows.plan(), marked, filter, context))
                .withPadding(new Padding(present, false, ImmutableSet.copyOf(source.getOutputSymbols())));
    }

    @Override
    protected DependentPlan pushThroughFilter(FilterNode node, boolean ordered)
    {
        DependentPlan source = push(node.getSource(), ordered);
        Expression predicate = bindings.mapper(source.keys()).map(node.getPredicate());
        if (keepsUnmatchedRows) {
            return PaddingRows.filter(source, predicate, extractTotalCardinality(node.getSource()).isAtMostScalar(), context);
        }
        return filterRows(source, predicate);
    }

    @Override
    protected DependentPlan project(DependentPlan source, Map<Symbol, Expression> outputs)
    {
        return PaddingRows.project(source, outputs, context);
    }

    @Override
    protected DependentPlan pushThroughAggregation(AggregationNode node)
    {
        requireSingleStep(node);
        DependentPlan source = pushWithAllRows(node.getSource());
        MaskedAggregations masked = PaddingRows.mask(source, mapAggregations(node, source), context);
        DependentPlan result = aggregate(node, source, masked.source(), masked.aggregations());
        if (node.hasSingleGlobalAggregation()) {
            checkState(keepsUnmatchedRows, "Aggregation has no row for a binding without a match");
        }
        else if (node.hasEmptyGroupingSet()) {
            throw new UnsupportedSubqueryException("Grouping sets need the rows of the outer query again for their empty sets");
        }
        return result;
    }

    @Override
    protected DependentPlan pushThroughJoin(JoinNode node)
    {
        JoinType type = node.getType();
        Expression condition = combineConditions(node.getCriteria(), node.getFilter());
        boolean flips = type == RIGHT || (type == INNER && !correlatedNodes.isCorrelated(node.getLeft()));
        return pushThroughLeftSide(
                flips ? node.getRight() : node.getLeft(),
                flips ? node.getLeft() : node.getRight(),
                type == RIGHT ? LEFT : type,
                condition);
    }

    @Override
    protected DependentPlan pushThroughCorrelatedJoin(CorrelatedJoinNode node)
    {
        return pushThroughLeftSide(node.getInput(), node.getSubquery(), node.getType(), node.getFilter());
    }

    /**
     * Pushes the rows of the outer query into the left side of a join. The right side becomes a subquery of the left one,
     * because the rows of the outer query cannot be pushed into both.
     */
    private DependentPlan pushThroughLeftSide(PlanNode left, PlanNode right, JoinType type, Expression filter)
    {
        if (type != INNER && type != LEFT) {
            throw new UnsupportedSubqueryException("Join of type " + type + " that depends on the rows of the outer query");
        }
        DependentPlan source = pushWithAllRows(left);
        if (context.mayFail(filter)) {
            requireNoPadding(source, "an expression could fail for them");
        }
        Set<Symbol> read = ImmutableSet.<Symbol>builder()
                .addAll(findCorrelation(right, correlation))
                .addAll(SymbolsExtractor.extractAll(filter))
                .build();
        Expression condition = source.padding()
                .map(padding -> combineConjuncts(padding.present().toSymbolReference(), filter))
                .orElse(filter);
        if (type == LEFT || !keepsUnmatchedRows) {
            return pushThroughInput(source, right, read, input -> unnester.unnestJoin(input, right, type, condition))
                    .mapPadding(padding -> padding.withNulls(union(padding.nulls(), ImmutableSet.copyOf(right.getOutputSymbols()))));
        }
        Symbol present = context.symbolAllocator().newSymbol("present", BOOLEAN);
        PlanNode marked = context.append(right, ImmutableMap.of(present, TRUE));
        boolean mayRepeat = !extractTotalCardinality(left).isAtMostScalar() || source.padding().map(Padding::mayRepeat).orElse(false);
        return pushThroughInput(source, right, read, input -> unnester.unnestJoin(input, marked, LEFT, condition))
                .withPadding(new Padding(present, mayRepeat, ImmutableSet.copyOf(right.getOutputSymbols())));
    }

    @Override
    protected DependentPlan unnest(UnnestNode node, DependentPlan source)
    {
        if (!keepsUnmatchedRows || node.getJoinType() == LEFT) {
            // A padding row can have elements as well
            return super.unnest(node, source)
                    .mapPadding(padding -> padding.withMayRepeat(true));
        }
        // The ordinality tells which rows only keep a row of the outer query without elements
        Symbol ordinality = node.getOrdinalitySymbol().orElseGet(() -> context.symbolAllocator().newSymbol("ordinality", BIGINT));
        DependentPlan unnested = PaddingRows.filter(
                source.withPlan(createUnnest(node, source, LEFT, Optional.of(ordinality))),
                context.isNotNull(ordinality),
                extractTotalCardinality(node.getSource()).isAtMostScalar(),
                context);
        if (source.padding().isPresent()) {
            return unnested.mapPadding(padding -> padding.withMayRepeat(true));
        }
        return unnested.mapPadding(padding -> padding.withNulls(node.getMappings().stream()
                .flatMap(mapping -> mapping.getOutputs().stream())
                .collect(toImmutableSet())));
    }

    @Override
    protected DependentPlan pushThroughSample(SampleNode node)
    {
        if (keepsUnmatchedRows) {
            throw new UnsupportedSubqueryException("Sample would drop rows of the outer query");
        }
        return super.pushThroughSample(node);
    }

    @Override
    protected DependentPlan requireSingleRow(DependentPlan source, List<Symbol> outputs, boolean isAtMostScalar)
    {
        checkState(keepsUnmatchedRows, "Scalar subquery has no row for a binding without a match");
        List<Symbol> partitionBy = bindings.identifyingKeys(source.keys());
        DependentPlan single = isAtMostScalar ? PaddingRows.removeRepeated(source, partitionBy, context) : PaddingRows.requireSingleRow(source, partitionBy, context);
        return PaddingRows.replaceByNulls(single, outputs, context);
    }

    @Override
    protected DependentPlan withoutRows(DependentPlan source)
    {
        if (keepsUnmatchedRows) {
            return PaddingRows.filter(source, FALSE, false, context);
        }
        return super.withoutRows(source);
    }
}
