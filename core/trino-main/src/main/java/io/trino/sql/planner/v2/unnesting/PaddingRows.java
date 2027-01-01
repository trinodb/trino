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
import io.trino.spi.connector.SortOrder;
import io.trino.spi.function.FunctionNullability;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.OrderingScheme;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.AggregationNode.Aggregation;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.TopNRankingNode.RankingType;
import io.trino.sql.planner.v2.unnesting.DependentPlan.Padding;
import io.trino.sql.planner.v2.unnesting.DependentPlan.Renamed;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.Iterables.concat;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.sql.ir.Booleans.FALSE;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.IrExpressions.constantNull;
import static io.trino.sql.ir.IrExpressions.ifExpression;
import static io.trino.sql.ir.IrExpressions.isConstantNull;
import static io.trino.sql.ir.IrUtils.combineConjuncts;
import static java.util.function.Function.identity;

/**
 * Computes the results of nodes for plans that keep the rows of the outer query that the subquery has no rows for. The
 * columns of the outer query are there in every row, and {@link Padding} tells which rows the subquery returns.
 *
 * @see OuterRows
 */
final class PaddingRows
{
    private PaddingRows() {}

    /**
     * Turns the rows that do not match a predicate into padding rows.
     *
     * @param isAtMostScalar whether the subquery returns at most one row before the filter
     */
    static DependentPlan filter(DependentPlan source, Expression predicate, boolean isAtMostScalar, UnnestingContext context)
    {
        Symbol present = context.symbolAllocator().newSymbol("present", BOOLEAN);
        Expression matches = source.padding()
                .map(padding -> ifExpression(padding.present().toSymbolReference(), predicate, FALSE))
                .orElse(predicate);
        boolean mayRepeat = !isAtMostScalar || source.padding().map(Padding::mayRepeat).orElse(false);
        return source
                .withPlan(context.append(source.plan(), ImmutableMap.of(present, matches)))
                .withPadding(new Padding(present, mayRepeat, ImmutableSet.of()));
    }

    /**
     * Replaces the columns of a plan, without an error for the values of a padding row.
     *
     * @param outputs the new columns
     */
    static DependentPlan project(DependentPlan source, Map<Symbol, Expression> outputs, UnnestingContext context)
    {
        if (source.padding().isEmpty()) {
            return source.project(outputs, context);
        }
        Padding padding = source.padding().get();
        Map<Symbol, Expression> valuesWithoutRow = padding.nulls().stream()
                .collect(toImmutableMap(identity(), symbol -> constantNull(symbol.type())));
        ImmutableSet.Builder<Symbol> nulls = ImmutableSet.builder();
        Assignments.Builder assignments = Assignments.builder()
                .putIdentities(source.hiddenColumns());
        outputs.forEach((output, expression) -> {
            if (context.mayFail(expression)) {
                assignments.put(output, ifExpression(padding.present().toSymbolReference(), expression, constantNull(output.type())));
                nulls.add(output);
                return;
            }
            assignments.put(output, expression);
            if (isConstantNull(context.evaluate(expression, valuesWithoutRow))) {
                nulls.add(output);
            }
        });
        return source
                .withPlan(context.project(source.plan(), assignments.build()))
                .withPadding(padding.withNulls(nulls.build()));
    }

    /**
     * Turns the padding rows into rows of nulls that the subquery returns.
     */
    static DependentPlan replaceByNulls(DependentPlan source, Collection<Symbol> outputs, UnnestingContext context)
    {
        if (source.padding().isEmpty()) {
            return source;
        }
        Renamed renamed = source.withNewSymbols(ImmutableList.copyOf(outputs), context);
        DependentPlan rows = renamed.dependent();
        Padding padding = rows.padding().orElseThrow();
        Assignments.Builder assignments = Assignments.builder()
                .putIdentities(rows.keys());
        for (Symbol output : ImmutableSet.copyOf(outputs)) {
            Symbol column = renamed.mapper().map(output);
            Expression value = column.toSymbolReference();
            if (!padding.nulls().contains(column)) {
                value = ifExpression(padding.present().toSymbolReference(), value, constantNull(output.type()));
            }
            assignments.put(output, value);
        }
        return new DependentPlan(context.project(rows.plan(), assignments.build()), rows.keys(), rows.nonNullKeys());
    }

    /**
     * Fails the query if there are two rows for a binding, and returns one row for each of them.
     *
     * @param partitionBy keys that tell the bindings apart
     */
    static DependentPlan requireSingleRow(DependentPlan source, List<Symbol> partitionBy, UnnestingContext context)
    {
        Symbol rowNumber = context.symbolAllocator().newSymbol("row_number", BIGINT);
        Expression isFirst = context.comparison(EQUAL, rowNumber.toSymbolReference(), new Constant(BIGINT, 1L));
        Optional<Padding> repeated = source.padding().filter(Padding::mayRepeat);
        // Two rows are enough to know that there are too many
        PlanNode numbered = repeated
                .map(padding -> context.rank(source.plan(), partitionBy, presentRowsFirst(padding), RankingType.ROW_NUMBER, 2, rowNumber))
                .orElseGet(() -> context.limitRows(source.plan(), partitionBy, 2, rowNumber));
        Expression isValid = repeated
                .map(padding -> ifExpression(padding.present().toSymbolReference(), context.failForSecondRow(), FALSE))
                .orElseGet(context::failForSecondRow);
        return source
                .withPlan(context.filter(numbered, ifExpression(isFirst, TRUE, isValid)))
                .mapPadding(padding -> padding.withMayRepeat(false));
    }

    /**
     * Removes the padding rows of bindings that have other rows.
     *
     * @param partitionBy keys that tell the bindings apart
     */
    static DependentPlan removeRepeated(DependentPlan source, List<Symbol> partitionBy, UnnestingContext context)
    {
        if (!source.padding().map(Padding::mayRepeat).orElse(false)) {
            return source;
        }
        Padding padding = source.padding().get();
        Symbol rowNumber = context.symbolAllocator().newSymbol("row_number", BIGINT);
        PlanNode numbered = context.number(source.plan(), partitionBy, presentRowsFirst(padding), "row_number", rowNumber);
        Expression isFirst = context.comparison(EQUAL, rowNumber.toSymbolReference(), new Constant(BIGINT, 1L));
        return source
                .withPlan(context.filter(numbered, ifExpression(padding.present().toSymbolReference(), TRUE, isFirst)))
                .withPadding(padding.withMayRepeat(false));
    }

    private static OrderingScheme presentRowsFirst(Padding padding)
    {
        return new OrderingScheme(ImmutableList.of(padding.present()), ImmutableMap.of(padding.present(), SortOrder.DESC_NULLS_LAST));
    }

    /**
     * Returns the order for a limit that keeps a padding row only if there are not enough others.
     */
    static Optional<OrderingScheme> presentRowsFirst(DependentPlan source, Optional<OrderingScheme> ordering)
    {
        Optional<OrderingScheme> presentFirst = source.padding()
                .filter(Padding::mayRepeat)
                .map(PaddingRows::presentRowsFirst);
        if (presentFirst.isEmpty() || ordering.isEmpty()) {
            return presentFirst.or(() -> ordering);
        }
        return Optional.of(new OrderingScheme(
                ImmutableList.copyOf(concat(presentFirst.get().orderBy(), ordering.get().orderBy())),
                ImmutableMap.<Symbol, SortOrder>builder()
                        .putAll(presentFirst.get().orderings())
                        .putAll(ordering.get().orderings())
                        .buildOrThrow()));
    }

    /**
     * Makes aggregations leave out padding rows.
     */
    static MaskedAggregations mask(DependentPlan source, Map<Symbol, Aggregation> aggregations, UnnestingContext context)
    {
        if (source.padding().isEmpty()) {
            return new MaskedAggregations(source.plan(), aggregations);
        }
        Padding padding = source.padding().get();
        ImmutableMap.Builder<Symbol, Expression> masks = ImmutableMap.builder();
        ImmutableMap.Builder<Symbol, Aggregation> maskedAggregations = ImmutableMap.builder();
        aggregations.forEach((output, aggregation) -> {
            if (ignoresNulls(aggregation, padding.nulls())) {
                maskedAggregations.put(output, aggregation);
                return;
            }
            Symbol mask = padding.present();
            if (aggregation.getMask().isPresent()) {
                mask = context.symbolAllocator().newSymbol("mask", BOOLEAN);
                masks.put(mask, combineConjuncts(aggregation.getMask().get().toSymbolReference(), padding.present().toSymbolReference()));
            }
            maskedAggregations.put(output, new Aggregation(
                    aggregation.getResolvedFunction(),
                    aggregation.getArguments(),
                    aggregation.isDistinct(),
                    aggregation.getFilter(),
                    aggregation.getOrderingScheme(),
                    Optional.of(mask)));
        });
        return new MaskedAggregations(context.append(source.plan(), masks.buildOrThrow()), maskedAggregations.buildOrThrow());
    }

    record MaskedAggregations(PlanNode source, Map<Symbol, Aggregation> aggregations) {}

    /**
     * Returns whether an aggregation leaves out all rows in which the given columns are null.
     */
    private static boolean ignoresNulls(Aggregation aggregation, Set<Symbol> nulls)
    {
        FunctionNullability nullability = aggregation.getResolvedFunction().functionNullability();
        List<Expression> arguments = aggregation.getArguments();
        for (int i = 0; i < arguments.size(); i++) {
            if (!nullability.isArgumentNullable(i) && arguments.get(i) instanceof Reference reference && nulls.contains(Symbol.from(reference))) {
                return true;
            }
        }
        return false;
    }
}
