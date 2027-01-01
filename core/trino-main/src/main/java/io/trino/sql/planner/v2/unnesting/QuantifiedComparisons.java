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
import io.trino.spi.type.Type;
import io.trino.sql.ir.Coalesce;
import io.trino.sql.ir.ComparisonOperator;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.IsNull;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.AggregationNode.Aggregation;
import io.trino.sql.planner.plan.ApplyNode;
import io.trino.sql.planner.plan.ApplyNode.QuantifiedComparison;
import io.trino.sql.planner.plan.ApplyNode.Quantifier;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.PlanNode;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.TypeUtils.typeHasNaN;
import static io.trino.sql.ir.Booleans.FALSE;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.IrExpressions.constantNull;
import static io.trino.sql.ir.IrExpressions.ifExpression;
import static io.trino.sql.ir.IrUtils.combineConjuncts;
import static io.trino.sql.ir.IrUtils.combineDisjuncts;
import static io.trino.sql.planner.plan.AggregationNode.globalAggregation;
import static io.trino.sql.planner.plan.AggregationNode.singleAggregation;
import static java.util.Objects.requireNonNull;

/**
 * Turns the comparison of a value with all rows of a subquery, like {@code value < ALL (subquery)}, into an aggregation
 * of these rows. For some comparisons, it is enough to compare the value with the smallest and the largest value of the
 * subquery. Then the subquery itself does not depend on the value.
 */
final class QuantifiedComparisons
{
    private QuantifiedComparisons() {}

    /**
     * Returns whether the smallest and the largest value decide about a comparison.
     */
    static boolean isDecidedByBounds(QuantifiedComparison comparison)
    {
        Type type = comparison.reference().type();
        // Arrays and rows with nulls have no order
        return type.isOrderable() && type.getTypeParameters().isEmpty() && switch (comparison.operator()) {
            case LESS_THAN, LESS_THAN_OR_EQUAL, GREATER_THAN, GREATER_THAN_OR_EQUAL -> true;
            case EQUAL -> isAll(comparison);
            case NOT_EQUAL -> false;
        };
    }

    /**
     * @param plan returns one row
     * @param result the result of the comparison, as an expression over the plan and the value
     */
    record Bounds(PlanNode plan, Expression result)
    {
        Bounds
        {
            requireNonNull(plan, "plan is null");
            requireNonNull(result, "result is null");
        }
    }

    static Bounds computeBounds(PlanNode subquery, QuantifiedComparison comparison, UnnestingContext context)
    {
        boolean all = isAll(comparison);
        Symbol reference = comparison.reference();
        Symbol min = context.symbolAllocator().newSymbol("min", reference.type());
        Symbol max = context.symbolAllocator().newSymbol("max", reference.type());
        Symbol count = context.symbolAllocator().newSymbol("count_all", BIGINT);
        Symbol nonNullCount = context.symbolAllocator().newSymbol("count_non_null", BIGINT);
        ImmutableMap.Builder<Symbol, Aggregation> aggregations = ImmutableMap.<Symbol, Aggregation>builder()
                .put(min, context.aggregation("min", reference))
                .put(max, context.aggregation("max", reference))
                .put(count, context.aggregation("count"))
                .put(nonNullCount, context.aggregation("count", reference));

        Expression value = comparison.value().toSymbolReference();
        Expression matchesBound = switch (comparison.operator()) {
            case LESS_THAN, LESS_THAN_OR_EQUAL -> compare(comparison, all ? min : max, context);
            case GREATER_THAN, GREATER_THAN_OR_EQUAL -> compare(comparison, all ? max : min, context);
            // A null is unknown against every value, even if the subquery has different ones
            case EQUAL -> ifExpression(new IsNull(value), constantNull(BOOLEAN), combineConjuncts(
                    context.comparison(EQUAL, min.toSymbolReference(), max.toSymbolReference()),
                    context.comparison(EQUAL, value, max.toSymbolReference())));
            case NOT_EQUAL -> throw new IllegalArgumentException("Bounds do not decide about " + comparison);
        };
        PlanNode source = subquery;
        if (all && typeHasNaN(reference.type())) {
            // Not a number compares false with every value, but the bounds leave it out
            Symbol isNaN = context.symbolAllocator().newSymbol("is_nan", BOOLEAN);
            Symbol anyNaN = context.symbolAllocator().newSymbol("any_nan", BOOLEAN);
            source = context.append(subquery, ImmutableMap.of(isNaN, context.call("is_nan", reference.toSymbolReference())));
            aggregations.put(anyNaN, context.aggregation("bool_or", isNaN));
            matchesBound = ifExpression(
                    combineConjuncts(anyNaN.toSymbolReference(), context.isNotNull(comparison.value())),
                    FALSE,
                    matchesBound);
        }

        // A null in the subquery makes the result unknown, unless the other values already decide about it
        Expression withoutDecision = all ? TRUE : FALSE;
        Expression unknownIfNull = ifExpression(
                context.comparison(EQUAL, count.toSymbolReference(), nonNullCount.toSymbolReference()),
                withoutDecision,
                constantNull(BOOLEAN));
        Expression result = ifExpression(
                context.comparison(EQUAL, count.toSymbolReference(), new Constant(BIGINT, 0L)),
                withoutDecision,
                all ? combineConjuncts(matchesBound, unknownIfNull) : combineDisjuncts(ImmutableList.of(matchesBound, unknownIfNull)));
        return new Bounds(singleAggregation(context.nextId(), source, aggregations.buildOrThrow(), globalAggregation()), result);
    }

    /**
     * Returns a plan with one row, with the result of comparing the value with each row of a subquery. It follows the rules
     * of SQL for nulls: the result is null if a comparison that is null could change it.
     *
     * @param output the column for the result
     */
    static PlanNode compareAllRows(PlanNode subquery, QuantifiedComparison comparison, Symbol output, UnnestingContext context)
    {
        boolean all = isAll(comparison);
        Symbol matches = context.symbolAllocator().newSymbol("comparison", BOOLEAN);
        PlanNode compared = context.project(subquery, Assignments.of(matches, compare(comparison, comparison.reference(), context)));
        // Leave out the rows that cannot change the result
        Expression decisive = matches.toSymbolReference();
        if (all) {
            decisive = context.not(decisive);
        }
        PlanNode decisiveRows = context.filter(compared, new Coalesce(ImmutableList.of(decisive, TRUE)));

        Symbol result = context.symbolAllocator().newSymbol("result", BOOLEAN);
        Symbol count = context.symbolAllocator().newSymbol("count", BIGINT);
        PlanNode aggregation = singleAggregation(
                context.nextId(),
                decisiveRows,
                ImmutableMap.of(
                        result, context.aggregation(all ? "bool_and" : "bool_or", matches),
                        count, context.aggregation("count")),
                globalAggregation());
        return context.project(aggregation, Assignments.of(output, ifExpression(
                context.comparison(EQUAL, count.toSymbolReference(), new Constant(BIGINT, 0L)),
                all ? TRUE : FALSE,
                result.toSymbolReference())));
    }

    private static boolean isAll(QuantifiedComparison comparison)
    {
        return comparison.quantifier() == Quantifier.ALL;
    }

    private static Expression compare(QuantifiedComparison comparison, Symbol reference, UnnestingContext context)
    {
        return context.comparison(toComparisonOperator(comparison.operator()), comparison.value().toSymbolReference(), reference.toSymbolReference());
    }

    private static ComparisonOperator toComparisonOperator(ApplyNode.Operator operator)
    {
        return switch (operator) {
            case EQUAL -> ComparisonOperator.EQUAL;
            case NOT_EQUAL -> ComparisonOperator.NOT_EQUAL;
            case LESS_THAN -> ComparisonOperator.LESS_THAN;
            case LESS_THAN_OR_EQUAL -> ComparisonOperator.LESS_THAN_OR_EQUAL;
            case GREATER_THAN -> ComparisonOperator.GREATER_THAN;
            case GREATER_THAN_OR_EQUAL -> ComparisonOperator.GREATER_THAN_OR_EQUAL;
        };
    }
}
