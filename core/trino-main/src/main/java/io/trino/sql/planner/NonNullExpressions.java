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
package io.trino.sql.planner;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Sets;
import io.trino.spi.function.CatalogSchemaFunctionName;
import io.trino.spi.function.FunctionNullability;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.BooleanType;
import io.trino.spi.type.CharType;
import io.trino.spi.type.DateType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.DoubleType;
import io.trino.spi.type.IntegerType;
import io.trino.spi.type.RealType;
import io.trino.spi.type.SmallintType;
import io.trino.spi.type.TimestampType;
import io.trino.spi.type.TinyintType;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarcharType;
import io.trino.sql.DynamicFilters;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Case;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Coalesce;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.In;
import io.trino.sql.ir.IsNull;
import io.trino.sql.ir.Logical;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.Row;
import io.trino.sql.planner.plan.AggregationNode.Aggregation;
import io.trino.sql.planner.plan.ValuesNode;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.sql.ir.IrExpressions.isComparisonNullOnlyForNullOperands;
import static io.trino.sql.ir.Logical.Operator.AND;
import static io.trino.type.BooleanOperators.NOT_FUNCTION_NAME;

/**
 * Decides which values cannot be null. All answers are conservative: a missing one only costs an optimization, but a wrong
 * one leads to wrong results.
 */
public final class NonNullExpressions
{
    private static final CatalogSchemaFunctionName COUNT = builtinFunctionName("count");
    private static final CatalogSchemaFunctionName NOT = builtinFunctionName(NOT_FUNCTION_NAME);

    private NonNullExpressions() {}

    /**
     * Returns whether the expression has a value in every row where the given symbols have one.
     */
    public static boolean isNonNull(Expression expression, Predicate<Symbol> nonNull)
    {
        return switch (expression) {
            case Constant constant -> constant.value() != null;
            case Reference reference -> nonNull.test(Symbol.from(reference));
            case IsNull _, Row _ -> true;
            case Coalesce coalesce -> coalesce.operands().stream().anyMatch(operand -> isNonNull(operand, nonNull));
            case Case caseExpression -> isNonNull(caseExpression.defaultValue(), nonNull) &&
                    caseExpression.whenClauses().stream().allMatch(clause -> isNonNull(clause.result(), nonNull));
            case Logical logical -> logical.terms().stream().allMatch(term -> isNonNull(term, nonNull));
            case Cast cast -> isNullOnlyForNull(cast) && isNonNull(cast.expression(), nonNull);
            case Call call -> isNullOnlyForNull(call) && strictArguments(call).stream().allMatch(argument -> isNonNull(argument, nonNull));
            default -> false;
        };
    }

    /**
     * Returns symbols that cannot be null in a row where the predicate is true.
     */
    public static Set<Symbol> nonNullIfTrue(Expression predicate)
    {
        if (predicate instanceof Logical logical) {
            List<Set<Symbol>> terms = logical.terms().stream().map(NonNullExpressions::nonNullIfTrue).collect(toImmutableList());
            return logical.operator() == AND ? union(terms) : intersection(terms);
        }
        if (predicate instanceof Call call && call.function().name().equals(NOT)) {
            return nonNullIfFalse(call.arguments().getFirst());
        }
        return nonNullIfNonNull(predicate);
    }

    private static Set<Symbol> nonNullIfFalse(Expression predicate)
    {
        return switch (predicate) {
            case IsNull isNull -> nonNullIfNonNull(isNull.value());
            case Logical logical -> {
                List<Set<Symbol>> terms = logical.terms().stream().map(NonNullExpressions::nonNullIfFalse).collect(toImmutableList());
                yield logical.operator() == AND ? intersection(terms) : union(terms);
            }
            case Call call when call.function().name().equals(NOT) -> nonNullIfTrue(call.arguments().getFirst());
            default -> nonNullIfNonNull(predicate);
        };
    }

    /**
     * Returns the columns of the values that have no null in any row.
     */
    public static Set<Symbol> nonNullValues(ValuesNode node)
    {
        List<Expression> rows = node.getRows().orElse(ImmutableList.of());
        if (rows.isEmpty() || !rows.stream().allMatch(Row.class::isInstance)) {
            return ImmutableSet.of();
        }
        return IntStream.range(0, node.getOutputSymbols().size())
                .filter(column -> rows.stream().allMatch(row -> isNonNull(((Row) row).items().get(column), _ -> false)))
                .mapToObj(node.getOutputSymbols()::get)
                .collect(toImmutableSet());
    }

    /**
     * Returns the complete results of aggregations that always have a value.
     */
    public static Set<Symbol> nonNullAggregates(Map<Symbol, Aggregation> aggregations)
    {
        return aggregations.entrySet().stream()
                .filter(aggregation -> aggregation.getValue().getResolvedFunction().name().equals(COUNT))
                .map(Map.Entry::getKey)
                .collect(toImmutableSet());
    }

    /**
     * Returns symbols that cannot be null in a row where the expression is not null.
     */
    private static Set<Symbol> nonNullIfNonNull(Expression expression)
    {
        return switch (expression) {
            case Reference reference -> ImmutableSet.of(Symbol.from(reference));
            // The value of a cast between other types, such as from JSON, does not have to follow the null of its operand
            case Cast cast when isNullOnlyForNull(cast) -> nonNullIfNonNull(cast.expression());
            // Nothing is in an empty list, not even a null
            case In in when !in.valueList().isEmpty() -> nonNullIfNonNull(in.value());
            // A dynamic filter does not have to be applied, so its rows can have nulls
            case Call call when !DynamicFilters.isDynamicFilterFunction(call.function().name()) -> union(strictArguments(call).stream().map(NonNullExpressions::nonNullIfNonNull).collect(toImmutableList()));
            default -> ImmutableSet.of();
        };
    }

    /**
     * Returns the arguments that make the result null when they are null.
     */
    private static List<Expression> strictArguments(Call call)
    {
        FunctionNullability nullability = call.function().functionNullability();
        List<Expression> arguments = call.arguments();
        return IntStream.range(0, arguments.size())
                .filter(index -> !nullability.isArgumentNullable(index))
                .mapToObj(arguments::get)
                .collect(toImmutableList());
    }

    private static boolean isNullOnlyForNull(Call call)
    {
        return !call.function().functionNullability().isReturnNullable() || isComparisonNullOnlyForNullOperands(call.function());
    }

    private static boolean isNullOnlyForNull(Cast cast)
    {
        return cast.kind() == Cast.Kind.REINTERPRET || (isSimple(cast.expression().type()) && isSimple(cast.type()));
    }

    private static boolean isSimple(Type type)
    {
        return switch (type) {
            case BooleanType _,
                 TinyintType _,
                 SmallintType _,
                 IntegerType _,
                 BigintType _,
                 RealType _,
                 DoubleType _,
                 DecimalType _,
                 DateType _,
                 TimestampType _,
                 CharType _,
                 VarcharType _ -> true;
            default -> false;
        };
    }

    private static Set<Symbol> union(List<Set<Symbol>> sets)
    {
        return sets.stream().flatMap(Set::stream).collect(toImmutableSet());
    }

    private static Set<Symbol> intersection(List<Set<Symbol>> sets)
    {
        return sets.stream()
                .reduce((left, right) -> ImmutableSet.copyOf(Sets.intersection(left, right)))
                .orElseThrow();
    }
}
