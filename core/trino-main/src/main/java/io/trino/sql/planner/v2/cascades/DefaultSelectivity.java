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
package io.trino.sql.planner.v2.cascades;

import io.trino.metadata.ResolvedFunction;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.IrExpressions.Comparison.Equal;
import io.trino.sql.ir.IrExpressions.Comparison.Identical;
import io.trino.sql.ir.IrExpressions.Comparison.LessThan;
import io.trino.sql.ir.IrExpressions.Comparison.LessThanOrEqual;
import io.trino.sql.ir.IrExpressions.Comparison.NotEqual;
import io.trino.sql.ir.Logical;

import java.util.List;
import java.util.function.ToDoubleFunction;

import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.sql.ir.IrExpressions.matchComparison;
import static io.trino.sql.ir.IrUtils.preOrder;
import static io.trino.type.BooleanOperators.NOT_FUNCTION_NAME;
import static io.trino.type.LikeFunctions.LIKE_FUNCTION_NAME;

/**
 * Guesses which fraction of the rows a predicate keeps, for predicates whose selectivity cannot be
 * derived from column statistics.
 * <p>
 * The guesses only have to be good enough to tell a selective predicate from no predicate at all.
 * Without them, one {@code LIKE} would leave the optimizer without an estimate for the whole query.
 * <p>
 * A tenth of the rows for an equality and a third for a range are the classic defaults of System R. They are the same for a
 * value that the query computes, such as an average or a maximum of the same rows. How many rows are above it depends on
 * how the values are distributed, and about that nothing is known.
 */
final class DefaultSelectivity
{
    private static final double EQUAL = 0.1;
    private static final double RANGE = 0.33;
    private static final double LIKE = 0.25;
    private static final double OTHER = 0.5;

    private DefaultSelectivity() {}

    static double defaultSelectivity(Expression predicate)
    {
        return switch (matchComparison(predicate)) {
            case Equal _, Identical _ -> EQUAL;
            case NotEqual _ -> 1 - EQUAL;
            case LessThan _, LessThanOrEqual _ -> RANGE;
            case null -> switch (predicate) {
                case Logical(Logical.Operator operator, List<Expression> terms) -> switch (operator) {
                    case AND -> product(terms, DefaultSelectivity::defaultSelectivity);
                    case OR -> 1 - product(terms, term -> 1 - defaultSelectivity(term));
                };
                case Call(ResolvedFunction function, List<Expression> arguments) when isFunction(function, NOT_FUNCTION_NAME) -> 1 - defaultSelectivity(getOnlyElement(arguments));
                case Call(ResolvedFunction function, _) when isFunction(function, LIKE_FUNCTION_NAME) -> LIKE;
                default -> OTHER;
            };
        };
    }

    static boolean containsLike(Expression predicate)
    {
        return preOrder(predicate).anyMatch(expression -> expression instanceof Call(ResolvedFunction function, _) && isFunction(function, LIKE_FUNCTION_NAME));
    }

    private static double product(List<Expression> terms, ToDoubleFunction<Expression> function)
    {
        return terms.stream()
                .mapToDouble(function)
                .reduce(1, (left, right) -> left * right);
    }

    private static boolean isFunction(ResolvedFunction function, String name)
    {
        return function.name().equals(builtinFunctionName(name));
    }
}
