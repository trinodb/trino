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
package io.trino.sql.planner.v2.analysis;

import io.trino.Session;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.BooleanType;
import io.trino.spi.type.CharType;
import io.trino.spi.type.DateType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.DoubleType;
import io.trino.spi.type.IntegerType;
import io.trino.spi.type.RealType;
import io.trino.spi.type.SmallintType;
import io.trino.spi.type.TimeType;
import io.trino.spi.type.TimeWithTimeZoneType;
import io.trino.spi.type.TimestampType;
import io.trino.spi.type.TimestampWithTimeZoneType;
import io.trino.spi.type.TinyintType;
import io.trino.spi.type.Type;
import io.trino.spi.type.UuidType;
import io.trino.spi.type.VarbinaryType;
import io.trino.spi.type.VarcharType;
import io.trino.sql.DynamicFilters;
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.FieldReference;
import io.trino.sql.ir.In;
import io.trino.sql.ir.IrExpressions.Comparison;
import io.trino.sql.ir.IsNull;
import io.trino.sql.ir.Logical;
import io.trino.sql.ir.Reference;

import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.sql.ir.IrExpressions.matchComparison;
import static io.trino.sql.planner.v2.analysis.ExpressionFailure.mayFail;
import static io.trino.type.BooleanOperators.NOT_FUNCTION_NAME;

/**
 * Knows which predicates tell nothing about a row that they are evaluated for, except by not selecting it. Only these may
 * move below a security barrier, where they also see the rows that the barrier hides.
 * <p>
 * The name is the one that PostgreSQL uses. This lists what is allowed, so anything new is not leakproof until somebody
 * has looked at it. A function that is declared to never fail is not enough: such a declaration can be wrong, and a plugin
 * can make it.
 */
public final class LeakproofExpressions
{
    private LeakproofExpressions() {}

    /**
     * Returns whether a predicate only compares columns and constants of the same built-in scalar type, or combines such
     * comparisons. It contains no casts and no other functions.
     */
    public static boolean isLeakproof(PlannerContext plannerContext, Session session, Expression predicate)
    {
        return isLeakproofPredicate(predicate) && !mayFail(plannerContext, session, predicate);
    }

    /**
     * Returns whether an expression is a dynamic filter that compares a column with the values of a join. The scan does not
     * evaluate a cast in a dynamic filter, but this leaves it out because nothing else guarantees that.
     */
    public static boolean isLeakproofDynamicFilter(Expression expression)
    {
        return DynamicFilters.getDescriptor(expression)
                .map(DynamicFilters.Descriptor::getInput)
                .filter(LeakproofExpressions::isLeakproofDynamicFilterInput)
                .isPresent();
    }

    /**
     * Returns whether a dynamic filter can compare the values of an expression below a security barrier.
     */
    public static boolean isLeakproofDynamicFilterInput(Expression input)
    {
        return input instanceof Reference && isBuiltinScalar(input.type());
    }

    private static boolean isLeakproofPredicate(Expression expression)
    {
        return switch (expression) {
            case Reference _, Constant _ -> true;
            case FieldReference _ -> isOperand(expression);
            case IsNull isNull -> isOperand(isNull.value());
            case Logical logical -> logical.terms().stream().allMatch(LeakproofExpressions::isLeakproofPredicate);
            case In in -> isOperand(in.value()) &&
                    isBuiltinScalar(in.value().type()) &&
                    in.valueList().stream().allMatch(value -> isOperand(value) && value.type().equals(in.value().type()));
            case Call call when call.function().name().equals(builtinFunctionName(NOT_FUNCTION_NAME)) -> call.arguments().stream().allMatch(LeakproofExpressions::isLeakproofPredicate);
            case Call call when matchComparison(call) instanceof Comparison comparison -> isOperand(comparison.left()) &&
                    isOperand(comparison.right()) &&
                    isBuiltinScalar(comparison.left().type()) &&
                    comparison.left().type().equals(comparison.right().type());
            default -> false;
        };
    }

    /**
     * Returns whether an expression is a constant, a column, or a field of a column. Reading a field never fails.
     */
    private static boolean isOperand(Expression expression)
    {
        return switch (expression) {
            case Constant _, Reference _ -> true;
            case FieldReference field -> isOperand(field.base());
            default -> false;
        };
    }

    /**
     * Returns whether the comparison operators of a type are known to accept all its values. Those of other types, such as
     * arrays with nulls, or types of a plugin, can fail.
     */
    private static boolean isBuiltinScalar(Type type)
    {
        return switch (type) {
            case BooleanType _, TinyintType _, SmallintType _, IntegerType _, BigintType _, RealType _, DoubleType _, DecimalType _ -> true;
            case VarcharType _, CharType _, VarbinaryType _, UuidType _ -> true;
            case DateType _, TimeType _, TimeWithTimeZoneType _, TimestampType _, TimestampWithTimeZoneType _ -> true;
            default -> false;
        };
    }
}
