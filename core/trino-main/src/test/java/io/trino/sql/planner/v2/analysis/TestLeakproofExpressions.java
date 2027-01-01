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

import com.google.common.collect.ImmutableList;
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Coalesce;
import io.trino.sql.ir.ComparisonOperator;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.FieldReference;
import io.trino.sql.ir.In;
import io.trino.sql.ir.IsNull;
import io.trino.sql.ir.Logical;
import io.trino.sql.ir.Reference;
import org.junit.jupiter.api.Test;

import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.spi.function.OperatorType.ADD;
import static io.trino.spi.function.OperatorType.DIVIDE;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MICROS;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN;
import static io.trino.sql.ir.IrExpressions.ifExpression;
import static io.trino.sql.ir.IrExpressions.not;
import static io.trino.sql.ir.Logical.Operator.AND;
import static io.trino.sql.ir.Logical.Operator.OR;
import static io.trino.sql.ir.TestingIr.between;
import static io.trino.sql.ir.TestingIr.comparison;
import static io.trino.sql.planner.TestingPlannerContext.PLANNER_CONTEXT;
import static io.trino.type.JsonType.JSON;
import static io.trino.type.LikePatternType.LIKE_PATTERN;
import static org.assertj.core.api.Assertions.assertThat;

final class TestLeakproofExpressions
{
    private static final TestingFunctionResolution FUNCTIONS = new TestingFunctionResolution();
    private static final Reference NUMBER = new Reference(BIGINT, "number");
    private static final Reference TEXT = new Reference(VARCHAR, "text");
    private static final Expression SAFE = comparison(EQUAL, NUMBER, new Constant(BIGINT, 1L));

    @Test
    void testComparisons()
    {
        for (Type type : ImmutableList.of(BOOLEAN, INTEGER, BIGINT, DOUBLE, createDecimalType(38, 2), VARCHAR, DATE, TIMESTAMP_TZ_MICROS)) {
            Reference left = new Reference(type, "left");
            Reference right = new Reference(type, "right");
            for (ComparisonOperator operator : ComparisonOperator.values()) {
                assertLeakproof(comparison(operator, left, right));
            }
            assertLeakproof(new In(left, ImmutableList.of(right, new Constant(type, null))));
            assertLeakproof(new IsNull(left));
        }
        assertLeakproof(between(NUMBER, new Constant(BIGINT, 1L), new Constant(BIGINT, 5L)));
        Reference row = new Reference(RowType.anonymousRow(BIGINT, VARCHAR), "row");
        assertLeakproof(comparison(GREATER_THAN, new FieldReference(row, 0), new Constant(BIGINT, 1L)));
    }

    @Test
    void testCombinations()
    {
        Expression unsafe = comparison(EQUAL, divide(NUMBER), new Constant(BIGINT, 1L));
        assertLeakproof(negate(SAFE));
        assertLeakproof(negate(new IsNull(TEXT)));
        assertLeaky(negate(unsafe));
        for (Logical.Operator operator : ImmutableList.of(AND, OR)) {
            assertLeakproof(new Logical(operator, ImmutableList.of(SAFE, new IsNull(TEXT))));
            assertLeaky(new Logical(operator, ImmutableList.of(SAFE, unsafe)));
        }
    }

    @Test
    void testOtherExpressions()
    {
        // Arithmetic, also where the optimizer ignores an overflow
        assertLeaky(comparison(EQUAL, divide(NUMBER), new Constant(BIGINT, 1L)));
        assertLeaky(comparison(EQUAL, new Call(FUNCTIONS.resolveOperator(ADD, ImmutableList.of(BIGINT, BIGINT)), ImmutableList.of(NUMBER, NUMBER)), new Constant(BIGINT, 1L)));
        assertLeaky(new IsNull(divide(NUMBER)));
        assertLeaky(new In(NUMBER, ImmutableList.of(new Constant(BIGINT, 1L), divide(NUMBER))));
        // Casts, also those that never fail
        assertLeaky(comparison(EQUAL, new Cast(TEXT, BIGINT), new Constant(BIGINT, 1L)));
        assertLeaky(comparison(EQUAL, new Cast(new Reference(INTEGER, "integer"), BIGINT), new Constant(BIGINT, 1L)));
        // Functions, also those that never fail
        ResolvedFunction length = FUNCTIONS.resolveFunction("length", fromTypes(VARCHAR));
        assertLeaky(comparison(EQUAL, new Call(length, ImmutableList.of(TEXT)), new Constant(BIGINT, 1L)));
        ResolvedFunction like = FUNCTIONS.resolveFunction("$like", fromTypes(VARCHAR, LIKE_PATTERN));
        assertLeaky(new Call(like, ImmutableList.of(TEXT, new Reference(LIKE_PATTERN, "pattern"))));
        // Conditional expressions
        assertLeaky(ifExpression(SAFE, SAFE, SAFE));
        assertLeaky(new Coalesce(SAFE, new Constant(BOOLEAN, false)));
    }

    @Test
    void testOtherTypes()
    {
        // Comparing arrays and rows fails for some nulls
        for (Type type : ImmutableList.of(new ArrayType(BIGINT), RowType.anonymousRow(BIGINT), JSON)) {
            Reference left = new Reference(type, "left");
            Reference right = new Reference(type, "right");
            assertLeaky(comparison(EQUAL, left, right));
            assertLeaky(new In(left, ImmutableList.of(right)));
        }
    }

    @Test
    void testDynamicFilterInputs()
    {
        assertThat(LeakproofExpressions.isLeakproofDynamicFilterInput(NUMBER)).isTrue();
        assertThat(LeakproofExpressions.isLeakproofDynamicFilterInput(new Cast(TEXT, BIGINT))).isFalse();
        assertThat(LeakproofExpressions.isLeakproofDynamicFilterInput(divide(NUMBER))).isFalse();
        assertThat(LeakproofExpressions.isLeakproofDynamicFilterInput(new Reference(new ArrayType(BIGINT), "array"))).isFalse();
    }

    private static Expression divide(Expression value)
    {
        return new Call(FUNCTIONS.resolveOperator(DIVIDE, ImmutableList.of(BIGINT, BIGINT)), ImmutableList.of(new Constant(BIGINT, 1L), value));
    }

    private static Expression negate(Expression value)
    {
        return not(PLANNER_CONTEXT.getMetadata(), getCharVarcharCoercion(TEST_SESSION), value);
    }

    private static void assertLeakproof(Expression expression)
    {
        assertThat(LeakproofExpressions.isLeakproof(PLANNER_CONTEXT, TEST_SESSION, expression)).as(expression.toString()).isTrue();
    }

    private static void assertLeaky(Expression expression)
    {
        assertThat(LeakproofExpressions.isLeakproof(PLANNER_CONTEXT, TEST_SESSION, expression)).as(expression.toString()).isFalse();
    }
}
