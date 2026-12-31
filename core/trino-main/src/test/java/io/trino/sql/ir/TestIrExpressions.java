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
package io.trino.sql.ir;

import com.google.common.collect.ImmutableList;
import io.airlift.slice.Slice;
import io.trino.json.JsonItems;
import io.trino.metadata.InternalFunctionBundle;
import io.trino.metadata.Metadata;
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.spi.function.OperatorType;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.SqlType;
import io.trino.spi.type.Int128;
import io.trino.spi.type.StandardTypes;
import io.trino.spi.type.TrinoNumber;
import io.trino.spi.type.Type;
import io.trino.sql.ir.IrExpressions.Between;
import io.trino.sql.ir.IrExpressions.Comparison;
import io.trino.sql.ir.IrExpressions.NullIf;
import io.trino.sql.planner.Symbol;
import io.trino.type.CharVarcharCoercion;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.math.BigInteger;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.spi.function.OperatorType.DIVIDE;
import static io.trino.spi.function.OperatorType.MODULO;
import static io.trino.spi.function.OperatorType.NEGATION;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.NumberType.NUMBER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN_OR_EQUAL;
import static io.trino.sql.ir.ComparisonOperator.IDENTICAL;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN_OR_EQUAL;
import static io.trino.sql.ir.ComparisonOperator.NOT_EQUAL;
import static io.trino.sql.ir.IrExpressions.constantNull;
import static io.trino.sql.ir.IrExpressions.ifExpression;
import static io.trino.sql.ir.IrExpressions.matchBetween;
import static io.trino.sql.ir.IrExpressions.matchComparison;
import static io.trino.sql.ir.IrExpressions.matchNullIf;
import static io.trino.sql.ir.IrExpressions.mayBeNull;
import static io.trino.sql.ir.IrExpressions.mayFail;
import static io.trino.sql.ir.IrExpressions.mayReturnNullOnNonNullInput;
import static io.trino.sql.ir.IrExpressions.not;
import static io.trino.sql.ir.Logical.Operator.AND;
import static io.trino.sql.ir.TestingIr.between;
import static io.trino.sql.ir.TestingIr.comparison;
import static io.trino.sql.ir.TestingIr.nullIf;
import static io.trino.sql.planner.TestingPlannerContext.PLANNER_CONTEXT;
import static io.trino.sql.planner.TestingSymbolAllocator.emptySymbolAllocator;
import static io.trino.transaction.InMemoryTransactionManager.createTestTransactionManager;
import static io.trino.type.IntervalDayTimeType.INTERVAL_DAY_TIME;
import static io.trino.type.JsonType.JSON;
import static java.math.BigInteger.TEN;
import static org.assertj.core.api.Assertions.assertThat;

public class TestIrExpressions
{
    private static final CharVarcharCoercion CHAR_VARCHAR_COERCION = getCharVarcharCoercion(TEST_SESSION);
    private static final TestingFunctionResolution FUNCTIONS = new TestingFunctionResolution(createTestTransactionManager(), PLANNER_CONTEXT);
    private static final ResolvedFunction LENGTH = FUNCTIONS.resolveFunction("length", fromTypes(VARCHAR));
    private static final ResolvedFunction REPLACE = FUNCTIONS.resolveFunction("replace", fromTypes(VARCHAR, VARCHAR, VARCHAR));
    private static final ResolvedFunction SPLIT_PART = FUNCTIONS.resolveFunction("split_part", fromTypes(VARCHAR, VARCHAR, BIGINT));
    private static final ResolvedFunction NEGATION_BIGINT = new TestingFunctionResolution().resolveOperator(NEGATION, ImmutableList.of(BIGINT));
    private static final ResolvedFunction RANDOM = new TestingFunctionResolution().resolveFunction("random", fromTypes());

    @Test
    public void testMayBeNullConstantsAndReferences()
    {
        assertThat(mayBeNull(PLANNER_CONTEXT, CHAR_VARCHAR_COERCION, new Constant(BIGINT, 1L))).isFalse();
        assertThat(mayBeNull(PLANNER_CONTEXT, CHAR_VARCHAR_COERCION, constantNull(BIGINT))).isTrue();
        assertThat(mayBeNull(PLANNER_CONTEXT, CHAR_VARCHAR_COERCION, new Reference(BIGINT, "x"))).isTrue();
        assertThat(mayBeNull(PLANNER_CONTEXT, CHAR_VARCHAR_COERCION, new IsNull(new Reference(BIGINT, "x")))).isFalse();
    }

    @Test
    public void testMayBeNullCall()
    {
        assertThat(mayBeNull(PLANNER_CONTEXT, CHAR_VARCHAR_COERCION, not(PLANNER_CONTEXT.getMetadata(), CHAR_VARCHAR_COERCION, TRUE))).isFalse();
        assertThat(mayBeNull(PLANNER_CONTEXT, CHAR_VARCHAR_COERCION, not(PLANNER_CONTEXT.getMetadata(), CHAR_VARCHAR_COERCION, constantNull(BOOLEAN)))).isTrue();

        assertThat(mayBeNull(PLANNER_CONTEXT, CHAR_VARCHAR_COERCION, new Call(LENGTH, ImmutableList.of(new Constant(VARCHAR, utf8Slice("hello")))))).isFalse();
        assertThat(mayBeNull(PLANNER_CONTEXT, CHAR_VARCHAR_COERCION, new Call(LENGTH, ImmutableList.of(constantNull(VARCHAR))))).isTrue();
        assertThat(mayBeNull(PLANNER_CONTEXT, CHAR_VARCHAR_COERCION, new Call(SPLIT_PART, ImmutableList.of(
                new Constant(VARCHAR, utf8Slice("hello")),
                new Constant(VARCHAR, utf8Slice("x")),
                new Constant(BIGINT, 1L))))).isTrue();
    }

    @Test
    public void testMayBeNullCast()
    {
        assertThat(mayBeNull(PLANNER_CONTEXT, CHAR_VARCHAR_COERCION, new Cast(new Constant(INTEGER, 1L), BIGINT))).isFalse();
        assertThat(mayBeNull(PLANNER_CONTEXT, CHAR_VARCHAR_COERCION, new Cast(constantNull(INTEGER), BIGINT))).isTrue();
        assertThat(mayBeNull(PLANNER_CONTEXT, CHAR_VARCHAR_COERCION, new Cast(new Constant(JSON, JsonItems.fromText(utf8Slice("null"))), BIGINT))).isTrue();
    }

    @Test
    public void testMayBeNullStructuralExpressions()
    {
        assertThat(mayBeNull(PLANNER_CONTEXT, CHAR_VARCHAR_COERCION, new Coalesce(new Constant(BIGINT, 1L), constantNull(BIGINT)))).isFalse();
        assertThat(mayBeNull(PLANNER_CONTEXT, CHAR_VARCHAR_COERCION, new Coalesce(constantNull(BIGINT), constantNull(BIGINT)))).isTrue();

        assertThat(mayBeNull(PLANNER_CONTEXT, CHAR_VARCHAR_COERCION, new Case(
                ImmutableList.of(new WhenClause(new Reference(BOOLEAN, "condition"), new Constant(BIGINT, 1L))),
                new Constant(BIGINT, 2L)))).isFalse();
        assertThat(mayBeNull(PLANNER_CONTEXT, CHAR_VARCHAR_COERCION, new Case(
                ImmutableList.of(new WhenClause(TRUE, constantNull(BIGINT))),
                new Constant(BIGINT, 1L)))).isTrue();

        assertThat(mayBeNull(PLANNER_CONTEXT, CHAR_VARCHAR_COERCION, comparison(EQUAL, new Reference(BIGINT, "x"), new Constant(BIGINT, 1L)))).isTrue();
        assertThat(mayBeNull(PLANNER_CONTEXT, CHAR_VARCHAR_COERCION, comparison(IDENTICAL, new Reference(BIGINT, "x"), constantNull(BIGINT)))).isFalse();
    }

    @Test
    public void testMayReturnNullOnNonNullInput()
    {
        assertThat(mayReturnNullOnNonNullInput(PLANNER_CONTEXT, CHAR_VARCHAR_COERCION, new Reference(BIGINT, "x"))).isFalse();
        assertThat(mayReturnNullOnNonNullInput(PLANNER_CONTEXT, CHAR_VARCHAR_COERCION, comparison(EQUAL, new Reference(BIGINT, "x"), new Constant(BIGINT, 1L)))).isFalse();
        assertThat(mayReturnNullOnNonNullInput(PLANNER_CONTEXT, CHAR_VARCHAR_COERCION, new Cast(new Reference(INTEGER, "x"), BIGINT))).isFalse();
        assertThat(mayReturnNullOnNonNullInput(PLANNER_CONTEXT, CHAR_VARCHAR_COERCION, new Coalesce(new Reference(BIGINT, "x"), new Constant(BIGINT, 1L)))).isFalse();
        assertThat(mayReturnNullOnNonNullInput(PLANNER_CONTEXT, CHAR_VARCHAR_COERCION, nullIf(emptySymbolAllocator(), new Reference(BIGINT, "x"), new Constant(BIGINT, 1L)))).isTrue();
        assertThat(mayReturnNullOnNonNullInput(PLANNER_CONTEXT, CHAR_VARCHAR_COERCION, new Cast(new Constant(JSON, JsonItems.fromText(utf8Slice("null"))), BIGINT))).isTrue();
    }

    @Test
    public void testMayFailDivisionOrModuloByConstant()
    {
        // Only the minimum integer divided by -1 overflows
        assertThat(mayFailWithConstant(DIVIDE, BIGINT, new Constant(BIGINT, 2L))).isFalse();
        assertThat(mayFailWithConstant(DIVIDE, BIGINT, new Constant(BIGINT, -1L))).isTrue();
        assertThat(mayFailWithConstant(MODULO, BIGINT, new Constant(BIGINT, -1L))).isFalse();

        // decimal(38, 0) / decimal(1, 1) returns decimal(38, 6), which holds 32 integer digits
        Constant tenth = new Constant(createDecimalType(1, 1), 1L);
        assertThat(mayFailWithConstant(DIVIDE, createDecimalType(38, 0), tenth)).isTrue();
        assertThat(mayFailWithConstant(DIVIDE, createDecimalType(31, 0), tenth)).isFalse();
        assertThat(mayFailWithConstant(DIVIDE, createDecimalType(5, 2), tenth)).isFalse();
        assertThat(mayFailWithConstant(DIVIDE, createDecimalType(38, 0), constantNull(createDecimalType(1, 1)))).isFalse();

        // 1 / 0.5 fits decimal(38, 6), but the 32 fractional digits of the divisor are more than the operator can rescale by
        assertThat(mayFailWithConstant(DIVIDE, createDecimalType(1, 0), new Constant(createDecimalType(32, 32), Int128.valueOf(TEN.pow(31).multiply(BigInteger.valueOf(5)))))).isTrue();

        // Decimal modulo by a non-zero constant never overflows, even when the integer quotient exceeds 128 bits
        assertThat(mayFailWithConstant(MODULO, createDecimalType(38, 0), new Constant(createDecimalType(2, 2), 1L))).isFalse();
        assertThat(mayFailWithConstant(MODULO, createDecimalType(12, 2), new Constant(createDecimalType(2, 0), 10L))).isFalse();

        // A NUMBER quotient can be out of range, but a remainder only when the divisor is at least 10^16384
        assertThat(mayFailWithConstant(DIVIDE, NUMBER, new Constant(NUMBER, TrinoNumber.from(new BigDecimal("3"))))).isTrue();
        assertThat(mayFailWithConstant(MODULO, NUMBER, new Constant(NUMBER, TrinoNumber.from(new BigDecimal("9e16383"))))).isFalse();
        assertThat(mayFailWithConstant(MODULO, NUMBER, new Constant(NUMBER, TrinoNumber.from(new BigDecimal("1e16384"))))).isTrue();
        assertThat(mayFailWithConstant(MODULO, NUMBER, new Constant(NUMBER, TrinoNumber.from(new BigDecimal("-9e16383"))))).isFalse();
        assertThat(mayFailWithConstant(MODULO, NUMBER, new Constant(NUMBER, TrinoNumber.from(new BigDecimal("-1e16384"))))).isTrue();
        assertThat(mayFailWithConstant(MODULO, NUMBER, new Constant(NUMBER, TrinoNumber.from(new BigDecimal("0.5"))))).isFalse();
        assertThat(mayFailWithConstant(MODULO, NUMBER, new Constant(NUMBER, TrinoNumber.from(BigDecimal.ZERO)))).isTrue();
        assertThat(mayFailWithConstant(DIVIDE, NUMBER, new Constant(NUMBER, TrinoNumber.from(BigDecimal.ZERO)))).isTrue();
        assertThat(mayFailWithConstant(DIVIDE, NUMBER, constantNull(NUMBER))).isFalse();
        assertThat(mayFailWithConstant(DIVIDE, NUMBER, new Constant(NUMBER, TrinoNumber.from(new TrinoNumber.Infinity(false))))).isFalse();
        assertThat(mayFailWithConstant(DIVIDE, NUMBER, new Constant(NUMBER, TrinoNumber.from(new TrinoNumber.Infinity(true))))).isFalse();
        assertThat(mayFailWithConstant(DIVIDE, NUMBER, new Constant(NUMBER, TrinoNumber.from(new TrinoNumber.NotANumber())))).isFalse();

        // Floating point division by zero returns NaN or infinity, but an interval cannot be divided by a zero double
        assertThat(mayFailWithConstant(DIVIDE, DOUBLE, new Constant(DOUBLE, 0.0))).isFalse();
        assertThat(mayFailWithConstant(MODULO, DOUBLE, new Constant(DOUBLE, 0.0))).isFalse();
        assertThat(mayFailWithConstant(DIVIDE, REAL, new Constant(REAL, 0L))).isFalse();
        assertThat(mayFailWithConstant(MODULO, REAL, new Constant(REAL, 0L))).isFalse();
        assertThat(mayFailWithConstant(DIVIDE, INTERVAL_DAY_TIME, new Constant(DOUBLE, 0.0))).isTrue();
    }

    @Test
    public void testMayFailRoundNumber()
    {
        ResolvedFunction round = FUNCTIONS.resolveFunction("round", fromTypes(NUMBER, INTEGER));
        Reference number = new Reference(NUMBER, "x");
        assertThat(mayFail(PLANNER_CONTEXT, CHAR_VARCHAR_COERCION, new Call(round, ImmutableList.of(number, new Constant(INTEGER, 0L))))).isFalse();
        assertThat(mayFail(PLANNER_CONTEXT, CHAR_VARCHAR_COERCION, new Call(round, ImmutableList.of(number, new Constant(INTEGER, 2L))))).isFalse();
        assertThat(mayFail(PLANNER_CONTEXT, CHAR_VARCHAR_COERCION, new Call(round, ImmutableList.of(number, constantNull(INTEGER))))).isFalse();
        assertThat(mayFail(PLANNER_CONTEXT, CHAR_VARCHAR_COERCION, new Call(round, ImmutableList.of(number, new Constant(INTEGER, -1L))))).isTrue();
        assertThat(mayFail(PLANNER_CONTEXT, CHAR_VARCHAR_COERCION, new Call(round, ImmutableList.of(number, new Reference(INTEGER, "decimals"))))).isTrue();

        ResolvedFunction roundToInteger = FUNCTIONS.resolveFunction("round", fromTypes(NUMBER));
        assertThat(mayFail(PLANNER_CONTEXT, CHAR_VARCHAR_COERCION, new Call(roundToInteger, ImmutableList.of(number)))).isFalse();
    }

    private static boolean mayFailWithConstant(OperatorType operator, Type leftType, Constant right)
    {
        ResolvedFunction function = PLANNER_CONTEXT.getMetadata().resolveOperator(CHAR_VARCHAR_COERCION, operator, ImmutableList.of(leftType, right.type()));
        return mayFail(PLANNER_CONTEXT, CHAR_VARCHAR_COERCION, new Call(function, ImmutableList.of(new Reference(leftType, "x"), right)));
    }

    @Test
    public void testMayFailModFunctionByConstant()
    {
        assertThat(modMayFailWithConstant(BIGINT, new Constant(BIGINT, 10L))).isFalse();
        assertThat(modMayFailWithConstant(BIGINT, new Constant(BIGINT, -1L))).isFalse();
        assertThat(modMayFailWithConstant(BIGINT, new Constant(BIGINT, 0L))).isTrue();

        assertThat(modMayFailWithConstant(createDecimalType(38, 0), new Constant(createDecimalType(2, 2), 1L))).isFalse();
        assertThat(modMayFailWithConstant(createDecimalType(38, 0), new Constant(createDecimalType(2, 2), 0L))).isTrue();

        assertThat(modMayFailWithConstant(NUMBER, new Constant(NUMBER, TrinoNumber.from(new BigDecimal("9e16383"))))).isFalse();
        assertThat(modMayFailWithConstant(NUMBER, new Constant(NUMBER, TrinoNumber.from(new BigDecimal("1e16384"))))).isTrue();
    }

    @Test
    public void testMayFailModFunctionByReference()
    {
        ResolvedFunction mod = FUNCTIONS.resolveFunction("mod", fromTypes(BIGINT, BIGINT));
        assertThat(mayFail(PLANNER_CONTEXT, CHAR_VARCHAR_COERCION, new Call(mod, ImmutableList.of(new Reference(BIGINT, "x"), new Reference(BIGINT, "y"))))).isTrue();
    }

    @Test
    public void testMayFailCustomModOverload()
    {
        TestingFunctionResolution functions = new TestingFunctionResolution(InternalFunctionBundle.builder()
                .scalars(CustomMod.class)
                .build());
        ResolvedFunction mod = functions.resolveFunction("mod", fromTypes(VARCHAR, BIGINT));
        assertThat(mayFail(functions.getPlannerContext(), CHAR_VARCHAR_COERCION, new Call(mod, ImmutableList.of(new Reference(VARCHAR, "x"), new Constant(BIGINT, 10L))))).isTrue();
    }

    public static final class CustomMod
    {
        private CustomMod() {}

        @ScalarFunction("mod")
        @SqlType(StandardTypes.BIGINT)
        public static long mod(@SqlType(StandardTypes.VARCHAR) Slice value, @SqlType(StandardTypes.BIGINT) long divisor)
        {
            return Long.parseLong(value.toStringUtf8()) % divisor;
        }
    }

    private static boolean modMayFailWithConstant(Type leftType, Constant right)
    {
        ResolvedFunction function = FUNCTIONS.resolveFunction("mod", fromTypes(leftType, right.type()));
        return mayFail(PLANNER_CONTEXT, CHAR_VARCHAR_COERCION, new Call(function, ImmutableList.of(new Reference(leftType, "x"), right)));
    }

    @Test
    public void testMayFailReplaceByConstant()
    {
        // An empty replacement never grows the value
        assertThat(replaceMayFail(varcharConstant("-"), varcharConstant(""))).isFalse();
        assertThat(replaceMayFail(varcharConstant(""), varcharConstant(""))).isFalse();
        assertThat(replaceMayFail(new Reference(VARCHAR, "search"), varcharConstant(""))).isFalse();

        // Other replacements grow the value only when they are longer than the search in bytes
        assertThat(replaceMayFail(varcharConstant(","), varcharConstant("."))).isFalse();
        assertThat(replaceMayFail(varcharConstant("abc"), varcharConstant("x"))).isFalse();
        assertThat(replaceMayFail(varcharConstant("ab"), varcharConstant("\u0105"))).isFalse();
        assertThat(replaceMayFail(varcharConstant("a"), varcharConstant("\u0105"))).isTrue();
        assertThat(replaceMayFail(varcharConstant("-"), varcharConstant("--"))).isTrue();
        assertThat(replaceMayFail(varcharConstant(""), varcharConstant("x"))).isTrue();

        // The result is null when any argument is null
        assertThat(replaceMayFail(varcharConstant("-"), constantNull(VARCHAR))).isFalse();
        assertThat(replaceMayFail(constantNull(VARCHAR), varcharConstant("abc"))).isFalse();
    }

    @Test
    public void testMayFailReplaceByReference()
    {
        assertThat(replaceMayFail(varcharConstant("abc"), new Reference(VARCHAR, "replacement"))).isTrue();
        assertThat(replaceMayFail(new Reference(VARCHAR, "search"), varcharConstant("x"))).isTrue();
    }

    @Test
    public void testMayFailReplaceOfFailingValue()
    {
        Expression value = new Call(SPLIT_PART, ImmutableList.of(new Reference(VARCHAR, "x"), varcharConstant(","), new Reference(BIGINT, "index")));
        assertThat(mayFail(PLANNER_CONTEXT, CHAR_VARCHAR_COERCION, new Call(REPLACE, ImmutableList.of(value, varcharConstant("-"), varcharConstant(""))))).isTrue();
    }

    @Test
    public void testMayFailCustomReplaceOverload()
    {
        TestingFunctionResolution functions = new TestingFunctionResolution(InternalFunctionBundle.builder()
                .scalars(CustomReplace.class)
                .build());
        ResolvedFunction replace = functions.resolveFunction("replace", fromTypes(BIGINT, VARCHAR, VARCHAR));
        assertThat(mayFail(functions.getPlannerContext(), CHAR_VARCHAR_COERCION, new Call(replace, ImmutableList.of(new Reference(BIGINT, "x"), varcharConstant("-"), varcharConstant(""))))).isTrue();
    }

    public static final class CustomReplace
    {
        private CustomReplace() {}

        @ScalarFunction("replace")
        @SqlType(StandardTypes.BIGINT)
        public static long replace(@SqlType(StandardTypes.BIGINT) long value, @SqlType(StandardTypes.VARCHAR) Slice search, @SqlType(StandardTypes.VARCHAR) Slice replacement)
        {
            return Long.parseLong(Long.toString(value).replace(search.toStringUtf8(), replacement.toStringUtf8()));
        }
    }

    private static boolean replaceMayFail(Expression search, Expression replacement)
    {
        return mayFail(PLANNER_CONTEXT, CHAR_VARCHAR_COERCION, new Call(REPLACE, ImmutableList.of(new Reference(VARCHAR, "x"), search, replacement)));
    }

    private static Constant varcharConstant(String value)
    {
        return new Constant(VARCHAR, utf8Slice(value));
    }

    @Test
    public void testComparisonRoundTrip()
    {
        Metadata metadata = PLANNER_CONTEXT.getMetadata();
        Reference left = new Reference(BIGINT, "x");
        Constant right = new Constant(BIGINT, 1L);

        // Operators with a dedicated operator function keep their operands as-is.
        assertThat(matchComparison(comparison(EQUAL, left, right))).isEqualTo(new Comparison.Equal(left, right));
        assertThat(matchComparison(comparison(LESS_THAN, left, right))).isEqualTo(new Comparison.LessThan(left, right));
        assertThat(matchComparison(comparison(LESS_THAN_OR_EQUAL, left, right))).isEqualTo(new Comparison.LessThanOrEqual(left, right));
        assertThat(matchComparison(comparison(IDENTICAL, left, right))).isEqualTo(new Comparison.Identical(left, right));

        // NOT_EQUAL is canonicalized to $not of EQUAL, and decoded back to NOT_EQUAL.
        assertThat(matchComparison(comparison(NOT_EQUAL, left, right))).isEqualTo(new Comparison.NotEqual(left, right));

        // Greater-than is canonicalized to less-than with flipped operands.
        assertThat(comparison(GREATER_THAN, left, right)).isEqualTo(comparison(LESS_THAN, right, left));
        assertThat(matchComparison(comparison(GREATER_THAN, left, right))).isEqualTo(new Comparison.LessThan(right, left));
        assertThat(comparison(GREATER_THAN_OR_EQUAL, left, right)).isEqualTo(comparison(LESS_THAN_OR_EQUAL, right, left));
        assertThat(matchComparison(comparison(GREATER_THAN_OR_EQUAL, left, right))).isEqualTo(new Comparison.LessThanOrEqual(right, left));

        // Non-comparison expressions decode to null.
        assertThat(matchComparison(new Reference(BIGINT, "x"))).isNull();
        assertThat(matchComparison(not(metadata, CHAR_VARCHAR_COERCION, TRUE))).isNull();
        assertThat(matchComparison(new Call(LENGTH, ImmutableList.of(new Constant(VARCHAR, utf8Slice("hello")))))).isNull();
    }

    @Test
    public void testAsBetween()
    {
        // Round-trips the factory's trivial-value form
        assertThat(matchBetween(between(new Reference(BIGINT, "x"), new Constant(BIGINT, 1L), new Constant(BIGINT, 2L))))
                .isEqualTo(new Between(new Reference(BIGINT, "x"), new Constant(BIGINT, 1L), new Constant(BIGINT, 2L)));

        // Round-trips the factory's Let-wrapped form
        Expression value = new Call(NEGATION_BIGINT, ImmutableList.of(new Reference(BIGINT, "x")));
        assertThat(matchBetween(between(value, new Constant(BIGINT, 1L), new Constant(BIGINT, 2L))))
                .isEqualTo(new Between(value, new Constant(BIGINT, 1L), new Constant(BIGINT, 2L)));

        // The bound symbol must not escape through min/max
        assertThat(matchBetween(new Let(
                new Symbol(BIGINT, "s"),
                value,
                new Logical(AND, ImmutableList.of(
                        comparison(GREATER_THAN_OR_EQUAL, new Reference(BIGINT, "s"), new Reference(BIGINT, "s")),
                        comparison(LESS_THAN_OR_EQUAL, new Reference(BIGINT, "s"), new Constant(BIGINT, 10L)))))))
                .isNull();

        // A non-deterministic value evaluated independently in each conjunct is not a BETWEEN
        Expression random = new Call(RANDOM, ImmutableList.of());
        assertThat(matchBetween(new Logical(AND, ImmutableList.of(
                comparison(GREATER_THAN_OR_EQUAL, random, new Constant(DOUBLE, 0.1)),
                comparison(LESS_THAN_OR_EQUAL, random, new Constant(DOUBLE, 0.2))))))
                .isNull();
    }

    @Test
    public void testAsNullIf()
    {
        // Round-trips the factory's trivial-value form
        assertThat(matchNullIf(nullIf(emptySymbolAllocator(), new Reference(BIGINT, "x"), new Constant(BIGINT, 1L))))
                .isEqualTo(new NullIf(new Reference(BIGINT, "x"), new Constant(BIGINT, 1L)));

        // Round-trips the factory's Let-wrapped form
        Expression first = new Call(NEGATION_BIGINT, ImmutableList.of(new Reference(BIGINT, "x")));
        assertThat(matchNullIf(nullIf(emptySymbolAllocator(), first, new Constant(BIGINT, 1L))))
                .isEqualTo(new NullIf(first, new Constant(BIGINT, 1L)));

        // The bound symbol must not escape through second
        assertThat(matchNullIf(new Let(
                new Symbol(BIGINT, "s"),
                first,
                ifExpression(
                        comparison(EQUAL, new Reference(BIGINT, "s"), new Reference(BIGINT, "s")),
                        constantNull(BIGINT),
                        new Reference(BIGINT, "s")))))
                .isNull();

        // A non-deterministic first operand evaluated independently in the condition and the
        // default is not a NULLIF
        Expression random = new Call(RANDOM, ImmutableList.of());
        assertThat(matchNullIf(ifExpression(
                comparison(EQUAL, random, new Constant(DOUBLE, 0.1)),
                constantNull(DOUBLE),
                random)))
                .isNull();
    }
}
