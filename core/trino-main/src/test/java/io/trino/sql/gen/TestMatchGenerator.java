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
package io.trino.sql.gen;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.airlift.classfile.ClassDefinition;
import io.airlift.classfile.CodeBlock;
import io.airlift.classfile.MethodDefinition;
import io.airlift.classfile.Parameter;
import io.trino.metadata.InternalFunctionBundle;
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.project.PageFilter;
import io.trino.operator.project.PageProjection;
import io.trino.operator.project.SelectedPositions;
import io.trino.spi.Page;
import io.trino.spi.Plugin;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.function.BlockIndex;
import io.trino.spi.function.BlockPosition;
import io.trino.spi.function.OperatorType;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.ScalarOperator;
import io.trino.spi.function.SqlNullable;
import io.trino.spi.function.SqlType;
import io.trino.spi.type.AbstractLongType;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Int128;
import io.trino.spi.type.RowType;
import io.trino.spi.type.TrinoNumber;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeDescriptor;
import io.trino.spi.type.TypeOperatorDeclaration;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.gen.TaggedValueType.TaggedValue;
import io.trino.sql.ir.Array;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Coalesce;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Lambda;
import io.trino.sql.ir.Logical;
import io.trino.sql.ir.Match;
import io.trino.sql.ir.MatchClause;
import io.trino.sql.ir.Row;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolsExtractor;
import io.trino.sql.query.QueryAssertions;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntFunction;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.classfile.BytecodeExpressions.constantFalse;
import static io.airlift.classfile.BytecodeExpressions.defaultValue;
import static io.airlift.classfile.Parameter.arg;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.block.BlockAssertions.assertBlockEquals;
import static io.trino.block.BlockAssertions.createArrayBigintBlock;
import static io.trino.block.BlockAssertions.createBlockOfReals;
import static io.trino.block.BlockAssertions.createBooleansBlock;
import static io.trino.block.BlockAssertions.createDoublesBlock;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.block.BlockAssertions.createRowBlock;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.operator.project.SelectedPositions.positionsRange;
import static io.trino.spi.StandardErrorCode.DIVISION_BY_ZERO;
import static io.trino.spi.StandardErrorCode.QUERY_EXCEEDED_COMPILER_LIMIT;
import static io.trino.spi.function.OperatorType.ADD;
import static io.trino.spi.function.OperatorType.DIVIDE;
import static io.trino.spi.function.OperatorType.EQUAL;
import static io.trino.spi.function.OperatorType.HASH_CODE;
import static io.trino.spi.function.OperatorType.LESS_THAN;
import static io.trino.spi.function.OperatorType.MULTIPLY;
import static io.trino.spi.function.OperatorType.READ_VALUE;
import static io.trino.spi.function.OperatorType.XX_HASH_64;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.NumberType.NUMBER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MILLIS;
import static io.trino.spi.type.TypeOperatorDeclaration.extractOperatorDeclaration;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VarcharType.createVarcharType;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.ir.Cast.Kind.REINTERPRET;
import static io.trino.sql.ir.IrExpressions.call;
import static io.trino.sql.ir.IrExpressions.constantNull;
import static io.trino.sql.ir.IrExpressions.equalityClause;
import static io.trino.sql.ir.Logical.Operator.AND;
import static io.trino.sql.ir.Logical.Operator.OR;
import static io.trino.testing.TestingConnectorSession.SESSION;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static io.trino.type.CharVarcharCoercion.SQL_STANDARD;
import static io.trino.util.CompilerUtils.accessibleType;
import static io.trino.util.CompilerUtils.makeClassDesc;
import static java.lang.Float.floatToRawIntBits;
import static java.lang.invoke.MethodHandles.lookup;
import static java.util.Arrays.asList;
import static java.util.Collections.nCopies;
import static java.util.stream.Collectors.joining;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestMatchGenerator
{
    // Operands are in the first channel, and y is the input of computed results in the second
    private static final Symbol X = new Symbol(BIGINT, "x");
    private static final Symbol S = new Symbol(VARCHAR, "s");
    private static final Symbol Y = new Symbol(BIGINT, "y");

    private final TestingFunctionResolution functionResolution = new TestingFunctionResolution();
    private final QueryAssertions assertions = new QueryAssertions();

    @AfterAll
    public void teardown()
    {
        assertions.close();
    }

    @Test
    public void testLookupIsUsed()
    {
        DecimalType longDecimal = createDecimalType(30, 2);
        assertLookup(BIGINT, key -> (long) key, true);
        assertLookup(VARCHAR, key -> utf8Slice("k" + key), true);
        assertLookup(VARBINARY, key -> utf8Slice("k" + key), true);
        assertLookup(REAL, key -> (long) floatToRawIntBits(key), true);
        assertLookup(DOUBLE, key -> (double) key, true);
        assertLookup(TIMESTAMP_TZ_MILLIS, key -> (long) key << 12, true);
        assertLookup(longDecimal, Int128::valueOf, true);
        assertLookup(NUMBER, key -> number(Integer.toString(key)), true);

        assertLookup(BOOLEAN, key -> key % 2 == 0, false);
        assertLookup(new ArrayType(BIGINT), key -> createLongsBlock((long) key), false);
    }

    private void assertLookup(Type type, IntFunction<Object> key, boolean expected)
    {
        Symbol operand = new Symbol(type, "operand");
        assertThat(usesLookup(functionResolution, match(operand, 8, index -> new Constant(type, key.apply(index)), TestMatchGenerator::bigint, bigint(-1))))
                .describedAs("constant results for %s", type)
                .isEqualTo(expected);
        assertThat(usesLookup(functionResolution, match(operand, 8, index -> new Constant(type, key.apply(index)), index -> add(Y.toSymbolReference(), index), bigint(-1))))
                .describedAs("computed results for %s", type)
                .isEqualTo(expected);
    }

    @Test
    public void testLookupThreshold()
    {
        assertThat(usesLookup(functionResolution, bigintMatch(7, TestMatchGenerator::bigint))).isFalse();
        assertThat(usesLookup(functionResolution, bigintMatch(8, TestMatchGenerator::bigint))).isTrue();
        assertThat(usesLookup(functionResolution, varcharMatch(7, TestMatchGenerator::bigint))).isFalse();
        assertThat(usesLookup(functionResolution, varcharMatch(8, TestMatchGenerator::bigint))).isTrue();
    }

    @Test
    public void testNonEqualityClause()
    {
        Symbol parameter = new Symbol(BIGINT, "p");
        Match match = new Match(
                X.toSymbolReference(),
                ImmutableList.<MatchClause>builder()
                        .addAll(bigintMatch(8, TestMatchGenerator::bigint).clauses())
                        .add(new MatchClause(new Lambda(ImmutableList.of(parameter), call(operator(LESS_THAN, BIGINT), parameter.toSymbolReference(), bigint(0))), bigint(100)))
                        .build(),
                bigint(-1));
        assertThat(usesLookup(functionResolution, match)).isFalse();
        assertBlockEquals(BIGINT, evaluate(match, createLongsBlock(0L, 7L, 8L, -5L, null)), createLongsBlock(0L, 7L, -1L, 100L, -1L));
    }

    @Test
    public void testDenseBigintKeys()
    {
        // No clause for key 5. Key 1L << 32 has the same low 32 bits as key 0.
        IntFunction<Expression> key = index -> bigint(index < 5 ? index : index + 1);
        Block input = createLongsBlock(0L, 4L, 5L, 6L, 8L, 9L, -1L, 1L << 32, Long.MIN_VALUE, Long.MAX_VALUE, null);
        Block expected = createLongsBlock(100L, 104L, -1L, 105L, 107L, -1L, -1L, -1L, -1L, -1L, -1L);
        assertBigintKeys(8, key, input, expected);
    }

    @Test
    public void testSparseBigintKeys()
    {
        List<Long> keys = ImmutableList.of(Long.MIN_VALUE, Long.MAX_VALUE, 1L << 32, 0L, -100_000L, 100_000L, -1L << 32, 42L);
        Block input = createLongsBlock(Long.MIN_VALUE, Long.MAX_VALUE, 1L << 32, 0L, 42L, 1L, null);
        Block expected = createLongsBlock(100L, 101L, 102L, 103L, 107L, -1L, -1L);
        assertBigintKeys(keys.size(), index -> bigint(keys.get(index)), input, expected);
    }

    @Test
    public void testDenseBigintKeysAtRangeLimits()
    {
        // The offset from the smallest key overflows for operands at the other end of the range
        assertBigintKeys(
                8,
                index -> bigint(Long.MAX_VALUE - index),
                createLongsBlock(Long.MAX_VALUE, Long.MAX_VALUE - 7, Long.MAX_VALUE - 8, Long.MIN_VALUE, Long.MIN_VALUE + 1, null),
                createLongsBlock(100L, 107L, -1L, -1L, -1L, -1L));
        assertBigintKeys(
                8,
                index -> bigint(Long.MIN_VALUE + index),
                createLongsBlock(Long.MIN_VALUE, Long.MIN_VALUE + 7, Long.MIN_VALUE + 8, Long.MAX_VALUE, Long.MAX_VALUE - 1, null),
                createLongsBlock(100L, 107L, -1L, -1L, -1L, -1L));
    }

    /**
     * Clause {@code index} returns {@code 100 + index}, and ELSE returns -1.
     */
    private void assertBigintKeys(int count, IntFunction<Expression> key, Block input, Block expected)
    {
        Match constantResults = match(X, count, key, index -> bigint(100 + index), bigint(-1));
        assertThat(usesLookup(functionResolution, constantResults)).isTrue();
        assertBlockEquals(BIGINT, evaluate(constantResults, input), expected);

        Match computedResults = match(X, count, key, index -> add(Y.toSymbolReference(), index), bigint(-1));
        assertThat(usesLookup(functionResolution, computedResults)).isTrue();
        assertBlockEquals(BIGINT, evaluate(computedResults, input, createLongsBlock(nCopies(input.getPositionCount(), 100L))), expected);
    }

    @Test
    public void testReversedEquality()
    {
        Symbol parameter = new Symbol(BIGINT, "p");
        Match match = new Match(
                X.toSymbolReference(),
                IntStream.range(0, 8)
                        .mapToObj(index -> new MatchClause(
                                new Lambda(ImmutableList.of(parameter), call(operator(EQUAL, BIGINT), bigint(index), parameter.toSymbolReference())),
                                bigint(index * 10L)))
                        .collect(toImmutableList()),
                bigint(-1));
        assertThat(usesLookup(functionResolution, match)).isTrue();
        assertBlockEquals(BIGINT, evaluate(match, createLongsBlock(0L, 7L, 8L)), createLongsBlock(0L, 70L, -1L));
    }

    @Test
    public void testNullAndDuplicateKeys()
    {
        // The second clause with key 1 fails if evaluated
        Match match = new Match(
                X.toSymbolReference(),
                ImmutableList.of(
                        clause(constantNull(BIGINT), bigint(999)),
                        clause(bigint(1), bigint(10)),
                        clause(bigint(1), divideByZero()),
                        clause(bigint(2), constantNull(BIGINT)),
                        clause(bigint(3), bigint(30)),
                        clause(bigint(4), bigint(40)),
                        clause(bigint(5), bigint(50)),
                        clause(bigint(6), bigint(60))),
                bigint(-1));
        assertThat(usesLookup(functionResolution, match)).isTrue();
        assertBlockEquals(BIGINT, evaluate(match, createLongsBlock(null, 1L, 2L, 3L, 99L)), createLongsBlock(-1L, 10L, null, 30L, -1L));
    }

    @Test
    public void testAllKeysNull()
    {
        // The operand is evaluated even though no clause can match
        Match match = new Match(
                call(operator(DIVIDE, BIGINT), bigint(1), X.toSymbolReference()),
                bigintMatch(8, TestMatchGenerator::bigint).clauses().stream()
                        .map(clause -> clause(constantNull(BIGINT), clause.result()))
                        .collect(toImmutableList()),
                bigint(42));
        assertThat(usesLookup(functionResolution, match)).isTrue();
        assertBlockEquals(BIGINT, evaluate(match, createLongsBlock(1L, null)), createLongsBlock(42L, 42L));
        assertTrinoExceptionThrownBy(() -> evaluate(match, createLongsBlock(0L)))
                .hasErrorCode(DIVISION_BY_ZERO);
    }

    @Test
    public void testVarcharKeys()
    {
        Match match = new Match(
                S.toSymbolReference(),
                ImmutableList.of(
                        clause(new Cast(new Constant(createVarcharType(1), utf8Slice("a")), VARCHAR, REINTERPRET), varchar("A")),
                        clause(varchar("b"), constantNull(VARCHAR)),
                        clause(varchar("b"), varchar("duplicate")),
                        clause(varchar("c"), varchar("C")),
                        clause(constantNull(VARCHAR), varchar("null")),
                        clause(varchar(""), varchar("empty")),
                        clause(varchar("d"), varchar("D")),
                        clause(varchar("e"), varchar("E"))),
                varchar("other"));
        assertThat(usesLookup(functionResolution, match)).isTrue();
        assertBlockEquals(
                VARCHAR,
                evaluate(match, createStringsBlock("a", "b", "c", "", "x", null)),
                createStringsBlock("A", null, "C", "empty", "other", "other"));
    }

    @Test
    public void testDoubleKeys()
    {
        List<Double> keys = ImmutableList.of(Double.NaN, -0.0, 0.0, 1.5, Double.POSITIVE_INFINITY, 2.5, 3.5, 4.5);
        Match match = match(new Symbol(DOUBLE, "x"), keys.size(), index -> new Constant(DOUBLE, keys.get(index)), TestMatchGenerator::bigint, bigint(-1));
        assertBlockEquals(
                BIGINT,
                evaluate(match, createDoublesBlock(0.0, -0.0, Double.NaN, 1.5, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY, null)),
                createLongsBlock(1L, 1L, -1L, 3L, 4L, -1L, -1L));
    }

    @Test
    public void testRealKeys()
    {
        List<Float> keys = ImmutableList.of(Float.NaN, -0.0f, 0.0f, 1.5f, Float.POSITIVE_INFINITY, 2.5f, 3.5f, 4.5f);
        Match match = match(new Symbol(REAL, "x"), keys.size(), index -> new Constant(REAL, (long) floatToRawIntBits(keys.get(index))), TestMatchGenerator::bigint, bigint(-1));
        assertBlockEquals(
                BIGINT,
                evaluate(match, createBlockOfReals(0.0f, -0.0f, Float.NaN, 1.5f, Float.POSITIVE_INFINITY, Float.NEGATIVE_INFINITY, null)),
                createLongsBlock(1L, 1L, -1L, 3L, 4L, -1L, -1L));
    }

    @Test
    public void testNumberKeys()
    {
        TrinoNumber notANumber = TrinoNumber.from(new TrinoNumber.NotANumber());
        TrinoNumber positiveInfinity = TrinoNumber.from(new TrinoNumber.Infinity(false));
        TrinoNumber negativeInfinity = TrinoNumber.from(new TrinoNumber.Infinity(true));
        List<TrinoNumber> keys = ImmutableList.of(notANumber, number("0"), number("1.50"), positiveInfinity, number("2"), number("3"), number("4"), number("5"));
        Match match = match(new Symbol(NUMBER, "x"), keys.size(), index -> new Constant(NUMBER, keys.get(index)), TestMatchGenerator::bigint, bigint(-1));
        assertBlockEquals(
                BIGINT,
                evaluate(match, objectsBlock(NUMBER, number("0.0"), number("1.5"), notANumber, positiveInfinity, negativeInfinity, null)),
                createLongsBlock(1L, 2L, -1L, 3L, -1L, -1L));
    }

    @Test
    public void testLongDecimalKeys()
    {
        DecimalType type = createDecimalType(30, 2);
        Match match = match(new Symbol(type, "x"), 8, index -> new Constant(type, Int128.valueOf(index * 100L)), TestMatchGenerator::bigint, bigint(-1));
        assertBlockEquals(
                BIGINT,
                evaluate(match, objectsBlock(type, Int128.valueOf(0), Int128.valueOf(700), Int128.valueOf(701), null)),
                createLongsBlock(0L, 7L, -1L, -1L));
    }

    @Test
    public void testBooleanKeys()
    {
        Match match = match(new Symbol(BOOLEAN, "x"), 8, index -> new Constant(BOOLEAN, index % 2 == 0), TestMatchGenerator::bigint, bigint(-1));
        assertBlockEquals(BIGINT, evaluate(match, createBooleansBlock(true, false, null)), createLongsBlock(0L, 1L, -1L));
    }

    @Test
    public void testTypeWithJavaEqualsDistinctFromSqlEquals()
    {
        TaggedValueType type = new TaggedValueType();
        TestingFunctionResolution customResolution = resolutionWithType(type);
        List<TaggedValue> keys = ImmutableList.of(
                new TaggedValue(1, 4326),
                new TaggedValue(1, 3857),
                new TaggedValue(1, 4326),
                new TaggedValue(2, 4326),
                new TaggedValue(3, 4326),
                new TaggedValue(4, 4326),
                new TaggedValue(5, 4326),
                new TaggedValue(6, 4326));
        assertThat(keys.get(0)).isEqualTo(keys.get(1));

        Match match = match(customResolution, new Symbol(type, "x"), keys.size(), index -> new Constant(type, keys.get(index)), TestMatchGenerator::bigint, bigint(-1));
        assertThat(usesLookup(customResolution, match)).isTrue();
        assertBlockEquals(
                BIGINT,
                evaluate(customResolution, match, objectsBlock(type, keys.get(0), keys.get(1), keys.get(3), new TaggedValue(1, 9999), null)),
                createLongsBlock(0L, 1L, 3L, -1L, -1L));
    }

    @Test
    public void testTypeWithNullableEqual()
    {
        NullableEqualLongType type = new NullableEqualLongType();
        TestingFunctionResolution customResolution = resolutionWithType(type);
        Match match = match(customResolution, new Symbol(type, "x"), 8, index -> new Constant(type, index + 1L), TestMatchGenerator::bigint, bigint(-1));
        assertThat(usesLookup(customResolution, match)).isFalse();
        // Comparing 0 returns NULL
        assertBlockEquals(BIGINT, evaluate(customResolution, match, createLongsBlock(1L, 0L, 8L, 9L, null)), createLongsBlock(0L, -1L, 7L, -1L, -1L));
    }

    @Test
    public void testConstantResultTypes()
    {
        Block input = createLongsBlock(0L, 1L, 2L, 7L, 99L, null);
        assertBlockEquals(
                DOUBLE,
                evaluate(match(X, 8, TestMatchGenerator::bigint, index -> index == 1 ? constantNull(DOUBLE) : new Constant(DOUBLE, index + 0.5), new Constant(DOUBLE, -1.0)), input),
                createDoublesBlock(0.5, null, 2.5, 7.5, -1.0, -1.0));
        assertBlockEquals(
                BOOLEAN,
                evaluate(match(X, 8, TestMatchGenerator::bigint, index -> index == 1 ? constantNull(BOOLEAN) : new Constant(BOOLEAN, index % 4 == 0), new Constant(BOOLEAN, true)), input),
                createBooleansBlock(true, null, false, false, true, true));
        assertBlockEquals(
                VARCHAR,
                evaluate(match(X, 8, TestMatchGenerator::bigint, index -> varchar("v" + index), constantNull(VARCHAR)), input),
                createStringsBlock("v0", "v1", "v2", "v7", null, null));
        assertBlockEquals(
                BIGINT,
                evaluate(match(X, 8, TestMatchGenerator::bigint, index -> bigint(index * 10L), constantNull(BIGINT)), input),
                createLongsBlock(0L, 10L, 20L, 70L, null, null));
    }

    @Test
    public void testNestedComputedResultTypes()
    {
        Block input = createLongsBlock(0L, 1L, 7L, 99L, null);

        Symbol doubleInput = new Symbol(DOUBLE, "y");
        ResolvedFunction addDoubles = operator(ADD, DOUBLE);
        Match doubles = match(X, 8, TestMatchGenerator::bigint, index -> call(addDoubles, doubleInput.toSymbolReference(), new Constant(DOUBLE, (double) index)), constantNull(DOUBLE));
        assertBlockEquals(
                DOUBLE,
                evaluate(call(addDoubles, doubles, new Constant(DOUBLE, 100.0)), input, createDoublesBlock(0.5, null, 0.5, 0.5, 0.5)),
                createDoublesBlock(100.5, null, 107.5, null, null));

        Match booleans = match(X, 8, TestMatchGenerator::bigint, index -> call(operator(LESS_THAN, BIGINT), Y.toSymbolReference(), bigint(index)), constantNull(BOOLEAN));
        assertBlockEquals(
                BOOLEAN,
                evaluate(new Coalesce(booleans, new Constant(BOOLEAN, true)), input, createLongsBlock(5L, null, 5L, 5L, 5L)),
                createBooleansBlock(false, true, true, true, true));

        ResolvedFunction concat = functionResolution.resolveFunction("concat", fromTypes(VARCHAR, VARCHAR));
        Symbol varcharInput = new Symbol(VARCHAR, "y");
        Match varchars = match(X, 8, TestMatchGenerator::bigint, index -> call(concat, varcharInput.toSymbolReference(), varchar("_" + index)), varchar("other"));
        assertBlockEquals(
                VARCHAR,
                evaluate(call(concat, varchars, varchar("!")), input, createStringsBlock("a", null, "c", "d", "e")),
                createStringsBlock("a_0!", null, "c_7!", "other!", "other!"));
    }

    @Test
    public void testNullFromBranchInput()
    {
        Match match = bigintMatch(8, index -> add(Y.toSymbolReference(), index));
        Block keys = createLongsBlock(3L, 3L, 4L, 99L);
        Block input = createLongsBlock(10L, null, 10L, null);
        assertBlockEquals(BIGINT, evaluate(match, keys, input), createLongsBlock(13L, null, 14L, -1L));
        assertBlockEquals(BIGINT, evaluate(add(match, 100), keys, input), createLongsBlock(113L, null, 114L, 99L));
    }

    @Test
    public void testOperandIsEvaluatedOnce()
    {
        TestingFunctionResolution customResolution = new TestingFunctionResolution(InternalFunctionBundle.extractFunctions(CountingFunction.class));
        Expression operand = call(customResolution.resolveFunction("count_evaluations", fromTypes(BIGINT)), X.toSymbolReference());
        CountingFunction.EVALUATIONS.set(0);
        Match match = new Match(operand, bigintMatch(8, index -> add(Y.toSymbolReference(), index)).clauses(), bigint(-1));
        assertBlockEquals(
                BIGINT,
                evaluate(customResolution, match, createLongsBlock(0L, 7L, 99L), createLongsBlock(10L, 10L, 10L)),
                createLongsBlock(10L, 17L, -1L));
        assertThat(CountingFunction.EVALUATIONS).hasValue(3);
    }

    public static final class CountingFunction
    {
        private static final AtomicInteger EVALUATIONS = new AtomicInteger();

        private CountingFunction() {}

        @ScalarFunction("count_evaluations")
        @SqlType("bigint")
        public static long countEvaluations(@SqlType("bigint") long value)
        {
            EVALUATIONS.incrementAndGet();
            return value;
        }
    }

    @Test
    public void testOnlySelectedBranchIsEvaluated()
    {
        Match computedResults = match(X, 8, TestMatchGenerator::bigint, index -> index == 1 ? divideByZero() : bigint(index * 10L), divideByZero());
        assertBlockEquals(BIGINT, evaluate(computedResults, createLongsBlock(0L, 2L, 7L)), createLongsBlock(0L, 20L, 70L));
        assertDivisionByZero(computedResults, 1L);
        assertDivisionByZero(computedResults, 99L);
        assertDivisionByZero(computedResults, null);

        Match constantResults = match(X, 8, TestMatchGenerator::bigint, index -> bigint(index * 10L), divideByZero());
        assertBlockEquals(BIGINT, evaluate(constantResults, createLongsBlock(0L, 7L)), createLongsBlock(0L, 70L));
        assertDivisionByZero(constantResults, 99L);
        assertDivisionByZero(constantResults, null);
    }

    private void assertDivisionByZero(Expression expression, Long input)
    {
        assertTrinoExceptionThrownBy(() -> evaluate(expression, createLongsBlock(input)))
                .hasErrorCode(DIVISION_BY_ZERO);
    }

    @Test
    public void testGeneratedClassReuse()
    {
        // Below the threshold, matches that differ only in constants share a class
        PageFunctionCompiler compiler = functionResolution.getPageFunctionCompiler(100);
        Page page = new Page(createLongsBlock(0L, 5L, 99L, null));
        assertBlockEquals(
                BIGINT,
                evaluate(compiler, match(X, 7, TestMatchGenerator::bigint, index -> bigint(10 + index), bigint(-1)), page),
                createLongsBlock(10L, 15L, -1L, -1L));
        assertBlockEquals(
                BIGINT,
                evaluate(compiler, match(X, 7, index -> bigint(5 + index), index -> bigint(20 + index), bigint(-2)), page),
                createLongsBlock(-2L, 20L, -2L, -2L));
        assertThat(compiler.getProjectionTemplateCache().size()).isEqualTo(1);
        assertThat(compiler.getProjectionTemplateCache().getHitRate()).isEqualTo(0.5);

        // Lookup tables are specific to the constants
        compiler = functionResolution.getPageFunctionCompiler(100);
        assertBlockEquals(
                BIGINT,
                evaluate(compiler, match(X, 8, TestMatchGenerator::bigint, index -> bigint(10 + index), bigint(-1)), page),
                createLongsBlock(10L, 15L, -1L, -1L));
        assertBlockEquals(
                BIGINT,
                evaluate(compiler, match(X, 8, index -> bigint(5 + index), index -> bigint(20 + index), bigint(-2)), page),
                createLongsBlock(-2L, 20L, -2L, -2L));
        assertThat(compiler.getProjectionTemplateCache().size()).isEqualTo(0);
    }

    @Test
    public void testFilter()
    {
        PageFunctionCompiler compiler = functionResolution.getPageFunctionCompiler(100);
        Page page = new Page(createLongsBlock(0L, 99L, 3L, null, 5L, 7L));
        // Results 0 to 7 for the keys in order, and in reverse order
        assertThat(filter(compiler, bigintMatch(8, TestMatchGenerator::bigint), page)).containsExactly(4, 5);
        assertThat(filter(compiler, bigintMatch(8, index -> bigint(7 - index)), page)).containsExactly(0);
        assertThat(compiler.getFilterTemplateCache().size()).isEqualTo(0);
    }

    /**
     * Positions for which the expression is greater than 4.
     */
    private List<Integer> filter(PageFunctionCompiler compiler, Expression expression, Page page)
    {
        PageFilter filter = compiler.compileFilter(call(operator(LESS_THAN, BIGINT), bigint(4), expression), ImmutableMap.of(X, 0), SQL_STANDARD, Optional.empty()).get();
        SelectedPositions positions = filter.filter(SESSION, SourcePage.create(page));
        return IntStream.range(0, positions.size())
                .mapToObj(positions::position)
                .collect(toImmutableList());
    }

    @Test
    public void testExpressionComplexityLimit()
    {
        // ExpressionBytecodeCompiler.MAX_EXPRESSION_COMPLEXITY is 16,384
        int count = 16_385;
        Block input = createLongsBlock(0L, count - 1L, (long) count, null);
        assertBlockEquals(
                BIGINT,
                evaluate(bigintMatch(count, index -> bigint(index * 10L)), input),
                createLongsBlock(0L, (count - 1) * 10L, -1L, -1L));
        assertTrinoExceptionThrownBy(() -> evaluate(bigintMatch(count, index -> index == 0 ? X.toSymbolReference() : bigint(index)), input))
                .hasErrorCode(QUERY_EXCEEDED_COMPILER_LIMIT);
    }

    @Test
    public void testDeeplyNestedMatches()
    {
        // As trees, 64 matches * 8 levels = 512 levels, which leaves nothing of the limit of 512 in airlift.classfile for the rest of the method
        Expression nested = add(X.toSymbolReference(), 100);
        for (int depth = 0; depth < 64; depth++) {
            Expression innermost = nested;
            long base = depth * 100L;
            nested = bigintMatch(8, index -> index == 0 ? innermost : bigint(base + index));
        }
        assertBlockEquals(BIGINT, evaluate(nested, createLongsBlock(0L, 1L, 99L, null)), createLongsBlock(100L, 6301L, -1L, -1L));
    }

    @Test
    public void testNestedMatchesAroundDeepExpression()
    {
        // As many AND and OR levels as fit below the matches. Counting too few levels for the trees would exceed the limit of 512 in airlift.classfile.
        Expression nested = call(operator(EQUAL, BIGINT), X.toSymbolReference(), bigint(0));
        for (int depth = 0; depth < 94; depth++) {
            nested = new Logical(depth % 2 == 0 ? AND : OR, ImmutableList.of(call(operator(EQUAL, BIGINT), X.toSymbolReference(), bigint(depth % 2)), nested));
        }
        for (int depth = 0; depth < 5; depth++) {
            Expression innermost = nested;
            nested = match(X, 8, TestMatchGenerator::bigint, index -> index == 0 ? innermost : new Constant(BOOLEAN, index % 2 == 0), constantNull(BOOLEAN));
        }
        assertBlockEquals(BOOLEAN, evaluate(nested, createLongsBlock(1L, 2L, 99L)), createBooleansBlock(false, true, null));
    }

    @Test
    public void testComputedResults()
    {
        for (int count : new int[] {32, 1000}) {
            Match match = varcharMatch(count, index -> index == 7 ? constantNull(BIGINT) : add(call(operator(MULTIPLY, BIGINT), Y.toSymbolReference(), bigint(index)), 1));
            Block keys = createStringsBlock("k0", "k7", "k" + (count / 2), "k" + (count - 1), "miss", null);
            Block input = createLongsBlock(10L, 10L, 10L, 10L, 10L, 10L);
            assertBlockEquals(BIGINT, evaluate(match, keys, input), createLongsBlock(1L, null, count * 5L + 1, count * 10L - 9, -1L, -1L));
            assertBlockEquals(BIGINT, evaluate(add(match, 1000), keys, input), createLongsBlock(1001L, null, count * 5L + 1001, count * 10L + 991, 999L, 999L));
        }
    }

    @Test
    public void testLargeBranches()
    {
        // Together the branches exceed the 64 KB limit for a method, so they must be moved to helper methods
        Match match = bigintMatch(16, index -> repeatedAdd(300, index));
        Block keys = createLongsBlock(0L, 15L, 99L, null);
        Block input = createLongsBlock(10L, 10L, 10L, 10L);
        long first = 10 + sumOfRange(0, 300);
        long last = 10 + sumOfRange(15, 300);
        assertBlockEquals(BIGINT, evaluate(match, keys, input), createLongsBlock(first, last, -1L, -1L));
        assertBlockEquals(BIGINT, evaluate(add(match, 1), keys, input), createLongsBlock(first + 1, last + 1, 0L, 0L));
        assertBlockEquals(
                RowType.anonymous(ImmutableList.of(BIGINT, BIGINT)),
                evaluate(new Row(ImmutableList.of(match, match)), keys, input),
                createRowBlock(
                        ImmutableList.of(BIGINT, BIGINT),
                        new Object[] {first, first},
                        new Object[] {last, last},
                        new Object[] {-1L, -1L},
                        new Object[] {-1L, -1L}));
    }

    @Test
    public void testMatchInsideRowArrayAndCoalesce()
    {
        Match match = varcharMatch(100, index -> index == 7 ? constantNull(BIGINT) : add(Y.toSymbolReference(), index));
        Block keys = createStringsBlock("k0", "k7", "k99", "miss", null);
        Block input = createLongsBlock(10L, 10L, 10L, 10L, 10L);

        assertBlockEquals(
                RowType.anonymous(ImmutableList.of(BIGINT, BIGINT)),
                evaluate(new Row(ImmutableList.of(match, Y.toSymbolReference())), keys, input),
                createRowBlock(
                        ImmutableList.of(BIGINT, BIGINT),
                        new Object[] {10L, 10L},
                        new Object[] {null, 10L},
                        new Object[] {109L, 10L},
                        new Object[] {-1L, 10L},
                        new Object[] {-1L, 10L}));
        assertBlockEquals(
                new ArrayType(BIGINT),
                evaluate(new Array(BIGINT, ImmutableList.of(match, Y.toSymbolReference())), keys, input),
                createArrayBigintBlock(ImmutableList.of(asList(10L, 10L), asList(null, 10L), asList(109L, 10L), asList(-1L, 10L), asList(-1L, 10L))));
        assertBlockEquals(
                BIGINT,
                evaluate(new Coalesce(match, Y.toSymbolReference()), keys, input),
                createLongsBlock(10L, 10L, 109L, -1L, -1L));
    }

    @Test
    public void testLargeBranchesInRoutineWithLoop()
    {
        assertLargeBranchesInRoutine("done: LOOP", "LEAVE done; END LOOP");
    }

    @Test
    public void testLargeBranchesInRoutineWithRepeat()
    {
        // A labeled REPEAT compiles to raw jumps, which restrict how branches can be moved to helper methods
        assertLargeBranchesInRoutine("done: REPEAT", "UNTIL true END REPEAT");
    }

    private void assertLargeBranchesInRoutine(String loopStart, String loopEnd)
    {
        String clauses = IntStream.range(0, 8)
                .mapToObj(index -> "WHEN %s THEN x%s".formatted(
                        index,
                        IntStream.range(index, index + 280).mapToObj(value -> " + " + value).collect(joining())))
                .collect(joining("\n"));
        assertThat(assertions.query(
                """
                WITH FUNCTION calculate(k bigint, x bigint)
                RETURNS bigint
                BEGIN
                    DECLARE result bigint DEFAULT 0;
                    %s
                        SET result = CASE k
                            %s
                            WHEN 8 THEN CAST(NULL AS bigint)
                            ELSE x
                        END;
                    %s;
                    RETURN result;
                END
                SELECT k, calculate(k, BIGINT '10')
                FROM (VALUES BIGINT '0', 7, 8, 99, NULL) t(k)
                WHERE rand() >= 0
                """.formatted(loopStart, clauses, loopEnd)))
                .matches("VALUES (BIGINT '0', BIGINT '%s'), (7, %s), (8, NULL), (99, 10), (NULL, 10)".formatted(10 + sumOfRange(0, 280), 10 + sumOfRange(7, 280)));
    }

    // The SQL tests use WHERE rand() >= 0 to keep the projection from merging into VALUES,
    // so that it runs as compiled code and not in the interpreter.

    @Test
    public void testSqlIntegerTypes()
    {
        for (String type : ImmutableList.of("TINYINT", "SMALLINT", "INTEGER", "BIGINT")) {
            assertMatchingClause(
                    IntStream.rangeClosed(1, 8).mapToObj(value -> "%s '%s'".formatted(type, value)).collect(toImmutableList()),
                    ImmutableMap.of(type + " '1'", 1, type + " '8'", 8, type + " '9'", 0, "CAST(NULL AS %s)".formatted(type), 0));
        }
    }

    @Test
    public void testSqlDate()
    {
        assertMatchingClause(
                IntStream.rangeClosed(1, 8).mapToObj("DATE '2024-01-0%s'"::formatted).collect(toImmutableList()),
                ImmutableMap.of("DATE '2024-01-01'", 1, "DATE '2024-01-08'", 8, "DATE '2025-01-01'", 0, "CAST(NULL AS date)", 0));
    }

    @Test
    public void testSqlVarbinary()
    {
        assertMatchingClause(
                IntStream.rangeClosed(1, 8).mapToObj("X'0%s'"::formatted).collect(toImmutableList()),
                ImmutableMap.of("X'01'", 1, "X'08'", 8, "X'ff'", 0, "CAST(NULL AS varbinary)", 0));
    }

    @Test
    public void testSqlChar()
    {
        // Trailing spaces are not significant
        assertMatchingClause(
                IntStream.rangeClosed(1, 8).mapToObj("CAST('k%s' AS char(4))"::formatted).collect(toImmutableList()),
                ImmutableMap.of("CAST('k1  ' AS char(4))", 1, "CAST('k8' AS char(4))", 8, "CAST('x' AS char(4))", 0, "CAST(NULL AS char(4))", 0));
    }

    @Test
    public void testSqlTimestampWithTimeZone()
    {
        // The same instant in different zones is equal, so the second clause never matches
        for (String fraction : ImmutableList.of("000", "000000001")) {
            assertMatchingClause(
                    ImmutableList.<String>builder()
                            .add("TIMESTAMP '2020-01-01 00:00:00.%s UTC'".formatted(fraction))
                            .add("TIMESTAMP '2020-01-01 01:00:00.%s +01:00'".formatted(fraction))
                            .addAll(IntStream.rangeClosed(3, 8).mapToObj(day -> "TIMESTAMP '2020-01-0%s 00:00:00.%s UTC'".formatted(day, fraction)).iterator())
                            .build(),
                    ImmutableMap.of(
                            "TIMESTAMP '2020-01-01 02:00:00.%s +02:00'".formatted(fraction), 1,
                            "TIMESTAMP '2020-01-08 00:00:00.%s UTC'".formatted(fraction), 8,
                            "TIMESTAMP '2020-01-02 00:00:00.%s UTC'".formatted(fraction), 0,
                            "CAST(NULL AS timestamp(%s) with time zone)".formatted(fraction.length()), 0));
        }
    }

    @Test
    public void testSqlTimeWithTimeZone()
    {
        assertMatchingClause(
                ImmutableList.<String>builder()
                        .add("TIME '01:00:00.000 +01:00'")
                        .add("TIME '02:00:00.000 +02:00'")
                        .addAll(IntStream.rangeClosed(3, 8).mapToObj("TIME '0%s:00:00.000 +00:00'"::formatted).iterator())
                        .build(),
                ImmutableMap.of(
                        "TIME '00:00:00.000 +00:00'", 1,
                        "TIME '08:00:00.000 +00:00'", 8,
                        "TIME '09:00:00.000 +00:00'", 0,
                        "CAST(NULL AS time(3) with time zone)", 0));
    }

    @Test
    public void testSqlArray()
    {
        // ARRAY[2, NULL] compares as NULL with ARRAY[2, NULL]
        assertMatchingClause(
                IntStream.rangeClosed(1, 8).mapToObj(value -> "ARRAY[%s, %s]".formatted(value, value == 2 ? "NULL" : "0")).collect(toImmutableList()),
                ImmutableMap.of("ARRAY[1, 0]", 1, "ARRAY[2, NULL]", 0, "ARRAY[8, 0]", 8, "CAST(NULL AS array(integer))", 0));
    }

    /**
     * Evaluates a simple CASE which returns the position of the matching key, starting from 1, or 0 when there is none.
     */
    private void assertMatchingClause(List<String> keys, Map<String, Integer> expected)
    {
        String clauses = IntStream.range(0, keys.size())
                .mapToObj(index -> "WHEN %s THEN %s".formatted(keys.get(index), index + 1))
                .collect(joining("\n"));
        assertThat(assertions.query(
                """
                SELECT x,
                       CASE x
                           %s
                           ELSE 0
                       END
                FROM (VALUES %s) t(x)
                WHERE rand() >= 0
                """.formatted(clauses, String.join(", ", expected.keySet()))))
                .matches("VALUES " + expected.entrySet().stream()
                        .map(entry -> "(%s, %s)".formatted(entry.getKey(), entry.getValue()))
                        .collect(joining(", ")));
    }

    @Test
    public void testSqlLambdas()
    {
        assertThat(assertions.query(
                """
                SELECT x,
                       arr,
                       CASE cardinality(transform(arr, y -> y + x))
                           WHEN 1 THEN transform(arr, y -> y + 1)
                           WHEN 2 THEN CASE x
                               WHEN 1 THEN transform(arr, y -> y + 10)
                               WHEN 2 THEN transform(arr, y -> y + 20)
                               WHEN 3 THEN transform(arr, y -> y + 30)
                               WHEN 4 THEN transform(arr, y -> y + 40)
                               WHEN 5 THEN transform(arr, y -> y + 50)
                               WHEN 6 THEN transform(arr, y -> y + 60)
                               WHEN 7 THEN transform(arr, y -> y + 70)
                               WHEN 8 THEN transform(arr, y -> y + 80)
                               ELSE transform(arr, y -> y * 10)
                           END
                           WHEN 3 THEN transform(arr, y -> y + 3)
                           WHEN 4 THEN transform(arr, y -> y + 4)
                           WHEN 5 THEN transform(arr, y -> y + 5)
                           WHEN 6 THEN transform(arr, y -> y + 6)
                           WHEN 7 THEN transform(arr, y -> y + 7)
                           WHEN 8 THEN transform(arr, y -> y + 8)
                           ELSE transform(arr, y -> y * 100)
                       END
                FROM (VALUES
                    (1, ARRAY[1, 2]),
                    (8, ARRAY[1, 2]),
                    (9, ARRAY[1, 2]),
                    (1, ARRAY[5]),
                    (NULL, ARRAY[1, 2]),
                    (1, repeat(1, 9))) t(x, arr)
                WHERE rand() >= 0
                """))
                .matches(
                        """
                        VALUES
                            (1, ARRAY[1, 2], ARRAY[11, 12]),
                            (8, ARRAY[1, 2], ARRAY[81, 82]),
                            (9, ARRAY[1, 2], ARRAY[10, 20]),
                            (1, ARRAY[5], ARRAY[6]),
                            (NULL, ARRAY[1, 2], ARRAY[10, 20]),
                            (1, repeat(1, 9), repeat(100, 9))
                        """);
    }

    private static boolean usesLookup(TestingFunctionResolution resolution, Match match)
    {
        ClassDefinition definition = ClassDefinition.define(makeClassDesc("TestMatch"));
        Parameter session = arg("session", ConnectorSession.class);
        MethodDefinition method = definition.method("test", void.class, session);
        ClassTemplateCache.Bindings bindings = ClassTemplateCache.Bindings.direct();
        ExpressionBytecodeCompiler compiler = new ExpressionBytecodeCompiler(
                definition,
                new CachedInstanceBinder(definition),
                (reference, _) -> defaultValue(accessibleType(reference.type().getJavaType())),
                resolution.getPlannerContext().getFunctionManager(),
                resolution.getMetadata(),
                resolution.getPlannerContext().getTypeManager(),
                SQL_STANDARD,
                bindings,
                ImmutableMap.of(),
                method.thisVariable(),
                session);
        CodeBlock.Builder body = method.body();
        compiler.compile(match, body, body.declare("wasNull", constantFalse()));
        // Only lookup tables make these expressions depend on the values of their constants
        return bindings.isValueDependent();
    }

    /**
     * Evaluates an expression with the operand in the first block, and the input of the computed results in the second.
     */
    private Block evaluate(Expression expression, Block... blocks)
    {
        return evaluate(functionResolution, expression, blocks);
    }

    private static Block evaluate(TestingFunctionResolution resolution, Expression expression, Block... blocks)
    {
        return evaluate(resolution.getPageFunctionCompiler(), expression, new Page(blocks));
    }

    private static Block evaluate(PageFunctionCompiler compiler, Expression expression, Page page)
    {
        ImmutableMap.Builder<Symbol, Integer> layout = ImmutableMap.builder();
        SymbolsExtractor.extractUnique(expression).forEach(symbol -> layout.put(symbol, symbol.name().equals("y") ? 1 : 0));
        PageProjection projection = compiler.compileProjection(expression, layout.buildOrThrow(), SQL_STANDARD, Optional.empty(), false).get();
        SourcePage input = projection.getInputChannels().getInputChannels(SourcePage.create(page));
        return projection.project(SESSION, input, positionsRange(0, page.getPositionCount()));
    }

    private Match bigintMatch(int count, IntFunction<Expression> result)
    {
        return match(X, count, TestMatchGenerator::bigint, result, bigint(-1));
    }

    private Match varcharMatch(int count, IntFunction<Expression> result)
    {
        return match(S, count, index -> varchar("k" + index), result, bigint(-1));
    }

    private Match match(Symbol operand, int count, IntFunction<Expression> key, IntFunction<Expression> result, Expression defaultValue)
    {
        return match(functionResolution, operand, count, key, result, defaultValue);
    }

    private static Match match(
            TestingFunctionResolution resolution,
            Symbol operand,
            int count,
            IntFunction<Expression> key,
            IntFunction<Expression> result,
            Expression defaultValue)
    {
        Symbol parameter = new Symbol(operand.type(), "p");
        return new Match(
                operand.toSymbolReference(),
                IntStream.range(0, count)
                        .mapToObj(index -> equalityClause(resolution.getMetadata(), SQL_STANDARD, parameter, key.apply(index), result.apply(index)))
                        .collect(toImmutableList()),
                defaultValue);
    }

    private MatchClause clause(Expression key, Expression result)
    {
        return equalityClause(functionResolution.getMetadata(), SQL_STANDARD, new Symbol(key.type(), "p"), key, result);
    }

    private ResolvedFunction operator(OperatorType operator, Type type)
    {
        return functionResolution.resolveOperator(operator, ImmutableList.of(type, type));
    }

    private Expression add(Expression expression, long value)
    {
        return call(operator(ADD, BIGINT), expression, bigint(value));
    }

    private Expression repeatedAdd(int count, long start)
    {
        Expression expression = Y.toSymbolReference();
        for (int i = 0; i < count; i++) {
            expression = add(expression, start + i);
        }
        return expression;
    }

    private static long sumOfRange(long start, int count)
    {
        return count * (2 * start + count - 1) / 2;
    }

    private Expression divideByZero()
    {
        return call(operator(DIVIDE, BIGINT), bigint(1), bigint(0));
    }

    private static Constant bigint(long value)
    {
        return new Constant(BIGINT, value);
    }

    private static Constant varchar(String value)
    {
        return new Constant(VARCHAR, utf8Slice(value));
    }

    private static TrinoNumber number(String value)
    {
        return TrinoNumber.from(new TrinoNumber.BigDecimalValue(new BigDecimal(value)));
    }

    private static Block objectsBlock(Type type, Object... values)
    {
        BlockBuilder builder = type.createBlockBuilder(null, values.length);
        for (Object value : values) {
            if (value == null) {
                builder.appendNull();
            }
            else {
                type.writeObject(builder, value);
            }
        }
        return builder.build();
    }

    private static TestingFunctionResolution resolutionWithType(Type type)
    {
        return new TestingFunctionResolution(new Plugin()
        {
            @Override
            public Iterable<Type> getTypes()
            {
                return ImmutableList.of(type);
            }
        });
    }

    private static final class NullableEqualLongType
            extends AbstractLongType
    {
        private static final TypeOperatorDeclaration TYPE_OPERATOR_DECLARATION =
                extractOperatorDeclaration(NullableEqualLongType.class, lookup(), long.class);

        private NullableEqualLongType()
        {
            super(new TypeDescriptor("nullable_equal_long"));
        }

        @Override
        public TypeOperatorDeclaration getTypeOperatorDeclaration(TypeOperators typeOperators)
        {
            return TYPE_OPERATOR_DECLARATION;
        }

        @Override
        public Object getObjectValue(Block block, int position)
        {
            return block.isNull(position) ? null : getLong(block, position);
        }

        @ScalarOperator(READ_VALUE)
        private static long read(@BlockPosition LongArrayBlock block, @BlockIndex int position)
        {
            return block.getLong(position);
        }

        @ScalarOperator(EQUAL)
        @SqlNullable
        private static Boolean equalOperator(long left, long right)
        {
            if (left == 0L || right == 0L) {
                return null;
            }
            return left == right;
        }

        @ScalarOperator(HASH_CODE)
        private static long hashCodeOperator(long value)
        {
            return AbstractLongType.hash(value);
        }

        @ScalarOperator(XX_HASH_64)
        private static long xxHash64Operator(long value)
        {
            return AbstractLongType.hash(value);
        }
    }
}
