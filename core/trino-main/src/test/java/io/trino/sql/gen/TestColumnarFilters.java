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
import com.google.common.collect.ImmutableSet;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.FullConnectorSession;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.metadata.InternalFunctionBundle;
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.SqlScalarFunction;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.TestingSourcePage;
import io.trino.operator.WorkProcessor;
import io.trino.operator.project.PageFilter;
import io.trino.operator.project.PageProcessor;
import io.trino.operator.project.PageProcessorMetrics;
import io.trino.operator.project.SelectedPositions;
import io.trino.operator.scalar.ChoicesSpecializedSqlScalarFunction;
import io.trino.operator.scalar.SpecializedSqlScalarFunction;
import io.trino.spi.Page;
import io.trino.spi.block.ArrayBlockBuilder;
import io.trino.spi.block.BitArrayBlock;
import io.trino.spi.block.Block;
import io.trino.spi.block.ByteArrayBlock;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.IntArrayBlock;
import io.trino.spi.block.IntArrayBlockBuilder;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ShortArrayBlock;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.block.VariableWidthBlockBuilder;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.function.BlockIndex;
import io.trino.spi.function.BlockPosition;
import io.trino.spi.function.BoundSignature;
import io.trino.spi.function.FunctionBundle;
import io.trino.spi.function.FunctionDependencies;
import io.trino.spi.function.FunctionMetadata;
import io.trino.spi.function.LiteralParameters;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.Signature;
import io.trino.spi.function.SqlNullable;
import io.trino.spi.function.SqlType;
import io.trino.spi.function.TypeParameter;
import io.trino.spi.security.ConnectorIdentity;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.StandardTypes;
import io.trino.spi.type.Type;
import io.trino.sql.gen.columnar.ColumnarFilter;
import io.trino.sql.gen.columnar.ColumnarFilterCompiler;
import io.trino.sql.gen.columnar.FilterEvaluator;
import io.trino.sql.gen.columnar.PageBoundsFilterEvaluator;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Coalesce;
import io.trino.sql.ir.ComparisonOperator;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.In;
import io.trino.sql.ir.IsNull;
import io.trino.sql.ir.Logical;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.testing.TestingSession;
import io.trino.type.CharVarcharCoercion;
import io.trino.type.LikePattern;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.lang.invoke.MethodHandle;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Random;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.IntFunction;
import java.util.function.IntPredicate;
import java.util.function.Supplier;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.block.BlockAssertions.assertBlockEquals;
import static io.trino.block.BlockAssertions.createLongSequenceBlock;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.operator.project.SelectedPositions.positionsList;
import static io.trino.operator.project.SelectedPositions.positionsRange;
import static io.trino.spi.block.Bitmap.isSet;
import static io.trino.spi.block.Bitmap.set;
import static io.trino.spi.block.Bitmap.wordsForBits;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.BOXED_NULLABLE;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.NEVER_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.function.OperatorType.DIVIDE;
import static io.trino.spi.function.OperatorType.SUBTRACT;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TimestampType.TIMESTAMP_MICROS;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.gen.columnar.FilterEvaluator.createColumnarFilterEvaluator;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN_OR_EQUAL;
import static io.trino.sql.ir.ComparisonOperator.IDENTICAL;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN_OR_EQUAL;
import static io.trino.sql.ir.ComparisonOperator.NOT_EQUAL;
import static io.trino.sql.ir.IrExpressions.call;
import static io.trino.sql.ir.IrExpressions.constantNull;
import static io.trino.sql.ir.IrExpressions.mayFail;
import static io.trino.sql.ir.IrUtils.and;
import static io.trino.sql.ir.TestingIr.between;
import static io.trino.sql.ir.TestingIr.comparison;
import static io.trino.sql.planner.SymbolsExtractor.extractUnique;
import static io.trino.sql.planner.iterative.rule.PushDownNegationsExpressionRewriter.pushDownNegations;
import static io.trino.testing.DataProviders.cartesianProduct;
import static io.trino.testing.DataProviders.toDataProvider;
import static io.trino.testing.DataProviders.trueFalse;
import static io.trino.type.LikePatternType.LIKE_PATTERN;
import static io.trino.type.UnknownType.UNKNOWN;
import static io.trino.util.Reflection.methodHandle;
import static java.lang.Double.doubleToLongBits;
import static java.lang.Math.toIntExact;
import static java.util.Collections.nCopies;
import static org.assertj.core.api.Assertions.assertThat;

public class TestColumnarFilters
{
    private static final CharVarcharCoercion CHAR_VARCHAR_COERCION = getCharVarcharCoercion(TEST_SESSION);
    private static final Random RANDOM = new Random(5376453765L);
    private static final long CONSTANT = 64992484L;
    private static final int ROW_NUM_CHANNEL = 0;
    private static final int DOUBLE_CHANNEL = 1;
    private static final int INT_CHANNEL_B = 2;
    private static final int STRING_CHANNEL = 3;
    private static final int INT_CHANNEL_A = 4;
    private static final int INT_CHANNEL_C = 5;
    private static final int ARRAY_CHANNEL = 6;
    private static final int REAL_CHANNEL = 7;
    private static final int BOOLEAN_CHANNEL = 8;
    private static final int UNKNOWN_CHANNEL = 9;
    private static final int DATE_CHANNEL = 10;

    private static final String COL_ROW_NUM = "$col_" + ROW_NUM_CHANNEL;
    private static final String COL_DOUBLE = "$col_" + DOUBLE_CHANNEL;
    private static final String COL_INT_B = "$col_" + INT_CHANNEL_B;
    private static final String COL_STRING = "$col_" + STRING_CHANNEL;
    private static final String COL_INT_A = "$col_" + INT_CHANNEL_A;
    private static final String COL_INT_C = "$col_" + INT_CHANNEL_C;
    private static final String COL_ARRAY = "$col_" + ARRAY_CHANNEL;
    private static final String COL_REAL = "$col_" + REAL_CHANNEL;
    private static final String COL_BOOLEAN = "$col_" + BOOLEAN_CHANNEL;
    private static final String COL_UNKNOWN = "$col_" + UNKNOWN_CHANNEL;
    private static final String COL_DATE = "$col_" + DATE_CHANNEL;

    private static final Type ARRAY_CHANNEL_TYPE = new ArrayType(INTEGER);
    private static final Map<Symbol, Integer> LAYOUT = ImmutableMap.<Symbol, Integer>builder()
            .put(new Symbol(BIGINT, COL_ROW_NUM), ROW_NUM_CHANNEL)
            .put(new Symbol(DOUBLE, COL_DOUBLE), DOUBLE_CHANNEL)
            .put(new Symbol(INTEGER, COL_INT_B), INT_CHANNEL_B)
            .put(new Symbol(VARCHAR, COL_STRING), STRING_CHANNEL)
            .put(new Symbol(INTEGER, COL_INT_A), INT_CHANNEL_A)
            .put(new Symbol(INTEGER, COL_INT_C), INT_CHANNEL_C)
            .put(new Symbol(ARRAY_CHANNEL_TYPE, COL_ARRAY), ARRAY_CHANNEL)
            .put(new Symbol(REAL, COL_REAL), REAL_CHANNEL)
            .put(new Symbol(BOOLEAN, COL_BOOLEAN), BOOLEAN_CHANNEL)
            .put(new Symbol(UNKNOWN, COL_UNKNOWN), UNKNOWN_CHANNEL)
            .put(new Symbol(DATE, COL_DATE), DATE_CHANNEL)
            .buildOrThrow();
    private static final FullConnectorSession FULL_CONNECTOR_SESSION = new FullConnectorSession(
            TestingSession.testSessionBuilder().build(),
            ConnectorIdentity.ofUser("test"));
    private static final FunctionBundle FUNCTION_BUNDLE = InternalFunctionBundle.builder()
            .scalar(NullableReturnFunction.class)
            .scalar(ConnectorSessionFunction.class)
            .scalar(InstanceFactoryFunction.class)
            .scalar(EveryOtherCallFunction.class)
            .scalar(CustomIsDistinctFrom.class)
            .scalar(FailOnSentinelFunction.class)
            .scalar(BlockPositionLessThanFunction.class)
            .function(new AllPositiveFunction("all_positive", false))
            .function(new AllPositiveFunction("all_positive_nullable", true))
            .build();
    private static final TestingFunctionResolution FUNCTION_RESOLUTION = new TestingFunctionResolution(FUNCTION_BUNDLE);
    private static final ColumnarFilterCompiler COMPILER = FUNCTION_RESOLUTION.getColumnarFilterCompiler();

    @ParameterizedTest
    @MethodSource("inputProviders")
    public void testIsNull(NullsProvider nullsProvider, boolean dictionaryEncoded)
    {
        List<Page> inputPages = createInputPages(nullsProvider, dictionaryEncoded);
        Expression isNullFilter = new IsNull(new Reference(INTEGER, COL_INT_A));
        assertThatColumnarFilterEvaluationIsSupported(isNullFilter);
        verifyFilter(inputPages, isNullFilter);

        Expression isNullUnknownFilter = new IsNull(new Reference(UNKNOWN, COL_UNKNOWN));
        assertThatColumnarFilterEvaluationIsSupported(isNullUnknownFilter);
        verifyFilter(inputPages, isNullUnknownFilter);
    }

    @ParameterizedTest
    @MethodSource("inputProviders")
    public void testNullableReturnFunction(NullsProvider nullsProvider, boolean dictionaryEncoded)
    {
        List<Page> inputPages = createInputPages(nullsProvider, dictionaryEncoded);
        // custom_is_even(col) returns true, false or null
        Expression customNullableReturnFilter = call(
                FUNCTION_RESOLUTION.functionCallBuilder("custom_is_even")
                        .addArgument(VARCHAR, new Reference(VARCHAR, "symbol"))
                        .build()
                        .function(),
                new Reference(VARCHAR, COL_STRING));
        verifySupportedFilterAndNegation(inputPages, customNullableReturnFilter);
    }

    @ParameterizedTest
    @MethodSource("inputProviders")
    public void testConnectorSessionFunction(NullsProvider nullsProvider, boolean dictionaryEncoded)
    {
        List<Page> inputPages = createInputPages(nullsProvider, dictionaryEncoded);
        // is_user_admin(connectorSession)
        Expression customConnectorSessionFilter = call(
                FUNCTION_RESOLUTION.functionCallBuilder("is_user_admin")
                        .build()
                        .function());
        assertThatColumnarFilterEvaluationIsSupported(customConnectorSessionFilter);
        verifyFilter(inputPages, customConnectorSessionFilter);
    }

    @ParameterizedTest
    @MethodSource("inputProviders")
    public void testInstanceFactoryFunction(NullsProvider nullsProvider, boolean dictionaryEncoded)
    {
        List<Page> inputPages = createInputPages(nullsProvider, dictionaryEncoded);
        // is_answer_to_universe(col)
        Expression customInstanceFactoryFilter = call(
                FUNCTION_RESOLUTION.functionCallBuilder("is_answer_to_universe")
                        .addArgument(INTEGER, new Reference(INTEGER, "symbol"))
                        .build()
                        .function(),
                new Reference(INTEGER, COL_INT_A));
        assertThatColumnarFilterEvaluationIsSupported(customInstanceFactoryFilter);
        verifyFilter(inputPages, customInstanceFactoryFilter);
    }

    @Test
    public void testBooleanConstant()
    {
        List<Page> inputPages = createInputPages(NullsProvider.RANDOM_NULLS, false);
        // WHERE true
        verifySupportedFilterAndNegation(inputPages, new Constant(BOOLEAN, true));

        // WHERE false
        verifySupportedFilterAndNegation(inputPages, new Constant(BOOLEAN, false));

        // WHERE NULL
        verifySupportedFilterAndNegation(inputPages, constantNull(BOOLEAN));
    }

    @ParameterizedTest
    @MethodSource("inputProviders")
    public void testBooleanReference(NullsProvider nullsProvider, boolean dictionaryEncoded)
    {
        List<Page> inputPages = createInputPages(nullsProvider, dictionaryEncoded);
        Expression reference = new Reference(BOOLEAN, COL_BOOLEAN);
        assertThatColumnarFilterEvaluationIsSupported(reference);
        verifyFilter(inputPages, reference);

        Expression notReference = createNotExpression(reference);
        assertThatColumnarFilterEvaluationIsSupported(notReference);
        verifyFilter(inputPages, notReference);

        // The negation also selects nulls
        Expression referenceOrFalse = new Coalesce(reference, new Constant(BOOLEAN, false));
        verifySupportedFilterAndNegation(inputPages, referenceOrFalse);
        // The comparison is never null, and it is true for row numbers below 1000 even where the reference is null
        Expression rowNumberBelow1000 = comparison(LESS_THAN, new Reference(BIGINT, COL_ROW_NUM), new Constant(BIGINT, 1000L));
        verifySupportedFilterAndNegation(inputPages, Logical.or(referenceOrFalse, rowNumberBelow1000));

        // Only COALESCE(reference, false) has a columnar form
        for (Expression coalesce : ImmutableList.of(
                new Coalesce(reference, new Constant(BOOLEAN, true)),
                new Coalesce(reference, rowNumberBelow1000, new Constant(BOOLEAN, false)))) {
            for (Expression filter : ImmutableList.of(coalesce, createNotExpression(coalesce))) {
                assertThatColumnarFilterEvaluationIsNotSupported(filter);
                verifyFilter(inputPages, filter);
            }
        }

        for (boolean value : ImmutableList.of(true, false)) {
            Expression equalConstant = comparison(EQUAL, reference, new Constant(BOOLEAN, value));
            assertThatColumnarFilterEvaluationIsSupported(equalConstant);
            verifyFilter(inputPages, equalConstant);
        }
    }

    @ParameterizedTest
    @MethodSource("inputProviders")
    public void testIsNotNull(NullsProvider nullsProvider, boolean dictionaryEncoded)
    {
        List<Page> inputPages = createInputPages(nullsProvider, dictionaryEncoded);
        Expression isNotNullFilter = createNotExpression(new IsNull(new Reference(INTEGER, COL_INT_A)));
        assertThatColumnarFilterEvaluationIsSupported(isNotNullFilter);
        verifyFilter(inputPages, isNotNullFilter);

        Expression isNotNullUnknownFilter = createNotExpression(new IsNull(new Reference(UNKNOWN, COL_UNKNOWN)));
        assertThatColumnarFilterEvaluationIsSupported(isNotNullUnknownFilter);
        verifyFilter(inputPages, isNotNullUnknownFilter);
    }

    @ParameterizedTest
    @MethodSource("inputProviders")
    public void testLike(NullsProvider nullsProvider, boolean dictionaryEncoded)
    {
        List<Page> inputPages = createInputPages(nullsProvider, dictionaryEncoded);
        Expression likeFilter = call(
                FUNCTION_RESOLUTION.resolveFunction("$like", fromTypes(VARCHAR, LIKE_PATTERN)),
                new Reference(VARCHAR, COL_STRING),
                new Constant(LIKE_PATTERN, LikePattern.compile(Long.toString(CONSTANT), Optional.empty())));
        verifySupportedFilterAndNegation(inputPages, likeFilter);
    }

    @ParameterizedTest
    @MethodSource("inputProviders")
    public void testComparison(NullsProvider nullsProvider, boolean dictionaryEncoded)
    {
        List<Page> inputPages = createInputPages(nullsProvider, dictionaryEncoded);
        for (ComparisonOperator operator : List.of(
                EQUAL,
                LESS_THAN,
                LESS_THAN_OR_EQUAL,
                GREATER_THAN,
                GREATER_THAN_OR_EQUAL,
                IDENTICAL)) {
            // constant OP col
            Expression filter = comparison(
                    operator,
                    new Constant(INTEGER, CONSTANT),
                    new Reference(INTEGER, COL_INT_A));
            verifySupportedFilterAndNegation(inputPages, filter);

            // col OP constant
            filter = comparison(
                    operator,
                    new Reference(DOUBLE, COL_DOUBLE),
                    new Constant(DOUBLE, (double) CONSTANT));
            verifySupportedFilterAndNegation(inputPages, filter);

            // colA OP colB
            filter = comparison(
                    operator,
                    new Reference(INTEGER, COL_INT_C),
                    new Reference(INTEGER, COL_INT_A));
            verifySupportedFilterAndNegation(inputPages, filter);
        }

        // varchar = '' and '' = varchar
        Reference string = new Reference(VARCHAR, COL_STRING);
        Constant emptyString = new Constant(VARCHAR, Slices.EMPTY_SLICE);
        verifySupportedFilterAndNegation(inputPages, comparison(EQUAL, string, emptyString));
        verifySupportedFilterAndNegation(inputPages, comparison(EQUAL, emptyString, string));

        // colA IS NOT DISTINCT FROM NULL — only IDENTICAL meaningfully compares against NULL
        Expression identicalNullFilter = comparison(
                IDENTICAL,
                constantNull(INTEGER),
                new Reference(INTEGER, COL_INT_A));
        assertThatColumnarFilterEvaluationIsNotSupported(identicalNullFilter);
        verifyFilter(inputPages, identicalNullFilter);

        // Comparing arrays is NULL when it depends on a NULL element of the column or of the constant
        for (Block array : ImmutableList.of(createIntArray(CONSTANT, CONSTANT + 1), createIntArray(CONSTANT, null))) {
            Expression arrayFilter = comparison(
                    EQUAL,
                    new Reference(ARRAY_CHANNEL_TYPE, COL_ARRAY),
                    new Constant(ARRAY_CHANNEL_TYPE, array));
            verifySupportedFilterAndNegation(inputPages, arrayFilter);
        }
    }

    @Test
    public void testSlicedBlocksWithMixedEncodings()
    {
        String tinyintColumn = "$col_0";
        String flatColumn = "$col_1";
        String dictionaryColumn = "$col_2";
        String rleColumn = "$col_3";
        String doubleColumn = "$col_4";
        String smallintColumn = "$col_5";
        String varcharColumn = "$col_6";
        String varcharDictionaryColumn = "$col_7";
        String nullRleColumn = "$col_8";
        String slicedRleColumn = "$col_9";
        String booleanColumn = "$col_10";
        String booleanWithoutNullsColumn = "$col_11";
        String varcharRleColumn = "$col_12";
        String varcharWithoutNullsColumn = "$col_13";
        Map<Symbol, Integer> layout = ImmutableMap.<Symbol, Integer>builder()
                .put(new Symbol(TINYINT, tinyintColumn), 0)
                .put(new Symbol(INTEGER, flatColumn), 1)
                .put(new Symbol(INTEGER, dictionaryColumn), 2)
                .put(new Symbol(INTEGER, rleColumn), 3)
                .put(new Symbol(DOUBLE, doubleColumn), 4)
                .put(new Symbol(SMALLINT, smallintColumn), 5)
                .put(new Symbol(VARCHAR, varcharColumn), 6)
                .put(new Symbol(VARCHAR, varcharDictionaryColumn), 7)
                .put(new Symbol(INTEGER, nullRleColumn), 8)
                .put(new Symbol(INTEGER, slicedRleColumn), 9)
                .put(new Symbol(BOOLEAN, booleanColumn), 10)
                .put(new Symbol(BOOLEAN, booleanWithoutNullsColumn), 11)
                .put(new Symbol(VARCHAR, varcharRleColumn), 12)
                .put(new Symbol(VARCHAR, varcharWithoutNullsColumn), 13)
                .buildOrThrow();

        int positionCount = 1000;
        Page page = new Page(
                positionCount,
                sliced(positionCount, 37, TestColumnarFilters::randomTinyintBlock),
                sliced(positionCount, 53, TestColumnarFilters::randomIntegerBlock),
                slicedDictionaryBlock(positionCount, new IntArrayBlock(30, Optional.of(validityWithNulls(30)), randomInts(30)).getRegion(5, 20), 11),
                RunLengthEncodedBlock.create(INTEGER, 7L, positionCount),
                slicedDictionaryBlock(positionCount, sliced(50, 3, TestColumnarFilters::randomDoubleBlock), 17),
                sliced(positionCount, 29, TestColumnarFilters::randomSmallintBlock),
                sliced(positionCount, 41, TestColumnarFilters::randomVarcharBlock),
                slicedDictionaryBlock(positionCount, sliced(30, 7, TestColumnarFilters::randomVarcharBlock), 13),
                RunLengthEncodedBlock.create(INTEGER, null, positionCount),
                RunLengthEncodedBlock.create(new IntArrayBlock(2, Optional.of(new long[] {0b10}), new int[] {0, 7}).getRegion(1, 1), positionCount),
                sliced(positionCount, 37, size -> randomBooleanBlock(size, Optional.of(validityWithNulls(size)))),
                sliced(positionCount, 67, size -> randomBooleanBlock(size, Optional.empty())),
                RunLengthEncodedBlock.create(new VariableWidthBlock(2, Slices.utf8Slice("x"), new int[] {0, 1, 1}, Optional.empty()).getRegion(1, 1), positionCount),
                createStringsBlock(positionCount + 32, NullsProvider.NO_NULLS, false).getRegion(23, positionCount));
        Block tinyint = page.getBlock(0);
        Block flat = page.getBlock(1);
        Block dictionary = page.getBlock(2);
        Block rle = page.getBlock(3);
        Block doubles = page.getBlock(4);
        Block smallint = page.getBlock(5);
        Block varchar = page.getBlock(6);
        Block varcharDictionary = page.getBlock(7);

        assertSelectedPositions(
                page,
                layout,
                comparison(LESS_THAN, new Reference(TINYINT, tinyintColumn), new Constant(TINYINT, 5L)),
                position -> !tinyint.isNull(position) && TINYINT.getLong(tinyint, position) < 5);
        assertSelectedPositions(
                page,
                layout,
                comparison(LESS_THAN, new Reference(SMALLINT, smallintColumn), new Constant(SMALLINT, -3L)),
                position -> !smallint.isNull(position) && SMALLINT.getLong(smallint, position) < -3);
        assertSelectedPositions(
                page,
                layout,
                comparison(EQUAL, new Reference(DOUBLE, doubleColumn), new Constant(DOUBLE, 0.0)),
                position -> !doubles.isNull(position) && DOUBLE.getDouble(doubles, position) == 0.0);
        assertSelectedPositions(
                page,
                layout,
                createNotExpression(comparison(LESS_THAN, new Reference(DOUBLE, doubleColumn), new Constant(DOUBLE, 0.0))),
                position -> !doubles.isNull(position) && !(DOUBLE.getDouble(doubles, position) < 0.0));
        assertSelectedPositions(
                page,
                layout,
                comparison(EQUAL, new Reference(VARCHAR, varcharColumn), new Constant(VARCHAR, Slices.utf8Slice("3"))),
                position -> !varchar.isNull(position) && VARCHAR.getSlice(varchar, position).equals(Slices.utf8Slice("3")));
        assertSelectedPositions(
                page,
                layout,
                comparison(EQUAL, new Reference(VARCHAR, varcharColumn), new Reference(VARCHAR, varcharDictionaryColumn)),
                position -> !varchar.isNull(position)
                        && !varcharDictionary.isNull(position)
                        && VARCHAR.getSlice(varchar, position).equals(VARCHAR.getSlice(varcharDictionary, position)));
        for (String column : ImmutableList.of(varcharColumn, varcharWithoutNullsColumn, varcharDictionaryColumn, varcharRleColumn)) {
            Block block = page.getBlock(layout.get(new Symbol(VARCHAR, column)));
            Expression isEmpty = comparison(EQUAL, new Reference(VARCHAR, column), new Constant(VARCHAR, Slices.EMPTY_SLICE));
            assertSelectedPositions(page, layout, isEmpty, position -> !block.isNull(position) && VARCHAR.getSlice(block, position).length() == 0);
            assertSelectedPositions(page, layout, createNotExpression(isEmpty), position -> !block.isNull(position) && VARCHAR.getSlice(block, position).length() > 0);
        }
        assertSelectedPositions(
                page,
                layout,
                comparison(LESS_THAN_OR_EQUAL, new Reference(INTEGER, flatColumn), new Reference(INTEGER, dictionaryColumn)),
                position -> !flat.isNull(position) && !dictionary.isNull(position) && INTEGER.getInt(flat, position) <= INTEGER.getInt(dictionary, position));
        assertSelectedPositions(
                page,
                layout,
                comparison(LESS_THAN, new Reference(INTEGER, rleColumn), new Reference(INTEGER, dictionaryColumn)),
                position -> !dictionary.isNull(position) && INTEGER.getInt(rle, position) < INTEGER.getInt(dictionary, position));
        assertSelectedPositions(
                page,
                layout,
                createNotExpression(comparison(LESS_THAN, new Reference(INTEGER, rleColumn), new Reference(INTEGER, dictionaryColumn))),
                position -> !dictionary.isNull(position) && INTEGER.getInt(rle, position) >= INTEGER.getInt(dictionary, position));
        for (String column : ImmutableList.of(booleanColumn, booleanWithoutNullsColumn)) {
            Reference reference = new Reference(BOOLEAN, column);
            Block block = page.getBlock(layout.get(new Symbol(BOOLEAN, column)));
            assertSelectedPositions(page, layout, reference, position -> !block.isNull(position) && BOOLEAN.getBoolean(block, position));
            assertSelectedPositions(page, layout, createNotExpression(reference), position -> !block.isNull(position) && !BOOLEAN.getBoolean(block, position));
            assertSelectedPositions(page, layout, createNotExpression(new Coalesce(reference, new Constant(BOOLEAN, false))), position -> block.isNull(position) || !BOOLEAN.getBoolean(block, position));
        }
        ResolvedFunction customIsDistinctFrom = FUNCTION_RESOLUTION.resolveFunction("custom_is_distinct_from", fromTypes(INTEGER, INTEGER));
        assertSelectedPositions(
                page,
                layout,
                call(customIsDistinctFrom, new Reference(INTEGER, flatColumn), new Reference(INTEGER, dictionaryColumn)),
                position -> {
                    if (flat.isNull(position) || dictionary.isNull(position)) {
                        return flat.isNull(position) != dictionary.isNull(position);
                    }
                    return INTEGER.getInt(flat, position) == INTEGER.getInt(dictionary, position);
                });
        assertSelectedPositions(
                page,
                layout,
                comparison(LESS_THAN, new Reference(INTEGER, nullRleColumn), new Reference(INTEGER, dictionaryColumn)),
                _ -> false);
        assertSelectedPositions(
                page,
                layout,
                createNotExpression(comparison(LESS_THAN, new Reference(INTEGER, nullRleColumn), new Reference(INTEGER, dictionaryColumn))),
                _ -> false);
        assertSelectedPositions(
                page,
                layout,
                comparison(LESS_THAN, new Reference(INTEGER, slicedRleColumn), new Reference(INTEGER, dictionaryColumn)),
                position -> !dictionary.isNull(position) && 7 < INTEGER.getInt(dictionary, position));
        assertCompiledFilterPositions(
                page,
                layout,
                new In(new Reference(INTEGER, dictionaryColumn), ImmutableList.of(new Constant(INTEGER, 3L), new Constant(INTEGER, 8L), new Constant(INTEGER, 13L))),
                position -> !dictionary.isNull(position) && ImmutableSet.of(3, 8, 13).contains(INTEGER.getInt(dictionary, position)));
        assertSelectedPositions(
                page,
                layout,
                new Logical(Logical.Operator.AND, ImmutableList.of(
                        comparison(GREATER_THAN, new Reference(TINYINT, tinyintColumn), new Constant(TINYINT, -15L)),
                        comparison(LESS_THAN_OR_EQUAL, new Reference(INTEGER, flatColumn), new Reference(INTEGER, dictionaryColumn)),
                        comparison(LESS_THAN, new Reference(INTEGER, rleColumn), new Reference(INTEGER, dictionaryColumn)),
                        comparison(GREATER_THAN, new Reference(DOUBLE, doubleColumn), new Constant(DOUBLE, 0.0)))),
                position -> !tinyint.isNull(position)
                        && !flat.isNull(position)
                        && !dictionary.isNull(position)
                        && !doubles.isNull(position)
                        && TINYINT.getLong(tinyint, position) > -15
                        && INTEGER.getInt(flat, position) <= INTEGER.getInt(dictionary, position)
                        && INTEGER.getInt(rle, position) < INTEGER.getInt(dictionary, position)
                        && DOUBLE.getDouble(doubles, position) > 0.0);
    }

    @Test
    public void testNonDeterministicFilterOnRunLengthEncodedBlock()
    {
        // A filter that is not deterministic runs for every row, even when all rows hold the same value
        Map<Symbol, Integer> layout = ImmutableMap.of(new Symbol(INTEGER, "$col_0"), 0);
        Page page = new Page(RunLengthEncodedBlock.create(INTEGER, 7L, 5));
        Expression everyOtherCall = call(FUNCTION_RESOLUTION.resolveFunction("every_other_call", fromTypes(INTEGER)), new Reference(INTEGER, "$col_0"));
        assertThat(evaluate(createColumnarFilterEvaluator(CHAR_VARCHAR_COERCION, everyOtherCall, layout, COMPILER, false, false).orElseThrow(), page, positionsRange(0, 5)))
                .containsExactly(0, 2, 4);
        assertThat(evaluate(createColumnarFilterEvaluator(CHAR_VARCHAR_COERCION, createNotExpression(everyOtherCall), layout, COMPILER, false, false).orElseThrow(), page, positionsRange(0, 5)))
                .containsExactly(1, 3);
    }

    @Test
    public void testNullPositionsNotEvaluated()
    {
        String leftColumn = "$col_0";
        String rightColumn = "$col_1";
        String dictionaryColumn = "$col_2";
        Map<Symbol, Integer> layout = ImmutableMap.of(
                new Symbol(INTEGER, leftColumn), 0,
                new Symbol(INTEGER, rightColumn), 1,
                new Symbol(INTEGER, dictionaryColumn), 2);
        int positionCount = 1000;
        Page page = new Page(
                positionCount,
                sentinelAtNullsBlock(positionCount + 20).getRegion(11, positionCount),
                sentinelAtNullsBlock(positionCount + 20).getRegion(7, positionCount),
                slicedDictionaryBlock(positionCount, sentinelAtNullsBlock(40).getRegion(3, 30), 19));
        Block left = page.getBlock(0);
        Block right = page.getBlock(1);
        Block dictionary = page.getBlock(2);
        ResolvedFunction failOnSentinel = FUNCTION_RESOLUTION.resolveFunction("fail_on_sentinel", fromTypes(INTEGER, INTEGER));

        assertSelectedPositions(
                page,
                layout,
                call(failOnSentinel, new Reference(INTEGER, leftColumn), new Reference(INTEGER, rightColumn)),
                position -> !left.isNull(position) && !right.isNull(position) && INTEGER.getInt(left, position) < INTEGER.getInt(right, position));
        assertSelectedPositions(
                page,
                layout,
                call(failOnSentinel, new Reference(INTEGER, leftColumn), new Reference(INTEGER, dictionaryColumn)),
                position -> !left.isNull(position) && !dictionary.isNull(position) && INTEGER.getInt(left, position) < INTEGER.getInt(dictionary, position));
    }

    @Test
    public void testBlockPositionArgument()
    {
        String flatColumn = "$col_0";
        String dictionaryColumn = "$col_1";
        Map<Symbol, Integer> layout = ImmutableMap.of(
                new Symbol(INTEGER, flatColumn), 0,
                new Symbol(INTEGER, dictionaryColumn), 1);
        int positionCount = 1000;
        Page page = new Page(
                positionCount,
                sliced(positionCount, 53, TestColumnarFilters::randomIntegerBlock),
                slicedDictionaryBlock(positionCount, sliced(30, 5, TestColumnarFilters::randomIntegerBlock), 11));
        Block flat = page.getBlock(0);
        Block dictionary = page.getBlock(1);
        ResolvedFunction lessThan = FUNCTION_RESOLUTION.resolveFunction("block_position_less_than", fromTypes(INTEGER, INTEGER));

        assertSelectedPositions(
                page,
                layout,
                call(lessThan, new Reference(INTEGER, flatColumn), new Reference(INTEGER, dictionaryColumn)),
                position -> !flat.isNull(position) && !dictionary.isNull(position) && INTEGER.getInt(flat, position) < INTEGER.getInt(dictionary, position));
    }

    @Test
    public void testNullableArgumentsAtParameterSlotLimit()
    {
        String column = "$col_0";
        Map<Symbol, Integer> layout = ImmutableMap.of(new Symbol(INTEGER, column), 0);
        int positionCount = 1000;
        int[] values = new int[positionCount];
        for (int position = 0; position < positionCount; position++) {
            values[position] = RANDOM.nextInt(-20, 20);
        }
        Block block = new IntArrayBlock(positionCount, Optional.of(validityWithNulls(positionCount)), values);
        // 85 nullable raw arguments need 255 parameter slots
        int arity = 85;
        ResolvedFunction allPositive = FUNCTION_RESOLUTION.resolveFunction("all_positive_nullable", fromTypes(nCopies(arity, INTEGER)));

        assertSelectedPositions(
                new Page(block),
                layout,
                new Call(allPositive, nCopies(arity, new Reference(INTEGER, column))),
                position -> block.isNull(position) || INTEGER.getInt(block, position) > 0);
    }

    @Test
    public void testOversizedFilterNotSupported()
    {
        assertThat(createAllPositiveEvaluator(2)).isPresent();
        assertThat(createAllPositiveEvaluator(100)).isEmpty();
    }

    @ParameterizedTest
    @MethodSource("inputProviders")
    public void testBetween(NullsProvider nullsProvider, boolean dictionaryEncoded)
    {
        List<Page> inputPages = createInputPages(nullsProvider, dictionaryEncoded);
        // col BETWEEN constantA AND constantB
        Expression betweenFilter = between(
                new Reference(INTEGER, COL_INT_A),
                new Constant(INTEGER, CONSTANT - 5),
                new Constant(INTEGER, CONSTANT + 5));
        assertThatColumnarFilterEvaluationIsSupported(betweenFilter);
        verifyFilter(inputPages, betweenFilter);
        // NOT BETWEEN over one column is evaluated row-wise
        assertThatColumnarFilterEvaluationIsNotSupported(createNotExpression(betweenFilter));
        verifyFilter(inputPages, createNotExpression(betweenFilter));
        // The optimizer turns NOT BETWEEN into an OR, and keeps the NOT for types with NaN
        Expression outsideRange = pushDownNegations(
                FUNCTION_RESOLUTION.getMetadata(),
                CHAR_VARCHAR_COERCION,
                createNotExpression(between(
                        new Reference(DOUBLE, COL_DOUBLE),
                        new Constant(DOUBLE, CONSTANT - 5.0),
                        new Constant(DOUBLE, CONSTANT + 5.0))));
        assertThat(outsideRange).isEqualTo(new Logical(Logical.Operator.OR, ImmutableList.of(
                createNotExpression(comparison(GREATER_THAN_OR_EQUAL, new Reference(DOUBLE, COL_DOUBLE), new Constant(DOUBLE, CONSTANT - 5.0))),
                createNotExpression(comparison(LESS_THAN_OR_EQUAL, new Reference(DOUBLE, COL_DOUBLE), new Constant(DOUBLE, CONSTANT + 5.0))))));
        assertThatColumnarFilterEvaluationIsNotSupported(outsideRange);
        verifyFilter(inputPages, outsideRange);

        // colA BETWEEN colB AND constant
        betweenFilter = between(new Reference(INTEGER, COL_INT_A),
                new Reference(INTEGER, COL_INT_B),
                new Constant(INTEGER, CONSTANT + 5));
        assertThatColumnarFilterEvaluationIsSupported(betweenFilter);
        verifyFilter(inputPages, betweenFilter);

        // colA BETWEEN colB AND colC
        betweenFilter = between(new Reference(INTEGER, COL_INT_A),
                new Reference(INTEGER, COL_INT_B),
                new Reference(INTEGER, COL_INT_C));
        verifySupportedFilterAndNegation(inputPages, betweenFilter);
    }

    @ParameterizedTest
    @MethodSource("inputProviders")
    public void testSameColumnRange(NullsProvider nullsProvider, boolean dictionaryEncoded)
    {
        List<Page> inputPages = createInputPages(nullsProvider, dictionaryEncoded);

        // constant <= col AND col < constant is one kernel over the column, not two filters
        Expression rangeFilter = and(
                comparison(LESS_THAN_OR_EQUAL, new Constant(INTEGER, CONSTANT - 5), new Reference(INTEGER, COL_INT_A)),
                comparison(LESS_THAN, new Reference(INTEGER, COL_INT_A), new Constant(INTEGER, CONSTANT + 5)));
        // a single evaluator, not a conjunction; it is also decided by page bounds
        assertThat(createFilterEvaluator(rangeFilter)).isInstanceOf(PageBoundsFilterEvaluator.class);
        verifyFilter(inputPages, rangeFilter);

        // greater-than forms and upper-bound-first order fuse to the same single evaluator
        rangeFilter = and(
                comparison(LESS_THAN_OR_EQUAL, new Reference(BIGINT, COL_ROW_NUM), new Constant(BIGINT, 250L)),
                comparison(GREATER_THAN, new Reference(BIGINT, COL_ROW_NUM), new Constant(BIGINT, 10L)));
        assertThat(createFilterEvaluator(rangeFilter)).isInstanceOf(PageBoundsFilterEvaluator.class);
        verifyFilter(inputPages, rangeFilter);

        // contradictory (low > high) and degenerate (low == high) ranges
        Expression contradictoryRangeFilter = and(
                comparison(GREATER_THAN_OR_EQUAL, new Reference(INTEGER, COL_INT_A), new Constant(INTEGER, CONSTANT + 5)),
                comparison(LESS_THAN, new Reference(INTEGER, COL_INT_A), new Constant(INTEGER, CONSTANT - 5)));
        assertThat(createFilterEvaluator(contradictoryRangeFilter)).isInstanceOf(PageBoundsFilterEvaluator.class);
        verifyFilter(inputPages, contradictoryRangeFilter);

        Expression degenerateRangeFilter = and(
                comparison(GREATER_THAN_OR_EQUAL, new Reference(INTEGER, COL_INT_A), new Constant(INTEGER, CONSTANT)),
                comparison(LESS_THAN_OR_EQUAL, new Reference(INTEGER, COL_INT_A), new Constant(INTEGER, CONSTANT)));
        assertThat(createFilterEvaluator(degenerateRangeFilter)).isInstanceOf(PageBoundsFilterEvaluator.class);
        verifyFilter(inputPages, degenerateRangeFilter);

        // inside a wider conjunction the pair is fused and the other terms keep their own kernels
        Expression mixedFilter = and(
                comparison(LESS_THAN, new Reference(INTEGER, COL_INT_B), new Constant(INTEGER, CONSTANT)),
                comparison(LESS_THAN_OR_EQUAL, new Constant(INTEGER, CONSTANT - 5), new Reference(INTEGER, COL_INT_A)),
                comparison(EQUAL, new Reference(INTEGER, COL_INT_C), new Constant(INTEGER, CONSTANT)),
                comparison(LESS_THAN, new Reference(INTEGER, COL_INT_A), new Constant(INTEGER, CONSTANT + 5)));
        verifyFilter(inputPages, mixedFilter);
    }

    @ParameterizedTest
    @MethodSource("inputProviders")
    public void testOr(NullsProvider nullsProvider, boolean dictionaryEncoded)
    {
        List<Page> inputPages = createInputPages(nullsProvider, dictionaryEncoded);
        ResolvedFunction customIsDistinctFrom = FUNCTION_RESOLUTION.functionCallBuilder("custom_is_distinct_from")
                .addArgument(INTEGER, new Reference(INTEGER, "left"))
                .addArgument(INTEGER, new Reference(INTEGER, "right"))
                .build()
                .function();
        Expression orFilter = new Logical(
                Logical.Operator.OR,
                ImmutableList.of(
                        call(customIsDistinctFrom, new Reference(INTEGER, COL_INT_A), new Constant(INTEGER, CONSTANT - 5)),
                        call(customIsDistinctFrom, new Reference(INTEGER, COL_INT_C), new Constant(INTEGER, CONSTANT + 5)),
                        call(customIsDistinctFrom, new Reference(INTEGER, COL_INT_B), new Constant(INTEGER, CONSTANT))));
        assertThatColumnarFilterEvaluationIsSupported(orFilter);
        verifyFilter(inputPages, orFilter);
    }

    @ParameterizedTest
    @MethodSource("inputProviders")
    public void testLogicalWithNull(NullsProvider nullsProvider, boolean dictionaryEncoded)
    {
        List<Page> inputPages = createInputPages(nullsProvider, dictionaryEncoded);
        Expression range = between(
                new Reference(INTEGER, COL_INT_A),
                new Reference(INTEGER, COL_INT_B),
                new Constant(INTEGER, CONSTANT + 5));
        for (Logical.Operator operator : List.of(Logical.Operator.AND, Logical.Operator.OR)) {
            Expression filter = new Logical(operator, ImmutableList.of(range, constantNull(BOOLEAN)));
            verifySupportedFilterAndNegation(inputPages, filter);
        }
    }

    @ParameterizedTest
    @MethodSource("inputProviders")
    public void testNotLogical(NullsProvider nullsProvider, boolean dictionaryEncoded)
    {
        List<Page> inputPages = createInputPages(nullsProvider, dictionaryEncoded);
        Expression first = comparison(LESS_THAN, new Reference(INTEGER, COL_INT_A), new Constant(INTEGER, CONSTANT));
        Expression second = comparison(GREATER_THAN, new Reference(INTEGER, COL_INT_B), new Constant(INTEGER, CONSTANT));
        Expression third = comparison(LESS_THAN, new Reference(DOUBLE, COL_DOUBLE), new Constant(DOUBLE, (double) CONSTANT));
        Expression and = new Logical(Logical.Operator.AND, ImmutableList.of(first, second));
        Expression or = new Logical(Logical.Operator.OR, ImmutableList.of(first, second));
        Expression nested = new Logical(Logical.Operator.OR, ImmutableList.of(and, createNotExpression(createNotExpression(third))));
        for (Expression filter : ImmutableList.of(and, or, nested)) {
            Expression notFilter = createNotExpression(filter);
            assertThatColumnarFilterEvaluationIsSupported(notFilter);
            verifyFilter(inputPages, notFilter);
        }

        Expression unsupported = comparison(IDENTICAL, constantNull(INTEGER), new Reference(INTEGER, COL_INT_B));
        Expression notPartiallySupported = createNotExpression(new Logical(Logical.Operator.AND, ImmutableList.of(first, unsupported)));
        assertThatColumnarFilterEvaluationIsNotSupported(notPartiallySupported);
        verifyFilter(inputPages, notPartiallySupported);

        // Several terms over one column are evaluated row-wise when one of them is negated
        Expression twoExcludedValues = Logical.and(
                createNotExpression(comparison(EQUAL, new Reference(INTEGER, COL_INT_A), new Constant(INTEGER, CONSTANT))),
                createNotExpression(comparison(EQUAL, new Reference(INTEGER, COL_INT_A), new Constant(INTEGER, CONSTANT + 1))));
        assertThatColumnarFilterEvaluationIsNotSupported(twoExcludedValues);
        verifyFilter(inputPages, twoExcludedValues);
    }

    @ParameterizedTest
    @MethodSource("inputProviders")
    public void testAnd(NullsProvider nullsProvider, boolean dictionaryEncoded)
    {
        List<Page> inputPages = createInputPages(nullsProvider, dictionaryEncoded);
        ResolvedFunction customIsDistinctFromIntegers = FUNCTION_RESOLUTION.functionCallBuilder("custom_is_distinct_from")
                .addArgument(INTEGER, new Reference(INTEGER, "left"))
                .addArgument(INTEGER, new Reference(INTEGER, "right"))
                .build()
                .function();
        ResolvedFunction customIsDistinctFromVarchars = FUNCTION_RESOLUTION.functionCallBuilder("custom_is_distinct_from")
                .addArgument(VARCHAR, new Reference(VARCHAR, "left"))
                .addArgument(VARCHAR, new Reference(VARCHAR, "right"))
                .build()
                .function();
        Expression andFilter = new Logical(
                Logical.Operator.AND,
                ImmutableList.of(
                        call(customIsDistinctFromIntegers, new Reference(INTEGER, COL_INT_A), new Constant(INTEGER, CONSTANT - 5)),
                        call(customIsDistinctFromVarchars, new Reference(VARCHAR, COL_STRING), new Constant(VARCHAR, Slices.utf8Slice(Long.toString(CONSTANT + 5)))),
                        call(customIsDistinctFromIntegers, new Reference(INTEGER, COL_INT_B), new Constant(INTEGER, CONSTANT))));
        assertThatColumnarFilterEvaluationIsSupported(andFilter);
        verifyFilter(inputPages, andFilter);
    }

    @ParameterizedTest
    @MethodSource("inputProviders")
    public void testLogicalWithRowWiseTerms(NullsProvider nullsProvider, boolean dictionaryEncoded)
    {
        List<Page> inputPages = createInputPages(nullsProvider, dictionaryEncoded);
        Expression columnarA = comparison(LESS_THAN, new Reference(INTEGER, COL_INT_A), new Constant(INTEGER, CONSTANT + 5));
        Expression columnarC = comparison(GREATER_THAN, new Reference(INTEGER, COL_INT_C), new Constant(INTEGER, CONSTANT - 5));
        Expression rowWiseB = createRowWiseTerm(new Reference(INTEGER, COL_INT_B), CONSTANT - 5);
        Expression rowWiseC = createRowWiseTerm(new Reference(INTEGER, COL_INT_C), CONSTANT);

        ImmutableList.Builder<Expression> filters = ImmutableList.builder();
        for (Logical.Operator operator : Logical.Operator.values()) {
            Expression rowWiseLast = new Logical(operator, ImmutableList.of(columnarA, rowWiseB));
            filters.add(
                    rowWiseLast,
                    createNotExpression(rowWiseLast),
                    new Logical(operator, ImmutableList.of(rowWiseB, columnarA)),
                    new Logical(operator, ImmutableList.of(columnarA, rowWiseB, columnarC)),
                    new Logical(operator, ImmutableList.of(columnarA, rowWiseB, rowWiseC)),
                    new Logical(operator, ImmutableList.of(columnarA, columnarC, rowWiseC)));
        }
        filters.add(Logical.and(columnarA, Logical.or(columnarC, rowWiseB)));

        // a <> CONSTANT AND 10 / (a - CONSTANT) > b fails if the division sees the rows removed by the first term
        List<Type> integers = ImmutableList.of(INTEGER, INTEGER);
        Expression difference = call(FUNCTION_RESOLUTION.resolveOperator(SUBTRACT, integers), new Reference(INTEGER, COL_INT_A), new Constant(INTEGER, CONSTANT));
        Expression quotient = call(FUNCTION_RESOLUTION.resolveOperator(DIVIDE, integers), new Constant(INTEGER, 10L), difference);
        filters.add(Logical.and(
                comparison(NOT_EQUAL, new Reference(INTEGER, COL_INT_A), new Constant(INTEGER, CONSTANT)),
                comparison(GREATER_THAN, quotient, new Reference(INTEGER, COL_INT_B))));

        BiFunction<Expression, Map<Symbol, Integer>, Supplier<PageFilter>> pageFilterCompiler = (expression, layout) -> FUNCTION_RESOLUTION.getPageFunctionCompiler().compileFilter(expression, layout, CHAR_VARCHAR_COERCION, Optional.empty());
        for (Expression filter : filters.build()) {
            assertThatColumnarFilterEvaluationIsNotSupported(filter);
            assertThat(createColumnarFilterEvaluator(CHAR_VARCHAR_COERCION, true, Optional.of(filter), LAYOUT, COMPILER, pageFilterCompiler, true)).isPresent();
            verifyFilter(inputPages, filter);
        }
    }

    @Test
    public void testRowWiseTermsKeepOrder()
    {
        Expression guard = comparison(EQUAL, new Reference(INTEGER, COL_INT_A), new Constant(INTEGER, 1L));
        Expression alternative = comparison(EQUAL, new Reference(INTEGER, COL_INT_B), new Constant(INTEGER, 2L));
        // CAST(date AS timestamp(6)) fails for a date millions of years out, but mayFail does not report it
        Expression rowWise = comparison(GREATER_THAN, new Cast(new Reference(DATE, COL_DATE), TIMESTAMP_MICROS), new Constant(TIMESTAMP_MICROS, 0L));
        assertThat(mayFail(FUNCTION_RESOLUTION.getPlannerContext(), CHAR_VARCHAR_COERCION, rowWise)).isFalse();

        // The cast term drops half of these rows and selects the other half, while the guard drops none and the alternative
        // selects none, so both an AND and an OR that reorder their terms move the cast first
        int positionCount = 8192;
        int[] guards = new int[positionCount];
        Arrays.fill(guards, 1);
        int[] dates = new int[positionCount];
        Arrays.setAll(dates, position -> position % 2 == 0 ? 1 : -1);
        List<Page> profiledPages = nCopies(10, createIntsAndDatesPage(guards, new int[positionCount], dates));

        // guard AND cast: the guard drops the rows that fail
        verifyFilter(
                ImmutableList.<Page>builder()
                        .addAll(profiledPages)
                        .add(createIntsAndDatesPage(new int[] {1, 0, 1}, new int[] {0, 0, 0}, new int[] {1, Integer.MAX_VALUE, -1}))
                        .build(),
                Logical.and(guard, rowWise));

        // guard AND (alternative OR cast): the guard drops one row that fails, and the alternative selects the other
        verifyFilter(
                ImmutableList.<Page>builder()
                        .addAll(profiledPages)
                        .add(createIntsAndDatesPage(new int[] {1, 0, 1}, new int[] {0, 0, 2}, new int[] {1, Integer.MAX_VALUE, Integer.MAX_VALUE}))
                        .build(),
                Logical.and(guard, Logical.or(alternative, rowWise)));
    }

    @Test
    public void testRowWiseTermsCompiledTogether()
    {
        Expression columnar = comparison(LESS_THAN, new Reference(INTEGER, COL_INT_A), new Constant(INTEGER, CONSTANT));
        Expression otherColumnar = comparison(NOT_EQUAL, new Reference(INTEGER, COL_INT_A), new Constant(INTEGER, CONSTANT));
        Expression columnarB = comparison(LESS_THAN, new Reference(INTEGER, COL_INT_B), new Constant(INTEGER, CONSTANT));
        Expression first = createRowWiseTerm(new Reference(INTEGER, COL_INT_A), CONSTANT);
        Expression second = createRowWiseTerm(new Reference(INTEGER, COL_INT_B), CONSTANT);
        Expression twoColumns = comparison(LESS_THAN, new Coalesce(new Reference(INTEGER, COL_INT_A), new Reference(INTEGER, COL_INT_B)), new Constant(INTEGER, CONSTANT));
        Expression otherTwoColumns = comparison(LESS_THAN, new Coalesce(new Reference(INTEGER, COL_INT_B), new Reference(INTEGER, COL_INT_C)), new Constant(INTEGER, CONSTANT));

        for (Logical.Operator operator : Logical.Operator.values()) {
            // Terms on both sides that read only the column of a row-wise term join it
            assertThat(compiledPageFilters(new Logical(operator, ImmutableList.of(columnar, first, otherColumnar, columnarB))))
                    .hasValue(ImmutableList.of(new Logical(operator, ImmutableList.of(columnar, first, otherColumnar))));

            // Each column keeps its own filter, which can use the dictionary of the column
            assertThat(compiledPageFilters(new Logical(operator, ImmutableList.of(columnar, first, second))))
                    .hasValue(ImmutableList.of(new Logical(operator, ImmutableList.of(columnar, first)), second));
            assertThat(compiledPageFilters(new Logical(operator, ImmutableList.of(columnar, first, columnarB, second))))
                    .hasValue(ImmutableList.of(new Logical(operator, ImmutableList.of(columnar, first)), new Logical(operator, ImmutableList.of(columnarB, second))));

            // Terms that read several columns share a filter, which does not take in the terms that read only one of them
            assertThat(compiledPageFilters(new Logical(operator, ImmutableList.of(first, twoColumns, otherTwoColumns, columnarB))))
                    .hasValue(ImmutableList.of(first, new Logical(operator, ImmutableList.of(twoColumns, otherTwoColumns))));

            assertThat(compiledPageFilters(new Logical(operator, ImmutableList.of(columnar, otherColumnar, first)))).isEmpty();
            assertThat(compiledPageFilters(new Logical(operator, ImmutableList.of(twoColumns, otherTwoColumns)))).isEmpty();
        }

        // Both bounds of column A are one columnar filter, although a row-wise term of column B stands between them
        List<Expression> columnarFilters = new ArrayList<>();
        ColumnarFilterCompiler recordingCompiler = new ColumnarFilterCompiler(FUNCTION_RESOLUTION.getPlannerContext(), 0)
        {
            @Override
            public Optional<Supplier<ColumnarFilter>> generateFilter(CharVarcharCoercion charVarcharCoercion, Expression filter, Map<Symbol, Integer> layout, boolean dynamicFilter)
            {
                Optional<Supplier<ColumnarFilter>> columnarFilter = super.generateFilter(charVarcharCoercion, filter, layout, dynamicFilter);
                columnarFilter.ifPresent(_ -> columnarFilters.add(filter));
                return columnarFilter;
            }
        };
        Expression lowerBound = comparison(GREATER_THAN_OR_EQUAL, new Reference(INTEGER, COL_INT_A), new Constant(INTEGER, CONSTANT - 5));
        assertThat(compiledPageFilters(and(lowerBound, second, columnar), recordingCompiler)).hasValue(ImmutableList.of(second));
        assertThat(columnarFilters).containsExactly(and(lowerBound, columnar));
    }

    @Test
    public void testRowWiseTermLazyColumnLoading()
    {
        Reference colA = new Reference(BIGINT, "$col_0");
        Reference colB = new Reference(BIGINT, "$col_1");
        Map<Symbol, Integer> layout = ImmutableMap.of(Symbol.from(colA), 0, Symbol.from(colB), 1);
        Expression filter = Logical.and(comparison(EQUAL, colA, new Constant(BIGINT, CONSTANT)), createRowWiseTerm(colB, CONSTANT));
        PageProcessor processor = FUNCTION_RESOLUTION.getExpressionCompiler()
                .compilePageProcessor(TEST_SESSION, Optional.of(filter), ImmutableList.of(colA), layout)
                .get();

        // A row-wise AND reads its second term when the first one is NULL
        TestingSourcePage page = new TestingSourcePage(3, createLongsBlock(1L, null, 2L), createLongsBlock(1L, 2L, 3L));
        LocalMemoryContext context = newSimpleAggregatedMemoryContext().newLocalMemoryContext(PageProcessor.class.getSimpleName());
        assertThat(processor.createWorkProcessor(FULL_CONNECTOR_SESSION, context, new PageProcessorMetrics(), page).iterator()).isExhausted();

        assertThat(page.wasLoaded(0)).isTrue();
        assertThat(page.wasLoaded(1)).isFalse();
    }

    @Test
    public void testAndLazyColumnLoading()
    {
        // AND(false_constant, col_b = constant) — col_b should never be loaded
        // because the first conjunct eliminates all rows
        String colA = "$col_0";
        String colB = "$col_1";
        Map<Symbol, Integer> layout = ImmutableMap.of(
                new Symbol(BIGINT, colA), 0,
                new Symbol(BIGINT, colB), 1);

        Expression andFilter = new Logical(Logical.Operator.AND, ImmutableList.of(
                new Constant(BOOLEAN, false),
                comparison(
                        EQUAL,
                        new Reference(BIGINT, colB),
                        new Constant(BIGINT, CONSTANT))));

        TestingSourcePage testingPage = new TestingSourcePage(
                100,
                createLongSequenceBlock(0, 100),
                createLongSequenceBlock(0, 100));
        FilterEvaluator filterEvaluator = createColumnarFilterEvaluator(CHAR_VARCHAR_COERCION, andFilter, layout, COMPILER, true, false).orElseThrow().get();
        filterEvaluator.evaluate(FULL_CONNECTOR_SESSION, SelectedPositions.positionsRange(0, 100), testingPage);

        // col_b (channel 1) should not have been loaded because the first conjunct returned no positions
        assertThat(testingPage.wasLoaded(1)).isFalse();
    }

    @Test
    public void testOrLazyColumnLoading()
    {
        // OR(col_a = col_a, col_b = constant) — col_b should never be loaded
        // because the first conjunct selects all rows (every non-null value equals itself)
        String colA = "$col_0";
        String colB = "$col_1";
        Map<Symbol, Integer> layout = ImmutableMap.of(
                new Symbol(BIGINT, colA), 0,
                new Symbol(BIGINT, colB), 1);

        Expression orFilter = new Logical(Logical.Operator.OR, ImmutableList.of(
                comparison(
                        EQUAL,
                        new Reference(BIGINT, colA),
                        new Reference(BIGINT, colA)),
                comparison(
                        EQUAL,
                        new Reference(BIGINT, colB),
                        new Constant(BIGINT, CONSTANT))));

        TestingSourcePage testingPage = new TestingSourcePage(
                100,
                createLongSequenceBlock(0, 100),
                createLongSequenceBlock(0, 100));
        FilterEvaluator filterEvaluator = createColumnarFilterEvaluator(CHAR_VARCHAR_COERCION, orFilter, layout, COMPILER, true, false).orElseThrow().get();
        filterEvaluator.evaluate(FULL_CONNECTOR_SESSION, SelectedPositions.positionsRange(0, 100), testingPage);

        // col_b (channel 1) should not have been loaded because the first conjunct selected all rows
        assertThat(testingPage.wasLoaded(1)).isFalse();
    }

    @ParameterizedTest
    @MethodSource("inputProviders")
    public void testIn(NullsProvider nullsProvider, boolean dictionaryEncoded)
    {
        List<Page> inputPages = createInputPages(nullsProvider, dictionaryEncoded);
        // INTEGER type with small number of discontinuous constants
        // Uses switch case
        List<Expression> valueList = ImmutableList.of(
                constantNull(INTEGER),
                new Constant(INTEGER, CONSTANT + 1),
                new Constant(INTEGER, CONSTANT + 5),
                new Constant(INTEGER, CONSTANT + 10));
        Expression inFilter = new In(new Reference(INTEGER, COL_INT_A), valueList);
        assertThatColumnarFilterEvaluationIsSupported(inFilter);
        verifyFilter(inputPages, inFilter);

        // INTEGER type with large number of discontinuous constants
        // Uses LongBitSetFilter
        valueList = ImmutableList.<Expression>builder()
                .add(constantNull(INTEGER))
                .add(new Constant(INTEGER, CONSTANT - 10))
                .addAll(buildConstantsList(INTEGER, 100))
                .add(new Constant(INTEGER, CONSTANT + 110))
                .build();
        inFilter = new In(new Reference(INTEGER, COL_INT_A), valueList);
        assertThatColumnarFilterEvaluationIsSupported(inFilter);
        verifyFilter(inputPages, inFilter);

        // INTEGER type with large number of discontinuous constants from a wide range
        // Uses LongOpenHashSet
        valueList = ImmutableList.<Expression>builder()
                .add(constantNull(INTEGER))
                .add(new Constant(INTEGER, CONSTANT - 10))
                .addAll(buildConstantsList(INTEGER, 100))
                .add(new Constant(INTEGER, CONSTANT + 1073741824))
                .build();
        inFilter = new In(new Reference(INTEGER, COL_INT_A), valueList);
        assertThatColumnarFilterEvaluationIsSupported(inFilter);
        verifyFilter(inputPages, inFilter);

        // INTEGER type with continuous constants
        valueList = ImmutableList.<Expression>builder()
                .add(constantNull(INTEGER))
                .addAll(buildConstantsList(INTEGER, 100))
                .build();
        inFilter = new In(new Reference(INTEGER, COL_INT_A), valueList);
        assertThatColumnarFilterEvaluationIsSupported(inFilter);
        verifyFilter(inputPages, inFilter);

        // INTEGER type with only null constant
        valueList = ImmutableList.of(constantNull(INTEGER));
        inFilter = new In(new Reference(INTEGER, COL_INT_A), valueList);
        assertThatColumnarFilterEvaluationIsSupported(inFilter);
        verifyFilter(inputPages, inFilter);

        // REAL type with large number of discontinuous constants
        // Uses LongOpenCustomHashSet
        valueList = ImmutableList.<Expression>builder()
                .add(constantNull(REAL))
                .add(new Constant(REAL, CONSTANT - 10))
                .addAll(buildConstantsList(REAL, 100))
                .add(new Constant(REAL, CONSTANT + 110))
                .build();
        inFilter = new In(new Reference(REAL, COL_REAL), valueList);
        assertThatColumnarFilterEvaluationIsSupported(inFilter);
        verifyFilter(inputPages, inFilter);

        // VARCHAR type with small number of constants
        valueList = ImmutableList.<Expression>builder()
                .add(constantNull(VARCHAR))
                .addAll(buildConstantsList(VARCHAR, 3))
                .build();
        inFilter = new In(new Reference(VARCHAR, COL_STRING), valueList);
        assertThatColumnarFilterEvaluationIsSupported(inFilter);
        verifyFilter(inputPages, inFilter);

        // VARCHAR type with large number of constants
        valueList = ImmutableList.<Expression>builder()
                .add(constantNull(VARCHAR))
                .addAll(buildConstantsList(VARCHAR, 100))
                .build();
        inFilter = new In(new Reference(VARCHAR, COL_STRING), valueList);
        assertThatColumnarFilterEvaluationIsSupported(inFilter);
        verifyFilter(inputPages, inFilter);
    }

    @ParameterizedTest
    @MethodSource("inputProviders")
    public void testNotIn(NullsProvider nullsProvider, boolean dictionaryEncoded)
    {
        List<Page> inputPages = createInputPages(nullsProvider, dictionaryEncoded);
        for (In inFilter : ImmutableList.of(
                // Uses switch case
                new In(new Reference(INTEGER, COL_INT_A), buildConstantsList(INTEGER, 3)),
                // Uses LongBitSetFilter
                new In(new Reference(INTEGER, COL_INT_A), buildConstantsList(INTEGER, 100)),
                // Uses LongOpenCustomHashSet
                new In(new Reference(REAL, COL_REAL), buildConstantsList(REAL, 100)),
                // NaN is not equal to itself, so it is never in the list
                new In(new Reference(DOUBLE, COL_DOUBLE), ImmutableList.of(new Constant(DOUBLE, Double.NaN), new Constant(DOUBLE, (double) CONSTANT))),
                new In(new Reference(VARCHAR, COL_STRING), ImmutableList.of(
                        new Constant(VARCHAR, Slices.utf8Slice(Long.toString(CONSTANT))),
                        new Constant(VARCHAR, Slices.utf8Slice(Long.toString(CONSTANT + 1))))))) {
            Expression notInFilter = createNotExpression(inFilter);
            assertThatColumnarFilterEvaluationIsSupported(notInFilter);
            verifyFilter(inputPages, notInFilter);
        }

        // NOT IN is never true when the list contains a NULL
        Expression notInWithNullFilter = createNotExpression(new In(
                new Reference(INTEGER, COL_INT_A),
                ImmutableList.of(constantNull(INTEGER), new Constant(INTEGER, CONSTANT))));
        assertThatColumnarFilterEvaluationIsSupported(notInWithNullFilter);
        assertThat(COMPILER.generateFilter(CHAR_VARCHAR_COERCION, notInWithNullFilter, LAYOUT)).isEmpty();
        assertThat(processFilter(inputPages, true, false, notInWithNullFilter)).isEmpty();
        verifyFilter(inputPages, notInWithNullFilter);

        Expression notInWithNullAndReferenceFilter = createNotExpression(new In(
                new Reference(INTEGER, COL_INT_A),
                ImmutableList.of(constantNull(INTEGER), new Reference(INTEGER, COL_INT_B))));
        assertThatColumnarFilterEvaluationIsNotSupported(notInWithNullAndReferenceFilter);
    }

    @ParameterizedTest
    @MethodSource("inputProviders")
    public void testInStructuralType(NullsProvider nullsProvider)
    {
        List<Page> inputPages = createInputPages(nullsProvider, false);
        // Structural type with indeterminate constants and small list
        List<Expression> valueList = ImmutableList.of(
                constantNull(ARRAY_CHANNEL_TYPE),
                new Constant(ARRAY_CHANNEL_TYPE, createIntArray()),
                new Constant(ARRAY_CHANNEL_TYPE, createIntArray(CONSTANT, null)),
                new Constant(ARRAY_CHANNEL_TYPE, createIntArray(CONSTANT + 2)),
                new Constant(ARRAY_CHANNEL_TYPE, createIntArray(CONSTANT, CONSTANT + 1)));
        Expression inFilter = new In(new Reference(ARRAY_CHANNEL_TYPE, COL_ARRAY), valueList);
        // Structural types in "IN" clause are not supported for columnar evaluation yet
        assertThatColumnarFilterEvaluationIsNotSupported(inFilter);
        verifyFilter(inputPages, inFilter);

        // Structural type with indeterminate constants and large list
        valueList = ImmutableList.of(
                constantNull(ARRAY_CHANNEL_TYPE),
                new Constant(ARRAY_CHANNEL_TYPE, createIntArray()),
                new Constant(ARRAY_CHANNEL_TYPE, createIntArray(CONSTANT, null)),
                new Constant(ARRAY_CHANNEL_TYPE, createIntArray(CONSTANT + 2)),
                new Constant(ARRAY_CHANNEL_TYPE, createIntArray(CONSTANT, CONSTANT + 1)),
                new Constant(ARRAY_CHANNEL_TYPE, createIntArray(CONSTANT, CONSTANT + 1, CONSTANT + 2)),
                new Constant(ARRAY_CHANNEL_TYPE, createIntArray(CONSTANT + 2, null)),
                new Constant(ARRAY_CHANNEL_TYPE, createIntArray(CONSTANT - 2, CONSTANT, CONSTANT - 1)),
                new Constant(ARRAY_CHANNEL_TYPE, createIntArray(CONSTANT, CONSTANT + 1)));
        inFilter = new In(new Reference(ARRAY_CHANNEL_TYPE, COL_ARRAY), valueList);
        // Structural types in "IN" clause are not supported for columnar evaluation yet
        assertThatColumnarFilterEvaluationIsNotSupported(inFilter);
        verifyFilter(inputPages, inFilter);
    }

    public enum NullsProvider
    {
        NO_NULLS,
        NO_NULLS_WITH_MAY_HAVE_NULL,
        ALL_NULLS,
        RANDOM_NULLS,
        GROUPED_NULLS;

        Optional<long[]> getValidityWords(int positionCount)
        {
            if (this == NO_NULLS) {
                return Optional.empty();
            }

            long[] validity = new long[wordsForBits(positionCount)];
            if (this == NO_NULLS_WITH_MAY_HAVE_NULL) {
                for (int position = 0; position < positionCount; position++) {
                    set(validity, 0, position);
                }
                return Optional.of(validity);
            }

            if (this == ALL_NULLS) {
                return Optional.of(validity);
            }

            if (this == RANDOM_NULLS) {
                for (int position = 0; position < positionCount; position++) {
                    if (!RANDOM.nextBoolean()) {
                        set(validity, 0, position);
                    }
                }
                return Optional.of(validity);
            }

            int maxGroupSize = 23;
            int position = 0;
            while (position < positionCount) {
                int remaining = positionCount - position;
                int groupSize = Math.min(RANDOM.nextInt(maxGroupSize) + 1, remaining);
                boolean isNull = RANDOM.nextBoolean();
                if (!isNull) {
                    for (int index = position; index < position + groupSize; index++) {
                        set(validity, 0, index);
                    }
                }
                position += groupSize;
            }
            return Optional.of(validity);
        }
    }

    private static Object[][] inputProviders()
    {
        return cartesianProduct(nullsProviders(), trueFalse());
    }

    private static Object[][] nullsProviders()
    {
        return Stream.of(NullsProvider.values()).collect(toDataProvider());
    }

    private static Expression createNotExpression(Expression expression)
    {
        return call(FUNCTION_RESOLUTION.resolveFunction("$not", fromTypes(BOOLEAN)), expression);
    }

    // The expressions compiled to page filters for the filter, or empty when it is not evaluated columnarly
    private static Optional<List<Expression>> compiledPageFilters(Expression filter)
    {
        return compiledPageFilters(filter, COMPILER);
    }

    private static Optional<List<Expression>> compiledPageFilters(Expression filter, ColumnarFilterCompiler columnarFilterCompiler)
    {
        List<Expression> compiled = new ArrayList<>();
        BiFunction<Expression, Map<Symbol, Integer>, Supplier<PageFilter>> pageFilterCompiler = (expression, layout) -> {
            compiled.add(expression);
            return FUNCTION_RESOLUTION.getPageFunctionCompiler().compileFilter(expression, layout, CHAR_VARCHAR_COERCION, Optional.empty());
        };
        Optional<Supplier<FilterEvaluator>> evaluator = createColumnarFilterEvaluator(CHAR_VARCHAR_COERCION, true, Optional.of(filter), LAYOUT, columnarFilterCompiler, pageFilterCompiler, true);
        if (evaluator.isEmpty()) {
            assertThat(compiled).isEmpty();
        }
        return evaluator.map(_ -> compiled);
    }

    // COALESCE(reference, defaultValue) < CONSTANT, which is not evaluated columnarly
    private static Expression createRowWiseTerm(Reference reference, long defaultValue)
    {
        Type type = reference.type();
        return comparison(LESS_THAN, new Coalesce(reference, new Constant(type, defaultValue)), new Constant(type, CONSTANT));
    }

    private static List<Page> processFilter(List<Page> inputPages, boolean columnarEvaluationEnabled, boolean filterReorderingEnabled, Expression filter)
    {
        PageProcessor compiledProcessor = FUNCTION_RESOLUTION.getExpressionCompiler().compilePageProcessor(
                        CHAR_VARCHAR_COERCION,
                        columnarEvaluationEnabled,
                        filterReorderingEnabled,
                        true,
                        false,
                        Optional.of(filter),
                        Optional.empty(),
                        ImmutableList.of(new Reference(BIGINT, COL_ROW_NUM)),
                        LAYOUT,
                        Optional.empty(),
                        OptionalInt.empty())
                .apply(DynamicFilter.EMPTY);
        LocalMemoryContext context = newSimpleAggregatedMemoryContext().newLocalMemoryContext(PageProcessor.class.getSimpleName());
        ImmutableList.Builder<Page> outputPagesBuilder = ImmutableList.builder();
        for (Page inputPage : inputPages) {
            WorkProcessor<Page> workProcessor = compiledProcessor.createWorkProcessor(
                    FULL_CONNECTOR_SESSION,
                    context,
                    new PageProcessorMetrics(),
                    SourcePage.create(inputPage));
            if (workProcessor.process() && !workProcessor.isFinished()) {
                outputPagesBuilder.add(workProcessor.getResult());
            }
        }
        return outputPagesBuilder.build();
    }

    private static List<Page> createInputPages(NullsProvider nullsProvider, boolean dictionaryEncoded)
    {
        ImmutableList.Builder<Page> builder = ImmutableList.builder();
        long rowCount = 0;
        for (int pageCount = 0; pageCount < 20; pageCount++) {
            int positionsCount = RANDOM.nextInt(1024, 8192);
            long finalRowCount = rowCount;
            builder.add(new Page(
                    positionsCount,
                    createRowNumberBlock(finalRowCount, positionsCount),
                    createDoublesBlock(positionsCount, nullsProvider, dictionaryEncoded),
                    createIntsBlock(positionsCount, nullsProvider, dictionaryEncoded),
                    createStringsBlock(positionsCount, nullsProvider, dictionaryEncoded),
                    createIntsBlock(positionsCount, nullsProvider, dictionaryEncoded),
                    createIntsBlock(positionsCount, nullsProvider, dictionaryEncoded),
                    createArraysBlock(positionsCount, nullsProvider),
                    createIntsBlock(positionsCount, nullsProvider, dictionaryEncoded),
                    createBooleansBlock(positionsCount, nullsProvider, dictionaryEncoded),
                    createUnknownBlock(positionsCount, dictionaryEncoded),
                    createIntsBlock(positionsCount, nullsProvider, dictionaryEncoded)));
            rowCount += positionsCount;
        }
        return builder.build();
    }

    // A page with only the row number, the integer columns A and B, and the date column
    private static Page createIntsAndDatesPage(int[] intsA, int[] intsB, int[] dates)
    {
        int positionsCount = intsA.length;
        Block[] blocks = new Block[LAYOUT.size()];
        Arrays.fill(blocks, createUnknownBlock(positionsCount, true));
        blocks[ROW_NUM_CHANNEL] = createRowNumberBlock(0, positionsCount);
        blocks[INT_CHANNEL_A] = new IntArrayBlock(positionsCount, Optional.empty(), intsA);
        blocks[INT_CHANNEL_B] = new IntArrayBlock(positionsCount, Optional.empty(), intsB);
        blocks[DATE_CHANNEL] = new IntArrayBlock(positionsCount, Optional.empty(), dates);
        return new Page(blocks);
    }

    private static Block createUnknownBlock(int positionsCount, boolean rle)
    {
        if (rle) {
            return RunLengthEncodedBlock.create(UNKNOWN, null, positionsCount);
        }
        return new ByteArrayBlock(positionsCount, Optional.of(new long[wordsForBits(positionsCount)]), new byte[positionsCount]);
    }

    private static Block createRowNumberBlock(long start, int positionsCount)
    {
        long[] values = new long[positionsCount];
        for (int i = 0; i < positionsCount; i++) {
            values[i] = start + i;
        }
        return new LongArrayBlock(positionsCount, Optional.empty(), values);
    }

    private static Block createIntsBlock(int positionsCount, NullsProvider nullsProvider, boolean dictionaryEncoded)
    {
        if (dictionaryEncoded) {
            boolean containsNulls = nullsProvider != NullsProvider.NO_NULLS && nullsProvider != NullsProvider.NO_NULLS_WITH_MAY_HAVE_NULL;
            int nonNullDictionarySize = 20;
            int dictionarySize = nonNullDictionarySize + (containsNulls ? 1 : 0); // last element in dictionary denotes null
            int[] dictionaryValues = new int[dictionarySize];
            for (int i = 0; i < nonNullDictionarySize; i++) {
                dictionaryValues[i] = toIntExact(CONSTANT - 10 + i);
            }
            Optional<long[]> dictionaryValidity = getDictionaryValidity(nullsProvider, dictionarySize);
            Block dictionary = new IntArrayBlock(dictionarySize, dictionaryValidity, dictionaryValues);
            return createDictionaryBlock(positionsCount, nullsProvider, dictionary);
        }

        Optional<long[]> validity = nullsProvider.getValidityWords(positionsCount);
        assertThat(validity.isEmpty() || validity.get().length == wordsForBits(positionsCount)).isTrue();
        int[] values = new int[positionsCount];
        for (int i = 0; i < positionsCount; i++) {
            if (validity.isEmpty() || isSet(validity.get(), 0, i)) {
                values[i] = toIntExact(RANDOM.nextLong(CONSTANT - 10, CONSTANT + 10));
            }
        }
        return new IntArrayBlock(positionsCount, validity, values);
    }

    private static Block createBooleansBlock(int positionsCount, NullsProvider nullsProvider, boolean dictionaryEncoded)
    {
        if (dictionaryEncoded) {
            boolean containsNulls = nullsProvider != NullsProvider.NO_NULLS && nullsProvider != NullsProvider.NO_NULLS_WITH_MAY_HAVE_NULL;
            int dictionarySize = 2 + (containsNulls ? 1 : 0);
            Optional<long[]> dictionaryValidity = getDictionaryValidity(nullsProvider, dictionarySize);
            // The entries are true and false, then a null with its value bit set when the block contains nulls
            Block dictionary = new BitArrayBlock(dictionarySize, dictionaryValidity, new long[] {0b101});
            return createDictionaryBlock(positionsCount, nullsProvider, dictionary);
        }

        Optional<long[]> validity = nullsProvider.getValidityWords(positionsCount);
        return randomBooleanBlock(positionsCount, validity);
    }

    private static Block createDoublesBlock(int positionsCount, NullsProvider nullsProvider, boolean dictionaryEncoded)
    {
        if (dictionaryEncoded) {
            boolean containsNulls = nullsProvider != NullsProvider.NO_NULLS && nullsProvider != NullsProvider.NO_NULLS_WITH_MAY_HAVE_NULL;
            int nonNullDictionarySize = 200;
            int dictionarySize = nonNullDictionarySize + (containsNulls ? 1 : 0); // last element in dictionary denotes null
            long[] dictionaryValues = new long[dictionarySize];
            for (int i = 0; i < nonNullDictionarySize; i++) {
                dictionaryValues[i] = doubleToLongBits(i % 20 == 1 ? Double.NaN : CONSTANT - 100 + i);
            }
            Optional<long[]> dictionaryValidity = getDictionaryValidity(nullsProvider, dictionarySize);
            Block dictionary = new LongArrayBlock(dictionarySize, dictionaryValidity, dictionaryValues);
            return createDictionaryBlock(positionsCount, nullsProvider, dictionary);
        }

        Optional<long[]> validity = nullsProvider.getValidityWords(positionsCount);
        assertThat(validity.isEmpty() || validity.get().length == wordsForBits(positionsCount)).isTrue();
        long[] values = new long[positionsCount];
        for (int i = 0; i < positionsCount; i++) {
            if (validity.isEmpty() || isSet(validity.get(), 0, i)) {
                values[i] = doubleToLongBits(RANDOM.nextInt(20) == 0 ? Double.NaN : RANDOM.nextDouble(CONSTANT - 100, CONSTANT + 100));
            }
        }
        return new LongArrayBlock(positionsCount, validity, values);
    }

    private static Optional<long[]> getDictionaryValidity(NullsProvider nullsProvider, int dictionarySize)
    {
        if (nullsProvider == NullsProvider.NO_NULLS) {
            return Optional.empty();
        }
        long[] validity = new long[wordsForBits(dictionarySize)];
        int validDictionarySize = nullsProvider == NullsProvider.NO_NULLS_WITH_MAY_HAVE_NULL ? dictionarySize : dictionarySize - 1;
        for (int position = 0; position < validDictionarySize; position++) {
            set(validity, 0, position);
        }
        return Optional.of(validity);
    }

    private static Block createStringsBlock(int positionsCount, NullsProvider nullsProvider, boolean dictionaryEncoded)
    {
        if (dictionaryEncoded) {
            boolean containsNulls = nullsProvider != NullsProvider.NO_NULLS && nullsProvider != NullsProvider.NO_NULLS_WITH_MAY_HAVE_NULL;
            int nonNullDictionarySize = 20;
            int dictionarySize = nonNullDictionarySize + (containsNulls ? 1 : 0); // last element in dictionary denotes null
            VariableWidthBlockBuilder builder = new VariableWidthBlockBuilder(null, dictionarySize, dictionarySize * 10);
            builder.writeEntry(Slices.EMPTY_SLICE);
            for (int i = 1; i < nonNullDictionarySize; i++) {
                builder.writeEntry(Slices.utf8Slice(Long.toString(CONSTANT - 10 + i)));
            }
            if (containsNulls) {
                builder.appendNull();
            }
            return createDictionaryBlock(positionsCount, nullsProvider, builder.build());
        }

        Optional<long[]> validity = nullsProvider.getValidityWords(positionsCount);
        assertThat(validity.isEmpty() || validity.get().length == wordsForBits(positionsCount)).isTrue();
        VariableWidthBlockBuilder builder = new VariableWidthBlockBuilder(null, positionsCount, positionsCount * 10);
        for (int i = 0; i < positionsCount; i++) {
            if (validity.isPresent() && !isSet(validity.get(), 0, i)) {
                builder.appendNull();
            }
            else if (RANDOM.nextInt(10) == 0) {
                builder.writeEntry(Slices.EMPTY_SLICE);
            }
            else {
                builder.writeEntry(Slices.utf8Slice(Long.toString(RANDOM.nextLong(CONSTANT - 10, CONSTANT + 10))));
            }
        }
        return builder.build();
    }

    private static Block createArraysBlock(int positionsCount, NullsProvider nullsProvider)
    {
        ArrayBlockBuilder builder = new ArrayBlockBuilder(INTEGER, null, positionsCount);
        Optional<long[]> validity = nullsProvider.getValidityWords(positionsCount);
        assertThat(validity.isEmpty() || validity.get().length == wordsForBits(positionsCount)).isTrue();
        for (int position = 0; position < positionsCount; position++) {
            if (validity.isPresent() && !isSet(validity.get(), 0, position)) {
                builder.appendNull();
            }
            else {
                builder.buildEntry(elementBuilder -> {
                    int valuesCount = RANDOM.nextInt(4);
                    for (int i = 0; i < valuesCount; i++) {
                        INTEGER.writeInt(elementBuilder, toIntExact(CONSTANT + i));
                    }
                    // Add a NULL value in the array 10% of the time
                    if (RANDOM.nextInt(100) < 10) {
                        elementBuilder.appendNull();
                    }
                });
            }
        }
        return builder.build();
    }

    private static Block createDictionaryBlock(int positionsCount, NullsProvider nullsProvider, Block dictionary)
    {
        Optional<long[]> validity = nullsProvider.getValidityWords(positionsCount);
        assertThat(validity.isEmpty() || validity.get().length == wordsForBits(positionsCount)).isTrue();
        boolean containsNulls = nullsProvider != NullsProvider.NO_NULLS && nullsProvider != NullsProvider.NO_NULLS_WITH_MAY_HAVE_NULL;
        int dictionarySize = dictionary.getPositionCount();
        int nonNullDictionarySize = dictionarySize - (containsNulls ? 1 : 0);
        int[] ids = new int[positionsCount];
        for (int i = 0; i < positionsCount; i++) {
            if (validity.isPresent() && !isSet(validity.get(), 0, i)) {
                ids[i] = dictionarySize - 1;
            }
            else {
                ids[i] = RANDOM.nextInt(nonNullDictionarySize);
            }
        }
        return DictionaryBlock.create(positionsCount, dictionary, ids);
    }

    private static List<Expression> buildConstantsList(Type type, int size)
    {
        ImmutableList.Builder<Expression> builder = ImmutableList.builder();
        for (long i = 0; i < size; i++) {
            if (type == INTEGER) {
                builder.add(new Constant(type, CONSTANT + i));
            }
            else if (type == REAL) {
                builder.add(new Constant(type, CONSTANT + i));
            }
            else if (type == VARCHAR) {
                builder.add(new Constant(type, Slices.utf8Slice(Long.toString(RANDOM.nextLong(CONSTANT + i)))));
            }
            else {
                throw new UnsupportedOperationException();
            }
        }
        return builder.build();
    }

    private static void assertSelectedPositions(Page page, Map<Symbol, Integer> layout, Expression filter, IntPredicate expected)
    {
        Supplier<FilterEvaluator> evaluator = createColumnarFilterEvaluator(CHAR_VARCHAR_COERCION, filter, layout, COMPILER, false, false).orElseThrow();
        assertFilterPositions(page.getPositionCount(), activePositions -> evaluate(evaluator, page, activePositions), expected);
    }

    // Compiles the filter directly, skipping the dictionary-aware wrapper that single-column filters get
    private static void assertCompiledFilterPositions(Page page, Map<Symbol, Integer> layout, Expression filter, IntPredicate expected)
    {
        ColumnarFilter columnarFilter = COMPILER.generateFilter(CHAR_VARCHAR_COERCION, filter, layout).orElseThrow().get();
        SourcePage filterPage = columnarFilter.getInputChannels().getInputChannels(SourcePage.create(page));
        assertFilterPositions(page.getPositionCount(), activePositions -> filterPositions(columnarFilter, filterPage, activePositions), expected);
    }

    private static void assertFilterPositions(int positionCount, Function<SelectedPositions, int[]> filter, IntPredicate expected)
    {
        assertThat(filter.apply(positionsRange(0, positionCount)))
                .containsExactly(IntStream.range(0, positionCount).filter(expected).toArray());
        assertThat(filter.apply(positionsRange(101, positionCount - 202)))
                .containsExactly(IntStream.range(101, positionCount - 101).filter(expected).toArray());

        int leadingEntries = 4;
        int[] activePositions = new int[leadingEntries + (positionCount + 2) / 3];
        for (int index = leadingEntries; index < activePositions.length; index++) {
            activePositions[index] = (index - leadingEntries) * 3;
        }
        assertThat(filter.apply(positionsList(activePositions, leadingEntries, activePositions.length - leadingEntries)))
                .containsExactly(Arrays.stream(activePositions, leadingEntries, activePositions.length).filter(expected).toArray());
    }

    private static int[] filterPositions(ColumnarFilter columnarFilter, SourcePage page, SelectedPositions activePositions)
    {
        int[] outputPositions = new int[activePositions.size()];
        int selectedCount;
        if (activePositions.isList()) {
            selectedCount = columnarFilter.filterPositionsList(FULL_CONNECTOR_SESSION, outputPositions, activePositions.getPositions(), activePositions.getOffset(), activePositions.size(), page);
        }
        else {
            selectedCount = columnarFilter.filterPositionsRange(FULL_CONNECTOR_SESSION, outputPositions, activePositions.getOffset(), activePositions.size(), page);
        }
        return Arrays.copyOf(outputPositions, selectedCount);
    }

    private static Optional<Supplier<FilterEvaluator>> createAllPositiveEvaluator(int columnCount)
    {
        Map<Symbol, Integer> layout = IntStream.range(0, columnCount).boxed()
                .collect(toImmutableMap(channel -> new Symbol(INTEGER, "$col_" + channel), channel -> channel));
        List<Expression> arguments = IntStream.range(0, columnCount)
                .mapToObj(channel -> (Expression) new Reference(INTEGER, "$col_" + channel))
                .collect(toImmutableList());
        ResolvedFunction allPositive = FUNCTION_RESOLUTION.resolveFunction("all_positive", fromTypes(nCopies(columnCount, INTEGER)));
        return createColumnarFilterEvaluator(CHAR_VARCHAR_COERCION, new Call(allPositive, arguments), layout, COMPILER, false, false);
    }

    private static int[] evaluate(Supplier<FilterEvaluator> evaluator, Page page, SelectedPositions activePositions)
    {
        SelectedPositions selected = evaluator.get().evaluate(FULL_CONNECTOR_SESSION, activePositions, SourcePage.create(page)).selectedPositions();
        if (selected.isList()) {
            return Arrays.copyOfRange(selected.getPositions(), selected.getOffset(), selected.getOffset() + selected.size());
        }
        return IntStream.range(selected.getOffset(), selected.getOffset() + selected.size()).toArray();
    }

    private static Block sliced(int positionCount, int offset, IntFunction<ValueBlock> blockFactory)
    {
        return blockFactory.apply(offset + positionCount + 9).getRegion(offset, positionCount);
    }

    private static ValueBlock randomTinyintBlock(int size)
    {
        byte[] values = new byte[size];
        for (int position = 0; position < size; position++) {
            values[position] = (byte) RANDOM.nextInt(-20, 20);
        }
        return new ByteArrayBlock(size, Optional.of(validityWithNulls(size)), values);
    }

    private static ValueBlock randomIntegerBlock(int size)
    {
        return new IntArrayBlock(size, Optional.of(validityWithNulls(size)), randomInts(size));
    }

    private static ValueBlock randomSmallintBlock(int size)
    {
        short[] values = new short[size];
        for (int position = 0; position < size; position++) {
            values[position] = (short) RANDOM.nextInt(-20, 20);
        }
        return new ShortArrayBlock(size, Optional.of(validityWithNulls(size)), values);
    }

    private static ValueBlock randomBooleanBlock(int size, Optional<long[]> validity)
    {
        long[] values = new long[wordsForBits(size)];
        for (int position = 0; position < size; position++) {
            // Null positions have arbitrary value bits
            if (RANDOM.nextBoolean()) {
                set(values, 0, position);
            }
        }
        return new BitArrayBlock(size, validity, values);
    }

    private static ValueBlock randomVarcharBlock(int size)
    {
        VariableWidthBlockBuilder builder = new VariableWidthBlockBuilder(null, size, size);
        for (int position = 0; position < size; position++) {
            if (RANDOM.nextInt(4) == 0) {
                VARCHAR.writeSlice(builder, Slices.EMPTY_SLICE);
            }
            else {
                VARCHAR.writeSlice(builder, Slices.utf8Slice(String.valueOf(RANDOM.nextInt(10))));
            }
        }
        // null positions can have a non-zero length
        VariableWidthBlock values = (VariableWidthBlock) builder.buildValueBlock();
        return new VariableWidthBlock(size, values.getRawSlice(), values.getRawOffsets(), Optional.of(validityWithNulls(size)));
    }

    private static Block sentinelAtNullsBlock(int size)
    {
        long[] validity = validityWithNulls(size);
        int[] values = randomInts(size);
        for (int position = 0; position < size; position++) {
            if (!isSet(validity, 0, position)) {
                values[position] = FailOnSentinelFunction.SENTINEL;
            }
        }
        return new IntArrayBlock(size, Optional.of(validity), values);
    }

    private static ValueBlock randomDoubleBlock(int size)
    {
        long[] values = new long[size];
        for (int position = 0; position < size; position++) {
            values[position] = switch (RANDOM.nextInt(8)) {
                case 0 -> doubleToLongBits(Double.NaN);
                case 1 -> doubleToLongBits(-0.0);
                case 2 -> doubleToLongBits(0.0);
                default -> doubleToLongBits(RANDOM.nextDouble(-1, 1));
            };
        }
        return new LongArrayBlock(size, Optional.of(validityWithNulls(size)), values);
    }

    private static Block slicedDictionaryBlock(int positionCount, Block dictionary, int idsOffset)
    {
        int[] ids = new int[idsOffset + positionCount + 9];
        for (int index = 0; index < ids.length; index++) {
            ids[index] = RANDOM.nextInt(dictionary.getPositionCount());
        }
        return DictionaryBlock.create(ids.length, dictionary, ids).getRegion(idsOffset, positionCount);
    }

    private static int[] randomInts(int size)
    {
        int[] values = new int[size];
        for (int position = 0; position < size; position++) {
            values[position] = RANDOM.nextInt(0, 20);
        }
        return values;
    }

    private static long[] validityWithNulls(int size)
    {
        long[] validity = new long[wordsForBits(size)];
        for (int position = 0; position < size; position++) {
            if (RANDOM.nextInt(4) != 0) {
                set(validity, 0, position);
            }
        }
        return validity;
    }

    private static Block createIntArray(Long... values)
    {
        IntArrayBlockBuilder builder = new IntArrayBlockBuilder(null, values.length);
        for (Long value : values) {
            if (value == null) {
                builder.appendNull();
            }
            else {
                INTEGER.writeInt(builder, toIntExact(value));
            }
        }
        return builder.build();
    }

    private static void verifySupportedFilterAndNegation(List<Page> inputPages, Expression filter)
    {
        for (Expression expression : ImmutableList.of(filter, createNotExpression(filter))) {
            assertThatColumnarFilterEvaluationIsSupported(expression);
            verifyFilter(inputPages, expression);
        }
    }

    private static void verifyFilter(List<Page> inputPages, Expression filter)
    {
        // Tests the ColumnarFilter#filterPositionsRange implementation
        verifyFilterInternal(inputPages, filter);

        // Tests the ColumnarFilter#filterPositionsList implementation
        ResolvedFunction customIsDistinctFrom = FUNCTION_RESOLUTION.functionCallBuilder("custom_is_distinct_from")
                .addArgument(INTEGER, new Reference(INTEGER, "left"))
                .addArgument(INTEGER, new Reference(INTEGER, "right"))
                .build()
                .function();
        // Several terms over one column can be evaluated row-wise, so the added term reads another column than the filter
        Set<Symbol> symbols = extractUnique(filter);
        String otherColumn = symbols.contains(new Symbol(INTEGER, COL_INT_A)) ? COL_INT_B : COL_INT_A;
        Expression andFilter = new Logical(
                Logical.Operator.AND,
                ImmutableList.of(
                        call(customIsDistinctFrom, new Constant(INTEGER, CONSTANT + 3), new Reference(INTEGER, otherColumn)),
                        filter));
        if (!symbols.isEmpty() && createColumnarFilterEvaluator(CHAR_VARCHAR_COERCION, filter, LAYOUT, COMPILER, true, false).isPresent()) {
            assertThatColumnarFilterEvaluationIsSupported(andFilter);
        }
        // Adding an IS DISTINCT FROM filter first creates a list of filtered positions as input to
        // the filter implementation being tested while also keeping NULLs as input
        verifyFilterInternal(inputPages, andFilter);
    }

    private static void verifyFilterInternal(List<Page> inputPages, Expression filter)
    {
        List<Page> outputPagesExpected = processFilter(inputPages, false, false, filter);
        // Without filter reordering
        List<Page> outputPagesActual = processFilter(inputPages, true, false, filter);
        assertThat(outputPagesExpected).hasSize(outputPagesActual.size());

        for (int pageCount = 0; pageCount < outputPagesActual.size(); pageCount++) {
            assertPageEquals(ImmutableList.of(BIGINT), outputPagesActual.get(pageCount), outputPagesExpected.get(pageCount));
        }

        // With filter reordering
        outputPagesActual = processFilter(inputPages, true, true, filter);
        assertThat(outputPagesExpected).hasSize(outputPagesActual.size());

        for (int pageCount = 0; pageCount < outputPagesActual.size(); pageCount++) {
            assertPageEquals(ImmutableList.of(BIGINT), outputPagesActual.get(pageCount), outputPagesExpected.get(pageCount));
        }
    }

    private static void assertPageEquals(List<Type> types, Page actual, Page expected)
    {
        assertThat(actual.getChannelCount()).isEqualTo(expected.getChannelCount());
        assertThat(actual.getPositionCount()).isEqualTo(expected.getPositionCount());
        assertThat(types).hasSize(actual.getChannelCount());

        for (int channel = 0; channel < types.size(); channel++) {
            assertBlockEquals(types.get(channel), actual.getBlock(channel), expected.getBlock(channel));
        }
    }

    private static FilterEvaluator createFilterEvaluator(Expression filter)
    {
        return createColumnarFilterEvaluator(CHAR_VARCHAR_COERCION, filter, LAYOUT, COMPILER, true, false).orElseThrow().get();
    }

    private static void assertThatColumnarFilterEvaluationIsSupported(Expression filterExpression)
    {
        assertThat(createColumnarFilterEvaluator(CHAR_VARCHAR_COERCION, filterExpression, LAYOUT, COMPILER, true, false)).isPresent();
    }

    private static void assertThatColumnarFilterEvaluationIsNotSupported(Expression filterExpression)
    {
        assertThat(createColumnarFilterEvaluator(CHAR_VARCHAR_COERCION, filterExpression, LAYOUT, COMPILER, true, false)).isEmpty();
    }

    @ScalarFunction("custom_is_distinct_from")
    public static final class CustomIsDistinctFrom
    {
        private CustomIsDistinctFrom() {}

        @TypeParameter("T")
        @SqlType(StandardTypes.BOOLEAN)
        public static boolean isDistinctFromLong(@SqlNullable @SqlType("T") Long left, @SqlNullable @SqlType("T") Long right)
        {
            if (left == null && right == null) {
                return false;
            }
            if (left == null || right == null) {
                return true;
            }
            return left.equals(right);
        }

        @TypeParameter("T")
        @SqlType(StandardTypes.BOOLEAN)
        public static boolean isDistinctFromSlice(@SqlNullable @SqlType("T") Slice left, @SqlNullable @SqlType("T") Slice right)
        {
            if (left == null && right == null) {
                return false;
            }
            if (left == null || right == null) {
                return true;
            }
            return left.equals(right);
        }
    }

    @ScalarFunction("custom_is_even")
    public static final class NullableReturnFunction
    {
        private NullableReturnFunction() {}

        @LiteralParameters("x")
        @SqlType(StandardTypes.BOOLEAN)
        @SqlNullable
        public static Boolean customIsEven(@SqlNullable @SqlType("varchar(x)") Slice slice)
        {
            if (slice == null || slice.length() == 0) {
                return null;
            }
            return slice.getByte(slice.length() - 1) % 2 == 0;
        }
    }

    @ScalarFunction("is_user_admin")
    public static final class ConnectorSessionFunction
    {
        private ConnectorSessionFunction() {}

        @LiteralParameters("x")
        @SqlType(StandardTypes.BOOLEAN)
        public static boolean isUserAdmin(ConnectorSession session)
        {
            return "admin".equals(session.getUser());
        }
    }

    @ScalarFunction("is_answer_to_universe")
    public static final class InstanceFactoryFunction
    {
        private final long precomputed;

        public InstanceFactoryFunction()
        {
            this.precomputed = Long.parseLong("42");
        }

        @SqlType(StandardTypes.BOOLEAN)
        public boolean isAnswerToUniverse(@SqlType(StandardTypes.INTEGER) long value)
        {
            return precomputed == value;
        }
    }

    @ScalarFunction(value = "every_other_call", deterministic = false)
    public static final class EveryOtherCallFunction
    {
        private boolean selected;

        @SqlType(StandardTypes.BOOLEAN)
        public boolean everyOtherCall(@SqlType(StandardTypes.INTEGER) long value)
        {
            selected = !selected;
            return selected;
        }
    }

    @ScalarFunction("fail_on_sentinel")
    public static final class FailOnSentinelFunction
    {
        static final int SENTINEL = Integer.MIN_VALUE;

        private FailOnSentinelFunction() {}

        @SqlType(StandardTypes.BOOLEAN)
        public static boolean failOnSentinel(@SqlType(StandardTypes.INTEGER) long left, @SqlType(StandardTypes.INTEGER) long right)
        {
            if (left == SENTINEL || right == SENTINEL) {
                throw new IllegalStateException("Function invoked on a null position");
            }
            return left < right;
        }
    }

    @ScalarFunction("block_position_less_than")
    public static final class BlockPositionLessThanFunction
    {
        private BlockPositionLessThanFunction() {}

        @SqlType(StandardTypes.BOOLEAN)
        public static boolean lessThan(@BlockPosition @SqlType(StandardTypes.INTEGER) ValueBlock block, @BlockIndex int position, @SqlType(StandardTypes.INTEGER) long right)
        {
            return INTEGER.getInt(block, position) < right;
        }
    }

    public static final class AllPositiveFunction
            extends SqlScalarFunction
    {
        private static final MethodHandle METHOD_HANDLE = methodHandle(AllPositiveFunction.class, "allPositive", long[].class);
        private static final MethodHandle NULLABLE_METHOD_HANDLE = methodHandle(AllPositiveFunction.class, "allPositive", Long[].class);

        private final boolean nullableArguments;

        public AllPositiveFunction(String name, boolean nullableArguments)
        {
            super(FunctionMetadata.scalarBuilder(name)
                    .signature(Signature.builder()
                            .returnType(BOOLEAN)
                            .argumentType(INTEGER)
                            .variableArity()
                            .build())
                    .argumentNullability(nullableArguments)
                    .description("Returns whether all non-null arguments are positive")
                    .build());
            this.nullableArguments = nullableArguments;
        }

        @Override
        public SpecializedSqlScalarFunction specialize(BoundSignature boundSignature, FunctionDependencies functionDependencies)
        {
            int arity = boundSignature.getArity();
            if (nullableArguments) {
                return new ChoicesSpecializedSqlScalarFunction(
                        boundSignature,
                        FAIL_ON_NULL,
                        nCopies(arity, BOXED_NULLABLE),
                        NULLABLE_METHOD_HANDLE.asCollector(Long[].class, arity));
            }
            return new ChoicesSpecializedSqlScalarFunction(
                    boundSignature,
                    FAIL_ON_NULL,
                    nCopies(arity, NEVER_NULL),
                    METHOD_HANDLE.asCollector(long[].class, arity));
        }

        public static boolean allPositive(long[] values)
        {
            for (long value : values) {
                if (value <= 0) {
                    return false;
                }
            }
            return true;
        }

        public static boolean allPositive(Long[] values)
        {
            for (Long value : values) {
                if (value != null && value <= 0) {
                    return false;
                }
            }
            return true;
        }
    }
}
