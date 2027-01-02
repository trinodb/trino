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
import io.airlift.classfile.FieldDefinition;
import io.airlift.classfile.MethodDefinition;
import io.airlift.classfile.Parameter;
import io.airlift.classfile.StandardClassDefiner;
import io.airlift.json.JsonCodec;
import io.airlift.slice.Slice;
import io.trino.json.JsonItems;
import io.trino.metadata.InternalFunctionBundle;
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.SqlScalarFunction;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.TestingSourcePage;
import io.trino.operator.project.CoalescePageProjection;
import io.trino.operator.project.ColumnarScalarFunctionPageProjection;
import io.trino.operator.project.ConstantPageProjection;
import io.trino.operator.project.GeneratedPageProjection;
import io.trino.operator.project.InputPageProjection;
import io.trino.operator.project.IsNullPageProjection;
import io.trino.operator.project.PageFilter;
import io.trino.operator.project.PageProjection;
import io.trino.operator.project.RowConstructorPageProjection;
import io.trino.operator.project.RowFieldPageProjection;
import io.trino.operator.project.SelectedPositions;
import io.trino.operator.scalar.ChoicesSpecializedSqlScalarFunction;
import io.trino.operator.scalar.JsonPath;
import io.trino.operator.scalar.SpecializedSqlScalarFunction;
import io.trino.spi.Page;
import io.trino.spi.Plugin;
import io.trino.spi.block.ArrayBlockBuilder;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.MapBlockBuilder;
import io.trino.spi.block.RowBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.block.VariableWidthBlockBuilder;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.function.BoundSignature;
import io.trino.spi.function.FunctionDependencies;
import io.trino.spi.function.FunctionMetadata;
import io.trino.spi.function.InvocationConvention.InvocationArgumentConvention;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.Signature;
import io.trino.spi.function.SqlNullable;
import io.trino.spi.function.SqlType;
import io.trino.spi.type.AbstractVariableWidthType;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.FunctionType;
import io.trino.spi.type.Int128;
import io.trino.spi.type.LongTimestamp;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeDescriptor;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.PlannerContext;
import io.trino.sql.gen.ColumnarProjectionAssertions.Input;
import io.trino.sql.gen.TaggedValueType.TaggedValue;
import io.trino.sql.gen.lambda.UnaryFunctionInterface;
import io.trino.sql.ir.Array;
import io.trino.sql.ir.Bind;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Case;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Coalesce;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.FieldReference;
import io.trino.sql.ir.In;
import io.trino.sql.ir.IsNull;
import io.trino.sql.ir.Lambda;
import io.trino.sql.ir.Let;
import io.trino.sql.ir.Logical;
import io.trino.sql.ir.Match;
import io.trino.sql.ir.MatchClause;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.Row;
import io.trino.sql.ir.WhenClause;
import io.trino.sql.planner.Symbol;
import io.trino.testing.TestingConnectorSession;
import io.trino.transaction.TransactionManager;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.Test;

import java.lang.invoke.MethodHandle;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntPredicate;
import java.util.function.Supplier;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.classfile.Parameter.arg;
import static io.airlift.slice.Slices.allocate;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.block.BlockAssertions.assertBlockEquals;
import static io.trino.block.BlockAssertions.createArrayBigintBlock;
import static io.trino.block.BlockAssertions.createBooleansBlock;
import static io.trino.block.BlockAssertions.createDoublesBlock;
import static io.trino.block.BlockAssertions.createIntsBlock;
import static io.trino.block.BlockAssertions.createLongSequenceBlock;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.block.BlockAssertions.createRepeatedValuesBlock;
import static io.trino.block.BlockAssertions.createStringArraysBlock;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.operator.scalar.ApplyFunction.APPLY_FUNCTION;
import static io.trino.operator.scalar.ArrayTransformFunction.ARRAY_TRANSFORM_NAME;
import static io.trino.operator.scalar.JoniRegexpCasts.joniRegexp;
import static io.trino.operator.scalar.StringFunctions.castVarcharToCodePoints;
import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.StandardErrorCode.NUMERIC_VALUE_OUT_OF_RANGE;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.BOXED_NULLABLE;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.FUNCTION;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.NEVER_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.function.OperatorType.ADD;
import static io.trino.spi.function.OperatorType.DIVIDE;
import static io.trino.spi.function.OperatorType.MODULO;
import static io.trino.spi.function.OperatorType.SUBSCRIPT;
import static io.trino.spi.function.OperatorType.SUBTRACT;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TimestampType.createTimestampType;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VarcharType.createVarcharType;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.gen.ColumnarProjectionAssertions.dictionaryOverRegion;
import static io.trino.sql.gen.ColumnarProjectionAssertions.longBlock;
import static io.trino.sql.gen.ColumnarProjectionAssertions.region;
import static io.trino.sql.gen.ExpressionBytecodeCompiler.MEGAMORPHIC_FIELD_COUNT;
import static io.trino.sql.gen.PageFunctionCompiler.INTERRUPT_CHECK_INTERVAL;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN;
import static io.trino.sql.ir.ComparisonOperator.IDENTICAL;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN;
import static io.trino.sql.ir.IrExpressions.call;
import static io.trino.sql.ir.IrExpressions.cast;
import static io.trino.sql.ir.IrExpressions.constantNull;
import static io.trino.sql.ir.Logical.Operator.AND;
import static io.trino.sql.ir.Logical.Operator.OR;
import static io.trino.sql.ir.TestingIr.comparison;
import static io.trino.sql.planner.TestingPlannerContext.plannerContextBuilder;
import static io.trino.testing.TestingConnectorSession.SESSION;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static io.trino.transaction.InMemoryTransactionManager.createTestTransactionManager;
import static io.trino.type.CharVarcharCoercion.SQL_STANDARD;
import static io.trino.type.CodePointsType.CODE_POINTS;
import static io.trino.type.JoniRegexpType.JONI_REGEXP;
import static io.trino.type.JsonPathType.JSON_PATH;
import static io.trino.type.JsonType.JSON;
import static io.trino.type.UnknownType.UNKNOWN;
import static io.trino.util.CompilerUtils.makeClassDesc;
import static io.trino.util.Reflection.constructorMethodHandle;
import static io.trino.util.Reflection.field;
import static io.trino.util.Reflection.methodHandle;
import static io.trino.util.StructuralTestUtil.arrayBlockOf;
import static java.lang.Float.floatToRawIntBits;
import static java.lang.invoke.MethodHandles.dropArguments;
import static java.lang.invoke.MethodHandles.insertArguments;
import static java.lang.reflect.AccessFlag.FINAL;
import static java.lang.reflect.AccessFlag.PUBLIC;
import static java.lang.reflect.AccessFlag.STATIC;
import static java.util.Collections.nCopies;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestPageFunctionCompiler
{
    private static final long THROWING_TERM = -1;
    private static final ThreadLocal<List<Long>> LOGICAL_CALLS = ThreadLocal.withInitial(ArrayList::new);
    private static final TypeOperators TYPE_OPERATORS = new TypeOperators();
    private static final TestingFunctionResolution FUNCTION_RESOLUTION = new TestingFunctionResolution(InternalFunctionBundle.builder()
            .function(APPLY_FUNCTION)
            .function(new WideSumFunction())
            .function(new RecordingLambdaFunction())
            .scalar(TrackingBooleanFunction.class)
            .build());
    private static final ColumnarProjectionAssertions COLUMNAR = new ColumnarProjectionAssertions(FUNCTION_RESOLUTION);
    private static final Map<Symbol, Integer> LAYOUT = ImmutableMap.of(new Symbol(BIGINT, "$col_0"), 2);
    private static final Map<Symbol, Integer> CHANNEL_ZERO_LAYOUT = ImmutableMap.of(new Symbol(BIGINT, "$col_0"), 0);
    private static final Call ADD_10_EXPRESSION = call(
            FUNCTION_RESOLUTION.resolveOperator(ADD, ImmutableList.of(BIGINT, BIGINT)),
            new Reference(BIGINT, "$col_0"),
            new Constant(BIGINT, 10L));

    @Test
    public void testColumnarMapProjection()
    {
        MapType mapType = new MapType(BIGINT, BIGINT, TYPE_OPERATORS);
        ArrayType arrayType = new ArrayType(BIGINT);
        ResolvedFunction mapKeys = FUNCTION_RESOLUTION.resolveFunction("map_keys", fromTypes(mapType));
        PageProjection projection = FUNCTION_RESOLUTION.getPageFunctionCompiler()
                .compileProjection(
                        call(mapKeys, new Reference(mapType, "map")),
                        ImmutableMap.of(new Symbol(mapType, "map"), 0),
                        SQL_STANDARD,
                        Optional.empty())
                .get();

        assertThat(projection).isInstanceOf(ColumnarScalarFunctionPageProjection.class);

        PageProjection nestedProjection = FUNCTION_RESOLUTION.getPageFunctionCompiler()
                .compileProjection(
                        call(mapKeys, call(FUNCTION_RESOLUTION.getCoercion(mapType, mapType), new Reference(mapType, "map"))),
                        ImmutableMap.of(new Symbol(mapType, "map"), 0),
                        SQL_STANDARD,
                        Optional.empty())
                .get();
        assertThat(nestedProjection).isInstanceOf(GeneratedPageProjection.class);

        MapBlockBuilder builder = mapType.createBlockBuilder(null, 4);
        builder.buildEntry((keyBuilder, valueBuilder) -> {
            BIGINT.writeLong(keyBuilder, 11);
            BIGINT.writeLong(valueBuilder, 101);
            BIGINT.writeLong(keyBuilder, 12);
            BIGINT.writeLong(valueBuilder, 102);
        });
        builder.appendNull();
        builder.buildEntry((_, _) -> {});
        builder.buildEntry((keyBuilder, valueBuilder) -> {
            BIGINT.writeLong(keyBuilder, 41);
            BIGINT.writeLong(valueBuilder, 401);
        });
        Page page = new Page(builder.build());

        Block result = project(projection, page, SelectedPositions.positionsRange(0, 4));
        assertThat(arrayType.getObjectValue(result, 0)).isEqualTo(ImmutableList.of(11L, 12L));
        assertThat(result.isNull(1)).isTrue();
        assertThat(arrayType.getObjectValue(result, 2)).isEqualTo(ImmutableList.of());
        assertThat(arrayType.getObjectValue(result, 3)).isEqualTo(ImmutableList.of(41L));

        result = project(projection, page, SelectedPositions.positionsList(new int[] {3, 0}, 0, 2));
        assertThat(arrayType.getObjectValue(result, 0)).isEqualTo(ImmutableList.of(41L));
        assertThat(arrayType.getObjectValue(result, 1)).isEqualTo(ImmutableList.of(11L, 12L));
    }

    @Test
    public void testColumnarRowProjections()
    {
        RowType inputRowType = RowType.anonymous(ImmutableList.of(BIGINT));
        BlockBuilder fieldBuilder = BIGINT.createFixedSizeBlockBuilder(3);
        BIGINT.writeLong(fieldBuilder, 11);
        fieldBuilder.appendNull();
        BIGINT.writeLong(fieldBuilder, 31);
        Block rowBlock = RowBlock.fromNotNullSuppressedFieldBlocks(3, Optional.of(new long[] {0b101}), new Block[] {fieldBuilder.build()});

        FieldReference fieldReference = new FieldReference(new Reference(inputRowType, "row"), 0);
        PageProjection fieldProjection = FUNCTION_RESOLUTION.getPageFunctionCompiler()
                .compileProjection(fieldReference, ImmutableMap.of(new Symbol(inputRowType, "row"), 0), SQL_STANDARD, Optional.empty())
                .get();
        assertThat(fieldProjection).isInstanceOf(RowFieldPageProjection.class);

        Block fieldResult = project(fieldProjection, new Page(rowBlock), SelectedPositions.positionsRange(0, 3));
        assertThat(BIGINT.getLong(fieldResult, 0)).isEqualTo(11);
        assertThat(fieldResult.isNull(1)).isTrue();
        assertThat(BIGINT.getLong(fieldResult, 2)).isEqualTo(31);

        fieldResult = project(fieldProjection, new Page(rowBlock), SelectedPositions.positionsList(new int[] {2, 0}, 0, 2));
        assertThat(fieldResult).isInstanceOf(DictionaryBlock.class);
        assertThat(BIGINT.getLong(fieldResult, 0)).isEqualTo(31);
        assertThat(BIGINT.getLong(fieldResult, 1)).isEqualTo(11);

        Row row = new Row(ImmutableList.of(new Reference(BIGINT, "value"), new Constant(BIGINT, 7L)));
        PageProjection rowProjection = FUNCTION_RESOLUTION.getPageFunctionCompiler()
                .compileProjection(row, ImmutableMap.of(new Symbol(BIGINT, "value"), 0), SQL_STANDARD, Optional.empty())
                .get();
        assertThat(rowProjection).isInstanceOf(RowConstructorPageProjection.class);

        Block rowResult = project(rowProjection, createLongBlockPage(10, 20, 30), SelectedPositions.positionsList(new int[] {2, 0}, 0, 2));
        assertThat(row.type().getObjectValue(rowResult, 0)).isEqualTo(ImmutableList.of(30L, 7L));
        assertThat(row.type().getObjectValue(rowResult, 1)).isEqualTo(ImmutableList.of(10L, 7L));
    }

    @Test
    public void testColumnarCoalesceProjection()
    {
        Block a = createLongsBlock(null, 1L, null, 3L, null, null, 6L, 7L);
        Block b = createLongsBlock(10L, 20L, null, null, 40L, null, 60L, 70L);
        Block nonNull = createLongsBlock(100L, 200L, 300L, 400L, 500L, 600L, 700L, 800L);
        Block allNull = createLongsBlock(null, null, null, null, null, null, null, null);

        Coalesce twoArgs = new Coalesce(new Reference(BIGINT, "a"), new Constant(BIGINT, -1L));
        PageProjection twoArgsProjection = FUNCTION_RESOLUTION.getPageFunctionCompiler()
                .compileProjection(twoArgs, ImmutableMap.of(new Symbol(BIGINT, "a"), 0), SQL_STANDARD, Optional.empty())
                .get();
        assertThat(twoArgsProjection).isInstanceOf(CoalescePageProjection.class);

        // Zero-copy fast path returns the input block directly when the first input has no nulls
        assertThat(project(twoArgsProjection, new Page(nonNull), SelectedPositions.positionsRange(0, nonNull.getPositionCount())))
                .isSameAs(nonNull);

        // Mixed nulls with constant fallback
        COLUMNAR.assertEquivalent(twoArgs, new Input("a", BIGINT, a));
        // First input has no nulls
        COLUMNAR.assertEquivalent(twoArgs, new Input("a", BIGINT, nonNull));
        // All-null first input falls through to the constant
        COLUMNAR.assertEquivalent(twoArgs, new Input("a", BIGINT, allNull));

        // Leading null constant is skipped
        COLUMNAR.assertEquivalent(
                new Coalesce(new Constant(BIGINT, null), new Reference(BIGINT, "a"), new Reference(BIGINT, "b")),
                new Input("a", BIGINT, a),
                new Input("b", BIGINT, b));
        // Trailing constant fills rows null in both inputs
        COLUMNAR.assertEquivalent(
                new Coalesce(new Reference(BIGINT, "a"), new Reference(BIGINT, "b"), new Constant(BIGINT, 999L)),
                new Input("a", BIGINT, a),
                new Input("b", BIGINT, b));

        // Later operand with no nulls
        COLUMNAR.assertEquivalent(
                new Coalesce(new Reference(BIGINT, "a"), new Reference(BIGINT, "nonNull")),
                new Input("a", BIGINT, a),
                new Input("nonNull", BIGINT, nonNull));
        // Later operand wrapped in a dictionary
        Block dictionaryB = DictionaryBlock.create(8, b, new int[] {7, 6, 5, 4, 3, 2, 1, 0});
        COLUMNAR.assertEquivalent(
                new Coalesce(new Reference(BIGINT, "a"), new Reference(BIGINT, "b")),
                new Input("a", BIGINT, a),
                new Input("b", BIGINT, dictionaryB));
        // First input is returned without a copy when every later operand is a null RLE
        Block nullRun = RunLengthEncodedBlock.create(BIGINT.createNullBlock(), 8);
        Coalesce onlyNullRun = new Coalesce(new Reference(BIGINT, "a"), new Reference(BIGINT, "nullRun"));
        PageProjection onlyNullRunProjection = FUNCTION_RESOLUTION.getPageFunctionCompiler()
                .compileProjection(onlyNullRun, ImmutableMap.of(new Symbol(BIGINT, "a"), 0, new Symbol(BIGINT, "nullRun"), 1), SQL_STANDARD, Optional.empty())
                .get();
        assertThat(project(onlyNullRunProjection, new Page(a, nullRun), SelectedPositions.positionsRange(0, a.getPositionCount())))
                .isSameAs(a);
        COLUMNAR.assertEquivalent(onlyNullRun, new Input("a", BIGINT, a), new Input("nullRun", BIGINT, nullRun));
        // Null RLE operand after the first or a later operand is skipped
        COLUMNAR.assertEquivalent(
                new Coalesce(new Reference(BIGINT, "a"), new Reference(BIGINT, "nullRun"), new Reference(BIGINT, "b"), new Reference(BIGINT, "nullRun"), new Reference(BIGINT, "nonNull")),
                new Input("a", BIGINT, a),
                new Input("nullRun", BIGINT, nullRun),
                new Input("b", BIGINT, b),
                new Input("nonNull", BIGINT, nonNull));

        // Variable-width strings, which are not merged in raw arrays, with a null constant between the operands
        Block s1 = createStringsBlock("first", null, "third", null, null, "sixth");
        Block s2 = createStringsBlock("x", "second", null, null, "fifth", "y");
        COLUMNAR.assertEquivalent(
                new Coalesce(new Reference(VARCHAR, "s1"), new Reference(VARCHAR, "s2"), new Constant(VARCHAR, null), new Constant(VARCHAR, utf8Slice("fallback"))),
                new Input("s1", VARCHAR, s1),
                new Input("s2", VARCHAR, s2));
        // First input is returned without a copy when no later operand fills a row
        Block nullStrings = createStringsBlock(null, null, null, null, null, null);
        Coalesce nothingFilled = new Coalesce(new Reference(VARCHAR, "s1"), new Reference(VARCHAR, "nullStrings"), new Constant(VARCHAR, null));
        PageProjection nothingFilledProjection = FUNCTION_RESOLUTION.getPageFunctionCompiler()
                .compileProjection(nothingFilled, ImmutableMap.of(new Symbol(VARCHAR, "s1"), 0, new Symbol(VARCHAR, "nullStrings"), 1), SQL_STANDARD, Optional.empty())
                .get();
        assertThat(project(nothingFilledProjection, new Page(s1, nullStrings), SelectedPositions.positionsRange(0, s1.getPositionCount())))
                .isSameAs(s1);
        COLUMNAR.assertEquivalent(nothingFilled, new Input("s1", VARCHAR, s1), new Input("nullStrings", VARCHAR, nullStrings));

        // Trailing operands are not loaded when earlier operands cover every selected row, for a type merged in raw arrays and one that is not
        assertCoalesceLoadsTrailingOperandIfNeeded(BIGINT, createLongsBlock(1L, 2L, 3L, 4L, null));
        assertCoalesceLoadsTrailingOperandIfNeeded(BOOLEAN, createBooleansBlock(true, false, false, true, null));
    }

    private static void assertCoalesceLoadsTrailingOperandIfNeeded(Type type, Block values)
    {
        PageProjection projection = FUNCTION_RESOLUTION.getPageFunctionCompiler()
                .compileProjection(
                        new Coalesce(new Reference(type, "a"), new Reference(type, "b"), new Reference(type, "c"), new Reference(type, "d")),
                        ImmutableMap.of(
                                new Symbol(type, "a"), 0,
                                new Symbol(type, "b"), 1,
                                new Symbol(type, "c"), 2,
                                new Symbol(type, "d"), 3),
                        SQL_STANDARD,
                        Optional.empty())
                .get();

        // Positions in the values for each operand, where position 4 is null and the result is always {0, 1, 2, 3}
        int[] notNeeded = {1, 0, 3, 2};
        int[][][] operandPositions = {
                {{0, 4, 4, 4}, {4, 1, 2, 3}, notNeeded, notNeeded},
                {{0, 4, 4, 4}, {4, 1, 4, 4}, {4, 4, 2, 3}, notNeeded},
                {{0, 4, 4, 4}, {4, 4, 4, 4}, {4, 1, 4, 4}, {4, 4, 2, 3}},
        };
        for (int[][] positions : operandPositions) {
            TestingSourcePage page = new TestingSourcePage(4, Arrays.stream(positions)
                    .map(operand -> values.copyPositions(operand, 0, 4))
                    .toArray(Block[]::new));
            Block result = projection.project(SESSION, projection.getInputChannels().getInputChannels(page), SelectedPositions.positionsRange(0, 4));
            assertBlockEquals(type, result, values.getRegion(0, 4));
            assertThat(result.mayHaveNull()).isFalse();
            for (int channel = 0; channel < positions.length; channel++) {
                assertThat(page.wasLoaded(channel)).isEqualTo(positions[channel] != notNeeded);
            }
        }
    }

    @Test
    public void testColumnarCoalesceRawValues()
    {
        // One type for each block that is merged in raw arrays, and BOOLEAN, which is not
        for (Type type : ImmutableList.of(TINYINT, SMALLINT, INTEGER, BIGINT, createDecimalType(38, 2), createTimestampType(12), BOOLEAN)) {
            Block first = createSequenceWithNulls(type, 1000, position -> position % 3 != 1);
            Block second = createSequenceWithNulls(type, 2000, position -> position % 5 == 2);
            Block third = createSequenceWithNulls(type, 3000, position -> position % 7 < 4);
            int positionCount = first.getPositionCount();

            List<Block> encodedSecond = ImmutableList.of(
                    region(type, second),
                    dictionaryOverRegion(type, second),
                    RunLengthEncodedBlock.create(second.getRegion(1, 1), positionCount),
                    region(type, createSequenceWithNulls(type, 4000, _ -> false)));
            for (Block encoded : encodedSecond) {
                COLUMNAR.assertEquivalent(
                        new Coalesce(new Reference(type, "a"), new Reference(type, "b"), new Reference(type, "c")),
                        new Input("a", type, region(type, first)),
                        new Input("b", type, encoded),
                        new Input("c", type, third));
            }
            Object fallback = 7L;
            if (type.getJavaType() == Int128.class) {
                fallback = Int128.valueOf(3, 7);
            }
            else if (type.getJavaType() == LongTimestamp.class) {
                fallback = new LongTimestamp((3L << 32) | 5, 7);
            }
            else if (type.getJavaType() == boolean.class) {
                fallback = true;
            }
            // First operand is a dictionary with an ids offset
            COLUMNAR.assertEquivalent(
                    new Coalesce(new Reference(type, "a"), new Reference(type, "b"), new Constant(type, fallback)),
                    new Input("a", type, dictionaryOverRegion(type, first)),
                    new Input("b", type, second));
        }
    }

    private static Block createSequenceWithNulls(Type type, int start, IntPredicate isNull)
    {
        // More positions than one word of a validity bitmap, and a region that starts in the middle has other nulls
        int positionCount = 152;
        BlockBuilder builder = type.createBlockBuilder(null, positionCount);
        for (int position = 0; position < positionCount; position++) {
            if (isNull.test(position)) {
                builder.appendNull();
            }
            else if (type.getJavaType() == Int128.class) {
                type.writeObject(builder, Int128.valueOf(position, start + position));
            }
            else if (type.getJavaType() == LongTimestamp.class) {
                // Sets all three ints of the value, to different values
                type.writeObject(builder, new LongTimestamp(((long) position << 32) | (start + position), start - position));
            }
            else if (type.getJavaType() == boolean.class) {
                // Differs between any two starts in many positions
                type.writeBoolean(builder, Integer.bitCount(start + position) % 2 == 0);
            }
            else if (type.equals(TINYINT)) {
                type.writeLong(builder, (byte) (start + position));
            }
            else {
                type.writeLong(builder, start + position);
            }
        }
        return builder.build();
    }

    @Test
    public void testColumnarArrayProjections()
    {
        ArrayType arrayType = new ArrayType(BIGINT);
        ArrayType nestedArrayType = new ArrayType(arrayType);

        assertColumnarProjection(
                call(FUNCTION_RESOLUTION.resolveFunction("reverse", fromTypes(arrayType)), new Reference(arrayType, "array")),
                new Symbol(arrayType, "array"));
        assertColumnarProjection(
                call(FUNCTION_RESOLUTION.resolveFunction("trim_array", fromTypes(arrayType, BIGINT)), new Reference(arrayType, "array"), new Constant(BIGINT, 1L)),
                new Symbol(arrayType, "array"));
        assertColumnarProjection(
                call(FUNCTION_RESOLUTION.resolveFunction("slice", fromTypes(arrayType, BIGINT, BIGINT)), new Reference(arrayType, "array"), new Constant(BIGINT, 1L), new Constant(BIGINT, 2L)),
                new Symbol(arrayType, "array"));
        assertColumnarProjection(
                call(FUNCTION_RESOLUTION.resolveFunction("flatten", fromTypes(nestedArrayType)), new Reference(nestedArrayType, "array")),
                new Symbol(nestedArrayType, "array"));
    }

    private static void assertColumnarProjection(Expression expression, Symbol input)
    {
        PageProjection projection = FUNCTION_RESOLUTION.getPageFunctionCompiler()
                .compileProjection(expression, ImmutableMap.of(input, 0), SQL_STANDARD, Optional.empty())
                .get();
        assertThat(projection).isInstanceOf(ColumnarScalarFunctionPageProjection.class);
    }

    @Test
    public void testColumnarIsNullProjection()
    {
        PageFunctionCompiler compiler = FUNCTION_RESOLUTION.getPageFunctionCompiler();
        IsNull isNull = new IsNull(new Reference(BIGINT, "a"));
        PageProjection projection = compiler.compileProjection(isNull, ImmutableMap.of(new Symbol(BIGINT, "a"), 0), SQL_STANDARD, Optional.empty()).get();
        assertThat(projection).isInstanceOf(IsNullPageProjection.class);

        // Constant inputs compile to ConstantPageProjection
        PageProjection nullConstantProjection = compiler.compileProjection(
                        new IsNull(constantNull(BIGINT)),
                        ImmutableMap.of(),
                        SQL_STANDARD,
                        Optional.empty())
                .get();
        assertThat(nullConstantProjection).isInstanceOf(ConstantPageProjection.class);
        assertBlockEquals(
                BOOLEAN,
                project(nullConstantProjection, new Page(3), SelectedPositions.positionsRange(0, 3)),
                createBooleansBlock(true, true, true));

        PageProjection nonNullConstantProjection = compiler.compileProjection(
                        new IsNull(new Constant(BIGINT, 1L)),
                        ImmutableMap.of(),
                        SQL_STANDARD,
                        Optional.empty())
                .get();
        assertThat(nonNullConstantProjection).isInstanceOf(ConstantPageProjection.class);
        assertBlockEquals(
                BOOLEAN,
                project(nonNullConstantProjection, new Page(3), SelectedPositions.positionsRange(0, 3)),
                createBooleansBlock(false, false, false));

        // Mixed nulls (covers >64 positions to exercise multiple bitmap words) and a region with a non-zero bitmap offset
        Block mixed = longBlock(150, position -> position % 3 == 0 || position == 64 || position == 127, position -> position * 10L);
        Block nonNull = longBlock(100, position -> position);
        Block allNull = createLongsBlock(new Long[100]);

        COLUMNAR.assertEquivalent(isNull, new Input("a", BIGINT, mixed));
        COLUMNAR.assertEquivalent(isNull, new Input("a", BIGINT, region(BIGINT, mixed)));
        COLUMNAR.assertEquivalent(isNull, new Input("a", BIGINT, nonNull));
        COLUMNAR.assertEquivalent(isNull, new Input("a", BIGINT, allNull));

        // Low-cardinality dictionary over nullable values
        Block dictionaryValues = createStringsBlock("a", null, "b", null);
        int[] ids = new int[100];
        for (int i = 0; i < ids.length; i++) {
            ids[i] = i % dictionaryValues.getPositionCount();
        }
        COLUMNAR.assertEquivalent(
                new IsNull(new Reference(VARCHAR, "s")),
                new Input("s", VARCHAR, DictionaryBlock.create(ids.length, dictionaryValues, ids)));

        // Direct evaluation over wrapped blocks (without DictionaryAwarePageProjection)
        Block dictionaryBlock = DictionaryBlock.create(4, createLongsBlock(1L, null, 3L), new int[] {1, 0, 1, 2});
        assertBlockEquals(
                BOOLEAN,
                project(projection, new Page(dictionaryBlock), SelectedPositions.positionsRange(0, 4)),
                createBooleansBlock(true, false, true, false));
        assertBlockEquals(
                BOOLEAN,
                project(projection, new Page(dictionaryBlock), SelectedPositions.positionsList(new int[] {0, 2, 3}, 0, 3)),
                createBooleansBlock(true, true, false));
        Block rleNullBlock = RunLengthEncodedBlock.create(createLongsBlock((Long) null), 3);
        assertBlockEquals(
                BOOLEAN,
                project(projection, new Page(rleNullBlock), SelectedPositions.positionsRange(0, 3)),
                createBooleansBlock(true, true, true));
    }

    @Test
    public void testColumnarProjectionDisabled()
    {
        ArrayType arrayType = new ArrayType(BIGINT);
        RowType rowType = RowType.anonymous(ImmutableList.of(BIGINT));

        assertGeneratedProjectionWhenColumnarProjectionDisabled(
                call(FUNCTION_RESOLUTION.resolveFunction("reverse", fromTypes(arrayType)), new Reference(arrayType, "array")),
                new Symbol(arrayType, "array"));
        assertGeneratedProjectionWhenColumnarProjectionDisabled(
                new FieldReference(new Reference(rowType, "row"), 0),
                new Symbol(rowType, "row"));
        assertGeneratedProjectionWhenColumnarProjectionDisabled(
                new Row(ImmutableList.of(new Reference(BIGINT, "value"), new Constant(BIGINT, 7L))),
                new Symbol(BIGINT, "value"));
        assertGeneratedProjectionWhenColumnarProjectionDisabled(
                new IsNull(new Reference(BIGINT, "value")),
                new Symbol(BIGINT, "value"));
    }

    private static void assertGeneratedProjectionWhenColumnarProjectionDisabled(Expression expression, Symbol input)
    {
        PageFunctionCompiler compiler = FUNCTION_RESOLUTION.getPageFunctionCompiler();
        assertThat(compiler.compileProjection(expression, ImmutableMap.of(input, 0), SQL_STANDARD, Optional.empty(), true).get())
                .isNotInstanceOf(GeneratedPageProjection.class);
        assertThat(compiler.compileProjection(expression, ImmutableMap.of(input, 0), SQL_STANDARD, Optional.empty(), false).get())
                .isInstanceOf(GeneratedPageProjection.class);
    }

    @Test
    public void testColumnarArrayElementProjectionIsLimitedToNestedTypes()
    {
        ArrayType primitiveArrayType = new ArrayType(BIGINT);
        ResolvedFunction primitiveArrayFirst = FUNCTION_RESOLUTION.resolveFunction("array_first", fromTypes(primitiveArrayType));
        PageProjection primitiveProjection = FUNCTION_RESOLUTION.getPageFunctionCompiler()
                .compileProjection(
                        call(primitiveArrayFirst, new Reference(primitiveArrayType, "array")),
                        ImmutableMap.of(new Symbol(primitiveArrayType, "array"), 0),
                        SQL_STANDARD,
                        Optional.empty())
                .get();
        assertThat(primitiveProjection).isInstanceOf(GeneratedPageProjection.class);

        ArrayType nestedArrayType = new ArrayType(primitiveArrayType);
        ResolvedFunction nestedArrayFirst = FUNCTION_RESOLUTION.resolveFunction("array_first", fromTypes(nestedArrayType));
        PageProjection nestedProjection = FUNCTION_RESOLUTION.getPageFunctionCompiler()
                .compileProjection(
                        call(nestedArrayFirst, new Reference(nestedArrayType, "array")),
                        ImmutableMap.of(new Symbol(nestedArrayType, "array"), 0),
                        SQL_STANDARD,
                        Optional.empty())
                .get();
        assertThat(nestedProjection).isInstanceOf(ColumnarScalarFunctionPageProjection.class);

        ResolvedFunction nestedSubscript = FUNCTION_RESOLUTION.resolveOperator(SUBSCRIPT, ImmutableList.of(nestedArrayType, BIGINT));
        PageProjection subscriptProjection = FUNCTION_RESOLUTION.getPageFunctionCompiler()
                .compileProjection(
                        call(nestedSubscript, new Reference(nestedArrayType, "array"), new Constant(BIGINT, 1L)),
                        ImmutableMap.of(new Symbol(nestedArrayType, "array"), 0),
                        SQL_STANDARD,
                        Optional.empty())
                .get();
        assertThat(subscriptProjection).isInstanceOf(ColumnarScalarFunctionPageProjection.class);
    }

    @Test
    public void testFailureDoesNotCorruptFutureResults()
    {
        PageFunctionCompiler functionCompiler = FUNCTION_RESOLUTION.getPageFunctionCompiler();

        Supplier<PageProjection> projectionSupplier = functionCompiler.compileProjection(ADD_10_EXPRESSION, LAYOUT, SQL_STANDARD, Optional.empty());
        PageProjection projection = projectionSupplier.get();

        // process good page and verify we got the expected number of result rows
        Page goodPage = createPageWithDataAtChannel2(0, 1, 2, 3, 4, 5, 6, 7, 8, 9);
        Block goodResult = project(projection, goodPage, SelectedPositions.positionsRange(0, goodPage.getPositionCount()));
        assertThat(goodPage.getPositionCount()).isEqualTo(goodResult.getPositionCount());

        // addition will throw due to integer overflow
        Page badPage = createPageWithDataAtChannel2(0, 1, 2, 3, 4, Long.MAX_VALUE);
        assertTrinoExceptionThrownBy(() -> project(projection, badPage, SelectedPositions.positionsRange(0, 100)))
                .hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE);

        // running the good page should still work
        // if block builder in generated code was not reset properly, we could get junk results after the failure
        goodResult = project(projection, goodPage, SelectedPositions.positionsRange(0, goodPage.getPositionCount()));
        assertThat(goodPage.getPositionCount()).isEqualTo(goodResult.getPositionCount());
    }

    @Test
    public void testProjectionOverWrappedBlocks()
    {
        PageFunctionCompiler functionCompiler = FUNCTION_RESOLUTION.getPageFunctionCompiler();
        PageProjection add10 = functionCompiler.compileProjection(ADD_10_EXPRESSION, LAYOUT, SQL_STANDARD, Optional.empty()).get();
        PageProjection coalesce = functionCompiler.compileProjection(
                        new Coalesce(new Reference(BIGINT, "$col_0"), new Constant(BIGINT, 42L)),
                        LAYOUT,
                        SQL_STANDARD,
                        Optional.empty(),
                        false)
                .get();

        // dictionary block with nulls, read out of order and with repeats
        Block values = createLongsBlock(0L, 1L, null, 3L);
        Page dictionaryPage = createPageWithBlockAtChannel2(DictionaryBlock.create(5, values, new int[] {3, 2, 1, 3, 0}));
        assertBlockValues(project(add10, dictionaryPage, SelectedPositions.positionsRange(0, 5)), 13L, null, 11L, 13L, 10L);
        assertBlockValues(project(coalesce, dictionaryPage, SelectedPositions.positionsRange(0, 5)), 3L, 42L, 1L, 3L, 0L);

        Page rlePage = createPageWithBlockAtChannel2(RunLengthEncodedBlock.create(values.getRegion(0, 1), 3));
        assertBlockValues(project(add10, rlePage, SelectedPositions.positionsRange(0, 3)), 10L, 10L, 10L);
        assertBlockValues(project(coalesce, rlePage, SelectedPositions.positionsRange(0, 3)), 0L, 0L, 0L);

        Page nullRlePage = createPageWithBlockAtChannel2(RunLengthEncodedBlock.create(values.getRegion(2, 1), 3));
        assertBlockValues(project(add10, nullRlePage, SelectedPositions.positionsRange(0, 3)), null, null, null);
        assertBlockValues(project(coalesce, nullRlePage, SelectedPositions.positionsRange(0, 3)), 42L, 42L, 42L);
    }

    @Test
    public void testProjectionWithPrivateJavaType()
    {
        HiddenFunctions hiddenFunctions = createHiddenFunctions();
        Type hiddenType = hiddenFunctions.type();
        TestingFunctionResolution functionResolution = createFunctionResolution(
                hiddenType,
                new HiddenFunction("test_hidden_constructor", hiddenType, hiddenFunctions.constructor(), ImmutableList.of()),
                new HiddenFunction("test_hidden_identity", hiddenType, hiddenFunctions.identity(), ImmutableList.of(hiddenType)));

        ResolvedFunction constructor = functionResolution.resolveFunction("test_hidden_constructor", fromTypes());
        ResolvedFunction identity = functionResolution.resolveFunction("test_hidden_identity", fromTypes(hiddenType));
        PageProjection projection = functionResolution.getPageFunctionCompiler()
                .compileProjection(call(identity, call(constructor)), ImmutableMap.of(), SQL_STANDARD, Optional.empty())
                .get();

        Page page = createLongBlockPage(0, 1);
        Block result = project(projection, page, SelectedPositions.positionsRange(0, page.getPositionCount()));
        assertThat(result.getPositionCount()).isEqualTo(page.getPositionCount());
        assertThat(hiddenType.getObjectValue(result, 0)).isEqualTo(42);
        assertThat(hiddenType.getObjectValue(result, 1)).isEqualTo(42);
    }

    @Test
    public void testTransformWithPrivateJavaType()
    {
        HiddenFunctions hiddenFunctions = createHiddenFunctions();
        Type hiddenType = hiddenFunctions.type();
        ArrayType inputArrayType = new ArrayType(BIGINT);
        ArrayType outputArrayType = new ArrayType(hiddenType);
        TestingFunctionResolution functionResolution = createFunctionResolution(
                hiddenType,
                new HiddenFunction("test_hidden_constructor", hiddenType, hiddenFunctions.constructor(), ImmutableList.of()));

        ResolvedFunction constructor = functionResolution.resolveFunction("test_hidden_constructor", fromTypes());
        ResolvedFunction transform = functionResolution.resolveFunction(ARRAY_TRANSFORM_NAME, fromTypes(inputArrayType, new FunctionType(ImmutableList.of(BIGINT), hiddenType)));
        PageProjection projection = functionResolution.getPageFunctionCompiler()
                .compileProjection(
                        call(transform,
                                new Reference(inputArrayType, "$col_0"),
                                new Lambda(ImmutableList.of(new Symbol(BIGINT, "x")), call(constructor))),
                        ImmutableMap.of(new Symbol(inputArrayType, "$col_0"), 0),
                        SQL_STANDARD,
                        Optional.empty())
                .get();

        Page page = createSingleArrayPage(inputArrayType, 1);
        Block result = project(projection, page, SelectedPositions.positionsRange(0, page.getPositionCount()));
        assertThat(outputArrayType.getObjectValue(result, 0)).isEqualTo(ImmutableList.of(42));
    }

    @Test
    public void testTransformValuesWithPrivateJavaType()
    {
        HiddenFunctions hiddenFunctions = createHiddenFunctions();
        Type hiddenType = hiddenFunctions.type();
        MapType inputMapType = new MapType(BIGINT, BIGINT, TYPE_OPERATORS);
        MapType outputMapType = new MapType(BIGINT, hiddenType, TYPE_OPERATORS);
        TestingFunctionResolution functionResolution = createFunctionResolution(
                hiddenType,
                new HiddenFunction("test_hidden_constructor", hiddenType, hiddenFunctions.constructor(), ImmutableList.of()));

        ResolvedFunction constructor = functionResolution.resolveFunction("test_hidden_constructor", fromTypes());
        ResolvedFunction transformValues = functionResolution.resolveFunction("transform_values", fromTypes(inputMapType, new FunctionType(ImmutableList.of(BIGINT, BIGINT), hiddenType)));
        PageProjection projection = functionResolution.getPageFunctionCompiler()
                .compileProjection(
                        call(transformValues,
                                new Reference(inputMapType, "$col_0"),
                                new Lambda(ImmutableList.of(new Symbol(BIGINT, "k"), new Symbol(BIGINT, "v")), call(constructor))),
                        ImmutableMap.of(new Symbol(inputMapType, "$col_0"), 0),
                        SQL_STANDARD,
                        Optional.empty())
                .get();

        Page page = createSingleLongMapPage(inputMapType, 1, 11);
        Block result = project(projection, page, SelectedPositions.positionsRange(0, page.getPositionCount()));
        assertThat(outputMapType.getObjectValue(result, 0)).isEqualTo(ImmutableMap.of(1L, 42));
    }

    @Test
    public void testTransformKeysWithPrivateJavaType()
    {
        HiddenFunctions hiddenFunctions = createHiddenFunctions();
        Type hiddenType = hiddenFunctions.type();
        MapType mapType = new MapType(BIGINT, hiddenType, TYPE_OPERATORS);
        TestingFunctionResolution functionResolution = createFunctionResolution(hiddenType);

        ResolvedFunction transformKeys = functionResolution.resolveFunction("transform_keys", fromTypes(mapType, new FunctionType(ImmutableList.of(BIGINT, hiddenType), BIGINT)));
        PageProjection projection = functionResolution.getPageFunctionCompiler()
                .compileProjection(
                        call(transformKeys,
                                new Reference(mapType, "$col_0"),
                                new Lambda(ImmutableList.of(new Symbol(BIGINT, "k"), new Symbol(hiddenType, "v")), new Reference(BIGINT, "k"))),
                        ImmutableMap.of(new Symbol(mapType, "$col_0"), 0),
                        SQL_STANDARD,
                        Optional.empty())
                .get();

        Page page = createSingleHiddenValueMapPage(mapType, hiddenType, 1, createHiddenValue(hiddenFunctions));
        Block result = project(projection, page, SelectedPositions.positionsRange(0, page.getPositionCount()));
        assertThat(mapType.getObjectValue(result, 0)).isEqualTo(ImmutableMap.of(1L, 42));
    }

    @Test
    public void testMapFilterWithPrivateJavaType()
    {
        HiddenFunctions hiddenFunctions = createHiddenFunctions();
        Type hiddenType = hiddenFunctions.type();
        MapType mapType = new MapType(BIGINT, hiddenType, TYPE_OPERATORS);
        TestingFunctionResolution functionResolution = createFunctionResolution(hiddenType);

        ResolvedFunction mapFilter = functionResolution.resolveFunction("map_filter", fromTypes(mapType, new FunctionType(ImmutableList.of(BIGINT, hiddenType), BOOLEAN)));
        PageProjection projection = functionResolution.getPageFunctionCompiler()
                .compileProjection(
                        call(mapFilter,
                                new Reference(mapType, "$col_0"),
                                new Lambda(ImmutableList.of(new Symbol(BIGINT, "k"), new Symbol(hiddenType, "v")), new Constant(BOOLEAN, true))),
                        ImmutableMap.of(new Symbol(mapType, "$col_0"), 0),
                        SQL_STANDARD,
                        Optional.empty())
                .get();

        Page page = createSingleHiddenValueMapPage(mapType, hiddenType, 1, createHiddenValue(hiddenFunctions));
        Block result = project(projection, page, SelectedPositions.positionsRange(0, page.getPositionCount()));
        assertThat(mapType.getObjectValue(result, 0)).isEqualTo(ImmutableMap.of(1L, 42));
    }

    @Test
    public void testRowConstructorAndDereferenceWithPrivateJavaType()
    {
        HiddenFunctions hiddenFunctions = createHiddenFunctions();
        Type hiddenType = hiddenFunctions.type();
        RowType rowType = RowType.anonymous(ImmutableList.of(hiddenType));
        TestingFunctionResolution functionResolution = createFunctionResolution(
                hiddenType,
                new HiddenFunction("test_hidden_constructor", hiddenType, hiddenFunctions.constructor(), ImmutableList.of()));

        ResolvedFunction constructor = functionResolution.resolveFunction("test_hidden_constructor", fromTypes());
        Expression row = new Row(ImmutableList.of(call(constructor)), rowType);
        Expression dereference = new FieldReference(row, 0);
        PageProjection projection = functionResolution.getPageFunctionCompiler()
                .compileProjection(dereference, ImmutableMap.of(), SQL_STANDARD, Optional.empty())
                .get();

        Page page = createLongBlockPage(0);
        Block result = project(projection, page, SelectedPositions.positionsRange(0, page.getPositionCount()));
        assertThat(hiddenType.getObjectValue(result, 0)).isEqualTo(42);

        PageProjection rowProjection = functionResolution.getPageFunctionCompiler()
                .compileProjection(row, ImmutableMap.of(), SQL_STANDARD, Optional.empty())
                .get();
        result = project(rowProjection, page, SelectedPositions.positionsRange(0, page.getPositionCount()));
        assertThat(rowType.getObjectValue(result, 0)).isEqualTo(ImmutableList.of(42));
    }

    @Test
    public void testNestedRowProjection()
    {
        Reference input = new Reference(BIGINT, "$col_0");
        Row row = new Row(ImmutableList.of(input, new Row(ImmutableList.of(ADD_10_EXPRESSION, input))));
        RowType rowType = (RowType) row.type();
        PageProjection projection = FUNCTION_RESOLUTION.getPageFunctionCompiler()
                .compileProjection(row, LAYOUT, SQL_STANDARD, Optional.empty())
                .get();

        Page page = createPageWithBlockAtChannel2(createLongsBlock(1L, null, 3L));
        Block result = project(projection, page, SelectedPositions.positionsRange(0, 3));
        assertThat(result.getPositionCount()).isEqualTo(3);
        assertThat(rowType.getObjectValue(result, 0)).isEqualTo(ImmutableList.of(1L, ImmutableList.of(11L, 1L)));
        assertThat(rowType.getObjectValue(result, 1)).isEqualTo(Arrays.asList(null, Arrays.asList(null, null)));
        assertThat(rowType.getObjectValue(result, 2)).isEqualTo(ImmutableList.of(3L, ImmutableList.of(13L, 3L)));

        result = project(projection, page, SelectedPositions.positionsList(new int[] {2, 1, 0, 2}, 0, 4));
        assertThat(result.getPositionCount()).isEqualTo(4);
        assertThat(rowType.getObjectValue(result, 0)).isEqualTo(ImmutableList.of(3L, ImmutableList.of(13L, 3L)));
        assertThat(rowType.getObjectValue(result, 1)).isEqualTo(Arrays.asList(null, Arrays.asList(null, null)));
        assertThat(rowType.getObjectValue(result, 2)).isEqualTo(ImmutableList.of(1L, ImmutableList.of(11L, 1L)));
        assertThat(rowType.getObjectValue(result, 3)).isEqualTo(ImmutableList.of(3L, ImmutableList.of(13L, 3L)));

        Page badPage = createPageWithDataAtChannel2(1, Long.MAX_VALUE);
        assertTrinoExceptionThrownBy(() -> project(projection, badPage, SelectedPositions.positionsRange(0, 2)))
                .hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE);
        result = project(projection, page, SelectedPositions.positionsRange(2, 1));
        assertThat(result.getPositionCount()).isEqualTo(1);
        assertThat(rowType.getObjectValue(result, 0)).isEqualTo(ImmutableList.of(3L, ImmutableList.of(13L, 3L)));
    }

    @Test
    public void testRowProjectionWithNullRow()
    {
        RowType nestedType = RowType.anonymous(ImmutableList.of(BIGINT));
        Row row = new Row(ImmutableList.of(
                new Constant(nestedType, null),
                new Reference(VARCHAR, "value"),
                new Row(ImmutableList.of(new Constant(BIGINT, null)))));
        PageProjection projection = FUNCTION_RESOLUTION.getPageFunctionCompiler()
                .compileProjection(row, ImmutableMap.of(new Symbol(VARCHAR, "value"), 0), SQL_STANDARD, Optional.empty())
                .get();
        Page page = new Page(createStringsBlock("abc", "xyz"));
        Block result = project(projection, page, SelectedPositions.positionsRange(0, 2));
        RowType rowType = (RowType) row.type();
        assertThat(result.getPositionCount()).isEqualTo(2);
        assertThat(rowType.getObjectValue(result, 0)).isEqualTo(Arrays.asList(null, "abc", nCopies(1, null)));
        assertThat(rowType.getObjectValue(result, 1)).isEqualTo(Arrays.asList(null, "xyz", nCopies(1, null)));
    }

    @Test
    public void testProjectionWithLargeInputBackedRow()
    {
        int fieldCount = MEGAMORPHIC_FIELD_COUNT + 1;
        Reference input = new Reference(BIGINT, "$col_0");
        RowType rowType = RowType.anonymous(nCopies(fieldCount, BIGINT));
        Row row = new Row(nCopies(fieldCount, input), rowType);
        PageProjection projection = FUNCTION_RESOLUTION.getPageFunctionCompiler()
                .compileProjection(row, ImmutableMap.of(new Symbol(BIGINT, "$col_0"), 0), SQL_STANDARD, Optional.empty())
                .get();

        Page page = new Page(createLongsBlock(1L, null, 3L));
        Block result = project(projection, page, SelectedPositions.positionsRange(0, page.getPositionCount()));
        assertThat(result.getPositionCount()).isEqualTo(3);
        assertThat(rowType.getObjectValue(result, 0)).isEqualTo(nCopies(fieldCount, 1L));
        assertThat(rowType.getObjectValue(result, 1)).isEqualTo(nCopies(fieldCount, null));
        assertThat(rowType.getObjectValue(result, 2)).isEqualTo(nCopies(fieldCount, 3L));
    }

    @Test
    void testFilterWithLargeInputBackedRow()
    {
        int fieldCount = MEGAMORPHIC_FIELD_COUNT + 1;
        Reference input = new Reference(BIGINT, "$col_0");
        Row row = new Row(nCopies(fieldCount, input), RowType.anonymous(nCopies(fieldCount, BIGINT)));
        Expression filter = comparison(GREATER_THAN, new FieldReference(row, fieldCount - 1), new Constant(BIGINT, 2L));

        PageFilter compiled = FUNCTION_RESOLUTION.getPageFunctionCompiler()
                .compileFilter(filter, ImmutableMap.of(new Symbol(BIGINT, "$col_0"), 0), SQL_STANDARD, Optional.empty())
                .get();

        Page page = createLongBlockPage(0, 1, 2, 3, 4);
        SourcePage inputPage = compiled.getInputChannels().getInputChannels(SourcePage.create(page));
        assertThat(compiled.filter(SESSION, inputPage).size()).isEqualTo(2);
    }

    @Test
    public void testLargeRowConstructorWithBulkyFields()
    {
        // Regression test for https://github.com/trinodb/trino/issues/30311: partial row constructor
        // methods were packed by a fixed field count, so a batch of fields with bulky initialization
        // bytecode (e.g. nested rows over varchar values) exceeded the 64KB JVM method size limit
        int fieldCount = 120;
        RowType nestedRowType = RowType.anonymous(nCopies(8, VARCHAR));
        RowType rowType = RowType.anonymous(nCopies(fieldCount, nestedRowType));

        Expression nestedRow = new Row(nCopies(8, new Reference(VARCHAR, "$col_0")), nestedRowType);
        Expression row = new Row(nCopies(fieldCount, nestedRow), rowType);

        PageProjection projection = FUNCTION_RESOLUTION.getPageFunctionCompiler()
                .compileProjection(row, ImmutableMap.of(new Symbol(VARCHAR, "$col_0"), 0), SQL_STANDARD, Optional.empty())
                .get();

        Page page = new Page(createStringsBlock("abc", "xyz"));
        Block result = project(projection, page, SelectedPositions.positionsRange(0, page.getPositionCount()));
        assertThat(result.getPositionCount()).isEqualTo(2);
        assertThat(rowType.getObjectValue(result, 0)).isEqualTo(nCopies(fieldCount, nCopies(8, "abc")));
        assertThat(rowType.getObjectValue(result, 1)).isEqualTo(nCopies(fieldCount, nCopies(8, "xyz")));
    }

    @Test
    public void testProjectionTemplateReuse()
    {
        PageFunctionCompiler compiler = FUNCTION_RESOLUTION.getPageFunctionCompiler(100);
        Page page = createPageWithDataAtChannel2(1);

        // same structure with different constants shares one compiled template
        Block first = project(compileAdd(compiler, 10), page, SelectedPositions.positionsRange(0, 1));
        Block second = project(compileAdd(compiler, 99), page, SelectedPositions.positionsRange(0, 1));
        assertThat(BIGINT.getLong(first, 0)).isEqualTo(11);
        assertThat(BIGINT.getLong(second, 0)).isEqualTo(100);

        // two lookups, one template stored on the first miss and hit by the second
        assertThat(compiler.getProjectionTemplateCache().getRequestCount()).isEqualTo(2);
        assertThat(compiler.getProjectionTemplateCache().size()).isEqualTo(1);
        assertThat(compiler.getProjectionTemplateCache().getHitRate()).isEqualTo(0.5);
    }

    @Test
    public void testTemplateAliasedLiterals()
    {
        PageFunctionCompiler compiler = FUNCTION_RESOLUTION.getPageFunctionCompiler(100);
        Page page = createPageWithDataAtChannel2(1);

        // equal literals deduplicate into one class data slot in the template
        Block aliased = project(compileAdd(compiler, 5, 5), page, SelectedPositions.positionsRange(0, 1));
        assertThat(BIGINT.getLong(aliased, 0)).isEqualTo(11);

        // the same structure with unequal literals cannot use the aliased template
        Block distinct = project(compileAdd(compiler, 5, 7), page, SelectedPositions.positionsRange(0, 1));
        assertThat(BIGINT.getLong(distinct, 0)).isEqualTo(13);

        // equal literals fit the template again
        Block aliasedAgain = project(compileAdd(compiler, 9, 9), page, SelectedPositions.positionsRange(0, 1));
        assertThat(BIGINT.getLong(aliasedAgain, 0)).isEqualTo(19);
        assertThat(compiler.getProjectionTemplateCache().size()).isEqualTo(1);
    }

    @Test
    public void testDuplicateLambdaDistinctLiteralsProjection()
    {
        PageFunctionCompiler compiler = FUNCTION_RESOLUTION.getPageFunctionCompiler(100);
        ArrayType arrayType = new ArrayType(VARCHAR);
        Map<Symbol, Integer> layout = ImmutableMap.of(
                new Symbol(arrayType, "left"), 0,
                new Symbol(arrayType, "right"), 1,
                new Symbol(VARCHAR, "s"), 2);

        Page page = new Page(
                createStringArraysBlock(ImmutableList.of(ImmutableList.of("z"))),
                createStringArraysBlock(ImmutableList.of(ImmutableList.of("b"))),
                createStringsBlock("z"));

        // equal lambdas with distinct literal objects must bind separate constants
        Slice firstA = utf8Slice("a");
        Slice secondA = utf8Slice("a");
        assertThat(firstA).isNotSameAs(secondA);

        PageProjection aaProjection = compiler.compileProjection(
                duplicateStartsWithLambdaExpression(firstA, secondA),
                layout,
                SQL_STANDARD,
                Optional.empty()).get();
        Block aaResult = project(aaProjection, page, SelectedPositions.positionsRange(0, 1));
        assertBlockEquals(BOOLEAN, aaResult, createBooleansBlock(false));
        assertThat(compiler.getProjectionTemplateCache().size()).isEqualTo(1);

        PageProjection abProjection = compiler.compileProjection(
                duplicateStartsWithLambdaExpression(utf8Slice("a"), utf8Slice("b")),
                layout,
                SQL_STANDARD,
                Optional.empty()).get();
        Block abResult = project(abProjection, page, SelectedPositions.positionsRange(0, 1));
        assertBlockEquals(BOOLEAN, abResult, createBooleansBlock(true));
        assertThat(compiler.getProjectionTemplateCache().getRequestCount()).isEqualTo(2);
        assertThat(compiler.getProjectionTemplateCache().getHitRate()).isEqualTo(0.5);
        assertThat(compiler.getProjectionTemplateCache().size()).isEqualTo(1);
    }

    private static Expression duplicateStartsWithLambdaExpression(Slice leftPrefix, Slice rightPrefix)
    {
        ArrayType arrayType = new ArrayType(VARCHAR);
        ResolvedFunction anyMatch = FUNCTION_RESOLUTION.resolveFunction("any_match", fromTypes(arrayType, new FunctionType(ImmutableList.of(VARCHAR), BOOLEAN)));
        ResolvedFunction startsWith = FUNCTION_RESOLUTION.resolveFunction("starts_with", fromTypes(VARCHAR, VARCHAR));
        Symbol element = new Symbol(VARCHAR, "x");
        return new Logical(
                Logical.Operator.OR,
                ImmutableList.of(
                        call(
                                anyMatch,
                                new Reference(arrayType, "left"),
                                new Lambda(
                                        ImmutableList.of(element),
                                        call(startsWith, new Reference(VARCHAR, "x"), new Constant(VARCHAR, leftPrefix)))),
                        call(
                                anyMatch,
                                new Reference(arrayType, "right"),
                                new Lambda(
                                        ImmutableList.of(element),
                                        call(startsWith, new Reference(VARCHAR, "x"), new Constant(VARCHAR, rightPrefix)))),
                        call(startsWith, new Reference(VARCHAR, "s"), new Constant(VARCHAR, rightPrefix))));
    }

    @Test
    public void testNullLiteralThenBoundLiteral()
    {
        PageFunctionCompiler compiler = FUNCTION_RESOLUTION.getPageFunctionCompiler(100);
        Page page = createPageWithDataAtChannel2(10);

        // a null literal must not share a template with a bound literal at the same site:
        // the template holds no literal slot for the position, so a hit would replay null
        Block nullResult = project(compileAddConstant(compiler, new Constant(BIGINT, null)), page, SelectedPositions.positionsRange(0, 1));
        assertThat(nullResult.isNull(0)).isTrue();

        Block boundResult = project(compileAddConstant(compiler, new Constant(BIGINT, 1L)), page, SelectedPositions.positionsRange(0, 1));
        assertThat(boundResult.isNull(0)).isFalse();
        assertThat(BIGINT.getLong(boundResult, 0)).isEqualTo(11);
    }

    private static PageProjection compileAddConstant(PageFunctionCompiler compiler, Constant constant)
    {
        return compiler.compileProjection(
                call(FUNCTION_RESOLUTION.resolveOperator(ADD, ImmutableList.of(BIGINT, BIGINT)),
                        new Reference(BIGINT, "$col_0"),
                        constant),
                LAYOUT,
                SQL_STANDARD,
                Optional.empty()).get();
    }

    @Test
    public void testValueDependentFilterNotTemplated()
    {
        PageFunctionCompiler compiler = FUNCTION_RESOLUTION.getPageFunctionCompiler(100);
        Page page = createPageWithDataAtChannel2(1, 2, 3, 4, 5, 6);

        // IN filters derive switch labels and lookup sets from the values, so they must
        // not share templates; correctness across different value lists proves it
        assertThat(filterIn(compiler, page, 1L, 2L, 3L).size()).isEqualTo(3);
        assertThat(filterIn(compiler, page, 4L, 5L, 6L).size()).isEqualTo(3);
        assertThat(filterIn(compiler, page, 42L, 43L, 44L).size()).isEqualTo(0);
        assertThat(compiler.getFilterTemplateCache().size()).isEqualTo(0);
    }

    private static PageProjection compileAdd(PageFunctionCompiler compiler, long value)
    {
        return compiler.compileProjection(
                call(FUNCTION_RESOLUTION.resolveOperator(ADD, ImmutableList.of(BIGINT, BIGINT)),
                        new Reference(BIGINT, "$col_0"),
                        new Constant(BIGINT, value)),
                LAYOUT,
                SQL_STANDARD,
                Optional.empty()).get();
    }

    private static PageProjection compileAdd(PageFunctionCompiler compiler, long first, long second)
    {
        return compiler.compileProjection(
                call(FUNCTION_RESOLUTION.resolveOperator(ADD, ImmutableList.of(BIGINT, BIGINT)),
                        call(FUNCTION_RESOLUTION.resolveOperator(ADD, ImmutableList.of(BIGINT, BIGINT)),
                                new Reference(BIGINT, "$col_0"),
                                new Constant(BIGINT, first)),
                        new Constant(BIGINT, second)),
                LAYOUT,
                SQL_STANDARD,
                Optional.empty()).get();
    }

    private static SelectedPositions filterIn(PageFunctionCompiler compiler, Page page, Long... values)
    {
        Expression filter = new In(
                new Reference(BIGINT, "$col_0"),
                Arrays.stream(values)
                        .map(value -> (Expression) new Constant(BIGINT, value))
                        .collect(toImmutableList()));
        PageFilter compiled = compiler.compileFilter(filter, LAYOUT, SQL_STANDARD, Optional.empty()).get();
        SourcePage inputPage = compiled.getInputChannels().getInputChannels(SourcePage.create(page));
        return compiled.filter(SESSION, inputPage);
    }

    @Test
    public void testJsonProjectionCache()
    {
        PageFunctionCompiler compiler = FUNCTION_RESOLUTION.getPageFunctionCompiler(100);
        Reference input = new Reference(JSON, "c");
        Map<Symbol, Integer> layout = ImmutableMap.of(new Symbol(JSON, "c"), 0);
        PageProjection first = compiler.compileProjection(
                new Coalesce(input, new Constant(JSON, JsonItems.fromText(utf8Slice("1")))),
                layout,
                SQL_STANDARD,
                Optional.empty(),
                false).get();
        PageProjection second = compiler.compileProjection(
                new Coalesce(input, new Constant(JSON, JsonItems.fromText(utf8Slice("1.0")))),
                layout,
                SQL_STANDARD,
                Optional.empty(),
                false).get();
        SourcePage page = SourcePage.create(new Page(JSON.createBlockBuilder(null, 1).appendNull().build()));
        Block firstResult = first.project(SESSION, first.getInputChannels().getInputChannels(page), SelectedPositions.positionsRange(0, 1));
        Block secondResult = second.project(SESSION, second.getInputChannels().getInputChannels(page), SelectedPositions.positionsRange(0, 1));
        assertThat(JSON.getObjectValue(firstResult, 0)).isEqualTo("1");
        assertThat(JSON.getObjectValue(secondResult, 0)).isEqualTo("1.0");
        assertThat(compiler.getProjectionCache().getLoadCount()).isEqualTo(2);
        assertThat(compiler.getProjectionTemplateCache().size()).isEqualTo(1);
        assertThat(compiler.getProjectionTemplateCache().getHitRate()).isEqualTo(0.5);
    }

    @Test
    public void testProjectionCacheWithConstant()
    {
        PageFunctionCompiler cacheCompiler = FUNCTION_RESOLUTION.getPageFunctionCompiler(100);
        ResolvedFunction jsonExtractScalar = FUNCTION_RESOLUTION.resolveFunction("json_extract_scalar", fromTypes(VARCHAR, JSON_PATH));
        ResolvedFunction joniRegexpLike = FUNCTION_RESOLUTION.resolveFunction("regexp_like", fromTypes(VARCHAR, JONI_REGEXP));
        ResolvedFunction leftTrim = FUNCTION_RESOLUTION.resolveFunction("ltrim", fromTypes(VARCHAR, CODE_POINTS));
        Reference input = new Reference(VARCHAR, "c");
        Map<Symbol, Integer> layout = ImmutableMap.of(new Symbol(VARCHAR, "c"), 0);

        // Disable columnar projections because they bypass the generated projection cache under test
        // Separately created JSON paths with the same pattern: cache hit
        cacheCompiler.compileProjection(call(jsonExtractScalar, input, new Constant(JSON_PATH, new JsonPath("$.a"))), layout, SQL_STANDARD, Optional.empty(), false);
        cacheCompiler.compileProjection(call(jsonExtractScalar, input, new Constant(JSON_PATH, new JsonPath("$.a"))), layout, SQL_STANDARD, Optional.empty(), false);
        assertThat(cacheCompiler.getProjectionCache().getRequestCount()).isEqualTo(2);
        assertThat(cacheCompiler.getProjectionCache().getLoadCount()).isEqualTo(1);

        // Different JSON path: cache miss
        cacheCompiler.compileProjection(call(jsonExtractScalar, input, new Constant(JSON_PATH, new JsonPath("$.b"))), layout, SQL_STANDARD, Optional.empty(), false);
        assertThat(cacheCompiler.getProjectionCache().getRequestCount()).isEqualTo(3);
        assertThat(cacheCompiler.getProjectionCache().getLoadCount()).isEqualTo(2);

        // Separately created Joni regexps with the same pattern: cache hit
        cacheCompiler.compileProjection(call(joniRegexpLike, input, new Constant(JONI_REGEXP, joniRegexp(utf8Slice("a.*")))), layout, SQL_STANDARD, Optional.empty(), false);
        cacheCompiler.compileProjection(call(joniRegexpLike, input, new Constant(JONI_REGEXP, joniRegexp(utf8Slice("a.*")))), layout, SQL_STANDARD, Optional.empty(), false);
        assertThat(cacheCompiler.getProjectionCache().getRequestCount()).isEqualTo(5);
        assertThat(cacheCompiler.getProjectionCache().getLoadCount()).isEqualTo(3);

        // Different Joni regexp: cache miss
        cacheCompiler.compileProjection(call(joniRegexpLike, input, new Constant(JONI_REGEXP, joniRegexp(utf8Slice("b.*")))), layout, SQL_STANDARD, Optional.empty(), false);
        assertThat(cacheCompiler.getProjectionCache().getRequestCount()).isEqualTo(6);
        assertThat(cacheCompiler.getProjectionCache().getLoadCount()).isEqualTo(4);

        // Separately created code points with the same content: cache hit
        cacheCompiler.compileProjection(call(leftTrim, input, new Constant(CODE_POINTS, castVarcharToCodePoints(utf8Slice("ab")))), layout, SQL_STANDARD, Optional.empty(), false);
        cacheCompiler.compileProjection(call(leftTrim, input, new Constant(CODE_POINTS, castVarcharToCodePoints(utf8Slice("ab")))), layout, SQL_STANDARD, Optional.empty(), false);
        assertThat(cacheCompiler.getProjectionCache().getRequestCount()).isEqualTo(8);
        assertThat(cacheCompiler.getProjectionCache().getLoadCount()).isEqualTo(5);

        // Different code points: cache miss
        cacheCompiler.compileProjection(call(leftTrim, input, new Constant(CODE_POINTS, castVarcharToCodePoints(utf8Slice("ac")))), layout, SQL_STANDARD, Optional.empty(), false);
        assertThat(cacheCompiler.getProjectionCache().getRequestCount()).isEqualTo(9);
        assertThat(cacheCompiler.getProjectionCache().getLoadCount()).isEqualTo(6);

        // Structural constant round-tripped through JSON: cache hit; different literal: cache miss
        ArrayType arrayType = new ArrayType(VARCHAR);
        Map<Symbol, Integer> arrayLayout = ImmutableMap.of(new Symbol(arrayType, "a"), 0);
        JsonCodec<Expression> expressionCodec = FUNCTION_RESOLUTION.getPlannerContext().getExpressionCodec();
        Expression arrayProjection = new Coalesce(new Reference(arrayType, "a"), new Constant(arrayType, arrayBlockOf(VARCHAR, "x", "y")));
        Expression arrayProjectionFromJson = expressionCodec.fromJson(expressionCodec.toJson(arrayProjection));
        cacheCompiler.compileProjection(arrayProjection, arrayLayout, SQL_STANDARD, Optional.empty(), false);
        cacheCompiler.compileProjection(arrayProjectionFromJson, arrayLayout, SQL_STANDARD, Optional.empty(), false);
        assertThat(cacheCompiler.getProjectionCache().getRequestCount()).isEqualTo(11);
        assertThat(cacheCompiler.getProjectionCache().getLoadCount()).isEqualTo(7);

        Expression differentArrayProjection = new Coalesce(new Reference(arrayType, "a"), new Constant(arrayType, arrayBlockOf(VARCHAR, "x", "z")));
        cacheCompiler.compileProjection(differentArrayProjection, arrayLayout, SQL_STANDARD, Optional.empty(), false);
        assertThat(cacheCompiler.getProjectionCache().getRequestCount()).isEqualTo(12);
        assertThat(cacheCompiler.getProjectionCache().getLoadCount()).isEqualTo(8);
    }

    @Test
    public void testJsonTemplateAliasedLiterals()
    {
        PageFunctionCompiler compiler = FUNCTION_RESOLUTION.getPageFunctionCompiler(100);
        Reference input = new Reference(JSON, "c");
        Map<Symbol, Integer> layout = ImmutableMap.of(new Symbol(JSON, "c"), 0);
        RowType rowType = RowType.anonymous(ImmutableList.of(JSON, JSON));
        Constant one = new Constant(JSON, JsonItems.fromText(utf8Slice("1")));
        Expression aliased = new Row(ImmutableList.of(new Coalesce(input, one), one), rowType);
        Expression distinct = new Row(ImmutableList.of(new Coalesce(input, one), new Constant(JSON, JsonItems.fromText(utf8Slice("1.0")))), rowType);
        Page page = new Page(JSON.createBlockBuilder(null, 1).appendNull().build());

        Block first = project(compiler.compileProjection(aliased, layout, SQL_STANDARD, Optional.empty()).get(), page, SelectedPositions.positionsRange(0, 1));
        Block second = project(compiler.compileProjection(distinct, layout, SQL_STANDARD, Optional.empty()).get(), page, SelectedPositions.positionsRange(0, 1));
        assertThat(rowType.getObjectValue(first, 0)).isEqualTo(ImmutableList.of("1", "1"));
        assertThat(rowType.getObjectValue(second, 0)).isEqualTo(ImmutableList.of("1", "1.0"));
    }

    @Test
    public void testProjectionCache()
    {
        PageFunctionCompiler cacheCompiler = FUNCTION_RESOLUTION.getPageFunctionCompiler(100);
        Page page = createPageWithDataAtChannel2(0, 1, 2, 3);

        // First compile: cache miss → triggers class compilation
        cacheCompiler.compileProjection(ADD_10_EXPRESSION, LAYOUT, SQL_STANDARD, Optional.empty());
        assertThat(cacheCompiler.getProjectionCache().getRequestCount()).isEqualTo(1);
        assertThat(cacheCompiler.getProjectionCache().getLoadCount()).isEqualTo(1);

        // Second compile with same expression: cache hit → no new compilation
        cacheCompiler.compileProjection(ADD_10_EXPRESSION, LAYOUT, SQL_STANDARD, Optional.empty());
        assertThat(cacheCompiler.getProjectionCache().getRequestCount()).isEqualTo(2);
        assertThat(cacheCompiler.getProjectionCache().getLoadCount()).isEqualTo(1);

        // classNameSuffix does not affect cache key
        cacheCompiler.compileProjection(ADD_10_EXPRESSION, LAYOUT, SQL_STANDARD, Optional.of("hint"));
        assertThat(cacheCompiler.getProjectionCache().getRequestCount()).isEqualTo(3);
        assertThat(cacheCompiler.getProjectionCache().getLoadCount()).isEqualTo(1);

        // Cached projections produce correct results
        PageProjection projection = cacheCompiler.compileProjection(ADD_10_EXPRESSION, LAYOUT, SQL_STANDARD, Optional.empty()).get();
        assertThat(project(projection, page, SelectedPositions.positionsRange(0, 4)).getPositionCount()).isEqualTo(4);

        // No-cache compiler always compiles
        PageFunctionCompiler noCacheCompiler = FUNCTION_RESOLUTION.getPageFunctionCompiler();
        assertThat(noCacheCompiler.getProjectionCache()).isNull();
    }

    @Test
    public void testProjectionCacheWithDifferentLayouts()
    {
        // The column is at position 2 in the first layout and position 3 in the second.
        // Both should reuse the same cached compiled class but bind correct InputChannels.
        PageFunctionCompiler cacheCompiler = FUNCTION_RESOLUTION.getPageFunctionCompiler(100);
        Map<Symbol, Integer> layout1 = ImmutableMap.of(new Symbol(BIGINT, "$col_0"), 2);
        Map<Symbol, Integer> layout2 = ImmutableMap.of(new Symbol(BIGINT, "$col_0"), 3);

        PageProjection projection1 = cacheCompiler.compileProjection(ADD_10_EXPRESSION, layout1, SQL_STANDARD, Optional.empty()).get();
        PageProjection projection2 = cacheCompiler.compileProjection(ADD_10_EXPRESSION, layout2, SQL_STANDARD, Optional.empty()).get();

        // Verify cache hit: only one compilation despite two calls with different layouts
        assertThat(cacheCompiler.getProjectionCache().getRequestCount()).isEqualTo(2);
        assertThat(cacheCompiler.getProjectionCache().getLoadCount()).isEqualTo(1);

        // Page with four columns: channels 0-1 are padding, channel 2 is [100, 200, 300], channel 3 is [1, 2, 3]
        SourcePage sourcePage = SourcePage.create(new Page(
                createRepeatedValuesBlock(0L, 3),
                createRepeatedValuesBlock(0L, 3),
                createLongBlockPage(100, 200, 300).getBlock(0),
                createLongBlockPage(1, 2, 3).getBlock(0)));

        // projection1 reads from source column 2 via InputChannels: expects 110, 210, 310
        SourcePage inputPage1 = projection1.getInputChannels().getInputChannels(sourcePage);
        Block result1 = projection1.project(SESSION, inputPage1, SelectedPositions.positionsRange(0, 3));
        assertThat(BIGINT.getLong(result1, 0)).isEqualTo(110);
        assertThat(BIGINT.getLong(result1, 1)).isEqualTo(210);

        // projection2 reads from source column 3 via InputChannels: expects 11, 12, 13
        SourcePage inputPage2 = projection2.getInputChannels().getInputChannels(sourcePage);
        Block result2 = projection2.project(SESSION, inputPage2, SelectedPositions.positionsRange(0, 3));
        assertThat(BIGINT.getLong(result2, 0)).isEqualTo(11);
        assertThat(BIGINT.getLong(result2, 1)).isEqualTo(12);
    }

    @Test
    public void testFilterCache()
    {
        PageFunctionCompiler cacheCompiler = FUNCTION_RESOLUTION.getPageFunctionCompiler(100);
        Expression filter = comparison(GREATER_THAN, new Reference(BIGINT, "$col_0"), new Constant(BIGINT, 2L));
        Map<Symbol, Integer> layout = ImmutableMap.of(new Symbol(BIGINT, "$col_0"), 2);

        // First compile: cache miss
        cacheCompiler.compileFilter(filter, layout, SQL_STANDARD, Optional.empty());
        assertThat(cacheCompiler.getFilterCache().getRequestCount()).isEqualTo(1);
        assertThat(cacheCompiler.getFilterCache().getLoadCount()).isEqualTo(1);

        // Second compile: cache hit
        cacheCompiler.compileFilter(filter, layout, SQL_STANDARD, Optional.empty());
        assertThat(cacheCompiler.getFilterCache().getRequestCount()).isEqualTo(2);
        assertThat(cacheCompiler.getFilterCache().getLoadCount()).isEqualTo(1);

        // classNameSuffix does not affect cache key
        cacheCompiler.compileFilter(filter, layout, SQL_STANDARD, Optional.of("hint"));
        assertThat(cacheCompiler.getFilterCache().getRequestCount()).isEqualTo(3);
        assertThat(cacheCompiler.getFilterCache().getLoadCount()).isEqualTo(1);

        // Cached filter produces correct results
        Page page = createPageWithDataAtChannel2(0, 1, 2, 3, 4);
        PageFilter compiled = cacheCompiler.compileFilter(filter, layout, SQL_STANDARD, Optional.empty()).get();
        SourcePage inputPage = compiled.getInputChannels().getInputChannels(SourcePage.create(page));
        SelectedPositions result = compiled.filter(SESSION, inputPage);
        assertThat(result.size()).isEqualTo(2); // values > 2 at positions 3, 4
    }

    @Test
    public void testFilterCacheWithDifferentLayouts()
    {
        // Filter: $col_0 > 2, with column at different positions in each layout
        PageFunctionCompiler cacheCompiler = FUNCTION_RESOLUTION.getPageFunctionCompiler(100);
        Expression filter = comparison(GREATER_THAN, new Reference(BIGINT, "$col_0"), new Constant(BIGINT, 2L));

        Map<Symbol, Integer> layout1 = ImmutableMap.of(new Symbol(BIGINT, "$col_0"), 2);
        Map<Symbol, Integer> layout2 = ImmutableMap.of(new Symbol(BIGINT, "$col_0"), 3);

        PageFilter filter1 = cacheCompiler.compileFilter(filter, layout1, SQL_STANDARD, Optional.empty()).get();
        PageFilter filter2 = cacheCompiler.compileFilter(filter, layout2, SQL_STANDARD, Optional.empty()).get();

        // Verify cache hit: only one compilation despite two calls with different layouts
        assertThat(cacheCompiler.getFilterCache().getRequestCount()).isEqualTo(2);
        assertThat(cacheCompiler.getFilterCache().getLoadCount()).isEqualTo(1);

        // Page with four columns: channels 0-1 are padding, channel 2 is [0, 1, 2, 3, 4], channel 3 is [10, 20, 30, 40, 50]
        SourcePage sourcePage = SourcePage.create(new Page(
                createRepeatedValuesBlock(0L, 5),
                createRepeatedValuesBlock(0L, 5),
                createLongBlockPage(0, 1, 2, 3, 4).getBlock(0),
                createLongBlockPage(10, 20, 30, 40, 50).getBlock(0)));

        // filter1 reads source column 2 via InputChannels: values > 2 are at positions 3, 4
        SourcePage inputPage1 = filter1.getInputChannels().getInputChannels(sourcePage);
        SelectedPositions result1 = filter1.filter(SESSION, inputPage1);
        assertThat(result1.size()).isEqualTo(2);

        // filter2 reads source column 3 via InputChannels: all values > 2, so all 5 positions selected
        SourcePage inputPage2 = filter2.getInputChannels().getInputChannels(sourcePage);
        SelectedPositions result2 = filter2.filter(SESSION, inputPage2);
        assertThat(result2.size()).isEqualTo(5);
    }

    @Test
    public void testCacheWithDifferentSymbolNames()
    {
        // The same expression over other symbols and channels shares the class, and each use still reads its own channels
        PageFunctionCompiler cacheCompiler = FUNCTION_RESOLUTION.getPageFunctionCompiler(100);
        Map<Symbol, Integer> layout = ImmutableMap.of(
                new Symbol(BIGINT, "a"), 0,
                new Symbol(BIGINT, "b"), 1,
                new Symbol(BIGINT, "c"), 2);
        Page page = new Page(
                createLongsBlock(10L, 20L, null),
                createLongsBlock(1L, 30L, 3L),
                createLongsBlock(100L, null, 300L));

        assertBlockValues(projectAll(cacheCompiler, subtract("a", "b"), layout, page), 9L, -10L, null);
        assertBlockValues(projectAll(cacheCompiler, subtract("c", "a"), layout, page), 90L, null, null);
        assertBlockValues(projectAll(cacheCompiler, subtract("b", "a"), layout, page), -9L, 10L, null);
        assertThat(cacheCompiler.getProjectionCache().getRequestCount()).isEqualTo(3);
        assertThat(cacheCompiler.getProjectionCache().getLoadCount()).isEqualTo(1);

        // Reading one channel twice is a different class
        assertBlockValues(projectAll(cacheCompiler, subtract("a", "a"), layout, page), 0L, 0L, null);
        assertThat(cacheCompiler.getProjectionCache().getLoadCount()).isEqualTo(2);

        assertThat(filterAll(cacheCompiler, comparison(GREATER_THAN, new Reference(BIGINT, "a"), new Reference(BIGINT, "b")), layout, page)).containsExactly(0);
        assertThat(filterAll(cacheCompiler, comparison(GREATER_THAN, new Reference(BIGINT, "b"), new Reference(BIGINT, "a")), layout, page)).containsExactly(1);
        assertThat(cacheCompiler.getFilterCache().getRequestCount()).isEqualTo(2);
        assertThat(cacheCompiler.getFilterCache().getLoadCount()).isEqualTo(1);

        // A different type is a different class
        Map<Symbol, Integer> integerLayout = ImmutableMap.of(new Symbol(INTEGER, "a"), 0, new Symbol(INTEGER, "b"), 1);
        Page integerPage = new Page(createIntsBlock(1, 5), createIntsBlock(2, 4));
        assertThat(filterAll(cacheCompiler, comparison(GREATER_THAN, new Reference(INTEGER, "a"), new Reference(INTEGER, "b")), integerLayout, integerPage)).containsExactly(1);
        assertThat(cacheCompiler.getFilterCache().getLoadCount()).isEqualTo(2);
    }

    @Test
    public void testBoundNameDoesNotCaptureInputReference()
    {
        // A quoted identifier can give a bound symbol a numeric name
        Expression expression = new Let(
                new Symbol(BIGINT, "0"),
                new Constant(BIGINT, 1000L),
                subtract("0", "a"));
        PageFunctionCompiler cacheCompiler = FUNCTION_RESOLUTION.getPageFunctionCompiler(100);
        assertBlockValues(projectAll(cacheCompiler, expression, ImmutableMap.of(new Symbol(BIGINT, "a"), 0), new Page(createLongsBlock(1L, 2L))), 999L, 998L);

        // The bound symbol hides an input with the same name
        Map<Symbol, Integer> layout = ImmutableMap.of(new Symbol(BIGINT, "0"), 0, new Symbol(BIGINT, "a"), 1);
        assertBlockValues(projectAll(cacheCompiler, expression, layout, new Page(createLongsBlock(50L, 60L), createLongsBlock(1L, 2L))), 999L, 998L);
        // The hidden input is not loaded, so both uses share the class
        assertThat(cacheCompiler.getProjectionCache().getLoadCount()).isEqualTo(1);
    }

    private static Call subtract(String left, String right)
    {
        return call(
                FUNCTION_RESOLUTION.resolveOperator(SUBTRACT, ImmutableList.of(BIGINT, BIGINT)),
                new Reference(BIGINT, left),
                new Reference(BIGINT, right));
    }

    private Block projectAll(PageFunctionCompiler compiler, Expression expression, Map<Symbol, Integer> layout, Page page)
    {
        PageProjection projection = compiler.compileProjection(expression, layout, SQL_STANDARD, Optional.empty()).get();
        return project(projection, page, SelectedPositions.positionsRange(0, page.getPositionCount()));
    }

    private static int[] filterAll(PageFunctionCompiler compiler, Expression expression, Map<Symbol, Integer> layout, Page page)
    {
        return filterPositions(compiler.compileFilter(expression, layout, SQL_STANDARD, Optional.empty()).get(), page);
    }

    private Block project(PageProjection projection, Page page, SelectedPositions selectedPositions)
    {
        SourcePage sourcePage = SourcePage.create(page);
        SourcePage inputPage = projection.getInputChannels().getInputChannels(sourcePage);
        return projection.project(SESSION, inputPage, selectedPositions);
    }

    private static Page createPageWithBlockAtChannel2(Block block)
    {
        int positionCount = block.getPositionCount();
        return new Page(createRepeatedValuesBlock(0L, positionCount), createRepeatedValuesBlock(0L, positionCount), block);
    }

    private static void assertBlockValues(Block block, Long... expected)
    {
        assertThat(block.getPositionCount()).isEqualTo(expected.length);
        for (int position = 0; position < expected.length; position++) {
            if (expected[position] == null) {
                assertThat(block.isNull(position)).isTrue();
            }
            else {
                assertThat(BIGINT.getLong(block, position)).isEqualTo(expected[position]);
            }
        }
    }

    @Test
    public void testShortCircuitAndFilterSkipsChannelLoad()
    {
        Expression filter = new Logical(
                Logical.Operator.AND,
                ImmutableList.of(
                        comparison(GREATER_THAN, new Reference(BIGINT, "$col_0"), new Constant(BIGINT, 100L)),
                        comparison(GREATER_THAN, new Reference(BIGINT, "$col_1"), new Constant(BIGINT, 100L))));
        Map<Symbol, Integer> layout = ImmutableMap.of(
                new Symbol(BIGINT, "$col_0"), 0,
                new Symbol(BIGINT, "$col_1"), 1);
        PageFilter compiled = FUNCTION_RESOLUTION.getPageFunctionCompiler()
                .compileFilter(filter, layout, SQL_STANDARD, Optional.empty())
                .get();

        TestingSourcePage allRejected = new TestingSourcePage(3, createLongsBlock(1L, 2L, 3L), createLongsBlock(200L, 201L, 202L));
        assertThat(compiled.filter(SESSION, compiled.getInputChannels().getInputChannels(allRejected)).size()).isEqualTo(0);
        assertThat(allRejected.wasLoaded(0)).isTrue();
        assertThat(allRejected.wasLoaded(1)).isFalse();

        TestingSourcePage someAccepted = new TestingSourcePage(3, createLongsBlock(1L, 200L, 3L), createLongsBlock(200L, 201L, 202L));
        assertThat(compiled.filter(SESSION, compiled.getInputChannels().getInputChannels(someAccepted)).size()).isEqualTo(1);
        assertThat(someAccepted.wasLoaded(1)).isTrue();
    }

    @Test
    public void testShortCircuitOrFilterSkipsChannelLoad()
    {
        Expression filter = new Logical(
                Logical.Operator.OR,
                ImmutableList.of(
                        comparison(GREATER_THAN, new Reference(BIGINT, "$col_0"), new Constant(BIGINT, 100L)),
                        comparison(GREATER_THAN, new Reference(BIGINT, "$col_1"), new Constant(BIGINT, 100L))));
        Map<Symbol, Integer> layout = ImmutableMap.of(
                new Symbol(BIGINT, "$col_0"), 0,
                new Symbol(BIGINT, "$col_1"), 1);
        PageFilter compiled = FUNCTION_RESOLUTION.getPageFunctionCompiler()
                .compileFilter(filter, layout, SQL_STANDARD, Optional.empty())
                .get();

        TestingSourcePage allAccepted = new TestingSourcePage(3, createLongsBlock(101L, 102L, 103L), createLongsBlock(1L, 2L, 3L));
        assertThat(compiled.filter(SESSION, compiled.getInputChannels().getInputChannels(allAccepted)).size()).isEqualTo(3);
        assertThat(allAccepted.wasLoaded(0)).isTrue();
        assertThat(allAccepted.wasLoaded(1)).isFalse();

        TestingSourcePage someRejected = new TestingSourcePage(3, createLongsBlock(101L, 2L, 103L), createLongsBlock(1L, 2L, 3L));
        assertThat(compiled.filter(SESSION, compiled.getInputChannels().getInputChannels(someRejected)).size()).isEqualTo(2);
        assertThat(someRejected.wasLoaded(1)).isTrue();
    }

    @Test
    public void testCaseProjectionSkipsChannelLoad()
    {
        Expression projection = new Case(
                ImmutableList.of(
                        new WhenClause(
                                comparison(GREATER_THAN, new Reference(BIGINT, "$col_0"), new Constant(BIGINT, 100L)),
                                new Reference(BIGINT, "$col_1")),
                        new WhenClause(
                                comparison(LESS_THAN, new Reference(BIGINT, "$col_0"), new Constant(BIGINT, 0L)),
                                new Reference(BIGINT, "$col_1"))),
                new Constant(BIGINT, null));
        Map<Symbol, Integer> layout = ImmutableMap.of(
                new Symbol(BIGINT, "$col_0"), 0,
                new Symbol(BIGINT, "$col_1"), 1);
        PageProjection compiled = FUNCTION_RESOLUTION.getPageFunctionCompiler()
                .compileProjection(projection, layout, SQL_STANDARD, Optional.empty())
                .get();

        TestingSourcePage noneTaken = new TestingSourcePage(3, createLongsBlock(1L, 2L, 3L), createLongsBlock(200L, 201L, 202L));
        Block result = compiled.project(SESSION, compiled.getInputChannels().getInputChannels(noneTaken), SelectedPositions.positionsRange(0, 3));
        assertThat(result.isNull(0)).isTrue();
        assertThat(noneTaken.wasLoaded(0)).isTrue();
        assertThat(noneTaken.wasLoaded(1)).isFalse();

        TestingSourcePage someTaken = new TestingSourcePage(3, createLongsBlock(-1L, 200L, 3L), createLongsBlock(200L, 201L, 202L));
        result = compiled.project(SESSION, compiled.getInputChannels().getInputChannels(someTaken), SelectedPositions.positionsRange(0, 3));
        assertThat(BIGINT.getLong(result, 0)).isEqualTo(200L);
        assertThat(BIGINT.getLong(result, 1)).isEqualTo(201L);
        assertThat(result.isNull(2)).isTrue();
        assertThat(someTaken.wasLoaded(1)).isTrue();
    }

    @Test
    public void testProjectionInterruption()
    {
        AtomicInteger invocations = new AtomicInteger();
        MethodHandle handle = insertArguments(
                methodHandle(TestPageFunctionCompiler.class, "interruptAfterTwoPositions", AtomicInteger.class, long.class),
                0,
                invocations);
        TestingFunctionResolution functionResolution = new TestingFunctionResolution(
                InternalFunctionBundle.builder()
                        .function(new HiddenFunction("test_interrupt_projection", BIGINT, handle, ImmutableList.of(BIGINT)))
                        .build());

        ResolvedFunction function = functionResolution.resolveFunction("test_interrupt_projection", fromTypes(BIGINT));
        PageProjection projection = functionResolution.getPageFunctionCompiler()
                .compileProjection(
                        call(function, new Reference(BIGINT, "$col_0")),
                        CHANNEL_ZERO_LAYOUT,
                        SQL_STANDARD,
                        Optional.empty())
                .get();

        int totalPositions = INTERRUPT_CHECK_INTERVAL * 2 + 50;
        Page page = new Page(createLongSequenceBlock(0, totalPositions * 2));

        // Pre-existing interrupt aborts before evaluating row 0
        Thread.currentThread().interrupt();
        assertInterrupted(() -> project(projection, page, SelectedPositions.positionsRange(0, totalPositions)));
        assertThat(invocations.get()).isEqualTo(0);

        // Range-based loop stops at the end of the current strip after interruption
        assertInterrupted(() -> project(projection, page, SelectedPositions.positionsRange(0, totalPositions)));
        assertThat(invocations.get()).isEqualTo(INTERRUPT_CHECK_INTERVAL);

        // Positions-list loop stops at the end of the current strip after interruption
        int[] evenPositions = IntStream.range(0, totalPositions).map(index -> index * 2).toArray();
        invocations.set(0);
        assertInterrupted(() -> project(projection, page, SelectedPositions.positionsList(evenPositions, 0, evenPositions.length)));
        assertThat(invocations.get()).isEqualTo(INTERRUPT_CHECK_INTERVAL);

        // Batch smaller than INTERRUPT_CHECK_INTERVAL still throws on interruption at end of strip
        invocations.set(0);
        assertInterrupted(() -> project(projection, page, SelectedPositions.positionsRange(0, 6)));
        assertThat(invocations.get()).isEqualTo(6);

        // Subsequent evaluation after clearing interrupt status remains usable
        invocations.set(10);
        Block result = project(projection, new Page(createLongSequenceBlock(10, 12)), SelectedPositions.positionsRange(0, 2));
        assertBlockValues(result, 11L, 12L);
    }

    @Test
    public void testFilterInterruption()
    {
        AtomicInteger invocations = new AtomicInteger();
        MethodHandle handle = insertArguments(
                methodHandle(TestPageFunctionCompiler.class, "interruptFilterAfterTwoPositions", AtomicInteger.class, long.class),
                0,
                invocations);
        TestingFunctionResolution functionResolution = new TestingFunctionResolution(
                InternalFunctionBundle.builder()
                        .function(new HiddenFunction("test_interrupt_filter", BOOLEAN, handle, ImmutableList.of(BIGINT)))
                        .build());

        ResolvedFunction function = functionResolution.resolveFunction("test_interrupt_filter", fromTypes(BIGINT));
        PageFilter filter = functionResolution.getPageFunctionCompiler()
                .compileFilter(
                        call(function, new Reference(BIGINT, "$col_0")),
                        CHANNEL_ZERO_LAYOUT,
                        SQL_STANDARD,
                        Optional.empty())
                .get();

        int totalPositions = INTERRUPT_CHECK_INTERVAL * 2 + 50;
        SourcePage inputPage = filter.getInputChannels().getInputChannels(SourcePage.create(new Page(createLongSequenceBlock(0, totalPositions * 2))));

        // Pre-existing interrupt aborts before evaluating row 0
        Thread.currentThread().interrupt();
        assertInterrupted(() -> filter.filter(SESSION, inputPage, SelectedPositions.positionsRange(0, totalPositions)));
        assertThat(invocations.get()).isEqualTo(0);

        // Range-based loop stops at the end of the current strip after interruption
        assertInterrupted(() -> filter.filter(SESSION, inputPage, SelectedPositions.positionsRange(0, totalPositions)));
        assertThat(invocations.get()).isEqualTo(INTERRUPT_CHECK_INTERVAL);

        // Positions-list loop stops at the end of the current strip after interruption
        int[] evenPositions = IntStream.range(0, totalPositions).map(index -> index * 2).toArray();
        invocations.set(0);
        assertInterrupted(() -> filter.filter(SESSION, inputPage, SelectedPositions.positionsList(evenPositions, 0, evenPositions.length)));
        assertThat(invocations.get()).isEqualTo(INTERRUPT_CHECK_INTERVAL);

        // Page smaller than INTERRUPT_CHECK_INTERVAL still throws on interruption at end of strip
        invocations.set(0);
        assertInterrupted(() -> filter.filter(SESSION, inputPage, SelectedPositions.positionsRange(0, 6)));
        assertThat(invocations.get()).isEqualTo(6);

        invocations.set(10);
        SourcePage smallPage = filter.getInputChannels().getInputChannels(SourcePage.create(new Page(createLongSequenceBlock(0, 4))));
        assertThat(filter.filter(SESSION, smallPage).size()).isEqualTo(4);
    }

    @Test
    public void testStripMinedProjectionBoundaries()
    {
        PageProjection projection = FUNCTION_RESOLUTION.getPageFunctionCompiler()
                .compileProjection(ADD_10_EXPRESSION, CHANNEL_ZERO_LAYOUT, SQL_STANDARD, Optional.empty(), false)
                .get();
        assertThat(projection).isInstanceOf(GeneratedPageProjection.class);

        int offset = 37;
        int[] boundarySizes = {
                0,
                1,
                INTERRUPT_CHECK_INTERVAL - 1,
                INTERRUPT_CHECK_INTERVAL,
                INTERRUPT_CHECK_INTERVAL + 1,
                INTERRUPT_CHECK_INTERVAL * 2,
                (INTERRUPT_CHECK_INTERVAL * 2) + 50,
        };
        int maxSize = (INTERRUPT_CHECK_INTERVAL * 2) + 50;
        Page page = new Page(createLongSequenceBlock(100, 100 + ((offset + maxSize) * 4)));

        for (int size : boundarySizes) {
            Block rangeResult = project(projection, page, SelectedPositions.positionsRange(offset, size));
            assertBlockEquals(BIGINT, rangeResult, createLongSequenceBlock(110 + offset, 110 + offset + size));

            int[] positions = new int[offset + size + 19];
            Arrays.fill(positions, -1);
            for (int index = 0; index < size; index++) {
                positions[offset + index] = (index * 3) + (index % 2) + 7;
            }
            Block listResult = project(projection, page, SelectedPositions.positionsList(positions, offset, size));
            long[] expected = IntStream.range(0, size)
                    .mapToLong(index -> 100L + positions[offset + index] + 10L)
                    .toArray();
            assertBlockEquals(BIGINT, listResult, createLongBlockPage(expected).getBlock(0));
        }
    }

    @Test
    public void testStripMinedFilterBoundaries()
    {
        Expression moduloThreeEqualsZero = comparison(
                EQUAL,
                call(
                        FUNCTION_RESOLUTION.resolveOperator(MODULO, ImmutableList.of(BIGINT, BIGINT)),
                        new Reference(BIGINT, "$col_0"),
                        new Constant(BIGINT, 3L)),
                new Constant(BIGINT, 0L));
        PageFilter filter = FUNCTION_RESOLUTION.getPageFunctionCompiler()
                .compileFilter(moduloThreeEqualsZero, CHANNEL_ZERO_LAYOUT, SQL_STANDARD, Optional.empty())
                .get();

        int offset = 37;
        int[] boundarySizes = {
                0,
                1,
                INTERRUPT_CHECK_INTERVAL - 1,
                INTERRUPT_CHECK_INTERVAL,
                INTERRUPT_CHECK_INTERVAL + 1,
                INTERRUPT_CHECK_INTERVAL * 2,
                (INTERRUPT_CHECK_INTERVAL * 2) + 50,
        };
        int maxSize = (INTERRUPT_CHECK_INTERVAL * 2) + 50;
        Block block = createLongSequenceBlock(100, 100 + ((offset + maxSize) * 4));
        SourcePage inputPage = filter.getInputChannels().getInputChannels(SourcePage.create(new Page(block)));

        for (int size : boundarySizes) {
            SelectedPositions rangeSelected = filter.filter(SESSION, inputPage, SelectedPositions.positionsRange(offset, size));
            int[] actualRangePositions = IntStream.range(0, rangeSelected.size()).map(rangeSelected::position).toArray();
            int[] expectedRangePositions = IntStream.range(offset, offset + size)
                    .filter(position -> BIGINT.getLong(block, position) % 3 == 0)
                    .toArray();
            assertThat(actualRangePositions).isEqualTo(expectedRangePositions);

            int[] positions = new int[offset + size + 19];
            Arrays.fill(positions, -1);
            for (int index = 0; index < size; index++) {
                positions[offset + index] = (index * 3) + (index % 2) + 7;
            }
            SelectedPositions listSelected = filter.filter(SESSION, inputPage, SelectedPositions.positionsList(positions, offset, size));
            int[] actualListPositions = IntStream.range(0, listSelected.size()).map(listSelected::position).toArray();
            int[] expectedListPositions = IntStream.range(0, size)
                    .map(index -> positions[offset + index])
                    .filter(position -> BIGINT.getLong(block, position) % 3 == 0)
                    .toArray();
            assertThat(actualListPositions).isEqualTo(expectedListPositions);
        }
    }

    private static void assertInterrupted(ThrowingCallable callable)
    {
        try {
            assertTrinoExceptionThrownBy(callable)
                    .hasErrorCode(GENERIC_INTERNAL_ERROR)
                    .hasMessage("Page processing was interrupted");
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
        }
        finally {
            Thread.interrupted();
        }
    }

    public static long interruptAfterTwoPositions(AtomicInteger invocations, long value)
    {
        if (invocations.incrementAndGet() == 3) {
            Thread.currentThread().interrupt();
        }
        return value + 1;
    }

    public static boolean interruptFilterAfterTwoPositions(AtomicInteger invocations, long value)
    {
        if (invocations.incrementAndGet() == 3) {
            Thread.currentThread().interrupt();
        }
        return value >= 0;
    }

    @Test
    public void testColumnarCastDispatch()
    {
        PageFunctionCompiler compiler = FUNCTION_RESOLUTION.getPageFunctionCompiler();
        Type varchar4 = createVarcharType(4);
        Type varchar10 = createVarcharType(10);

        // REINTERPRET column cast compiles directly to InputPageProjection
        Expression reinterpretColumn = cast(
                FUNCTION_RESOLUTION.getPlannerContext().getTypeManager(),
                SQL_STANDARD,
                new Reference(varchar4, "x"),
                varchar10);
        PageProjection reinterpretProjection = compiler.compileProjection(
                        reinterpretColumn,
                        ImmutableMap.of(new Symbol(varchar4, "x"), 0),
                        SQL_STANDARD,
                        Optional.empty())
                .get();
        assertThat(reinterpretProjection).isInstanceOf(InputPageProjection.class);

        // CAST(NULL AS varchar(4)) compiles to ConstantPageProjection of target type
        PageProjection nullCastProjection = compiler.compileProjection(
                        new Cast(constantNull(UNKNOWN), varchar4),
                        ImmutableMap.of(),
                        SQL_STANDARD,
                        Optional.empty())
                .get();
        assertThat(nullCastProjection).isInstanceOf(ConstantPageProjection.class);
        Block nullCastResult = nullCastProjection.project(SESSION, SourcePage.create(new Page(2)), SelectedPositions.positionsRange(0, 2));
        assertThat(nullCastResult.getPositionCount()).isEqualTo(2);
        assertThat(nullCastResult.isNull(0)).isTrue();
        assertThat(nullCastResult.isNull(1)).isTrue();

        // REINTERPRET constant cast compiles to ConstantPageProjection of target type
        Expression reinterpretConstant = cast(
                FUNCTION_RESOLUTION.getPlannerContext().getTypeManager(),
                SQL_STANDARD,
                new Constant(varchar4, utf8Slice("abc")),
                varchar10);
        PageProjection constantProjection = compiler.compileProjection(
                        reinterpretConstant,
                        ImmutableMap.of(),
                        SQL_STANDARD,
                        Optional.empty())
                .get();
        assertThat(constantProjection).isInstanceOf(ConstantPageProjection.class);
        Block constantResult = constantProjection.project(SESSION, SourcePage.create(new Page(2)), SelectedPositions.positionsRange(0, 2));
        assertThat(constantResult.getPositionCount()).isEqualTo(2);
        assertThat(varchar10.getSlice(constantResult, 0)).isEqualTo(utf8Slice("abc"));
        assertThat(varchar10.getSlice(constantResult, 1)).isEqualTo(utf8Slice("abc"));

        // CONVERT cast with a columnar implementation compiles to ColumnarScalarFunctionPageProjection
        Expression convertColumn = cast(
                FUNCTION_RESOLUTION.getPlannerContext().getTypeManager(),
                SQL_STANDARD,
                new Reference(varchar10, "x"),
                varchar4);
        PageProjection convertProjection = compiler.compileProjection(
                        convertColumn,
                        ImmutableMap.of(new Symbol(varchar10, "x"), 0),
                        SQL_STANDARD,
                        Optional.empty())
                .get();
        assertThat(convertProjection).isInstanceOf(ColumnarScalarFunctionPageProjection.class);

        // CONVERT cast without a columnar implementation falls back to GeneratedPageProjection
        Expression unsupportedConvert = cast(
                FUNCTION_RESOLUTION.getPlannerContext().getTypeManager(),
                SQL_STANDARD,
                new Reference(VARCHAR, "x"),
                BIGINT);
        PageProjection generatedProjection = compiler.compileProjection(
                        unsupportedConvert,
                        ImmutableMap.of(new Symbol(VARCHAR, "x"), 0),
                        SQL_STANDARD,
                        Optional.empty())
                .get();
        assertThat(generatedProjection).isInstanceOf(GeneratedPageProjection.class);
    }

    @Test
    public void testNestedFieldReferenceFilterAndProjection()
    {
        RowType innerRowType = RowType.anonymous(ImmutableList.of(VARCHAR, BIGINT, BOOLEAN));
        RowType middleRowType = RowType.anonymous(ImmutableList.of(BIGINT, innerRowType));
        RowType outerRowType = RowType.anonymous(ImmutableList.of(VARCHAR, middleRowType));
        Map<Symbol, Integer> layout = ImmutableMap.of(new Symbol(outerRowType, "r"), 0);

        Reference rowReference = new Reference(outerRowType, "r");
        FieldReference outerString = new FieldReference(rowReference, 0);
        FieldReference middle = new FieldReference(rowReference, 1);
        FieldReference inner = new FieldReference(middle, 1);
        FieldReference leafString = new FieldReference(inner, 0);
        FieldReference leafNumber = new FieldReference(inner, 1);
        FieldReference leafFlag = new FieldReference(inner, 2);

        // 8 raw rows (index 0 and 7 are padding so getRegion(1, 6) tests non-zero offsetBase):
        //   raw 0: padding
        //   raw 1 (visible 0): ("match", (100, ("match", 20, true)))   -- leafString == outerString
        //   raw 2 (visible 1): ("other", (150, ("match", 5, false)))   -- both non-null and unequal
        //   raw 3 (visible 2): ("other", (200, (null, null, false)))   -- null leaf
        //   raw 4 (visible 3): ("other", (300, null))                  -- null inner row
        //   raw 5 (visible 4): ("other", null)                         -- null middle row
        //   raw 6 (visible 5): null                                    -- null outer row
        //   raw 7: padding
        Block leafStringBlock = createStringsBlock("pad0", "match", "match", null, null, null, null, "pad7");
        Block leafNumberBlock = createLongsBlock(0L, 20L, 5L, null, null, null, null, 0L);
        Block leafFlagBlock = createBooleansBlock(false, true, false, false, null, null, null, false);
        // inner valid at raw 0, 1, 2, 3, 7 -> 0b10001111
        RowBlock innerBlock = RowBlock.fromNotNullSuppressedFieldBlocks(
                8,
                Optional.of(new long[] {0b10001111}),
                new Block[] {leafStringBlock, leafNumberBlock, leafFlagBlock});

        Block middleNumberBlock = createLongsBlock(0L, 100L, 150L, 200L, 300L, null, null, 0L);
        // middle valid at raw 0, 1, 2, 3, 4, 7 -> 0b10011111
        RowBlock middleBlock = RowBlock.fromNotNullSuppressedFieldBlocks(
                8,
                Optional.of(new long[] {0b10011111}),
                new Block[] {middleNumberBlock, innerBlock});

        Block outerStringBlock = createStringsBlock("pad0", "match", "other", "other", "other", "other", null, "pad7");
        // outer valid at raw 0, 1, 2, 3, 4, 5, 7 -> 0b10111111
        RowBlock fullOuterBlock = RowBlock.fromNotNullSuppressedFieldBlocks(
                8,
                Optional.of(new long[] {0b10111111}),
                new Block[] {outerStringBlock, middleBlock});

        RowBlock slicedOuterBlock = fullOuterBlock.getRegion(1, 6);

        // Sliced DictionaryBlock wrapping a RowBlock whose child field blocks are regions with non-zero startOffset
        RowBlock innerRegion = innerBlock.getRegion(1, 7);
        // middle valid at 0, 1, 2, 3, 6 -> 0b1001111
        RowBlock middleWithRegionField = RowBlock.fromNotNullSuppressedFieldBlocks(
                7,
                Optional.of(new long[] {0b1001111}),
                new Block[] {middleNumberBlock.getRegion(1, 7), innerRegion});
        // outer valid at 0, 1, 2, 3, 4, 6 -> 0b1011111
        RowBlock outerWithRegionFields = RowBlock.fromNotNullSuppressedFieldBlocks(
                7,
                Optional.of(new long[] {0b1011111}),
                new Block[] {outerStringBlock.getRegion(1, 7), middleWithRegionField});
        Block slicedDictionaryOuter = DictionaryBlock.create(8, outerWithRegionFields, new int[] {6, 0, 1, 2, 3, 4, 5, 6}).getRegion(1, 6);

        // Encodings below the root: dictionary-encoded middle row over a sliced RowBlock, and dictionary-encoded VARCHAR leaf
        Block leafStringDictionary = DictionaryBlock.create(
                8,
                createStringsBlock("pad0", "match", null, "pad7"),
                new int[] {0, 1, 1, 2, 2, 2, 2, 3});
        // inner valid at raw 0, 1, 2, 3, 7 -> 0b10001111
        RowBlock innerWithDictionaryLeaf = RowBlock.fromNotNullSuppressedFieldBlocks(
                8,
                Optional.of(new long[] {0b10001111}),
                new Block[] {leafStringDictionary, leafNumberBlock, leafFlagBlock});
        // middle valid at raw 0, 1, 2, 3, 4, 7 -> 0b10011111
        RowBlock middleWithDictionaryLeaf = RowBlock.fromNotNullSuppressedFieldBlocks(
                8,
                Optional.of(new long[] {0b10011111}),
                new Block[] {middleNumberBlock, innerWithDictionaryLeaf});
        Block dictionaryMiddleBlock = DictionaryBlock.create(
                6,
                middleWithDictionaryLeaf.getRegion(1, 6),
                new int[] {0, 1, 2, 3, 4, 5});
        // outer valid at 0, 1, 2, 3, 4 -> 0b011111
        Block nestedEncodedOuter = RowBlock.fromNotNullSuppressedFieldBlocks(
                6,
                Optional.of(new long[] {0b011111}),
                new Block[] {outerStringBlock.getRegion(1, 6), dictionaryMiddleBlock});

        // Compile expressions once and verify across plain, sliced, and nested dictionary encodings
        PageFunctionCompiler compiler = FUNCTION_RESOLUTION.getPageFunctionCompiler();
        PageFilter stringEqualsLiteralFilter = compiler.compileFilter(
                comparison(EQUAL, leafString, new Constant(VARCHAR, utf8Slice("match"))),
                layout,
                SQL_STANDARD,
                Optional.empty()).get();
        PageFilter twoFieldEqualsFilter = compiler.compileFilter(
                comparison(EQUAL, leafString, outerString),
                layout,
                SQL_STANDARD,
                Optional.empty()).get();
        PageFilter compoundFilter = compiler.compileFilter(
                new Logical(Logical.Operator.AND, ImmutableList.of(
                        comparison(GREATER_THAN, leafNumber, new Constant(BIGINT, 10L)),
                        leafFlag)),
                layout,
                SQL_STANDARD,
                Optional.empty()).get();
        PageFilter leafIsNullFilter = compiler.compileFilter(new IsNull(leafString), layout, SQL_STANDARD, Optional.empty()).get();
        PageFilter leafIdenticalNullFilter = compiler.compileFilter(
                comparison(IDENTICAL, leafString, constantNull(VARCHAR)),
                layout,
                SQL_STANDARD,
                Optional.empty()).get();
        PageFilter innerIsNullFilter = compiler.compileFilter(new IsNull(inner), layout, SQL_STANDARD, Optional.empty()).get();
        PageFilter outerIsNullFilter = compiler.compileFilter(new IsNull(rowReference), layout, SQL_STANDARD, Optional.empty()).get();

        // REINTERPRET cast at root and in the middle of the dereference chain
        RowType renamedOuterType = RowType.from(ImmutableList.of(
                RowType.field("s", VARCHAR),
                RowType.field("m", middleRowType)));
        RowType renamedMiddleType = RowType.from(ImmutableList.of(
                RowType.field("p", BIGINT),
                RowType.field("i", innerRowType)));
        Expression reinterpretRootExpression = new FieldReference(
                new FieldReference(
                        new FieldReference(
                                cast(FUNCTION_RESOLUTION.getPlannerContext().getTypeManager(), SQL_STANDARD, rowReference, renamedOuterType),
                                1),
                        1),
                0);
        PageFilter reinterpretRootFilter = compiler.compileFilter(
                comparison(EQUAL, reinterpretRootExpression, new Constant(VARCHAR, utf8Slice("match"))),
                layout,
                SQL_STANDARD,
                Optional.empty()).get();
        Expression reinterpretMiddleExpression = new FieldReference(
                new FieldReference(
                        cast(FUNCTION_RESOLUTION.getPlannerContext().getTypeManager(), SQL_STANDARD, middle, renamedMiddleType),
                        1),
                1);
        PageProjection reinterpretMiddleProjection = compiler.compileProjection(
                call(FUNCTION_RESOLUTION.resolveOperator(ADD, ImmutableList.of(BIGINT, BIGINT)), reinterpretMiddleExpression, new Constant(BIGINT, 1L)),
                layout,
                SQL_STANDARD,
                Optional.empty()).get();

        PageProjection addProjection = compiler.compileProjection(
                call(FUNCTION_RESOLUTION.resolveOperator(ADD, ImmutableList.of(BIGINT, BIGINT)), leafNumber, new Constant(BIGINT, 10L)),
                layout,
                SQL_STANDARD,
                Optional.empty()).get();
        PageProjection concatProjection = compiler.compileProjection(
                call(FUNCTION_RESOLUTION.resolveFunction("concat", fromTypes(VARCHAR, VARCHAR)), leafString, new Constant(VARCHAR, utf8Slice("_x"))),
                layout,
                SQL_STANDARD,
                Optional.empty()).get();
        PageProjection coalesceInnerRowProjection = compiler.compileProjection(
                new Coalesce(inner, new Row(ImmutableList.of(new Constant(VARCHAR, utf8Slice("fallback")), new Constant(BIGINT, -1L), new Constant(BOOLEAN, false)), innerRowType)),
                layout,
                SQL_STANDARD,
                Optional.empty()).get();

        Map<String, Block> encodedBlocks = ImmutableMap.of(
                "plain", slicedOuterBlock.copyRegion(0, 6),
                "sliced", slicedOuterBlock,
                "sliced_dictionary", slicedDictionaryOuter,
                "nested_dictionary_middle_and_leaf", nestedEncodedOuter);

        for (Map.Entry<String, Block> entry : encodedBlocks.entrySet()) {
            String encoding = entry.getKey();
            Page page = new Page(entry.getValue());

            assertThat(filterPositions(stringEqualsLiteralFilter, page)).as(encoding).containsExactly(0, 1);
            assertThat(filterPositions(twoFieldEqualsFilter, page)).as(encoding).containsExactly(0);
            assertThat(filterPositions(compoundFilter, page)).as(encoding).containsExactly(0);
            assertThat(filterPositions(reinterpretRootFilter, page)).as(encoding).containsExactly(0, 1);
            assertThat(filterPositions(leafIsNullFilter, page)).as(encoding).containsExactly(2, 3, 4, 5);
            assertThat(filterPositions(leafIdenticalNullFilter, page)).as(encoding).containsExactly(2, 3, 4, 5);
            assertThat(filterPositions(innerIsNullFilter, page)).as(encoding).containsExactly(3, 4, 5);
            assertThat(filterPositions(outerIsNullFilter, page)).as(encoding).containsExactly(5);

            Block addResult = project(addProjection, page, SelectedPositions.positionsRange(0, 6));
            assertBlockValues(addResult, 30L, 15L, null, null, null, null);

            Block reinterpretResult = project(reinterpretMiddleProjection, page, SelectedPositions.positionsRange(0, 6));
            assertBlockValues(reinterpretResult, 21L, 6L, null, null, null, null);

            Block concatResult = project(concatProjection, page, SelectedPositions.positionsRange(0, 6));
            assertBlockEquals(VARCHAR, concatResult, createStringsBlock("match_x", "match_x", null, null, null, null));

            Block coalesceInnerRowResult = project(coalesceInnerRowProjection, page, SelectedPositions.positionsRange(0, 6));
            assertThat(innerRowType.getObjectValue(coalesceInnerRowResult, 0)).as(encoding).isEqualTo(ImmutableList.of("match", 20L, true));
            assertThat(innerRowType.getObjectValue(coalesceInnerRowResult, 1)).as(encoding).isEqualTo(ImmutableList.of("match", 5L, false));
            assertThat(innerRowType.getObjectValue(coalesceInnerRowResult, 2)).as(encoding).isEqualTo(Arrays.asList(null, null, false));
            assertThat(innerRowType.getObjectValue(coalesceInnerRowResult, 3)).as(encoding).isEqualTo(ImmutableList.of("fallback", -1L, false));
            assertThat(innerRowType.getObjectValue(coalesceInnerRowResult, 4)).as(encoding).isEqualTo(ImmutableList.of("fallback", -1L, false));
            assertThat(innerRowType.getObjectValue(coalesceInnerRowResult, 5)).as(encoding).isEqualTo(ImmutableList.of("fallback", -1L, false));
        }

        // Nested RLE null row as the middle field (e.g. an all-null struct column batch from ORC or Parquet)
        Block rleNullMiddle = RunLengthEncodedBlock.create(middleRowType, null, 3);
        Block outerWithRleNullMiddle = RowBlock.fromFieldBlocks(3, new Block[] {createStringsBlock("a", "b", "c"), rleNullMiddle});
        Page rleNullMiddlePage = new Page(outerWithRleNullMiddle);
        assertThat(filterPositions(stringEqualsLiteralFilter, rleNullMiddlePage)).isEmpty();
        assertThat(filterPositions(leafIsNullFilter, rleNullMiddlePage)).containsExactly(0, 1, 2);
        assertThat(filterPositions(leafIdenticalNullFilter, rleNullMiddlePage)).containsExactly(0, 1, 2);
        assertBlockValues(project(addProjection, rleNullMiddlePage, SelectedPositions.positionsRange(0, 3)), null, null, null);

        // RunLengthEncodedBlock wrapping non-null and null outer rows
        Block nonNullRle = RunLengthEncodedBlock.create(slicedOuterBlock.getRegion(0, 1), 3);
        Block nullRle = RunLengthEncodedBlock.create(slicedOuterBlock.getRegion(5, 1), 3);
        assertThat(filterPositions(stringEqualsLiteralFilter, new Page(nonNullRle))).containsExactly(0, 1, 2);
        assertThat(filterPositions(stringEqualsLiteralFilter, new Page(nullRle))).isEmpty();
        assertThat(filterPositions(leafIsNullFilter, new Page(nonNullRle))).isEmpty();
        assertThat(filterPositions(leafIsNullFilter, new Page(nullRle))).containsExactly(0, 1, 2);
        assertThat(filterPositions(leafIdenticalNullFilter, new Page(nonNullRle))).isEmpty();
        assertThat(filterPositions(leafIdenticalNullFilter, new Page(nullRle))).containsExactly(0, 1, 2);
        assertBlockValues(project(addProjection, new Page(nonNullRle), SelectedPositions.positionsRange(0, 3)), 30L, 30L, 30L);
        assertBlockValues(project(addProjection, new Page(nullRle), SelectedPositions.positionsRange(0, 3)), null, null, null);
    }

    @Test
    public void testNonInputRootedNestedFieldReference()
    {
        RowType innerRowType = RowType.anonymous(ImmutableList.of(VARCHAR, BIGINT));
        RowType outerRowType = RowType.anonymous(ImmutableList.of(innerRowType));
        Map<Symbol, Integer> layout = ImmutableMap.of(
                new Symbol(outerRowType, "r1"), 0,
                new Symbol(outerRowType, "r2"), 1);
        Reference r1Reference = new Reference(outerRowType, "r1");

        // r1: [(("a", 10)), null, (null)]
        // r2: [(("b", 20)), (("fallback", 99)), (("unused", 30))]
        RowBlock inner1 = RowBlock.fromNotNullSuppressedFieldBlocks(
                3,
                Optional.of(new long[] {0b001}),
                new Block[] {createStringsBlock("a", null, null), createLongsBlock(10L, null, null)});
        RowBlock r1 = RowBlock.fromNotNullSuppressedFieldBlocks(
                3,
                Optional.of(new long[] {0b101}),
                new Block[] {inner1});

        RowBlock inner2 = RowBlock.fromFieldBlocks(
                3,
                new Block[] {createStringsBlock("b", "fallback", "unused"), createLongsBlock(20L, 99L, 30L)});
        RowBlock r2 = RowBlock.fromFieldBlocks(3, new Block[] {inner2});

        // COALESCE(r1, r2).inner.str (non-InputReferenceNode root)
        Expression coalesceBase = new Coalesce(r1Reference, new Reference(outerRowType, "r2"));
        Expression coalesceLeafString = new FieldReference(new FieldReference(coalesceBase, 0), 0);
        PageProjection coalesceProjection = FUNCTION_RESOLUTION.getPageFunctionCompiler()
                .compileProjection(coalesceLeafString, layout, SQL_STANDARD, Optional.empty())
                .get();

        Block coalesceResult = project(coalesceProjection, new Page(r1, r2), SelectedPositions.positionsRange(0, 3));
        assertBlockEquals(VARCHAR, coalesceResult, createStringsBlock("a", "fallback", null));

        // LET x = r1 IN x.inner.num + 1 (Let-bound SqlRow root)
        Symbol letSymbol = new Symbol(outerRowType, "x");
        Reference letVariable = letSymbol.toSymbolReference();
        Expression letExpression = new Let(
                letSymbol,
                r1Reference,
                call(
                        FUNCTION_RESOLUTION.resolveOperator(ADD, ImmutableList.of(BIGINT, BIGINT)),
                        new FieldReference(new FieldReference(letVariable, 0), 1),
                        new Constant(BIGINT, 1L)));
        PageProjection letProjection = FUNCTION_RESOLUTION.getPageFunctionCompiler()
                .compileProjection(letExpression, layout, SQL_STANDARD, Optional.empty())
                .get();
        Block letResult = project(letProjection, new Page(r1), SelectedPositions.positionsRange(0, 3));
        assertBlockValues(letResult, 11L, null, null);
    }

    @Test
    public void testNestedFieldReferenceTemplateReuse()
    {
        RowType innerRowType = RowType.anonymous(ImmutableList.of(BIGINT));
        RowType outerRowType = RowType.anonymous(ImmutableList.of(innerRowType));
        Map<Symbol, Integer> layout = ImmutableMap.of(new Symbol(outerRowType, "r"), 0);
        FieldReference leafNumber = new FieldReference(new FieldReference(new Reference(outerRowType, "r"), 0), 0);

        PageFunctionCompiler compiler = FUNCTION_RESOLUTION.getPageFunctionCompiler(100);
        PageFilter greaterThan10 = compiler.compileFilter(comparison(GREATER_THAN, leafNumber, new Constant(BIGINT, 10L)), layout, SQL_STANDARD, Optional.empty()).get();
        PageFilter greaterThan20 = compiler.compileFilter(comparison(GREATER_THAN, leafNumber, new Constant(BIGINT, 20L)), layout, SQL_STANDARD, Optional.empty()).get();

        RowBlock inner = RowBlock.fromFieldBlocks(3, new Block[] {createLongsBlock(5L, 15L, 25L)});
        Page page = new Page(RowBlock.fromFieldBlocks(3, new Block[] {inner}));
        assertThat(filterPositions(greaterThan10, page)).containsExactly(1, 2);
        assertThat(filterPositions(greaterThan20, page)).containsExactly(2);

        assertThat(compiler.getFilterTemplateCache().getRequestCount()).isEqualTo(2);
        assertThat(compiler.getFilterTemplateCache().size()).isEqualTo(1);
        assertThat(compiler.getFilterTemplateCache().getHitRate()).isEqualTo(0.5);
    }

    private static int[] filterPositions(PageFilter filter, Page page)
    {
        SourcePage inputPage = filter.getInputChannels().getInputChannels(SourcePage.create(page));
        SelectedPositions selected = filter.filter(SESSION, inputPage);
        if (selected.isList()) {
            return Arrays.copyOfRange(selected.getPositions(), selected.getOffset(), selected.getOffset() + selected.size());
        }
        return IntStream.range(selected.getOffset(), selected.getOffset() + selected.size()).toArray();
    }

    private static Page createLongBlockPage(long... values)
    {
        BlockBuilder builder = BIGINT.createFixedSizeBlockBuilder(values.length);
        for (long value : values) {
            BIGINT.writeLong(builder, value);
        }
        return new Page(builder.build());
    }

    private static Page createPageWithDataAtChannel2(long... values)
    {
        Page data = createLongBlockPage(values);
        return new Page(createRepeatedValuesBlock(0L, values.length), createRepeatedValuesBlock(0L, values.length), data.getBlock(0));
    }

    private static Page createSingleArrayPage(ArrayType arrayType, long... values)
    {
        ArrayBlockBuilder builder = arrayType.createBlockBuilder(null, 1);
        builder.buildEntry(elementBuilder -> {
            for (long value : values) {
                BIGINT.writeLong(elementBuilder, value);
            }
        });
        return new Page(builder.build());
    }

    private static Page createSingleLongMapPage(MapType mapType, long key, long value)
    {
        MapBlockBuilder builder = mapType.createBlockBuilder(null, 1);
        builder.buildEntry((keyBuilder, valueBuilder) -> {
            BIGINT.writeLong(keyBuilder, key);
            BIGINT.writeLong(valueBuilder, value);
        });
        return new Page(builder.build());
    }

    private static Page createSingleHiddenValueMapPage(MapType mapType, Type hiddenType, long key, Object value)
    {
        MapBlockBuilder builder = mapType.createBlockBuilder(null, 1);
        builder.buildEntry((keyBuilder, valueBuilder) -> {
            BIGINT.writeLong(keyBuilder, key);
            hiddenType.writeObject(valueBuilder, value);
        });
        return new Page(builder.build());
    }

    private static TestingFunctionResolution createFunctionResolution(Type hiddenType, SqlScalarFunction... functions)
    {
        TransactionManager transactionManager = createTestTransactionManager();
        InternalFunctionBundle.InternalFunctionBundleBuilder functionBundle = InternalFunctionBundle.builder();
        for (SqlScalarFunction function : functions) {
            functionBundle.function(function);
        }
        PlannerContext plannerContext = plannerContextBuilder()
                .withTransactionManager(transactionManager)
                .addType(hiddenType)
                .addFunctions(functionBundle.build())
                .build();
        return new TestingFunctionResolution(transactionManager, plannerContext);
    }

    private static Object createHiddenValue(HiddenFunctions hiddenFunctions)
    {
        try {
            return hiddenFunctions.constructor().invoke();
        }
        catch (Throwable e) {
            throw new RuntimeException(e);
        }
    }

    @Test
    public void testPrivateJavaInstanceFactory()
    {
        HiddenFunctions hiddenFunctions = createHiddenFunctions();
        TestingFunctionResolution functionResolution = createFunctionResolution(
                hiddenFunctions.type(),
                new HiddenFunction(
                        "test_hidden_instance_identity",
                        BIGINT,
                        hiddenFunctions.instanceIdentity(),
                        ImmutableList.of(BIGINT),
                        Optional.of(hiddenFunctions.constructor())));
        ResolvedFunction identity = functionResolution.resolveFunction("test_hidden_instance_identity", fromTypes(BIGINT));
        Reference input = new Reference(BIGINT, "$col_0");
        Map<Symbol, Integer> layout = ImmutableMap.of(new Symbol(BIGINT, "$col_0"), 0);

        PageProjection projection = functionResolution.getPageFunctionCompiler()
                .compileProjection(call(identity, input), layout, SQL_STANDARD, Optional.empty())
                .get();
        Page page = createLongBlockPage(1, 2, 3);
        assertThat(BIGINT.getLong(project(projection, page, SelectedPositions.positionsRange(0, 3)), 1)).isEqualTo(2);

        PageFilter filter = functionResolution.getPageFunctionCompiler()
                .compileFilter(comparison(GREATER_THAN, call(identity, input), new Constant(BIGINT, 1L)), layout, SQL_STANDARD, Optional.empty())
                .get();
        SourcePage inputPage = filter.getInputChannels().getInputChannels(SourcePage.create(page));
        assertThat(filter.filter(SESSION, inputPage).size()).isEqualTo(2);
    }

    @Test
    public void testNullablePrimitiveLambdaCaptures()
    {
        assertNullablePrimitiveLambdaCapture(BIGINT, createLongsBlock(null, 0L, 7L));
        assertNullablePrimitiveLambdaCapture(DOUBLE, createDoublesBlock(null, 0.0, 7.5));
        assertNullablePrimitiveLambdaCapture(BOOLEAN, createBooleansBlock(null, false, true));
    }

    private void assertNullablePrimitiveLambdaCapture(Type captureType, Block captureBlock)
    {
        Symbol capture = new Symbol(captureType, "capture");
        Symbol element = new Symbol(BIGINT, "element");
        Bind lambda = new Bind(
                ImmutableList.of(new Reference(captureType, "$col_0")),
                new Lambda(ImmutableList.of(capture, element), new IsNull(new Reference(captureType, capture.name()))));
        ArrayType inputType = new ArrayType(BIGINT);
        ResolvedFunction transform = FUNCTION_RESOLUTION.resolveFunction(
                ARRAY_TRANSFORM_NAME,
                fromTypes(inputType, new FunctionType(ImmutableList.of(BIGINT), BOOLEAN)));
        Expression expression = call(transform, new Array(BIGINT, ImmutableList.of(new Constant(BIGINT, 1L))), lambda);
        PageProjection projection = FUNCTION_RESOLUTION.getPageFunctionCompiler()
                .compileProjection(expression, ImmutableMap.of(new Symbol(captureType, "$col_0"), 0), SQL_STANDARD, Optional.empty())
                .get();

        Block result = project(projection, new Page(captureBlock), SelectedPositions.positionsRange(0, captureBlock.getPositionCount()));
        ArrayType resultType = new ArrayType(BOOLEAN);
        assertThat(resultType.getObjectValue(result, 0)).isEqualTo(ImmutableList.of(true));
        assertThat(resultType.getObjectValue(result, 1)).isEqualTo(ImmutableList.of(false));
        assertThat(resultType.getObjectValue(result, 2)).isEqualTo(ImmutableList.of(false));
    }

    @Test
    public void testWideBoxedNullableInputReference()
    {
        TestingFunctionResolution functionResolution = new TestingFunctionResolution(InternalFunctionBundle.builder()
                .function(new WideNullableFunction())
                .build());
        ResolvedFunction function = functionResolution.resolveFunction("test_wide_nullable", fromTypes(nCopies(65, BIGINT).toArray(Type[]::new)));
        ImmutableList.Builder<Expression> arguments = ImmutableList.builderWithExpectedSize(65);
        arguments.add(new Reference(BIGINT, "$col_0"));
        arguments.addAll(nCopies(64, new Constant(BIGINT, 1L)));
        PageProjection projection = functionResolution.getPageFunctionCompiler()
                .compileProjection(
                        call(function, arguments.build().toArray(Expression[]::new)),
                        ImmutableMap.of(new Symbol(BIGINT, "$col_0"), 0),
                        SQL_STANDARD,
                        Optional.empty())
                .get();

        Block input = createLongsBlock(null, 0L, 7L);
        Block result = project(projection, new Page(input), SelectedPositions.positionsRange(0, input.getPositionCount()));
        assertThat(BOOLEAN.getBoolean(result, 0)).isTrue();
        assertThat(BOOLEAN.getBoolean(result, 1)).isFalse();
        assertThat(BOOLEAN.getBoolean(result, 2)).isFalse();
    }

    @Test
    public void testStatefulCallsInDeferredExpressionsAreBoundBeforeClassDefinition()
    {
        TestingFunctionResolution functionResolution = new TestingFunctionResolution(InternalFunctionBundle.builder()
                .function(APPLY_FUNCTION)
                .function(new HiddenFunction(
                        "test_stateful_identity",
                        BIGINT,
                        methodHandle(StatefulIdentity.class, "identity", long.class),
                        ImmutableList.of(BIGINT),
                        Optional.of(constructorMethodHandle(StatefulIdentity.class))))
                .build());
        ResolvedFunction identity = functionResolution.resolveFunction("test_stateful_identity", fromTypes(BIGINT));
        Expression statefulCall = call(identity, new Constant(BIGINT, 11L));
        Symbol letValue = new Symbol(BIGINT, "let_value");
        Symbol capture = new Symbol(BIGINT, "capture");
        Symbol input = new Symbol(BIGINT, "input");
        Symbol matchValue = new Symbol(BIGINT, "match_value");
        ResolvedFunction apply = functionResolution.resolveFunction("apply", fromTypes(BIGINT, new FunctionType(ImmutableList.of(BIGINT), BIGINT)));
        ResolvedFunction add = functionResolution.resolveOperator(ADD, ImmutableList.of(BIGINT, BIGINT));

        Map<String, StatefulExpression> expressions = ImmutableMap.<String, StatefulExpression>builder()
                .put("is-null", new StatefulExpression(new IsNull(statefulCall), false, 1))
                .put("in-value", new StatefulExpression(new In(statefulCall, ImmutableList.of(new Constant(BIGINT, 11L))), true, 1))
                .put("in-test", new StatefulExpression(new In(new Constant(BIGINT, 11L), ImmutableList.of(statefulCall)), true, 1))
                .put("case-condition", new StatefulExpression(new Case(ImmutableList.of(new WhenClause(new IsNull(statefulCall), new Constant(BIGINT, 1L))), new Constant(BIGINT, 2L)), 2L, 1))
                .put("case-result", new StatefulExpression(new Case(ImmutableList.of(new WhenClause(new Constant(BOOLEAN, true), statefulCall)), new Constant(BIGINT, 0L)), 11L, 1))
                .put("case-default", new StatefulExpression(new Case(ImmutableList.of(new WhenClause(new Constant(BOOLEAN, false), new Constant(BIGINT, 0L))), statefulCall), 11L, 1))
                .put("case-skipped-result", new StatefulExpression(new Case(ImmutableList.of(new WhenClause(new Constant(BOOLEAN, false), statefulCall)), new Constant(BIGINT, 7L)), 7L, 0))
                .put("case-skipped-default", new StatefulExpression(new Case(ImmutableList.of(new WhenClause(new Constant(BOOLEAN, true), new Constant(BIGINT, 7L))), statefulCall), 7L, 0))
                .put("coalesce", new StatefulExpression(new Coalesce(new Constant(BIGINT, null), statefulCall), 11L, 1))
                .put("coalesce-skipped", new StatefulExpression(new Coalesce(new Constant(BIGINT, 7L), statefulCall), 7L, 0))
                .put("match-operand", new StatefulExpression(new Match(
                        statefulCall,
                        ImmutableList.of(new MatchClause(new Lambda(ImmutableList.of(matchValue), new Constant(BOOLEAN, true)), new Constant(BIGINT, 1L))),
                        new Constant(BIGINT, 0L)), 1L, 1))
                .put("match-result", new StatefulExpression(new Match(
                        new Constant(BIGINT, 1L),
                        ImmutableList.of(new MatchClause(new Lambda(ImmutableList.of(matchValue), new Constant(BOOLEAN, true)), statefulCall)),
                        new Constant(BIGINT, 0L)), 11L, 1))
                .put("match-default", new StatefulExpression(new Match(
                        new Constant(BIGINT, 1L),
                        ImmutableList.of(new MatchClause(new Lambda(ImmutableList.of(matchValue), new Constant(BOOLEAN, false)), new Constant(BIGINT, 0L))),
                        statefulCall), 11L, 1))
                .put("match-skipped-result", new StatefulExpression(new Match(
                        new Constant(BIGINT, 1L),
                        ImmutableList.of(new MatchClause(new Lambda(ImmutableList.of(matchValue), new Constant(BOOLEAN, false)), statefulCall)),
                        new Constant(BIGINT, 7L)), 7L, 0))
                .put("match-skipped-default", new StatefulExpression(new Match(
                        new Constant(BIGINT, 1L),
                        ImmutableList.of(new MatchClause(new Lambda(ImmutableList.of(matchValue), new Constant(BOOLEAN, true)), new Constant(BIGINT, 7L))),
                        statefulCall), 7L, 0))
                .put("dereference-row", new StatefulExpression(new FieldReference(new Row(ImmutableList.of(statefulCall), RowType.anonymous(ImmutableList.of(BIGINT))), 0), 11L, 1))
                .put("array", new StatefulExpression(new Array(BIGINT, ImmutableList.of(statefulCall)), ImmutableList.of(11L), 1))
                .put("let-value", new StatefulExpression(new Let(letValue, statefulCall, new Reference(BIGINT, letValue.name())), 11L, 1))
                .put("let-body", new StatefulExpression(new Let(letValue, new Constant(BIGINT, 1L), statefulCall), 11L, 1))
                .put("function-argument", new StatefulExpression(call(add, statefulCall, new Constant(BIGINT, 1L)), 12L, 1))
                .put("lambda-capture", new StatefulExpression(call(
                        apply,
                        new Constant(BIGINT, 1L),
                        new Bind(ImmutableList.of(statefulCall), new Lambda(ImmutableList.of(capture, input), new Reference(BIGINT, capture.name())))), 11L, 1))
                .put("lambda-body", new StatefulExpression(call(
                        apply,
                        new Constant(BIGINT, 1L),
                        new Lambda(ImmutableList.of(input), new Coalesce(new Constant(BIGINT, null), statefulCall))), 11L, 1))
                .buildOrThrow();

        expressions.forEach((name, expression) -> assertStatefulCallLifecycle(name, functionResolution, expression));
    }

    private static void assertStatefulCallLifecycle(String name, TestingFunctionResolution functionResolution, StatefulExpression testCase)
    {
        StatefulIdentity.reset();
        Supplier<PageProjection> projectionSupplier = functionResolution.getPageFunctionCompiler()
                .compileProjection(testCase.expression(), ImmutableMap.of(), SQL_STANDARD, Optional.of(name));
        assertThat(StatefulIdentity.constructions()).as("%s after compilation", name).isZero();
        assertThat(StatefulIdentity.invocations()).as("%s after compilation", name).isZero();

        PageProjection projection = projectionSupplier.get();
        assertThat(StatefulIdentity.constructions()).as("%s after projection-factory construction", name).isZero();
        assertThat(StatefulIdentity.invocations()).as("%s after projection-factory construction", name).isZero();
        SourcePage page = projection.getInputChannels().getInputChannels(SourcePage.create(new Page(3)));
        Block result = projection.project(SESSION, page, SelectedPositions.positionsRange(0, 3));
        assertThat(result.getPositionCount()).isEqualTo(3);
        for (int position = 0; position < result.getPositionCount(); position++) {
            assertThat(testCase.expression().type().getObjectValue(result, position))
                    .as("%s result at position %s", name, position)
                    .isEqualTo(testCase.expectedValue());
        }
        assertThat(StatefulIdentity.constructions()).as("%s after work-owner construction and row evaluation", name).isEqualTo(1);
        assertThat(StatefulIdentity.invocations()).as("%s after row evaluation", name).isEqualTo(3 * testCase.invocationsPerRow());
    }

    private record StatefulExpression(Expression expression, Object expectedValue, int invocationsPerRow) {}

    @Test
    public void testCaptureFreeLambdaIsReusedPerOwnerAndSession()
    {
        TestingFunctionResolution functionResolution = new TestingFunctionResolution(InternalFunctionBundle.builder()
                .function(new RecordingLambdaFunction())
                .build());
        FunctionType functionType = new FunctionType(ImmutableList.of(BIGINT), BIGINT);
        ResolvedFunction function = functionResolution.resolveFunction("test_record_lambda", fromTypes(functionType));
        Expression expression = call(
                function,
                new Lambda(ImmutableList.of(new Symbol(BIGINT, "value")), new Reference(BIGINT, "value")));
        Supplier<PageFilter> filterSupplier = functionResolution.getPageFunctionCompiler()
                .compileFilter(expression, ImmutableMap.of(), SQL_STANDARD, Optional.empty());

        PageFilter firstOwner = filterSupplier.get();
        RecordingLambdaFunction.reset();
        filter(firstOwner, SESSION, new Page(3));
        Object firstLambda = RecordingLambdaFunction.onlyLambda();
        filter(firstOwner, SESSION, new Page(2));
        assertThat(RecordingLambdaFunction.lambdas()).allMatch(lambda -> lambda == firstLambda);

        ConnectorSession otherSession = TestingConnectorSession.builder().build();
        RecordingLambdaFunction.reset();
        filter(firstOwner, otherSession, new Page(2));
        Object otherSessionLambda = RecordingLambdaFunction.onlyLambda();
        assertThat(otherSessionLambda).isNotSameAs(firstLambda);

        PageFilter secondOwner = filterSupplier.get();
        RecordingLambdaFunction.reset();
        filter(secondOwner, SESSION, new Page(2));
        Object secondOwnerLambda = RecordingLambdaFunction.onlyLambda();
        assertThat(secondOwnerLambda).isNotSameAs(firstLambda);
    }

    @Test
    public void testCapturedLambdaIsCreatedForEachRow()
    {
        TestingFunctionResolution functionResolution = new TestingFunctionResolution(InternalFunctionBundle.builder()
                .function(new RecordingLambdaFunction())
                .build());
        FunctionType functionType = new FunctionType(ImmutableList.of(BIGINT), BIGINT);
        ResolvedFunction function = functionResolution.resolveFunction("test_record_lambda", fromTypes(functionType));
        Symbol capture = new Symbol(BIGINT, "capture");
        Symbol argument = new Symbol(BIGINT, "argument");
        Expression expression = call(
                function,
                new Bind(
                        ImmutableList.of(new Reference(BIGINT, "$col_0")),
                        new Lambda(ImmutableList.of(capture, argument), new Reference(BIGINT, capture.name()))));
        PageFilter filter = functionResolution.getPageFunctionCompiler()
                .compileFilter(expression, ImmutableMap.of(new Symbol(BIGINT, "$col_0"), 0), SQL_STANDARD, Optional.empty())
                .get();

        RecordingLambdaFunction.reset();
        filter(filter, SESSION, new Page(createLongsBlock(1L, 2L, 3L)));
        assertThat(RecordingLambdaFunction.lambdas())
                .hasSize(3)
                .doesNotHaveDuplicates();
        assertThat(RecordingLambdaFunction.results()).containsExactly(1L, 2L, 3L);
    }

    @Test
    public void testLambdaProviderReusesLambdaIdentity()
            throws ReflectiveOperationException
    {
        Lambda lambda = new Lambda(
                ImmutableList.of(new Symbol(BIGINT, "value")),
                new Reference(BIGINT, "value"));
        Class<? extends Supplier<Object>> providerClass = LambdaBytecodeGenerator.compileLambdaProvider(
                lambda,
                FUNCTION_RESOLUTION.getPlannerContext().getFunctionManager(),
                FUNCTION_RESOLUTION.getMetadata(),
                FUNCTION_RESOLUTION.getPlannerContext().getTypeManager(),
                SQL_STANDARD,
                UnaryFunctionInterface.class);

        Supplier<Object> firstProvider = providerClass.getConstructor(ConnectorSession.class).newInstance(SESSION);
        Object firstLambda = firstProvider.get();
        assertThat(firstProvider.get()).isSameAs(firstLambda);

        Supplier<Object> secondProvider = providerClass.getConstructor(ConnectorSession.class).newInstance(SESSION);
        assertThat(secondProvider.get()).isNotSameAs(firstLambda);
    }

    @Test
    public void testCaptureFreeLambdaWithNullSession()
    {
        FunctionType functionType = new FunctionType(ImmutableList.of(BIGINT), BIGINT);
        ResolvedFunction recordLambda = FUNCTION_RESOLUTION.resolveFunction("test_record_lambda", fromTypes(functionType));
        ResolvedFunction add = FUNCTION_RESOLUTION.resolveOperator(ADD, ImmutableList.of(BIGINT, BIGINT));
        Expression expression = call(
                recordLambda,
                new Lambda(
                        ImmutableList.of(new Symbol(BIGINT, "value")),
                        call(add, new Reference(BIGINT, "value"), new Constant(BIGINT, 5L))));
        PageFilter filter = FUNCTION_RESOLUTION.getPageFunctionCompiler()
                .compileFilter(expression, ImmutableMap.of(), SQL_STANDARD, Optional.empty())
                .get();

        try {
            RecordingLambdaFunction.reset();
            filter(filter, null, new Page(2));
            Object nullSessionLambda = RecordingLambdaFunction.onlyLambda();
            assertThat(nullSessionLambda).isNotNull();
            assertThat(RecordingLambdaFunction.results()).containsExactly(5L, 5L);

            filter(filter, null, new Page(2));
            assertThat(RecordingLambdaFunction.lambdas()).allMatch(lambda -> lambda == nullSessionLambda);

            RecordingLambdaFunction.reset();
            filter(filter, SESSION, new Page(2));
            Object nonNullSessionLambda = RecordingLambdaFunction.onlyLambda();
            assertThat(nonNullSessionLambda).isNotSameAs(nullSessionLambda);
            assertThat(RecordingLambdaFunction.results()).containsExactly(5L, 5L);

            RecordingLambdaFunction.reset();
            filter(filter, null, new Page(2));
            Object secondNullSessionLambda = RecordingLambdaFunction.onlyLambda();
            assertThat(secondNullSessionLambda).isNotSameAs(nonNullSessionLambda);
        }
        finally {
            RecordingLambdaFunction.clear();
        }
    }

    @Test
    public void testWideLogicalFilter()
    {
        assertWideFilter(wideFilter(512), 512, 511L);
        assertWideFilter(deepFilter(512), 512, 0L);
    }

    @Test
    public void testCapturedLambdaProjection()
    {
        Expression captured = capturedLambda(32);
        PageProjection projection = FUNCTION_RESOLUTION.getPageFunctionCompiler()
                .compileProjection(captured, CHANNEL_ZERO_LAYOUT, SQL_STANDARD, Optional.empty())
                .get();
        Block result = project(projection, new Page(createLongSequenceBlock(0, 16)), SelectedPositions.positionsRange(0, 16));
        assertThat(result.getPositionCount()).isEqualTo(16);
        assertThat(new ArrayType(BIGINT).getObjectValue(result, 0)).isEqualTo(ImmutableList.of(37L + (32L * 33 / 2)));
    }

    @Test
    public void testLogicalStateOrderNullAndShortCircuit()
    {
        try {
            assertLogicalEvaluation(new Logical(OR, ImmutableList.of(
                    logicalTerm(1, false),
                    logicalTerm(2, true),
                    logicalTerm(THROWING_TERM, false))), true, 1L, 2L);
            assertLogicalEvaluation(new Logical(AND, ImmutableList.of(
                    logicalTerm(1, true),
                    logicalTerm(2, false),
                    logicalTerm(THROWING_TERM, true))), false, 1L, 2L);

            assertLogicalEvaluation(new Logical(OR, ImmutableList.of(logicalTerm(1, null), logicalTerm(2, true))), true, 1L, 2L);
            assertLogicalEvaluation(new Logical(OR, ImmutableList.of(logicalTerm(1, null), logicalTerm(2, false))), null, 1L, 2L);
            assertLogicalEvaluation(new Logical(OR, ImmutableList.of(logicalTerm(1, false), logicalTerm(2, false))), false, 1L, 2L);

            assertLogicalEvaluation(new Logical(AND, ImmutableList.of(logicalTerm(1, null), logicalTerm(2, false))), false, 1L, 2L);
            assertLogicalEvaluation(new Logical(AND, ImmutableList.of(logicalTerm(1, null), logicalTerm(2, true))), null, 1L, 2L);
            assertLogicalEvaluation(new Logical(AND, ImmutableList.of(logicalTerm(1, true), logicalTerm(2, true))), true, 1L, 2L);

            LOGICAL_CALLS.get().clear();
            Expression reachesThrowingTerm = new Logical(OR, ImmutableList.of(logicalTerm(1, false), logicalTerm(THROWING_TERM, true)));
            assertThatThrownBy(() -> evaluateBooleanProjection(reachesThrowingTerm))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage("throwing logical term");
            assertThat(LOGICAL_CALLS.get()).containsExactly(1L, THROWING_TERM);
        }
        finally {
            LOGICAL_CALLS.remove();
        }
    }

    @Test
    public void testNestedMatchRetainsOuterOperandBinding()
    {
        Symbol outer = new Symbol(BIGINT, "outer");
        Symbol inner = new Symbol(BIGINT, "inner");
        Match nested = new Match(
                new Constant(BIGINT, 2L),
                ImmutableList.of(new MatchClause(
                        new Lambda(ImmutableList.of(inner), comparison(EQUAL, new Reference(BIGINT, inner.name()), new Constant(BIGINT, 2L))),
                        comparison(EQUAL, new Reference(BIGINT, outer.name()), new Constant(BIGINT, 1L)))),
                new Constant(BOOLEAN, false));
        Match expression = new Match(
                new Constant(BIGINT, 1L),
                ImmutableList.of(new MatchClause(
                        new Lambda(ImmutableList.of(outer), nested),
                        new Constant(BOOLEAN, true))),
                new Constant(BOOLEAN, false));

        assertThat(evaluateBooleanProjection(expression)).isEqualTo(true);
    }

    @Test
    public void testMatchWithNullPredicateReturningTrueInValueSlot()
    {
        Symbol operand = new Symbol(BIGINT, "x");
        Expression nullWithTrueValue = new Logical(AND, ImmutableList.of(
                new Constant(BOOLEAN, null),
                new Constant(BOOLEAN, true)));

        Match fallbackToSecondClause = new Match(
                new Constant(BIGINT, 1L),
                ImmutableList.of(
                        new MatchClause(
                                new Lambda(ImmutableList.of(operand), nullWithTrueValue),
                                new Constant(BIGINT, 100L)),
                        new MatchClause(
                                new Lambda(ImmutableList.of(operand), comparison(EQUAL, new Reference(BIGINT, operand.name()), new Constant(BIGINT, 1L))),
                                new Constant(BIGINT, 200L))),
                new Constant(BIGINT, 300L));
        assertThat(evaluateSingleRow(fallbackToSecondClause, ImmutableMap.of(), new Page(1))).isEqualTo(200L);

        Match fallbackToDefault = new Match(
                new Constant(BIGINT, 1L),
                ImmutableList.of(
                        new MatchClause(
                                new Lambda(ImmutableList.of(operand), nullWithTrueValue),
                                new Constant(BIGINT, 100L))),
                new Constant(BIGINT, 300L));
        assertThat(evaluateSingleRow(fallbackToDefault, ImmutableMap.of(), new Page(1))).isEqualTo(300L);
    }

    @Test
    public void testInWithMatchInValueList()
    {
        Symbol x = new Symbol(BIGINT, "x");
        Symbol y = new Symbol(BIGINT, "y");
        Symbol matchArg = new Symbol(BIGINT, "m");
        Map<Symbol, Integer> layout = ImmutableMap.of(x, 0, y, 1);

        Match matchInList = new Match(
                new Reference(BIGINT, "y"),
                ImmutableList.of(
                        new MatchClause(
                                new Lambda(ImmutableList.of(matchArg), comparison(EQUAL, new Reference(BIGINT, matchArg.name()), new Constant(BIGINT, 1L))),
                                new Constant(BIGINT, 10L)),
                        new MatchClause(
                                new Lambda(ImmutableList.of(matchArg), comparison(EQUAL, new Reference(BIGINT, matchArg.name()), new Constant(BIGINT, 2L))),
                                new Constant(BIGINT, 20L))),
                constantNull(BIGINT));
        Expression expression = new In(
                new Reference(BIGINT, "x"),
                ImmutableList.of(new Constant(BIGINT, 1L), matchInList));

        PageProjection projection = FUNCTION_RESOLUTION.getPageFunctionCompiler()
                .compileProjection(expression, layout, SQL_STANDARD, Optional.empty())
                .get();
        Page page = new Page(
                createLongsBlock(1L, 10L, 20L, 99L, 99L, null),
                createLongsBlock(9L, 1L, 2L, 1L, 3L, 1L));
        Block result = project(projection, page, SelectedPositions.positionsRange(0, page.getPositionCount()));

        assertThat(BOOLEAN.getObjectValue(result, 0)).isEqualTo(true);
        assertThat(BOOLEAN.getObjectValue(result, 1)).isEqualTo(true);
        assertThat(BOOLEAN.getObjectValue(result, 2)).isEqualTo(true);
        assertThat(BOOLEAN.getObjectValue(result, 3)).isEqualTo(false);
        assertThat(BOOLEAN.getObjectValue(result, 4)).isNull();
        assertThat(BOOLEAN.getObjectValue(result, 5)).isNull();
    }

    @Test
    public void testInWithNonConstantColumnReferences()
    {
        Symbol a = new Symbol(VARCHAR, "a");
        Symbol b = new Symbol(VARCHAR, "b");
        Symbol c = new Symbol(VARCHAR, "c");
        Map<Symbol, Integer> layout = ImmutableMap.of(a, 0, b, 1, c, 2);

        Expression expression = new In(
                new Reference(VARCHAR, "a"),
                ImmutableList.of(new Reference(VARCHAR, "b"), new Reference(VARCHAR, "c")));
        PageProjection projection = FUNCTION_RESOLUTION.getPageFunctionCompiler()
                .compileProjection(expression, layout, SQL_STANDARD, Optional.empty())
                .get();
        Page page = new Page(
                createStringsBlock("foo", "bar", "baz", "baz", null, "qux"),
                createStringsBlock("foo", "x", "x", null, "foo", "x"),
                createStringsBlock("y", "bar", "y", "y", "y", null));
        Block result = project(projection, page, SelectedPositions.positionsRange(0, page.getPositionCount()));

        assertThat(BOOLEAN.getObjectValue(result, 0)).isEqualTo(true);
        assertThat(BOOLEAN.getObjectValue(result, 1)).isEqualTo(true);
        assertThat(BOOLEAN.getObjectValue(result, 2)).isEqualTo(false);
        assertThat(BOOLEAN.getObjectValue(result, 3)).isNull();
        assertThat(BOOLEAN.getObjectValue(result, 4)).isNull();
        assertThat(BOOLEAN.getObjectValue(result, 5)).isNull();
    }

    @Test
    public void testInWithJavaEqualsDistinctFromSqlEquals()
    {
        // Models types like GEOMETRY where Java equals ignores metadata (SRID/Z) that SQL equality compares
        TaggedValueType type = new TaggedValueType();
        TestingFunctionResolution functionResolution = new TestingFunctionResolution(new Plugin()
        {
            @Override
            public Iterable<Type> getTypes()
            {
                return ImmutableList.of(type);
            }
        });
        Map<Symbol, Integer> layout = ImmutableMap.of(new Symbol(type, "$col_0"), 0);

        TaggedValue point4326 = new TaggedValue(1, 4326);
        TaggedValue point3857 = new TaggedValue(1, 3857);
        TaggedValue point9999 = new TaggedValue(1, 9999);
        assertThat(point4326).isEqualTo(point3857);

        BlockBuilder blockBuilder = type.createBlockBuilder(null, 4);
        type.writeObject(blockBuilder, point4326);
        type.writeObject(blockBuilder, point3857);
        type.writeObject(blockBuilder, point9999);
        blockBuilder.appendNull();
        Page page = new Page(blockBuilder.build());

        // Short list (HASH_SWITCH)
        Expression shortIn = new In(
                new Reference(type, "$col_0"),
                ImmutableList.of(new Constant(type, point4326), new Constant(type, point3857)));
        PageProjection shortProjection = functionResolution.getPageFunctionCompiler()
                .compileProjection(shortIn, layout, SQL_STANDARD, Optional.empty())
                .get();
        Block shortResult = project(shortProjection, page, SelectedPositions.positionsRange(0, 4));
        assertThat(BOOLEAN.getObjectValue(shortResult, 0)).isEqualTo(true);
        assertThat(BOOLEAN.getObjectValue(shortResult, 1)).isEqualTo(true);
        assertThat(BOOLEAN.getObjectValue(shortResult, 2)).isEqualTo(false);
        assertThat(BOOLEAN.getObjectValue(shortResult, 3)).isNull();

        // Large list (SET_CONTAINS)
        Expression largeIn = new In(
                new Reference(type, "$col_0"),
                ImmutableList.of(
                        new Constant(type, point4326),
                        new Constant(type, point3857),
                        new Constant(type, new TaggedValue(2, 4326)),
                        new Constant(type, new TaggedValue(3, 4326)),
                        new Constant(type, new TaggedValue(4, 4326)),
                        new Constant(type, new TaggedValue(5, 4326)),
                        new Constant(type, new TaggedValue(6, 4326)),
                        new Constant(type, new TaggedValue(7, 4326))));
        PageProjection largeProjection = functionResolution.getPageFunctionCompiler()
                .compileProjection(largeIn, layout, SQL_STANDARD, Optional.empty())
                .get();
        Block largeResult = project(largeProjection, page, SelectedPositions.positionsRange(0, 4));
        assertThat(BOOLEAN.getObjectValue(largeResult, 0)).isEqualTo(true);
        assertThat(BOOLEAN.getObjectValue(largeResult, 1)).isEqualTo(true);
        assertThat(BOOLEAN.getObjectValue(largeResult, 2)).isEqualTo(false);
        assertThat(BOOLEAN.getObjectValue(largeResult, 3)).isNull();
    }

    @Test
    public void testRealInWithNaNAndSignedZero()
    {
        Symbol input = new Symbol(REAL, "r");
        Map<Symbol, Integer> layout = ImmutableMap.of(input, 0);

        Expression smallInList = new In(
                new Reference(REAL, "r"),
                ImmutableList.of(
                        realConstant(0.0f),
                        realConstant(1.0f),
                        realConstant(Float.NaN)));
        assertRealInResults(smallInList, layout);

        Expression largeInList = new In(
                new Reference(REAL, "r"),
                ImmutableList.of(
                        realConstant(0.0f),
                        realConstant(1.0f),
                        realConstant(2.0f),
                        realConstant(3.0f),
                        realConstant(4.0f),
                        realConstant(5.0f),
                        realConstant(6.0f),
                        realConstant(7.0f),
                        realConstant(Float.NaN)));
        assertRealInResults(largeInList, layout);

        Expression nanWithNull = new In(
                new Reference(REAL, "r"),
                ImmutableList.of(realConstant(1.0f), constantNull(REAL)));
        PageProjection projection = FUNCTION_RESOLUTION.getPageFunctionCompiler()
                .compileProjection(nanWithNull, layout, SQL_STANDARD, Optional.empty())
                .get();
        Block result = project(projection, new Page(createRealsBlock(Float.NaN, 1.0f, null)), SelectedPositions.positionsRange(0, 3));
        assertThat(BOOLEAN.getObjectValue(result, 0)).isNull();
        assertThat(BOOLEAN.getObjectValue(result, 1)).isEqualTo(true);
        assertThat(BOOLEAN.getObjectValue(result, 2)).isNull();
    }

    @Test
    public void testWideCase()
    {
        // Wide primitive BIGINT searched CASE
        int clauseCount = 512;
        Reference input = new Reference(BIGINT, "$col_0");
        ImmutableList.Builder<WhenClause> bigintClauses = ImmutableList.builderWithExpectedSize(clauseCount);
        for (int index = 0; index < clauseCount; index++) {
            bigintClauses.add(new WhenClause(
                    comparison(EQUAL, input, new Constant(BIGINT, (long) index)),
                    new Constant(BIGINT, index * 10L)));
        }
        PageProjection bigintProjection = FUNCTION_RESOLUTION.getPageFunctionCompiler()
                .compileProjection(new Case(bigintClauses.build(), new Constant(BIGINT, -1L)), CHANNEL_ZERO_LAYOUT, SQL_STANDARD, Optional.empty())
                .get();
        Block bigintResult = project(bigintProjection, new Page(createLongsBlock(0L, 255L, 511L, 999L, null)), SelectedPositions.positionsRange(0, 5));
        assertBlockValues(bigintResult, 0L, 2550L, 5110L, -1L, -1L);

        // Non-primitive VARCHAR (Slice) searched CASE and simple Match
        int varcharClauses = 64;
        ImmutableList.Builder<WhenClause> searchedVarchar = ImmutableList.builderWithExpectedSize(varcharClauses);
        ImmutableList.Builder<MatchClause> simpleVarchar = ImmutableList.builderWithExpectedSize(varcharClauses);
        Symbol matchSymbol = new Symbol(BIGINT, "operand");
        for (int index = 0; index < varcharClauses; index++) {
            Expression value = (index == 10) ? constantNull(VARCHAR) : new Constant(VARCHAR, utf8Slice("v" + index));
            searchedVarchar.add(new WhenClause(comparison(EQUAL, input, new Constant(BIGINT, (long) index)), value));
            simpleVarchar.add(new MatchClause(
                    new Lambda(ImmutableList.of(matchSymbol), comparison(EQUAL, new Reference(BIGINT, matchSymbol.name()), new Constant(BIGINT, (long) index))),
                    value));
        }
        Page varcharInput = new Page(createLongsBlock(0L, 10L, 33L, 63L, 999L, null));
        for (Expression varcharCase : ImmutableList.of(
                new Case(searchedVarchar.build(), new Constant(VARCHAR, utf8Slice("default"))),
                new Match(input, simpleVarchar.build(), new Constant(VARCHAR, utf8Slice("default"))))) {
            PageProjection projection = FUNCTION_RESOLUTION.getPageFunctionCompiler()
                    .compileProjection(varcharCase, CHANNEL_ZERO_LAYOUT, SQL_STANDARD, Optional.empty())
                    .get();
            Block result = project(projection, varcharInput, SelectedPositions.positionsRange(0, 6));
            assertBlockEquals(VARCHAR, result, createStringsBlock("v0", null, "v33", "v63", "default", "default"));
        }

        // Non-primitive long DECIMAL (Int128) searched CASE
        DecimalType longDecimal = createDecimalType(30, 0);
        ImmutableList.Builder<WhenClause> decimalClauses = ImmutableList.builderWithExpectedSize(35);
        for (int index = 0; index < 35; index++) {
            decimalClauses.add(new WhenClause(
                    comparison(EQUAL, input, new Constant(BIGINT, (long) index)),
                    new Constant(longDecimal, Int128.valueOf(index * 100L))));
        }
        PageProjection decimalProjection = FUNCTION_RESOLUTION.getPageFunctionCompiler()
                .compileProjection(new Case(decimalClauses.build(), new Constant(longDecimal, Int128.valueOf(-1L))), CHANNEL_ZERO_LAYOUT, SQL_STANDARD, Optional.empty())
                .get();
        Block decimalResult = project(decimalProjection, new Page(createLongsBlock(0L, 34L, 99L)), SelectedPositions.positionsRange(0, 3));
        assertThat(longDecimal.getObject(decimalResult, 0)).isEqualTo(Int128.valueOf(0L));
        assertThat(longDecimal.getObject(decimalResult, 1)).isEqualTo(Int128.valueOf(3400L));
        assertThat(longDecimal.getObject(decimalResult, 2)).isEqualTo(Int128.valueOf(-1L));
    }

    @Test
    public void testWideCoalesce()
    {
        int operandCount = 512;
        ImmutableList.Builder<Expression> operands = ImmutableList.builderWithExpectedSize(operandCount);
        for (int index = 0; index < operandCount - 2; index++) {
            operands.add(constantNull(BIGINT));
        }
        operands.add(new Reference(BIGINT, "$col_0"));
        operands.add(new Constant(BIGINT, 777L));
        PageProjection bigintProjection = FUNCTION_RESOLUTION.getPageFunctionCompiler()
                .compileProjection(new Coalesce(operands.build()), CHANNEL_ZERO_LAYOUT, SQL_STANDARD, Optional.empty(), false)
                .get();
        Block bigintResult = project(bigintProjection, new Page(createLongsBlock(42L, null)), SelectedPositions.positionsRange(0, 2));
        assertBlockValues(bigintResult, 42L, 777L);

        // Non-primitive VARCHAR COALESCE
        ImmutableList.Builder<Expression> varcharOperands = ImmutableList.builderWithExpectedSize(40);
        for (int index = 0; index < 38; index++) {
            varcharOperands.add(constantNull(VARCHAR));
        }
        varcharOperands.add(new Reference(VARCHAR, "$col_0"));
        varcharOperands.add(new Constant(VARCHAR, utf8Slice("fallback")));
        PageProjection varcharProjection = FUNCTION_RESOLUTION.getPageFunctionCompiler()
                .compileProjection(
                        new Coalesce(varcharOperands.build()),
                        ImmutableMap.of(new Symbol(VARCHAR, "$col_0"), 0),
                        SQL_STANDARD,
                        Optional.empty(),
                        false)
                .get();
        Block varcharResult = project(varcharProjection, new Page(createStringsBlock("hit", null)), SelectedPositions.positionsRange(0, 2));
        assertBlockEquals(VARCHAR, varcharResult, createStringsBlock("hit", "fallback"));
    }

    @Test
    public void testDeepExpressionNesting()
    {
        ResolvedFunction add = FUNCTION_RESOLUTION.resolveOperator(ADD, ImmutableList.of(BIGINT, BIGINT));
        Reference input = new Reference(BIGINT, "$col_0");

        // Left-deep sum of 300 terms: (((x + 1) + 1) + ...)
        Expression leftDeep = input;
        for (int i = 0; i < 300; i++) {
            leftDeep = call(add, leftDeep, new Constant(BIGINT, 1L));
        }
        PageProjection leftProjection = FUNCTION_RESOLUTION.getPageFunctionCompiler()
                .compileProjection(leftDeep, CHANNEL_ZERO_LAYOUT, SQL_STANDARD, Optional.empty())
                .get();
        assertBlockValues(project(leftProjection, new Page(createLongsBlock(10L, null)), SelectedPositions.positionsRange(0, 2)), 310L, null);

        // Left-deep sum of 700 distinct columns: (((c0 + c1) + c2) + ... + c699)
        int columnCount = 700;
        ImmutableMap.Builder<Symbol, Integer> wideLayout = ImmutableMap.builderWithExpectedSize(columnCount);
        Block[] wideBlocks = new Block[columnCount];
        Expression leftDeepColumns = new Reference(BIGINT, "c0");
        wideLayout.put(new Symbol(BIGINT, "c0"), 0);
        wideBlocks[0] = createLongsBlock(1L, 1L);
        for (int i = 1; i < columnCount; i++) {
            String name = "c" + i;
            wideLayout.put(new Symbol(BIGINT, name), i);
            wideBlocks[i] = i == columnCount - 1 ? createLongsBlock(1L, null) : createLongsBlock(1L, 1L);
            leftDeepColumns = call(add, leftDeepColumns, new Reference(BIGINT, name));
        }
        PageProjection leftColumnsProjection = FUNCTION_RESOLUTION.getPageFunctionCompiler()
                .compileProjection(leftDeepColumns, wideLayout.buildOrThrow(), SQL_STANDARD, Optional.empty())
                .get();
        assertBlockValues(project(leftColumnsProjection, new Page(wideBlocks), SelectedPositions.positionsRange(0, 2)), (long) columnCount, null);

        // Right-deep sum of 300 terms: (1 + (1 + (... + x)))
        Expression rightDeep = input;
        for (int i = 0; i < 300; i++) {
            rightDeep = call(add, new Constant(BIGINT, 1L), rightDeep);
        }
        PageProjection rightProjection = FUNCTION_RESOLUTION.getPageFunctionCompiler()
                .compileProjection(rightDeep, CHANNEL_ZERO_LAYOUT, SQL_STANDARD, Optional.empty())
                .get();
        assertBlockValues(project(rightProjection, new Page(createLongsBlock(10L, null)), SelectedPositions.positionsRange(0, 2)), 310L, null);

        // Right-deep sum of 300 non-constant terms: (x + (x + (... + x)))
        Expression rightDeepColumns = input;
        for (int i = 0; i < 300; i++) {
            rightDeepColumns = call(add, input, rightDeepColumns);
        }
        PageProjection rightColumnsProjection = FUNCTION_RESOLUTION.getPageFunctionCompiler()
                .compileProjection(rightDeepColumns, CHANNEL_ZERO_LAYOUT, SQL_STANDARD, Optional.empty())
                .get();
        assertBlockValues(project(rightColumnsProjection, new Page(createLongsBlock(2L, null)), SelectedPositions.positionsRange(0, 2)), 602L, null);

        // 150 nested ELSE (CASE ...) expressions
        Expression nestedCase = new Constant(BIGINT, -1L);
        for (int i = 149; i >= 0; i--) {
            nestedCase = new Case(
                    ImmutableList.of(new WhenClause(comparison(EQUAL, input, new Constant(BIGINT, (long) i)), new Constant(BIGINT, i * 10L))),
                    nestedCase);
        }
        PageProjection caseProjection = FUNCTION_RESOLUTION.getPageFunctionCompiler()
                .compileProjection(nestedCase, CHANNEL_ZERO_LAYOUT, SQL_STANDARD, Optional.empty())
                .get();
        assertBlockValues(project(caseProjection, new Page(createLongsBlock(0L, 75L, 149L, 200L, null)), SelectedPositions.positionsRange(0, 5)), 0L, 750L, 1490L, -1L, -1L);

        // Mixed x + COALESCE(y, x + COALESCE(y, ...)); classfile's pre-split 512-level depth check
        // limits this shape to ~127 steps until depth checking moves after splitting.
        Reference y = new Reference(BIGINT, "$col_1");
        Map<Symbol, Integer> twoColLayout = ImmutableMap.of(new Symbol(BIGINT, "$col_0"), 0, new Symbol(BIGINT, "$col_1"), 1);
        Expression mixedCoalesce = new Constant(BIGINT, 0L);
        for (int i = 0; i < 100; i++) {
            mixedCoalesce = call(add, input, new Coalesce(y, mixedCoalesce));
        }
        PageProjection mixedCoalesceProjection = FUNCTION_RESOLUTION.getPageFunctionCompiler()
                .compileProjection(mixedCoalesce, twoColLayout, SQL_STANDARD, Optional.empty())
                .get();
        Page mixedCoalescePage = new Page(createLongsBlock(1L, 1L, null), createLongsBlock(null, 5L, 5L));
        assertBlockValues(project(mixedCoalesceProjection, mixedCoalescePage, SelectedPositions.positionsRange(0, 3)), 100L, 6L, null);

        // Alternating right-nested AND/OR in a projection (keyset pagination over 50 keys)
        int keyCount = 50;
        ImmutableMap.Builder<Symbol, Integer> keysetLayout = ImmutableMap.builderWithExpectedSize(keyCount);
        Block[] keysetBlocks = new Block[keyCount];
        for (int i = 0; i < keyCount; i++) {
            keysetLayout.put(new Symbol(BIGINT, "k" + i), i);
            keysetBlocks[i] = i == keyCount - 1
                    ? createLongsBlock((long) i - 1, (long) i + 1)
                    : createLongsBlock((long) i, (long) i);
        }
        Expression keysetPredicate = comparison(LESS_THAN, new Reference(BIGINT, "k" + (keyCount - 1)), new Constant(BIGINT, (long) (keyCount - 1)));
        for (int i = keyCount - 2; i >= 0; i--) {
            Reference key = new Reference(BIGINT, "k" + i);
            Constant bound = new Constant(BIGINT, (long) i);
            keysetPredicate = new Logical(OR, ImmutableList.of(
                    comparison(LESS_THAN, key, bound),
                    new Logical(AND, ImmutableList.of(comparison(EQUAL, key, bound), keysetPredicate))));
        }
        PageProjection keysetProjection = FUNCTION_RESOLUTION.getPageFunctionCompiler()
                .compileProjection(keysetPredicate, keysetLayout.buildOrThrow(), SQL_STANDARD, Optional.empty())
                .get();
        Block keysetResult = project(keysetProjection, new Page(keysetBlocks), SelectedPositions.positionsRange(0, 2));
        assertThat(BOOLEAN.getObjectValue(keysetResult, 0)).isEqualTo(true);
        assertThat(BOOLEAN.getObjectValue(keysetResult, 1)).isEqualTo(false);

        // Nested ARRAY/ROW constructors (80 levels; 3 structured levels per step)
        Expression nestedStructural = input;
        Type currentType = BIGINT;
        for (int i = 0; i < 80; i++) {
            ArrayType arrayType = new ArrayType(currentType);
            nestedStructural = new Array(currentType, ImmutableList.of(nestedStructural));
            RowType rowType = RowType.anonymous(ImmutableList.of(BIGINT, arrayType));
            nestedStructural = new Row(ImmutableList.of(input, nestedStructural), rowType);
            currentType = rowType;
        }
        PageProjection structuralProjection = FUNCTION_RESOLUTION.getPageFunctionCompiler()
                .compileProjection(nestedStructural, CHANNEL_ZERO_LAYOUT, SQL_STANDARD, Optional.empty())
                .get();
        Block structuralResult = project(structuralProjection, new Page(createLongsBlock(7L)), SelectedPositions.positionsRange(0, 1));
        assertThat(structuralResult.getPositionCount()).isEqualTo(1);
        assertThat(structuralResult.isNull(0)).isFalse();

        // CASE nested in THEN (200 levels; 2 structured levels per step)
        Expression thenNestedCase = new Constant(BIGINT, 42L);
        for (int i = 0; i < 200; i++) {
            thenNestedCase = new Case(
                    ImmutableList.of(new WhenClause(comparison(EQUAL, input, new Constant(BIGINT, 1L)), thenNestedCase)),
                    new Constant(BIGINT, -1L));
        }
        PageProjection thenCaseProjection = FUNCTION_RESOLUTION.getPageFunctionCompiler()
                .compileProjection(thenNestedCase, CHANNEL_ZERO_LAYOUT, SQL_STANDARD, Optional.empty())
                .get();
        assertBlockValues(project(thenCaseProjection, new Page(createLongsBlock(1L, 0L, null)), SelectedPositions.positionsRange(0, 3)), 42L, -1L, -1L);
    }

    @Test
    public void testCaseWithWideRows()
    {
        // MERGE plans one row per WHEN clause
        ResolvedFunction add = FUNCTION_RESOLUTION.resolveOperator(ADD, ImmutableList.of(BIGINT, BIGINT));
        Reference input = new Reference(BIGINT, "x");
        List<WhenClause> clauses = LongStream.range(0, 4)
                .mapToObj(clause -> new WhenClause(
                        comparison(EQUAL, input, new Constant(BIGINT, clause)),
                        new Row(LongStream.range(0, 1500)
                                .<Expression>mapToObj(field -> call(add, input, new Constant(BIGINT, field)))
                                .collect(toImmutableList()))))
                .collect(toImmutableList());
        PageProjection projection = FUNCTION_RESOLUTION.getPageFunctionCompiler()
                .compileProjection(new Case(clauses, clauses.getFirst().result()), ImmutableMap.of(new Symbol(BIGINT, "x"), 0), SQL_STANDARD, Optional.empty())
                .get();
        assertThat(project(projection, new Page(createLongsBlock(3L)), SelectedPositions.positionsRange(0, 1)).isNull(0)).isFalse();
    }

    @Test
    public void testNullArgumentBeforeLambdaWithCapture()
    {
        ArrayType arrayType = new ArrayType(BIGINT);
        Reference array = new Reference(arrayType, "array");
        Symbol capture = new Symbol(BIGINT, "capture");
        Symbol element = new Symbol(BIGINT, "element");
        ResolvedFunction transform = FUNCTION_RESOLUTION.resolveFunction("transform", fromTypes(arrayType, new FunctionType(ImmutableList.of(BIGINT), BIGINT)));
        Expression expression = call(
                transform,
                new Coalesce(array, array),
                new Bind(ImmutableList.of(new Reference(BIGINT, "x")), new Lambda(ImmutableList.of(capture, element), capture.toSymbolReference())));
        PageProjection projection = FUNCTION_RESOLUTION.getPageFunctionCompiler()
                .compileProjection(expression, ImmutableMap.of(new Symbol(arrayType, "array"), 0, new Symbol(BIGINT, "x"), 1), SQL_STANDARD, Optional.empty())
                .get();
        Page page = new Page(createArrayBigintBlock(Arrays.asList(null, ImmutableList.of(1L))), createLongsBlock(5L, 6L));
        Block result = project(projection, page, SelectedPositions.positionsRange(0, 2));
        assertThat(result.isNull(0)).isTrue();
        assertThat(result.isNull(1)).isFalse();
    }

    @Test
    public void testNullArgumentSkipsFailingNestedCall()
    {
        ResolvedFunction add = FUNCTION_RESOLUTION.resolveOperator(ADD, ImmutableList.of(BIGINT, BIGINT));
        ResolvedFunction divide = FUNCTION_RESOLUTION.resolveOperator(DIVIDE, ImmutableList.of(BIGINT, BIGINT));
        Expression expression = call(add, new Reference(BIGINT, "x"), call(divide, new Reference(BIGINT, "y"), new Reference(BIGINT, "z")));
        PageProjection projection = FUNCTION_RESOLUTION.getPageFunctionCompiler()
                .compileProjection(
                        expression,
                        ImmutableMap.of(new Symbol(BIGINT, "x"), 0, new Symbol(BIGINT, "y"), 1, new Symbol(BIGINT, "z"), 2),
                        SQL_STANDARD,
                        Optional.empty())
                .get();
        Page page = new Page(createLongsBlock((Long) null), createLongsBlock(1L), createLongsBlock(0L));
        assertThat(project(projection, page, SelectedPositions.positionsRange(0, 1)).isNull(0)).isTrue();
    }

    @Test
    public void testWideArray()
    {
        int elementCount = 512;
        ImmutableList.Builder<Expression> elements = ImmutableList.builderWithExpectedSize(elementCount);
        for (int index = 0; index < elementCount; index++) {
            if (index == 0 || index == elementCount - 1) {
                elements.add(new Reference(BIGINT, "$col_0"));
            }
            else if (index % 17 == 0) {
                elements.add(constantNull(BIGINT));
            }
            else {
                elements.add(new Constant(BIGINT, (long) index));
            }
        }
        Expression expression = new Array(BIGINT, elements.build());
        ArrayType arrayType = new ArrayType(BIGINT);

        PageProjection projection = FUNCTION_RESOLUTION.getPageFunctionCompiler()
                .compileProjection(expression, CHANNEL_ZERO_LAYOUT, SQL_STANDARD, Optional.empty())
                .get();
        Block result = project(projection, new Page(createLongsBlock(1000L, null)), SelectedPositions.positionsRange(0, 2));

        @SuppressWarnings("unchecked")
        List<Long> firstRow = (List<Long>) arrayType.getObjectValue(result, 0);
        assertThat(firstRow).hasSize(elementCount);
        assertThat(firstRow.getFirst()).isEqualTo(1000L);
        assertThat(firstRow.get(17)).isNull();
        assertThat(firstRow.get(18)).isEqualTo(18L);
        assertThat(firstRow.getLast()).isEqualTo(1000L);

        @SuppressWarnings("unchecked")
        List<Long> secondRow = (List<Long>) arrayType.getObjectValue(result, 1);
        assertThat(secondRow).hasSize(elementCount);
        assertThat(secondRow.getFirst()).isNull();
        assertThat(secondRow.getLast()).isNull();
    }

    @Test
    public void testWideCallWith100Arguments()
    {
        int argumentCount = 100;
        ResolvedFunction wideSum = FUNCTION_RESOLUTION.resolveFunction("test_wide_sum_100", fromTypes(nCopies(argumentCount, BIGINT).toArray(Type[]::new)));
        Symbol first = new Symbol(BIGINT, "first");
        Symbol last = new Symbol(BIGINT, "last");
        Map<Symbol, Integer> layout = ImmutableMap.of(first, 0, last, 1);

        ImmutableList.Builder<Expression> arguments = ImmutableList.builderWithExpectedSize(argumentCount);
        arguments.add(new Reference(BIGINT, "first"));
        for (int index = 1; index < argumentCount - 1; index++) {
            arguments.add(new Constant(BIGINT, (long) index));
        }
        arguments.add(new Reference(BIGINT, "last"));
        Expression expression = call(wideSum, arguments.build().toArray(Expression[]::new));

        PageProjection projection = FUNCTION_RESOLUTION.getPageFunctionCompiler()
                .compileProjection(expression, layout, SQL_STANDARD, Optional.empty())
                .get();
        Page page = new Page(
                createLongsBlock(10L, null, 10L),
                createLongsBlock(20L, 20L, null));
        Block result = project(projection, page, SelectedPositions.positionsRange(0, 3));

        // 10 + (1 + 2 + ... + 98) + 20 = 30 + 98 * 99 / 2 = 4881
        assertThat(BIGINT.getObjectValue(result, 0)).isEqualTo(4881L);
        assertThat(result.isNull(1)).isTrue();
        assertThat(result.isNull(2)).isTrue();
    }

    @Test
    public void testCaptureParameterBoundary()
    {
        // Lambda parameters are boxed, so Java long and double captures each consume one JVM slot.
        // Hidden-class LambdaMetafactory reserves slots for target handle, receiver `this`, and session,
        // so 251 captures + 1 lambda arg (253 method params) is the maximum supported; 252+ is rejected at compile time.
        assertCaptureBoundary(BIGINT);
        assertCaptureBoundary(DOUBLE);
    }

    private void assertCaptureBoundary(Type type)
    {
        Expression lastSupported = capturedLambdaBoundary(type, 251);
        PageProjection projection = FUNCTION_RESOLUTION.getPageFunctionCompiler()
                .compileProjection(lastSupported, ImmutableMap.of(), SQL_STANDARD, Optional.empty())
                .get();
        Block result = project(projection, new Page(1), SelectedPositions.positionsRange(0, 1));
        assertThat(result.getPositionCount()).isEqualTo(1);
        if (type == BIGINT) {
            assertThat(BIGINT.getLong(result, 0)).isEqualTo(37);
        }
        else {
            assertThat(DOUBLE.getDouble(result, 0)).isEqualTo(37.0);
        }

        Expression rejected = capturedLambdaBoundary(type, 252);
        assertTrinoExceptionThrownBy(() -> FUNCTION_RESOLUTION.getPageFunctionCompiler().compileProjection(rejected, ImmutableMap.of(), SQL_STANDARD, Optional.empty()))
                .hasErrorCode(NOT_SUPPORTED)
                .hasMessageContaining("Too many arguments for lambda expression");
    }

    private void assertRealInResults(Expression expression, Map<Symbol, Integer> layout)
    {
        PageProjection projection = FUNCTION_RESOLUTION.getPageFunctionCompiler()
                .compileProjection(expression, layout, SQL_STANDARD, Optional.empty())
                .get();
        Page page = new Page(createRealsBlock(Float.NaN, -0.0f, 0.0f, 1.0f, 99.5f, null));
        Block result = project(projection, page, SelectedPositions.positionsRange(0, page.getPositionCount()));

        assertThat(BOOLEAN.getObjectValue(result, 0)).as("NaN").isEqualTo(false);
        assertThat(BOOLEAN.getObjectValue(result, 1)).as("-0.0f").isEqualTo(true);
        assertThat(BOOLEAN.getObjectValue(result, 2)).as("+0.0f").isEqualTo(true);
        assertThat(BOOLEAN.getObjectValue(result, 3)).as("1.0f").isEqualTo(true);
        assertThat(BOOLEAN.getObjectValue(result, 4)).as("99.5f").isEqualTo(false);
        assertThat(BOOLEAN.getObjectValue(result, 5)).as("null").isNull();
    }

    private void assertLogicalEvaluation(Expression expression, Boolean expected, Long... expectedCalls)
    {
        LOGICAL_CALLS.get().clear();
        assertThat(evaluateBooleanProjection(expression)).isEqualTo(expected);
        assertThat(LOGICAL_CALLS.get()).containsExactly(expectedCalls);
    }

    private static Expression logicalTerm(long id, Boolean value)
    {
        return call(
                FUNCTION_RESOLUTION.resolveFunction("tracking_boolean", fromTypes(BIGINT, BOOLEAN)),
                new Constant(BIGINT, id),
                new Constant(BOOLEAN, value));
    }

    private Object evaluateBooleanProjection(Expression expression)
    {
        return evaluateSingleRow(expression, ImmutableMap.of(), new Page(1));
    }

    private Object evaluateSingleRow(Expression expression, Map<Symbol, Integer> layout, Page page)
    {
        PageProjection projection = FUNCTION_RESOLUTION.getPageFunctionCompiler()
                .compileProjection(expression, layout, SQL_STANDARD, Optional.empty())
                .get();
        Block result = project(projection, page, SelectedPositions.positionsRange(0, 1));
        return expression.type().getObjectValue(result, 0);
    }

    private static void assertWideFilter(Expression expression, int size, long lateMatch)
    {
        PageFilter filter = FUNCTION_RESOLUTION.getPageFunctionCompiler()
                .compileFilter(expression, CHANNEL_ZERO_LAYOUT, SQL_STANDARD, Optional.empty())
                .get();
        SourcePage page = filter.getInputChannels().getInputChannels(SourcePage.create(new Page(createLongSequenceBlock(0, 16))));
        assertThat(filter.filter(SESSION, page).size()).isEqualTo(Math.min(size, 16));
        assertThat(executeSingleValueFilter(filter, lateMatch).size()).isEqualTo(1);
        assertThat(executeSingleValueFilter(filter, -1L).size()).isEqualTo(0);
        assertThat(executeSingleValueFilter(filter, null).size()).isEqualTo(0);
    }

    private static SelectedPositions executeSingleValueFilter(PageFilter filter, Long value)
    {
        SourcePage page = filter.getInputChannels().getInputChannels(SourcePage.create(new Page(createLongsBlock(value))));
        return filter.filter(SESSION, page);
    }

    private static Constant realConstant(float value)
    {
        return new Constant(REAL, (long) floatToRawIntBits(value));
    }

    private static Block createRealsBlock(Float... values)
    {
        BlockBuilder builder = REAL.createFixedSizeBlockBuilder(values.length);
        for (Float value : values) {
            if (value == null) {
                builder.appendNull();
            }
            else {
                REAL.writeLong(builder, floatToRawIntBits(value));
            }
        }
        return builder.build();
    }

    private static Expression wideFilter(int terms)
    {
        Reference input = new Reference(BIGINT, "$col_0");
        List<Expression> comparisons = new ArrayList<>(terms);
        for (int index = 0; index < terms; index++) {
            comparisons.add(comparison(EQUAL, input, new Constant(BIGINT, (long) index)));
        }
        return new Logical(OR, comparisons);
    }

    private static Expression deepFilter(int depth)
    {
        Expression expression = new Constant(BOOLEAN, false);
        Reference input = new Reference(BIGINT, "$col_0");
        for (int index = 0; index < depth; index++) {
            expression = Logical.or(
                    comparison(EQUAL, input, new Constant(BIGINT, (long) index)),
                    expression);
        }
        return expression;
    }

    private static Expression capturedLambda(int captures)
    {
        ImmutableList.Builder<Symbol> arguments = ImmutableList.builderWithExpectedSize(captures + 1);
        ImmutableList.Builder<Expression> values = ImmutableList.builderWithExpectedSize(captures);
        List<Symbol> capturedSymbols = new ArrayList<>(captures);
        for (int index = 0; index < captures; index++) {
            Symbol capture = new Symbol(BIGINT, "capture_" + index);
            arguments.add(capture);
            capturedSymbols.add(capture);
            values.add(new Constant(BIGINT, (long) index + 1));
        }
        Symbol value = new Symbol(BIGINT, "value");
        arguments.add(value);

        ResolvedFunction add = FUNCTION_RESOLUTION.resolveOperator(ADD, ImmutableList.of(BIGINT, BIGINT));
        Expression body = new Reference(BIGINT, value.name());
        for (Symbol capture : capturedSymbols) {
            body = call(add, body, new Reference(BIGINT, capture.name()));
        }
        Lambda lambda = new Lambda(arguments.build(), body);
        Bind bind = new Bind(values.build(), lambda);
        FunctionType unaryBigint = new FunctionType(ImmutableList.of(BIGINT), BIGINT);
        ResolvedFunction transform = FUNCTION_RESOLUTION.resolveFunction("transform", fromTypes(new ArrayType(BIGINT), unaryBigint));
        return call(transform, new Array(BIGINT, ImmutableList.of(new Constant(BIGINT, 37L))), bind);
    }

    private static Expression capturedLambdaBoundary(Type type, int captures)
    {
        ImmutableList.Builder<Symbol> arguments = ImmutableList.builderWithExpectedSize(captures + 1);
        ImmutableList.Builder<Expression> values = ImmutableList.builderWithExpectedSize(captures);
        for (int index = 0; index < captures; index++) {
            arguments.add(new Symbol(type, "capture_" + index));
            Object capture;
            if (type.getJavaType() == long.class) {
                capture = (long) index;
            }
            else {
                capture = (double) index;
            }
            values.add(new Constant(type, capture));
        }
        Symbol value = new Symbol(type, "value");
        arguments.add(value);

        Lambda lambda = new Lambda(arguments.build(), new Reference(type, value.name()));
        Bind bind = new Bind(values.build(), lambda);
        FunctionType unaryFunction = new FunctionType(ImmutableList.of(type), type);
        ResolvedFunction apply = FUNCTION_RESOLUTION.resolveFunction("apply", fromTypes(type, unaryFunction));
        Object input;
        if (type.getJavaType() == long.class) {
            input = 37L;
        }
        else {
            input = 37.0;
        }
        return call(apply, new Constant(type, input), bind);
    }

    private static void filter(PageFilter filter, ConnectorSession session, Page page)
    {
        SourcePage inputPage = filter.getInputChannels().getInputChannels(SourcePage.create(page));
        filter.filter(session, inputPage);
    }

    private static HiddenFunctions createHiddenFunctions()
    {
        ClassDefinition classDefinition = ClassDefinition.define(makeClassDesc("HiddenValue"))
                .access(PUBLIC, FINAL);
        FieldDefinition valueField = classDefinition.field("value", int.class).access(PUBLIC).build();

        Parameter constructorValue = arg("value", int.class);
        MethodDefinition constructor = classDefinition.constructor(constructorValue).access(PUBLIC);
        constructor.body()
                .invokeSuperConstructor()
                .append(constructor.thisVariable().setField(valueField, constructorValue))
                .ret();

        Parameter identityValue = arg("value", classDefinition.type());
        MethodDefinition identity = classDefinition.method("identity", classDefinition.type(), identityValue).access(PUBLIC, STATIC);
        identity.body().ret(identityValue);

        Parameter longValue = arg("value", long.class);
        MethodDefinition instanceIdentity = classDefinition.method("instanceIdentity", long.class, longValue).access(PUBLIC);
        instanceIdentity.body().ret(longValue);

        // defined in a separate class loader so the tests exercise types the engine loader cannot see
        Class<?> hiddenClass = StandardClassDefiner.builder(TestPageFunctionCompiler.class.getClassLoader())
                .build()
                .defineClass(classDefinition.build());
        return new HiddenFunctions(
                new HiddenType(hiddenClass),
                insertArguments(constructorMethodHandle(hiddenClass, int.class), 0, 42),
                methodHandle(hiddenClass, "identity", hiddenClass),
                methodHandle(hiddenClass, "instanceIdentity", long.class));
    }

    private record HiddenFunctions(Type type, MethodHandle constructor, MethodHandle identity, MethodHandle instanceIdentity) {}

    public static final class StatefulIdentity
    {
        private static final AtomicInteger CONSTRUCTIONS = new AtomicInteger();
        private static final AtomicInteger INVOCATIONS = new AtomicInteger();

        public StatefulIdentity()
        {
            CONSTRUCTIONS.incrementAndGet();
        }

        public long identity(long value)
        {
            INVOCATIONS.incrementAndGet();
            return value;
        }

        public static int constructions()
        {
            return CONSTRUCTIONS.get();
        }

        public static int invocations()
        {
            return INVOCATIONS.get();
        }

        public static void reset()
        {
            CONSTRUCTIONS.set(0);
            INVOCATIONS.set(0);
        }
    }

    public static final class WideNullableFunction
            extends SqlScalarFunction
    {
        private static final List<Type> ARGUMENT_TYPES = nCopies(65, BIGINT);

        private WideNullableFunction()
        {
            super(FunctionMetadata.scalarBuilder("test_wide_nullable")
                    .signature(wideSignature())
                    .argumentNullability(nCopies(65, true))
                    .hidden()
                    .description("test wide boxed-nullable arguments")
                    .build());
        }

        private static Signature wideSignature()
        {
            Signature.Builder signature = Signature.builder().returnType(BOOLEAN);
            ARGUMENT_TYPES.forEach(signature::argumentType);
            return signature.build();
        }

        @Override
        public SpecializedSqlScalarFunction specialize(BoundSignature boundSignature, FunctionDependencies functionDependencies)
        {
            MethodHandle methodHandle = dropArguments(
                    methodHandle(WideNullableFunction.class, "isNull", Long.class),
                    1,
                    nCopies(64, Long.class));
            return new ChoicesSpecializedSqlScalarFunction(
                    boundSignature,
                    FAIL_ON_NULL,
                    nCopies(65, BOXED_NULLABLE),
                    methodHandle);
        }

        public static boolean isNull(Long value)
        {
            return value == null;
        }
    }

    public static final class RecordingLambdaFunction
            extends SqlScalarFunction
    {
        private static final ThreadLocal<List<Object>> LAMBDAS = ThreadLocal.withInitial(ArrayList::new);
        private static final ThreadLocal<List<Long>> RESULTS = ThreadLocal.withInitial(ArrayList::new);

        private RecordingLambdaFunction()
        {
            super(FunctionMetadata.scalarBuilder("test_record_lambda")
                    .signature(Signature.builder()
                            .returnType(BOOLEAN)
                            .argumentType(new FunctionType(ImmutableList.of(BIGINT), BIGINT))
                            .build())
                    .hidden()
                    .description("record generated lambda identities")
                    .build());
        }

        @Override
        public SpecializedSqlScalarFunction specialize(BoundSignature boundSignature, FunctionDependencies functionDependencies)
        {
            return new ChoicesSpecializedSqlScalarFunction(
                    boundSignature,
                    FAIL_ON_NULL,
                    ImmutableList.of(FUNCTION),
                    ImmutableList.of(UnaryFunctionInterface.class),
                    methodHandle(RecordingLambdaFunction.class, "record", ConnectorSession.class, UnaryFunctionInterface.class),
                    Optional.empty());
        }

        public static boolean record(ConnectorSession session, UnaryFunctionInterface lambda)
        {
            LAMBDAS.get().add(lambda);
            RESULTS.get().add((Long) lambda.apply(0L));
            return true;
        }

        public static List<Object> lambdas()
        {
            return ImmutableList.copyOf(LAMBDAS.get());
        }

        public static Object onlyLambda()
        {
            assertThat(LAMBDAS.get()).isNotEmpty();
            Object lambda = LAMBDAS.get().getFirst();
            assertThat(LAMBDAS.get()).allMatch(value -> value == lambda);
            return lambda;
        }

        public static List<Long> results()
        {
            return ImmutableList.copyOf(RESULTS.get());
        }

        public static void reset()
        {
            LAMBDAS.get().clear();
            RESULTS.get().clear();
        }

        public static void clear()
        {
            LAMBDAS.remove();
            RESULTS.remove();
        }
    }

    @ScalarFunction("tracking_boolean")
    public static final class TrackingBooleanFunction
    {
        private TrackingBooleanFunction() {}

        @SqlNullable
        @SqlType("boolean")
        public static Boolean trackingBoolean(@SqlType("bigint") long id, @SqlNullable @SqlType("boolean") Boolean value)
        {
            LOGICAL_CALLS.get().add(id);
            if (id == THROWING_TERM) {
                throw new IllegalStateException("throwing logical term");
            }
            return value;
        }
    }

    public static final class WideSumFunction
            extends SqlScalarFunction
    {
        private static final int ARG_COUNT = 100;

        private WideSumFunction()
        {
            super(FunctionMetadata.scalarBuilder("test_wide_sum_100")
                    .signature(wideSignature())
                    .hidden()
                    .description("sum 100 bigint arguments")
                    .build());
        }

        private static Signature wideSignature()
        {
            Signature.Builder signature = Signature.builder().returnType(BIGINT);
            nCopies(ARG_COUNT, BIGINT).forEach(signature::argumentType);
            return signature.build();
        }

        @Override
        public SpecializedSqlScalarFunction specialize(BoundSignature boundSignature, FunctionDependencies functionDependencies)
        {
            MethodHandle handle = methodHandle(WideSumFunction.class, "sum", long[].class)
                    .asCollector(long[].class, ARG_COUNT);
            return new ChoicesSpecializedSqlScalarFunction(
                    boundSignature,
                    FAIL_ON_NULL,
                    nCopies(ARG_COUNT, NEVER_NULL),
                    handle);
        }

        public static long sum(long... values)
        {
            long total = 0;
            for (long value : values) {
                total += value;
            }
            return total;
        }
    }

    private static final class HiddenFunction
            extends SqlScalarFunction
    {
        private final MethodHandle methodHandle;
        private final List<InvocationArgumentConvention> argumentConventions;
        private final Optional<MethodHandle> instanceFactory;

        private HiddenFunction(String name, Type returnType, MethodHandle methodHandle, List<Type> argumentTypes)
        {
            this(name, returnType, methodHandle, argumentTypes, Optional.empty());
        }

        private HiddenFunction(String name, Type returnType, MethodHandle methodHandle, List<Type> argumentTypes, Optional<MethodHandle> instanceFactory)
        {
            super(functionMetadata(name, returnType, argumentTypes));
            this.methodHandle = requireNonNull(methodHandle, "methodHandle is null");
            this.argumentConventions = nCopies(argumentTypes.size(), NEVER_NULL);
            this.instanceFactory = requireNonNull(instanceFactory, "instanceFactory is null");
        }

        @Override
        public SpecializedSqlScalarFunction specialize(BoundSignature boundSignature, FunctionDependencies functionDependencies)
        {
            return new ChoicesSpecializedSqlScalarFunction(boundSignature, FAIL_ON_NULL, argumentConventions, methodHandle, instanceFactory);
        }

        private static FunctionMetadata functionMetadata(String name, Type returnType, List<Type> argumentTypes)
        {
            Signature.Builder signature = Signature.builder()
                    .returnType(returnType);
            argumentTypes.forEach(signature::argumentType);
            return FunctionMetadata.scalarBuilder(name)
                    .signature(signature.build())
                    .hidden()
                    .description("test hidden type function")
                    .build();
        }
    }

    private static final class HiddenType
            extends AbstractVariableWidthType
    {
        private static final TypeDescriptor TYPE_SIGNATURE = new TypeDescriptor("test_hidden");

        private final Constructor<?> constructor;
        private final Field valueField;

        private HiddenType(Class<?> javaType)
        {
            super(TYPE_SIGNATURE, javaType);
            try {
                constructor = javaType.getConstructor(int.class);
            }
            catch (NoSuchMethodException e) {
                throw new RuntimeException(e);
            }
            valueField = field(javaType, "value");
        }

        @Override
        public Object getObjectValue(Block block, int position)
        {
            if (block.isNull(position)) {
                return null;
            }
            return getSlice(block, position).getInt(0);
        }

        @Override
        public Object getObject(Block block, int position)
        {
            try {
                return constructor.newInstance(getSlice(block, position).getInt(0));
            }
            catch (ReflectiveOperationException e) {
                throw new RuntimeException(e);
            }
        }

        @Override
        public Slice getSlice(Block block, int position)
        {
            VariableWidthBlock valueBlock = (VariableWidthBlock) block.getUnderlyingValueBlock();
            return valueBlock.getSlice(block.getUnderlyingValuePosition(position));
        }

        @Override
        public void writeSlice(BlockBuilder blockBuilder, Slice value)
        {
            writeSlice(blockBuilder, value, 0, value.length());
        }

        @Override
        public void writeSlice(BlockBuilder blockBuilder, Slice value, int offset, int length)
        {
            ((VariableWidthBlockBuilder) blockBuilder).writeEntry(value, offset, length);
        }

        @Override
        public void writeObject(BlockBuilder blockBuilder, Object value)
        {
            try {
                Slice slice = allocate(Integer.BYTES);
                slice.setInt(0, valueField.getInt(value));
                writeSlice(blockBuilder, slice);
            }
            catch (IllegalAccessException e) {
                throw new RuntimeException(e);
            }
        }
    }
}
