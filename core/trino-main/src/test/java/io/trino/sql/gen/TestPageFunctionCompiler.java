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
import io.airlift.bytecode.ClassDefinition;
import io.airlift.bytecode.DynamicClassLoader;
import io.airlift.bytecode.FieldDefinition;
import io.airlift.bytecode.MethodDefinition;
import io.airlift.bytecode.Parameter;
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
import io.trino.spi.block.ArrayBlockBuilder;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.MapBlockBuilder;
import io.trino.spi.block.RowBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.block.VariableWidthBlockBuilder;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.function.BoundSignature;
import io.trino.spi.function.FunctionDependencies;
import io.trino.spi.function.FunctionMetadata;
import io.trino.spi.function.InvocationConvention.InvocationArgumentConvention;
import io.trino.spi.function.Signature;
import io.trino.spi.type.AbstractVariableWidthType;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.FunctionType;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeDescriptor;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.PlannerContext;
import io.trino.sql.gen.ColumnarProjectionAssertions.Input;
import io.trino.sql.ir.Array;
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
import io.trino.transaction.TransactionManager;
import org.junit.jupiter.api.Test;

import java.lang.invoke.MethodHandle;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Supplier;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.bytecode.Access.FINAL;
import static io.airlift.bytecode.Access.PUBLIC;
import static io.airlift.bytecode.Access.STATIC;
import static io.airlift.bytecode.Access.a;
import static io.airlift.bytecode.ClassGenerator.classGenerator;
import static io.airlift.bytecode.Parameter.arg;
import static io.airlift.bytecode.ParameterizedType.type;
import static io.airlift.slice.Slices.allocate;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.block.BlockAssertions.assertBlockEquals;
import static io.trino.block.BlockAssertions.createBooleansBlock;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.block.BlockAssertions.createRepeatedValuesBlock;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.operator.scalar.ArrayTransformFunction.ARRAY_TRANSFORM_NAME;
import static io.trino.operator.scalar.JoniRegexpCasts.joniRegexp;
import static io.trino.operator.scalar.StringFunctions.castVarcharToCodePoints;
import static io.trino.spi.StandardErrorCode.NUMERIC_VALUE_OUT_OF_RANGE;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.NEVER_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.function.OperatorType.ADD;
import static io.trino.spi.function.OperatorType.SUBSCRIPT;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VarcharType.createVarcharType;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.gen.ArrayConstructorCodeGenerator.LARGE_ARRAY_ELEMENT_COUNT;
import static io.trino.sql.gen.ColumnarProjectionAssertions.longBlock;
import static io.trino.sql.gen.ColumnarProjectionAssertions.region;
import static io.trino.sql.gen.RowConstructorCodeGenerator.MEGAMORPHIC_FIELD_COUNT;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN;
import static io.trino.sql.ir.ComparisonOperator.IDENTICAL;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN;
import static io.trino.sql.ir.IrExpressions.call;
import static io.trino.sql.ir.IrExpressions.cast;
import static io.trino.sql.ir.IrExpressions.constantNull;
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
import static io.trino.util.CompilerUtils.makeClassName;
import static io.trino.util.Reflection.constructorMethodHandle;
import static io.trino.util.Reflection.field;
import static io.trino.util.Reflection.methodHandle;
import static java.lang.invoke.MethodHandles.insertArguments;
import static java.util.Collections.nCopies;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;

public class TestPageFunctionCompiler
{
    // too many elements to be generated inline in a single method, so such arrays only compile when split into helper methods
    private static final int HUGE_ARRAY_ELEMENT_COUNT = 5000;
    private static final TypeOperators TYPE_OPERATORS = new TypeOperators();
    private static final TestingFunctionResolution FUNCTION_RESOLUTION = new TestingFunctionResolution();
    private static final ColumnarProjectionAssertions COLUMNAR = new ColumnarProjectionAssertions(FUNCTION_RESOLUTION);
    private static final Map<Symbol, Integer> LAYOUT = ImmutableMap.of(new Symbol(BIGINT, "$col_0"), 2);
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
        // Null RLE operand after the first operand is skipped
        Block nullRun = RunLengthEncodedBlock.create(BIGINT.createNullBlock(), 8);
        COLUMNAR.assertEquivalent(
                new Coalesce(new Reference(BIGINT, "a"), new Reference(BIGINT, "nullRun"), new Reference(BIGINT, "b")),
                new Input("a", BIGINT, a),
                new Input("nullRun", BIGINT, nullRun),
                new Input("b", BIGINT, b));

        // Variable-width strings
        Block s1 = createStringsBlock("first", null, "third", null, null, "sixth");
        Block s2 = createStringsBlock("x", "second", null, null, "fifth", "y");
        COLUMNAR.assertEquivalent(
                new Coalesce(new Reference(VARCHAR, "s1"), new Reference(VARCHAR, "s2"), new Constant(VARCHAR, utf8Slice("fallback"))),
                new Input("s1", VARCHAR, s1),
                new Input("s2", VARCHAR, s2));

        // Trailing operand is not loaded when earlier operands cover every selected row
        Coalesce threeArgs = new Coalesce(new Reference(BIGINT, "a"), new Reference(BIGINT, "b"), new Reference(BIGINT, "c"));
        PageProjection threeArgsProjection = FUNCTION_RESOLUTION.getPageFunctionCompiler()
                .compileProjection(
                        threeArgs,
                        ImmutableMap.of(
                                new Symbol(BIGINT, "a"), 0,
                                new Symbol(BIGINT, "b"), 1,
                                new Symbol(BIGINT, "c"), 2),
                        SQL_STANDARD,
                        Optional.empty())
                .get();
        TestingSourcePage coveredByFirstTwo = new TestingSourcePage(
                2,
                createLongsBlock(1L, null),
                createLongsBlock(null, 2L),
                createLongsBlock(3L, 4L));
        Block coveredResult = threeArgsProjection.project(
                SESSION,
                threeArgsProjection.getInputChannels().getInputChannels(coveredByFirstTwo),
                SelectedPositions.positionsRange(0, 2));
        assertBlockValues(coveredResult, 1L, 2L);
        assertThat(coveredByFirstTwo.wasLoaded(0)).isTrue();
        assertThat(coveredByFirstTwo.wasLoaded(1)).isTrue();
        assertThat(coveredByFirstTwo.wasLoaded(2)).isFalse();

        TestingSourcePage needsThird = new TestingSourcePage(
                2,
                createLongsBlock(1L, null),
                createLongsBlock(null, null),
                createLongsBlock(3L, 4L));
        Block thirdResult = threeArgsProjection.project(
                SESSION,
                threeArgsProjection.getInputChannels().getInputChannels(needsThird),
                SelectedPositions.positionsRange(0, 2));
        assertBlockValues(thirdResult, 1L, 4L);
        assertThat(needsThird.wasLoaded(2)).isTrue();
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

        TransactionManager transactionManager = createTestTransactionManager();
        PlannerContext plannerContext = plannerContextBuilder()
                .withTransactionManager(transactionManager)
                .addType(hiddenType)
                .addFunctions(InternalFunctionBundle.builder()
                        .function(new HiddenFunction("test_hidden_constructor", hiddenType, hiddenFunctions.constructor(), ImmutableList.of()))
                        .function(new HiddenFunction("test_hidden_identity", hiddenType, hiddenFunctions.identity(), ImmutableList.of(hiddenType)))
                        .build())
                .build();
        TestingFunctionResolution functionResolution = new TestingFunctionResolution(transactionManager, plannerContext);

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
    void testProjectionWithLargeInputBackedArray()
    {
        Expression array = new Array(BIGINT, nCopies(HUGE_ARRAY_ELEMENT_COUNT, new Reference(BIGINT, "$col_0")));
        Block result = projectAll(array, ImmutableMap.of(new Symbol(BIGINT, "$col_0"), 0), new Page(createLongsBlock(1L, null, 3L)));

        ArrayType arrayType = new ArrayType(BIGINT);
        assertThat(arrayType.getObjectValue(result, 0)).isEqualTo(nCopies(HUGE_ARRAY_ELEMENT_COUNT, 1L));
        assertThat(arrayType.getObjectValue(result, 1)).isEqualTo(nCopies(HUGE_ARRAY_ELEMENT_COUNT, null));
        assertThat(arrayType.getObjectValue(result, 2)).isEqualTo(nCopies(HUGE_ARRAY_ELEMENT_COUNT, 3L));
    }

    @Test
    void testFilterWithLargeInputBackedArray()
    {
        Expression array = new Array(BIGINT, nCopies(HUGE_ARRAY_ELEMENT_COUNT, new Reference(BIGINT, "$col_0")));
        PageFilter compiled = FUNCTION_RESOLUTION.getPageFunctionCompiler()
                .compileFilter(comparison(GREATER_THAN, cardinality(array), new Constant(BIGINT, 0L)), ImmutableMap.of(new Symbol(BIGINT, "$col_0"), 0), SQL_STANDARD, Optional.empty())
                .get();

        SourcePage inputPage = compiled.getInputChannels().getInputChannels(SourcePage.create(createLongBlockPage(0, 1, 2, 3, 4)));
        assertThat(compiled.filter(SESSION, inputPage).size()).isEqualTo(5);
    }

    @Test
    void testLargeArrayOfStatefulFunctionCalls()
    {
        // every call of the function holds an instance in a field of the generated class, which all have to be initialized by its constructor
        ResolvedFunction formatNumber = FUNCTION_RESOLUTION.resolveFunction("format_number", fromTypes(BIGINT));
        Expression array = new Array(VARCHAR, nCopies(HUGE_ARRAY_ELEMENT_COUNT, new Call(formatNumber, ImmutableList.of(new Reference(BIGINT, "$col_0")))));
        Block result = projectAll(array, ImmutableMap.of(new Symbol(BIGINT, "$col_0"), 0), new Page(createLongsBlock(1_500L)));

        assertThat(new ArrayType(VARCHAR).getObjectValue(result, 0)).isEqualTo(nCopies(HUGE_ARRAY_ELEMENT_COUNT, "1.5K"));
    }

    @Test
    void testFilterWithLargeSessionDependentArray()
    {
        ResolvedFunction currentTimeZone = FUNCTION_RESOLUTION.resolveFunction("current_timezone", fromTypes());
        Expression array = new Array(VARCHAR, nCopies(HUGE_ARRAY_ELEMENT_COUNT, new Call(currentTimeZone, ImmutableList.of())));
        PageFilter compiled = FUNCTION_RESOLUTION.getPageFunctionCompiler()
                .compileFilter(comparison(GREATER_THAN, cardinality(array), new Constant(BIGINT, 0L)), ImmutableMap.of(new Symbol(BIGINT, "$col_0"), 0), SQL_STANDARD, Optional.empty())
                .get();

        SourcePage inputPage = compiled.getInputChannels().getInputChannels(SourcePage.create(createLongBlockPage(0, 1, 2)));
        assertThat(compiled.filter(SESSION, inputPage).size()).isEqualTo(3);
    }

    @Test
    void testLargeArrayConstructorInsideLambda()
    {
        ArrayType inputArrayType = new ArrayType(BIGINT);
        ArrayType outputArrayType = new ArrayType(inputArrayType);
        ResolvedFunction transform = FUNCTION_RESOLUTION.resolveFunction(ARRAY_TRANSFORM_NAME, fromTypes(inputArrayType, new FunctionType(ImmutableList.of(BIGINT), inputArrayType)));
        Expression lambdaBody = new Array(BIGINT, nCopies(HUGE_ARRAY_ELEMENT_COUNT, new Reference(BIGINT, "x")));
        Expression expression = call(transform, new Reference(inputArrayType, "$col_0"), new Lambda(ImmutableList.of(new Symbol(BIGINT, "x")), lambdaBody));

        Page page = createSingleArrayPage(inputArrayType, 1, 2);
        Block result = projectAll(expression, ImmutableMap.of(new Symbol(inputArrayType, "$col_0"), 0), page);

        assertThat(outputArrayType.getObjectValue(result, 0)).isEqualTo(ImmutableList.of(nCopies(HUGE_ARRAY_ELEMENT_COUNT, 1L), nCopies(HUGE_ARRAY_ELEMENT_COUNT, 2L)));
    }

    @Test
    void testLargeArrayConstructorInsideLet()
    {
        Expression array = new Array(BIGINT, nCopies(HUGE_ARRAY_ELEMENT_COUNT, new Reference(BIGINT, "bound")));
        Expression let = new Let(new Symbol(BIGINT, "bound"), new Reference(BIGINT, "$col_0"), array);
        Block result = projectAll(let, ImmutableMap.of(new Symbol(BIGINT, "$col_0"), 0), new Page(createLongsBlock(1L, null, 3L)));

        ArrayType arrayType = new ArrayType(BIGINT);
        assertThat(arrayType.getObjectValue(result, 0)).isEqualTo(nCopies(HUGE_ARRAY_ELEMENT_COUNT, 1L));
        assertThat(arrayType.getObjectValue(result, 1)).isEqualTo(nCopies(HUGE_ARRAY_ELEMENT_COUNT, null));
        assertThat(arrayType.getObjectValue(result, 2)).isEqualTo(nCopies(HUGE_ARRAY_ELEMENT_COUNT, 3L));
    }

    @Test
    void testNestedLargeArrayConstructorsInsideLets()
    {
        List<Expression> innerElements = IntStream.range(0, HUGE_ARRAY_ELEMENT_COUNT)
                .<Expression>mapToObj(i -> new Reference(BIGINT, i % 2 == 0 ? "outer" : "inner"))
                .collect(toImmutableList());
        Expression innerArray = new Let(new Symbol(BIGINT, "inner"), new Constant(BIGINT, 20L), new Array(BIGINT, innerElements));
        Expression nested = new Let(new Symbol(BIGINT, "outer"), new Constant(BIGINT, 10L), new Array(new ArrayType(BIGINT), nCopies(2, innerArray)));
        Block result = projectAll(nested, ImmutableMap.of(), new Page(createLongsBlock(1L)));

        List<Long> expectedInner = IntStream.range(0, HUGE_ARRAY_ELEMENT_COUNT).mapToObj(i -> i % 2 == 0 ? 10L : 20L).collect(toImmutableList());
        assertThat(new ArrayType(new ArrayType(BIGINT)).getObjectValue(result, 0)).isEqualTo(nCopies(2, expectedInner));
    }

    @Test
    void testNestedSplitLargeArrayConstructors()
    {
        // the inner arrays are split inside helpers of the outer array, which see the outer Let as parameters
        // and the inner Let as temporary variables, so the parameters of the inner helpers must not share names
        int count = LARGE_ARRAY_ELEMENT_COUNT + 36;
        List<Expression> innerElements = IntStream.range(0, count)
                .<Expression>mapToObj(i -> new Reference(BIGINT, i % 2 == 0 ? "inner" : "outer"))
                .collect(toImmutableList());
        Expression innerArray = new Let(new Symbol(BIGINT, "inner"), new Constant(BIGINT, 20L), new Array(BIGINT, innerElements));
        Expression nested = new Let(new Symbol(BIGINT, "outer"), new Constant(BIGINT, 10L), new Array(new ArrayType(BIGINT), nCopies(count, innerArray)));
        Block result = projectAll(nested, ImmutableMap.of(), new Page(createLongsBlock(1L)));

        List<Long> expectedInner = IntStream.range(0, count).mapToObj(i -> i % 2 == 0 ? 20L : 10L).collect(toImmutableList());
        assertThat(new ArrayType(new ArrayType(BIGINT)).getObjectValue(result, 0)).isEqualTo(nCopies(count, expectedInner));
    }

    @Test
    void testLargeArrayConstructorWithElementReferencingManyLets()
    {
        // one element needs more parameter slots than a helper method has, so the array is generated inline
        int letCount = 130;
        List<Expression> references = IntStream.range(0, letCount)
                .<Expression>mapToObj(i -> new Reference(BIGINT, "let" + i))
                .collect(toImmutableList());
        List<Expression> elements = ImmutableList.<Expression>builder()
                .add(new Coalesce(references))
                .addAll(nCopies(LARGE_ARRAY_ELEMENT_COUNT, new Reference(BIGINT, "let0")))
                .build();
        Expression expression = new Array(BIGINT, elements);
        for (int i = letCount - 1; i >= 0; i--) {
            expression = new Let(new Symbol(BIGINT, "let" + i), new Constant(BIGINT, i + 7L), expression);
        }
        Block result = projectAll(expression, ImmutableMap.of(), new Page(createLongsBlock(1L)));

        assertThat(new ArrayType(BIGINT).getObjectValue(result, 0)).isEqualTo(nCopies(LARGE_ARRAY_ELEMENT_COUNT + 1, 7L));
    }

    @Test
    void testLargeArrayConstructorReferencingSimpleCaseOperand()
    {
        // the operand of a simple CASE is bound as a Let, so the elements receive it as a parameter of the helper
        Expression array = new Array(BIGINT, nCopies(LARGE_ARRAY_ELEMENT_COUNT + 1, new Reference(BIGINT, "x")));
        Expression predicate = new Lambda(ImmutableList.of(new Symbol(BIGINT, "x")), comparison(GREATER_THAN, cardinality(array), new Constant(BIGINT, 0L)));
        Expression match = new Match(
                new Reference(BIGINT, "$col_0"),
                ImmutableList.of(new MatchClause(predicate, new Constant(BIGINT, 1L))),
                new Constant(BIGINT, 0L));
        Block result = projectAll(match, ImmutableMap.of(new Symbol(BIGINT, "$col_0"), 0), new Page(createLongsBlock(5L, 6L)));

        assertThat(BIGINT.getLong(result, 0)).isEqualTo(1L);
        assertThat(BIGINT.getLong(result, 1)).isEqualTo(1L);
    }

    @Test
    void testLargeArrayConstructorWithBulkyElements()
    {
        RowType rowType = RowType.anonymous(nCopies(8, VARCHAR));
        Expression row = new Row(nCopies(8, new Reference(VARCHAR, "$col_0")), rowType);
        Block result = projectAll(new Array(rowType, nCopies(1000, row)), ImmutableMap.of(new Symbol(VARCHAR, "$col_0"), 0), new Page(createStringsBlock("abc", "xyz")));

        ArrayType arrayType = new ArrayType(rowType);
        assertThat(arrayType.getObjectValue(result, 0)).isEqualTo(nCopies(1000, nCopies(8, "abc")));
        assertThat(arrayType.getObjectValue(result, 1)).isEqualTo(nCopies(1000, nCopies(8, "xyz")));
    }

    private static Expression cardinality(Expression array)
    {
        return new Call(FUNCTION_RESOLUTION.resolveFunction("cardinality", fromTypes(array.type())), ImmutableList.of(array));
    }

    private Block projectAll(Expression expression, Map<Symbol, Integer> layout, Page page)
    {
        PageProjection projection = FUNCTION_RESOLUTION.getPageFunctionCompiler()
                .compileProjection(expression, layout, SQL_STANDARD, Optional.empty())
                .get();
        return project(projection, page, SelectedPositions.positionsRange(0, page.getPositionCount()));
    }

    @Test
    public void testCompiledClassesAreHidden()
            throws ReflectiveOperationException
    {
        PageFunctionCompiler compiler = FUNCTION_RESOLUTION.getPageFunctionCompiler();

        PageProjection projection = compiler.compileProjection(ADD_10_EXPRESSION, LAYOUT, SQL_STANDARD, Optional.empty()).get();
        Field workFactoryField = projection.getClass().getDeclaredField("pageProjectionWorkFactory");
        workFactoryField.setAccessible(true);
        Class<?> workClass = ((MethodHandle) workFactoryField.get(projection)).type().returnType();
        assertThat(workClass.isHidden()).isTrue();
        // names are stable unless class dumping is enabled; the JVM appends the unique suffix
        assertThat(workClass.getName()).matches("io\\.trino\\.\\$gen\\.PageProjectionWork/0x[0-9a-f]+");

        Expression filter = comparison(GREATER_THAN, new Reference(BIGINT, "$col_0"), new Constant(BIGINT, 2L));
        PageFilter pageFilter = compiler.compileFilter(filter, LAYOUT, SQL_STANDARD, Optional.empty()).get();
        assertThat(pageFilter.getClass().isHidden()).isTrue();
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
    public void testLambdaCapturingNothingIsHeldInAField()
            throws ReflectiveOperationException
    {
        MapType mapType = new MapType(BIGINT, BIGINT, TYPE_OPERATORS);
        ResolvedFunction mapFilter = FUNCTION_RESOLUTION.resolveFunction("map_filter", fromTypes(mapType, new FunctionType(ImmutableList.of(BIGINT, BIGINT), BOOLEAN)));
        // the lambda body reads neither the enclosing row nor any captured value
        Expression projection = call(
                mapFilter,
                new Reference(mapType, "$col_0"),
                new Lambda(ImmutableList.of(new Symbol(BIGINT, "k"), new Symbol(BIGINT, "v")), new Constant(BOOLEAN, true)));

        PageProjection compiled = FUNCTION_RESOLUTION.getPageFunctionCompiler()
                .compileProjection(projection, ImmutableMap.of(new Symbol(mapType, "$col_0"), 0), SQL_STANDARD, Optional.empty())
                .get();

        Field workFactoryField = compiled.getClass().getDeclaredField("pageProjectionWorkFactory");
        workFactoryField.setAccessible(true);
        Class<?> workClass = ((MethodHandle) workFactoryField.get(compiled)).type().returnType();

        // the lambda is built into a field of the class that evaluates it, rather than by
        // every evaluation, so a projection over a page builds one lambda and not one per row
        assertThat(workClass.getDeclaredFields())
                .anyMatch(field -> field.getName().endsWith("_instance"));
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

        // Separately created JSON paths with the same pattern: cache hit
        cacheCompiler.compileProjection(call(jsonExtractScalar, input, new Constant(JSON_PATH, new JsonPath("$.a"))), layout, SQL_STANDARD, Optional.empty());
        cacheCompiler.compileProjection(call(jsonExtractScalar, input, new Constant(JSON_PATH, new JsonPath("$.a"))), layout, SQL_STANDARD, Optional.empty());
        assertThat(cacheCompiler.getProjectionCache().getRequestCount()).isEqualTo(2);
        assertThat(cacheCompiler.getProjectionCache().getLoadCount()).isEqualTo(1);

        // Different JSON path: cache miss
        cacheCompiler.compileProjection(call(jsonExtractScalar, input, new Constant(JSON_PATH, new JsonPath("$.b"))), layout, SQL_STANDARD, Optional.empty());
        assertThat(cacheCompiler.getProjectionCache().getRequestCount()).isEqualTo(3);
        assertThat(cacheCompiler.getProjectionCache().getLoadCount()).isEqualTo(2);

        // Separately created Joni regexps with the same pattern: cache hit
        cacheCompiler.compileProjection(call(joniRegexpLike, input, new Constant(JONI_REGEXP, joniRegexp(utf8Slice("a.*")))), layout, SQL_STANDARD, Optional.empty());
        cacheCompiler.compileProjection(call(joniRegexpLike, input, new Constant(JONI_REGEXP, joniRegexp(utf8Slice("a.*")))), layout, SQL_STANDARD, Optional.empty());
        assertThat(cacheCompiler.getProjectionCache().getRequestCount()).isEqualTo(5);
        assertThat(cacheCompiler.getProjectionCache().getLoadCount()).isEqualTo(3);

        // Different Joni regexp: cache miss
        cacheCompiler.compileProjection(call(joniRegexpLike, input, new Constant(JONI_REGEXP, joniRegexp(utf8Slice("b.*")))), layout, SQL_STANDARD, Optional.empty());
        assertThat(cacheCompiler.getProjectionCache().getRequestCount()).isEqualTo(6);
        assertThat(cacheCompiler.getProjectionCache().getLoadCount()).isEqualTo(4);

        // Separately created code points with the same content: cache hit
        cacheCompiler.compileProjection(call(leftTrim, input, new Constant(CODE_POINTS, castVarcharToCodePoints(utf8Slice("ab")))), layout, SQL_STANDARD, Optional.empty());
        cacheCompiler.compileProjection(call(leftTrim, input, new Constant(CODE_POINTS, castVarcharToCodePoints(utf8Slice("ab")))), layout, SQL_STANDARD, Optional.empty());
        assertThat(cacheCompiler.getProjectionCache().getRequestCount()).isEqualTo(8);
        assertThat(cacheCompiler.getProjectionCache().getLoadCount()).isEqualTo(5);

        // Different code points: cache miss
        cacheCompiler.compileProjection(call(leftTrim, input, new Constant(CODE_POINTS, castVarcharToCodePoints(utf8Slice("ac")))), layout, SQL_STANDARD, Optional.empty());
        assertThat(cacheCompiler.getProjectionCache().getRequestCount()).isEqualTo(9);
        assertThat(cacheCompiler.getProjectionCache().getLoadCount()).isEqualTo(6);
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

    private static HiddenFunctions createHiddenFunctions()
    {
        ClassDefinition classDefinition = new ClassDefinition(
                a(PUBLIC, FINAL),
                makeClassName("HiddenValue"),
                type(Object.class));
        FieldDefinition valueField = classDefinition.declareField(a(PUBLIC), "value", int.class);

        Parameter constructorValue = arg("value", int.class);
        MethodDefinition constructor = classDefinition.declareConstructor(a(PUBLIC), constructorValue);
        constructor.getBody()
                .append(constructor.getThis())
                .invokeConstructor(Object.class)
                .append(constructor.getThis().setField(valueField, constructorValue))
                .ret();

        Parameter identityValue = arg("value", classDefinition.getType());
        MethodDefinition identity = classDefinition.declareMethod(a(PUBLIC, STATIC), "identity", classDefinition.getType(), identityValue);
        identity.getBody()
                .append(identityValue.ret());

        // defined in a separate class loader so the tests exercise the per accessed class
        // lookup anchors for types the engine loader cannot see
        Class<?> hiddenClass = classGenerator(new DynamicClassLoader(TestPageFunctionCompiler.class.getClassLoader()))
                .defineClass(classDefinition, Object.class);
        return new HiddenFunctions(
                new HiddenType(hiddenClass),
                insertArguments(constructorMethodHandle(hiddenClass, int.class), 0, 42),
                methodHandle(hiddenClass, "identity", hiddenClass));
    }

    private record HiddenFunctions(Type type, MethodHandle constructor, MethodHandle identity) {}

    private static final class HiddenFunction
            extends SqlScalarFunction
    {
        private final MethodHandle methodHandle;
        private final List<InvocationArgumentConvention> argumentConventions;

        private HiddenFunction(String name, Type returnType, MethodHandle methodHandle, List<Type> argumentTypes)
        {
            super(functionMetadata(name, returnType, argumentTypes));
            this.methodHandle = requireNonNull(methodHandle, "methodHandle is null");
            this.argumentConventions = nCopies(argumentTypes.size(), NEVER_NULL);
        }

        @Override
        public SpecializedSqlScalarFunction specialize(BoundSignature boundSignature, FunctionDependencies functionDependencies)
        {
            return new ChoicesSpecializedSqlScalarFunction(boundSignature, FAIL_ON_NULL, argumentConventions, methodHandle);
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
