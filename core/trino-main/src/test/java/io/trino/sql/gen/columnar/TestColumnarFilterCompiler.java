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
package io.trino.sql.gen.columnar;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.airlift.slice.XxHash64;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.spi.Page;
import io.trino.spi.Plugin;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.BlockBuilderStatus;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.IntArrayBlock;
import io.trino.spi.block.IntArrayBlockBuilder;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.function.BlockIndex;
import io.trino.spi.function.BlockPosition;
import io.trino.spi.function.FlatFixed;
import io.trino.spi.function.FlatFixedOffset;
import io.trino.spi.function.FlatVariableOffset;
import io.trino.spi.function.FlatVariableWidth;
import io.trino.spi.function.OperatorType;
import io.trino.spi.function.ScalarOperator;
import io.trino.spi.type.AbstractIntType;
import io.trino.spi.type.AbstractLongType;
import io.trino.spi.type.AbstractType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.FixedWidthType;
import io.trino.spi.type.Int128;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeDescriptor;
import io.trino.spi.type.TypeOperatorDeclaration;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.ir.ComparisonOperator;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.In;
import io.trino.sql.ir.IrExpressions;
import io.trino.sql.ir.Logical;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.type.CharVarcharCoercion;
import org.junit.jupiter.api.Test;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.Map;
import java.util.Optional;
import java.util.function.Supplier;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.slice.Slices.EMPTY_SLICE;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.block.BlockAssertions.createDoubleSequenceBlock;
import static io.trino.block.BlockAssertions.createIntsBlock;
import static io.trino.block.BlockAssertions.createLongDecimalSequenceBlock;
import static io.trino.block.BlockAssertions.createLongDecimalsBlock;
import static io.trino.block.BlockAssertions.createLongSequenceBlock;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.block.BlockAssertions.createStringSequenceBlock;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.spi.function.OperatorType.COMPARISON_UNORDERED_LAST;
import static io.trino.spi.function.OperatorType.EQUAL;
import static io.trino.spi.function.OperatorType.HASH_CODE;
import static io.trino.spi.function.OperatorType.LESS_THAN_OR_EQUAL;
import static io.trino.spi.function.OperatorType.READ_VALUE;
import static io.trino.spi.function.OperatorType.XX_HASH_64;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.CharType.createCharType;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.TypeOperatorDeclaration.extractOperatorDeclaration;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VarcharType.createVarcharType;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.gen.columnar.ColumnarFilterLoopGenerator.supportsRawRead;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN_OR_EQUAL;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN;
import static io.trino.sql.ir.IrExpressions.call;
import static io.trino.sql.ir.TestingIr.between;
import static io.trino.sql.ir.TestingIr.comparison;
import static io.trino.testing.TestingConnectorSession.SESSION;
import static java.lang.invoke.MethodHandles.lookup;
import static org.assertj.core.api.Assertions.assertThat;

public class TestColumnarFilterCompiler
{
    private static final CharVarcharCoercion CHAR_VARCHAR_COERCION = getCharVarcharCoercion(TEST_SESSION);
    private static final TestingFunctionResolution FUNCTION_RESOLUTION = new TestingFunctionResolution();
    private static final Expression FILTER = comparison(GREATER_THAN, new Reference(BIGINT, "$col_0"), new Constant(BIGINT, 2L));

    @Test
    public void testCache()
    {
        ColumnarFilterCompiler compiler = FUNCTION_RESOLUTION.getColumnarFilterCompiler(100);
        Map<Symbol, Integer> layout = ImmutableMap.of(new Symbol(BIGINT, "$col_0"), 2);

        // First compile: cache miss
        compiler.generateFilter(CHAR_VARCHAR_COERCION, FILTER, layout);
        assertThat(compiler.getFilterCache().getRequestCount()).isEqualTo(1);
        assertThat(compiler.getFilterCache().getLoadCount()).isEqualTo(1);

        // Second compile with same expression: cache hit
        compiler.generateFilter(CHAR_VARCHAR_COERCION, FILTER, layout);
        assertThat(compiler.getFilterCache().getRequestCount()).isEqualTo(2);
        assertThat(compiler.getFilterCache().getLoadCount()).isEqualTo(1);

        // Cached filter produces correct results
        ColumnarFilter filter = compiler.generateFilter(CHAR_VARCHAR_COERCION, FILTER, layout).orElseThrow().get();
        Block block = createLongSequenceBlock(0, 5);
        SourcePage page = filter.getInputChannels().getInputChannels(SourcePage.create(new Page(
                createLongSequenceBlock(0, 5),
                createLongSequenceBlock(0, 5),
                block)));
        int[] output = new int[5];
        int count = filter.filterPositionsRange(SESSION, output, 0, 5, page);
        // values > 2 at positions 3, 4
        assertThat(count).isEqualTo(2);
    }

    @Test
    public void testDynamicFilterInReusesGeneratedClass()
    {
        ColumnarFilterCompiler compiler = FUNCTION_RESOLUTION.getColumnarFilterCompiler(100);
        Map<Symbol, Integer> layout = ImmutableMap.of(new Symbol(BIGINT, "$col_0"), 0);
        Reference reference = new Reference(BIGINT, "$col_0");
        // Lists of 8+ values skip the lookupswitch path and take the set-field route
        Expression in1 = new In(reference, ImmutableList.of(
                new Constant(BIGINT, 1L),
                new Constant(BIGINT, 3L),
                new Constant(BIGINT, 5L),
                new Constant(BIGINT, 7L),
                new Constant(BIGINT, 9L),
                new Constant(BIGINT, 11L),
                new Constant(BIGINT, 13L),
                new Constant(BIGINT, 15L)));
        Expression in2 = new In(reference, ImmutableList.of(
                new Constant(BIGINT, 0L),
                new Constant(BIGINT, 2L),
                new Constant(BIGINT, 4L),
                new Constant(BIGINT, 6L),
                new Constant(BIGINT, 8L),
                new Constant(BIGINT, 10L),
                new Constant(BIGINT, 12L),
                new Constant(BIGINT, 14L)));

        ColumnarFilter filter1 = compiler.generateFilter(CHAR_VARCHAR_COERCION, in1, layout, true).orElseThrow().get();
        ColumnarFilter filter2 = compiler.generateFilter(CHAR_VARCHAR_COERCION, in2, layout, true).orElseThrow().get();

        // Different value sets share one generated class and stay out of the shared cache
        assertThat(filter2.getClass()).isEqualTo(filter1.getClass());
        assertThat(compiler.getFilterCache().getLoadCount()).isEqualTo(0);

        // describes itself like every other columnar filter class, but without the bound
        // value set, which can be arbitrarily large
        assertThat(filter1.toString()).startsWith("ColumnarFilter{IN dynamic filter");

        SourcePage page = filter1.getInputChannels().getInputChannels(SourcePage.create(new Page(createLongSequenceBlock(0, 10))));
        int[] output = new int[10];
        // matches values 1, 3, 5, 7, 9
        assertThat(filter1.filterPositionsRange(SESSION, output, 0, 10, page)).isEqualTo(5);

        // A negated IN has no shared class, and stays out of the shared cache as well
        assertThat(compiler.generateFilter(CHAR_VARCHAR_COERCION, IrExpressions.not(FUNCTION_RESOLUTION.getMetadata(), CHAR_VARCHAR_COERCION, in1), layout, true)).isPresent();
        assertThat(compiler.getFilterCache().getLoadCount()).isEqualTo(0);
    }

    @Test
    public void testDynamicFilterInVarchar()
    {
        ColumnarFilterCompiler compiler = FUNCTION_RESOLUTION.getColumnarFilterCompiler(100);
        Map<Symbol, Integer> layout = ImmutableMap.of(new Symbol(VARCHAR, "$col_0"), 0);
        Expression in1 = inExpression(VARCHAR, utf8Slice("1"), utf8Slice("3"), utf8Slice("5"), utf8Slice("7"), utf8Slice("9"));
        Expression in2 = inExpression(VARCHAR, utf8Slice("0"), utf8Slice("2"));

        ColumnarFilter filter1 = compiler.generateFilter(CHAR_VARCHAR_COERCION, in1, layout, true).orElseThrow().get();
        ColumnarFilter filter2 = compiler.generateFilter(CHAR_VARCHAR_COERCION, in2, layout, true).orElseThrow().get();

        assertThat(filter2.getClass()).isEqualTo(filter1.getClass());
        assertThat(compiler.getFilterCache().getLoadCount()).isEqualTo(0);

        // matches "1", "3", "5", "7", "9"
        assertMatchCount(filter1, createStringSequenceBlock(0, 10), 5);
        // dictionary "0" to "4" matches "1" and "3" at positions 1, 3, 6, 8
        assertMatchCount(filter1, DictionaryBlock.create(10, createStringSequenceBlock(0, 5), new int[] {0, 1, 2, 3, 4, 4, 3, 2, 1, 0}), 4);
        assertMatchCount(filter1, RunLengthEncodedBlock.create(createStringsBlock("3"), 10), 10);
        assertMatchCount(filter1, createStringsBlock("1", null, "2", null, "9"), 2);
    }

    @Test
    public void testDynamicFilterInDouble()
    {
        ColumnarFilterCompiler compiler = FUNCTION_RESOLUTION.getColumnarFilterCompiler(100);
        Map<Symbol, Integer> layout = ImmutableMap.of(new Symbol(DOUBLE, "$col_0"), 0);
        Expression in = inExpression(DOUBLE, 1.0, 3.0, 5.0);

        ColumnarFilter filter = compiler.generateFilter(CHAR_VARCHAR_COERCION, in, layout, true).orElseThrow().get();

        assertThat(compiler.getFilterCache().getLoadCount()).isEqualTo(0);
        assertMatchCount(filter, createDoubleSequenceBlock(0, 10), 3);
        assertMatchCount(filter, DictionaryBlock.create(4, createDoubleSequenceBlock(0, 4), new int[] {3, 1, 1, 0}), 3);
    }

    @Test
    public void testInLongDecimal()
    {
        ColumnarFilterCompiler compiler = FUNCTION_RESOLUTION.getColumnarFilterCompiler(100);
        DecimalType type = createDecimalType(19);
        Map<Symbol, Integer> layout = ImmutableMap.of(new Symbol(type, "$col_0"), 0);
        Expression in = inExpression(type, Int128.valueOf(1), Int128.valueOf(3), Int128.valueOf(5));

        ColumnarFilter dynamicFilter = compiler.generateFilter(CHAR_VARCHAR_COERCION, in, layout, true).orElseThrow().get();
        assertThat(compiler.getFilterCache().getLoadCount()).isEqualTo(0);
        ColumnarFilter staticFilter = compiler.generateFilter(CHAR_VARCHAR_COERCION, in, layout).orElseThrow().get();

        for (ColumnarFilter filter : ImmutableList.of(dynamicFilter, staticFilter)) {
            assertMatchCount(filter, createLongDecimalSequenceBlock(0, 10, type), 3);
            assertMatchCount(filter, DictionaryBlock.create(4, createLongDecimalSequenceBlock(0, 4, type), new int[] {3, 1, 1, 0}), 3);
            assertMatchCount(filter, createLongDecimalsBlock("1", null, "2", null, "5"), 2);
        }
    }

    @Test
    public void testCacheWithDifferentLayouts()
    {
        ColumnarFilterCompiler compiler = FUNCTION_RESOLUTION.getColumnarFilterCompiler(100);
        Map<Symbol, Integer> layout1 = ImmutableMap.of(new Symbol(BIGINT, "$col_0"), 2);
        Map<Symbol, Integer> layout2 = ImmutableMap.of(new Symbol(BIGINT, "$col_0"), 3);

        Optional<Supplier<ColumnarFilter>> supplier1 = compiler.generateFilter(CHAR_VARCHAR_COERCION, FILTER, layout1);
        Optional<Supplier<ColumnarFilter>> supplier2 = compiler.generateFilter(CHAR_VARCHAR_COERCION, FILTER, layout2);
        assertThat(supplier1).isPresent();
        assertThat(supplier2).isPresent();

        // Verify cache hit: only one compilation despite two calls with different layouts
        assertThat(compiler.getFilterCache().getRequestCount()).isEqualTo(2);
        assertThat(compiler.getFilterCache().getLoadCount()).isEqualTo(1);

        ColumnarFilter filter1 = supplier1.get().get();
        ColumnarFilter filter2 = supplier2.get().get();

        // Source page with four columns: dummies at 0,1, data at 2 and 3
        SourcePage sourcePage = SourcePage.create(new Page(
                createLongSequenceBlock(0, 5),
                createLongSequenceBlock(0, 5),
                createLongSequenceBlock(0, 5),
                createLongSequenceBlock(10, 15)));

        // filter1 reads source column 2: values > 2 at positions 3, 4
        SourcePage page1 = filter1.getInputChannels().getInputChannels(sourcePage);
        int[] output1 = new int[5];
        assertThat(filter1.filterPositionsRange(SESSION, output1, 0, 5, page1)).isEqualTo(2);

        // filter2 reads source column 3: all values (10-14) > 2, so all 5 positions
        SourcePage page2 = filter2.getInputChannels().getInputChannels(sourcePage);
        int[] output2 = new int[5];
        assertThat(filter2.filterPositionsRange(SESSION, output2, 0, 5, page2)).isEqualTo(5);
    }

    @Test
    public void testNoCache()
    {
        ColumnarFilterCompiler compiler = FUNCTION_RESOLUTION.getColumnarFilterCompiler();
        assertThat(compiler.getFilterCache()).isNull();

        // Still produces correct results
        Map<Symbol, Integer> layout = ImmutableMap.of(new Symbol(BIGINT, "$col_0"), 2);
        ColumnarFilter filter = compiler.generateFilter(CHAR_VARCHAR_COERCION, FILTER, layout).orElseThrow().get();
        Block block = createLongSequenceBlock(0, 5);
        SourcePage page = filter.getInputChannels().getInputChannels(SourcePage.create(new Page(
                createLongSequenceBlock(0, 5),
                createLongSequenceBlock(0, 5),
                block)));
        int[] output = new int[5];
        assertThat(filter.filterPositionsRange(SESSION, output, 0, 5, page)).isEqualTo(2);
    }

    @Test
    public void testFilterTemplateReuse()
    {
        ColumnarFilterCompiler compiler = FUNCTION_RESOLUTION.getColumnarFilterCompiler(100);
        Map<Symbol, Integer> layout = ImmutableMap.of(new Symbol(BIGINT, "$col_0"), 0);

        // same structure with different constants shares one compiled template
        assertThat(filterGreaterThan(compiler, layout, 2L)).isEqualTo(2);
        assertThat(filterGreaterThan(compiler, layout, 0L)).isEqualTo(4);

        // two lookups, one template stored on the first miss and hit by the second
        assertThat(compiler.getFilterTemplateCache().getRequestCount()).isEqualTo(2);
        assertThat(compiler.getFilterTemplateCache().size()).isEqualTo(1);
        assertThat(compiler.getFilterTemplateCache().getHitRate()).isEqualTo(0.5);

        // the negation of the same comparison compiles its own template, which also serves different constants
        assertThat(filterPositions(compiler, layout, IrExpressions.not(FUNCTION_RESOLUTION.getMetadata(), CHAR_VARCHAR_COERCION, FILTER))).isEqualTo(3);
        Expression greaterThanZero = comparison(GREATER_THAN, new Reference(BIGINT, "$col_0"), new Constant(BIGINT, 0L));
        assertThat(filterPositions(compiler, layout, IrExpressions.not(FUNCTION_RESOLUTION.getMetadata(), CHAR_VARCHAR_COERCION, greaterThanZero))).isEqualTo(1);
        assertThat(compiler.getFilterTemplateCache().size()).isEqualTo(2);
    }

    @Test
    public void testSameColumnRangeFilter()
    {
        ColumnarFilterCompiler compiler = FUNCTION_RESOLUTION.getColumnarFilterCompiler(100);
        Map<Symbol, Integer> layout = ImmutableMap.of(new Symbol(BIGINT, "$col_0"), 0);
        Reference column = new Reference(BIGINT, "$col_0");

        // values 0..4: 1 <= value <= 3 keeps 1, 2, 3
        assertThat(filterPositions(compiler, layout, between(column, new Constant(BIGINT, 1L), new Constant(BIGINT, 3L)))).isEqualTo(3);
        // same structure with different constants shares the compiled template
        assertThat(filterPositions(compiler, layout, between(column, new Constant(BIGINT, 2L), new Constant(BIGINT, 4L)))).isEqualTo(3);
        assertThat(compiler.getFilterTemplateCache().getRequestCount()).isEqualTo(2);
        assertThat(compiler.getFilterTemplateCache().size()).isEqualTo(1);
        assertThat(compiler.getFilterTemplateCache().getHitRate()).isEqualTo(0.5);

        // non-cached Long bounds outside [-128, 127] must still match by object identity and share the template
        ColumnarFilterCompiler largeBoundsCompiler = FUNCTION_RESOLUTION.getColumnarFilterCompiler(100);
        Block largeBlock = createLongSequenceBlock(1000, 1010);
        assertMatchCount(
                largeBoundsCompiler.generateFilter(CHAR_VARCHAR_COERCION, between(column, new Constant(BIGINT, 1002L), new Constant(BIGINT, 1005L)), layout).orElseThrow().get(),
                largeBlock,
                4);
        assertMatchCount(
                largeBoundsCompiler.generateFilter(CHAR_VARCHAR_COERCION, between(column, new Constant(BIGINT, 1003L), new Constant(BIGINT, 1008L)), layout).orElseThrow().get(),
                largeBlock,
                6);
        assertThat(largeBoundsCompiler.getFilterTemplateCache().getRequestCount()).isEqualTo(2);
        assertThat(largeBoundsCompiler.getFilterTemplateCache().size()).isEqualTo(1);
        assertThat(largeBoundsCompiler.getFilterTemplateCache().getHitRate()).isEqualTo(0.5);

        // equal literals deduplicate into one class data slot, so the cache refuses reuse for unequal bounds
        // and recompiles, as in TestPageFunctionCompiler.testTemplateAliasedLiterals
        ColumnarFilterCompiler equalBoundsCompiler = FUNCTION_RESOLUTION.getColumnarFilterCompiler(100);
        assertThat(filterPositions(equalBoundsCompiler, layout, between(column, new Constant(BIGINT, 2L), new Constant(BIGINT, 2L)))).isEqualTo(1);
        assertThat(filterPositions(equalBoundsCompiler, layout, between(column, new Constant(BIGINT, 1L), new Constant(BIGINT, 3L)))).isEqualTo(3);
    }

    @Test
    public void testSameColumnRangeBounds()
    {
        ColumnarFilterCompiler compiler = FUNCTION_RESOLUTION.getColumnarFilterCompiler(100);
        Map<Symbol, Integer> layout = ImmutableMap.of(new Symbol(BIGINT, "$col_0"), 0);
        Reference column = new Reference(BIGINT, "$col_0");
        Block block = createLongsBlock(Long.MIN_VALUE, Long.MIN_VALUE + 1, -1L, 0L, 1L, Long.MAX_VALUE - 1, Long.MAX_VALUE, null);

        assertRangeMatchCount(compiler, layout, block, column, GREATER_THAN_OR_EQUAL, Long.MIN_VALUE, ComparisonOperator.LESS_THAN_OR_EQUAL, Long.MAX_VALUE, 7);
        assertRangeMatchCount(compiler, layout, block, column, GREATER_THAN, Long.MIN_VALUE, LESS_THAN, Long.MAX_VALUE, 5);
        assertRangeMatchCount(compiler, layout, block, column, GREATER_THAN_OR_EQUAL, Long.MIN_VALUE, ComparisonOperator.LESS_THAN_OR_EQUAL, Long.MIN_VALUE, 1);
        assertRangeMatchCount(compiler, layout, block, column, GREATER_THAN_OR_EQUAL, Long.MAX_VALUE, ComparisonOperator.LESS_THAN_OR_EQUAL, Long.MAX_VALUE, 1);
        assertRangeMatchCount(compiler, layout, block, column, GREATER_THAN, Long.MAX_VALUE, ComparisonOperator.LESS_THAN_OR_EQUAL, Long.MAX_VALUE, 0);
        assertRangeMatchCount(compiler, layout, block, column, GREATER_THAN_OR_EQUAL, Long.MIN_VALUE, LESS_THAN, Long.MIN_VALUE, 0);
        assertRangeMatchCount(compiler, layout, block, column, GREATER_THAN_OR_EQUAL, -1L, ComparisonOperator.LESS_THAN_OR_EQUAL, 1L, 3);
        assertRangeMatchCount(compiler, layout, block, column, GREATER_THAN, -1L, LESS_THAN, 1L, 1);
        assertRangeMatchCount(compiler, layout, block, column, GREATER_THAN_OR_EQUAL, -1L, ComparisonOperator.LESS_THAN_OR_EQUAL, Long.MAX_VALUE, 5);
        assertRangeMatchCount(compiler, layout, block, column, GREATER_THAN_OR_EQUAL, Long.MIN_VALUE, ComparisonOperator.LESS_THAN_OR_EQUAL, 1L, 5);
        assertRangeMatchCount(compiler, layout, block, column, GREATER_THAN_OR_EQUAL, 10L, ComparisonOperator.LESS_THAN_OR_EQUAL, 5L, 0);
        assertRangeMatchCount(compiler, layout, block, column, GREATER_THAN, 0L, LESS_THAN, 1L, 0);

        Map<Symbol, Integer> intLayout = ImmutableMap.of(new Symbol(INTEGER, "$col_0"), 0);
        Reference intColumn = new Reference(INTEGER, "$col_0");
        Block intBlock = createIntsBlock(Integer.MIN_VALUE, Integer.MIN_VALUE + 1, -1, 0, 1, Integer.MAX_VALUE - 1, Integer.MAX_VALUE, null);

        assertRangeMatchCount(compiler, intLayout, intBlock, intColumn, GREATER_THAN_OR_EQUAL, Integer.MIN_VALUE, ComparisonOperator.LESS_THAN_OR_EQUAL, Integer.MAX_VALUE, 7);
        assertRangeMatchCount(compiler, intLayout, intBlock, intColumn, GREATER_THAN, Integer.MIN_VALUE, LESS_THAN, Integer.MAX_VALUE, 5);
        assertRangeMatchCount(compiler, intLayout, intBlock, intColumn, GREATER_THAN_OR_EQUAL, Integer.MIN_VALUE, ComparisonOperator.LESS_THAN_OR_EQUAL, Integer.MIN_VALUE, 1);
        assertRangeMatchCount(compiler, intLayout, intBlock, intColumn, GREATER_THAN_OR_EQUAL, Integer.MAX_VALUE, ComparisonOperator.LESS_THAN_OR_EQUAL, Integer.MAX_VALUE, 1);
        assertRangeMatchCount(compiler, intLayout, intBlock, intColumn, GREATER_THAN, Integer.MAX_VALUE, ComparisonOperator.LESS_THAN_OR_EQUAL, Integer.MAX_VALUE, 0);
        assertRangeMatchCount(compiler, intLayout, intBlock, intColumn, GREATER_THAN_OR_EQUAL, Integer.MIN_VALUE, LESS_THAN, Integer.MIN_VALUE, 0);
        assertRangeMatchCount(compiler, intLayout, intBlock, intColumn, GREATER_THAN_OR_EQUAL, -1, ComparisonOperator.LESS_THAN_OR_EQUAL, 1, 3);
        assertRangeMatchCount(compiler, intLayout, intBlock, intColumn, GREATER_THAN_OR_EQUAL, -1, ComparisonOperator.LESS_THAN_OR_EQUAL, Integer.MAX_VALUE, 5);
        assertRangeMatchCount(compiler, intLayout, intBlock, intColumn, GREATER_THAN_OR_EQUAL, 10, ComparisonOperator.LESS_THAN_OR_EQUAL, 5, 0);
    }

    @Test
    public void testEmptyVarcharComparison()
    {
        ColumnarFilterCompiler compiler = FUNCTION_RESOLUTION.getColumnarFilterCompiler(100);
        Type type = createVarcharType(5);
        Reference column = new Reference(type, "$col_0");
        Map<Symbol, Integer> layout = ImmutableMap.of(new Symbol(type, "$col_0"), 0);

        // a comparison with '' has the same template key as this one, but must not use its template
        Expression equalToValue = comparison(ComparisonOperator.EQUAL, column, new Constant(type, utf8Slice("x")));
        assertThat(compiler.generateFilter(CHAR_VARCHAR_COERCION, equalToValue, layout).orElseThrow().get()).isNotInstanceOf(EmptyVarcharColumnarFilter.class);

        Constant empty = new Constant(type, EMPTY_SLICE);
        for (Expression equal : ImmutableList.of(comparison(ComparisonOperator.EQUAL, column, empty), comparison(ComparisonOperator.EQUAL, empty, column))) {
            assertThat(compiler.generateFilter(CHAR_VARCHAR_COERCION, equal, layout).orElseThrow().get()).isExactlyInstanceOf(EmptyVarcharColumnarFilter.class);
            Expression notEqual = IrExpressions.not(FUNCTION_RESOLUTION.getMetadata(), CHAR_VARCHAR_COERCION, equal);
            assertThat(compiler.generateFilter(CHAR_VARCHAR_COERCION, notEqual, layout).orElseThrow().get()).isExactlyInstanceOf(EmptyVarcharColumnarFilter.Negated.class);
        }

        // IS NOT DISTINCT FROM has a result for null, so it is not the same filter
        Expression identical = comparison(ComparisonOperator.IDENTICAL, column, empty);
        assertThat(compiler.generateFilter(CHAR_VARCHAR_COERCION, identical, layout).orElseThrow().get()).isNotInstanceOf(EmptyVarcharColumnarFilter.class);

        // the filter covers only varchar, so other types keep the general path
        Type charType = createCharType(5);
        Expression charEqual = comparison(ComparisonOperator.EQUAL, new Reference(charType, "$col_0"), new Constant(charType, EMPTY_SLICE));
        assertThat(compiler.generateFilter(CHAR_VARCHAR_COERCION, charEqual, ImmutableMap.of(new Symbol(charType, "$col_0"), 0)).orElseThrow().get())
                .isNotInstanceOf(EmptyVarcharColumnarFilter.class);

        // the filter reads the offsets of a column, and the result of a function has no columnar filter at all
        Expression trimmedEqual = comparison(ComparisonOperator.EQUAL, call(FUNCTION_RESOLUTION.resolveFunction("trim", fromTypes(type)), column), empty);
        assertThat(compiler.generateFilter(CHAR_VARCHAR_COERCION, trimmedEqual, layout)).isEmpty();
    }

    @Test
    public void testInFilterNotTemplated()
    {
        ColumnarFilterCompiler compiler = FUNCTION_RESOLUTION.getColumnarFilterCompiler(100);
        Map<Symbol, Integer> layout = ImmutableMap.of(new Symbol(BIGINT, "$col_0"), 0);

        // IN filters derive lookup sets and switch labels from the values, so they must
        // not share templates; correctness across different value lists proves it
        assertThat(filterIn(compiler, layout, 1L, 2L, 3L)).isEqualTo(3);
        assertThat(filterIn(compiler, layout, 3L, 4L)).isEqualTo(2);
        assertThat(filterIn(compiler, layout, 42L, 43L, 44L)).isEqualTo(0);
        assertThat(compiler.getFilterTemplateCache().size()).isEqualTo(0);
    }

    @Test
    public void testInFilterDescribesItself()
    {
        // IN filters skip the template cache lookup entirely (see testInFilterNotTemplated),
        // but must still get the same self-describing toString a templated class does
        ColumnarFilterCompiler compiler = FUNCTION_RESOLUTION.getColumnarFilterCompiler(100);
        Map<Symbol, Integer> layout = ImmutableMap.of(new Symbol(BIGINT, "$col_0"), 0);

        Expression expression = new In(
                new Reference(BIGINT, "$col_0"),
                ImmutableList.of(new Constant(BIGINT, 1L), new Constant(BIGINT, 2L)));
        ColumnarFilter filter = compiler.generateFilter(CHAR_VARCHAR_COERCION, expression, layout).orElseThrow().get();

        assertThat(filter.toString()).startsWith("ColumnarFilter{").contains("1").contains("2");
    }

    @Test
    public void testGeneratedClassDescribesItself()
    {
        ColumnarFilterCompiler compiler = FUNCTION_RESOLUTION.getColumnarFilterCompiler(100);
        Map<Symbol, Integer> layout = ImmutableMap.of(new Symbol(BIGINT, "$col_0"), 0);

        ColumnarFilter first = compiler.generateFilter(
                CHAR_VARCHAR_COERCION, comparison(GREATER_THAN, new Reference(BIGINT, "$col_0"), new Constant(BIGINT, 42L)), layout).orElseThrow().get();
        // the second filter is defined from the cached template and must describe its own
        // literal, not the literal of the compilation that created the template
        ColumnarFilter second = compiler.generateFilter(
                CHAR_VARCHAR_COERCION, comparison(GREATER_THAN, new Reference(BIGINT, "$col_0"), new Constant(BIGINT, 77L)), layout).orElseThrow().get();

        assertThat(compiler.getFilterTemplateCache().getHitRate()).isEqualTo(0.5);
        assertThat(first.toString()).startsWith("ColumnarFilter{").contains("42");
        assertThat(second.toString()).contains("77").doesNotContain("42");
    }

    @Test
    public void testBlockSubtypesAssumedByGeneratedFilters()
    {
        // generated loops treat any block that is neither a value block nor a dictionary as RLE
        assertThat(Block.class.getPermittedSubclasses())
                .containsExactlyInAnyOrder(ValueBlock.class, DictionaryBlock.class, RunLengthEncodedBlock.class);
    }

    @Test
    public void testRawReadsLimitedToBuiltInTypes()
    {
        assertThat(supportsRawRead(INTEGER)).isTrue();
        assertThat(supportsRawRead(new PluginIntegerType())).isFalse();
    }

    @Test
    public void testPluginTypeReadThroughTypeOperators()
    {
        PluginUnsignedIntegerType type = new PluginUnsignedIntegerType();
        TestingFunctionResolution functionResolution = new TestingFunctionResolution(new Plugin()
        {
            @Override
            public Iterable<Type> getTypes()
            {
                return ImmutableList.of(type);
            }
        });
        ColumnarFilterCompiler compiler = functionResolution.getColumnarFilterCompiler(100);
        Map<Symbol, Integer> layout = ImmutableMap.of(new Symbol(type, "$col_0"), 0);
        Reference column = new Reference(type, "$col_0");
        // stored -1 and -2 decode to 4294967295 and 4294967294
        Block block = new IntArrayBlock(5, Optional.of(new long[] {0b10111}), new int[] {1, -1, 7, -2, 4});

        Expression lessThan = IrExpressions.comparison(functionResolution.getMetadata(), CHAR_VARCHAR_COERCION, LESS_THAN, column, new Constant(type, 5L));
        assertMatchCount(compiler.generateFilter(CHAR_VARCHAR_COERCION, lessThan, layout).orElseThrow().get(), block, 2);
        Expression range = Logical.and(
                IrExpressions.comparison(functionResolution.getMetadata(), CHAR_VARCHAR_COERCION, GREATER_THAN_OR_EQUAL, column, new Constant(type, 2L)),
                IrExpressions.comparison(functionResolution.getMetadata(), CHAR_VARCHAR_COERCION, LESS_THAN, column, new Constant(type, 5L)));
        assertThat(compiler.generateFilter(CHAR_VARCHAR_COERCION, range, layout)).isEmpty();
        assertMatchCount(compiler.generateFilter(CHAR_VARCHAR_COERCION, inExpression(type, 4294967295L, 7L), layout).orElseThrow().get(), block, 2);
    }

    private static void assertRangeMatchCount(
            ColumnarFilterCompiler compiler,
            Map<Symbol, Integer> layout,
            Block block,
            Reference column,
            ComparisonOperator lowerOp,
            long low,
            ComparisonOperator upperOp,
            long high,
            int expected)
    {
        Expression expression = Logical.and(
                comparison(lowerOp, column, new Constant(column.type(), low)),
                comparison(upperOp, column, new Constant(column.type(), high)));
        assertMatchCount(compiler.generateFilter(CHAR_VARCHAR_COERCION, expression, layout).orElseThrow().get(), block, expected);
    }

    private static int filterGreaterThan(ColumnarFilterCompiler compiler, Map<Symbol, Integer> layout, long value)
    {
        Expression expression = comparison(GREATER_THAN, new Reference(BIGINT, "$col_0"), new Constant(BIGINT, value));
        return filterPositions(compiler, layout, expression);
    }

    private static int filterIn(ColumnarFilterCompiler compiler, Map<Symbol, Integer> layout, Long... values)
    {
        Expression expression = new In(
                new Reference(BIGINT, "$col_0"),
                Arrays.stream(values)
                        .map(value -> (Expression) new Constant(BIGINT, value))
                        .collect(toImmutableList()));
        return filterPositions(compiler, layout, expression);
    }

    private static int filterPositions(ColumnarFilterCompiler compiler, Map<Symbol, Integer> layout, Expression expression)
    {
        ColumnarFilter filter = compiler.generateFilter(CHAR_VARCHAR_COERCION, expression, layout).orElseThrow().get();
        SourcePage page = filter.getInputChannels().getInputChannels(SourcePage.create(new Page(createLongSequenceBlock(0, 5))));
        int[] output = new int[5];
        return filter.filterPositionsRange(SESSION, output, 0, 5, page);
    }

    private static In inExpression(Type type, Object... values)
    {
        return new In(new Reference(type, "$col_0"), Arrays.stream(values)
                .<Expression>map(value -> new Constant(type, value))
                .collect(toImmutableList()));
    }

    private static void assertMatchCount(ColumnarFilter filter, Block block, int expected)
    {
        int positionCount = block.getPositionCount();
        SourcePage page = filter.getInputChannels().getInputChannels(SourcePage.create(new Page(block)));
        int[] output = new int[positionCount];
        assertThat(filter.filterPositionsRange(SESSION, output, 0, positionCount, page)).isEqualTo(expected);
        int[] activePositions = IntStream.range(0, positionCount).toArray();
        assertThat(filter.filterPositionsList(SESSION, output, activePositions, 0, positionCount, page)).isEqualTo(expected);
    }

    private static final class PluginIntegerType
            extends AbstractIntType
    {
        private PluginIntegerType()
        {
            super(new TypeDescriptor("plugin_integer"));
        }

        @Override
        public Object getObjectValue(Block block, int position)
        {
            if (block.isNull(position)) {
                return null;
            }
            return getInt(block, position);
        }
    }

    private static final class PluginUnsignedIntegerType
            extends AbstractType
            implements FixedWidthType
    {
        private static final TypeOperatorDeclaration TYPE_OPERATOR_DECLARATION = extractOperatorDeclaration(PluginUnsignedIntegerType.class, lookup(), long.class);
        private static final VarHandle INT_HANDLE = MethodHandles.byteArrayViewVarHandle(int[].class, ByteOrder.LITTLE_ENDIAN);

        private PluginUnsignedIntegerType()
        {
            super(new TypeDescriptor("plugin_unsigned_integer"), long.class, IntArrayBlock.class);
        }

        @Override
        public int getFixedSize()
        {
            return Integer.BYTES;
        }

        @Override
        public int getFlatFixedSize()
        {
            return Integer.BYTES;
        }

        @Override
        public boolean isComparable()
        {
            return true;
        }

        @Override
        public boolean isOrderable()
        {
            return true;
        }

        @Override
        public TypeOperatorDeclaration getTypeOperatorDeclaration(TypeOperators typeOperators)
        {
            return TYPE_OPERATOR_DECLARATION;
        }

        @Override
        public Object getObjectValue(Block block, int position)
        {
            if (block.isNull(position)) {
                return null;
            }
            return getLong(block, position);
        }

        @Override
        public long getLong(Block block, int position)
        {
            return read((IntArrayBlock) block.getUnderlyingValueBlock(), block.getUnderlyingValuePosition(position));
        }

        @Override
        public void writeLong(BlockBuilder blockBuilder, long value)
        {
            ((IntArrayBlockBuilder) blockBuilder).writeInt((int) value);
        }

        @Override
        public BlockBuilder createBlockBuilder(BlockBuilderStatus blockBuilderStatus, int expectedEntries)
        {
            return new IntArrayBlockBuilder(blockBuilderStatus, expectedEntries);
        }

        @Override
        public BlockBuilder createFixedSizeBlockBuilder(int positionCount)
        {
            return new IntArrayBlockBuilder(null, positionCount);
        }

        @ScalarOperator(READ_VALUE)
        private static long read(@BlockPosition IntArrayBlock block, @BlockIndex int position)
        {
            return Integer.toUnsignedLong(block.getInt(position));
        }

        @ScalarOperator(READ_VALUE)
        private static long readFlat(
                @FlatFixed byte[] fixedSizeSlice,
                @FlatFixedOffset int fixedSizeOffset,
                @FlatVariableWidth byte[] unusedVariableSizeSlice,
                @FlatVariableOffset int unusedVariableSizeOffset)
        {
            return Integer.toUnsignedLong((int) INT_HANDLE.get(fixedSizeSlice, fixedSizeOffset));
        }

        @ScalarOperator(READ_VALUE)
        private static void writeFlat(
                long value,
                @FlatFixed byte[] fixedSizeSlice,
                @FlatFixedOffset int fixedSizeOffset,
                @FlatVariableWidth byte[] unusedVariableSizeSlice,
                @FlatVariableOffset int unusedVariableSizeOffset)
        {
            INT_HANDLE.set(fixedSizeSlice, fixedSizeOffset, (int) value);
        }

        @ScalarOperator(EQUAL)
        private static boolean equalOperator(long left, long right)
        {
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
            return XxHash64.hash(value);
        }

        @ScalarOperator(COMPARISON_UNORDERED_LAST)
        private static long comparisonOperator(long left, long right)
        {
            return Long.compare(left, right);
        }

        @ScalarOperator(OperatorType.LESS_THAN)
        private static boolean lessThanOperator(long left, long right)
        {
            return left < right;
        }

        @ScalarOperator(LESS_THAN_OR_EQUAL)
        private static boolean lessThanOrEqualOperator(long left, long right)
        {
            return left <= right;
        }
    }
}
