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
import io.trino.metadata.TestingFunctionResolution;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Int128;
import io.trino.spi.type.Type;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.In;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.type.CharVarcharCoercion;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Map;
import java.util.Optional;
import java.util.function.Supplier;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.block.BlockAssertions.createDoubleSequenceBlock;
import static io.trino.block.BlockAssertions.createLongDecimalSequenceBlock;
import static io.trino.block.BlockAssertions.createLongDecimalsBlock;
import static io.trino.block.BlockAssertions.createLongSequenceBlock;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.block.BlockAssertions.createStringSequenceBlock;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN_OR_EQUAL;
import static io.trino.sql.ir.TestingIr.comparison;
import static io.trino.testing.TestingConnectorSession.SESSION;
import static org.assertj.core.api.Assertions.assertThat;

public class TestColumnarFilterCompiler
{
    private static final CharVarcharCoercion CHAR_VARCHAR_COERCION = getCharVarcharCoercion(TEST_SESSION);
    private static final TestingFunctionResolution FUNCTION_RESOLUTION = new TestingFunctionResolution();
    // comparisons on fixed-width numeric types use hand-written filters, so the generated filter
    // tests use a type without them
    private static final DecimalType LONG_DECIMAL = createDecimalType(38);
    private static final Expression FILTER = comparison(GREATER_THAN, new Reference(LONG_DECIMAL, "$col_0"), new Constant(LONG_DECIMAL, Int128.valueOf(2)));

    @Test
    public void testCache()
    {
        ColumnarFilterCompiler compiler = FUNCTION_RESOLUTION.getColumnarFilterCompiler(100);
        Map<Symbol, Integer> layout = ImmutableMap.of(new Symbol(LONG_DECIMAL, "$col_0"), 2);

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
        Block block = createLongDecimalSequenceBlock(0, 5, LONG_DECIMAL);
        SourcePage page = filter.getInputChannels().getInputChannels(SourcePage.create(new Page(
                createLongDecimalSequenceBlock(0, 5, LONG_DECIMAL),
                createLongDecimalSequenceBlock(0, 5, LONG_DECIMAL),
                block)));
        int[] output = new int[5];
        int count = filter.filterPositionsRange(SESSION, output, 0, 5, page);
        // values > 2 at positions 3, 4
        assertThat(count).isEqualTo(2);
    }

    @Test
    public void testRangeFilter()
    {
        ColumnarFilterCompiler compiler = FUNCTION_RESOLUTION.getColumnarFilterCompiler(100);
        Map<Symbol, Integer> layout = ImmutableMap.of(new Symbol(BIGINT, "$col_0"), 2);

        // comparisons of fixed-width numeric columns with constants use a hand-written filter, without compiling a class
        Expression filter = comparison(GREATER_THAN, new Reference(BIGINT, "$col_0"), new Constant(BIGINT, 2L));
        ColumnarFilter columnarFilter = compiler.generateFilter(CHAR_VARCHAR_COERCION, filter, layout).orElseThrow().get();
        assertThat(columnarFilter).isInstanceOf(LongRangeColumnarFilter.class);
        assertThat(compiler.getFilterCache().getRequestCount()).isEqualTo(0);

        SourcePage page = columnarFilter.getInputChannels().getInputChannels(SourcePage.create(new Page(
                createLongSequenceBlock(0, 5),
                createLongSequenceBlock(0, 5),
                createLongsBlock(5L, null, 1L, 3L, null, 2L))));
        int[] output = new int[6];
        assertThat(columnarFilter.filterPositionsRange(SESSION, output, 0, 6, page)).isEqualTo(2);
        assertThat(Arrays.copyOf(output, 2)).containsExactly(0, 3);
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
        Map<Symbol, Integer> layout1 = ImmutableMap.of(new Symbol(LONG_DECIMAL, "$col_0"), 2);
        Map<Symbol, Integer> layout2 = ImmutableMap.of(new Symbol(LONG_DECIMAL, "$col_0"), 3);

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
                createLongDecimalSequenceBlock(0, 5, LONG_DECIMAL),
                createLongDecimalSequenceBlock(0, 5, LONG_DECIMAL),
                createLongDecimalSequenceBlock(0, 5, LONG_DECIMAL),
                createLongDecimalSequenceBlock(10, 15, LONG_DECIMAL)));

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
        Map<Symbol, Integer> layout = ImmutableMap.of(new Symbol(LONG_DECIMAL, "$col_0"), 2);
        ColumnarFilter filter = compiler.generateFilter(CHAR_VARCHAR_COERCION, FILTER, layout).orElseThrow().get();
        Block block = createLongDecimalSequenceBlock(0, 5, LONG_DECIMAL);
        SourcePage page = filter.getInputChannels().getInputChannels(SourcePage.create(new Page(
                createLongDecimalSequenceBlock(0, 5, LONG_DECIMAL),
                createLongDecimalSequenceBlock(0, 5, LONG_DECIMAL),
                block)));
        int[] output = new int[5];
        assertThat(filter.filterPositionsRange(SESSION, output, 0, 5, page)).isEqualTo(2);
    }

    @Test
    public void testCallFilterSharesClassAcrossConstants()
    {
        ColumnarFilterCompiler compiler = FUNCTION_RESOLUTION.getColumnarFilterCompiler(100);
        Map<Symbol, Integer> layout = ImmutableMap.of(new Symbol(LONG_DECIMAL, "$col_0"), 0);

        // same structure with different constants shares one generated class
        assertThat(filterGreaterThan(compiler, layout, 2L)).isEqualTo(2);
        assertThat(filterGreaterThan(compiler, layout, 0L)).isEqualTo(4);
        assertThat(filterGreaterThan(compiler, layout, -1L)).isEqualTo(5);
        assertThat(compiler.getCallFilterCache().getRequestCount()).isEqualTo(3);
        assertThat(compiler.getCallFilterCache().getLoadCount()).isEqualTo(1);

        ColumnarFilter first = compiler.generateFilter(CHAR_VARCHAR_COERCION, comparison(GREATER_THAN, new Reference(LONG_DECIMAL, "$col_0"), new Constant(LONG_DECIMAL, Int128.valueOf(42))), layout).orElseThrow().get();
        ColumnarFilter second = compiler.generateFilter(CHAR_VARCHAR_COERCION, comparison(GREATER_THAN, new Reference(LONG_DECIMAL, "$col_0"), new Constant(LONG_DECIMAL, Int128.valueOf(77))), layout).orElseThrow().get();
        assertThat(second.getClass()).isEqualTo(first.getClass());
        assertThat(compiler.getCallFilterCache().getLoadCount()).isEqualTo(1);

        // the constant on the other side of the comparison is a different shape
        ColumnarFilter swapped = compiler.generateFilter(CHAR_VARCHAR_COERCION, comparison(LESS_THAN_OR_EQUAL, new Constant(LONG_DECIMAL, Int128.valueOf(3)), new Reference(LONG_DECIMAL, "$col_0")), layout).orElseThrow().get();
        assertThat(swapped.getClass()).isNotEqualTo(first.getClass());
        // values >= 3 at positions 3, 4
        assertMatchCount(swapped, createLongDecimalSequenceBlock(0, 5, LONG_DECIMAL), 2);
        assertMatchCount(swapped, createLongDecimalsBlock("5", null, "1", "3", null), 2);
    }

    @Test
    public void testCallFilterConstantTypes()
    {
        ColumnarFilterCompiler compiler = FUNCTION_RESOLUTION.getColumnarFilterCompiler(100);

        Map<Symbol, Integer> varcharLayout = ImmutableMap.of(new Symbol(VARCHAR, "$col_0"), 0);
        ColumnarFilter varcharFilter1 = compiler.generateFilter(CHAR_VARCHAR_COERCION, comparison(EQUAL, new Reference(VARCHAR, "$col_0"), new Constant(VARCHAR, utf8Slice("3"))), varcharLayout).orElseThrow().get();
        ColumnarFilter varcharFilter2 = compiler.generateFilter(CHAR_VARCHAR_COERCION, comparison(EQUAL, new Reference(VARCHAR, "$col_0"), new Constant(VARCHAR, utf8Slice("7"))), varcharLayout).orElseThrow().get();
        assertThat(varcharFilter2.getClass()).isEqualTo(varcharFilter1.getClass());
        assertMatchCount(varcharFilter1, createStringSequenceBlock(0, 10), 1);
        assertMatchCount(varcharFilter2, createStringsBlock("7", null, "7", "3"), 2);

        DecimalType decimalType = createDecimalType(19);
        Map<Symbol, Integer> decimalLayout = ImmutableMap.of(new Symbol(decimalType, "$col_0"), 0);
        ColumnarFilter decimalFilter = compiler.generateFilter(CHAR_VARCHAR_COERCION, comparison(LESS_THAN, new Reference(decimalType, "$col_0"), new Constant(decimalType, Int128.valueOf(4))), decimalLayout).orElseThrow().get();
        assertMatchCount(decimalFilter, createLongDecimalSequenceBlock(0, 10, decimalType), 4);

        Map<Symbol, Integer> doubleLayout = ImmutableMap.of(new Symbol(DOUBLE, "$col_0"), 0);
        ColumnarFilter doubleFilter = compiler.generateFilter(CHAR_VARCHAR_COERCION, comparison(GREATER_THAN, new Reference(DOUBLE, "$col_0"), new Constant(DOUBLE, 6.5)), doubleLayout).orElseThrow().get();
        assertMatchCount(doubleFilter, createDoubleSequenceBlock(0, 10), 3);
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
        Map<Symbol, Integer> layout = ImmutableMap.of(new Symbol(LONG_DECIMAL, "$col_0"), 0);

        ColumnarFilter filter = compiler.generateFilter(
                CHAR_VARCHAR_COERCION, comparison(GREATER_THAN, new Reference(LONG_DECIMAL, "$col_0"), new Constant(LONG_DECIMAL, Int128.valueOf(42))), layout).orElseThrow().get();
        // the class is shared by all constant values, so it describes the call shape only
        assertThat(filter.toString()).startsWith("ColumnarFilter{").contains("less_than");
    }

    private static int filterGreaterThan(ColumnarFilterCompiler compiler, Map<Symbol, Integer> layout, long value)
    {
        Expression expression = comparison(GREATER_THAN, new Reference(LONG_DECIMAL, "$col_0"), new Constant(LONG_DECIMAL, Int128.valueOf(value)));
        ColumnarFilter filter = compiler.generateFilter(CHAR_VARCHAR_COERCION, expression, layout).orElseThrow().get();
        SourcePage page = filter.getInputChannels().getInputChannels(SourcePage.create(new Page(createLongDecimalSequenceBlock(0, 5, LONG_DECIMAL))));
        return filter.filterPositionsRange(SESSION, new int[5], 0, 5, page);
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
}
