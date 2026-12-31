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
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.project.PageProcessor;
import io.trino.operator.project.SelectedPositions;
import io.trino.simd.SimdSupport;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.IntArrayBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.type.Type;
import io.trino.sql.gen.ExpressionCompiler;
import io.trino.sql.ir.ComparisonOperator;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Random;
import java.util.Set;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterators.getOnlyElement;
import static io.airlift.slice.Slices.EMPTY_SLICE;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.block.BlockAssertions.assertBlockEquals;
import static io.trino.block.BlockAssertions.createLongSequenceBlock;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.operator.project.SelectedPositions.positionsList;
import static io.trino.operator.project.SelectedPositions.positionsRange;
import static io.trino.simd.SimdCapability.COMPRESS_POSITIONS;
import static io.trino.spi.block.Bitmap.wordsForBits;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.gen.columnar.FilterEvaluator.createColumnarFilterEvaluator;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN;
import static io.trino.sql.ir.ComparisonOperator.NOT_EQUAL;
import static io.trino.sql.ir.TestingIr.comparison;
import static io.trino.testing.TestingConnectorSession.SESSION;
import static java.lang.Double.doubleToRawLongBits;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.InstanceOfAssertFactories.OPTIONAL;

final class TestVectorizedColumnarFilter
{
    private static final int BLOCK_OFFSET = 59;
    private static final int POSITION_COUNT = 300;
    private static final TestingFunctionResolution FUNCTION_RESOLUTION = new TestingFunctionResolution();
    private static final ColumnarFilterCompiler COMPILER = FUNCTION_RESOLUTION.getColumnarFilterCompiler(100);

    // Runs the vectorized loops on every machine, including those where the compiler does not choose them
    @Test
    void testSelectsSamePositionsAsFallbackFilter()
    {
        Random random = new Random(84);
        int[] integers = random.ints(BLOCK_OFFSET + POSITION_COUNT, -2, 3).toArray();
        integers[BLOCK_OFFSET + 5] = Integer.MIN_VALUE;
        integers[BLOCK_OFFSET + 40] = Integer.MAX_VALUE;
        double[] doubleValues = {-0.0, 0.0, Double.NaN, Double.NEGATIVE_INFINITY, Double.POSITIVE_INFINITY, -1.5, 1.5};
        long[] doubles = random.ints(BLOCK_OFFSET + POSITION_COUNT, 0, doubleValues.length)
                .mapToLong(index -> doubleToRawLongBits(doubleValues[index]))
                .toArray();
        // Lengths of 0 to 2
        int[] valueOffsets = new int[BLOCK_OFFSET + POSITION_COUNT + 1];
        Arrays.setAll(valueOffsets, index -> index == 0 ? 0 : valueOffsets[index - 1] + random.nextInt(3));
        Slice bytes = Slices.allocate(valueOffsets[valueOffsets.length - 1]);

        for (Optional<long[]> validity : ImmutableList.of(Optional.<long[]>empty(), Optional.of(random.longs(wordsForBits(BLOCK_OFFSET + POSITION_COUNT)).toArray()))) {
            Block integerBlock = new IntArrayBlock(integers.length, validity, integers).getRegion(BLOCK_OFFSET, POSITION_COUNT);
            for (Type type : ImmutableList.of(INTEGER, DATE)) {
                for (long constant : new long[] {0, Integer.MIN_VALUE, Integer.MAX_VALUE}) {
                    assertSamePositions(LESS_THAN, type, constant, integerBlock);
                    assertSamePositions(NOT_EQUAL, type, constant, integerBlock);
                }
            }
            Block doubleBlock = new LongArrayBlock(doubles.length, validity, doubles).getRegion(BLOCK_OFFSET, POSITION_COUNT);
            for (double constant : doubleValues) {
                assertSamePositions(LESS_THAN, DOUBLE, constant, doubleBlock);
            }
            Block varcharBlock = new VariableWidthBlock(valueOffsets.length - 1, bytes, valueOffsets, validity).getRegion(BLOCK_OFFSET, POSITION_COUNT);
            assertSamePositions(NOT_EQUAL, VARCHAR, EMPTY_SLICE, varcharBlock);
        }
    }

    @Test
    void testChoiceFollowsHardwareSupport()
    {
        Expression integerFilter = comparison(LESS_THAN, new Reference(INTEGER, "x"), new Constant(INTEGER, 1L));
        assertThat(compile(COMPILER.withVectorizedFilters(new SimdSupport(Set.of(COMPRESS_POSITIONS))), INTEGER, integerFilter)).isInstanceOf(VectorizedColumnarFilter.class);
        // The compilers share a cache
        assertThat(compile(COMPILER.withVectorizedFilters(SimdSupport.NONE), INTEGER, integerFilter)).isNotInstanceOf(VectorizedColumnarFilter.class);
        assertThat(compile(COMPILER, INTEGER, integerFilter)).isNotInstanceOf(VectorizedColumnarFilter.class);

        Expression bigintFilter = comparison(LESS_THAN, new Reference(BIGINT, "x"), new Constant(BIGINT, 1L));
        assertThat(compile(COMPILER.withVectorizedFilters(SimdSupport.ALL), BIGINT, bigintFilter)).isNotInstanceOf(VectorizedColumnarFilter.class);
        Expression varcharFilter = comparison(NOT_EQUAL, new Reference(VARCHAR, "x"), new Constant(VARCHAR, utf8Slice("a")));
        assertThat(compile(COMPILER.withVectorizedFilters(SimdSupport.ALL), VARCHAR, varcharFilter)).isNotInstanceOf(VectorizedColumnarFilter.class);
        Expression constantFirstFilter = comparison(LESS_THAN, new Constant(INTEGER, 1L), new Reference(INTEGER, "x"));
        assertThat(compile(COMPILER.withVectorizedFilters(SimdSupport.ALL), INTEGER, constantFirstFilter)).isNotInstanceOf(VectorizedColumnarFilter.class);
    }

    @Test
    void testFilterEvaluatorSelectsSamePositions()
    {
        Random random = new Random(84);
        Expression filter = comparison(LESS_THAN, new Reference(INTEGER, "x"), new Constant(INTEGER, 0L));
        Map<Symbol, Integer> layout = ImmutableMap.of(new Symbol(INTEGER, "x"), 1);
        Block flat = new IntArrayBlock(POSITION_COUNT, Optional.of(random.longs(wordsForBits(POSITION_COUNT)).toArray()), random.ints(POSITION_COUNT, -2, 3).toArray());
        Block dictionary = DictionaryBlock.create(POSITION_COUNT, flat, random.ints(POSITION_COUNT, 0, POSITION_COUNT).toArray());
        Block runLength = RunLengthEncodedBlock.create(INTEGER, -1L, POSITION_COUNT);
        int[] everyThirdPosition = IntStream.range(0, POSITION_COUNT / 3).map(index -> index * 3).toArray();

        for (Block block : ImmutableList.of(flat, dictionary, runLength)) {
            SourcePage page = SourcePage.create(new Page(RunLengthEncodedBlock.create(INTEGER, 1L, POSITION_COUNT), block));
            for (SelectedPositions active : ImmutableList.of(positionsRange(5, POSITION_COUNT - 5), positionsList(everyThirdPosition, 1, everyThirdPosition.length - 1))) {
                List<int[]> selected = Stream.of(COMPILER, COMPILER.withVectorizedFilters(SimdSupport.ALL))
                        .map(compiler -> createColumnarFilterEvaluator(getCharVarcharCoercion(TEST_SESSION), filter, layout, compiler, false, false).orElseThrow().get())
                        .map(evaluator -> evaluator.evaluate(SESSION, active, page).selectedPositions())
                        .map(positions -> IntStream.range(0, positions.size()).map(positions::position).toArray())
                        .collect(toImmutableList());
                assertThat(selected.get(1))
                        .as("%s, %s", block, active)
                        .isNotEmpty()
                        .isEqualTo(selected.get(0));
            }
        }
    }

    @Test
    void testPageProcessorUsesVectorizedFilter()
    {
        ExpressionCompiler compiler = new ExpressionCompiler(FUNCTION_RESOLUTION.getPageFunctionCompiler(), COMPILER, SimdSupport.ALL);
        PageProcessor rowWise = compilePageProcessor(compiler, false);
        PageProcessor vectorized = compilePageProcessor(compiler, true);
        assertThat(vectorized).extracting("filterEvaluator", OPTIONAL).get()
                .extracting("delegate.filter.columnarFilter").isInstanceOf(VectorizedColumnarFilter.class);

        Page page = new Page(
                createLongSequenceBlock(0, POSITION_COUNT),
                new IntArrayBlock(POSITION_COUNT, Optional.empty(), new Random(84).ints(POSITION_COUNT, -2, 3).toArray()));
        assertBlockEquals(BIGINT, process(vectorized, page), process(rowWise, page));
    }

    // Selects the row numbers in the first channel where the second channel is negative
    private static PageProcessor compilePageProcessor(ExpressionCompiler compiler, boolean vectorized)
    {
        return compiler.compilePageProcessor(
                        getCharVarcharCoercion(TEST_SESSION),
                        vectorized,
                        true,
                        true,
                        vectorized,
                        Optional.of(comparison(LESS_THAN, new Reference(INTEGER, "x"), new Constant(INTEGER, 0L))),
                        Optional.empty(),
                        ImmutableList.of(new Reference(BIGINT, "row")),
                        ImmutableMap.of(new Symbol(BIGINT, "row"), 0, new Symbol(INTEGER, "x"), 1),
                        Optional.empty(),
                        OptionalInt.empty())
                .apply(DynamicFilter.EMPTY);
    }

    private static Block process(PageProcessor processor, Page page)
    {
        return getOnlyElement(processor.process(SESSION, newSimpleAggregatedMemoryContext().newLocalMemoryContext("test"), SourcePage.create(page)))
                .orElseThrow()
                .getBlock(0);
    }

    private static void assertSamePositions(ComparisonOperator operator, Type type, Object constant, Block block)
    {
        Expression expression = comparison(operator, new Reference(type, "x"), new Constant(type, constant));
        ColumnarFilter fallback = compile(COMPILER, type, expression);
        ColumnarFilter vectorized = compile(COMPILER.withVectorizedFilters(SimdSupport.ALL), type, expression);
        assertThat(vectorized).isInstanceOf(VectorizedColumnarFilter.class);
        SourcePage page = SourcePage.create(new Page(block));
        for (int offset : new int[] {0, 1, 4, 5, 63}) {
            for (int size : new int[] {0, 1, 3, 4, 16, 31, 64, 65, POSITION_COUNT - offset}) {
                // A vectorized loop must not write past the size
                int[] expected = new int[size];
                int[] actual = new int[size];
                int expectedCount = fallback.filterPositionsRange(SESSION, expected, offset, size, page);
                int actualCount = vectorized.filterPositionsRange(SESSION, actual, offset, size, page);
                assertThat(Arrays.copyOf(actual, actualCount))
                        .as("%s, offset %s, size %s", expression, offset, size)
                        .isEqualTo(Arrays.copyOf(expected, expectedCount));
            }
        }
    }

    private static ColumnarFilter compile(ColumnarFilterCompiler compiler, Type type, Expression expression)
    {
        Map<Symbol, Integer> layout = ImmutableMap.of(new Symbol(type, "x"), 0);
        return compiler.generateFilter(getCharVarcharCoercion(TEST_SESSION), expression, layout).orElseThrow().get();
    }
}
