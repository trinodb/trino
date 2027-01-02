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
package io.trino.operator.window;

import com.google.common.collect.ImmutableList;
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.PagesIndex;
import io.trino.operator.window.WindowFunctionTestUtils.CountingWindowIndex;
import io.trino.operator.window.WindowFunctionTestUtils.Frame;
import io.trino.operator.window.WindowFunctionTestUtils.FrameSequence;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.function.WindowFunction;
import io.trino.sql.planner.plan.FrameExclusion;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.IntStream;

import static io.trino.SequencePageBuilder.createSequencePage;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.operator.window.WindowFunctionTestUtils.createFrameSequences;
import static io.trino.operator.window.WindowFunctionTestUtils.frames;
import static io.trino.operator.window.WindowFunctionTestUtils.processRow;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static java.lang.Math.max;
import static org.assertj.core.api.Assertions.assertThat;

public class TestCountColumnWindowAccumulator
{
    private final TestingFunctionResolution functionResolution = new TestingFunctionResolution();

    @Test
    public void testSkipsNullChecksWhenMappedChannelHasNoNulls()
    {
        int rows = 20_000;
        // Channel 0 contains nulls while channel 1 is null-free, verifying MappedWindowIndex delegates mayHaveNull to channel 1
        PagesIndex pagesIndex = new PagesIndex.TestingFactory(false).newPagesIndex(ImmutableList.of(BIGINT, BIGINT), rows);
        for (int start = 0; start < rows; start += 512) {
            int length = Math.min(512, rows - start);
            Block nonNullChannel = createSequencePage(ImmutableList.of(BIGINT), length, start).getBlock(0);
            Block nullableChannel = RunLengthEncodedBlock.create(BIGINT, null, length);
            pagesIndex.addPage(new Page(nullableChannel, nonNullChannel));
        }
        assertThat(pagesIndex.mayHaveNull(0)).isTrue();
        assertThat(pagesIndex.mayHaveNull(1)).isFalse();

        CountingWindowIndex countingIndex = new CountingWindowIndex(pagesIndex, 1);
        MappedWindowIndex mappedIndex = new MappedWindowIndex(ImmutableList.of(1));
        mappedIndex.setDelegate(countingIndex);
        assertThat(mappedIndex.mayHaveNull(0)).isFalse();
        // MatchAggregation clears the delegate to null after evaluating each row batch
        mappedIndex.setDelegate(null);
        mappedIndex.setDelegate(countingIndex);
        assertThat(mappedIndex.mayHaveNull(0)).isFalse();

        WindowFunction countFunction = createCountColumnWindowFunction();
        List<Frame> slidingFrames = frames(rows, row -> new Frame(max(0, row - 5_000), row));

        for (FrameExclusion exclusion : FrameExclusion.values()) {
            countFunction.reset(mappedIndex);
            BlockBuilder output = BIGINT.createFixedSizeBlockBuilder(rows);
            for (int row = 0; row < rows; row++) {
                processRow(countFunction, output, row, rows, slidingFrames.get(row), exclusion, 4);
            }
            Block result = output.build();
            assertThat(BIGINT.getObjectValue(result, 0)).isEqualTo(exclusion == FrameExclusion.NO_OTHERS || exclusion == FrameExclusion.TIES ? 1L : 0L);
            assertThat(BIGINT.getObjectValue(result, rows - 1)).isEqualTo(switch (exclusion) {
                case NO_OTHERS -> 5_001L;
                case CURRENT_ROW -> 5_000L;
                case GROUP -> 5_001L - 4L;
                case TIES -> 5_001L - 3L;
            });
        }
        assertThat(countingIndex.nullChecks()).isZero();
    }

    @Test
    public void testNullableFrames()
    {
        int rows = 120;
        List<Long> valuesWithNulls = new ArrayList<>(rows);
        for (int i = 0; i < rows; i++) {
            valuesWithNulls.add(i % 5 == 2 ? null : (long) i);
        }

        PagesIndex nullableIndex = new PagesIndex.TestingFactory(false).newPagesIndex(ImmutableList.of(BIGINT), rows);
        nullableIndex.addPage(new Page(createLongsBlock(valuesWithNulls.subList(0, 60))));
        nullableIndex.addPage(new Page(createLongsBlock(valuesWithNulls.subList(60, rows))));
        assertThat(nullableIndex.mayHaveNull(0)).isTrue();

        WindowFunction countFunction = createCountColumnWindowFunction();
        PagesWindowIndex windowIndex = new PagesWindowIndex(nullableIndex, 0, rows);

        for (FrameSequence sequence : createFrameSequences(rows, 42)) {
            for (FrameExclusion exclusion : FrameExclusion.values()) {
                countFunction.reset(windowIndex);
                BlockBuilder output = BIGINT.createFixedSizeBlockBuilder(rows);
                List<Frame> frames = sequence.frames();
                for (int row = 0; row < rows; row++) {
                    processRow(countFunction, output, row, rows, frames.get(row), exclusion, 3);
                }
                Block actual = output.build();
                for (int row = 0; row < rows; row++) {
                    long expected = expectedNonNullCount(valuesWithNulls, row, rows, frames.get(row), exclusion, 3);
                    assertThat(BIGINT.getObjectValue(actual, row))
                            .describedAs("sequence %s, exclusion %s, row %s", sequence.name(), exclusion, row)
                            .isEqualTo(expected);
                }
            }
        }
    }

    @Test
    public void testNonNullJumpingFramesSkipSegmentTreeAndNullChecks()
    {
        int rows = 5_000;
        PagesIndex pagesIndex = new PagesIndex.TestingFactory(false).newPagesIndex(ImmutableList.of(BIGINT), rows);
        pagesIndex.addPage(createSequencePage(ImmutableList.of(BIGINT), rows, 0));

        CountingWindowIndex countingIndex = new CountingWindowIndex(pagesIndex, 0);
        ResolvedFunction count = functionResolution.resolveFunction("count", fromTypes(BIGINT));
        AggregationWindowFunctionSupplier supplier = new AggregationWindowFunctionSupplier(
                count.signature(),
                functionResolution.getPlannerContext().getFunctionManager().getAggregationImplementation(count),
                count.functionNullability());
        CombinableWindowAccumulator accumulator = (CombinableWindowAccumulator) supplier.createWindowAccumulator(ImmutableList.of());
        assertThat(accumulator.shouldCombine(countingIndex)).isFalse();

        WindowFunction countFunction = supplier.createWindowFunction(false, ImmutableList.of());
        countFunction.reset(countingIndex);
        BlockBuilder output = BIGINT.createFixedSizeBlockBuilder(rows);
        // Row 0 builds [0, 0]; row 1 jumps to [1, rows - 2], triggering a full rebuild that stays O(1) without segment-tree allocation
        processRow(countFunction, output, 0, rows, new Frame(0, 0), FrameExclusion.NO_OTHERS, 1);
        for (int row = 1; row < rows; row++) {
            processRow(countFunction, output, row, rows, new Frame(row % 7, rows - 1 - (row % 5)), FrameExclusion.NO_OTHERS, 1);
        }
        Block result = output.build();
        assertThat(BIGINT.getObjectValue(result, 0)).isEqualTo(1L);
        assertThat(BIGINT.getObjectValue(result, 1)).isEqualTo(rows - 2L);
        assertThat(countingIndex.nullChecks()).isZero();
    }

    private WindowFunction createCountColumnWindowFunction()
    {
        ResolvedFunction count = functionResolution.resolveFunction("count", fromTypes(BIGINT));
        return new AggregationWindowFunctionSupplier(
                count.signature(),
                functionResolution.getPlannerContext().getFunctionManager().getAggregationImplementation(count),
                count.functionNullability())
                .createWindowFunction(false, ImmutableList.of());
    }

    private static long expectedNonNullCount(List<Long> values, int row, int rows, Frame frame, FrameExclusion exclusion, int peerGroupSize)
    {
        if (frame.start() < 0) {
            return 0;
        }
        int peerStart = row - (row % peerGroupSize);
        int peerEnd = Math.min(rows - 1, peerStart + peerGroupSize - 1);
        return IntStream.rangeClosed(frame.start(), frame.end())
                .filter(pos -> switch (exclusion) {
                    case NO_OTHERS -> true;
                    case CURRENT_ROW -> pos != row;
                    case GROUP -> pos < peerStart || pos > peerEnd;
                    case TIES -> pos < peerStart || pos > peerEnd || pos == row;
                })
                .filter(pos -> values.get(pos) != null)
                .count();
    }
}
