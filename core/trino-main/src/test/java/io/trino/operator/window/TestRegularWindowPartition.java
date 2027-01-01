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
import com.google.common.collect.ImmutableMap;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.operator.PagesIndex;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.function.WindowAccumulator;
import io.trino.spi.function.WindowIndex;
import io.trino.spi.type.Type;
import io.trino.sql.planner.plan.FrameBoundType;
import io.trino.sql.planner.plan.FrameExclusion;
import io.trino.sql.planner.plan.WindowFrameType;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.atomic.AtomicInteger;

import static io.trino.block.BlockAssertions.createLongSequenceBlock;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.planner.plan.FrameBoundType.CURRENT_ROW;
import static io.trino.sql.planner.plan.FrameBoundType.FOLLOWING;
import static io.trino.sql.planner.plan.FrameBoundType.PRECEDING;
import static io.trino.sql.planner.plan.FrameBoundType.UNBOUNDED_FOLLOWING;
import static io.trino.sql.planner.plan.FrameBoundType.UNBOUNDED_PRECEDING;
import static io.trino.sql.planner.plan.FrameExclusion.NO_OTHERS;
import static io.trino.sql.planner.plan.WindowFrameType.GROUPS;
import static io.trino.sql.planner.plan.WindowFrameType.RANGE;
import static io.trino.sql.planner.plan.WindowFrameType.ROWS;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static org.assertj.core.api.Assertions.assertThat;

public class TestRegularWindowPartition
{
    private static final int ROW_COUNT = 10;
    private static final Block SORT_KEYS = createLongsBlock(1, 2, 2, 2, 2, 3, 3, 5, 5, 5);
    // each value is a different bit, so a sum shows which rows are in the frame, and the peer group with sort key 3 only has nulls
    private static final Block VALUES = createLongsBlock(1L, 2L, 4L, 8L, 16L, null, null, 128L, 256L, 512L);
    private static final Block NEGATED_VALUES = createLongsBlock(-1L, -2L, -4L, -8L, -16L, null, null, -128L, -256L, -512L);
    private static final Block OFFSETS = createLongsBlock(0, 1, 0, 1, 0, 1, 0, 1, 0, 1);

    private static final List<Integer> ORDERED = ImmutableList.of(0);
    private static final List<Integer> UNORDERED = ImmutableList.of();

    @Test
    public void testResultOfSharedFrameIsReused()
    {
        Long all = sum(0, 9);
        FrameInfo wholePartition = frame(RANGE, UNBOUNDED_PRECEDING, UNBOUNDED_FOLLOWING, NO_OTHERS);
        assertSums(UNORDERED, wholePartition, ROW_COUNT, OptionalInt.of(1), all, all, all, all, all, all, all, all, all, all);
        // the first row writes its result to the output, and the second row computes the result for all other rows
        assertSums(UNORDERED, wholePartition, 1, OptionalInt.of(2), all, all, all, all, all, all, all, all, all, all);
        assertSums(UNORDERED, frame(ROWS, UNBOUNDED_PRECEDING, UNBOUNDED_FOLLOWING, NO_OTHERS), ROW_COUNT, OptionalInt.of(1), all, all, all, all, all, all, all, all, all, all);

        FrameInfo defaultFrame = frame(RANGE, UNBOUNDED_PRECEDING, CURRENT_ROW, NO_OTHERS);
        Long[] defaultFrameSums = {sum(0, 0), sum(0, 4), sum(0, 4), sum(0, 4), sum(0, 4), sum(0, 6), sum(0, 6), all, all, all};
        assertSums(ORDERED, defaultFrame, ROW_COUNT, OptionalInt.of(4), defaultFrameSums);
        // batches that split the peer groups
        assertSums(ORDERED, defaultFrame, 3, OptionalInt.of(5), defaultFrameSums);
        assertSums(ORDERED, defaultFrame, 1, OptionalInt.of(7), defaultFrameSums);

        assertSums(ORDERED, frame(GROUPS, CURRENT_ROW, UNBOUNDED_FOLLOWING, NO_OTHERS), ROW_COUNT, OptionalInt.of(4), all, sum(1, 9), sum(1, 9), sum(1, 9), sum(1, 9), sum(5, 9), sum(5, 9), sum(7, 9), sum(7, 9), sum(7, 9));

        // the null result of a peer group is followed by a result that is not null
        assertSums(ORDERED, frame(RANGE, CURRENT_ROW, CURRENT_ROW, NO_OTHERS), ROW_COUNT, OptionalInt.of(4), sum(0, 0), sum(1, 4), sum(1, 4), sum(1, 4), sum(1, 4), null, null, sum(7, 9), sum(7, 9), sum(7, 9));

        // the frames of the first two rows are empty, and only the second one is a repeated frame
        FrameInfo emptyFirstFrame = new FrameInfo(ROWS, UNBOUNDED_PRECEDING, Optional.empty(), Optional.empty(), PRECEDING, Optional.of(0), Optional.empty(), Optional.empty(), Optional.empty(), NO_OTHERS);
        assertSums(ORDERED, emptyFirstFrame, 1, OptionalInt.of(10), null, null, sum(0, 0), sum(0, 1), sum(0, 2), sum(0, 2), sum(0, 3), sum(0, 2), sum(0, 3), sum(0, 4));
    }

    @Test
    public void testFrameThatDiffersBetweenPeers()
    {
        assertSums(ORDERED, frame(ROWS, UNBOUNDED_PRECEDING, CURRENT_ROW, NO_OTHERS), sum(0, 0), sum(0, 1), sum(0, 2), sum(0, 3), sum(0, 4), sum(0, 5), sum(0, 6), sum(0, 7), sum(0, 8), sum(0, 9));
        Long all = sum(0, 9);
        assertSums(ORDERED, frame(RANGE, UNBOUNDED_PRECEDING, UNBOUNDED_FOLLOWING, FrameExclusion.CURRENT_ROW), all - 1, all - 2, all - 4, all - 8, all - 16, all, all, all - 128, all - 256, all - 512);

        // the offset is 0 for even rows, and 1 for odd rows
        assertSums(ORDERED, frame(GROUPS, PRECEDING, CURRENT_ROW, NO_OTHERS), sum(0, 0), sum(0, 4), sum(1, 4), sum(0, 4), sum(1, 4), sum(1, 6), sum(5, 6), sum(5, 9), sum(7, 9), sum(5, 9));
        assertSums(ORDERED, frame(GROUPS, CURRENT_ROW, FOLLOWING, NO_OTHERS), sum(0, 0), sum(1, 6), sum(1, 4), sum(1, 6), sum(1, 4), sum(5, 9), sum(5, 6), sum(7, 9), sum(7, 9), sum(7, 9));
        // an odd row has the same bounds as the row before, which is excluded from its own frame
        assertSums(ORDERED, frame(ROWS, UNBOUNDED_PRECEDING, PRECEDING, FrameExclusion.CURRENT_ROW), null, sum(0, 0), sum(0, 1), sum(0, 2), sum(0, 3), sum(0, 4), sum(0, 5), sum(0, 6), sum(0, 7), sum(0, 8));
        // the last frame is empty
        assertSums(ORDERED, frame(ROWS, FOLLOWING, UNBOUNDED_FOLLOWING, FrameExclusion.CURRENT_ROW), sum(1, 9), sum(2, 9), sum(3, 9), sum(4, 9), sum(5, 9), sum(6, 9), sum(7, 9), sum(8, 9), sum(9, 9), null);
    }

    @Test
    public void testVaryingGroupsOffsetMemory()
    {
        int rowCount = 100;
        List<Long> values = new ArrayList<>();
        List<Long> offsets = new ArrayList<>();
        for (int i = 0; i < rowCount; i++) {
            values.add(i + 1L);
            offsets.add(i % 5L);
        }
        PagesIndex pagesIndex = new PagesIndex.TestingFactory(false).newPagesIndex(ImmutableList.of(BIGINT, BIGINT, BIGINT), rowCount);
        pagesIndex.addPage(new Page(createLongSequenceBlock(0, rowCount), createLongsBlock(values), createLongsBlock(offsets)));
        MappedWindowFunction sum = new MappedWindowFunction(
                new AggregateWindowFunction(() -> new CountingSumAccumulator(BIGINT, true, new AtomicInteger()), true, BIGINT),
                ImmutableList.of(1));
        MappedWindowFunction otherSum = new MappedWindowFunction(
                new AggregateWindowFunction(() -> new CountingSumAccumulator(BIGINT, true, new AtomicInteger()), true, BIGINT),
                ImmutableList.of(1));

        AggregatedMemoryContext memoryContext = newSimpleAggregatedMemoryContext();
        WindowPartition partition = new RegularWindowPartition(
                pagesIndex,
                0,
                rowCount,
                new int[] {0},
                ImmutableList.of(sum, otherSum),
                ImmutableList.of(frame(GROUPS, PRECEDING, CURRENT_ROW, NO_OTHERS), frame(GROUPS, CURRENT_ROW, FOLLOWING, NO_OTHERS)),
                pagesIndex.createPagesHashStrategy(ORDERED),
                ImmutableMap.of(),
                memoryContext);
        assertThat(memoryContext.getBytes()).isZero();

        PageBuilder pageBuilder = new PageBuilder(ImmutableList.of(BIGINT, BIGINT, BIGINT));
        partition.processNextRows(pageBuilder, 90);
        assertThat(partition.hasNext()).isTrue();
        assertThat(memoryContext.getBytes()).isPositive();
        while (partition.hasNext()) {
            partition.processNextRows(pageBuilder, 10);
        }
        assertThat(memoryContext.getBytes()).isZero();

        Page page = pageBuilder.build();
        assertThat(page.getPositionCount()).isEqualTo(rowCount);
        for (int i = 0; i < rowCount; i++) {
            int offset = i % 5;
            assertThat(BIGINT.getLong(page.getBlock(1), i)).as("preceding sum at row %s", i).isEqualTo(sumOfRange(max(0, i - offset) + 1, i + 1));
            assertThat(BIGINT.getLong(page.getBlock(2), i)).as("following sum at row %s", i).isEqualTo(sumOfRange(i + 1, min(rowCount - 1, i + offset) + 1));
        }
    }

    private static long sumOfRange(long first, long last)
    {
        return (first + last) * (last - first + 1) / 2;
    }

    private static void assertSums(List<Integer> sortChannels, FrameInfo frame, Long... expected)
    {
        assertSums(sortChannels, frame, ROW_COUNT, OptionalInt.empty(), expected);
    }

    private static void assertSums(List<Integer> sortChannels, FrameInfo frame, int batchSize, OptionalInt expectedOutputCalls, Long... expected)
    {
        for (Type outputType : ImmutableList.of(BIGINT, VARCHAR)) {
            for (boolean hasRemoveInput : new boolean[] {true, false}) {
                assertSums(outputType, hasRemoveInput, sortChannels, frame, batchSize, expectedOutputCalls, expected);
            }
        }
    }

    private static void assertSums(Type outputType, boolean hasRemoveInput, List<Integer> sortChannels, FrameInfo frame, int batchSize, OptionalInt expectedOutputCalls, Long... expected)
    {
        // the values of the second partition are the negated values of the first
        PagesIndex pagesIndex = new PagesIndex.TestingFactory(false).newPagesIndex(ImmutableList.of(BIGINT, BIGINT, BIGINT), 2 * ROW_COUNT);
        pagesIndex.addPage(new Page(SORT_KEYS, VALUES, OFFSETS));
        pagesIndex.addPage(new Page(SORT_KEYS, NEGATED_VALUES, OFFSETS));

        AtomicInteger outputCalls = new AtomicInteger();
        MappedWindowFunction function = new MappedWindowFunction(
                new AggregateWindowFunction(() -> new CountingSumAccumulator(outputType, hasRemoveInput, outputCalls), hasRemoveInput, outputType),
                ImmutableList.of(1));
        for (int sign : new int[] {1, -1}) {
            int partitionStart = sign == 1 ? 0 : ROW_COUNT;
            WindowPartition partition = new RegularWindowPartition(
                    pagesIndex,
                    partitionStart,
                    partitionStart + ROW_COUNT,
                    new int[] {1},
                    ImmutableList.of(function),
                    ImmutableList.of(frame),
                    pagesIndex.createPagesHashStrategy(sortChannels),
                    ImmutableMap.of(),
                    newSimpleAggregatedMemoryContext());

            outputCalls.set(0);
            PageBuilder pageBuilder = new PageBuilder(ImmutableList.of(BIGINT, outputType));
            while (partition.hasNext()) {
                partition.processNextRows(pageBuilder, batchSize);
            }

            Page page = pageBuilder.build();
            assertThat(page.getPositionCount()).isEqualTo(expected.length);
            for (int position = 0; position < expected.length; position++) {
                Long value = sum(position, position);
                assertThat(BIGINT.getObjectValue(page.getBlock(0), position)).isEqualTo(value == null ? null : sign * value);
                Object result = outputType.getObjectValue(page.getBlock(1), position);
                assertThat(result == null ? null : result.toString())
                        .describedAs("row %s", position)
                        .isEqualTo(expected[position] == null ? null : Long.toString(sign * expected[position]));
            }
            expectedOutputCalls.ifPresent(calls -> assertThat(outputCalls.get()).isEqualTo(calls));
        }
    }

    private static FrameInfo frame(WindowFrameType type, FrameBoundType start, FrameBoundType end, FrameExclusion exclusion)
    {
        return new FrameInfo(type, start, Optional.of(2), Optional.empty(), end, Optional.of(2), Optional.empty(), Optional.empty(), Optional.empty(), exclusion);
    }

    /**
     * The sum of the values of a range of rows, or null if all of them are null
     */
    private static Long sum(int start, int end)
    {
        long sum = 0;
        for (int position = start; position <= end; position++) {
            if (!VALUES.isNull(position)) {
                sum += BIGINT.getLong(VALUES, position);
            }
        }
        return sum == 0 ? null : sum;
    }

    private static class CountingSumAccumulator
            implements WindowAccumulator
    {
        private final Type outputType;
        private final boolean hasRemoveInput;
        private final AtomicInteger outputCalls;
        private long sum;

        public CountingSumAccumulator(Type outputType, boolean hasRemoveInput, AtomicInteger outputCalls)
        {
            this.outputType = outputType;
            this.hasRemoveInput = hasRemoveInput;
            this.outputCalls = outputCalls;
        }

        @Override
        public long getEstimatedSize()
        {
            return 0;
        }

        @Override
        public WindowAccumulator copy()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void addInput(WindowIndex index, int startPosition, int endPosition)
        {
            for (int position = startPosition; position <= endPosition; position++) {
                if (!index.isNull(0, position)) {
                    sum += index.getLong(0, position);
                }
            }
        }

        @Override
        public boolean removeInput(WindowIndex index, int startPosition, int endPosition)
        {
            for (int position = startPosition; position <= endPosition; position++) {
                if (!index.isNull(0, position)) {
                    sum -= index.getLong(0, position);
                }
            }
            return hasRemoveInput;
        }

        @Override
        public void output(BlockBuilder blockBuilder)
        {
            outputCalls.incrementAndGet();
            if (sum == 0) {
                // each value is a different bit, so the frame has no values
                blockBuilder.appendNull();
            }
            else if (outputType == BIGINT) {
                BIGINT.writeLong(blockBuilder, sum);
            }
            else {
                VARCHAR.writeString(blockBuilder, Long.toString(sum));
            }
        }
    }
}
