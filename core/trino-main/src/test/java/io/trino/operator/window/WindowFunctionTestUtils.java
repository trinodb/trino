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
import io.trino.operator.PagesHashStrategy;
import io.trino.operator.PagesIndex;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.function.WindowFunction;
import io.trino.spi.function.WindowIndex;
import io.trino.sql.planner.plan.FrameBoundType;
import io.trino.sql.planner.plan.FrameExclusion;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.function.IntFunction;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.planner.plan.FrameBoundType.CURRENT_ROW;
import static io.trino.sql.planner.plan.FrameBoundType.FOLLOWING;
import static io.trino.sql.planner.plan.FrameBoundType.PRECEDING;
import static io.trino.sql.planner.plan.FrameBoundType.UNBOUNDED_FOLLOWING;
import static io.trino.sql.planner.plan.FrameBoundType.UNBOUNDED_PRECEDING;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.util.Comparator.comparingInt;
import static org.assertj.core.api.Assertions.assertThat;

final class WindowFunctionTestUtils
{
    // all frame bounds that SQL allows
    static final List<FrameBounds> FRAME_BOUNDS = ImmutableList.of(
            new FrameBounds(UNBOUNDED_PRECEDING, PRECEDING),
            new FrameBounds(UNBOUNDED_PRECEDING, CURRENT_ROW),
            new FrameBounds(UNBOUNDED_PRECEDING, FOLLOWING),
            new FrameBounds(UNBOUNDED_PRECEDING, UNBOUNDED_FOLLOWING),
            new FrameBounds(PRECEDING, PRECEDING),
            new FrameBounds(PRECEDING, CURRENT_ROW),
            new FrameBounds(PRECEDING, FOLLOWING),
            new FrameBounds(PRECEDING, UNBOUNDED_FOLLOWING),
            new FrameBounds(CURRENT_ROW, CURRENT_ROW),
            new FrameBounds(CURRENT_ROW, FOLLOWING),
            new FrameBounds(CURRENT_ROW, UNBOUNDED_FOLLOWING),
            new FrameBounds(FOLLOWING, FOLLOWING),
            new FrameBounds(FOLLOWING, UNBOUNDED_FOLLOWING));

    private WindowFunctionTestUtils() {}

    static List<FrameSequence> createFrameSequences(int rows, long seed)
    {
        int last = rows - 1;
        Random random = new Random(seed);
        return ImmutableList.of(
                new FrameSequence("whole_partition", frames(rows, _ -> new Frame(0, last))),
                new FrameSequence("growing", frames(rows, row -> new Frame(0, row))),
                new FrameSequence("sliding_preceding", frames(rows, row -> new Frame(max(row - 7, 0), row))),
                new FrameSequence("sliding_centered", frames(rows, row -> new Frame(max(row - 5, 0), min(row + 5, last)))),
                new FrameSequence("shrinking_start", frames(rows, row -> new Frame(row, last))),
                new FrameSequence("shrinking_end", frames(rows, row -> new Frame(0, last - row))),
                new FrameSequence("following", frames(rows, row -> new Frame(row + 3, min(row + 8, last)))),
                new FrameSequence("jumping", frames(rows, row -> {
                    int start = row - (row % 10) + min(row % 10, 3);
                    return new Frame(start, min(start + 2, last));
                })),
                new FrameSequence("peer_groups", frames(rows, row -> {
                    int groupStart = row - (row % 3);
                    int groupEnd = min(last, groupStart + 2);
                    return new Frame(0, groupEnd);
                })),
                new FrameSequence("sometimes_empty", frames(rows, row -> (row % 7 == 3) ? Frame.EMPTY : new Frame(max(row - 5, 0), row))),
                new FrameSequence("random_arbitrary", frames(rows, _ -> {
                    if (random.nextInt(8) == 0) {
                        return Frame.EMPTY;
                    }
                    int a = random.nextInt(rows);
                    int b = random.nextInt(rows);
                    return new Frame(min(a, b), max(a, b));
                })));
    }

    static List<Frame> frames(int rows, IntFunction<Frame> frame)
    {
        return IntStream.range(0, rows)
                .mapToObj(frame)
                .map(value -> value.start() > value.end() ? Frame.EMPTY : value)
                .collect(toImmutableList());
    }

    // Excludes rows as RegularWindowPartition does
    static void processRow(
            WindowFunction function,
            BlockBuilder output,
            int row,
            int rows,
            Frame frame,
            FrameExclusion exclusion,
            int peerGroupSize)
    {
        int peerGroupStart = row - (row % peerGroupSize);
        int peerGroupEnd = min(rows - 1, peerGroupStart + peerGroupSize - 1);

        int excludedStart = 0;
        int excludedEnd = -1;
        int keptRow = -1;
        if (frame.start() >= 0 && exclusion != FrameExclusion.NO_OTHERS) {
            if (exclusion == FrameExclusion.CURRENT_ROW) {
                excludedStart = row;
                excludedEnd = row;
            }
            else {
                excludedStart = peerGroupStart;
                excludedEnd = peerGroupEnd;
                if (exclusion == FrameExclusion.TIES) {
                    keptRow = row;
                }
            }

            excludedStart = max(excludedStart, frame.start());
            excludedEnd = min(excludedEnd, frame.end());
            if (keptRow < frame.start() || keptRow > frame.end()) {
                keptRow = -1;
            }
            if (excludedStart > excludedEnd || (excludedStart == excludedEnd && excludedEnd == keptRow)) {
                excludedStart = 0;
                excludedEnd = -1;
                keptRow = -1;
            }
        }

        function.processRow(output, peerGroupStart, peerGroupEnd, frame.start(), frame.end(), excludedStart, excludedEnd, keptRow);
    }

    static PagesIndex createBigintPagesIndex(List<Long> values)
    {
        PagesIndex pagesIndex = new PagesIndex.TestingFactory(false).newPagesIndex(ImmutableList.of(BIGINT), values.size());
        pagesIndex.addPage(new Page(createLongsBlock(values)));
        return pagesIndex;
    }

    static PagesIndex createBigintPagesIndex(List<Long> values, List<Long> offsets)
    {
        PagesIndex pagesIndex = new PagesIndex.TestingFactory(false).newPagesIndex(ImmutableList.of(BIGINT, BIGINT), values.size());
        pagesIndex.addPage(new Page(createLongsBlock(values), createLongsBlock(offsets)));
        return pagesIndex;
    }

    static WindowIndex createBigintWindowIndex(List<Long> values)
    {
        PagesIndex pagesIndex = createBigintPagesIndex(values);
        return new PagesWindowIndex(pagesIndex, 0, values.size());
    }

    static WindowIndex createBigintWindowIndex(List<Long> values, List<Long> offsets)
    {
        PagesIndex pagesIndex = createBigintPagesIndex(values, offsets);
        return new PagesWindowIndex(pagesIndex, 0, values.size());
    }

    /// Evaluates the frames of a partition in the order of its rows.
    static List<Framing.Range> evaluateFraming(Framing framing, PagesIndex pagesIndex, PagesHashStrategy peers, int partitionStart, int partitionEnd)
    {
        List<Framing.Range> ranges = new ArrayList<>();
        int group = 0;
        int peerStart = partitionStart;
        while (peerStart < partitionEnd) {
            int peerEnd = findPeerEnd(pagesIndex, peers, peerStart, partitionEnd);
            for (int position = peerStart; position < peerEnd; position++) {
                ranges.add(framing.getRange(position, group, peerStart, peerEnd));
            }
            group++;
            peerStart = peerEnd;
        }
        return ranges;
    }

    static int findPeerEnd(PagesIndex pagesIndex, PagesHashStrategy peers, int peerStart, int partitionEnd)
    {
        int peerEnd = peerStart + 1;
        while (peerEnd < partitionEnd && pagesIndex.positionIdenticalToPosition(peers, peerStart, peerEnd)) {
            peerEnd++;
        }
        return peerEnd;
    }

    static void assertRanges(List<Framing.Range> actual, List<Framing.Range> expected, String description)
    {
        assertThat(actual).as(description)
                .usingElementComparator(comparingInt(Framing.Range::getStart).thenComparingInt(Framing.Range::getEnd))
                .withFailMessage(() -> "%s%nexpected: %s%nactual:   %s".formatted(description, format(expected), format(actual)))
                .containsExactlyElementsOf(expected);
    }

    private static List<String> format(List<Framing.Range> ranges)
    {
        return ranges.stream()
                .map(range -> "[%s, %s]".formatted(range.getStart(), range.getEnd()))
                .toList();
    }

    record FrameBounds(FrameBoundType startType, FrameBoundType endType) {}

    record FrameSequence(String name, List<Frame> frames) {}

    record Frame(int start, int end)
    {
        static final Frame EMPTY = new Frame(-1, -1);
    }

    static final class CountingWindowIndex
            extends PagesWindowIndex
    {
        private final int countedChannel;
        private long nullChecks;
        private long rawBlockReads;

        CountingWindowIndex(PagesIndex pagesIndex, int countedChannel)
        {
            super(pagesIndex, 0, pagesIndex.getPositionCount());
            this.countedChannel = countedChannel;
        }

        long nullChecks()
        {
            return nullChecks;
        }

        long rawBlockReads()
        {
            return rawBlockReads;
        }

        @Override
        public boolean isNull(int channel, int position)
        {
            if (channel == countedChannel) {
                nullChecks++;
            }
            return super.isNull(channel, position);
        }

        @Override
        public Block getRawBlock(int channel, int position)
        {
            if (channel == countedChannel) {
                rawBlockReads++;
            }
            return super.getRawBlock(channel, position);
        }
    }
}
