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
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.PagesHashStrategy;
import io.trino.operator.PagesIndex;
import io.trino.operator.PositionSearcher.PositionComparator;
import io.trino.operator.window.WindowFunctionTestUtils.FrameBounds;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.Random;
import java.util.concurrent.atomic.AtomicLong;

import static io.trino.block.BlockAssertions.createLongSequenceBlock;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.operator.window.WindowFunctionTestUtils.FRAME_BOUNDS;
import static io.trino.operator.window.WindowFunctionTestUtils.assertRanges;
import static io.trino.operator.window.WindowFunctionTestUtils.evaluateFraming;
import static io.trino.operator.window.WindowFunctionTestUtils.findPeerEnd;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.planner.plan.FrameBoundType.FOLLOWING;
import static io.trino.sql.planner.plan.FrameBoundType.PRECEDING;
import static io.trino.sql.planner.plan.FrameExclusion.NO_OTHERS;
import static io.trino.sql.planner.plan.WindowFrameType.GROUPS;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.util.Collections.nCopies;
import static org.assertj.core.api.Assertions.assertThat;

public class TestGroupsFraming
{
    private static final int START_CHANNEL = 0;
    private static final int END_CHANNEL = 1;

    @Test
    public void testSmallPartitions()
    {
        List<List<Long>> partitions = ImmutableList.of(
                Arrays.asList(1L),
                Arrays.asList((Long) null),
                Arrays.asList(1L, 1L),
                Arrays.asList(1L, 2L),
                Arrays.asList(null, 1L),
                Arrays.asList(1L, null),
                Arrays.asList(null, null, null, null),
                Arrays.asList(null, null, 1L, 1L, 1L, 2L, 3L, 3L, 4L),
                Arrays.asList(1L, 2L, 2L, 3L, 3L, 3L, null, null));
        List<Long> offsets = ImmutableList.of(0L, 1L, 2L, 5L, 100L, (long) Integer.MAX_VALUE, Integer.MAX_VALUE + 1L, Long.MAX_VALUE - 1, Long.MAX_VALUE);

        for (List<Long> keys : partitions) {
            List<Long> startOffsets = new ArrayList<>();
            List<Long> endOffsets = new ArrayList<>();
            for (int i = 0; i < keys.size(); i++) {
                startOffsets.add(offsets.get(i % offsets.size()));
                endOffsets.add(offsets.get((i + 3) % offsets.size()));
            }
            assertFrames(ImmutableList.of(keys), startOffsets, endOffsets, 0);
            assertFrames(ImmutableList.of(keys), startOffsets, endOffsets, 5);
        }
    }

    @Test
    public void testRandomPartitions()
    {
        Random random = new Random(246813579L);
        int[] maxPeerCounts = {1, 3, 25, 1000};
        for (int trial = 0; trial < 200; trial++) {
            int size = 1 + random.nextInt(120);
            int maxPeerCount = maxPeerCounts[random.nextInt(maxPeerCounts.length)];
            List<Long> keys = new ArrayList<>();
            for (long key = 0; keys.size() < size; key++) {
                int peerCount = min(1 + random.nextInt(maxPeerCount), size - keys.size());
                // the first peer group is null for some partitions
                keys.addAll(nCopies(peerCount, key == 0 && trial % 2 == 0 ? null : Long.valueOf(key)));
            }
            assertFrames(ImmutableList.of(keys), randomOffsets(random, size), randomOffsets(random, size), random.nextBoolean() ? 0 : random.nextInt(11));
        }
    }

    private static List<Long> randomOffsets(Random random, int size)
    {
        int mode = random.nextInt(3);
        long constant = random.nextInt(5);
        List<Long> offsets = new ArrayList<>();
        for (int i = 0; i < size; i++) {
            offsets.add(switch (mode) {
                case 0 -> constant;
                // far jumps in both directions
                case 1 -> i % 2 == 0 ? 0L : size / 2L;
                default -> switch (random.nextInt(5)) {
                    case 0 -> 0L;
                    case 1 -> 1L;
                    case 2 -> (long) random.nextInt(size);
                    case 3 -> (long) random.nextInt(size * 2);
                    default -> Long.MAX_VALUE;
                };
            });
        }
        return offsets;
    }

    @Test
    public void testMultipleSortKeys()
    {
        assertFrames(
                ImmutableList.of(
                        Arrays.asList(null, null, null, 1L, 1L, 1L, 1L, 2L, 2L, 2L),
                        Arrays.asList(null, null, 1L, null, 1L, 1L, 2L, 2L, 2L, 2L)),
                ImmutableList.of(0L, 1L, 2L, 0L, 5L, 1L, 3L, 0L, 2L, 100L),
                ImmutableList.of(2L, 0L, 1L, 4L, 0L, 2L, 1L, 3L, 0L, 1L),
                0);
    }

    @Test
    public void testConstantOffsetDoesNotUseMemory()
    {
        int rowCount = 10_000;
        TestingMemoryContext memoryContext = new TestingMemoryContext();
        PagesIndex pagesIndex = createPagesIndex(createLongsBlock(nCopies(rowCount, 3L)), createLongsBlock(nCopies(rowCount, 2L)), createLongSequenceBlock(0, rowCount));
        PagesHashStrategy peers = pagesIndex.createPagesHashStrategy(ImmutableList.of(2));
        for (FrameBounds bounds : FRAME_BOUNDS) {
            PeerGroupIndex peerGroupIndex = new PeerGroupIndex(0, rowCount, peerComparator(pagesIndex, peers), memoryContext);
            evaluateFraming(new GroupsFraming(groupsFrame(bounds), 0, rowCount, pagesIndex, peerGroupIndex), pagesIndex, peers, 0, rowCount);
        }
        assertThat(memoryContext.waits()).isZero();
    }

    @Test
    public void testComparisonsForVaryingOffset()
    {
        // each peer group is found at most once by the index, and once by the cursor of each bound
        assertComparisons(100_000, 1, 50_000, 3 * 100_000);
        // finding the end of 5000 peers takes about 13 comparisons each for the galloping and the binary search
        assertComparisons(100_000, 5_000, 5, 3 * 20 * (2 * 13 + 1));
    }

    private static void assertComparisons(int rowCount, int peerCount, int farOffset, long maxComparisons)
    {
        int groupCount = rowCount / peerCount;
        List<Long> keys = new ArrayList<>();
        List<Long> startOffsets = new ArrayList<>();
        List<Long> endOffsets = new ArrayList<>();
        List<Framing.Range> expected = new ArrayList<>();
        for (int i = 0; i < rowCount; i++) {
            int group = i / peerCount;
            int startOffset = i % 2 == 0 ? 0 : farOffset;
            int endOffset = i % 2 == 0 ? farOffset : 0;
            keys.add((long) group);
            startOffsets.add((long) startOffset);
            endOffsets.add((long) endOffset);
            expected.add(new Framing.Range(
                    max(0, group - startOffset) * peerCount,
                    min(groupCount, group + endOffset + 1) * peerCount - 1));
        }
        PagesIndex pagesIndex = createPagesIndex(createLongsBlock(startOffsets), createLongsBlock(endOffsets), createLongsBlock(keys));
        PagesHashStrategy peers = pagesIndex.createPagesHashStrategy(ImmutableList.of(2));
        AtomicLong comparisons = new AtomicLong();
        PositionComparator comparator = peerComparator(pagesIndex, peers);
        PeerGroupIndex peerGroupIndex = new PeerGroupIndex(
                0,
                rowCount,
                (first, second) -> {
                    comparisons.incrementAndGet();
                    return comparator.test(first, second);
                },
                newSimpleAggregatedMemoryContext());
        GroupsFraming framing = new GroupsFraming(groupsFrame(new FrameBounds(PRECEDING, FOLLOWING)), 0, rowCount, pagesIndex, peerGroupIndex);
        assertRanges(evaluateFraming(framing, pagesIndex, peers, 0, rowCount), expected, "%s peers".formatted(peerCount));
        assertThat(comparisons.get()).isLessThanOrEqualTo(maxComparisons);
    }

    @Test
    public void testPeerGroupIndexMemory()
    {
        int rowCount = 100_000;
        PagesIndex pagesIndex = createPagesIndex(createLongSequenceBlock(0, rowCount));
        PagesHashStrategy peers = pagesIndex.createPagesHashStrategy(ImmutableList.of(0));
        TestingMemoryContext memoryContext = new TestingMemoryContext();
        PeerGroupIndex peerGroupIndex = new PeerGroupIndex(0, rowCount, peerComparator(pagesIndex, peers), memoryContext);

        assertThat(peerGroupIndex.getGroupEnd(5)).isEqualTo(5);
        assertThat(memoryContext.getBytes()).isZero();

        // a single lookup reserves once, however far it is, and waits for the reservation
        assertThat(peerGroupIndex.getGroupStart(rowCount - 1)).isEqualTo(rowCount - 1);
        assertThat(memoryContext.getBytes()).isGreaterThanOrEqualTo((long) Integer.BYTES * (rowCount - 1));
        assertThat(memoryContext.waits()).isEqualTo(1);

        peerGroupIndex.close();
        assertThat(memoryContext.getBytes()).isZero();
    }

    /**
     * Compares the frames of a partition to the ones found in a list of all peer groups.
     */
    private static void assertFrames(List<List<Long>> sortKeys, List<Long> startOffsets, List<Long> endOffsets, int partitionStart)
    {
        int partitionSize = startOffsets.size();
        int partitionEnd = partitionStart + partitionSize;
        // rows of other partitions are before and after the partition, with the same keys as the adjacent rows
        List<Block> blocks = new ArrayList<>();
        blocks.add(createLongsBlock(addOtherPartitions(startOffsets, partitionStart)));
        blocks.add(createLongsBlock(addOtherPartitions(endOffsets, partitionStart)));
        List<Integer> keyChannels = new ArrayList<>();
        for (List<Long> keys : sortKeys) {
            keyChannels.add(blocks.size());
            blocks.add(createLongsBlock(addOtherPartitions(keys, partitionStart)));
        }
        PagesIndex pagesIndex = createPagesIndex(blocks.toArray(Block[]::new));
        PagesHashStrategy peers = pagesIndex.createPagesHashStrategy(keyChannels);

        for (FrameBounds bounds : FRAME_BOUNDS) {
            PeerGroupIndex peerGroupIndex = new PeerGroupIndex(partitionStart, partitionEnd, peerComparator(pagesIndex, peers), newSimpleAggregatedMemoryContext());
            assertRanges(
                    evaluateFraming(new GroupsFraming(groupsFrame(bounds), partitionStart, partitionEnd, pagesIndex, peerGroupIndex), pagesIndex, peers, partitionStart, partitionEnd),
                    findExpectedRanges(pagesIndex, peers, bounds, startOffsets, endOffsets, partitionStart, partitionEnd),
                    "%s with keys %s at %s, start offsets %s, end offsets %s".formatted(bounds, sortKeys, partitionStart, startOffsets, endOffsets));
        }
    }

    private static List<Long> addOtherPartitions(List<Long> values, int partitionStart)
    {
        List<Long> result = new ArrayList<>(nCopies(partitionStart, values.getFirst()));
        result.addAll(values);
        result.addAll(nCopies(3, values.getLast()));
        return result;
    }

    private static List<Framing.Range> findExpectedRanges(PagesIndex pagesIndex, PagesHashStrategy peers, FrameBounds bounds, List<Long> startOffsets, List<Long> endOffsets, int partitionStart, int partitionEnd)
    {
        int partitionSize = partitionEnd - partitionStart;
        List<Framing.Range> groups = new ArrayList<>();
        for (int start = partitionStart; start < partitionEnd; ) {
            int end = findPeerEnd(pagesIndex, peers, start, partitionEnd);
            groups.add(new Framing.Range(start - partitionStart, end - partitionStart - 1));
            start = end;
        }

        List<Framing.Range> ranges = new ArrayList<>();
        for (int group = 0; group < groups.size(); group++) {
            for (int position = groups.get(group).getStart(); position <= groups.get(group).getEnd(); position++) {
                long startOffset = startOffsets.get(position);
                long endOffset = endOffsets.get(position);
                int start = switch (bounds.startType()) {
                    case UNBOUNDED_PRECEDING -> 0;
                    case CURRENT_ROW -> groups.get(group).getStart();
                    case PRECEDING -> startOffset > group ? 0 : groups.get(group - (int) startOffset).getStart();
                    case FOLLOWING -> startOffset >= groups.size() - group ? partitionSize : groups.get(group + (int) startOffset).getStart();
                    case UNBOUNDED_FOLLOWING -> throw new AssertionError();
                };
                int end = switch (bounds.endType()) {
                    case UNBOUNDED_FOLLOWING -> partitionSize - 1;
                    case CURRENT_ROW -> groups.get(group).getEnd();
                    case PRECEDING -> endOffset > group ? -1 : groups.get(group - (int) endOffset).getEnd();
                    case FOLLOWING -> endOffset >= groups.size() - group ? partitionSize - 1 : groups.get(group + (int) endOffset).getEnd();
                    case UNBOUNDED_PRECEDING -> throw new AssertionError();
                };
                ranges.add(start > end ? Framing.Range.EMPTY : new Framing.Range(start, end));
            }
        }
        return ranges;
    }

    private static PositionComparator peerComparator(PagesIndex pagesIndex, PagesHashStrategy peers)
    {
        return (first, second) -> pagesIndex.positionIdenticalToPosition(peers, first, second);
    }

    private static PagesIndex createPagesIndex(Block... blocks)
    {
        PagesIndex pagesIndex = new PagesIndex.TestingFactory(false).newPagesIndex(nCopies(blocks.length, BIGINT), blocks[0].getPositionCount());
        pagesIndex.addPage(new Page(blocks));
        return pagesIndex;
    }

    private static FrameInfo groupsFrame(FrameBounds bounds)
    {
        return new FrameInfo(
                GROUPS,
                bounds.startType(),
                Optional.of(START_CHANNEL),
                Optional.empty(),
                bounds.endType(),
                Optional.of(END_CHANNEL),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                NO_OTHERS);
    }

    /// Counts the waits, which follow every reservation
    private static class TestingMemoryContext
            implements AggregatedMemoryContext
    {
        private final AggregatedMemoryContext delegate = newSimpleAggregatedMemoryContext();
        private int waits;

        public int waits()
        {
            return waits;
        }

        @Override
        public AggregatedMemoryContext newAggregatedMemoryContext()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public LocalMemoryContext newLocalMemoryContext(String allocationTag)
        {
            return delegate.newLocalMemoryContext(allocationTag);
        }

        @Override
        public long getBytes()
        {
            return delegate.getBytes();
        }

        @Override
        public void waitForMemory()
        {
            assertThat(getBytes()).isPositive();
            waits++;
        }

        @Override
        public void close()
        {
            delegate.close();
        }
    }
}
