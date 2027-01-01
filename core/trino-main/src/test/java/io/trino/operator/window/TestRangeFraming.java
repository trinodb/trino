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
import io.trino.operator.PagesIndexComparator;
import io.trino.operator.window.WindowFunctionTestUtils.FrameBounds;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.connector.SortOrder;
import io.trino.spi.type.Type;
import io.trino.sql.planner.plan.FrameBoundType;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.Random;
import java.util.concurrent.atomic.AtomicLong;

import static io.trino.block.BlockAssertions.createDoublesBlock;
import static io.trino.block.BlockAssertions.createLongSequenceBlock;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.operator.window.WindowFunctionTestUtils.FRAME_BOUNDS;
import static io.trino.operator.window.WindowFunctionTestUtils.assertRanges;
import static io.trino.operator.window.WindowFunctionTestUtils.evaluateFraming;
import static io.trino.operator.window.WindowFunctionTestUtils.findPeerEnd;
import static io.trino.spi.connector.SortOrder.ASC_NULLS_FIRST;
import static io.trino.spi.connector.SortOrder.ASC_NULLS_LAST;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.sql.planner.plan.FrameBoundType.CURRENT_ROW;
import static io.trino.sql.planner.plan.FrameBoundType.FOLLOWING;
import static io.trino.sql.planner.plan.FrameBoundType.PRECEDING;
import static io.trino.sql.planner.plan.FrameBoundType.UNBOUNDED_FOLLOWING;
import static io.trino.sql.planner.plan.FrameBoundType.UNBOUNDED_PRECEDING;
import static io.trino.sql.planner.plan.FrameExclusion.NO_OTHERS;
import static io.trino.sql.planner.plan.WindowFrameType.RANGE;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.util.Collections.nCopies;
import static org.assertj.core.api.Assertions.assertThat;

public class TestRangeFraming
{
    private static final int KEY_CHANNEL = 0;
    private static final int START_CHANNEL = 1;
    private static final int END_CHANNEL = 2;

    @Test
    public void testSmallPartitions()
    {
        List<List<Long>> partitions = ImmutableList.of(
                Arrays.asList(42L),
                Arrays.asList((Long) null),
                Arrays.asList(1L, 1L),
                Arrays.asList(1L, 10L),
                Arrays.asList(null, 5L),
                Arrays.asList(null, null),
                Arrays.asList(null, null, 1L),
                Arrays.asList(null, 1L, 1L),
                Arrays.asList(null, 1L, 2L),
                Arrays.asList(null, null, null, null, null),
                Arrays.asList(7L, 7L, 7L, 7L, 7L),
                Arrays.asList(Long.MIN_VALUE, Long.MIN_VALUE + 1, 0L, Long.MAX_VALUE - 1, Long.MAX_VALUE),
                Arrays.asList(null, null, -100L, -100L, 0L, 1L, 1L, 1L, 50L, 1000L));
        List<Long> offsets = ImmutableList.of(0L, 1L, 50L, 10_000L, 2L, Long.MAX_VALUE);

        for (List<Long> keys : partitions) {
            List<Number> startOffsets = new ArrayList<>();
            List<Number> endOffsets = new ArrayList<>();
            for (int i = 0; i < keys.size(); i++) {
                startOffsets.add(offsets.get(i % offsets.size()));
                endOffsets.add(offsets.get((i + 2) % offsets.size()));
            }
            for (SortOrder sortOrder : SortOrder.values()) {
                for (FrameBounds bounds : FRAME_BOUNDS) {
                    assertFrames(BIGINT, keys, startOffsets, endOffsets, sortOrder, bounds, 0);
                    assertFrames(BIGINT, keys, startOffsets, endOffsets, sortOrder, bounds, 7);
                }
            }
        }
    }

    @Test
    public void testRandomPartitions()
    {
        Random random = new Random(987654321L);
        int[] keyDomains = {1, 5, 30, 10_000};
        double[] nullRates = {0, 0.2, 0.5, 0.9};

        for (int trial = 0; trial < 200; trial++) {
            int size = 1 + random.nextInt(80);
            int keyDomain = keyDomains[random.nextInt(keyDomains.length)];
            double nullRate = nullRates[random.nextInt(nullRates.length)];
            List<Number> keys = new ArrayList<>();
            for (int i = 0; i < size; i++) {
                keys.add(random.nextDouble() < nullRate ? null : (long) (random.nextInt(keyDomain) - keyDomain / 2));
            }
            List<Number> startOffsets = randomOffsets(random, size, keyDomain);
            List<Number> endOffsets = randomOffsets(random, size, keyDomain);
            SortOrder sortOrder = SortOrder.values()[random.nextInt(SortOrder.values().length)];
            int partitionStart = random.nextBoolean() ? 0 : random.nextInt(13);
            for (FrameBounds bounds : FRAME_BOUNDS) {
                assertFrames(BIGINT, keys, startOffsets, endOffsets, sortOrder, bounds, partitionStart);
            }
        }
    }

    private static List<Number> randomOffsets(Random random, int size, int keyDomain)
    {
        int mode = random.nextInt(3);
        long constant = random.nextInt(20);
        List<Number> offsets = new ArrayList<>();
        for (int i = 0; i < size; i++) {
            offsets.add(switch (mode) {
                case 0 -> constant;
                // far jumps in both directions
                case 1 -> i % 2 == 0 ? 0L : 50_000L;
                default -> switch (random.nextInt(5)) {
                    case 0 -> 0L;
                    case 1 -> 1L;
                    case 2 -> (long) random.nextInt(keyDomain);
                    case 3 -> (long) random.nextInt(keyDomain * 2);
                    default -> Long.MAX_VALUE;
                };
            });
        }
        return offsets;
    }

    @Test
    public void testDoubleSortKeys()
    {
        List<Double> keys = Arrays.asList(null, null, Double.NEGATIVE_INFINITY, -10.5, -6.0, -5.0, -0.0, 0.0, 1.0, 1.1, 1.5, 1.5, 9.0, 10.25, Double.POSITIVE_INFINITY, Double.NaN, Double.NaN);
        List<Number> startOffsets = new ArrayList<>();
        List<Number> endOffsets = new ArrayList<>();
        for (int i = 0; i < keys.size(); i++) {
            startOffsets.add(i % 2 == 0 ? 1.0 : 20.0);
            endOffsets.add(i % 2 == 0 ? 20.0 : 1.0);
        }
        for (SortOrder sortOrder : SortOrder.values()) {
            for (FrameBounds bounds : FRAME_BOUNDS) {
                assertFrames(DOUBLE, keys, startOffsets, endOffsets, sortOrder, bounds, 0);
            }
        }
    }

    @Test
    public void testInfiniteOffsets()
    {
        List<List<Double>> partitions = ImmutableList.of(
                Arrays.asList(null, Double.NEGATIVE_INFINITY, Double.NEGATIVE_INFINITY, 0.0, 1.0, Double.POSITIVE_INFINITY, Double.POSITIVE_INFINITY, Double.NaN, Double.NaN),
                Arrays.asList(Double.NEGATIVE_INFINITY, 0.0, Double.POSITIVE_INFINITY),
                Arrays.asList(Double.NEGATIVE_INFINITY, Double.NaN),
                Arrays.asList(null, Double.POSITIVE_INFINITY));
        for (List<Double> keys : partitions) {
            List<Number> offsets = nCopies(keys.size(), Double.POSITIVE_INFINITY);
            for (SortOrder sortOrder : SortOrder.values()) {
                for (FrameBounds bounds : FRAME_BOUNDS) {
                    assertFrames(DOUBLE, keys, offsets, offsets, sortOrder, bounds, 0);
                }
            }
        }
    }

    @Test
    public void testSortKeyCoercedForComparison()
    {
        // the bigint sort key is compared to the double bounds in a separate channel
        PagesIndex pagesIndex = createPagesIndex(
                ImmutableList.of(BIGINT, DOUBLE, DOUBLE, DOUBLE),
                createLongsBlock(null, null, 1L, 2L, 2L, 5L, 10L),
                createDoublesBlock(null, null, 1.0, 2.0, 2.0, 5.0, 10.0),
                createDoublesBlock(null, null, 0.5, -3.5, 1.5, -0.5, 9.5),
                createDoublesBlock(null, null, 6.5, 2.5, 7.5, 5.5, 15.5));
        FrameInfo frame = new FrameInfo(
                RANGE,
                PRECEDING,
                Optional.of(2),
                Optional.of(1),
                FOLLOWING,
                Optional.of(3),
                Optional.of(1),
                Optional.of(0),
                Optional.of(ASC_NULLS_FIRST),
                NO_OTHERS);
        PagesHashStrategy peers = pagesIndex.createPagesHashStrategy(ImmutableList.of(0));
        RangeFraming framing = createFraming(
                pagesIndex,
                frame,
                peers,
                pagesIndex.createChannelComparator(1, 2, ASC_NULLS_FIRST),
                pagesIndex.createChannelComparator(1, 3, ASC_NULLS_FIRST),
                0,
                7);
        assertRanges(
                evaluateFraming(framing, pagesIndex, peers, 0, 7),
                ImmutableList.of(
                        new Framing.Range(0, 1),
                        new Framing.Range(0, 1),
                        new Framing.Range(2, 5),
                        new Framing.Range(2, 4),
                        new Framing.Range(3, 5),
                        new Framing.Range(2, 5),
                        new Framing.Range(6, 6)),
                "coerced sort key");
    }

    @Test
    public void testFrameWithoutSortKey()
    {
        PagesIndex pagesIndex = createPagesIndex(ImmutableList.of(BIGINT), createLongSequenceBlock(0, 3));
        FrameInfo frame = new FrameInfo(
                RANGE,
                UNBOUNDED_PRECEDING,
                Optional.empty(),
                Optional.empty(),
                CURRENT_ROW,
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                NO_OTHERS);
        PagesHashStrategy peers = pagesIndex.createPagesHashStrategy(ImmutableList.of());
        Framing.Range all = new Framing.Range(0, 2);
        assertRanges(
                evaluateFraming(createFraming(pagesIndex, frame, peers, null, null, 0, 3), pagesIndex, peers, 0, 3),
                ImmutableList.of(all, all, all),
                "no sort key");
    }

    @Test
    public void testComparisonsForVaryingOffset()
    {
        assertComparisonsForVaryingOffset(5_000, 0, ASC_NULLS_FIRST);
        assertComparisonsForVaryingOffset(0, 5_000, ASC_NULLS_LAST);
    }

    private static void assertComparisonsForVaryingOffset(int leadingNulls, int trailingNulls, SortOrder sortOrder)
    {
        int rowCount = 99_998;
        int nonNullCount = rowCount - leadingNulls - trailingNulls;
        int peerCount = 3;
        int farOffset = 48_000;

        List<Long> keys = new ArrayList<>();
        List<Long> startBounds = new ArrayList<>();
        List<Long> endBounds = new ArrayList<>();
        List<Framing.Range> expected = new ArrayList<>();
        for (int i = 0; i < rowCount; i++) {
            int row = i - leadingNulls;
            if (row < 0 || row >= nonNullCount) {
                keys.add(null);
                startBounds.add(null);
                endBounds.add(null);
                expected.add(row < 0 ? new Framing.Range(0, leadingNulls - 1) : new Framing.Range(nonNullCount, rowCount - 1));
                continue;
            }
            // each key is the position of its first peer
            int key = row - row % peerCount;
            int startOffset = i % 2 == 0 ? peerCount : farOffset;
            int endOffset = i % 2 == 0 ? farOffset : peerCount;
            keys.add((long) key);
            startBounds.add((long) key - startOffset);
            endBounds.add((long) key + endOffset);
            expected.add(new Framing.Range(
                    leadingNulls + max(0, key - startOffset),
                    leadingNulls + min(nonNullCount, key + endOffset + peerCount) - 1));
        }
        // To move a bound by farOffset < 2^16 positions, galloping and the binary search take about 16 comparisons each.
        // A linear search takes about farOffset comparisons.
        assertComparisons(keys, startBounds, endBounds, sortOrder, expected, 2L * (2 * 17) * rowCount);
    }

    @Test
    public void testComparisonsForConstantOffset()
    {
        int rowCount = 20_000;
        List<Framing.Range> expected = new ArrayList<>();
        for (int i = 0; i < rowCount; i++) {
            expected.add(new Framing.Range(max(0, i - 100), min(rowCount - 1, i + 100)));
        }
        // amortized, two comparisons for each bound
        assertComparisons(
                longs(0, rowCount),
                longs(-100, rowCount),
                longs(100, rowCount),
                ASC_NULLS_LAST,
                expected,
                4L * rowCount + 20);
    }

    private static List<Long> longs(long start, int count)
    {
        List<Long> values = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            values.add(start + i);
        }
        return values;
    }

    private static void assertComparisons(List<Long> keys, List<Long> startBounds, List<Long> endBounds, SortOrder sortOrder, List<Framing.Range> expected, long maxComparisons)
    {
        PagesIndex pagesIndex = createPagesIndex(
                ImmutableList.of(BIGINT, BIGINT, BIGINT),
                createLongsBlock(keys),
                createLongsBlock(startBounds),
                createLongsBlock(endBounds));
        PagesIndexComparator startComparator = pagesIndex.createChannelComparator(KEY_CHANNEL, START_CHANNEL, sortOrder);
        PagesIndexComparator endComparator = pagesIndex.createChannelComparator(KEY_CHANNEL, END_CHANNEL, sortOrder);
        AtomicLong comparisons = new AtomicLong();
        PagesHashStrategy peers = pagesIndex.createPagesHashStrategy(ImmutableList.of(KEY_CHANNEL));
        RangeFraming framing = createFraming(
                pagesIndex,
                rangeFrame(new FrameBounds(PRECEDING, FOLLOWING), sortOrder),
                peers,
                (index, left, right) -> {
                    comparisons.incrementAndGet();
                    return startComparator.compareTo(index, left, right);
                },
                (index, left, right) -> {
                    comparisons.incrementAndGet();
                    return endComparator.compareTo(index, left, right);
                },
                0,
                keys.size());
        assertRanges(evaluateFraming(framing, pagesIndex, peers, 0, keys.size()), expected, sortOrder.toString());
        assertThat(comparisons.get()).isLessThanOrEqualTo(maxComparisons);
    }

    /**
     * Compares the frames of a partition to the ones found by checking every sort key.
     */
    private static void assertFrames(
            Type type,
            List<? extends Number> keys,
            List<Number> startOffsets,
            List<Number> endOffsets,
            SortOrder sortOrder,
            FrameBounds bounds,
            int partitionStart)
    {
        List<Number> keyValues = new ArrayList<>();
        List<Number> startBounds = new ArrayList<>();
        List<Number> endBounds = new ArrayList<>();
        // rows of other partitions are before and after the partition
        for (int i = 0; i < partitionStart; i++) {
            Number value = i % 2 == 0 ? null : 999_999L;
            keyValues.add(value);
            startBounds.add(value);
            endBounds.add(value);
        }
        for (int i = 0; i < keys.size(); i++) {
            keyValues.add(keys.get(i));
            startBounds.add(computeBound(keys.get(i), startOffsets.get(i), bounds.startType(), sortOrder));
            endBounds.add(computeBound(keys.get(i), endOffsets.get(i), bounds.endType(), sortOrder));
        }
        for (int i = 0; i < 3; i++) {
            keyValues.add(null);
            startBounds.add(null);
            endBounds.add(null);
        }
        int partitionEnd = partitionStart + keys.size();

        PagesIndex pagesIndex = createPagesIndex(
                ImmutableList.of(type, type, type),
                createBlock(type, keyValues),
                createBlock(type, startBounds),
                createBlock(type, endBounds));
        pagesIndex.sort(pagesIndex.createPagesIndexComparator(ImmutableList.of(KEY_CHANNEL), ImmutableList.of(sortOrder)), partitionStart, partitionEnd);

        PagesHashStrategy peers = pagesIndex.createPagesHashStrategy(ImmutableList.of(KEY_CHANNEL));
        FrameInfo frame = rangeFrame(bounds, sortOrder);
        RangeFraming framing = createFraming(
                pagesIndex,
                frame,
                peers,
                frame.hasStartOffset() ? pagesIndex.createChannelComparator(KEY_CHANNEL, START_CHANNEL, sortOrder) : null,
                frame.hasEndOffset() ? pagesIndex.createChannelComparator(KEY_CHANNEL, END_CHANNEL, sortOrder) : null,
                partitionStart,
                partitionEnd);
        assertRanges(
                evaluateFraming(framing, pagesIndex, peers, partitionStart, partitionEnd),
                findExpectedRanges(type, pagesIndex, peers, bounds, sortOrder, partitionStart, partitionEnd),
                "%s %s with keys %s at %s, start offsets %s, end offsets %s".formatted(sortOrder, bounds, keys, partitionStart, startOffsets, endOffsets));
    }

    private static List<Framing.Range> findExpectedRanges(Type type, PagesIndex pagesIndex, PagesHashStrategy peers, FrameBounds bounds, SortOrder sortOrder, int partitionStart, int partitionEnd)
    {
        int lastPosition = partitionEnd - partitionStart - 1;
        List<Framing.Range> ranges = new ArrayList<>();
        int peerStart = partitionStart;
        for (int position = partitionStart; position < partitionEnd; position++) {
            if (position == findPeerEnd(pagesIndex, peers, peerStart, partitionEnd)) {
                peerStart = position;
            }
            int firstPeer = peerStart - partitionStart;
            int lastPeer = findPeerEnd(pagesIndex, peers, peerStart, partitionEnd) - partitionStart - 1;

            int start = lastPosition + 1;
            int end = -1;
            Number key = readValue(type, pagesIndex, KEY_CHANNEL, position);
            for (int candidate = 0; candidate <= lastPosition; candidate++) {
                Number candidateKey = readValue(type, pagesIndex, KEY_CHANNEL, partitionStart + candidate);
                boolean inStart = switch (bounds.startType()) {
                    case UNBOUNDED_PRECEDING -> true;
                    case CURRENT_ROW -> candidate >= firstPeer;
                    case PRECEDING, FOLLOWING -> {
                        if (key == null) {
                            yield candidate >= firstPeer;
                        }
                        if (candidateKey == null) {
                            yield !sortOrder.isNullsFirst();
                        }
                        Number bound = readValue(type, pagesIndex, START_CHANNEL, position);
                        if (isNan(bound) && !isNan(key)) {
                            // all finite and infinite keys are in the frame
                            yield !isNan(candidateKey) || compare(Double.NaN, 0.0, sortOrder) > 0;
                        }
                        yield bound == null ? bounds.startType() == PRECEDING : compare(candidateKey, bound, sortOrder) >= 0;
                    }
                    case UNBOUNDED_FOLLOWING -> throw new AssertionError();
                };
                boolean inEnd = switch (bounds.endType()) {
                    case UNBOUNDED_FOLLOWING -> true;
                    case CURRENT_ROW -> candidate <= lastPeer;
                    case PRECEDING, FOLLOWING -> {
                        if (key == null) {
                            yield candidate <= lastPeer;
                        }
                        if (candidateKey == null) {
                            yield sortOrder.isNullsFirst();
                        }
                        Number bound = readValue(type, pagesIndex, END_CHANNEL, position);
                        if (isNan(bound) && !isNan(key)) {
                            // all finite and infinite keys are in the frame
                            yield !isNan(candidateKey) || compare(Double.NaN, 0.0, sortOrder) < 0;
                        }
                        yield bound == null ? bounds.endType() == FOLLOWING : compare(candidateKey, bound, sortOrder) <= 0;
                    }
                    case UNBOUNDED_PRECEDING -> throw new AssertionError();
                };
                if (inStart && inEnd) {
                    start = min(start, candidate);
                    end = candidate;
                }
            }
            ranges.add(start > end ? Framing.Range.EMPTY : new Framing.Range(start, end));
        }
        return ranges;
    }

    private static boolean isNan(Number value)
    {
        return value instanceof Double doubleValue && doubleValue.isNaN();
    }

    private static int compare(Number left, Number right, SortOrder sortOrder)
    {
        int comparison;
        if (left instanceof Long leftLong) {
            comparison = Long.compare(leftLong, (Long) right);
        }
        else {
            double leftDouble = (Double) left;
            double rightDouble = (Double) right;
            if (Double.isNaN(leftDouble) || Double.isNaN(rightDouble)) {
                // NaN is the smallest value with NULLS FIRST, and the largest with NULLS LAST
                comparison = sortOrder.isNullsFirst()
                        ? Boolean.compare(Double.isNaN(rightDouble), Double.isNaN(leftDouble))
                        : Boolean.compare(Double.isNaN(leftDouble), Double.isNaN(rightDouble));
            }
            else if (leftDouble == rightDouble) {
                comparison = 0;
            }
            else {
                comparison = leftDouble < rightDouble ? -1 : 1;
            }
        }
        return sortOrder.isAscending() ? comparison : -comparison;
    }

    // The planner computes a null bound when it is out of range of its type
    private static Number computeBound(Number key, Number offset, FrameBoundType boundType, SortOrder sortOrder)
    {
        if (key == null || (boundType != PRECEDING && boundType != FOLLOWING)) {
            return null;
        }
        boolean subtract = sortOrder.isAscending() == (boundType == PRECEDING);
        if (key instanceof Double doubleKey) {
            return subtract ? doubleKey - (Double) offset : doubleKey + (Double) offset;
        }
        try {
            return subtract ? Math.subtractExact((Long) key, (Long) offset) : Math.addExact((Long) key, (Long) offset);
        }
        catch (ArithmeticException _) {
            return null;
        }
    }

    private static Number readValue(Type type, PagesIndex pagesIndex, int channel, int position)
    {
        if (pagesIndex.isNull(channel, position)) {
            return null;
        }
        if (type.equals(DOUBLE)) {
            return pagesIndex.getDouble(channel, position);
        }
        return pagesIndex.getLong(channel, position);
    }

    private static Block createBlock(Type type, List<Number> values)
    {
        if (type.equals(DOUBLE)) {
            return createDoublesBlock(values.stream().map(value -> value == null ? null : value.doubleValue()).toList());
        }
        return createLongsBlock(values.stream().map(value -> value == null ? null : value.longValue()).toList());
    }

    private static PagesIndex createPagesIndex(List<Type> types, Block... blocks)
    {
        PagesIndex pagesIndex = new PagesIndex.TestingFactory(false).newPagesIndex(types, blocks[0].getPositionCount());
        pagesIndex.addPage(new Page(blocks));
        return pagesIndex;
    }

    private static FrameInfo rangeFrame(FrameBounds bounds, SortOrder sortOrder)
    {
        return new FrameInfo(
                RANGE,
                bounds.startType(),
                Optional.of(START_CHANNEL),
                Optional.of(KEY_CHANNEL),
                bounds.endType(),
                Optional.of(END_CHANNEL),
                Optional.of(KEY_CHANNEL),
                Optional.of(KEY_CHANNEL),
                Optional.of(sortOrder),
                NO_OTHERS);
    }

    private static RangeFraming createFraming(
            PagesIndex pagesIndex,
            FrameInfo frame,
            PagesHashStrategy peers,
            PagesIndexComparator startComparator,
            PagesIndexComparator endComparator,
            int partitionStart,
            int partitionEnd)
    {
        // as in RegularWindowPartition
        int initialEnd = frame.getEndType() == UNBOUNDED_FOLLOWING ? partitionEnd : findPeerEnd(pagesIndex, peers, partitionStart, partitionEnd);
        return new RangeFraming(
                frame,
                partitionStart,
                partitionEnd,
                startComparator,
                endComparator,
                pagesIndex,
                peers,
                new Framing.Range(0, initialEnd - partitionStart - 1));
    }
}
