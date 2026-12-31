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
package io.trino.array;

import io.airlift.slice.Slice;
import org.junit.jupiter.api.Test;

import java.util.Arrays;

import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.airlift.slice.Slices.EMPTY_SLICE;
import static io.airlift.slice.Slices.wrappedBuffer;
import static org.assertj.core.api.Assertions.assertThat;

public class TestSliceBigArray
{
    private static final long BIG_ARRAY_INSTANCE_SIZE = instanceSize(SliceBigArray.class) + new ReferenceCountMap().sizeOf() + new ObjectBigArray<Slice>().sizeOf();
    private static final long SLICE_INSTANCE_SIZE = instanceSize(Slice.class);
    private static final int CAPACITY = 32;
    private final byte[] firstBytes = new byte[1234];
    private final byte[] secondBytes = new byte[4567];

    @Test
    public void testSameSliceRetainedSize()
    {
        SliceBigArray sliceBigArray = new SliceBigArray();
        sliceBigArray.ensureCapacity(CAPACITY);

        // same slice should be counted only once
        Slice slice = wrappedBuffer(secondBytes, 201, 1501);
        for (int i = 0; i < CAPACITY; i++) {
            sliceBigArray.set(i, slice);
            assertThat(sliceBigArray.sizeOf()).isEqualTo(BIG_ARRAY_INSTANCE_SIZE + sizeOf(secondBytes) + SLICE_INSTANCE_SIZE);
        }

        // adding a new slice will increase the size
        slice = wrappedBuffer(secondBytes, 201, 1501);
        sliceBigArray.set(3, slice);
        assertThat(sliceBigArray.sizeOf()).isEqualTo(BIG_ARRAY_INSTANCE_SIZE + sizeOf(secondBytes) + SLICE_INSTANCE_SIZE * 2);
    }

    @Test
    public void testNullSlicesRetainedSize()
    {
        SliceBigArray sliceBigArray = new SliceBigArray();
        sliceBigArray.ensureCapacity(CAPACITY);

        // add null values
        sliceBigArray.set(0, null);
        assertThat(sliceBigArray.sizeOf()).isEqualTo(BIG_ARRAY_INSTANCE_SIZE);

        // replace null with a slice
        sliceBigArray.set(0, wrappedBuffer(secondBytes, 201, 1501));
        assertThat(sliceBigArray.sizeOf()).isEqualTo(BIG_ARRAY_INSTANCE_SIZE + sizeOf(secondBytes) + SLICE_INSTANCE_SIZE);

        // add another slice
        sliceBigArray.set(1, wrappedBuffer(secondBytes, 201, 1501));
        assertThat(sliceBigArray.sizeOf()).isEqualTo(BIG_ARRAY_INSTANCE_SIZE + sizeOf(secondBytes) + SLICE_INSTANCE_SIZE * 2);

        // replace slice with null
        sliceBigArray.set(1, null);
        assertThat(sliceBigArray.sizeOf()).isEqualTo(BIG_ARRAY_INSTANCE_SIZE + sizeOf(secondBytes) + SLICE_INSTANCE_SIZE);
    }

    @Test
    public void testRetainedSize()
    {
        SliceBigArray sliceBigArray = new SliceBigArray();
        sliceBigArray.ensureCapacity(CAPACITY);

        // add two elements
        sliceBigArray.set(0, wrappedBuffer(firstBytes, 0, 100));
        sliceBigArray.set(1, wrappedBuffer(secondBytes, 0, 100));
        assertThat(sliceBigArray.sizeOf()).isEqualTo(BIG_ARRAY_INSTANCE_SIZE + sizeOf(firstBytes) + sizeOf(secondBytes) + SLICE_INSTANCE_SIZE * 2);

        // add two more
        sliceBigArray.set(2, wrappedBuffer(firstBytes, 100, 200));
        sliceBigArray.set(3, wrappedBuffer(secondBytes, 20, 150));
        assertThat(sliceBigArray.sizeOf()).isEqualTo(BIG_ARRAY_INSTANCE_SIZE + sizeOf(firstBytes) + sizeOf(secondBytes) + SLICE_INSTANCE_SIZE * 4);

        // replace with different slices but the same base
        sliceBigArray.set(2, wrappedBuffer(firstBytes, 11, 1200));
        sliceBigArray.set(3, wrappedBuffer(secondBytes, 201, 1501));
        assertThat(sliceBigArray.sizeOf()).isEqualTo(BIG_ARRAY_INSTANCE_SIZE + sizeOf(firstBytes) + sizeOf(secondBytes) + SLICE_INSTANCE_SIZE * 4);

        // replace with a different slice with a different base
        sliceBigArray.set(0, wrappedBuffer(secondBytes, 11, 1200));
        sliceBigArray.set(2, wrappedBuffer(secondBytes, 201, 1501));
        assertThat(sliceBigArray.sizeOf()).isEqualTo(BIG_ARRAY_INSTANCE_SIZE + sizeOf(secondBytes) + SLICE_INSTANCE_SIZE * 4);
    }

    @Test
    public void testCopiesSlicesOfMostlyUnusedArrays()
    {
        SliceBigArray sliceBigArray = new SliceBigArray();
        sliceBigArray.ensureCapacity(768);

        // the first 512 elements use all of a shared array, like the values of a dictionary
        byte[] sharedBytes = new byte[512 * 1024];
        for (int index = 0; index < 512; index++) {
            sliceBigArray.set(index, wrappedBuffer(sharedBytes, index * 1024, 1024));
        }

        // the rest keep 10 bytes of a 64 KB array each, like values picked from large input pages
        byte[][] sparseBytes = new byte[256][64 * 1024];
        for (int index = 0; index < sparseBytes.length; index++) {
            Arrays.fill(sparseBytes[index], (byte) index);
            sliceBigArray.set(512 + index, wrappedBuffer(sparseBytes[index], 100, 10));
        }

        assertThat(sliceBigArray.requiredCompactionMemory()).isPositive();
        sliceBigArray.compact();
        for (int index = 0; index < 512; index++) {
            assertThat(sliceBigArray.get(index).byteArray()).isSameAs(sharedBytes);
        }
        long referencedSparseArrays = 0;
        for (int index = 0; index < sparseBytes.length; index++) {
            Slice value = sliceBigArray.get(512 + index);
            assertThat(value).isEqualTo(wrappedBuffer(sparseBytes[index], 100, 10));
            if (value.byteArray() == sparseBytes[index]) {
                referencedSparseArrays++;
            }
        }
        // The last input and any arrays that collide in the index stay in place.
        assertThat(referencedSparseArrays).isLessThan(sparseBytes.length / 2);
        assertThat(sliceBigArray.sizeOf()).isLessThan(sizeOf(sharedBytes) + sizeOf(sparseBytes[0]) * sparseBytes.length / 2);
    }

    @Test
    public void testSharedAndMixedBackings()
    {
        SliceBigArray array = new SliceBigArray();
        byte[] shared = new byte[3 * 1024 * 1024];
        Slice repeated = wrappedBuffer(shared, 1, 2);
        array.set(0, repeated);
        array.set(1, repeated);
        byte[] mixed = new byte[1024];
        array.set(2, wrappedBuffer(mixed));
        array.set(3, wrappedBuffer(mixed, 5, 10));
        byte[] last = new byte[2 * 1024 * 1024];
        array.set(4, wrappedBuffer(last, 0, 1));
        assertThat(array.requiredCompactionMemory()).isPositive();
        long size = array.sizeOf();
        array.compact();
        assertThat(array.sizeOf()).isEqualTo(size);
        assertThat(array.get(0)).isSameAs(repeated);
        assertThat(array.get(1)).isSameAs(repeated);
        assertThat(array.get(2).byteArray()).isSameAs(mixed);
        assertThat(array.get(3).byteArray()).isSameAs(mixed);
        assertThat(array.get(4).byteArray()).isSameAs(last);
    }

    @Test
    public void testCompactionAcrossBatches()
    {
        SliceBigArray array = new SliceBigArray();
        Slice[] expected = new Slice[60];
        for (int round = 0; round < 3; round++) {
            // Each pair shares a backing. The surviving values exceed one batch.
            for (int i = 0; i < expected.length; i += 2) {
                byte[] input = new byte[1024 * 1024];
                Arrays.fill(input, (byte) (round + i));
                expected[i] = wrappedBuffer(input, 100, 128 * 1024);
                expected[i + 1] = wrappedBuffer(input, 256 * 1024, 128 * 1024);
                array.set(i, expected[i]);
                array.set(i + 1, expected[i + 1]);
            }
            long before = array.sizeOf();
            assertThat(array.requiredCompactionMemory()).isBetween(4L << 20, 5L << 20);
            array.compact();
            assertThat(array.sizeOf()).isLessThan(before);
            assertThat(array.requiredCompactionMemory()).isPositive();

            // Change winners behind the saved positions before resuming.
            for (int i = 0; i < expected.length; i += 4) {
                expected[i] = null;
                expected[i + 1] = wrappedBuffer(new byte[] {(byte) i});
                array.set(i, expected[i]);
                array.set(i + 1, expected[i + 1]);
            }
            for (int batch = 0; batch < 3 && array.requiredCompactionMemory() > 0; batch++) {
                long size = array.sizeOf();
                array.compact();
                assertThat(array.sizeOf()).isLessThanOrEqualTo(size);
            }
            assertThat(array.requiredCompactionMemory()).isZero();
            assertThat(array.sizeOf()).isLessThan(before / 2);
            for (int i = 0; i < expected.length; i++) {
                assertThat(array.get(i)).isEqualTo(expected[i]);
                if (i % 4 == 2) {
                    assertThat(array.get(i).byteArray()).isSameAs(array.get(i + 1).byteArray());
                }
            }
        }
    }

    @Test
    public void testClearingCompactedSlicesRestoresEmptySize()
    {
        SliceBigArray array = new SliceBigArray();
        byte[] input = new byte[5 * 1024 * 1024];
        Arrays.fill(input, 10, 20, (byte) 1);
        Arrays.fill(input, 30, 50, (byte) 2);
        Slice first = wrappedBuffer(input, 10, 10);
        Slice second = wrappedBuffer(input, 30, 20);
        array.set(0, first);
        array.set(1, second);
        // Clear the latest-backing pin so input is eligible for compaction.
        array.set(2, null);

        assertThat(array.requiredCompactionMemory()).isPositive();
        array.compact();
        assertThat(array.requiredCompactionMemory()).isZero();
        assertThat(array.get(0)).isEqualTo(first);
        assertThat(array.get(1)).isEqualTo(second);
        assertThat(array.get(0).byteArray())
                .isNotSameAs(input)
                .isSameAs(array.get(1).byteArray())
                .hasSize(30);

        array.set(0, null);
        array.set(1, null);
        assertThat(array.sizeOf()).isEqualTo(BIG_ARRAY_INSTANCE_SIZE);
    }

    @Test
    public void testSkipsReplacedPositionWithExactOrEmptySliceBetweenBatches()
    {
        SliceBigArray array = new SliceBigArray();
        // Size the index to 65,536 buckets so hash collisions among 60 backings are negligible.
        array.ensureCapacity((1 << 16) - 1);
        int buckets = 60;
        byte[][] originals = new byte[buckets][];
        Slice[] expectedSecond = new Slice[buckets];
        for (int bucket = 0; bucket < buckets; bucket++) {
            byte[] input = new byte[1024 * 1024];
            Arrays.fill(input, (byte) bucket);
            originals[bucket] = input;
            array.set(bucket * 2L, wrappedBuffer(input, 100, 64 * 1024));
            expectedSecond[bucket] = wrappedBuffer(input, 128 * 1024, 64 * 1024);
            array.set(bucket * 2L + 1, expectedSecond[bucket]);
        }

        assertThat(array.requiredCompactionMemory()).isBetween(4L << 20, 5L << 20);
        array.compact();
        assertThat(array.requiredCompactionMemory()).isPositive();

        // Replace one slot in each deferred bucket with an exact or empty slice.
        int deferred = 0;
        for (int bucket = 0; bucket < buckets; bucket++) {
            if (array.get(bucket * 2L).byteArray() == originals[bucket]) {
                deferred++;
                if (deferred % 2 == 0) {
                    array.set(bucket * 2L, EMPTY_SLICE);
                }
                else {
                    array.set(bucket * 2L, wrappedBuffer(new byte[] {(byte) bucket}));
                }
            }
        }
        assertThat(deferred).isGreaterThan(10);

        // Clear the latest-backing pin so all deferred buckets are eligible.
        array.set(buckets * 2L, null);
        while (array.requiredCompactionMemory() > 0) {
            array.compact();
        }

        int remainingOriginals = 0;
        for (int bucket = 0; bucket < buckets; bucket++) {
            Slice second = array.get(bucket * 2L + 1);
            assertThat(second).isEqualTo(expectedSecond[bucket]);
            if (second.byteArray() == originals[bucket]) {
                remainingOriginals++;
            }
        }
        assertThat(remainingOriginals).isLessThan(deferred / 2);
    }

    @Test
    public void testCompactsBackingsSplitAcrossWindows()
    {
        SliceBigArray array = new SliceBigArray();
        array.ensureCapacity(1_500_000);
        byte[][] backings = new byte[16][8 * 1024 * 1024];
        for (int index = 0; index < backings.length; index++) {
            array.set(index, wrappedBuffer(backings[index], 0, 100));
            array.set(1_400_000 + index, wrappedBuffer(backings[index], 100, 100));
        }
        // Clear the latest-backing pin so all 16 backings are eligible.
        array.set(1_499_999, wrappedBuffer(new byte[10]));
        while (array.requiredCompactionMemory() > 0) {
            array.compact();
        }

        int moved = 0;
        for (int index = 0; index < backings.length; index++) {
            byte[] first = array.get(index).byteArray();
            byte[] second = array.get(1_400_000 + index).byteArray();
            assertThat(first).isSameAs(second);
            if (first != backings[index]) {
                moved++;
            }
        }
        assertThat(moved).isGreaterThanOrEqualTo(14);
    }

    @Test
    public void testSkipsBackingReferencedPastWindowCapacity()
    {
        SliceBigArray array = new SliceBigArray();
        array.ensureCapacity(1_500_000);
        // Place 128 small 2-reference victims split across the overflow point so with >99.999996%
        // probability (1 - (7/8)^128) at least one lands in shared's overflowed window and gets
        // partially indexed; referenceCount must reject it rather than splitting the pair.
        int victimCount = 128;
        byte[][] victims = new byte[victimCount][64 * 1024];
        for (int index = 0; index < victimCount; index++) {
            victims[index][0] = (byte) index;
            victims[index][10] = (byte) (index + 1);
            array.set(index, wrappedBuffer(victims[index], 0, 10));
        }
        byte[] shared = new byte[8 * 1024 * 1024];
        for (int index = 0; index < 300_000; index++) {
            array.set((long) victimCount + index, wrappedBuffer(shared, index % 1000, 10));
        }
        for (int index = 0; index < victimCount; index++) {
            array.set(1_400_000L + index, wrappedBuffer(victims[index], 10, 10));
        }
        // Trigger backings sit in disjoint slots past the suffix victims.
        byte[][] backings = new byte[16][8 * 1024 * 1024];
        for (int index = 0; index < backings.length; index++) {
            array.set(1_400_200L + index, wrappedBuffer(backings[index], 0, 100));
        }
        // Clear the latest-backing pin so the pass runs across all windows.
        array.set(1_499_999, wrappedBuffer(new byte[10]));
        while (array.requiredCompactionMemory() > 0) {
            array.compact();
        }

        for (int index = 0; index < 300_000; index++) {
            assertThat(array.get((long) victimCount + index).byteArray()).isSameAs(shared);
        }
        for (int index = 0; index < victimCount; index++) {
            Slice first = array.get(index);
            Slice second = array.get(1_400_000L + index);
            assertThat(first.byteArray()).isSameAs(second.byteArray());
            assertThat(first.getByte(0)).isEqualTo((byte) index);
            assertThat(second.getByte(0)).isEqualTo((byte) (index + 1));
        }
    }

    @Test
    public void testLargePassUsesEightHashWindows()
    {
        SliceBigArray array = new SliceBigArray();
        array.ensureCapacity(2_097_152);
        for (int index = 0; index < 18; index++) {
            array.set(index, wrappedBuffer(new byte[8 * 1024 * 1024], 0, 100));
        }
        array.set(2_097_151, wrappedBuffer(new byte[10]));

        assertThat(array.requiredCompactionMemory()).isPositive().isLessThan(9 * 1024 * 1024);
        int batches = 0;
        while (array.requiredCompactionMemory() > 0) {
            array.compact();
            batches++;
        }
        assertThat(batches).isEqualTo(8);

        // Verify hash-window bucket table scales with capacity, matches static estimate, and
        // reaches beyond 65,536 buckets in one window (catching window/bucket hash-bit overlap).
        long eightMillion = 8_388_608L;
        CompactableBigArray.BucketIndex index = new CompactableBigArray.BucketIndex(eightMillion, 0, 8, 1);
        assertThat(index.sizeOf()).isEqualTo(CompactableBigArray.BucketIndex.sizeOf(eightMillion));
        // 1,398,102 entries (~16 MiB) + 524,288 buckets (2 MiB) = ~18 MiB (vs ~16.25 MiB with fixed 65,536 buckets).
        assertThat(index.sizeOf()).isBetween(17L << 20, 19L << 20);
        for (int position = 0; position < 1_048_576; position++) {
            index.add(position, new Object());
        }
        int occupiedBuckets = 0;
        while (index.hasNextBucket()) {
            occupiedBuckets++;
            index.advanceBucket();
        }
        assertThat(occupiedBuckets).isGreaterThan(65_536);
    }

    @Test
    public void testCompactsBackingHoldingMostTrackedSlices()
    {
        SliceBigArray array = new SliceBigArray();
        array.ensureCapacity(1024);
        byte[] backing = new byte[8 * 1024 * 1024];
        for (int index = 0; index < 100; index++) {
            array.set(index, wrappedBuffer(backing, index * 10, 10));
        }
        // Clear the latest-backing pin so the dominant backing is eligible.
        array.set(100, wrappedBuffer(new byte[10]));
        assertThat(array.requiredCompactionMemory()).isPositive();
        while (array.requiredCompactionMemory() > 0) {
            array.compact();
        }

        assertThat(array.get(0).byteArray()).isNotSameAs(backing);
        assertThat(array.sizeOf()).isLessThan(1024 * 1024);
    }

    @Test
    public void testWaitsForMinimumGrowthBetweenPasses()
    {
        SliceBigArray array = new SliceBigArray();
        array.ensureCapacity(1024);
        setSparseValues(array, 0, 100);
        while (array.requiredCompactionMemory() > 0) {
            array.compact();
        }

        setSparseValues(array, 100, 50);
        assertThat(array.requiredCompactionMemory()).isZero();
        setSparseValues(array, 150, 30);
        assertThat(array.requiredCompactionMemory()).isPositive();
    }

    @Test
    public void testWaitsForGrowthPerPosition()
    {
        SliceBigArray array = new SliceBigArray();
        array.ensureCapacity(1 << 17);
        setSparseValues(array, 0, 100);
        assertThat(array.requiredCompactionMemory()).isZero();
        setSparseValues(array, 100, 40);
        assertThat(array.requiredCompactionMemory()).isPositive();
    }

    @Test
    public void testCountsGrowthFromLowestSizeSincePass()
    {
        SliceBigArray array = new SliceBigArray();
        array.ensureCapacity(1024);
        for (int index = 0; index < 60; index++) {
            array.set(index, wrappedBuffer(new byte[64 * 1024]));
        }
        setSparseValues(array, 60, 100);
        while (array.requiredCompactionMemory() > 0) {
            array.compact();
        }

        for (int index = 0; index < 60; index++) {
            array.set(index, null);
        }
        setSparseValues(array, 160, 70);
        assertThat(array.requiredCompactionMemory()).isPositive();
    }

    @Test
    public void testWaitsForTwiceTheCopySize()
    {
        SliceBigArray array = new SliceBigArray();
        array.ensureCapacity(1024);
        for (int index = 0; index < 100; index++) {
            array.set(index, wrappedBuffer(new byte[150 * 1024], 0, 100 * 1024));
        }
        assertThat(array.requiredCompactionMemory()).isZero();
        setSparseValues(array, 100, 100);
        assertThat(array.requiredCompactionMemory()).isPositive();
    }

    @Test
    public void testLeavesBackingsUnderTwiceTheCopySize()
    {
        SliceBigArray array = new SliceBigArray();
        array.ensureCapacity(1024);
        byte[][] halfUsed = new byte[100][64 * 1024];
        for (int index = 0; index < halfUsed.length; index++) {
            array.set(index, wrappedBuffer(halfUsed[index], 0, 40 * 1024));
        }
        setSparseValues(array, 100, 100);
        while (array.requiredCompactionMemory() > 0) {
            array.compact();
        }

        for (int index = 0; index < halfUsed.length; index++) {
            assertThat(array.get(index).byteArray()).isSameAs(halfUsed[index]);
        }
    }

    @Test
    public void testClearingOneSliceKeepsSharedCompactedCopy()
    {
        SliceBigArray array = new SliceBigArray();
        array.ensureCapacity(1024);
        for (int index = 0; index < 100; index++) {
            byte[] bytes = new byte[64 * 1024];
            array.set(2L * index, wrappedBuffer(bytes, 0, 10));
            array.set(2L * index + 1, wrappedBuffer(bytes, 10, 10));
        }
        while (array.requiredCompactionMemory() > 0) {
            array.compact();
        }

        long size = array.sizeOf();
        for (int index = 0; index < 100; index++) {
            array.set(2L * index, null);
        }
        assertThat(array.sizeOf()).isEqualTo(size - 100 * SLICE_INSTANCE_SIZE);
    }

    private static void setSparseValues(SliceBigArray array, int start, int count)
    {
        for (int index = start; index < start + count; index++) {
            array.set(index, wrappedBuffer(new byte[64 * 1024], 100, 10));
        }
    }
}
