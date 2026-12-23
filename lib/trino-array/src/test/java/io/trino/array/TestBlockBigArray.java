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
import io.airlift.slice.Slices;
import io.trino.spi.block.BitArrayBlock;
import io.trino.spi.block.Block;
import io.trino.spi.block.ByteArrayBlock;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.Fixed12Block;
import io.trino.spi.block.Int128ArrayBlock;
import io.trino.spi.block.IntArrayBlock;
import io.trino.spi.block.IntArrayBlockBuilder;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ShortArrayBlock;
import io.trino.spi.block.VariableWidthBlock;
import org.junit.jupiter.api.Test;

import java.util.Optional;

import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.Slices.EMPTY_SLICE;
import static org.assertj.core.api.Assertions.assertThat;

public class TestBlockBigArray
{
    @Test
    public void testRetainedSizeWithOverlappingBlocks()
    {
        int entries = 123;
        IntArrayBlockBuilder blockBuilder = new IntArrayBlockBuilder(null, entries);
        for (int i = 0; i < entries; i++) {
            blockBuilder.writeInt(i);
        }
        Block block = blockBuilder.build();

        // Verify we do not over count
        int arraySize = 456;
        int blocks = 7890;
        BlockBigArray blockBigArray = new BlockBigArray();
        blockBigArray.ensureCapacity(arraySize);
        for (int i = 0; i < blocks; i++) {
            blockBigArray.set(i % arraySize, block.getRegion(0, entries));
        }

        ReferenceCountMap referenceCountMap = new ReferenceCountMap();
        referenceCountMap.incrementAndGet(block);
        long expectedSize = instanceSize(BlockBigArray.class)
                + referenceCountMap.sizeOf()
                + new ObjectBigArray<>().sizeOf()
                + block.getRetainedSizeInBytes() + (arraySize - 1L) * instanceSize(block.getClass());
        assertThat(blockBigArray.sizeOf()).isEqualTo(expectedSize);
    }

    @Test
    public void testCompactsRegionsTogether()
    {
        BlockBigArray array = new BlockBigArray();
        long emptySize = array.sizeOf();
        Slice input = Slices.allocate(5 * 1024 * 1024);
        input.setBytes(0, Slices.utf8Slice("unusedabcde"));
        VariableWidthBlock block = new VariableWidthBlock(5, input, new int[] {0, 6, 7, 7, 9, 11}, Optional.of(new long[] {0b11011}));
        array.set(0, block.getRegion(1, 3));
        array.set(1, block.getRegion(4, 1));
        array.set(2, block.getRegion(1, 0));
        // Clear the latest-backing pin so block is eligible for compaction.
        array.set(3, null);

        assertThat(array.requiredCompactionMemory()).isBetween(1L, 12L * 1024);
        array.compact();
        assertThat(array.requiredCompactionMemory()).isZero();
        VariableWidthBlock left = (VariableWidthBlock) array.get(0);
        VariableWidthBlock right = (VariableWidthBlock) array.get(1);
        assertThat(left.getRawSlice()).isNotSameAs(input).isSameAs(right.getRawSlice());
        assertThat(left.getRawOffsets()).isSameAs(right.getRawOffsets());
        assertThat(left.getSlice(0).toStringUtf8()).isEqualTo("a");
        assertThat(left.isNull(1)).isTrue();
        assertThat(left.getSlice(2).toStringUtf8()).isEqualTo("bc");
        assertThat(right.getSlice(0).toStringUtf8()).isEqualTo("de");
        assertThat(array.get(2).getPositionCount()).isZero();
        assertThat(array.sizeOf()).isLessThan(emptySize + 1024);
        array.set(0, null);
        array.set(1, null);
        array.set(2, null);
        assertThat(array.sizeOf()).isEqualTo(emptySize);
    }

    @Test
    public void testFixedWidthRegions()
    {
        int bytes = 5 * 1024 * 1024;
        Optional<long[]> valid = Optional.of(new long[] {0b1010});
        long[] longs = new long[bytes / Long.BYTES];
        longs[0] = 0b1010;
        longs[1] = 42;
        longs[2] = 123;
        longs[3] = 456;
        assertThat(((BitArrayBlock) compactRegion(new BitArrayBlock(4, valid, longs))).getBoolean(0)).isTrue();
        assertThat(((LongArrayBlock) compactRegion(new LongArrayBlock(4, valid, longs))).getLong(0)).isEqualTo(42);
        Int128ArrayBlock wide = (Int128ArrayBlock) compactRegion(new Int128ArrayBlock(4, valid, longs));
        assertThat(wide.getInt128High(0)).isEqualTo(123);
        assertThat(wide.getInt128Low(0)).isEqualTo(456);

        int[] ints = new int[bytes / Integer.BYTES];
        ints[1] = 7;
        ints[3] = 8;
        assertThat(((IntArrayBlock) compactRegion(new IntArrayBlock(4, valid, ints))).getInt(0)).isEqualTo(7);
        assertThat(((Fixed12Block) compactRegion(new Fixed12Block(4, valid, ints))).getInt(0, 0)).isEqualTo(8);

        short[] shorts = new short[bytes / Short.BYTES];
        shorts[1] = 9;
        assertThat(((ShortArrayBlock) compactRegion(new ShortArrayBlock(4, valid, shorts))).getShort(0)).isEqualTo((short) 9);
        byte[] data = new byte[bytes];
        data[1] = 10;
        assertThat(((ByteArrayBlock) compactRegion(new ByteArrayBlock(4, valid, data))).getByte(0)).isEqualTo((byte) 10);
    }

    private static Block compactRegion(Block block)
    {
        BlockBigArray array = new BlockBigArray();
        array.set(0, block.getRegion(1, 3));
        // Clear the latest-backing pin so block is eligible for compaction.
        array.set(1, null);
        array.compact();
        Block result = array.get(0);
        assertThat(result.getRetainedSizeInBytes()).isLessThan(1024);
        assertThat(result.getPositionCount()).isEqualTo(3);
        assertThat(result.isNull(0)).isFalse();
        assertThat(result.isNull(1)).isTrue();
        assertThat(result.isNull(2)).isFalse();
        return result;
    }

    @Test
    public void testLeavesDenseSharedAndEncodedBlocksAlone()
    {
        BlockBigArray array = new BlockBigArray();
        LongArrayBlock dense = new LongArrayBlock(1 << 17, Optional.empty(), new long[1 << 17]);
        array.set(0, dense);
        array.set(1, dense);
        Block dictionary = DictionaryBlock.create(3, dense, new int[] {1, 3, 1});
        Block repeated = RunLengthEncodedBlock.create(dense.getRegion(0, 1), 100);
        array.set(2, dictionary);
        array.set(3, repeated);
        assertThat(array.requiredCompactionMemory()).isZero();

        // The two views share values, but have different validity bitmaps.
        long[] data = new long[1 << 20];
        LongArrayBlock left = new LongArrayBlock(1, Optional.empty(), data);
        LongArrayBlock right = new LongArrayBlock(1, Optional.of(new long[] {0}), data);
        array.set(4, left);
        array.set(5, right);
        LongArrayBlock latest = new LongArrayBlock(1, Optional.empty(), new long[1 << 19]);
        array.set(6, latest);
        long before = array.sizeOf();
        assertThat(array.requiredCompactionMemory()).isPositive();
        array.compact();
        assertThat(array.sizeOf()).isEqualTo(before);
        assertThat(array.requiredCompactionMemory()).isZero();
        assertThat(array.get(0)).isSameAs(dense);
        assertThat(array.get(1)).isSameAs(dense);
        assertThat(array.get(2)).isSameAs(dictionary);
        assertThat(array.get(3)).isSameAs(repeated);
        assertThat(array.get(4)).isSameAs(left);
        assertThat(array.get(5)).isSameAs(right);
        assertThat(array.get(6)).isSameAs(latest);
    }

    @Test
    public void testReplacementsBetweenBatches()
    {
        BlockBigArray array = new BlockBigArray();
        for (int round = 0; round < 3; round++) {
            for (int group = 0; group < 60; group++) {
                long[] data = new long[1 << 17];
                data[5] = round + group;
                array.set(group, new LongArrayBlock(data.length, Optional.empty(), data).getRegion(5, 8192));
            }
            long before = array.sizeOf();
            assertThat(array.requiredCompactionMemory()).isBetween(4L << 20, 5L << 20);
            array.compact();
            assertThat(array.sizeOf()).isLessThan(before);
            assertThat(array.requiredCompactionMemory()).isPositive();
            for (int group = 0; group < 60; group += 4) {
                array.set(group, null);
                array.set(group + 1, new LongArrayBlock(1, Optional.empty(), new long[] {-1}));
            }
            array.compact();
            assertThat(array.requiredCompactionMemory()).isZero();
            assertThat(array.sizeOf()).isLessThan(before / 2);
            for (int group = 0; group < 60; group++) {
                if (group % 4 == 0) {
                    assertThat(array.get(group)).isNull();
                }
                else {
                    assertThat(((LongArrayBlock) array.get(group)).getLong(0)).isEqualTo(group % 4 == 1 ? -1 : round + group);
                }
            }
        }
    }

    @Test
    public void testSkipsReplacedPositionsInBucketBetweenBatches()
    {
        BlockBigArray array = new BlockBigArray();
        // Size the index to 65,536 buckets so hash collisions among 60 backings are negligible.
        array.ensureCapacity((1 << 16) - 1);
        int buckets = 60;
        long[][] originals = new long[buckets][];
        for (int bucket = 0; bucket < buckets; bucket++) {
            long[] data = new long[1 << 17];
            data[5] = bucket * 2L;
            data[4101] = bucket * 2L + 1;
            originals[bucket] = data;
            LongArrayBlock block = new LongArrayBlock(data.length, Optional.empty(), data);
            array.set(bucket * 2L, block.getRegion(5, 4096));
            array.set(bucket * 2L + 1, block.getRegion(4101, 4096));
        }

        // First batch compacts part of the buckets and pauses with a saved index.
        assertThat(array.requiredCompactionMemory()).isBetween(4L << 20, 5L << 20);
        array.compact();
        assertThat(array.requiredCompactionMemory()).isPositive();

        // Replace one of the two positions in every bucket that was not yet compacted.
        int deferred = 0;
        for (int bucket = 0; bucket < buckets; bucket++) {
            LongArrayBlock first = (LongArrayBlock) array.get(bucket * 2L);
            if (first.getRawValues() == originals[bucket]) {
                deferred++;
                if (deferred % 2 == 0) {
                    array.set(bucket * 2L, null);
                }
                else {
                    array.set(bucket * 2L, new LongArrayBlock(1, Optional.empty(), new long[] {-1}));
                }
            }
        }
        assertThat(deferred).isGreaterThan(10);

        // Leave a fresh small value as the latest backing so all deferred buckets are eligible.
        array.set(buckets * 2L, new LongArrayBlock(1, Optional.empty(), new long[] {-2}));
        array.compact();
        assertThat(array.requiredCompactionMemory()).isZero();

        int remainingOriginals = 0;
        for (int bucket = 0; bucket < buckets; bucket++) {
            LongArrayBlock second = (LongArrayBlock) array.get(bucket * 2L + 1);
            assertThat(second.getLong(0)).isEqualTo(bucket * 2L + 1);
            if (second.getRawValues() == originals[bucket]) {
                remainingOriginals++;
            }
        }
        // Only rare hash collisions in the 65,536-bucket index can remain uncompacted.
        assertThat(remainingOriginals).isLessThan(deferred / 2);
    }

    @Test
    public void testWaitsForFourTimesSharedWaste()
    {
        BlockBigArray array = new BlockBigArray();
        int blocks = 16;
        int regionsPerBlock = 5;
        for (int blockIndex = 0; blockIndex < blocks; blockIndex++) {
            long[] data = new long[1 << 17];
            LongArrayBlock block = new LongArrayBlock(data.length, Optional.empty(), data);
            for (int region = 0; region < regionsPerBlock; region++) {
                array.set((long) blockIndex * regionsPerBlock + region, block.getRegion(region * 7000, 7000));
            }
        }
        // 16 MiB shared for ~4.8 MiB of compact copies (~3.3x) stays below the 4x bucket threshold.
        assertThat(array.requiredCompactionMemory()).isZero();

        // Removing two regions per block raises the ratio above 4x while keeping all 16 MiB live.
        for (int blockIndex = 0; blockIndex < blocks; blockIndex++) {
            array.set((long) blockIndex * regionsPerBlock, null);
            array.set((long) blockIndex * regionsPerBlock + 1, null);
        }
        long before = array.sizeOf();
        assertThat(array.requiredCompactionMemory()).isPositive();
        array.compact();
        assertThat(array.sizeOf()).isLessThan(before / 2);
    }

    @Test
    public void testVariableWidthCompactionUsesExactDataBytes()
    {
        BlockBigArray array = new BlockBigArray();
        int elements = 40;
        Slice input = Slices.allocate(5 * 1024 * 1024);
        int[] offsets = new int[elements + 1];
        for (int i = 0; i < elements; i++) {
            offsets[i + 1] = (i + 1) * 10;
        }
        VariableWidthBlock block = new VariableWidthBlock(elements, input, offsets, Optional.empty());
        // Four 10-element regions hold 400 raw bytes, while getSizeInBytes() sums to 600.
        for (int group = 0; group < 4; group++) {
            array.set(group, block.getRegion(group * 10, 10));
        }
        // Clear the latest-backing pin so block is eligible for compaction.
        array.set(4, null);

        assertThat(array.requiredCompactionMemory()).isPositive();
        array.compact();

        VariableWidthBlock compacted = (VariableWidthBlock) array.get(0);
        assertThat(compacted.getRawSlice().byteArray().length).isEqualTo(400);
    }

    @Test
    public void testBucketCollisionsClearAcrossPasses()
    {
        BlockBigArray array = new BlockBigArray();
        int count = 200;
        long[][] originals = new long[count][];
        for (int i = 0; i < count; i++) {
            long[] data = new long[16 * 1024];
            data[0] = i;
            originals[i] = data;
            array.set(i, new LongArrayBlock(data.length, Optional.empty(), data).getRegion(0, 1));
        }

        for (int round = 0; round < 4; round++) {
            if (round > 0) {
                long[] trigger = new long[640 * 1024];
                array.set(count + round, new LongArrayBlock(trigger.length, Optional.empty(), trigger).getRegion(0, 1));
            }
            // Clear the latest-backing pin so all 200 backings are eligible on each pass.
            array.set(count + 10, null);
            assertThat(array.requiredCompactionMemory()).isPositive();
            while (array.requiredCompactionMemory() > 0) {
                array.compact();
            }
        }

        int remaining = 0;
        for (int i = 0; i < count; i++) {
            LongArrayBlock value = (LongArrayBlock) array.get(i);
            assertThat(value.getLong(0)).isEqualTo(i);
            if (value.getRawValues() == originals[i]) {
                remaining++;
            }
        }
        // Without varying the bucket hash across passes, ~35 of 200 backings stay permanently collided in 1,024 buckets.
        assertThat(remaining).isLessThanOrEqualTo(5);
    }

    @Test
    public void testLargeEncodedBlocksWithDenseFlatBlockDoNotTriggerCompaction()
    {
        BlockBigArray array = new BlockBigArray();
        for (int group = 0; group < 8; group++) {
            LongArrayBlock dictionary = new LongArrayBlock(1 << 17, Optional.empty(), new long[1 << 17]);
            array.set(group, DictionaryBlock.create(4, dictionary, new int[] {0, 1, 2, 3}));
        }
        // Adding a dense flat block alongside large dictionaries must not trigger a scan.
        LongArrayBlock dense = new LongArrayBlock(1024, Optional.empty(), new long[1024]);
        array.set(8, dense);
        assertThat(array.requiredCompactionMemory()).isZero();
    }

    @Test
    public void testVariableWidthNullWithNonZeroOffsetSpanPreservesSizeAccounting()
    {
        BlockBigArray array = new BlockBigArray();
        long emptySize = array.sizeOf();
        Slice input = Slices.allocate(5 * 1024 * 1024);
        // Position 0 is null, but its offsets span 100 bytes in the backing slice.
        VariableWidthBlock block = new VariableWidthBlock(2, input, new int[] {0, 100, 103}, Optional.of(new long[] {0b10}));
        array.set(0, block.getRegion(0, 1));
        // Clear the latest-backing pin so block is eligible for compaction.
        array.set(1, null);

        assertThat(array.requiredCompactionMemory()).isPositive();
        array.compact();
        assertThat(array.get(0).isNull(0)).isTrue();
        assertThat(array.sizeOf()).isLessThan(emptySize + 1024);

        array.set(0, null);
        assertThat(array.sizeOf()).isEqualTo(emptySize);
        assertThat(array.sizeOfCopies).isZero();
        assertThat(array.requiredCompactionMemory()).isZero();
    }

    @Test
    public void testEmptyVariableWidthRegionsCompactCleanly()
    {
        BlockBigArray array = new BlockBigArray();
        long emptySize = array.sizeOf();
        // Pre-populate EMPTY_SLICE in trackedObjects so packed empty blocks share it.
        VariableWidthBlock alreadyEmpty = new VariableWidthBlock(1, EMPTY_SLICE, new int[] {0, 0}, Optional.empty());
        array.set(0, alreadyEmpty);

        Slice input = Slices.allocate(5 * 1024 * 1024);
        VariableWidthBlock block = new VariableWidthBlock(2, input, new int[] {0, 0, 0}, Optional.empty());
        array.set(1, block.getRegion(0, 1));
        array.set(2, block.getRegion(1, 0));
        // Clear the latest-backing pin so block is eligible for compaction.
        array.set(3, null);

        assertThat(array.requiredCompactionMemory()).isPositive();
        array.compact();
        assertThat(array.requiredCompactionMemory()).isZero();
        assertThat(((VariableWidthBlock) array.get(1)).getSlice(0).length()).isZero();
        assertThat(array.get(2).getPositionCount()).isZero();
        assertThat(array.sizeOf()).isLessThan(emptySize + 1024);

        array.set(0, null);
        array.set(1, null);
        array.set(2, null);
        assertThat(array.sizeOf()).isEqualTo(emptySize);
    }

    @Test
    public void testLeavesBlocksUnderFourTimesTheCopySize()
    {
        BlockBigArray array = new BlockBigArray();
        Block[] thirdUsed = new Block[16];
        for (int index = 0; index < thirdUsed.length; index++) {
            long[] data = new long[1 << 17];
            thirdUsed[index] = new LongArrayBlock(data.length, Optional.empty(), data).getRegion(0, 40_000);
            array.set(index, thirdUsed[index]);
        }
        for (int index = 16; index < 32; index++) {
            long[] data = new long[1 << 17];
            array.set(index, new LongArrayBlock(data.length, Optional.empty(), data).getRegion(0, 100));
        }
        assertThat(array.requiredCompactionMemory()).isPositive();
        while (array.requiredCompactionMemory() > 0) {
            array.compact();
        }

        for (int index = 0; index < thirdUsed.length; index++) {
            assertThat(array.get(index)).isSameAs(thirdUsed[index]);
        }
    }

    @Test
    public void testCompactsBackingsSplitAcrossWindows()
    {
        BlockBigArray array = new BlockBigArray();
        array.ensureCapacity(1_500_000);
        long[][] originals = new long[16][];
        for (int index = 0; index < originals.length; index++) {
            long[] data = new long[1 << 20];
            data[0] = index * 2L;
            data[10] = index * 2L + 1;
            originals[index] = data;
            LongArrayBlock block = new LongArrayBlock(data.length, Optional.empty(), data);
            array.set(index, block.getRegion(0, 10));
            array.set(1_400_000 + index, block.getRegion(10, 10));
        }
        // Clear the latest-backing pin so all 16 backings are eligible.
        array.set(1_499_999, null);
        assertThat(array.requiredCompactionMemory()).isPositive();
        while (array.requiredCompactionMemory() > 0) {
            array.compact();
        }

        int moved = 0;
        for (int index = 0; index < originals.length; index++) {
            LongArrayBlock first = (LongArrayBlock) array.get(index);
            LongArrayBlock second = (LongArrayBlock) array.get(1_400_000 + index);
            assertThat(first.getRawValues()).isSameAs(second.getRawValues());
            assertThat(first.getLong(0)).isEqualTo(index * 2L);
            assertThat(second.getLong(0)).isEqualTo(index * 2L + 1);
            if (first.getRawValues() != originals[index]) {
                moved++;
            }
        }
        assertThat(moved).isGreaterThanOrEqualTo(14);
    }

    @Test
    public void testSkipsBackingReferencedPastWindowCapacity()
    {
        BlockBigArray array = new BlockBigArray();
        array.ensureCapacity(1_500_000);
        // Place 128 small 2-region victims split across the overflow point so with >99.999996%
        // probability (1 - (7/8)^128) at least one lands in shared's overflowed window and gets
        // partially indexed; canReplaceParts must reject it rather than splitting the pair.
        int victimCount = 128;
        LongArrayBlock[] victims = new LongArrayBlock[victimCount];
        for (int index = 0; index < victimCount; index++) {
            long[] data = new long[8192];
            data[0] = index * 2L;
            data[1] = index * 2L + 1;
            victims[index] = new LongArrayBlock(data.length, Optional.empty(), data);
            array.set(index, victims[index].getRegion(0, 1));
        }
        long[] sharedData = new long[1 << 20];
        LongArrayBlock shared = new LongArrayBlock(sharedData.length, Optional.empty(), sharedData);
        for (int index = 0; index < 300_000; index++) {
            array.set((long) victimCount + index, shared.getRegion(index % 1000, 1));
        }
        for (int index = 0; index < victimCount; index++) {
            array.set(1_400_000L + index, victims[index].getRegion(1, 1));
        }
        // Trigger backings sit in disjoint slots past the suffix victims.
        for (int index = 0; index < 16; index++) {
            long[] data = new long[1 << 20];
            LongArrayBlock trigger = new LongArrayBlock(data.length, Optional.empty(), data);
            array.set(1_400_200L + index, trigger.getRegion(0, 10));
        }
        // Clear the latest-backing pin so the pass runs across all windows.
        array.set(1_499_999, null);
        assertThat(array.requiredCompactionMemory()).isPositive();
        while (array.requiredCompactionMemory() > 0) {
            array.compact();
        }

        for (int index = 0; index < 300_000; index++) {
            assertThat(((LongArrayBlock) array.get((long) victimCount + index)).getRawValues()).isSameAs(sharedData);
        }
        for (int index = 0; index < victimCount; index++) {
            LongArrayBlock first = (LongArrayBlock) array.get(index);
            LongArrayBlock second = (LongArrayBlock) array.get(1_400_000L + index);
            assertThat(first.getRawValues()).isSameAs(second.getRawValues());
            assertThat(first.getLong(0)).isEqualTo(index * 2L);
            assertThat(second.getLong(0)).isEqualTo(index * 2L + 1);
        }
    }

    @Test
    public void testClearingLastCompactableBlockMidPassResetsGrowthBaseline()
    {
        BlockBigArray array = new BlockBigArray();
        array.ensureCapacity(1_500_000);
        // Non-flat blocks contribute to sizeOfShared without being compactable.
        for (int index = 0; index < 14; index++) {
            LongArrayBlock dictionary = new LongArrayBlock(1 << 20, Optional.empty(), new long[1 << 20]);
            array.set(index, DictionaryBlock.create(4, dictionary, new int[] {0, 1, 2, 3}));
        }
        // Keep sparse as the latest-updated backing so window 0 leaves it in place and the pass stays active.
        LongArrayBlock sparse = new LongArrayBlock(8192, Optional.empty(), new long[8192]);
        array.set(100, sparse.getRegion(0, 1));
        assertThat(array.requiredCompactionMemory()).isPositive();

        // Advance one of the 8 hash windows so a pass is in progress, then clear the only compactable block.
        array.compact();
        assertThat(array.requiredCompactionMemory()).isPositive();
        array.set(100, null);
        assertThat(array.requiredCompactionMemory()).isZero();

        // Adding another tiny flat region must not immediately restart a pass without new growth.
        LongArrayBlock nextSparse = new LongArrayBlock(8192, Optional.empty(), new long[8192]);
        array.set(100, nextSparse.getRegion(0, 1));
        assertThat(array.requiredCompactionMemory()).isZero();
    }
}
