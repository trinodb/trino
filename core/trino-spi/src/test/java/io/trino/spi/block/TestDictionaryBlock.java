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
package io.trino.spi.block;

import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;
import java.util.Optional;

import static io.trino.spi.block.DictionaryBlock.createProjectedDictionaryBlock;
import static io.trino.spi.block.DictionaryId.randomDictionaryId;
import static io.trino.spi.type.BigintType.BIGINT;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestDictionaryBlock
{
    @Test
    public void testSparseCompaction()
    {
        int dictionarySize = 4096;
        LongArrayBlock dictionary = createLongsBlock(dictionarySize);
        int[] ids = {3000, 0, 4095, 3000, 123, 0, 4095, 123, 3000, 42, 42, 0};
        DictionaryBlock block = (DictionaryBlock) DictionaryBlock.create(ids.length, dictionary, ids);

        assertThat(block.isCompact()).isFalse();

        Block compacted = block.compact();
        assertThat(compacted).isInstanceOf(DictionaryBlock.class);
        DictionaryBlock compactBlock = (DictionaryBlock) compacted;
        assertThat(compactBlock.isCompact()).isTrue();
        assertThat(compactBlock.getDictionarySourceId()).isNotEqualTo(block.getDictionarySourceId());
        assertThat(compactBlock.getDictionary().getPositionCount()).isEqualTo(5);
        assertThat(compactBlock.getRetainedSizeInBytes()).isLessThan(block.getRetainedSizeInBytes() / 10);

        // Dictionary entries must preserve first-seen order
        assertLongValues(compactBlock.getDictionary(), 3000, 0, 4095, 123, 42);
        assertDictionaryIds(compactBlock, 0, 1, 2, 0, 3, 1, 2, 3, 0, 4, 4, 1);
        assertBlockValuesEqual(compactBlock, block);

        // Compacting an already-compact block returns itself
        assertThat(compactBlock.compact()).isSameAs(compactBlock);
    }

    @Test
    public void testSparseAndDenseCompactionParity()
    {
        // Sweep across the sparse/dense crossover boundary (dictionarySize / 64)
        int dictionarySize = 512;
        LongArrayBlock dictionary = createLongsBlock(dictionarySize);

        for (int positionCount : new int[] {2, 7, 8, 9, 16, 64, 256}) {
            // Pattern with duplicates, key 0, high index, and non-prefix start
            int[] ids = new int[positionCount];
            int distinctCount = Math.min(positionCount, 5);
            int[] pool = {511, 0, 250, 100, 500};
            for (int i = 0; i < positionCount; i++) {
                ids[i] = pool[i % distinctCount];
            }

            DictionaryBlock block = (DictionaryBlock) DictionaryBlock.create(positionCount, dictionary, ids);
            Block compacted = block.compact();

            assertBlockValuesEqual(compacted, block);
            if (distinctCount == positionCount) {
                assertThat(compacted).isInstanceOf(LongArrayBlock.class);
            }
            else {
                assertThat(compacted).isInstanceOf(DictionaryBlock.class);
                DictionaryBlock compactDict = (DictionaryBlock) compacted;
                assertThat(compactDict.isCompact()).isTrue();
                assertThat(compactDict.getDictionary().getPositionCount()).isEqualTo(distinctCount);
                for (int i = 0; i < distinctCount; i++) {
                    assertThat(BIGINT.getLong(compactDict.getDictionary(), i)).isEqualTo(pool[i]);
                }
                for (int i = 0; i < positionCount; i++) {
                    assertThat(compactDict.getId(i)).isEqualTo(i % distinctCount);
                }
            }
        }
    }

    @Test
    public void testSparseCompactionDuplicateIdsAndSingleUnique()
    {
        int dictionarySize = 4096;
        LongArrayBlock dictionary = createLongsBlock(dictionarySize);

        // Single repeated non-zero ID collapses to RLE
        int[] singleNonZero = new int[16];
        Arrays.fill(singleNonZero, 3333);
        DictionaryBlock singleNonZeroBlock = (DictionaryBlock) DictionaryBlock.create(singleNonZero.length, dictionary, singleNonZero);
        Block compactedRle = singleNonZeroBlock.compact();
        assertThat(compactedRle).isInstanceOf(RunLengthEncodedBlock.class);
        assertBlockValuesEqual(compactedRle, singleNonZeroBlock);

        // Single repeated zero ID (prefix path) collapses to RLE
        int[] singleZero = new int[16];
        DictionaryBlock singleZeroBlock = (DictionaryBlock) DictionaryBlock.create(singleZero.length, dictionary, singleZero);
        Block compactedZeroRle = singleZeroBlock.compact();
        assertThat(compactedZeroRle).isInstanceOf(RunLengthEncodedBlock.class);
        assertBlockValuesEqual(compactedZeroRle, singleZeroBlock);

        // All distinct IDs unwrap directly to ValueBlock
        int[] allUnique = {4000, 100, 0, 2000, 3999, 5, 777, 12};
        DictionaryBlock uniqueBlock = (DictionaryBlock) DictionaryBlock.create(allUnique.length, dictionary, allUnique);
        Block compactedUnique = uniqueBlock.compact();
        assertThat(compactedUnique).isInstanceOf(LongArrayBlock.class);
        assertBlockValuesEqual(compactedUnique, uniqueBlock);
    }

    @Test
    public void testSparseCompactionWithIdsOffset()
    {
        int dictionarySize = 4096;
        LongArrayBlock dictionary = createLongsBlock(dictionarySize);
        int[] fullIds = new int[200];
        for (int i = 0; i < fullIds.length; i++) {
            fullIds[i] = (i * 97) % dictionarySize;
        }
        // Create slice with duplicates at offset 50
        fullIds[50] = 3500;
        fullIds[51] = 0;
        fullIds[52] = 3500;
        fullIds[53] = 2048;
        fullIds[54] = 0;
        fullIds[55] = 2048;

        DictionaryBlock sliced = (DictionaryBlock) DictionaryBlock.create(fullIds.length, dictionary, fullIds).getRegion(50, 6);
        assertThat(sliced.getRawIdsOffset()).isEqualTo(50);
        assertThat(sliced.isCompact()).isFalse();

        DictionaryBlock compacted = (DictionaryBlock) sliced.compact();
        assertThat(compacted.isCompact()).isTrue();
        assertThat(compacted.getRawIdsOffset()).isEqualTo(0);
        assertThat(compacted.getDictionary().getPositionCount()).isEqualTo(3);
        assertLongValues(compacted.getDictionary(), 3500, 0, 2048);
        assertDictionaryIds(compacted, 0, 1, 0, 2, 1, 2);
        assertBlockValuesEqual(compacted, sliced);
        assertThat(compacted.getRetainedSizeInBytes()).isLessThan(sliced.getRetainedSizeInBytes() / 10);
    }

    @Test
    public void testSparseCompactionPrefixFastPath()
    {
        int dictionarySize = 4096;
        LongArrayBlock dictionary = createLongsBlock(dictionarySize);
        int[] ids = {0, 1, 0, 2, 1, 2, 0};
        DictionaryBlock block = (DictionaryBlock) DictionaryBlock.create(ids.length, dictionary, ids);

        DictionaryBlock compacted = (DictionaryBlock) block.compact();
        assertThat(compacted.isCompact()).isTrue();
        assertThat(compacted.getDictionary().getPositionCount()).isEqualTo(3);
        assertLongValues(compacted.getDictionary(), 0, 1, 2);
        assertDictionaryIds(compacted, 0, 1, 0, 2, 1, 2, 0);
    }

    @Test
    public void testSparseCompactionInvalidIds()
    {
        int dictionarySize = 1024;
        LongArrayBlock dictionary = createLongsBlock(dictionarySize);

        DictionaryBlock negativeIdBlock = (DictionaryBlock) DictionaryBlock.create(4, dictionary, new int[] {0, 10, -1, 5});
        assertThatThrownBy(negativeIdBlock::compact).isInstanceOf(ArrayIndexOutOfBoundsException.class);

        DictionaryBlock outOfBoundsIdBlock = (DictionaryBlock) DictionaryBlock.create(4, dictionary, new int[] {10, dictionarySize, 0, 5});
        assertThatThrownBy(outOfBoundsIdBlock::compact).isInstanceOf(ArrayIndexOutOfBoundsException.class);
    }

    @Test
    public void testZeroAndOnePositionFastPaths()
    {
        int dictionarySize = 4096;
        LongArrayBlock dictionary = createLongsBlock(dictionarySize);
        int[] ids = {3000, 100, 2000, 3000};

        Block empty = DictionaryBlock.create(0, dictionary, ids);
        assertThat(empty).isInstanceOf(LongArrayBlock.class);
        assertThat(empty.getPositionCount()).isEqualTo(0);

        Block single = DictionaryBlock.create(1, dictionary, ids);
        assertThat(single).isInstanceOf(LongArrayBlock.class);
        assertThat(single.getPositionCount()).isEqualTo(1);
        assertThat(BIGINT.getLong(single, 0)).isEqualTo(3000);

        DictionaryBlock block = (DictionaryBlock) DictionaryBlock.create(ids.length, dictionary, ids);
        Block emptyRegionCopy = block.copyRegion(2, 0);
        assertThat(emptyRegionCopy).isInstanceOf(LongArrayBlock.class);
        assertThat(emptyRegionCopy.getPositionCount()).isEqualTo(0);

        Block singleRegionCopy = block.copyRegion(2, 1);
        assertThat(singleRegionCopy).isInstanceOf(LongArrayBlock.class);
        assertThat(singleRegionCopy.getPositionCount()).isEqualTo(1);
        assertThat(BIGINT.getLong(singleRegionCopy, 0)).isEqualTo(2000);
        assertThat(singleRegionCopy.getRetainedSizeInBytes()).isLessThan(dictionary.getRetainedSizeInBytes() / 10);

        Block emptyPosCopy = block.copyPositions(new int[] {0, 1}, 0, 0);
        assertThat(emptyPosCopy).isInstanceOf(LongArrayBlock.class);
        assertThat(emptyPosCopy.getPositionCount()).isEqualTo(0);

        Block singlePosCopy = block.copyPositions(new int[] {2}, 0, 1);
        assertThat(singlePosCopy).isInstanceOf(LongArrayBlock.class);
        assertThat(singlePosCopy.getPositionCount()).isEqualTo(1);
        assertThat(BIGINT.getLong(singlePosCopy, 0)).isEqualTo(2000);
    }

    @Test
    public void testIsCompact()
    {
        LongArrayBlock dictionary = createLongsBlock(4096);
        DictionaryBlock sparseBlock = (DictionaryBlock) DictionaryBlock.create(8, dictionary, new int[] {10, 20, 30, 10, 20, 30, 40, 50});
        assertThat(sparseBlock.isCompact()).isFalse();

        LongArrayBlock smallDict = createLongsBlock(4);
        DictionaryBlock allUsed = (DictionaryBlock) DictionaryBlock.create(6, smallDict, new int[] {3, 1, 0, 2, 1, 3});
        assertThat(allUsed.isCompact()).isTrue();
        assertThat(allUsed.compact()).isSameAs(allUsed);

        DictionaryBlock missingOne = (DictionaryBlock) DictionaryBlock.create(6, smallDict, new int[] {0, 1, 2, 0, 1, 2});
        assertThat(missingOne.isCompact()).isFalse();
        assertThat(((DictionaryBlock) missingOne.compact()).isCompact()).isTrue();
    }

    @Test
    public void testCompactRelatedBlocksSparseAndOffsets()
    {
        int dictionarySize = 4096;
        DictionaryId sourceId = randomDictionaryId();
        int[] baseIds = {99, 99, 3000, 0, 4095, 3000, 123, 0, 123, 99};
        int[] offsetZeroIds = {3000, 0, 4095, 3000, 123, 0, 123};

        LongArrayBlock dict1 = createLongsBlock(dictionarySize, 1);
        LongArrayBlock dict2 = createLongsBlock(dictionarySize, 10);
        LongArrayBlock dict3 = createLongsBlock(dictionarySize, 100);

        DictionaryBlock block1 = (DictionaryBlock) createProjectedDictionaryBlock(baseIds.length, dict1, baseIds, sourceId).getRegion(2, 7);
        DictionaryBlock block2 = (DictionaryBlock) createProjectedDictionaryBlock(offsetZeroIds.length, dict2, offsetZeroIds, sourceId);
        DictionaryBlock block3 = (DictionaryBlock) createProjectedDictionaryBlock(baseIds.length, dict3, baseIds, sourceId).getRegion(2, 7);

        assertThat(block1.getRawIdsOffset()).isEqualTo(2);
        assertThat(block2.getRawIdsOffset()).isEqualTo(0);

        List<? extends Block> compacted = DictionaryBlock.compactRelatedBlocks(ImmutableList.of(block1, block2, block3));
        assertThat(compacted).hasSize(3);

        DictionaryBlock c1 = (DictionaryBlock) compacted.get(0);
        DictionaryBlock c2 = (DictionaryBlock) compacted.get(1);
        DictionaryBlock c3 = (DictionaryBlock) compacted.get(2);

        assertThat(c1.isCompact()).isTrue();
        assertThat(c2.isCompact()).isTrue();
        assertThat(c3.isCompact()).isTrue();
        assertThat(c1.getDictionarySourceId()).isEqualTo(c2.getDictionarySourceId());
        assertThat(c1.getDictionarySourceId()).isEqualTo(c3.getDictionarySourceId());
        assertThat(c1.getDictionarySourceId()).isNotEqualTo(sourceId);
        assertThat(c1.getRawIds()).isSameAs(c2.getRawIds());
        assertThat(c1.getRawIds()).isSameAs(c3.getRawIds());

        assertLongValues(c1.getDictionary(), 3000, 0, 4095, 123);
        assertLongValues(c2.getDictionary(), 30_000, 0, 40_950, 1_230);
        assertLongValues(c3.getDictionary(), 300_000, 0, 409_500, 12_300);
        assertDictionaryIds(c1, 0, 1, 2, 0, 3, 1, 3);
        assertBlockValuesEqual(c1, block1);
        assertBlockValuesEqual(c2, block2);
        assertBlockValuesEqual(c3, block3);
        assertThat(c1.getRetainedSizeInBytes()).isLessThan(block1.getRetainedSizeInBytes() / 10);
    }

    @Test
    public void testCompactRelatedBlocksSingleBlockAndSpecialCases()
    {
        int dictionarySize = 4096;
        LongArrayBlock dict1 = createLongsBlock(dictionarySize, 1);
        LongArrayBlock dict2 = createLongsBlock(dictionarySize, 2);

        // Single block list delegates cleanly to compact()
        DictionaryBlock singleBlock = (DictionaryBlock) DictionaryBlock.create(6, dict1, new int[] {4000, 10, 4000, 0, 10, 0});
        List<? extends Block> singleResult = DictionaryBlock.compactRelatedBlocks(ImmutableList.of(singleBlock));
        assertThat(singleResult).hasSize(1);
        DictionaryBlock singleCompacted = (DictionaryBlock) singleResult.get(0);
        assertThat(singleCompacted.isCompact()).isTrue();
        assertLongValues(singleCompacted.getDictionary(), 4000, 10, 0);
        assertBlockValuesEqual(singleCompacted, singleBlock);

        // Sparse all-unique related blocks unwrap to ValueBlocks
        DictionaryId uniqueSourceId = randomDictionaryId();
        int[] uniqueIds = {3500, 0, 200, 4095};
        DictionaryBlock u1 = (DictionaryBlock) createProjectedDictionaryBlock(uniqueIds.length, dict1, uniqueIds, uniqueSourceId);
        DictionaryBlock u2 = (DictionaryBlock) createProjectedDictionaryBlock(uniqueIds.length, dict2, uniqueIds, uniqueSourceId);
        List<? extends Block> uniqueResult = DictionaryBlock.compactRelatedBlocks(ImmutableList.of(u1, u2));
        assertThat(uniqueResult.get(0)).isInstanceOf(LongArrayBlock.class);
        assertThat(uniqueResult.get(1)).isInstanceOf(LongArrayBlock.class);
        assertBlockValuesEqual(uniqueResult.get(0), u1);
        assertBlockValuesEqual(uniqueResult.get(1), u2);

        // Sparse single-entry related blocks collapse to RLE
        DictionaryId rleSourceId = randomDictionaryId();
        int[] rleIds = {1234, 1234, 1234, 1234};
        DictionaryBlock r1 = (DictionaryBlock) createProjectedDictionaryBlock(rleIds.length, dict1, rleIds, rleSourceId);
        DictionaryBlock r2 = (DictionaryBlock) createProjectedDictionaryBlock(rleIds.length, dict2, rleIds, rleSourceId);
        List<? extends Block> rleResult = DictionaryBlock.compactRelatedBlocks(ImmutableList.of(r1, r2));
        assertThat(rleResult.get(0)).isInstanceOf(RunLengthEncodedBlock.class);
        assertThat(rleResult.get(1)).isInstanceOf(RunLengthEncodedBlock.class);
        assertBlockValuesEqual(rleResult.get(0), r1);
        assertBlockValuesEqual(rleResult.get(1), r2);

        // Already-compact non-sequential related blocks return original list without re-compacting
        DictionaryId compactSourceId = randomDictionaryId();
        LongArrayBlock smallDict1 = createLongsBlock(4, 1);
        LongArrayBlock smallDict2 = createLongsBlock(4, 2);
        int[] compactIds = {3, 2, 1, 0, 3};
        DictionaryBlock a1 = (DictionaryBlock) createProjectedDictionaryBlock(compactIds.length, smallDict1, compactIds, compactSourceId);
        DictionaryBlock a2 = (DictionaryBlock) createProjectedDictionaryBlock(compactIds.length, smallDict2, compactIds, compactSourceId);
        List<DictionaryBlock> alreadyCompactInput = ImmutableList.of(a1, a2);
        assertThat(DictionaryBlock.compactRelatedBlocks(alreadyCompactInput)).isSameAs(alreadyCompactInput);
        // Second call hits the cached uniqueIds == dictionarySize fast path
        assertThat(DictionaryBlock.compactRelatedBlocks(alreadyCompactInput)).isSameAs(alreadyCompactInput);
    }

    private static LongArrayBlock createLongsBlock(int size)
    {
        return createLongsBlock(size, 1);
    }

    private static LongArrayBlock createLongsBlock(int size, long multiplier)
    {
        long[] values = new long[size];
        for (int i = 0; i < size; i++) {
            values[i] = i * multiplier;
        }
        return new LongArrayBlock(size, Optional.empty(), values);
    }

    private static void assertLongValues(Block block, long... expected)
    {
        assertThat(block.getPositionCount()).isEqualTo(expected.length);
        for (int i = 0; i < expected.length; i++) {
            assertThat(BIGINT.getLong(block, i)).isEqualTo(expected[i]);
        }
    }

    private static void assertDictionaryIds(DictionaryBlock block, int... expected)
    {
        assertThat(block.getPositionCount()).isEqualTo(expected.length);
        for (int i = 0; i < expected.length; i++) {
            assertThat(block.getId(i)).isEqualTo(expected[i]);
        }
    }

    private static void assertBlockValuesEqual(Block actual, Block expected)
    {
        assertThat(actual.getPositionCount()).isEqualTo(expected.getPositionCount());
        for (int i = 0; i < expected.getPositionCount(); i++) {
            assertThat(BIGINT.getLong(actual, i)).isEqualTo(BIGINT.getLong(expected, i));
        }
    }
}
