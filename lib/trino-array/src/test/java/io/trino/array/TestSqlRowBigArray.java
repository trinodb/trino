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
import io.trino.spi.block.ArrayBlock;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.IntArrayBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.MapBlock;
import io.trino.spi.block.RowBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.SqlRow;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.type.MapType;
import io.trino.spi.type.TypeOperators;
import org.junit.jupiter.api.Test;

import java.util.Optional;

import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static org.assertj.core.api.Assertions.assertThat;

public class TestSqlRowBigArray
{
    private static final TypeOperators TYPE_OPERATORS = new TypeOperators();
    private static final MapType BIGINT_VARCHAR_MAP_TYPE = new MapType(BIGINT, VARCHAR, TYPE_OPERATORS);

    @Test
    public void testRetainedSizeAccounting()
    {
        SqlRowBigArray array = new SqlRowBigArray();
        long emptySize = array.sizeOf();

        LongArrayBlock field0 = new LongArrayBlock(4, Optional.empty(), new long[] {10, 20, 30, 40});
        IntArrayBlock field1 = new IntArrayBlock(4, Optional.empty(), new int[] {1, 2, 3, 4});
        RowBlock rowBlock = RowBlock.fromFieldBlocks(4, new Block[] {field0, field1});

        SqlRow row0 = rowBlock.getRow(0);
        SqlRow row1 = rowBlock.getRow(1);
        array.set(0, row0);
        long sizeWithOne = emptySize
                + instanceSize(SqlRow.class)
                + field0.getRetainedSizeInBytes()
                + field1.getRetainedSizeInBytes();
        assertThat(array.sizeOf()).isEqualTo(sizeWithOne);

        // Second row from the same RowBlock shares field blocks and adds only SqlRow instance size
        array.set(1, row1);
        assertThat(array.sizeOf()).isEqualTo(sizeWithOne + instanceSize(SqlRow.class));

        // Overwriting with an identical row leaves size unchanged
        array.set(0, row0);
        assertThat(array.sizeOf()).isEqualTo(sizeWithOne + instanceSize(SqlRow.class));

        // Overwriting with null removes one SqlRow wrapper while keeping shared field blocks alive
        array.set(0, null);
        assertThat(array.sizeOf()).isEqualTo(sizeWithOne);

        // Clearing the final row restores the exact empty size
        array.set(1, null);
        assertThat(array.sizeOf()).isEqualTo(emptySize);
        assertThat(array.sizeOfCopies).isZero();
        assertThat(array.trackedObjects).isEmpty();
    }

    @Test
    public void testCompactsRowsTogether()
    {
        SqlRowBigArray array = new SqlRowBigArray();
        long emptySize = array.sizeOf();

        int positions = 1024;
        long[] longs = new long[positions];
        longs[10] = 42L;
        longs[500] = 99L;
        LongArrayBlock longField = new LongArrayBlock(positions, Optional.empty(), longs);

        Slice slice = Slices.allocate(5 * 1024 * 1024);
        int[] offsets = new int[positions + 1];
        slice.setBytes(0, utf8Slice("hello"));
        for (int i = 11; i <= 500; i++) {
            offsets[i] = 5;
        }
        slice.setBytes(5, utf8Slice("world!"));
        for (int i = 501; i <= positions; i++) {
            offsets[i] = 11;
        }
        long[] valid = new long[positions / Long.SIZE];
        valid[10 / Long.SIZE] = 1L << (10 % Long.SIZE);
        // Position 500 is null in field 1 despite having an offset span
        VariableWidthBlock varcharField = new VariableWidthBlock(positions, slice, offsets, Optional.of(valid));

        RowBlock rowBlock = RowBlock.fromFieldBlocks(positions, new Block[] {longField, varcharField});
        array.set(0, rowBlock.getRow(10));
        array.set(1, rowBlock.getRow(500));
        // Clear the latest-backing pin so rowBlock is eligible for compaction.
        array.set(2, null);

        assertThat(array.requiredCompactionMemory()).isBetween(1L, 16L * 1024);
        array.compact();
        assertThat(array.requiredCompactionMemory()).isZero();
        assertThat(array.sizeOf()).isLessThan(emptySize + 2048);

        SqlRow compacted0 = array.get(0);
        SqlRow compacted1 = array.get(1);
        // Both surviving rows share the same compacted field blocks and detach from the huge input slice.
        assertThat(compacted0.getRawFieldBlock(0)).isSameAs(compacted1.getRawFieldBlock(0)).isNotSameAs(longField);
        assertThat(compacted0.getRawFieldBlock(1)).isSameAs(compacted1.getRawFieldBlock(1)).isNotSameAs(varcharField);
        assertThat(((VariableWidthBlock) compacted0.getRawFieldBlock(1)).getRawSlice()).isNotSameAs(slice);

        assertThat(BIGINT.getLong(compacted0.getRawFieldBlock(0), compacted0.getRawIndex())).isEqualTo(42L);
        assertThat(compacted0.getRawFieldBlock(1).isNull(compacted0.getRawIndex())).isFalse();
        assertThat(VARCHAR.getSlice(compacted0.getRawFieldBlock(1), compacted0.getRawIndex()).toStringUtf8()).isEqualTo("hello");

        assertThat(BIGINT.getLong(compacted1.getRawFieldBlock(0), compacted1.getRawIndex())).isEqualTo(99L);
        assertThat(compacted1.getRawFieldBlock(1).isNull(compacted1.getRawIndex())).isTrue();

        array.set(0, null);
        array.set(1, null);
        assertThat(array.sizeOf()).isEqualTo(emptySize);
        assertThat(array.sizeOfCopies).isZero();
        assertThat(array.trackedObjects).isEmpty();
    }

    @Test
    public void testCompactsDuplicateFieldBlocksAndLeavesZeroFieldRowsAlone()
    {
        SqlRowBigArray array = new SqlRowBigArray();
        long emptySize = array.sizeOf();

        long[] data = new long[1 << 20];
        data[7] = 123L;
        data[9] = 456L;
        LongArrayBlock sharedField = new LongArrayBlock(data.length, Optional.empty(), data);

        // Two fields in the same SqlRow reference the exact same Block instance.
        array.set(0, new SqlRow(7, new Block[] {sharedField, sharedField}));
        array.set(1, new SqlRow(9, new Block[] {sharedField, sharedField}));
        // Zero-field SqlRow should be safely ignored by compaction.
        SqlRow emptyRow = new SqlRow(0, new Block[0]);
        array.set(2, emptyRow);

        assertThat(array.requiredCompactionMemory()).isPositive();
        array.compact();
        assertThat(array.requiredCompactionMemory()).isZero();
        assertThat(array.sizeOf()).isLessThan(emptySize + 2048);

        SqlRow compacted0 = array.get(0);
        SqlRow compacted1 = array.get(1);
        assertThat(compacted0.getRawFieldBlock(0))
                .isSameAs(compacted0.getRawFieldBlock(1))
                .isSameAs(compacted1.getRawFieldBlock(0))
                .isNotSameAs(sharedField);
        assertThat(BIGINT.getLong(compacted0.getRawFieldBlock(0), compacted0.getRawIndex())).isEqualTo(123L);
        assertThat(BIGINT.getLong(compacted1.getRawFieldBlock(1), compacted1.getRawIndex())).isEqualTo(456L);
        assertThat(array.get(2)).isSameAs(emptyRow);

        array.set(0, null);
        array.set(1, null);
        array.set(2, null);
        assertThat(array.sizeOf()).isEqualTo(emptySize);
        assertThat(array.sizeOfCopies).isZero();
        assertThat(array.trackedObjects).isEmpty();
    }

    @Test
    public void testLeavesNestedAndEncodedFieldBlocksAlone()
    {
        SqlRowBigArray array = new SqlRowBigArray();
        long emptySize = array.sizeOf();

        int positions = 1024;
        long[] mapKeys = new long[positions];
        Slice mapValueSlice = Slices.allocate(5 * 1024 * 1024);
        int[] mapValueOffsets = new int[positions + 1];
        int[] mapOffsets = new int[positions + 1];
        for (int i = 0; i < positions; i++) {
            mapKeys[i] = i * 10L;
            mapOffsets[i + 1] = i + 1;
        }
        MapBlock mapField = MapBlock.fromKeyValueBlock(
                Optional.empty(),
                mapOffsets,
                new LongArrayBlock(positions, Optional.empty(), mapKeys),
                new VariableWidthBlock(positions, mapValueSlice, mapValueOffsets, Optional.empty()),
                BIGINT_VARCHAR_MAP_TYPE);

        int[] arrayOffsets = new int[positions + 1];
        for (int i = 0; i < positions; i++) {
            arrayOffsets[i + 1] = i + 1;
        }
        ArrayBlock arrayField = ArrayBlock.fromElementBlock(
                positions,
                Optional.empty(),
                arrayOffsets,
                new LongArrayBlock(positions, Optional.empty(), new long[positions]));

        RowBlock innerRowField = RowBlock.fromFieldBlocks(
                positions,
                new Block[] {new LongArrayBlock(positions, Optional.empty(), new long[positions])});

        LongArrayBlock dictionary = new LongArrayBlock(1 << 19, Optional.empty(), new long[1 << 19]);
        Block dictField = DictionaryBlock.create(positions, dictionary, new int[positions]);

        Slice bigSlice = Slices.allocate(5 * 1024 * 1024);
        bigSlice.setBytes(0, utf8Slice("repeated"));
        VariableWidthBlock rleBase = new VariableWidthBlock(2, bigSlice, new int[] {0, 8, 8}, Optional.empty());
        Block rleField = RunLengthEncodedBlock.create(rleBase.getRegion(0, 1), positions);

        SqlRow nestedRow = RowBlock.fromFieldBlocks(positions, new Block[] {mapField, arrayField, innerRowField}).getRow(5);
        // Flat field 0 with non-flat later fields ensures all fields are checked, not just field 0.
        LongArrayBlock flatField0 = new LongArrayBlock(positions, Optional.empty(), new long[positions]);
        SqlRow encodedRow = RowBlock.fromFieldBlocks(positions, new Block[] {flatField0, dictField, rleField}).getRow(2);
        SqlRow denseFlatRow = new SqlRow(0, new Block[] {new LongArrayBlock(1, Optional.empty(), new long[] {42L})});

        array.set(0, nestedRow);
        array.set(1, encodedRow);
        // Adding a dense flat row alongside large non-flat rows must not trigger compaction.
        array.set(2, denseFlatRow);
        assertThat(array.requiredCompactionMemory()).isZero();

        // Trigger a pass with a sparse flat row; non-flat rows must stay untouched.
        long[] huge = new long[1 << 20];
        huge[0] = 77L;
        array.set(3, new SqlRow(0, new Block[] {new LongArrayBlock(huge.length, Optional.empty(), huge)}));
        array.set(4, null);
        assertThat(array.requiredCompactionMemory()).isPositive();
        while (array.requiredCompactionMemory() > 0) {
            array.compact();
        }
        assertThat(array.get(0)).isSameAs(nestedRow);
        assertThat(array.get(1)).isSameAs(encodedRow);
        assertThat(array.get(2)).isSameAs(denseFlatRow);
        assertThat(array.get(3).getRetainedSizeInBytes()).isLessThan(1024);
        assertThat(BIGINT.getLong(array.get(3).getRawFieldBlock(0), array.get(3).getRawIndex())).isEqualTo(77L);

        for (int i = 0; i < 4; i++) {
            array.set(i, null);
        }
        assertThat(array.sizeOf()).isEqualTo(emptySize);
        assertThat(array.sizeOfCopies).isZero();
        assertThat(array.trackedObjects).isEmpty();
    }

    @Test
    public void testCompactsWideRowsWithMultipleSurvivorsPerPage()
    {
        SqlRowBigArray array = new SqlRowBigArray();
        int pages = 32;
        int survivorsPerPage = 50;
        int pageRows = 1024;
        int columns = 20;

        array.ensureCapacity((long) pages * survivorsPerPage + 8);
        long emptySize = array.sizeOf();
        long slot = 0;
        for (int page = 0; page < pages; page++) {
            Block[] fields = new Block[columns];
            for (int col = 0; col < columns; col++) {
                long[] values = new long[pageRows];
                for (int s = 0; s < survivorsPerPage; s++) {
                    values[s] = page * 1000L + s * 100L + col;
                }
                fields[col] = new LongArrayBlock(pageRows, Optional.empty(), values);
            }
            RowBlock rowBlock = RowBlock.fromFieldBlocks(pageRows, fields);
            for (int s = 0; s < survivorsPerPage; s++) {
                array.set(slot++, rowBlock.getRow(s));
            }
        }
        array.set(slot, null);

        // Per-field overhead is charged once per unique field block (20 per page) in the trigger,
        // so 50 survivors per 1,024-row 20-column page (~165 KB retained) triggers compaction.
        long before = array.sizeOf();
        assertThat(array.requiredCompactionMemory()).isPositive();
        // Run extra passes with fresh sparse triggers so any hash bucket collisions among pages clear.
        for (int round = 0; round < 4; round++) {
            if (round > 0) {
                long[] trigger = new long[1 << 20];
                array.set(slot + round, new SqlRow(0, new Block[] {new LongArrayBlock(trigger.length, Optional.empty(), trigger)}));
            }
            array.set(slot + 5, null);
            while (array.requiredCompactionMemory() > 0) {
                array.compact();
            }
        }
        for (int round = 1; round < 4; round++) {
            array.set(slot + round, null);
        }
        assertThat(array.sizeOf()).isLessThan(before / 4);

        slot = 0;
        for (int page = 0; page < pages; page++) {
            for (int s = 0; s < survivorsPerPage; s++) {
                SqlRow row = array.get(slot++);
                assertThat(BIGINT.getLong(row.getRawFieldBlock(0), row.getRawIndex())).isEqualTo(page * 1000L + s * 100L);
                assertThat(BIGINT.getLong(row.getRawFieldBlock(columns - 1), row.getRawIndex()))
                        .isEqualTo(page * 1000L + s * 100L + columns - 1);
            }
        }

        for (long i = 0; i < slot; i++) {
            array.set(i, null);
        }
        assertThat(array.sizeOf()).isEqualTo(emptySize);
        assertThat(array.sizeOfCopies).isZero();
        assertThat(array.trackedObjects).isEmpty();
    }

    @Test
    public void testWaitsForFourTimesSharedWaste()
    {
        SqlRowBigArray array = new SqlRowBigArray();
        int blocks = 16;
        int rowsPerBlock = 280;
        int pageRows = 1024;
        int payloadBytes = 1024;

        array.ensureCapacity((long) blocks * rowsPerBlock + 2);
        for (int blockIndex = 0; blockIndex < blocks; blockIndex++) {
            Slice slice = Slices.allocate(pageRows * payloadBytes);
            int[] offsets = new int[pageRows + 1];
            for (int i = 0; i < pageRows; i++) {
                offsets[i + 1] = (i + 1) * payloadBytes;
            }
            VariableWidthBlock field = new VariableWidthBlock(pageRows, slice, offsets, Optional.empty());
            RowBlock rowBlock = RowBlock.fromFieldBlocks(pageRows, new Block[] {field});
            for (int row = 0; row < rowsPerBlock; row++) {
                array.set((long) blockIndex * rowsPerBlock + row, rowBlock.getRow(row));
            }
        }
        // 16 MiB shared for ~4.6 MiB estimated copy bytes (~3.5x) stays below the 4x threshold.
        assertThat(array.requiredCompactionMemory()).isZero();

        // Removing 80 rows per page keeps all 16 MiB live while raising the ratio above 4x.
        for (int blockIndex = 0; blockIndex < blocks; blockIndex++) {
            for (int row = 0; row < 80; row++) {
                array.set((long) blockIndex * rowsPerBlock + row, null);
            }
        }
        long before = array.sizeOf();
        assertThat(array.requiredCompactionMemory()).isPositive();
        while (array.requiredCompactionMemory() > 0) {
            array.compact();
        }
        assertThat(array.sizeOf()).isLessThan(before / 2);
    }

    @Test
    public void testLeavesAlreadyCompactAndDenseRowsAlone()
    {
        SqlRowBigArray array = new SqlRowBigArray();
        int columns = 20;
        SqlRow[] compactRows = new SqlRow[5000];
        // Dense multi-row backing (~50% live, well below the 4x threshold)
        int denseRowsCount = 512;
        long[] denseData = new long[1024];
        for (int i = 0; i < denseRowsCount; i++) {
            denseData[i] = i;
        }
        RowBlock denseBlock = RowBlock.fromFieldBlocks(denseData.length, new Block[] {new LongArrayBlock(denseData.length, Optional.empty(), denseData)});
        SqlRow[] denseRows = new SqlRow[denseRowsCount];

        int sparseCount = 4;
        long baseDense = compactRows.length;
        long baseSparse = baseDense + denseRowsCount;
        array.ensureCapacity(baseSparse + sparseCount + 8);
        for (int i = 0; i < compactRows.length; i++) {
            Block[] fields = new Block[columns];
            for (int c = 0; c < columns; c++) {
                fields[c] = new LongArrayBlock(1, Optional.empty(), new long[] {i + c});
            }
            compactRows[i] = new SqlRow(0, fields);
            array.set(i, compactRows[i]);
        }
        for (int i = 0; i < denseRowsCount; i++) {
            denseRows[i] = denseBlock.getRow(i);
            array.set(baseDense + i, denseRows[i]);
        }
        // Already-compact 20-column 1-row inputs and dense rows must never trigger a compaction pass.
        assertThat(array.requiredCompactionMemory()).isZero();

        // Trigger compaction passes with sparse rows exceeding 4x total copy size; compact and dense rows stay untouched.
        for (int i = 0; i < sparseCount; i++) {
            long[] huge = new long[1 << 20];
            huge[0] = 999L + i;
            array.set(baseSparse + i, new SqlRow(0, new Block[] {new LongArrayBlock(huge.length, Optional.empty(), huge)}));
        }
        // Run multiple passes if needed so any hash bucket collision among the 4 sparse backings clears.
        for (int round = 0; round < 4; round++) {
            if (round > 0) {
                long[] trigger = new long[1 << 20];
                array.set(baseSparse + sparseCount + round, new SqlRow(0, new Block[] {new LongArrayBlock(trigger.length, Optional.empty(), trigger)}));
            }
            array.set(baseSparse + sparseCount + 5, null);
            while (array.requiredCompactionMemory() > 0) {
                array.compact();
            }
        }
        for (int i = 0; i < compactRows.length; i++) {
            assertThat(array.get(i)).isSameAs(compactRows[i]);
        }
        for (int i = 0; i < denseRowsCount; i++) {
            assertThat(array.get(baseDense + i)).isSameAs(denseRows[i]);
        }
        for (int i = 0; i < sparseCount; i++) {
            SqlRow compacted = array.get(baseSparse + i);
            assertThat(compacted.getRetainedSizeInBytes()).isLessThan(1024);
            assertThat(BIGINT.getLong(compacted.getRawFieldBlock(0), compacted.getRawIndex())).isEqualTo(999L + i);
        }
    }

    @Test
    public void testLeavesSharedFieldOutsideBucketAndLatestBackingAlone()
    {
        SqlRowBigArray array = new SqlRowBigArray();
        // Distinct large first fields put rowA and rowB into separate buckets, so canReplaceParts
        // must reject both buckets because sharedSecondField is referenced outside each bucket.
        LongArrayBlock largeFirstA = new LongArrayBlock(1 << 20, Optional.empty(), new long[1 << 20]);
        LongArrayBlock largeFirstB = new LongArrayBlock(1 << 20, Optional.empty(), new long[1 << 20]);
        LongArrayBlock sharedSecondField = new LongArrayBlock(1, Optional.empty(), new long[] {42});

        SqlRow rowA = new SqlRow(0, new Block[] {largeFirstA, sharedSecondField});
        SqlRow rowB = new SqlRow(0, new Block[] {largeFirstB, sharedSecondField});
        array.set(0, rowA);
        array.set(1, rowB);

        LongArrayBlock latestBlock = new LongArrayBlock(1 << 19, Optional.empty(), new long[1 << 19]);
        SqlRow latestRow = new SqlRow(0, new Block[] {latestBlock});
        array.set(2, latestRow);

        long before = array.sizeOf();
        assertThat(array.requiredCompactionMemory()).isPositive();
        array.compact();
        assertThat(array.sizeOf()).isEqualTo(before);
        assertThat(array.requiredCompactionMemory()).isZero();
        assertThat(array.get(0)).isSameAs(rowA);
        assertThat(array.get(1)).isSameAs(rowB);
        assertThat(array.get(2)).isSameAs(latestRow);

        // Run additional independent passes so canReplaceParts is reliably reached even if
        // largeFirstA and largeFirstB collided in the first pass.
        for (int round = 0; round < 3; round++) {
            array.set(3, new SqlRow(0, new Block[] {new LongArrayBlock(1 << 20, Optional.empty(), new long[1 << 20])}));
            array.set(4, null);
            assertThat(array.requiredCompactionMemory()).isPositive();
            while (array.requiredCompactionMemory() > 0) {
                array.compact();
            }
            array.set(3, null);
            assertThat(array.get(0)).isSameAs(rowA);
            assertThat(array.get(1)).isSameAs(rowB);
        }
    }

    @Test
    public void testReplacementsBetweenBatches()
    {
        SqlRowBigArray array = new SqlRowBigArray();
        long emptySize = array.sizeOf();
        for (int round = 0; round < 3; round++) {
            for (int group = 0; group < 60; group++) {
                Slice slice = Slices.allocate(1024 * 1024);
                byte[] payload = new byte[128 * 1024];
                payload[0] = (byte) (round + group);
                slice.setBytes(0, payload);
                VariableWidthBlock field = new VariableWidthBlock(2, slice, new int[] {0, payload.length, payload.length}, Optional.empty());
                array.set(group, new SqlRow(0, new Block[] {field}));
            }
            long before = array.sizeOf();
            assertThat(array.requiredCompactionMemory()).isBetween(4L << 20, 5L << 20);
            array.compact();
            assertThat(array.sizeOf()).isLessThan(before);
            assertThat(array.requiredCompactionMemory()).isPositive();

            for (int group = 0; group < 60; group += 4) {
                array.set(group, null);
                array.set(group + 1, new SqlRow(0, new Block[] {new LongArrayBlock(1, Optional.empty(), new long[] {-1})}));
            }
            while (array.requiredCompactionMemory() > 0) {
                array.compact();
            }
            assertThat(array.sizeOf()).isLessThan(before / 2);
            for (int group = 0; group < 60; group++) {
                if (group % 4 == 0) {
                    assertThat(array.get(group)).isNull();
                }
                else if (group % 4 == 1) {
                    assertThat(BIGINT.getLong(array.get(group).getRawFieldBlock(0), array.get(group).getRawIndex())).isEqualTo(-1L);
                }
                else {
                    SqlRow row = array.get(group);
                    assertThat(VARCHAR.getSlice(row.getRawFieldBlock(0), row.getRawIndex()).getByte(0)).isEqualTo((byte) (round + group));
                }
            }
        }

        for (int group = 0; group < 60; group++) {
            array.set(group, null);
        }
        assertThat(array.sizeOf()).isEqualTo(emptySize);
        assertThat(array.sizeOfCopies).isZero();
        assertThat(array.trackedObjects).isEmpty();
    }

    @Test
    public void testCompactsBackingsSplitAcrossWindows()
    {
        SqlRowBigArray array = new SqlRowBigArray();
        array.ensureCapacity(1_500_000);
        LongArrayBlock[] originals = new LongArrayBlock[16];
        for (int index = 0; index < originals.length; index++) {
            long[] data = new long[1 << 20];
            data[0] = index * 2L;
            data[10] = index * 2L + 1;
            LongArrayBlock field = new LongArrayBlock(data.length, Optional.empty(), data);
            originals[index] = field;
            RowBlock rowBlock = RowBlock.fromFieldBlocks(data.length, new Block[] {field});
            array.set(index, rowBlock.getRow(0));
            array.set(1_400_000L + index, rowBlock.getRow(10));
        }
        // Clear the latest-backing pin so all 16 backings are eligible.
        array.set(1_499_999, null);
        assertThat(array.requiredCompactionMemory()).isPositive();
        while (array.requiredCompactionMemory() > 0) {
            array.compact();
        }

        int moved = 0;
        for (int index = 0; index < originals.length; index++) {
            SqlRow first = array.get(index);
            SqlRow second = array.get(1_400_000L + index);
            assertThat(first.getRawFieldBlock(0)).isSameAs(second.getRawFieldBlock(0));
            assertThat(BIGINT.getLong(first.getRawFieldBlock(0), first.getRawIndex())).isEqualTo(index * 2L);
            assertThat(BIGINT.getLong(second.getRawFieldBlock(0), second.getRawIndex())).isEqualTo(index * 2L + 1);
            if (first.getRawFieldBlock(0) != originals[index]) {
                moved++;
            }
        }
        assertThat(moved).isGreaterThanOrEqualTo(14);
    }
}
