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
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.MapBlock;
import io.trino.spi.block.MapHashTables.HashBuildMode;
import io.trino.spi.block.RowBlock;
import io.trino.spi.block.SqlMap;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.TypeOperators;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Optional;

import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static org.assertj.core.api.Assertions.assertThat;

public class TestSqlMapBigArray
{
    private static final TypeOperators TYPE_OPERATORS = new TypeOperators();
    private static final MapType BIGINT_VARCHAR_MAP = new MapType(BIGINT, VARCHAR, TYPE_OPERATORS);
    private static final MapType BIGINT_BIGINT_MAP = new MapType(BIGINT, BIGINT, TYPE_OPERATORS);
    private static final MapType VARCHAR_ROW_MAP = new MapType(VARCHAR, RowType.anonymousRow(BIGINT, VARCHAR), TYPE_OPERATORS);

    @Test
    public void testRetainedSizeAccounting()
    {
        SqlMapBigArray array = new SqlMapBigArray();
        long emptySize = array.sizeOf();

        LongArrayBlock keyBlock = new LongArrayBlock(4, Optional.empty(), new long[] {1, 2, 3, 4});
        LongArrayBlock valueBlock = new LongArrayBlock(4, Optional.empty(), new long[] {10, 20, 30, 40});
        MapBlock mapBlock = MapBlock.fromKeyValueBlock(
                Optional.empty(),
                new int[] {0, 2, 4},
                keyBlock,
                valueBlock,
                BIGINT_BIGINT_MAP);

        SqlMap map0 = mapBlock.getMap(0);
        SqlMap map1 = mapBlock.getMap(1);
        array.set(0, map0);
        long sizeWithOne = emptySize + map0.getRetainedSizeInBytes();
        assertThat(array.sizeOf()).isEqualTo(sizeWithOne);

        // Second map from the same MapBlock shares key/value blocks and adds only SqlMap instance size.
        array.set(1, map1);
        assertThat(array.sizeOf()).isEqualTo(sizeWithOne + instanceSize(SqlMap.class));

        // Overwriting with an identical map leaves size unchanged.
        array.set(0, map0);
        assertThat(array.sizeOf()).isEqualTo(sizeWithOne + instanceSize(SqlMap.class));

        // Setting first slot to null releases only one SqlMap wrapper.
        array.set(0, null);
        assertThat(array.sizeOf()).isEqualTo(sizeWithOne);

        // Clearing the final slot restores the exact empty size.
        array.set(1, null);
        assertThat(array.sizeOf()).isEqualTo(emptySize);
        assertThat(array.sizeOfCopies).isZero();
        assertThat(array.trackedObjects).isEmpty();
    }

    @Test
    public void testCompactsMapsTogetherAndPreservesSeekKey()
    {
        SqlMapBigArray array = new SqlMapBigArray();
        long emptySize = array.sizeOf();

        int mapCount = 1024;
        int entriesPerMap = 2;
        int totalEntries = mapCount * entriesPerMap;
        long[] keys = new long[totalEntries];
        int[] valueOffsets = new int[totalEntries + 1];
        Slice valueSlice = Slices.allocate(5 * 1024 * 1024);
        int[] mapOffsets = new int[mapCount + 1];
        int slicePos = 0;
        for (int m = 0; m < mapCount; m++) {
            mapOffsets[m + 1] = (m + 1) * entriesPerMap;
            for (int e = 0; e < entriesPerMap; e++) {
                int entry = m * entriesPerMap + e;
                keys[entry] = m * 100L + e;
                if (m == 10 || m == 500) {
                    Slice value = utf8Slice("v-" + m + "-" + e);
                    valueSlice.setBytes(slicePos, value);
                    slicePos += value.length();
                }
                valueOffsets[entry + 1] = slicePos;
            }
        }
        long[] valueValid = new long[totalEntries / Long.SIZE];
        Arrays.fill(valueValid, -1L);
        // Make entry 1 of map 500 have a null value.
        int nullEntry = 500 * entriesPerMap + 1;
        valueValid[nullEntry / Long.SIZE] &= ~(1L << (nullEntry % Long.SIZE));

        LongArrayBlock keyBlock = new LongArrayBlock(totalEntries, Optional.empty(), keys);
        VariableWidthBlock valueBlock = new VariableWidthBlock(totalEntries, valueSlice, valueOffsets, Optional.of(valueValid));
        MapBlock mapBlock = MapBlock.fromKeyValueBlock(Optional.empty(), mapOffsets, keyBlock, valueBlock, BIGINT_VARCHAR_MAP);

        // Eagerly materialize hash tables on mapBlock before inserting into SqlMapBigArray.
        SqlMap map10 = mapBlock.getMap(10);
        assertThat(map10.seekKeyExact(1000L)).isEqualTo(0);
        SqlMap map500 = mapBlock.getMap(500);

        array.set(0, map10);
        array.set(1, map500);
        // Clear the latest-backing pin so mapBlock is eligible for compaction.
        array.set(2, null);

        assertThat(array.requiredCompactionMemory()).isBetween(1L, 16L * 1024);
        array.compact();
        assertThat(array.requiredCompactionMemory()).isZero();
        assertThat(array.sizeOf()).isLessThan(emptySize + 2048);

        SqlMap compacted0 = array.get(0);
        SqlMap compacted1 = array.get(1);
        assertThat(compacted0.getRawKeyBlock()).isSameAs(compacted1.getRawKeyBlock()).isNotSameAs(keyBlock);
        assertThat(compacted0.getRawValueBlock()).isSameAs(compacted1.getRawValueBlock()).isNotSameAs(valueBlock);
        assertThat(((VariableWidthBlock) compacted0.getRawValueBlock()).getRawSlice()).isNotSameAs(valueSlice);

        // Verify seekKey works identically after compaction (lazily building the compact hash table).
        int p0 = compacted0.seekKeyExact(1000L);
        int p1 = compacted0.seekKeyExact(1001L);
        assertThat(p0).isEqualTo(0);
        assertThat(p1).isEqualTo(1);
        assertThat(compacted0.seekKeyExact(999999L)).isEqualTo(-1);
        assertThat(VARCHAR.getSlice(compacted0.getRawValueBlock(), compacted0.getRawOffset() + p0).toStringUtf8()).isEqualTo("v-10-0");
        assertThat(VARCHAR.getSlice(compacted0.getRawValueBlock(), compacted0.getRawOffset() + p1).toStringUtf8()).isEqualTo("v-10-1");

        int q0 = compacted1.seekKeyExact(50000L);
        int q1 = compacted1.seekKeyExact(50001L);
        assertThat(q0).isEqualTo(0);
        assertThat(q1).isEqualTo(1);
        assertThat(VARCHAR.getSlice(compacted1.getRawValueBlock(), compacted1.getRawOffset() + q0).toStringUtf8()).isEqualTo("v-500-0");
        assertThat(compacted1.getRawValueBlock().isNull(compacted1.getRawOffset() + q1)).isTrue();

        // Clearing compacted maps even after seekKey materialized their lazy hash table must restore exact emptySize.
        array.set(0, null);
        array.set(1, null);
        assertThat(array.sizeOf()).isEqualTo(emptySize);
        assertThat(array.sizeOfValues).isZero();
        assertThat(array.sizeOfCopies).isZero();
        assertThat(array.trackedObjects).isEmpty();
    }

    @Test
    public void testCompactsEmptyMapsAndSharedKeyValueBlock()
    {
        SqlMapBigArray array = new SqlMapBigArray();
        long emptySize = array.sizeOf();

        // Empty map pinning a 5 MiB backing block
        long[] hugeKeys = new long[1 << 19];
        hugeKeys[0] = 1L;
        Slice hugeSlice = Slices.allocate(5 * 1024 * 1024);
        int[] offsets = new int[hugeKeys.length + 1];
        MapBlock emptyMapBlock = MapBlock.fromKeyValueBlock(
                Optional.empty(),
                new int[] {0, 0, hugeKeys.length},
                new LongArrayBlock(hugeKeys.length, Optional.empty(), hugeKeys),
                new VariableWidthBlock(hugeKeys.length, hugeSlice, offsets, Optional.empty()),
                BIGINT_VARCHAR_MAP);

        // Non-empty map where keyBlock == valueBlock (same Block instance)
        long[] sharedData = new long[1 << 19];
        sharedData[5] = 42L;
        sharedData[6] = 43L;
        LongArrayBlock sharedKeyValueBlock = new LongArrayBlock(sharedData.length, Optional.empty(), sharedData);
        MapBlock sharedMapBlock = MapBlock.fromKeyValueBlock(
                Optional.empty(),
                new int[] {0, 5, 7, sharedData.length},
                sharedKeyValueBlock,
                sharedKeyValueBlock,
                BIGINT_BIGINT_MAP);

        array.set(0, emptyMapBlock.getMap(0));
        array.set(1, sharedMapBlock.getMap(1));

        // Run extra passes if needed so any hash bucket collision between the two backings clears.
        for (int round = 0; round < 4; round++) {
            if (round > 0) {
                long[] trigger = new long[1 << 19];
                MapBlock triggerBlock = MapBlock.fromKeyValueBlock(
                        Optional.empty(),
                        new int[] {0, 1, trigger.length},
                        new LongArrayBlock(trigger.length, Optional.empty(), trigger),
                        new LongArrayBlock(trigger.length, Optional.empty(), new long[trigger.length]),
                        BIGINT_BIGINT_MAP);
                array.set(2 + round, triggerBlock.getMap(0));
            }
            array.set(10, null);
            while (array.requiredCompactionMemory() > 0) {
                array.compact();
            }
            if (array.get(0).getRetainedSizeInBytes() < 1024 && array.get(1).getRetainedSizeInBytes() < 1024) {
                break;
            }
        }
        for (int i = 2; i <= 10; i++) {
            array.set(i, null);
        }
        assertThat(array.sizeOf()).isLessThan(emptySize + 2048);

        SqlMap compactedEmpty = array.get(0);
        assertThat(compactedEmpty.getSize()).isZero();
        assertThat(compactedEmpty.seekKeyExact(1L)).isEqualTo(-1);

        SqlMap compactedShared = array.get(1);
        assertThat(compactedShared.getSize()).isEqualTo(2);
        assertThat(compactedShared.getRawKeyBlock())
                .isSameAs(compactedShared.getRawValueBlock())
                .isNotSameAs(sharedKeyValueBlock);
        assertThat(compactedShared.seekKeyExact(42L)).isEqualTo(0);
        assertThat(compactedShared.seekKeyExact(43L)).isEqualTo(1);
        assertThat(BIGINT.getLong(compactedShared.getRawValueBlock(), compactedShared.getRawOffset() + 1)).isEqualTo(43L);

        array.set(0, null);
        array.set(1, null);
        assertThat(array.sizeOf()).isEqualTo(emptySize);
        assertThat(array.sizeOfCopies).isZero();
        assertThat(array.trackedObjects).isEmpty();
    }

    @Test
    public void testLeavesNestedAndEncodedKeyValueBlocksAlone()
    {
        SqlMapBigArray array = new SqlMapBigArray();
        long emptySize = array.sizeOf();

        int totalEntries = 1024;
        Slice keySlice = Slices.allocate(5 * 1024 * 1024);
        int[] keyOffsets = new int[totalEntries + 1];
        keySlice.setBytes(0, utf8Slice("k1"));
        Arrays.fill(keyOffsets, 1, totalEntries + 1, 2);
        VariableWidthBlock keyBlock = new VariableWidthBlock(totalEntries, keySlice, keyOffsets, Optional.empty());
        RowBlock rowValueBlock = RowBlock.fromFieldBlocks(
                totalEntries,
                new Block[] {
                        new LongArrayBlock(totalEntries, Optional.empty(), new long[totalEntries]),
                        new VariableWidthBlock(totalEntries, Slices.allocate(16), new int[totalEntries + 1], Optional.empty()),
                });
        SqlMap nestedMap = MapBlock.fromKeyValueBlock(
                Optional.empty(),
                new int[] {0, 1, totalEntries},
                keyBlock,
                rowValueBlock,
                VARCHAR_ROW_MAP).getMap(0);

        long[] hugeDict = new long[1 << 19];
        hugeDict[100] = 1001L;
        hugeDict[200] = 2002L;
        Block dictKeys = DictionaryBlock.create(2, new LongArrayBlock(hugeDict.length, Optional.empty(), hugeDict), new int[] {100, 200});
        // Flat value block paired with a dictionary key block ensures both key and value blocks are checked.
        Slice hugeValueSlice = Slices.allocate(5 * 1024 * 1024);
        hugeValueSlice.setBytes(0, utf8Slice("const"));
        Block flatValues = new VariableWidthBlock(2, hugeValueSlice, new int[] {0, 5, 5}, Optional.empty());
        SqlMap encodedMap = MapBlock.fromKeyValueBlock(
                Optional.empty(),
                new int[] {0, 2},
                dictKeys,
                flatValues,
                BIGINT_VARCHAR_MAP).getMap(0);

        SqlMap denseFlatMap = new SqlMap(
                BIGINT_BIGINT_MAP,
                HashBuildMode.DUPLICATE_NOT_CHECKED,
                new LongArrayBlock(1, Optional.empty(), new long[] {1L}),
                new LongArrayBlock(1, Optional.empty(), new long[] {2L}));

        array.set(0, nestedMap);
        array.set(1, encodedMap);
        // Adding a dense flat map alongside large non-flat maps must not trigger compaction.
        array.set(2, denseFlatMap);
        assertThat(array.requiredCompactionMemory()).isZero();

        // Trigger a pass with a sparse flat map; non-flat maps must remain untouched.
        long[] sparseKeys = new long[1 << 20];
        sparseKeys[0] = 7L;
        long[] sparseValues = new long[1 << 20];
        sparseValues[0] = 77L;
        MapBlock sparseBlock = MapBlock.fromKeyValueBlock(
                Optional.empty(),
                new int[] {0, 1, sparseKeys.length},
                new LongArrayBlock(sparseKeys.length, Optional.empty(), sparseKeys),
                new LongArrayBlock(sparseValues.length, Optional.empty(), sparseValues),
                BIGINT_BIGINT_MAP);
        array.set(3, sparseBlock.getMap(0));
        array.set(4, null);
        assertThat(array.requiredCompactionMemory()).isPositive();
        while (array.requiredCompactionMemory() > 0) {
            array.compact();
        }
        assertThat(array.get(0)).isSameAs(nestedMap);
        assertThat(array.get(1)).isSameAs(encodedMap);
        assertThat(array.get(2)).isSameAs(denseFlatMap);
        assertThat(array.get(3).getRetainedSizeInBytes()).isLessThan(1024);

        for (int i = 0; i < 4; i++) {
            array.set(i, null);
        }
        assertThat(array.sizeOf()).isEqualTo(emptySize);
        assertThat(array.sizeOfValues).isZero();
        assertThat(array.sizeOfCopies).isZero();
        assertThat(array.trackedObjects).isEmpty();
    }

    @Test
    public void testWaitsForFourTimesSharedWaste()
    {
        SqlMapBigArray array = new SqlMapBigArray();
        int blocks = 16;
        int mapsPerBlock = 280;
        int totalMaps = 1024;
        int payloadBytes = 1024;

        array.ensureCapacity((long) blocks * mapsPerBlock + 2);
        for (int blockIndex = 0; blockIndex < blocks; blockIndex++) {
            long[] keys = new long[totalMaps];
            Slice valueSlice = Slices.allocate(totalMaps * payloadBytes);
            int[] valueOffsets = new int[totalMaps + 1];
            int[] mapOffsets = new int[totalMaps + 1];
            for (int i = 0; i < totalMaps; i++) {
                keys[i] = i;
                valueOffsets[i + 1] = (i + 1) * payloadBytes;
                mapOffsets[i + 1] = i + 1;
            }
            MapBlock mapBlock = MapBlock.fromKeyValueBlock(
                    Optional.empty(),
                    mapOffsets,
                    new LongArrayBlock(totalMaps, Optional.empty(), keys),
                    new VariableWidthBlock(totalMaps, valueSlice, valueOffsets, Optional.empty()),
                    BIGINT_VARCHAR_MAP);
            for (int map = 0; map < mapsPerBlock; map++) {
                array.set((long) blockIndex * mapsPerBlock + map, mapBlock.getMap(map));
            }
        }
        // ~16 MiB shared for ~5.0 MiB estimated copy bytes (~3.3x) stays below the 4x threshold.
        assertThat(array.requiredCompactionMemory()).isZero();

        // Removing 100 maps per block keeps all ~16 MiB live while raising the ratio above 4x.
        for (int blockIndex = 0; blockIndex < blocks; blockIndex++) {
            for (int map = 0; map < 100; map++) {
                array.set((long) blockIndex * mapsPerBlock + map, null);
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
    public void testLeavesAlreadyCompactAndDenseMapsAlone()
    {
        SqlMapBigArray array = new SqlMapBigArray();
        SqlMap[] compactMaps = new SqlMap[5000];
        // Dense multi-map backing (~50% live, well below the 4x threshold)
        int denseCount = 512;
        int denseTotal = 1024;
        long[] denseKeys = new long[denseTotal];
        long[] denseVals = new long[denseTotal];
        int[] denseOffsets = new int[denseTotal + 1];
        for (int i = 0; i < denseTotal; i++) {
            denseKeys[i] = i;
            denseVals[i] = i * 3L;
            denseOffsets[i + 1] = i + 1;
        }
        MapBlock denseBlock = MapBlock.fromKeyValueBlock(
                Optional.empty(),
                denseOffsets,
                new LongArrayBlock(denseTotal, Optional.empty(), denseKeys),
                new LongArrayBlock(denseTotal, Optional.empty(), denseVals),
                BIGINT_BIGINT_MAP);
        SqlMap[] denseMaps = new SqlMap[denseCount];

        long baseDense = compactMaps.length;
        long baseSparse = baseDense + denseCount;
        array.ensureCapacity(baseSparse + 8);
        for (int i = 0; i < compactMaps.length; i++) {
            Block keys = new LongArrayBlock(1, Optional.empty(), new long[] {i});
            Block values = new LongArrayBlock(1, Optional.empty(), new long[] {i * 2L});
            compactMaps[i] = new SqlMap(BIGINT_BIGINT_MAP, HashBuildMode.DUPLICATE_NOT_CHECKED, keys, values);
            array.set(i, compactMaps[i]);
        }
        for (int i = 0; i < denseCount; i++) {
            denseMaps[i] = denseBlock.getMap(i);
            array.set(baseDense + i, denseMaps[i]);
        }
        // Already-compact 1-map inputs and dense maps must never trigger a compaction pass.
        assertThat(array.requiredCompactionMemory()).isZero();

        // Trigger compaction passes with a sparse map; compact and dense maps must remain untouched.
        long[] hugeKeys = new long[1 << 20];
        hugeKeys[0] = 7L;
        long[] hugeVals = new long[1 << 20];
        hugeVals[0] = 77L;
        MapBlock sparseBlock = MapBlock.fromKeyValueBlock(
                Optional.empty(),
                new int[] {0, 1, hugeKeys.length},
                new LongArrayBlock(hugeKeys.length, Optional.empty(), hugeKeys),
                new LongArrayBlock(hugeVals.length, Optional.empty(), hugeVals),
                BIGINT_BIGINT_MAP);
        array.set(baseSparse, sparseBlock.getMap(0));

        // Run extra passes if needed so any hash bucket collision between the dense and sparse backings clears.
        for (int round = 0; round < 4; round++) {
            if (round > 0) {
                long[] trigger = new long[1 << 20];
                MapBlock triggerBlock = MapBlock.fromKeyValueBlock(
                        Optional.empty(),
                        new int[] {0, 1, trigger.length},
                        new LongArrayBlock(trigger.length, Optional.empty(), trigger),
                        new LongArrayBlock(trigger.length, Optional.empty(), new long[trigger.length]),
                        BIGINT_BIGINT_MAP);
                array.set(baseSparse + round, triggerBlock.getMap(0));
            }
            array.set(baseSparse + 5, null);
            while (array.requiredCompactionMemory() > 0) {
                array.compact();
            }
            if (array.get(baseSparse).getRetainedSizeInBytes() < 1024) {
                break;
            }
        }
        for (int i = 0; i < compactMaps.length; i++) {
            assertThat(array.get(i)).isSameAs(compactMaps[i]);
        }
        for (int i = 0; i < denseCount; i++) {
            assertThat(array.get(baseDense + i)).isSameAs(denseMaps[i]);
        }
        assertThat(array.get(baseSparse).getRetainedSizeInBytes()).isLessThan(1024);
    }

    @Test
    public void testLeavesSharedValueBlockOutsideBucketAndLatestBackingAlone()
    {
        SqlMapBigArray array = new SqlMapBigArray();
        // Distinct large key blocks put mapA and mapB into separate buckets, so canReplaceParts
        // must reject both buckets because sharedValueBlock is referenced outside each bucket.
        LongArrayBlock largeKeysA = new LongArrayBlock(1 << 20, Optional.empty(), new long[1 << 20]);
        LongArrayBlock largeKeysB = new LongArrayBlock(1 << 20, Optional.empty(), new long[1 << 20]);
        LongArrayBlock sharedValues = new LongArrayBlock(1 << 20, Optional.empty(), new long[1 << 20]);

        SqlMap mapA = MapBlock.fromKeyValueBlock(Optional.empty(), new int[] {0, 1, 1 << 20}, largeKeysA, sharedValues, BIGINT_BIGINT_MAP).getMap(0);
        SqlMap mapB = MapBlock.fromKeyValueBlock(Optional.empty(), new int[] {0, 1, 1 << 20}, largeKeysB, sharedValues, BIGINT_BIGINT_MAP).getMap(0);
        array.set(0, mapA);
        array.set(1, mapB);

        LongArrayBlock latestKeys = new LongArrayBlock(1 << 19, Optional.empty(), new long[1 << 19]);
        LongArrayBlock latestVals = new LongArrayBlock(1 << 19, Optional.empty(), new long[1 << 19]);
        SqlMap latestMap = MapBlock.fromKeyValueBlock(Optional.empty(), new int[] {0, 1, 1 << 19}, latestKeys, latestVals, BIGINT_BIGINT_MAP).getMap(0);
        array.set(2, latestMap);

        long before = array.sizeOf();
        assertThat(array.requiredCompactionMemory()).isPositive();
        array.compact();
        assertThat(array.sizeOf()).isEqualTo(before);
        assertThat(array.requiredCompactionMemory()).isZero();
        assertThat(array.get(0)).isSameAs(mapA);
        assertThat(array.get(1)).isSameAs(mapB);
        assertThat(array.get(2)).isSameAs(latestMap);

        // Run additional independent passes so canReplaceParts is reliably reached even if
        // largeKeysA and largeKeysB collided in the first pass.
        for (int round = 0; round < 3; round++) {
            LongArrayBlock triggerKeys = new LongArrayBlock(1 << 20, Optional.empty(), new long[1 << 20]);
            LongArrayBlock triggerVals = new LongArrayBlock(1 << 20, Optional.empty(), new long[1 << 20]);
            array.set(3, MapBlock.fromKeyValueBlock(Optional.empty(), new int[] {0, 1, 1 << 20}, triggerKeys, triggerVals, BIGINT_BIGINT_MAP).getMap(0));
            array.set(4, null);
            assertThat(array.requiredCompactionMemory()).isPositive();
            while (array.requiredCompactionMemory() > 0) {
                array.compact();
            }
            array.set(3, null);
            assertThat(array.get(0)).isSameAs(mapA);
            assertThat(array.get(1)).isSameAs(mapB);
        }
    }

    @Test
    public void testLazyHashTableMaterializedBeforeCompactionAndRemoval()
    {
        SqlMapBigArray array = new SqlMapBigArray();
        long emptySize = array.sizeOf();

        long[] hugeKeys = new long[1 << 19];
        for (int i = 0; i < hugeKeys.length; i++) {
            hugeKeys[i] = i + 55L;
        }
        long[] hugeVals = new long[1 << 19];
        hugeVals[0] = 550L;
        hugeVals[1] = 560L;
        MapBlock mapBlock = MapBlock.fromKeyValueBlock(
                Optional.empty(),
                new int[] {0, 1, 2, hugeKeys.length},
                new LongArrayBlock(hugeKeys.length, Optional.empty(), hugeKeys),
                new LongArrayBlock(hugeVals.length, Optional.empty(), hugeVals),
                BIGINT_BIGINT_MAP);

        // Store mapA before hash table materialization, build hash tables, then store mapB from the same MapBlock.
        // MapHashTables reports constant retained size upfront, so building hash tables keeps size accounting exact.
        SqlMap mapA = mapBlock.getMap(0);
        SqlMap mapB = mapBlock.getMap(1);
        array.set(0, mapA);
        long sizeAfterColdA = array.sizeOf();
        assertThat(array.get(0).seekKeyExact(55L)).isZero();
        array.set(1, mapB);
        assertThat(array.sizeOf()).isEqualTo(sizeAfterColdA + instanceSize(SqlMap.class));

        // Removing mapA leaves mapB and its shared MapHashTables charged.
        array.set(0, null);
        assertThat(array.sizeOf()).isEqualTo(sizeAfterColdA);

        // Clearing the last map releases its tracked parts.
        array.set(1, null);
        assertThat(array.sizeOf()).isEqualTo(emptySize);
        assertThat(array.sizeOfValues).isZero();
        assertThat(array.sizeOfCopies).isZero();
        assertThat(array.trackedObjects).isEmpty();

        // Compact a bucket containing both a map inserted before and a map inserted after hash table build.
        MapBlock mixedBlock = MapBlock.fromKeyValueBlock(
                Optional.empty(),
                new int[] {0, 1, 2, hugeKeys.length},
                new LongArrayBlock(hugeKeys.length, Optional.empty(), hugeKeys),
                new LongArrayBlock(hugeVals.length, Optional.empty(), hugeVals),
                BIGINT_BIGINT_MAP);
        SqlMap coldMap = mixedBlock.getMap(0);
        SqlMap hotMap = mixedBlock.getMap(1);
        array.set(0, coldMap);
        assertThat(array.get(0).seekKeyExact(55L)).isZero();
        array.set(1, hotMap);
        array.set(2, null);

        assertThat(array.requiredCompactionMemory()).isPositive();
        array.compact();
        assertThat(array.requiredCompactionMemory()).isZero();
        assertThat(array.get(0).seekKeyExact(55L)).isZero();
        assertThat(array.get(1).seekKeyExact(56L)).isZero();
        assertThat(array.sizeOf()).isLessThan(emptySize + 2048);

        array.set(0, null);
        array.set(1, null);
        assertThat(array.sizeOf()).isEqualTo(emptySize);
        assertThat(array.sizeOfValues).isZero();
        assertThat(array.sizeOfCopies).isZero();
        assertThat(array.trackedObjects).isEmpty();
    }

    @Test
    public void testReplacementsBetweenBatches()
    {
        SqlMapBigArray array = new SqlMapBigArray();
        long emptySize = array.sizeOf();
        for (int round = 0; round < 3; round++) {
            for (int group = 0; group < 60; group++) {
                Slice valueSlice = Slices.allocate(1024 * 1024);
                byte[] payload = new byte[128 * 1024];
                payload[0] = (byte) (round + group);
                valueSlice.setBytes(0, payload);
                MapBlock mapBlock = MapBlock.fromKeyValueBlock(
                        Optional.empty(),
                        new int[] {0, 1, 2},
                        new LongArrayBlock(2, Optional.empty(), new long[] {group, group + 1000L}),
                        new VariableWidthBlock(2, valueSlice, new int[] {0, payload.length, payload.length}, Optional.empty()),
                        BIGINT_VARCHAR_MAP);
                array.set(group, mapBlock.getMap(0));
            }
            long before = array.sizeOf();
            assertThat(array.requiredCompactionMemory()).isBetween(4L << 20, 5L << 20);
            array.compact();
            assertThat(array.sizeOf()).isLessThan(before);
            assertThat(array.requiredCompactionMemory()).isPositive();

            for (int group = 0; group < 60; group += 4) {
                array.set(group, null);
                array.set(group + 1, new SqlMap(
                        BIGINT_BIGINT_MAP,
                        HashBuildMode.DUPLICATE_NOT_CHECKED,
                        new LongArrayBlock(1, Optional.empty(), new long[] {-1L}),
                        new LongArrayBlock(1, Optional.empty(), new long[] {-2L})));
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
                    SqlMap replaced = array.get(group);
                    assertThat(replaced.seekKeyExact(-1L)).isZero();
                    assertThat(BIGINT.getLong(replaced.getRawValueBlock(), replaced.getRawOffset())).isEqualTo(-2L);
                }
                else {
                    SqlMap map = array.get(group);
                    int keyPos = map.seekKeyExact(group);
                    assertThat(keyPos).isZero();
                    assertThat(VARCHAR.getSlice(map.getRawValueBlock(), map.getRawOffset() + keyPos).getByte(0))
                            .isEqualTo((byte) (round + group));
                }
            }
        }

        for (int group = 0; group < 60; group++) {
            array.set(group, null);
        }
        assertThat(array.sizeOf()).isEqualTo(emptySize);
        assertThat(array.sizeOfValues).isZero();
        assertThat(array.sizeOfCopies).isZero();
        assertThat(array.trackedObjects).isEmpty();
    }

    @Test
    public void testCompactsBackingsSplitAcrossWindows()
    {
        SqlMapBigArray array = new SqlMapBigArray();
        array.ensureCapacity(1_500_000);
        LongArrayBlock[] originalKeys = new LongArrayBlock[16];
        for (int index = 0; index < originalKeys.length; index++) {
            long[] keys = new long[1 << 20];
            // Distinct filler keys prevent quadratic probing if a backing stays uncompacted due to collision.
            for (int i = 0; i < keys.length; i++) {
                keys[i] = i + 1_000_000L;
            }
            keys[0] = index * 2L;
            keys[10] = index * 2L + 1;
            long[] vals = new long[1 << 20];
            vals[0] = index * 20L;
            vals[10] = index * 20L + 1;
            LongArrayBlock keyBlock = new LongArrayBlock(keys.length, Optional.empty(), keys);
            LongArrayBlock valueBlock = new LongArrayBlock(vals.length, Optional.empty(), vals);
            originalKeys[index] = keyBlock;
            MapBlock mapBlock = MapBlock.fromKeyValueBlock(
                    Optional.empty(),
                    new int[] {0, 1, 10, 11, keys.length},
                    keyBlock,
                    valueBlock,
                    BIGINT_BIGINT_MAP);
            array.set(index, mapBlock.getMap(0));
            array.set(1_400_000L + index, mapBlock.getMap(2));
        }
        // Clear the latest-backing pin so all 16 backings are eligible.
        array.set(1_499_999, null);
        assertThat(array.requiredCompactionMemory()).isPositive();
        while (array.requiredCompactionMemory() > 0) {
            array.compact();
        }

        int moved = 0;
        for (int index = 0; index < originalKeys.length; index++) {
            SqlMap first = array.get(index);
            SqlMap second = array.get(1_400_000L + index);
            assertThat(first.getRawKeyBlock()).isSameAs(second.getRawKeyBlock());
            assertThat(first.seekKeyExact(index * 2L)).isZero();
            assertThat(BIGINT.getLong(first.getRawValueBlock(), first.getRawOffset())).isEqualTo(index * 20L);
            assertThat(second.seekKeyExact(index * 2L + 1)).isZero();
            assertThat(BIGINT.getLong(second.getRawValueBlock(), second.getRawOffset())).isEqualTo(index * 20L + 1);
            if (first.getRawKeyBlock() != originalKeys[index]) {
                moved++;
            }
        }
        assertThat(moved).isGreaterThanOrEqualTo(14);
    }
}
