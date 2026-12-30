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

package io.trino.block;

import io.trino.array.BlockBigArray;
import io.trino.array.ReferenceCountMap;
import io.trino.array.SqlMapBigArray;
import io.trino.array.SqlRowBigArray;
import io.trino.spi.block.ArrayBlock;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.ByteArrayBlock;
import io.trino.spi.block.DuplicateMapKeyException;
import io.trino.spi.block.MapBlock;
import io.trino.spi.block.MapBlockBuilder;
import io.trino.spi.block.SqlMap;
import io.trino.spi.block.SqlRow;
import io.trino.spi.type.MapType;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;

import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.block.BlockAssertions.toValidityArray;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.util.StructuralTestUtil.mapType;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestMapBlock
        extends AbstractTestBlock
{
    @Test
    public void test()
    {
        testWith(createTestMap(9, 3, 4, 0, 8, 0, 6, 5));
    }

    @Test
    public void testCompactBlock()
    {
        Block emptyBlock = new ByteArrayBlock(0, Optional.empty(), new byte[0]);
        Block compactKeyBlock = new ByteArrayBlock(16, Optional.empty(), createExpectedValue(16).getBytes());
        Block compactValueBlock = new ByteArrayBlock(16, Optional.empty(), createExpectedValue(16).getBytes());
        Block inCompactKeyBlock = new ByteArrayBlock(16, Optional.empty(), createExpectedValue(17).getBytes());
        Block inCompactValueBlock = new ByteArrayBlock(16, Optional.empty(), createExpectedValue(17).getBytes());
        int[] offsets = {0, 1, 1, 2, 4, 8, 16};
        boolean[] mapIsNull = {false, true, false, false, false, false};
        long[] valueIsValid = toValidityArray(mapIsNull);

        testCompactBlock(mapType(TINYINT, TINYINT).createBlockFromKeyValue(Optional.empty(), new int[1], emptyBlock, emptyBlock));
        testCompactBlock(mapType(TINYINT, TINYINT).createBlockFromKeyValue(Optional.of(valueIsValid), offsets, compactKeyBlock, compactValueBlock));
        // TODO: Add test case for a sliced MapBlock

        // underlying key/value block is not compact
        testNotCompactBlock(mapType(TINYINT, TINYINT).createBlockFromKeyValue(Optional.of(valueIsValid), offsets, inCompactKeyBlock, inCompactValueBlock));
    }

    @Test
    public void testLazyHashTableBuildOverBlockRegion()
    {
        assertLazyHashTableBuildOverBlockRegion(createTestMap(9, 3, 4, 0, 8, 0, 6, 5));
        assertLazyHashTableBuildOverBlockRegion(alternatingNullValues(createTestMap(9, 3, 4, 0, 8, 0, 6, 5)));
    }

    private void assertLazyHashTableBuildOverBlockRegion(Map<String, Long>[] testValues)
    {
        testLazyGetPositionsHashTable(testValues);
        testLazyBeginningGetRegionHashTable(testValues);
        testLazyMiddleGetRegionHashTable(testValues);
        testLazyEndGetRegionHashTable(testValues);
    }

    private void testLazyGetPositionsHashTable(Map<String, Long>[] testValues)
    {
        MapBlock block = createBlockWithValuesFromKeyValueBlock(testValues);
        assertThat(block.isHashTablesPresent()).isFalse();

        int[] testPositions = {7, 1, 5, 2, 3, 7};
        Block prefix = block.getPositions(testPositions, 0, testPositions.length);

        assertThat(block.isHashTablesPresent()).isFalse();

        assertBlock(prefix, getArrayPositions(testValues, testPositions));

        assertThat(block.isHashTablesPresent()).isTrue();
    }

    private static Map<String, Long>[] getArrayPositions(Map<String, Long>[] testPositions, int[] positions)
    {
        @SuppressWarnings({"rawtypes", "unchecked"})
        Map<String, Long>[] values = new Map[positions.length];
        for (int i = 0; i < positions.length; i++) {
            values[i] = testPositions[positions[i]];
        }
        return values;
    }

    private void testLazyBeginningGetRegionHashTable(Map<String, Long>[] testValues)
    {
        MapBlock block = createBlockWithValuesFromKeyValueBlock(testValues);
        assertThat(block.isHashTablesPresent()).isFalse();

        MapBlock prefix = (MapBlock) block.getRegion(0, 4);

        assertThat(block.isHashTablesPresent()).isFalse();
        assertThat(prefix.isHashTablesPresent()).isFalse();

        assertBlock(prefix, Arrays.copyOfRange(testValues, 0, 4));

        assertThat(block.isHashTablesPresent()).isTrue();
        assertThat(prefix.isHashTablesPresent()).isTrue();

        MapBlock midSection = (MapBlock) block.getRegion(2, 4);
        assertThat(midSection.isHashTablesPresent()).isTrue();
        assertBlock(midSection, Arrays.copyOfRange(testValues, 2, 6));

        MapBlock suffix = (MapBlock) block.getRegion(4, 4);
        assertThat(suffix.isHashTablesPresent()).isTrue();
        assertBlock(suffix, Arrays.copyOfRange(testValues, 4, 8));
    }

    private void testLazyMiddleGetRegionHashTable(Map<String, Long>[] testValues)
    {
        MapBlock block = createBlockWithValuesFromKeyValueBlock(testValues);

        MapBlock midSection = (MapBlock) block.getRegion(2, 4);

        assertThat(block.isHashTablesPresent()).isFalse();
        assertThat(midSection.isHashTablesPresent()).isFalse();

        assertBlock(midSection, Arrays.copyOfRange(testValues, 2, 6));

        assertThat(block.isHashTablesPresent()).isTrue();
        assertThat(midSection.isHashTablesPresent()).isTrue();

        MapBlock prefix = (MapBlock) block.getRegion(0, 4);
        assertThat(prefix.isHashTablesPresent()).isTrue();
        assertBlock(prefix, Arrays.copyOfRange(testValues, 0, 4));

        MapBlock suffix = (MapBlock) block.getRegion(4, 4);
        assertThat(suffix.isHashTablesPresent()).isTrue();
        assertBlock(suffix, Arrays.copyOfRange(testValues, 4, 8));
    }

    private void testLazyEndGetRegionHashTable(Map<String, Long>[] testValues)
    {
        MapBlock block = createBlockWithValuesFromKeyValueBlock(testValues);

        MapBlock suffix = (MapBlock) block.getRegion(4, 4);

        assertThat(block.isHashTablesPresent()).isFalse();
        assertThat(suffix.isHashTablesPresent()).isFalse();

        assertBlock(suffix, Arrays.copyOfRange(testValues, 4, 8));

        assertThat(block.isHashTablesPresent()).isTrue();
        assertThat(suffix.isHashTablesPresent()).isTrue();

        MapBlock prefix = (MapBlock) block.getRegion(0, 4);
        assertThat(prefix.isHashTablesPresent()).isTrue();
        assertBlock(prefix, Arrays.copyOfRange(testValues, 0, 4));

        MapBlock midSection = (MapBlock) block.getRegion(2, 4);
        assertThat(midSection.isHashTablesPresent()).isTrue();
        assertBlock(midSection, Arrays.copyOfRange(testValues, 2, 6));
    }

    @Test
    public void testLazyHashTableBuildOverCopyWithAppendedNull()
    {
        assertLazyHashTableBuildOverCopyWithAppendedNull(createTestMap(9, 3, 4, 0, 8, 0, 6, 5));
        assertLazyHashTableBuildOverCopyWithAppendedNull(alternatingNullValues(createTestMap(9, 3, 4, 0, 8, 0, 6, 5)));
    }

    private void assertLazyHashTableBuildOverCopyWithAppendedNull(Map<String, Long>[] testValues)
    {
        assertLazyHashTableBuildOverCopyWithAppendedNull(testValues, 0, 2);
        assertLazyHashTableBuildOverCopyWithAppendedNull(testValues, 0, testValues.length - 1);
        assertLazyHashTableBuildOverCopyWithAppendedNull(testValues, 2, 4);
        assertLazyHashTableBuildOverCopyWithAppendedNull(testValues, testValues.length - 2, 2);
    }

    private void assertLazyHashTableBuildOverCopyWithAppendedNull(Map<String, Long>[] testValues, int position, int length)
    {
        Map<String, Long>[] expectedCopy = Arrays.copyOf(Arrays.copyOfRange(testValues, position, position + length), length + 1);

        // the copy builds its hash tables before the block
        MapBlock block = createBlockWithValuesFromKeyValueBlock(testValues);
        MapBlock copy = block.getRegion(position, length).copyWithAppendedNull();
        assertThat(copy.isHashTablesPresent()).isFalse();
        assertBlock(copy, expectedCopy);
        assertBlock(block, testValues);

        // the block builds its hash tables before the copy
        block = createBlockWithValuesFromKeyValueBlock(testValues);
        copy = block.getRegion(position, length).copyWithAppendedNull();
        assertBlock(block, testValues);
        assertBlock(copy, expectedCopy);
    }

    private static Map<String, Long>[] createTestMap(int... entryCounts)
    {
        @SuppressWarnings({"rawtypes", "unchecked"})
        Map<String, Long>[] result = new Map[entryCounts.length];
        for (int rowNumber = 0; rowNumber < entryCounts.length; rowNumber++) {
            int entryCount = entryCounts[rowNumber];
            Map<String, Long> map = new HashMap<>();
            for (int entryNumber = 0; entryNumber < entryCount; entryNumber++) {
                map.put("key" + entryNumber, entryNumber == 5 ? null : rowNumber * 100L + entryNumber);
            }
            result[rowNumber] = map;
        }
        return result;
    }

    private void testWith(Map<String, Long>[] expectedValues)
    {
        BlockBuilder blockBuilder = createBlockBuilderWithValues(expectedValues);

        assertBlock(blockBuilder.build(), expectedValues);
        assertBlockFilteredPositions(expectedValues, blockBuilder.build(), 0, 1, 3, 4, 7);
        assertBlockFilteredPositions(expectedValues, blockBuilder.build(), 2, 3, 5, 6);

        Block block = createBlockWithValuesFromKeyValueBlock(expectedValues);
        assertThat(block.mayHaveNull()).isFalse();

        assertBlock(block, expectedValues);
        assertBlockFilteredPositions(expectedValues, block, 0, 1, 3, 4, 7);
        assertBlockFilteredPositions(expectedValues, block, 2, 3, 5, 6);

        Map<String, Long>[] expectedValuesWithNull = alternatingNullValues(expectedValues);
        BlockBuilder blockBuilderWithNull = createBlockBuilderWithValues(expectedValuesWithNull);

        assertBlock(blockBuilderWithNull.build(), expectedValuesWithNull);
        assertBlockFilteredPositions(expectedValuesWithNull, blockBuilderWithNull.build(), 0, 1, 5, 6, 7, 10, 11, 12, 15);
        assertBlockFilteredPositions(expectedValuesWithNull, blockBuilderWithNull.build(), 2, 3, 4, 9, 13, 14);

        Block blockWithNull = createBlockWithValuesFromKeyValueBlock(expectedValuesWithNull);
        assertThat(blockWithNull.mayHaveNull()).isTrue();

        assertBlock(blockWithNull, expectedValuesWithNull);
        assertBlockFilteredPositions(expectedValuesWithNull, blockWithNull, 0, 1, 5, 6, 7, 10, 11, 12, 15);
        assertBlockFilteredPositions(expectedValuesWithNull, blockWithNull, 2, 3, 4, 9, 13, 14);
    }

    private BlockBuilder createBlockBuilderWithValues(Map<String, Long>[] maps)
    {
        MapType mapType = mapType(VARCHAR, BIGINT);
        MapBlockBuilder mapBlockBuilder = mapType.createBlockBuilder(null, 1);
        for (Map<String, Long> map : maps) {
            createBlockBuilderWithValues(map, mapBlockBuilder);
        }
        return mapBlockBuilder;
    }

    private MapBlock createBlockWithValuesFromKeyValueBlock(Map<String, Long>[] maps)
    {
        List<String> keys = new ArrayList<>();
        List<Long> values = new ArrayList<>();
        int[] offsets = new int[maps.length + 1];
        boolean[] mapIsNull = new boolean[maps.length];
        boolean hasNullValue = false;
        for (int i = 0; i < maps.length; i++) {
            Map<String, Long> map = maps[i];
            boolean isNull = map == null;
            mapIsNull[i] = isNull;
            hasNullValue |= isNull;
            if (map == null) {
                offsets[i + 1] = offsets[i];
            }
            else {
                for (Entry<String, Long> entry : map.entrySet()) {
                    keys.add(entry.getKey());
                    values.add(entry.getValue());
                }
                offsets[i + 1] = offsets[i] + map.size();
            }
        }
        return (MapBlock) mapType(VARCHAR, BIGINT).createBlockFromKeyValue(
                hasNullValue ? Optional.of(toValidityArray(mapIsNull)) : Optional.empty(),
                offsets,
                createStringsBlock(keys),
                createLongsBlock(values));
    }

    private void createBlockBuilderWithValues(Map<String, Long> map, MapBlockBuilder mapBlockBuilder)
    {
        if (map == null) {
            mapBlockBuilder.appendNull();
        }
        else {
            mapBlockBuilder.buildEntry((keyBuilder, valueBuilder) -> {
                for (Entry<String, Long> entry : map.entrySet()) {
                    VARCHAR.writeSlice(keyBuilder, utf8Slice(entry.getKey()));
                    if (entry.getValue() == null) {
                        valueBuilder.appendNull();
                    }
                    else {
                        BIGINT.writeLong(valueBuilder, entry.getValue());
                    }
                }
            });
        }
    }

    @Override
    protected <T> void assertPositionValue(Block mapBlock, int position, T expectedValue)
    {
        if (expectedValue == null) {
            assertThat(mapBlock.isNull(position)).isTrue();
            return;
        }

        Map<String, Long> map = (Map<String, Long>) expectedValue;
        MapType mapType = mapType(VARCHAR, BIGINT);

        assertThat(mapBlock.isNull(position)).isFalse();
        SqlMap sqlMap = mapType.getObject(mapBlock, position);
        int rawOffset = sqlMap.getRawOffset();
        Block rawKeyBlock = sqlMap.getRawKeyBlock();
        Block rawValueBlock = sqlMap.getRawValueBlock();
        assertThat(sqlMap.getSize()).isEqualTo(map.size());

        // Test new/hash-index access: assert inserted keys
        for (Entry<String, Long> entry : map.entrySet()) {
            int index = sqlMap.seekKey(utf8Slice(entry.getKey()));
            assertThat(index)
                    .isNotEqualTo(-1);
            if (entry.getValue() == null) {
                assertThat(rawValueBlock.isNull(rawOffset + index)).isTrue();
            }
            else {
                assertThat(rawValueBlock.isNull(rawOffset + index)).isFalse();
                assertThat(BIGINT.getLong(rawValueBlock, rawOffset + index)).isEqualTo((long) entry.getValue());
            }
        }
        // Test new/hash-index access: assert non-existent keys
        for (int i = 0; i < 10; i++) {
            assertThat(sqlMap.seekKey(utf8Slice("not-inserted-" + i))).isEqualTo(-1);
        }

        // Test legacy/iterative access
        for (int i = 0; i < sqlMap.getSize(); i++) {
            String actualKey = VARCHAR.getSlice(rawKeyBlock, rawOffset + i).toStringUtf8();
            Long actualValue;
            if (rawValueBlock.isNull(rawOffset + i)) {
                actualValue = null;
            }
            else {
                actualValue = BIGINT.getLong(rawValueBlock, rawOffset + i);
            }
            assertThat(map).containsEntry(actualKey, actualValue);
        }
    }

    @Test
    public void testStrict()
    {
        MapType mapType = mapType(BIGINT, BIGINT);
        MapBlockBuilder mapBlockBuilder = mapType.createBlockBuilder(null, 1);
        mapBlockBuilder.strict();

        // Add 100 maps with only one entry but the same key
        for (int i = 0; i < 100; i++) {
            mapBlockBuilder.buildEntry((keyBuilder, valueBuilder) -> {
                BIGINT.writeLong(keyBuilder, 1);
                BIGINT.writeLong(valueBuilder, -1);
            });
        }
        mapBlockBuilder.build();

        mapBlockBuilder.buildEntry((keyBuilder, valueBuilder) -> {
            // Add 50 keys so we get some chance to get hash conflict
            // The purpose of this test is to make sure offset is calculated correctly in MapBlockBuilder.closeEntryStrict()
            for (int i = 0; i < 50; i++) {
                BIGINT.writeLong(keyBuilder, i);
                BIGINT.writeLong(valueBuilder, -1);
            }
        });
        mapBlockBuilder.build();

        // map block builder does not check for problems until the block is built
        mapBlockBuilder.buildEntry((keyBuilder, valueBuilder) -> {
            for (int i = 0; i < 2; i++) {
                BIGINT.writeLong(keyBuilder, 99);
                BIGINT.writeLong(valueBuilder, -1);
            }
        });
        assertThatThrownBy(mapBlockBuilder::build)
                .isInstanceOf(DuplicateMapKeyException.class)
                .hasMessage("Duplicate map keys are not allowed");
    }

    @Test
    public void testEstimatedDataSizeForStats()
    {
        Map<String, Long>[] expectedValues = alternatingNullValues(createTestMap(9, 3, 4, 0, 8, 0, 6, 5));
        BlockBuilder blockBuilder = createBlockBuilderWithValues(expectedValues);
        Block block = blockBuilder.build();
        assertThat(block.getPositionCount()).isEqualTo(expectedValues.length);
        for (int i = 0; i < block.getPositionCount(); i++) {
            int expectedSize = getExpectedEstimatedDataSize(expectedValues[i]);
            assertThat(block.getEstimatedDataSizeForStats(i)).isEqualTo(expectedSize);
        }
    }

    @Test
    public void testMapRegionsWithLazyHashTablesInReferenceCountMap()
    {
        Map<String, Long>[] expectedValues = createTestMap(3, 4, 2, 5);
        MapBlock mapBlock = (MapBlock) createBlockBuilderWithValues(expectedValues).build();
        assertThat(mapBlock.isHashTablesPresent()).isFalse();

        MapBlock firstRegion = mapBlock.getRegion(0, 2);
        MapBlock secondRegion = mapBlock.getRegion(2, 2);

        // Cold MapBlock region stored in BlockBigArray, warmed by lookup, then cleared: sizeOf() must return to initialSize
        BlockBigArray bigArray = new BlockBigArray();
        bigArray.ensureCapacity(2);
        long initialBigArraySize = bigArray.sizeOf();
        bigArray.set(0, firstRegion);
        long sizeWithColdRegion = bigArray.sizeOf();
        assertThat(firstRegion.getMap(0).seekKey(utf8Slice("key0"))).isNotEqualTo(-1);
        assertThat(firstRegion.isHashTablesPresent()).isTrue();
        assertThat(secondRegion.isHashTablesPresent()).isTrue();
        bigArray.set(0, null);
        assertThat(bigArray.sizeOf()).isEqualTo(initialBigArraySize);

        // Warmed regions sharing MapHashTables count shared parts once and return sizeOf() to initialSize on clear
        bigArray.set(0, firstRegion);
        assertThat(bigArray.sizeOf()).isEqualTo(sizeWithColdRegion);
        bigArray.set(1, secondRegion);
        assertThat(bigArray.sizeOf() - sizeWithColdRegion).isEqualTo(instanceSize(MapBlock.class));
        bigArray.set(0, null);
        bigArray.set(1, null);
        assertThat(bigArray.sizeOf()).isEqualTo(initialBigArraySize);

        // Cold SqlMap stored in SqlMapBigArray, warmed by lookup, then cleared: sizeOf() must return to initialSize
        MapBlock coldForSqlMap = (MapBlock) createBlockBuilderWithValues(expectedValues).build();
        assertThat(coldForSqlMap.isHashTablesPresent()).isFalse();
        SqlMap coldSqlMap = coldForSqlMap.getMap(0);
        SqlMapBigArray sqlMapBigArray = new SqlMapBigArray();
        sqlMapBigArray.ensureCapacity(1);
        long initialSqlMapArraySize = sqlMapBigArray.sizeOf();
        sqlMapBigArray.set(0, coldSqlMap);
        assertThat(coldSqlMap.seekKey(utf8Slice("key0"))).isNotEqualTo(-1);
        assertThat(coldForSqlMap.isHashTablesPresent()).isTrue();
        sqlMapBigArray.set(0, null);
        assertThat(sqlMapBigArray.sizeOf()).isEqualTo(initialSqlMapArraySize);

        // Cold SqlRow with direct MapBlock and ArrayBlock(MapBlock) fields stored in SqlRowBigArray, warmed, then cleared
        MapBlock coldForRow = (MapBlock) createBlockBuilderWithValues(expectedValues).build();
        ArrayBlock coldArrayOfMap = ArrayBlock.fromElementBlock(1, Optional.empty(), new int[] {0, coldForRow.getPositionCount()}, coldForRow);
        assertThat(coldForRow.isHashTablesPresent()).isFalse();
        SqlRow coldSqlRow = new SqlRow(0, new Block[] {coldForRow, coldArrayOfMap});
        SqlRowBigArray sqlRowBigArray = new SqlRowBigArray();
        sqlRowBigArray.ensureCapacity(1);
        long initialSqlRowArraySize = sqlRowBigArray.sizeOf();
        sqlRowBigArray.set(0, coldSqlRow);
        assertThat(coldForRow.getMap(0).seekKey(utf8Slice("key0"))).isNotEqualTo(-1);
        assertThat(coldForRow.isHashTablesPresent()).isTrue();
        sqlRowBigArray.set(0, null);
        assertThat(sqlRowBigArray.sizeOf()).isEqualTo(initialSqlRowArraySize);

        // ReferenceCountMap tracking keys stay stable across lazy build
        MapBlock coldForRefCount = (MapBlock) createBlockBuilderWithValues(expectedValues).build();
        ReferenceCountMap referenceCountMap = new ReferenceCountMap();
        coldForRefCount.retainedBytesForEachPart((part, _) -> referenceCountMap.incrementAndGet(part));
        assertThat(coldForRefCount.getMap(0).seekKey(utf8Slice("key0"))).isNotEqualTo(-1);
        coldForRefCount.retainedBytesForEachPart((part, _) -> assertThat(referenceCountMap.decrementAndGet(part)).isEqualTo(0));
        assertThat(referenceCountMap).isEmpty();
    }

    private static int getExpectedEstimatedDataSize(Map<String, Long> map)
    {
        if (map == null) {
            return 0;
        }
        int size = 0;
        for (Entry<String, Long> entry : map.entrySet()) {
            size += entry.getKey().length();
            size += entry.getValue() == null ? 0 : Long.BYTES;
        }
        return size;
    }
}
