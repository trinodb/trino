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

import io.airlift.slice.Slices;
import io.trino.spi.TrinoException;
import io.trino.spi.type.MapType;
import io.trino.spi.type.TypeOperators;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;

import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.spi.block.MapHashTables.HASH_MULTIPLIER;
import static io.trino.spi.block.TestBlockRetainedSizeBreakdown.checkRetainedSize;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestMapBlockBuilder
        extends AbstractTestBlockBuilder<Map<String, Integer>>
{
    private static final TypeOperators TYPE_OPERATORS = new TypeOperators();
    private static final MapType MAP_TYPE = new MapType(VARCHAR, INTEGER, TYPE_OPERATORS);

    @Test
    public void testLazyHashTables()
    {
        MapBlockBuilder blockBuilder = new MapBlockBuilder(MAP_TYPE, null, 4);
        blockBuilder.buildEntry((keyBuilder, valueBuilder) -> {
            VARCHAR.writeString(keyBuilder, "a");
            INTEGER.writeLong(valueBuilder, 1);
            VARCHAR.writeString(keyBuilder, "b");
            INTEGER.writeLong(valueBuilder, 2);
        });
        blockBuilder.appendNull();
        blockBuilder.buildEntry((_, _) -> {});
        blockBuilder.buildEntry((keyBuilder, valueBuilder) -> {
            VARCHAR.writeString(keyBuilder, "c");
            INTEGER.writeLong(valueBuilder, 3);
            VARCHAR.writeString(keyBuilder, "d");
            INTEGER.writeLong(valueBuilder, 4);
            VARCHAR.writeString(keyBuilder, "e");
            INTEGER.writeLong(valueBuilder, 5);
        });

        MapBlock block = blockBuilder.buildValueBlock();
        assertThat(block.isHashTablesPresent()).isFalse();
        long retainedBefore = block.getRetainedSizeInBytes();
        checkRetainedSize(block, false);

        MapBlock region = block.getRegion(2, 2);
        assertThat(region.isHashTablesPresent()).isFalse();

        // Lookup on region triggers lazy hash table build shared with parent block
        SqlMap map = region.getMap(1);
        assertThat(region.isHashTablesPresent()).isFalse();
        int position = map.seekKey(Slices.utf8Slice("d"));
        assertThat(position).isEqualTo(1);
        assertThat(INTEGER.getInt(map.getRawValueBlock(), map.getRawOffset() + position)).isEqualTo(4);
        assertThat(map.seekKey(Slices.utf8Slice("missing"))).isEqualTo(-1);

        assertThat(region.isHashTablesPresent()).isTrue();
        assertThat(block.isHashTablesPresent()).isTrue();
        // Retained size is charged up front so lazy build does not change it; total keys across all 4 positions = 2 + 0 + 0 + 3 = 5
        assertThat(block.getRetainedSizeInBytes()).isEqualTo(retainedBefore);
        assertThat(block.getHashTables().get()).hasSize(5 * HASH_MULTIPLIER);
        assertThat(block.getHashTables().getRetainedSizeInBytes()).isEqualTo(MapHashTables.INSTANCE_SIZE + sizeOfIntArray(5 * HASH_MULTIPLIER));
        checkRetainedSize(block, false);

        // Verify lookup on first map also works via the shared hash table
        SqlMap firstMap = block.getMap(0);
        int firstPosition = firstMap.seekKey(Slices.utf8Slice("b"));
        assertThat(firstPosition).isEqualTo(1);
        assertThat(INTEGER.getInt(firstMap.getRawValueBlock(), firstMap.getRawOffset() + firstPosition)).isEqualTo(2);
    }

    @Test
    public void testNullKeyRejectedInDefaultMode()
    {
        MapBlockBuilder blockBuilder = new MapBlockBuilder(MAP_TYPE, null, 2);
        blockBuilder.buildEntry((keyBuilder, valueBuilder) -> {
            VARCHAR.writeString(keyBuilder, "a");
            INTEGER.writeLong(valueBuilder, 1);
        });
        blockBuilder.buildEntry((keyBuilder, valueBuilder) -> {
            keyBuilder.appendNull();
            INTEGER.writeLong(valueBuilder, 2);
        });
        assertThatThrownBy(blockBuilder::buildValueBlock)
                .isInstanceOfSatisfying(TrinoException.class, exception -> {
                    assertThat(exception.getMessage()).isEqualTo("map key cannot be null");
                    assertThat(exception.getErrorCode()).isEqualTo(INVALID_FUNCTION_ARGUMENT.toErrorCode());
                });

        // After rolling back the null key entry, building succeeds without eagerly building hash tables
        blockBuilder.resetTo(1);
        MapBlock block = blockBuilder.buildValueBlock();
        assertThat(block.isHashTablesPresent()).isFalse();
        assertThat(block.getMap(0).seekKey(Slices.utf8Slice("a"))).isEqualTo(0);
    }

    @Test
    public void testStrictModeEagerValidation()
    {
        MapType doubleMapType = new MapType(DOUBLE, INTEGER, TYPE_OPERATORS);

        // Valid strict map eagerly builds hash tables
        MapBlockBuilder validStrict = new MapBlockBuilder(doubleMapType, null, 2).strict();
        validStrict.buildEntry((keyBuilder, valueBuilder) -> {
            DOUBLE.writeDouble(keyBuilder, 1.0);
            INTEGER.writeLong(valueBuilder, 10);
            DOUBLE.writeDouble(keyBuilder, 2.0);
            INTEGER.writeLong(valueBuilder, 20);
        });
        MapBlock validBlock = validStrict.buildValueBlock();
        assertThat(validBlock.isHashTablesPresent()).isTrue();
        assertThat(validBlock.getMap(0).seekKeyExact(2.0)).isEqualTo(1);

        // STRICT_EQUALS rejects duplicate keys on build
        MapBlockBuilder duplicateStrict = new MapBlockBuilder(doubleMapType, null, 2).strict();
        duplicateStrict.buildEntry((keyBuilder, valueBuilder) -> {
            DOUBLE.writeDouble(keyBuilder, 1.0);
            INTEGER.writeLong(valueBuilder, 10);
            DOUBLE.writeDouble(keyBuilder, 1.0);
            INTEGER.writeLong(valueBuilder, 20);
        });
        assertThatThrownBy(duplicateStrict::buildValueBlock)
                .isInstanceOf(DuplicateMapKeyException.class)
                .hasMessage("Duplicate map keys are not allowed");

        // STRICT_EQUALS allows duplicate NaN keys (NaN = NaN is false), whereas STRICT_NOT_DISTINCT_FROM rejects them
        MapBlockBuilder nanStrictEquals = new MapBlockBuilder(doubleMapType, null, 1).strict();
        nanStrictEquals.buildEntry((keyBuilder, valueBuilder) -> {
            DOUBLE.writeDouble(keyBuilder, Double.NaN);
            INTEGER.writeLong(valueBuilder, 1);
            DOUBLE.writeDouble(keyBuilder, Double.NaN);
            INTEGER.writeLong(valueBuilder, 2);
        });
        assertThat(nanStrictEquals.buildValueBlock().isHashTablesPresent()).isTrue();

        MapBlockBuilder nanStrictNotDistinct = new MapBlockBuilder(doubleMapType, null, 1).strictNotDistinctFrom();
        nanStrictNotDistinct.buildEntry((keyBuilder, valueBuilder) -> {
            DOUBLE.writeDouble(keyBuilder, Double.NaN);
            INTEGER.writeLong(valueBuilder, 1);
            DOUBLE.writeDouble(keyBuilder, Double.NaN);
            INTEGER.writeLong(valueBuilder, 2);
        });
        assertThatThrownBy(nanStrictNotDistinct::buildValueBlock)
                .isInstanceOf(DuplicateMapKeyException.class)
                .hasMessage("Duplicate map keys are not allowed");

        // STRICT_EQUALS rejects null keys
        MapBlockBuilder nullKeyBuilder = new MapBlockBuilder(doubleMapType, null, 1).strict();
        nullKeyBuilder.buildEntry((keyBuilder, valueBuilder) -> {
            keyBuilder.appendNull();
            INTEGER.writeLong(valueBuilder, 1);
        });
        assertThatThrownBy(nullKeyBuilder::buildValueBlock)
                .isInstanceOfSatisfying(TrinoException.class, exception -> {
                    assertThat(exception.getMessage()).isEqualTo("map key cannot be null");
                    assertThat(exception.getErrorCode()).isEqualTo(INVALID_FUNCTION_ARGUMENT.toErrorCode());
                });
    }

    @Override
    protected BlockBuilder createBlockBuilder()
    {
        return new MapBlockBuilder(MAP_TYPE, null, 1);
    }

    @Override
    protected List<Map<String, Integer>> getTestValues()
    {
        return List.of(
                Map.of("a", 0, "apple", 1, "ape", 2),
                Map.of("b", 3, "banana", 4, "bear", 5, "break", 6),
                Map.of("c", 7, "cherry", 8),
                Map.of("d", 9, "date", 10, "dinosaur", 11, "dinner", 12, "dirt", 13),
                Map.of("e", 14, "eggplant", 15, "empty", 16, "", 17));
    }

    @Override
    protected Map<String, Integer> getUnusedTestValue()
    {
        return Map.of("unused", -1, "ignore me", -2);
    }

    @Override
    protected ValueBlock blockFromValues(Iterable<Map<String, Integer>> maps)
    {
        MapBlockBuilder blockBuilder = new MapBlockBuilder(MAP_TYPE, null, 1);
        for (Map<String, Integer> map : maps) {
            if (map == null) {
                blockBuilder.appendNull();
            }
            else {
                blockBuilder.buildEntry((keyBuilder, valueBuilder) -> {
                    for (Entry<String, Integer> entry : map.entrySet()) {
                        VARCHAR.writeString(keyBuilder, entry.getKey());
                        INTEGER.writeLong(valueBuilder, entry.getValue());
                    }
                });
            }
        }
        return blockBuilder.buildValueBlock();
    }

    @Override
    protected List<Map<String, Integer>> blockToValues(ValueBlock valueBlock)
    {
        MapBlock block = (MapBlock) valueBlock;
        List<Map<String, Integer>> actualValues = new ArrayList<>(block.getPositionCount());
        for (int i = 0; i < block.getPositionCount(); i++) {
            if (block.isNull(i)) {
                actualValues.add(null);
            }
            else {
                SqlMap sqlMap = block.getMap(i);
                int rawOffset = sqlMap.getRawOffset();
                Block rawKeyBlock = sqlMap.getRawKeyBlock();
                Block rawValueBlock = sqlMap.getRawValueBlock();
                Map<String, Integer> actualMap = new HashMap<>();
                for (int entryIndex = 0; entryIndex < sqlMap.getSize(); entryIndex++) {
                    actualMap.put(
                            VARCHAR.getSlice(rawKeyBlock, rawOffset + entryIndex).toStringUtf8(),
                            INTEGER.getInt(rawValueBlock, rawOffset + entryIndex));
                }
                actualValues.add(actualMap);
            }
        }
        return actualValues;
    }
}
