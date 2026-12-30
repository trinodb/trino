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
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.TypeOperators;
import org.junit.jupiter.api.Test;

import java.util.List;

import static io.trino.spi.block.MapHashTables.HASH_MULTIPLIER;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestBufferedValueBuilders
{
    private static final int ITERATIONS = 100_000;
    // Crosses several 1024-entry buffer resets in Buffered*ValueBuilder
    private static final int ROWS_ACROSS_BUFFER_RESETS = 2048;
    private static final int VERIFY_INTERVAL = 64;

    @Test
    void testArrayBuilderSizing()
    {
        BufferedArrayValueBuilder builder = BufferedArrayValueBuilder.createBuffered(new ArrayType(BIGINT));
        Block first = buildArray(builder, -1);
        assertThat(builder.getRetainedSizeInBytes()).isLessThan(1024);

        for (int i = 0; i < ITERATIONS; i++) {
            buildArray(builder, i);
        }
        assertThat(builder.getRetainedSizeInBytes()).isLessThan(16 * 1024);
        assertThat(BIGINT.getLong(first, 0)).isEqualTo(-1);
        assertThat(BIGINT.getLong(first, 1)).isEqualTo(0);
    }

    @Test
    void testMapBuilderSizing()
    {
        BufferedMapValueBuilder builder = BufferedMapValueBuilder.createBuffered(new MapType(BIGINT, BIGINT, new TypeOperators()));
        SqlMap first = buildMap(builder, -1);
        assertThat(builder.getRetainedSizeInBytes()).isLessThan(1024);

        for (int i = 0; i < ITERATIONS; i++) {
            buildMap(builder, i);
        }
        assertThat(builder.getRetainedSizeInBytes()).isLessThan(32 * 1024);
        assertThat(BIGINT.getLong(first.getRawKeyBlock(), first.getRawOffset())).isEqualTo(-1);
        assertThat(BIGINT.getLong(first.getRawValueBlock(), first.getRawOffset() + 1)).isEqualTo(2);
    }

    @Test
    void testRowBuilderSizing()
    {
        BufferedRowValueBuilder builder = BufferedRowValueBuilder.createBuffered(RowType.anonymous(List.of(BIGINT, BIGINT)));
        SqlRow first = buildRow(builder, -1);
        assertThat(builder.getRetainedSizeInBytes()).isLessThan(1024);

        for (int i = 0; i < ITERATIONS; i++) {
            buildRow(builder, i);
        }
        assertThat(builder.getRetainedSizeInBytes()).isLessThan(32 * 1024);
        assertThat(BIGINT.getLong(first.getRawFieldBlock(0), first.getRawIndex())).isEqualTo(-1);
        assertThat(BIGINT.getLong(first.getRawFieldBlock(1), first.getRawIndex())).isEqualTo(0);
    }

    @Test
    void testArrayBuilderWithMaps()
    {
        TypeOperators typeOperators = new TypeOperators();
        MapType mapType = new MapType(VARCHAR, BIGINT, typeOperators);
        BufferedArrayValueBuilder builder = BufferedArrayValueBuilder.createBuffered(new ArrayType(mapType));

        int entriesPerMap = 10;
        for (int row = 0; row < ROWS_ACROSS_BUFFER_RESETS; row++) {
            int currentRow = row;
            Block arrayBlock = builder.build(2, elements -> {
                MapBlockBuilder mapBuilder = (MapBlockBuilder) elements;
                if (currentRow % 17 == 0) {
                    mapBuilder.appendNull();
                }
                else {
                    mapBuilder.buildEntry((keys, values) -> {
                        for (int entryIndex = 0; entryIndex < entriesPerMap; entryIndex++) {
                            VARCHAR.writeString(keys, "k" + entryIndex);
                            BIGINT.writeLong(values, currentRow * 100L + entryIndex);
                        }
                    });
                }
                mapBuilder.buildEntry((keys, values) -> {
                    for (int entryIndex = 0; entryIndex < entriesPerMap; entryIndex++) {
                        VARCHAR.writeString(keys, "m" + entryIndex);
                        BIGINT.writeLong(values, currentRow * 1000L + entryIndex);
                    }
                });
            });

            MapBlock mapBlock = (MapBlock) arrayBlock;
            assertThat(mapBlock.isHashTablesPresent()).isFalse();

            if (row % VERIFY_INTERVAL == VERIFY_INTERVAL - 1) {
                long retainedBefore = mapBlock.getRetainedSizeInBytes();
                int expectedEntries = (row % 17 == 0 ? 1 : 2) * entriesPerMap;
                SqlMap secondMap = mapBlock.getMap(1);
                int position = secondMap.seekKey(Slices.utf8Slice("m7"));
                assertThat(position).isEqualTo(7);
                assertThat(BIGINT.getLong(secondMap.getRawValueBlock(), secondMap.getRawOffset() + position)).isEqualTo(row * 1000L + 7);
                assertThat(secondMap.seekKey(Slices.utf8Slice("missing"))).isEqualTo(-1);
                assertThat(mapBlock.isHashTablesPresent()).isTrue();
                assertThat(mapBlock.getRetainedSizeInBytes()).isEqualTo(retainedBefore);
                assertThat(mapBlock.getHashTables().get()).hasSize(expectedEntries * HASH_MULTIPLIER);
            }
        }
    }

    @Test
    void testArrayBuilderWithNestedArrayAndRowOfMaps()
    {
        TypeOperators typeOperators = new TypeOperators();
        MapType mapType = new MapType(VARCHAR, BIGINT, typeOperators);
        int entriesPerMap = 6;

        BufferedArrayValueBuilder arrayOfArrayBuilder = BufferedArrayValueBuilder.createBuffered(new ArrayType(new ArrayType(mapType)));
        for (int row = 0; row < ROWS_ACROSS_BUFFER_RESETS; row++) {
            int currentRow = row;
            ArrayBlock outerArray = (ArrayBlock) arrayOfArrayBuilder.build(1, outerElements ->
                    ((ArrayBlockBuilder) outerElements).buildEntry(innerElements ->
                            ((MapBlockBuilder) innerElements).buildEntry((keys, values) -> {
                                for (int entryIndex = 0; entryIndex < entriesPerMap; entryIndex++) {
                                    VARCHAR.writeString(keys, "a" + entryIndex);
                                    BIGINT.writeLong(values, currentRow * 10L + entryIndex);
                                }
                            })));

            MapBlock innerMapBlock = (MapBlock) outerArray.getRawElementBlock();
            assertThat(innerMapBlock.isHashTablesPresent()).isFalse();
            if (row % VERIFY_INTERVAL == VERIFY_INTERVAL - 1) {
                long retainedBefore = innerMapBlock.getRetainedSizeInBytes();
                SqlMap innerMap = innerMapBlock.getMap(0);
                int position = innerMap.seekKey(Slices.utf8Slice("a3"));
                assertThat(position).isEqualTo(3);
                assertThat(BIGINT.getLong(innerMap.getRawValueBlock(), innerMap.getRawOffset() + position)).isEqualTo(row * 10L + 3);
                assertThat(innerMapBlock.getRetainedSizeInBytes()).isEqualTo(retainedBefore);
                assertThat(innerMapBlock.getHashTables().get()).hasSize(entriesPerMap * HASH_MULTIPLIER);
            }
        }

        RowType rowOfMapType = RowType.anonymous(List.of(BIGINT, mapType));
        BufferedArrayValueBuilder arrayOfRowBuilder = BufferedArrayValueBuilder.createBuffered(new ArrayType(rowOfMapType));
        for (int row = 0; row < ROWS_ACROSS_BUFFER_RESETS; row++) {
            int currentRow = row;
            RowBlock outerRowBlock = (RowBlock) arrayOfRowBuilder.build(1, outerElements ->
                    ((RowBlockBuilder) outerElements).buildEntry(fieldBuilders -> {
                        BIGINT.writeLong(fieldBuilders.get(0), currentRow);
                        ((MapBlockBuilder) fieldBuilders.get(1)).buildEntry((keys, values) -> {
                            for (int entryIndex = 0; entryIndex < entriesPerMap; entryIndex++) {
                                VARCHAR.writeString(keys, "r" + entryIndex);
                                BIGINT.writeLong(values, currentRow * 100L + entryIndex);
                            }
                        });
                    }));

            MapBlock mapFieldBlock = (MapBlock) outerRowBlock.getRawFieldBlocks()[1];
            assertThat(mapFieldBlock.isHashTablesPresent()).isFalse();
            if (row % VERIFY_INTERVAL == VERIFY_INTERVAL - 1) {
                long retainedBefore = mapFieldBlock.getRetainedSizeInBytes();
                SqlMap innerMap = mapFieldBlock.getMap(0);
                int position = innerMap.seekKey(Slices.utf8Slice("r4"));
                assertThat(position).isEqualTo(4);
                assertThat(BIGINT.getLong(innerMap.getRawValueBlock(), innerMap.getRawOffset() + position)).isEqualTo(row * 100L + 4);
                assertThat(mapFieldBlock.getRetainedSizeInBytes()).isEqualTo(retainedBefore);
                assertThat(mapFieldBlock.getHashTables().get()).hasSize(entriesPerMap * HASH_MULTIPLIER);
            }
        }
    }

    @Test
    void testMapBuilderWithMapValues()
    {
        TypeOperators typeOperators = new TypeOperators();
        MapType innerMapType = new MapType(VARCHAR, BIGINT, typeOperators);
        MapType mapOfMapType = new MapType(BIGINT, innerMapType, typeOperators);
        BufferedMapValueBuilder valueMapBuilder = BufferedMapValueBuilder.createBuffered(mapOfMapType);

        int entriesPerMap = 8;
        for (int row = 0; row < ROWS_ACROSS_BUFFER_RESETS; row++) {
            int currentRow = row;
            SqlMap outer = valueMapBuilder.build(1, (outerKeys, outerValues) -> {
                BIGINT.writeLong(outerKeys, currentRow);
                ((MapBlockBuilder) outerValues).buildEntry((keys, values) -> {
                    for (int entryIndex = 0; entryIndex < entriesPerMap; entryIndex++) {
                        VARCHAR.writeString(keys, "v" + entryIndex);
                        BIGINT.writeLong(values, currentRow * 10L + entryIndex);
                    }
                });
            });

            MapBlock rawValueBlock = (MapBlock) outer.getRawValueBlock();
            assertThat(rawValueBlock.isHashTablesPresent()).isFalse();

            if (row % VERIFY_INTERVAL == VERIFY_INTERVAL - 1) {
                long retainedBefore = rawValueBlock.getRetainedSizeInBytes();
                int outerPosition = outer.seekKeyExact(row);
                assertThat(outerPosition).isEqualTo(0);
                SqlMap inner = rawValueBlock.getMap(outer.getRawOffset() + outerPosition);
                int innerPosition = inner.seekKey(Slices.utf8Slice("v5"));
                assertThat(innerPosition).isEqualTo(5);
                assertThat(BIGINT.getLong(inner.getRawValueBlock(), inner.getRawOffset() + innerPosition)).isEqualTo(row * 10L + 5);
                assertThat(rawValueBlock.getRetainedSizeInBytes()).isEqualTo(retainedBefore);
                assertThat(rawValueBlock.getHashTables().get()).hasSize(entriesPerMap * HASH_MULTIPLIER);
            }
        }
    }

    @Test
    void testMapBuilderWithStrictMapKeys()
    {
        TypeOperators typeOperators = new TypeOperators();
        MapType innerMapType = new MapType(VARCHAR, BIGINT, typeOperators);
        MapType mapKeyType = new MapType(innerMapType, BIGINT, typeOperators);
        BufferedMapValueBuilder keyMapBuilder = BufferedMapValueBuilder.createBufferedDistinctStrict(mapKeyType);

        // Build several maps first so the buffer grows and subsequent builds start past position 0
        for (int row = 0; row < 5; row++) {
            int currentRow = row;
            SqlMap validOuter = keyMapBuilder.build(2, (outerKeys, outerValues) -> {
                ((MapBlockBuilder) outerKeys).buildEntry((keyBuilder, valueBuilder) -> {
                    VARCHAR.writeString(keyBuilder, "a" + currentRow);
                    BIGINT.writeLong(valueBuilder, 1);
                });
                BIGINT.writeLong(outerValues, 100);
                ((MapBlockBuilder) outerKeys).buildEntry((keyBuilder, valueBuilder) -> {
                    VARCHAR.writeString(keyBuilder, "b" + currentRow);
                    BIGINT.writeLong(valueBuilder, 2);
                });
                BIGINT.writeLong(outerValues, 200);
            });
            assertThat(validOuter.getSize()).isEqualTo(2);
        }

        assertThatThrownBy(() -> keyMapBuilder.build(2, (outerKeys, outerValues) -> {
            for (int i = 0; i < 2; i++) {
                ((MapBlockBuilder) outerKeys).buildEntry((keyBuilder, valueBuilder) -> {
                    VARCHAR.writeString(keyBuilder, "dup");
                    BIGINT.writeLong(valueBuilder, 1);
                });
                BIGINT.writeLong(outerValues, i);
            }
        }))
                .isInstanceOf(DuplicateMapKeyException.class)
                .hasMessage("Duplicate map keys are not allowed");
    }

    @Test
    void testRowBuilderWithMapField()
    {
        TypeOperators typeOperators = new TypeOperators();
        MapType innerMapType = new MapType(VARCHAR, BIGINT, typeOperators);
        BufferedRowValueBuilder rowBuilder = BufferedRowValueBuilder.createBuffered(RowType.anonymous(List.of(BIGINT, innerMapType)));

        int entriesPerMap = 8;
        for (int row = 0; row < ROWS_ACROSS_BUFFER_RESETS; row++) {
            int currentRow = row;
            SqlRow sqlRow = rowBuilder.build(fields -> {
                BIGINT.writeLong(fields.get(0), currentRow);
                MapBlockBuilder mapField = (MapBlockBuilder) fields.get(1);
                if (currentRow % 19 == 0) {
                    mapField.appendNull();
                }
                else {
                    mapField.buildEntry((keys, values) -> {
                        for (int entryIndex = 0; entryIndex < entriesPerMap; entryIndex++) {
                            VARCHAR.writeString(keys, "f" + entryIndex);
                            BIGINT.writeLong(values, currentRow * 100L + entryIndex);
                        }
                    });
                }
            });

            MapBlock mapFieldBlock = (MapBlock) sqlRow.getRawFieldBlock(1);
            assertThat(mapFieldBlock.isHashTablesPresent()).isFalse();
            assertThat(BIGINT.getLong(sqlRow.getRawFieldBlock(0), sqlRow.getRawIndex())).isEqualTo(row);

            if (row % 19 == 0) {
                assertThat(mapFieldBlock.isNull(sqlRow.getRawIndex())).isTrue();
            }
            else if (row % VERIFY_INTERVAL == VERIFY_INTERVAL - 1) {
                long retainedBefore = mapFieldBlock.getRetainedSizeInBytes();
                SqlMap inner = mapFieldBlock.getMap(sqlRow.getRawIndex());
                int position = inner.seekKey(Slices.utf8Slice("f4"));
                assertThat(position).isEqualTo(4);
                assertThat(BIGINT.getLong(inner.getRawValueBlock(), inner.getRawOffset() + position)).isEqualTo(row * 100L + 4);
                assertThat(mapFieldBlock.getRetainedSizeInBytes()).isEqualTo(retainedBefore);
                assertThat(mapFieldBlock.getHashTables().get()).hasSize(entriesPerMap * HASH_MULTIPLIER);
            }
        }
    }

    private static Block buildArray(BufferedArrayValueBuilder builder, long value)
    {
        return builder.build(2, elements -> {
            BIGINT.writeLong(elements, value);
            BIGINT.writeLong(elements, value + 1);
        });
    }

    private static SqlMap buildMap(BufferedMapValueBuilder builder, long value)
    {
        return builder.build(2, (keys, values) -> {
            BIGINT.writeLong(keys, value);
            BIGINT.writeLong(values, value + 2);
            BIGINT.writeLong(keys, value + 1);
            BIGINT.writeLong(values, value + 3);
        });
    }

    private static SqlRow buildRow(BufferedRowValueBuilder builder, long value)
    {
        return builder.build(fields -> {
            BIGINT.writeLong(fields.get(0), value);
            BIGINT.writeLong(fields.get(1), value + 1);
        });
    }
}
