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
import io.airlift.slice.Slices;
import io.trino.spi.PageBuilder;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.MapType;
import io.trino.spi.type.TypeOperators;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static io.airlift.slice.SizeOf.instanceSize;
import static io.trino.spi.block.MapHashTables.HASH_MULTIPLIER;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.lang.Long.BYTES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestArrayBlockBuilder
        extends AbstractTestBlockBuilder<List<String>>
{
    // ArrayBlockBuilder: isNull, offset, 3 * value (FixedWidthBlockBuilder: isNull, value)
    private static final int THREE_INTS_ENTRY_SIZE = Byte.BYTES + Integer.BYTES + 3 * (Byte.BYTES + Long.BYTES);
    private static final int EXPECTED_ENTRY_COUNT = 100;

    @Test
    public void testArrayBlockIsFull()
    {
        testIsFull(PageBuilder.withMaxPageSize(THREE_INTS_ENTRY_SIZE * EXPECTED_ENTRY_COUNT, ImmutableList.of(new ArrayType(BIGINT))));
    }

    private void testIsFull(PageBuilder pageBuilder)
    {
        ArrayBlockBuilder blockBuilder = (ArrayBlockBuilder) pageBuilder.getBlockBuilder(0);
        assertThat(pageBuilder.isEmpty()).isTrue();
        while (!pageBuilder.isFull()) {
            pageBuilder.declarePosition();
            blockBuilder.buildEntry(elementBuilder -> {
                BIGINT.writeLong(elementBuilder, 12);
                elementBuilder.appendNull();
                BIGINT.writeLong(elementBuilder, 34);
            });
        }
        assertThat(blockBuilder.getPositionCount()).isEqualTo(EXPECTED_ENTRY_COUNT);
        assertThat(pageBuilder.isFull()).isEqualTo(true);
    }

    // TODO we should systematically test Block::getRetainedSizeInBytes()
    @Test
    public void testRetainedSizeInBytes()
    {
        int expectedEntries = 1000;
        ArrayBlockBuilder arrayBlockBuilder = new ArrayBlockBuilder(BIGINT, null, expectedEntries);
        long initialRetainedSize = arrayBlockBuilder.getRetainedSizeInBytes();
        for (int i = 0; i < expectedEntries; i++) {
            int value = i;
            arrayBlockBuilder.buildEntry(elementBuilder -> BIGINT.writeLong(elementBuilder, value));
        }
        assertThat(arrayBlockBuilder.getRetainedSizeInBytes())
                .isGreaterThanOrEqualTo(expectedEntries * BYTES + instanceSize(LongArrayBlockBuilder.class) + initialRetainedSize);
    }

    @Test
    public void testConcurrentWriting()
    {
        ArrayBlockBuilder blockBuilder = new ArrayBlockBuilder(BIGINT, null, EXPECTED_ENTRY_COUNT);
        blockBuilder.buildEntry(elementBuilder -> {
            BIGINT.writeLong(elementBuilder, 45);
            assertThatThrownBy(() -> blockBuilder.buildEntry(_ -> {}))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage("Expected current entry to be closed but was opened");
        });
    }

    @Test
    public void testBuilderProducesNullRleForNullRows()
    {
        // empty block
        assertIsAllNulls(blockBuilder().build(), 0);

        // single null
        assertIsAllNulls(blockBuilder().appendNull().build(), 1);

        // multiple nulls
        assertIsAllNulls(blockBuilder().appendNull().appendNull().build(), 2);
    }

    @Test
    void testBuildRegionScopesNestedMap()
    {
        MapType mapType = new MapType(VARCHAR, INTEGER, new TypeOperators());
        ArrayBlockBuilder arrayBuilder = new ArrayBlockBuilder(mapType, null, 3);
        for (int row = 0; row < 3; row++) {
            int currentRow = row;
            arrayBuilder.buildEntry(elementBuilder -> {
                MapBlockBuilder mapBuilder = (MapBlockBuilder) elementBuilder;
                mapBuilder.buildEntry((keyBuilder, valueBuilder) -> {
                    for (int entryIndex = 0; entryIndex < 5; entryIndex++) {
                        VARCHAR.writeString(keyBuilder, "row_" + currentRow + "_key_" + entryIndex);
                        INTEGER.writeLong(valueBuilder, currentRow * 100 + entryIndex);
                    }
                });
            });
        }

        ArrayBlock region = (ArrayBlock) arrayBuilder.buildRegion(2, 1);
        MapBlock nestedMapBlock = (MapBlock) region.getRawElementBlock();
        assertThat(nestedMapBlock.isHashTablesPresent()).isFalse();
        long retainedBefore = nestedMapBlock.getRetainedSizeInBytes();

        SqlMap map = nestedMapBlock.getMap(0);
        int position = map.seekKey(Slices.utf8Slice("row_2_key_3"));
        assertThat(position).isEqualTo(3);
        assertThat(INTEGER.getInt(map.getRawValueBlock(), map.getRawOffset() + position)).isEqualTo(203);
        // Hash table covers only row 2's 5 entries, not all 15 buffered entries
        assertThat(nestedMapBlock.getRetainedSizeInBytes()).isEqualTo(retainedBefore);
        assertThat(nestedMapBlock.getHashTables().get()).hasSize(5 * HASH_MULTIPLIER);

        ArrayBlockBuilder allNullBuilder = new ArrayBlockBuilder(mapType, null, 3);
        allNullBuilder.appendNull();
        allNullBuilder.appendNull();
        allNullBuilder.appendNull();
        assertIsAllNulls(allNullBuilder.buildRegion(1, 2), 2);

        assertThatThrownBy(() -> arrayBuilder.buildRegion(2, 2))
                .isInstanceOf(IndexOutOfBoundsException.class)
                .hasMessage("Invalid position 2 and length 2 in block with 3 positions");
    }

    @Test
    void buildEntry()
    {
        List<List<String>> values = getTestValues();
        assertThat(values)
                .hasSize(5)
                .doesNotHaveDuplicates()
                .doesNotContainNull();

        ArrayBlockBuilder blockBuilder = (ArrayBlockBuilder) createBlockBuilder();
        for (List<String> array : values) {
            blockBuilder.buildEntry(elementBuilder -> {
                for (String element : array) {
                    if (element == null) {
                        elementBuilder.appendNull();
                    }
                    else {
                        VARCHAR.writeString(elementBuilder, element);
                    }
                }
            });
        }
        assertThat(blockToValues(blockBuilder.buildValueBlock())).isEqualTo(values);

        blockBuilder = (ArrayBlockBuilder) createBlockBuilder();
        for (List<String> array : values) {
            ArrayEntryBuilder arrayEntryBuilder = blockBuilder.buildEntry();
            for (String element : array) {
                if (element == null) {
                    arrayEntryBuilder.getElementBuilder().appendNull();
                }
                else {
                    VARCHAR.writeString(arrayEntryBuilder.getElementBuilder(), element);
                }
            }
            arrayEntryBuilder.build();
        }
        assertThat(blockToValues(blockBuilder.buildValueBlock())).isEqualTo(values);

        blockBuilder = (ArrayBlockBuilder) createBlockBuilder();
        blockBuilder.buildEntry();
        assertThatThrownBy(blockBuilder::buildEntry).isInstanceOf(IllegalStateException.class);

        blockBuilder = (ArrayBlockBuilder) createBlockBuilder();
        ArrayEntryBuilder multipleEntryBuilder = blockBuilder.buildEntry();
        multipleEntryBuilder.build();
        assertThatThrownBy(multipleEntryBuilder::getElementBuilder).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(multipleEntryBuilder::build).isInstanceOf(IllegalStateException.class);
    }

    private static BlockBuilder blockBuilder()
    {
        return new ArrayBlockBuilder(BIGINT, null, 10);
    }

    private static void assertIsAllNulls(Block block, int expectedPositionCount)
    {
        assertThat(block.getPositionCount()).isEqualTo(expectedPositionCount);
        if (expectedPositionCount <= 1) {
            assertThat(block.getClass()).isEqualTo(ArrayBlock.class);
        }
        else {
            assertThat(block.getClass()).isEqualTo(RunLengthEncodedBlock.class);
            assertThat(((RunLengthEncodedBlock) block).getValue().getClass()).isEqualTo(ArrayBlock.class);
        }
        if (expectedPositionCount > 0) {
            assertThat(block.isNull(0)).isTrue();
        }
    }

    @Override
    protected BlockBuilder createBlockBuilder()
    {
        return new ArrayBlockBuilder(new VariableWidthBlockBuilder(null, 1, 100), null, 1);
    }

    @Override
    protected List<List<String>> getTestValues()
    {
        return List.of(
                List.of("a", "apple", "ape"),
                Arrays.asList("b", null, "bear", "break"),
                List.of("c", "cherry"),
                Arrays.asList("d", "date", "dinosaur", null, "dirt"),
                List.of("e", "eggplant", "empty", ""));
    }

    @Override
    protected List<String> getUnusedTestValue()
    {
        return List.of("unused", "ignore me");
    }

    @Override
    protected ValueBlock blockFromValues(Iterable<List<String>> values)
    {
        ArrayBlockBuilder blockBuilder = new ArrayBlockBuilder(new VariableWidthBlockBuilder(null, 1, 100), null, 1);
        for (List<String> array : values) {
            if (array == null) {
                blockBuilder.appendNull();
            }
            else {
                blockBuilder.buildEntry(elementBuilder -> {
                    for (String entry : array) {
                        if (entry == null) {
                            elementBuilder.appendNull();
                        }
                        else {
                            VARCHAR.writeString(elementBuilder, entry);
                        }
                    }
                });
            }
        }
        return blockBuilder.buildValueBlock();
    }

    @Override
    protected List<List<String>> blockToValues(ValueBlock valueBlock)
    {
        ArrayBlock block = (ArrayBlock) valueBlock;
        List<List<String>> actualValues = new ArrayList<>(block.getPositionCount());
        for (int i = 0; i < block.getPositionCount(); i++) {
            if (block.isNull(i)) {
                actualValues.add(null);
            }
            else {
                Block array = block.getArray(i);
                ArrayList<String> arrayBuilder = new ArrayList<>();
                for (int j = 0; j < array.getPositionCount(); j++) {
                    if (array.isNull(j)) {
                        arrayBuilder.add(null);
                    }
                    else {
                        arrayBuilder.add(VARCHAR.getSlice(array, j).toStringUtf8());
                    }
                }
                actualValues.add(arrayBuilder);
            }
        }
        return actualValues;
    }
}
