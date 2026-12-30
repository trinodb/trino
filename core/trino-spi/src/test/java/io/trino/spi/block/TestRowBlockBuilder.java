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
import io.trino.spi.type.MapType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.spi.variant.Variant;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;

import static io.trino.spi.block.MapHashTables.HASH_MULTIPLIER;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RowType.anonymous;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VariantType.VARIANT;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestRowBlockBuilder
        extends AbstractTestBlockBuilder<TestRowBlockBuilder.TestRow>
{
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
        RowBlockBuilder rowBuilder = new RowBlockBuilder(List.of(BIGINT, mapType), null, 3);
        for (int row = 0; row < 3; row++) {
            int currentRow = row;
            rowBuilder.buildEntry(fieldBuilders -> {
                BIGINT.writeLong(fieldBuilders.get(0), currentRow);
                ((MapBlockBuilder) fieldBuilders.get(1)).buildEntry((keyBuilder, valueBuilder) -> {
                    for (int entryIndex = 0; entryIndex < 5; entryIndex++) {
                        VARCHAR.writeString(keyBuilder, "row_" + currentRow + "_key_" + entryIndex);
                        INTEGER.writeLong(valueBuilder, currentRow * 100 + entryIndex);
                    }
                });
            });
        }

        RowBlock region = (RowBlock) rowBuilder.buildRegion(2, 1);
        MapBlock mapField = (MapBlock) region.getRawFieldBlocks()[1];
        assertThat(mapField.isHashTablesPresent()).isFalse();
        long retainedBefore = mapField.getRetainedSizeInBytes();

        SqlMap map = mapField.getMap(0);
        int position = map.seekKey(Slices.utf8Slice("row_2_key_4"));
        assertThat(position).isEqualTo(4);
        assertThat(INTEGER.getInt(map.getRawValueBlock(), map.getRawOffset() + position)).isEqualTo(204);
        // Hash table covers only row 2's 5 entries, not all 15 buffered entries
        assertThat(mapField.getRetainedSizeInBytes()).isEqualTo(retainedBefore);
        assertThat(mapField.getHashTables().get()).hasSize(5 * HASH_MULTIPLIER);

        RowBlockBuilder allNullBuilder = new RowBlockBuilder(List.of(BIGINT, mapType), null, 3);
        allNullBuilder.appendNull();
        allNullBuilder.appendNull();
        allNullBuilder.appendNull();
        assertIsAllNulls(allNullBuilder.buildRegion(1, 2), 2);

        assertThatThrownBy(() -> rowBuilder.buildRegion(2, 2))
                .isInstanceOf(IndexOutOfBoundsException.class)
                .hasMessage("Invalid position 2 and length 2 in block with 3 positions");
    }

    @Test
    void testNewBlockBuilderLikeExpectedEntries()
    {
        List<Type> fieldTypes = List.of(VARCHAR, VARIANT, anonymous(List.of(VARCHAR, BIGINT)));
        RowBlockBuilder blockBuilder = new RowBlockBuilder(fieldTypes, null, 1024);
        for (int position = 0; position < 1024; position++) {
            blockBuilder.appendNull();
        }

        BlockBuilder singleRowBuilder = blockBuilder.newBlockBuilderLike(1, null).appendNull();
        RowBlockBuilder expected = new RowBlockBuilder(fieldTypes, null, 1);
        expected.appendNull();
        assertThat(singleRowBuilder.getRetainedSizeInBytes()).isEqualTo(expected.getRetainedSizeInBytes());
        assertIsAllNulls(singleRowBuilder.build(), 1);
        assertIsAllNulls(blockBuilder.build(), 1024);
    }

    @Test
    void testNewBlockBuilderLikePreservesFieldByteEstimates()
    {
        RowBlockBuilder previous = new RowBlockBuilder(List.of(VARCHAR, VARIANT), null, 100);
        Variant variant = Variant.ofString("abcdefgh");
        for (int position = 0; position < 100; position++) {
            previous.buildEntry(fields -> {
                VARCHAR.writeString(fields.get(0), "abcdefgh");
                VARIANT.writeObject(fields.get(1), variant);
            });
        }
        RowBlock previousBlock = previous.buildValueBlock();
        VariableWidthBlock previousValues = (VariableWidthBlock) ((VariantBlock) previousBlock.getRawFieldBlocks()[1]).getRawValues();

        RowBlockBuilder next = (RowBlockBuilder) previous.newBlockBuilderLike(null);
        next.buildEntry(fields -> {
            VARCHAR.writeString(fields.get(0), "abcdefgh");
            VARIANT.writeObject(fields.get(1), variant);
        });
        RowBlock block = next.buildValueBlock();
        assertThat(((VariableWidthBlock) block.getRawFieldBlocks()[0]).getRawSlice().byteArray()).hasSize(1000);
        VariableWidthBlock values = (VariableWidthBlock) ((VariantBlock) block.getRawFieldBlocks()[1]).getRawValues();
        assertThat(values.getRawSlice().byteArray()).hasSize((int) Math.ceil(previousValues.getRawSlice().length() * 1.25));
        assertThat(VARCHAR.getSlice(block.getRawFieldBlocks()[0], 0).toStringUtf8()).isEqualTo("abcdefgh");
        assertThat(VARIANT.getObject(block.getRawFieldBlocks()[1], 0)).isEqualTo(variant);
    }

    @Test
    void buildEntry()
    {
        List<TestRow> values = getTestValues();
        assertThat(values)
                .hasSize(5)
                .doesNotHaveDuplicates()
                .doesNotContainNull()
                .doesNotContain(getUnusedTestValue());

        RowBlockBuilder blockBuilder = new RowBlockBuilder(List.of(VARCHAR, INTEGER, BOOLEAN), null, 1);
        for (TestRow row : values) {
            blockBuilder.buildEntry(fieldBuilders -> {
                if (row.name() == null) {
                    fieldBuilders.getFirst().appendNull();
                }
                else {
                    VARCHAR.writeString(fieldBuilders.getFirst(), row.name());
                }
                INTEGER.writeLong(fieldBuilders.get(1), row.number());
                BOOLEAN.writeBoolean(fieldBuilders.get(2), row.flag());
            });
        }
        assertThat(blockToValues(blockBuilder.buildValueBlock())).isEqualTo(values);

        blockBuilder = new RowBlockBuilder(List.of(VARCHAR, INTEGER, BOOLEAN), null, 1);
        for (TestRow row : values) {
            RowEntryBuilder rowEntryBuilder = blockBuilder.buildEntry();
            if (row.name() == null) {
                rowEntryBuilder.getFieldBuilder(0).appendNull();
            }
            else {
                VARCHAR.writeString(rowEntryBuilder.getFieldBuilder(0), row.name());
            }
            INTEGER.writeLong(rowEntryBuilder.getFieldBuilder(1), row.number());
            BOOLEAN.writeBoolean(rowEntryBuilder.getFieldBuilder(2), row.flag());
            rowEntryBuilder.build();
        }
        assertThat(blockToValues(blockBuilder.buildValueBlock())).isEqualTo(values);

        blockBuilder = new RowBlockBuilder(List.of(VARCHAR, INTEGER, BOOLEAN), null, 1);
        blockBuilder.buildEntry();
        assertThatThrownBy(blockBuilder::buildEntry).isInstanceOf(IllegalStateException.class);

        blockBuilder = new RowBlockBuilder(List.of(VARCHAR, INTEGER, BOOLEAN), null, 1);
        RowEntryBuilder incompleteEntryBuilder = blockBuilder.buildEntry();
        assertThatThrownBy(incompleteEntryBuilder::build).isInstanceOf(IllegalStateException.class);

        blockBuilder = new RowBlockBuilder(List.of(BOOLEAN), null, 1);
        RowEntryBuilder multipleEntryBuilder = blockBuilder.buildEntry();
        BOOLEAN.writeBoolean(multipleEntryBuilder.getFieldBuilder(0), true);
        multipleEntryBuilder.build();
        assertThatThrownBy(() -> multipleEntryBuilder.getFieldBuilder(0)).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(multipleEntryBuilder::build).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void testBuildEntryReusesImmutableFieldList()
    {
        RowBlockBuilder blockBuilder = new RowBlockBuilder(List.of(BIGINT, BOOLEAN), null, 2);
        List<List<BlockBuilder>> fieldLists = new ArrayList<>();
        for (int i = 0; i < 2; i++) {
            blockBuilder.buildEntry(fields -> {
                fieldLists.add(fields);
                fields.forEach(BlockBuilder::appendNull);
            });
        }

        List<BlockBuilder> fields = fieldLists.getFirst();
        assertThat(fieldLists.getLast()).isSameAs(fields);
        assertThatThrownBy(() -> fields.set(0, fields.get(1))).isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    void testBulkAppendReportsSameBytesAsSingleAppends()
    {
        List<TestRow> rows = new ArrayList<>(getTestValues());
        rows.add(null);
        ValueBlock block = blockFromValues(rows);
        int[] allPositions = {0, 1, 2, 3, 4, 5};
        long expectedBytes = appendedBytes(builder -> {
            for (int position : allPositions) {
                builder.append(block, position);
            }
        });
        assertThat(appendedBytes(builder -> builder.appendRange(block, 0, allPositions.length))).isEqualTo(expectedBytes);
        assertThat(appendedBytes(builder -> builder.appendPositions(block, allPositions, 0, allPositions.length))).isEqualTo(expectedBytes);

        // a row, and a null
        for (int position : new int[] {3, 5}) {
            long rowBytes = appendedBytes(builder -> builder.append(block, position));
            assertThat(appendedBytes(builder -> builder.appendRepeated(block, position, 4))).isEqualTo(4 * rowBytes);
        }
    }

    private static long appendedBytes(Consumer<BlockBuilder> appender)
    {
        PageBuilderStatus pageBuilderStatus = new PageBuilderStatus(Integer.MAX_VALUE);
        appender.accept(new RowBlockBuilder(List.of(VARCHAR, INTEGER, BOOLEAN), pageBuilderStatus.createBlockBuilderStatus(), 1));
        return pageBuilderStatus.getSizeInBytes();
    }

    private static BlockBuilder blockBuilder()
    {
        return new RowBlockBuilder(ImmutableList.of(BIGINT), null, 10);
    }

    private static void assertIsAllNulls(Block block, int expectedPositionCount)
    {
        assertThat(block.getPositionCount()).isEqualTo(expectedPositionCount);
        if (expectedPositionCount <= 1) {
            assertThat(block.getClass()).isEqualTo(RowBlock.class);
        }
        else {
            assertThat(block.getClass()).isEqualTo(RunLengthEncodedBlock.class);
            assertThat(((RunLengthEncodedBlock) block).getValue().getClass()).isEqualTo(RowBlock.class);
        }
        if (expectedPositionCount > 0) {
            assertThat(block.isNull(0)).isTrue();
        }
    }

    @Override
    protected BlockBuilder createBlockBuilder()
    {
        return new RowBlockBuilder(List.of(VARCHAR, INTEGER, BOOLEAN), null, 1);
    }

    @Override
    protected List<TestRow> getTestValues()
    {
        return List.of(
                new TestRow("apple", 2, true),
                new TestRow("bear", 5, false),
                new TestRow(null, 7, true),
                new TestRow("dinosaur", 9, false),
                new TestRow("", 22, true));
    }

    @Override
    protected TestRow getUnusedTestValue()
    {
        return new TestRow("unused", -1, false);
    }

    @Override
    protected ValueBlock blockFromValues(Iterable<TestRow> values)
    {
        RowBlockBuilder blockBuilder = new RowBlockBuilder(List.of(VARCHAR, INTEGER, BOOLEAN), null, 1);
        for (TestRow row : values) {
            if (row == null) {
                blockBuilder.appendNull();
            }
            else {
                blockBuilder.buildEntry(fieldBuilders -> {
                    if (row.name() == null) {
                        fieldBuilders.get(0).appendNull();
                    }
                    else {
                        VARCHAR.writeString(fieldBuilders.get(0), row.name());
                    }
                    INTEGER.writeLong(fieldBuilders.get(1), row.number());
                    BOOLEAN.writeBoolean(fieldBuilders.get(2), row.flag());
                });
            }
        }
        return blockBuilder.buildValueBlock();
    }

    @Override
    protected List<TestRow> blockToValues(ValueBlock valueBlock)
    {
        RowBlock block = (RowBlock) valueBlock;
        List<TestRow> actualValues = new ArrayList<>(block.getPositionCount());
        for (int i = 0; i < block.getPositionCount(); i++) {
            if (block.isNull(i)) {
                actualValues.add(null);
            }
            else {
                SqlRow sqlRow = block.getRow(i);
                actualValues.add(new TestRow(
                        (String) VARCHAR.getObjectValue(sqlRow.getUnderlyingFieldBlock(0), sqlRow.getUnderlyingFieldPosition(0)),
                        INTEGER.getInt(sqlRow.getUnderlyingFieldBlock(1), sqlRow.getUnderlyingFieldPosition(1)),
                        BOOLEAN.getBoolean(sqlRow.getUnderlyingFieldBlock(2), sqlRow.getUnderlyingFieldPosition(2))));
            }
        }
        return actualValues;
    }

    public record TestRow(String name, int number, boolean flag) {}
}
