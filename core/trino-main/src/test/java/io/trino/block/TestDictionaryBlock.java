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

import com.google.common.collect.ImmutableList;
import io.airlift.slice.Slice;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.DictionaryId;
import io.trino.spi.block.IntArrayBlock;
import io.trino.spi.block.RowBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.block.VariableWidthBlockBuilder;
import org.junit.jupiter.api.Test;

import java.util.Optional;
import java.util.stream.IntStream;

import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.block.BlockAssertions.createSlicesBlock;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestDictionaryBlock
        extends AbstractTestBlock
{
    @Test
    public void testConstructionNoPositions()
    {
        Slice[] expectedValues = createExpectedValues(10);
        Block dictionary = createSlicesBlock(expectedValues);

        Block block = DictionaryBlock.create(0, dictionary, new int[] {1, 5, 9});
        assertThat(block).isInstanceOf(VariableWidthBlock.class);
        assertThat(block.getPositionCount()).isEqualTo(0);
    }

    @Test
    public void testConstructionOnePositions()
    {
        Slice[] expectedValues = createExpectedValues(10);
        Block dictionary = createSlicesBlock(expectedValues);

        Block block = DictionaryBlock.create(1, dictionary, new int[] {1, 5, 9});
        assertThat(block).isInstanceOf(VariableWidthBlock.class);
        assertThat(block.getPositionCount()).isEqualTo(1);
        assertThat(VARBINARY.getSlice(block, 0)).isEqualTo(expectedValues[1]);
    }

    @Test
    public void testConstructionSingleEntryDictionary()
    {
        Slice[] expectedValues = createExpectedValues(1);
        Block dictionary = createSlicesBlock(expectedValues);
        Block block = DictionaryBlock.create(5, dictionary, new int[5]);

        assertThat(block).isInstanceOf(RunLengthEncodedBlock.class);
        assertThat(((RunLengthEncodedBlock) block).getValue()).isSameAs(dictionary);
        assertBlock(block, new Slice[] {
                expectedValues[0], expectedValues[0], expectedValues[0], expectedValues[0], expectedValues[0],
        });
    }

    @Test
    public void testConstructionSingleNullEntryDictionary()
    {
        Block block = DictionaryBlock.create(5, createSlicesBlock(new Slice[] {null}), new int[5]);

        assertThat(block).isInstanceOf(RunLengthEncodedBlock.class);
        assertBlock(block, new Slice[] {null, null, null, null, null});
    }

    @Test
    public void testConstructionUnnestDictionary()
    {
        Slice[] expectedValues = createExpectedValues(10);
        Block innerDictionary = createSlicesBlock(expectedValues);
        DictionaryBlock dictionary = (DictionaryBlock) DictionaryBlock.create(4, innerDictionary, new int[] {1, 3, 5, 7});

        Block block = DictionaryBlock.create(2, dictionary, new int[] {1, 3});
        assertThat(block).isInstanceOf(DictionaryBlock.class);
        assertBlock(block, new Slice[] {expectedValues[3], expectedValues[7]});

        Block actualDictionary = ((DictionaryBlock) block).getDictionary();
        assertThat(actualDictionary).isSameAs(innerDictionary);
    }

    @Test
    public void testSizeInBytes()
    {
        Slice[] expectedValues = createExpectedValues(10);
        DictionaryBlock dictionaryBlock = createDictionaryBlock(expectedValues, 100);
        ValueBlock dictionary = dictionaryBlock.getDictionary();
        double averageEntrySize = dictionary.getSizeInBytes() / (double) dictionary.getPositionCount();
        assertThat(dictionaryBlock.getSizeInBytes()).isEqualTo((long) (averageEntrySize * 100));
    }

    @Test
    public void testCopyRegionWithUniqueValues()
    {
        Slice[] expectedValues = createExpectedValues(10);
        DictionaryBlock dictionaryBlock = createDictionaryBlock(expectedValues, 100);

        Block copyRegionBlock = dictionaryBlock.copyRegion(1, 3);

        assertThat(copyRegionBlock).isInstanceOf(VariableWidthBlock.class);
        assertBlock(copyRegionBlock, new Slice[] {expectedValues[1], expectedValues[2], expectedValues[3]});
    }

    @Test
    public void testCopyPositionsWithCompaction()
    {
        Slice[] expectedValues = createExpectedValues(10);
        Slice firstExpectedValue = expectedValues[0];
        DictionaryBlock dictionaryBlock = createDictionaryBlock(expectedValues, 100);

        int[] positionsToCopy = {0, 10, 20, 30, 40};
        Block copiedBlock = dictionaryBlock.copyPositions(positionsToCopy, 0, positionsToCopy.length);

        assertThat(copiedBlock).isInstanceOf(RunLengthEncodedBlock.class);
        assertThat(copiedBlock.getPositionCount()).isEqualTo(positionsToCopy.length);
        assertBlock(copiedBlock, new Slice[] {
                firstExpectedValue, firstExpectedValue, firstExpectedValue, firstExpectedValue, firstExpectedValue,
        });
    }

    @Test
    public void testCopyPositionsWithCompactionsAndReorder()
    {
        Slice[] expectedValues = createExpectedValues(10);
        DictionaryBlock dictionaryBlock = createDictionaryBlock(expectedValues, 100);
        int[] positionsToCopy = {50, 55, 40, 45, 60};

        DictionaryBlock copiedBlock = (DictionaryBlock) dictionaryBlock.copyPositions(positionsToCopy, 0, positionsToCopy.length);

        assertThat(copiedBlock.isCompact()).isTrue();
        assertThat(copiedBlock.getDictionary().getPositionCount()).isEqualTo(2);
        assertThat(copiedBlock.getPositionCount()).isEqualTo(positionsToCopy.length);

        assertBlock(copiedBlock.getDictionary(), new Slice[] {expectedValues[0], expectedValues[5]});
        assertDictionaryIds(copiedBlock, 0, 1, 0, 1, 0);
    }

    @Test
    public void testCopyPositionsSamePosition()
    {
        Slice[] expectedValues = createExpectedValues(10);
        DictionaryBlock dictionaryBlock = createDictionaryBlock(expectedValues, 100);
        int[] positionsToCopy = {52, 52, 52};

        Block copiedBlock = dictionaryBlock.copyPositions(positionsToCopy, 0, positionsToCopy.length);

        assertThat(copiedBlock).isInstanceOf(RunLengthEncodedBlock.class);
        assertThat(copiedBlock.getPositionCount()).isEqualTo(positionsToCopy.length);

        assertBlock(copiedBlock, new Slice[] {expectedValues[2], expectedValues[2], expectedValues[2]});
    }

    @Test
    public void testCopyPositionsNoCompaction()
    {
        Slice[] expectedValues = createExpectedValues(2);
        DictionaryBlock dictionaryBlock = createDictionaryBlock(expectedValues, 100);

        int[] positionsToCopy = {0, 1, 2, 3};
        DictionaryBlock copiedBlock = (DictionaryBlock) dictionaryBlock.copyPositions(positionsToCopy, 0, positionsToCopy.length);

        assertThat(copiedBlock.isCompact()).isTrue();
        assertThat(copiedBlock.getPositionCount()).isEqualTo(positionsToCopy.length);
        assertBlock(copiedBlock.getDictionary(), expectedValues);
    }

    @Test
    public void testCompact()
    {
        Slice[] expectedValues = createExpectedValues(5);
        DictionaryBlock dictionaryBlock = createDictionaryBlockWithUnreferencedKeys(expectedValues, 10);

        assertThat(dictionaryBlock.isCompact()).isEqualTo(false);
        Block compactedBlock = dictionaryBlock.compact();
        assertThat(compactedBlock).isInstanceOf(DictionaryBlock.class);
        DictionaryBlock compactBlock = (DictionaryBlock) compactedBlock;
        assertThat(dictionaryBlock.getDictionarySourceId())
                .isNotEqualTo(compactBlock.getDictionarySourceId());

        assertThat(compactBlock.getDictionary().getPositionCount()).isEqualTo((expectedValues.length / 2) + 1);
        assertBlock(compactBlock.getDictionary(), new Slice[] {expectedValues[0], expectedValues[1], expectedValues[3]});
        assertDictionaryIds(compactBlock, 0, 1, 1, 2, 2, 0, 1, 1, 2, 2);
        assertThat(compactBlock.isCompact()).isEqualTo(true);

        assertThat(compactBlock.compact()).isSameAs(compactBlock);
    }

    @Test
    public void testCompactReferencedPrefix()
    {
        Slice[] expectedValues = createExpectedValues(5);

        // a region whose ids reference only the first entries of the dictionary, each new entry next in order, keeps its ids
        DictionaryBlock prefixBlock = (DictionaryBlock) DictionaryBlock.create(6, createSlicesBlock(expectedValues), new int[] {4, 0, 1, 0, 2, 1}).getRegion(1, 5);
        DictionaryBlock compactBlock = (DictionaryBlock) prefixBlock.compact();
        assertBlock(compactBlock.getDictionary(), new Slice[] {expectedValues[0], expectedValues[1], expectedValues[2]});
        assertDictionaryIds(compactBlock, 0, 1, 0, 2, 1);
    }

    @Test
    public void testCompactRemapsSkippedEntries()
    {
        Slice[] expectedValues = createExpectedValues(5);

        // a region whose ids skip an entry is remapped onto the entries it references
        DictionaryBlock remappedBlock = (DictionaryBlock) DictionaryBlock.create(6, createSlicesBlock(expectedValues), new int[] {4, 0, 1, 3, 0, 3}).getRegion(1, 5);
        DictionaryBlock compactBlock = (DictionaryBlock) remappedBlock.compact();
        assertBlock(compactBlock.getDictionary(), new Slice[] {expectedValues[0], expectedValues[1], expectedValues[3]});
        assertDictionaryIds(compactBlock, 0, 1, 2, 0, 2);

        // a negative id fails compaction instead of being read as a repeated entry
        DictionaryBlock negativeIdBlock = (DictionaryBlock) DictionaryBlock.create(2, createSlicesBlock(expectedValues), new int[] {0, -1});
        assertThatThrownBy(negativeIdBlock::compact).isInstanceOf(ArrayIndexOutOfBoundsException.class);
    }

    @Test
    public void testCompactRowDictionary()
    {
        Slice[] expectedValues = createExpectedValues(2);

        // compacting a row dictionary copies positions even when the referenced rows are a prefix, so its dictionary encoded
        // field is flattened and the serialized block does not change
        Block field = DictionaryBlock.create(3, createSlicesBlock(expectedValues[0], expectedValues[1]), new int[] {1, 0, 1});
        DictionaryBlock rowsBlock = (DictionaryBlock) DictionaryBlock.create(4, RowBlock.fromFieldBlocks(3, new Block[] {field}), new int[] {0, 1, 1, 0});
        Block compactField = ((RowBlock) ((DictionaryBlock) rowsBlock.compact()).getDictionary()).getFieldBlock(0);
        assertThat(compactField).isInstanceOf(VariableWidthBlock.class);
        assertBlock(compactField, new Slice[] {expectedValues[1], expectedValues[0]});
    }

    @Test
    public void testCompactAllKeysReferenced()
    {
        Slice[] expectedValues = createExpectedValues(5);
        DictionaryBlock dictionaryBlock = createDictionaryBlock(expectedValues, 10);
        Block compactBlock = dictionaryBlock.compact();

        // When there is nothing to compact, we return the same block
        assertThat(compactBlock).isSameAs(dictionaryBlock);

        // out of order ids that reference every entry keep the block, also once the first compaction has counted them
        DictionaryBlock reversedBlock = (DictionaryBlock) DictionaryBlock.create(5, createSlicesBlock(expectedValues), new int[] {4, 3, 2, 1, 0});
        Slice[] reversedValues = {expectedValues[4], expectedValues[3], expectedValues[2], expectedValues[1], expectedValues[0]};
        for (int compaction = 0; compaction < 2; compaction++) {
            compactBlock = reversedBlock.compact();
            assertThat(compactBlock).isSameAs(reversedBlock);
            assertBlock(compactBlock, reversedValues);
        }
    }

    @Test
    public void testCompactIdentityDictionary()
    {
        Block dictionary = createSlicesBlock(createExpectedValues(5));
        DictionaryBlock dictionaryBlock = (DictionaryBlock) DictionaryBlock.create(5, dictionary, new int[] {0, 1, 2, 3, 4});

        assertThat(dictionaryBlock.compact()).isSameAs(dictionary);
    }

    @Test
    public void testCompactIdentityGetPositions()
    {
        Block dictionary = createSlicesBlock(createExpectedValues(5));
        DictionaryBlock dictionaryBlock = (DictionaryBlock) DictionaryBlock.create(5, dictionary, new int[] {0, 1, 2, 3, 4});

        DictionaryBlock selectedBlock = (DictionaryBlock) dictionaryBlock.getPositions(new int[] {0, 1, 2, 3, 4}, 0, 5);

        assertThat(selectedBlock.compact()).isSameAs(dictionary);
    }

    @Test
    public void testCompactCopyWithAppendedNull()
    {
        Block dictionary = createSlicesBlock(createExpectedValues(5));
        DictionaryBlock dictionaryBlock = (DictionaryBlock) DictionaryBlock.create(5, dictionary, new int[] {0, 1, 2, 3, 4});

        DictionaryBlock blockWithNull = (DictionaryBlock) dictionaryBlock.copyWithAppendedNull();

        assertThat(blockWithNull.compact()).isSameAs(blockWithNull.getDictionary());
    }

    @Test
    public void testCompactUniqueEntries()
    {
        Slice[] expectedValues = createExpectedValues(10);
        DictionaryBlock dictionaryBlock = (DictionaryBlock) DictionaryBlock.create(4, createSlicesBlock(expectedValues), new int[] {1, 3, 5, 7});

        Block compactBlock = dictionaryBlock.compact();

        assertThat(compactBlock).isInstanceOf(VariableWidthBlock.class);
        assertBlock(compactBlock, new Slice[] {expectedValues[1], expectedValues[3], expectedValues[5], expectedValues[7]});

        // unique ids that reference the first entries of the dictionary in order compact to those entries
        compactBlock = ((DictionaryBlock) DictionaryBlock.create(3, createSlicesBlock(expectedValues), new int[] {0, 1, 2})).compact();
        assertThat(compactBlock).isInstanceOf(VariableWidthBlock.class);
        assertBlock(compactBlock, new Slice[] {expectedValues[0], expectedValues[1], expectedValues[2]});
    }

    @Test
    public void testBasicGetPositions()
    {
        Slice[] expectedValues = createExpectedValues(10);
        Block dictionaryBlock = DictionaryBlock.create(6, createSlicesBlock(expectedValues), new int[] {0, 1, 2, 3, 4, 5});
        assertBlock(dictionaryBlock, new Slice[] {
                expectedValues[0], expectedValues[1], expectedValues[2], expectedValues[3], expectedValues[4], expectedValues[5],
        });
        DictionaryId dictionaryId = ((DictionaryBlock) dictionaryBlock).getDictionarySourceId();

        // first getPositions
        dictionaryBlock = dictionaryBlock.getPositions(new int[] {0, 8, 1, 2, 4, 5, 7, 9}, 2, 4);
        assertBlock(dictionaryBlock, new Slice[] {expectedValues[1], expectedValues[2], expectedValues[4], expectedValues[5]});
        assertThat(((DictionaryBlock) dictionaryBlock).getDictionarySourceId()).isEqualTo(dictionaryId);

        // second getPositions
        dictionaryBlock = dictionaryBlock.getPositions(new int[] {0, 1, 3, 0, 0}, 0, 3);
        assertBlock(dictionaryBlock, new Slice[] {expectedValues[1], expectedValues[2], expectedValues[5]});
        assertThat(((DictionaryBlock) dictionaryBlock).getDictionarySourceId()).isEqualTo(dictionaryId);

        // third getPositions; we do not validate if -1 is an invalid position
        dictionaryBlock = dictionaryBlock.getPositions(new int[] {-1, -1, 0, 1, 2}, 2, 3);
        assertBlock(dictionaryBlock, new Slice[] {expectedValues[1], expectedValues[2], expectedValues[5]});
        assertThat(((DictionaryBlock) dictionaryBlock).getDictionarySourceId()).isEqualTo(dictionaryId);

        // mixed getPositions
        dictionaryBlock = dictionaryBlock.getPositions(new int[] {0, 2, 2}, 0, 3);
        assertBlock(dictionaryBlock, new Slice[] {expectedValues[1], expectedValues[5], expectedValues[5]});
        assertThat(((DictionaryBlock) dictionaryBlock).getDictionarySourceId()).isEqualTo(dictionaryId);

        // duplicated getPositions
        dictionaryBlock = dictionaryBlock.getPositions(new int[] {1, 1, 1, 1, 1}, 0, 5);
        assertBlock(dictionaryBlock, new Slice[] {
                expectedValues[5], expectedValues[5], expectedValues[5], expectedValues[5], expectedValues[5],
        });
        assertThat(((DictionaryBlock) dictionaryBlock).getDictionarySourceId()).isEqualTo(dictionaryId);

        // out of range
        final Block finalDictionaryBlock = dictionaryBlock;
        for (int position : ImmutableList.of(-1, 6)) {
            assertThatThrownBy(() -> finalDictionaryBlock.getPositions(new int[] {position}, 0, 1))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("Invalid position %d in block with %d positions", position, finalDictionaryBlock.getPositionCount());
        }

        for (int offset : ImmutableList.of(-1, 6)) {
            assertThatThrownBy(() -> finalDictionaryBlock.getPositions(new int[] {0}, offset, 1))
                    .isInstanceOf(IndexOutOfBoundsException.class)
                    .hasMessage("Invalid offset %d and length 1 in array with 1 elements", offset);
        }

        for (int length : ImmutableList.of(-1, 6)) {
            assertThatThrownBy(() -> finalDictionaryBlock.getPositions(new int[] {0}, 0, length))
                    .isInstanceOf(IndexOutOfBoundsException.class)
                    .hasMessage("Invalid offset 0 and length %d in array with 1 elements", length);
        }
    }

    @Test
    public void testCompactGetPositions()
    {
        DictionaryBlock block = (DictionaryBlock) DictionaryBlock.create(6, createSlicesBlock(createExpectedValues(6)), new int[] {0, 1, 2, 3, 4, 5});

        // 3, 3, 4, 5, 2, 0, 1, 1
        block = (DictionaryBlock) block.getPositions(new int[] {3, 3, 4, 5, 2, 0, 1, 1}, 0, 7);
        assertThat(block.isCompact()).isTrue();

        // 3, 3, 4, 5, 2, 0, 1, 1, 0, 2, 5, 4, 3
        block = (DictionaryBlock) block.getPositions(new int[] {0, 1, 2, 3, 4, 5, 6, 6, 5, 4, 3, 2, 1}, 0, 12);
        assertThat(block.isCompact()).isTrue();

        // 3, 4, 3, 4, 3
        block = (DictionaryBlock) block.getPositions(new int[] {0, 2, 0, 2, 0}, 0, 5);
        assertThat(block.isCompact()).isFalse();

        block = (DictionaryBlock) block.compact();
        // 3, 4, 4, 4
        block = (DictionaryBlock) block.getPositions(new int[] {0, 1, 1, 1}, 0, 4);
        assertThat(block.isCompact()).isTrue();

        // 4, 4, 4, 4
        block = (DictionaryBlock) block.getPositions(new int[] {1, 1, 1, 1}, 0, 4);
        assertThat(block.isCompact()).isFalse();

        assertThat(block.getPositions(new int[] {0}, 0, 1)).isInstanceOf(VariableWidthBlock.class);
        assertThat(block.getPositions(new int[] {}, 0, 0)).isInstanceOf(VariableWidthBlock.class);

        Block compactBlock = block.compact();
        assertThat(compactBlock).isInstanceOf(RunLengthEncodedBlock.class);
        assertBlock(compactBlock, new Slice[] {
                createExpectedValue(4), createExpectedValue(4), createExpectedValue(4), createExpectedValue(4),
        });
    }

    @Test
    public void testEstimatedDataSizeForStats()
    {
        int positionCount = 10;
        int dictionaryPositionCount = 100;
        Slice[] expectedValues = createExpectedValues(positionCount);
        DictionaryBlock dictionaryBlock = createDictionaryBlock(expectedValues, dictionaryPositionCount);
        for (int position = 0; position < dictionaryPositionCount; position++) {
            assertThat(dictionaryBlock.getEstimatedDataSizeForStats(position)).isEqualTo(expectedValues[position % positionCount].length());
        }
    }

    @Test
    public void testDictionarySizes()
    {
        assertDictionarySizeMethods(new IntArrayBlock(100, Optional.empty(), IntStream.range(0, 100).toArray()));
        assertDictionarySizeMethods(createSlicesBlock(createExpectedValues(100)));
    }

    private static void assertDictionarySizeMethods(Block dictionary)
    {
        assertThat(dictionary).isNotInstanceOf(DictionaryBlock.class);

        int entryCount = dictionary.getPositionCount();
        assertThat(entryCount > 0).isTrue();

        double averageEntrySize = dictionary.getSizeInBytes() / (double) entryCount;

        int[] allIds = IntStream.range(0, entryCount).toArray();
        Block dictionaryBlock = DictionaryBlock.create(allIds.length, dictionary, allIds);
        assertThat(dictionaryBlock.getSizeInBytes()).isEqualTo(dictionary.getSizeInBytes());

        int firstHalfLength = entryCount / 2;
        int secondHalfLength = entryCount - firstHalfLength;
        int[] firstHalfIds = IntStream.range(0, firstHalfLength).toArray();
        int[] secondHalfIds = IntStream.range(firstHalfLength, entryCount).toArray();

        assertThat(DictionaryBlock.create(firstHalfIds.length, dictionary, firstHalfIds).getSizeInBytes()).isEqualTo((long) (averageEntrySize * firstHalfLength));
        assertThat(DictionaryBlock.create(secondHalfIds.length, dictionary, secondHalfIds).getSizeInBytes()).isEqualTo((long) (averageEntrySize * secondHalfLength));
        assertThat(dictionaryBlock.getRegionSizeInBytes(0, firstHalfLength)).isEqualTo((long) (averageEntrySize * firstHalfLength));
        assertThat(dictionaryBlock.getRegionSizeInBytes(firstHalfLength, secondHalfLength)).isEqualTo((long) (averageEntrySize * secondHalfLength));
        assertThat(dictionaryBlock.getRegionSizeInBytes(0, 0)).isEqualTo(dictionaryBlock.getRegion(0, 0).getSizeInBytes());
        assertThat(dictionaryBlock.getRegionSizeInBytes(1, 1)).isEqualTo(dictionaryBlock.getRegion(1, 1).getSizeInBytes());
    }

    private static DictionaryBlock createDictionaryBlockWithUnreferencedKeys(Slice[] expectedValues, int positionCount)
    {
        checkArgument(positionCount >= 2, "positionCount must be at least 2 for a dictionary block");

        // adds references to 0 and all odd indexes
        int dictionarySize = expectedValues.length;
        int[] ids = new int[positionCount];

        for (int i = 0; i < positionCount; i++) {
            int index = i % dictionarySize;
            if (index % 2 == 0 && index != 0) {
                index--;
            }
            ids[i] = index;
        }
        return (DictionaryBlock) DictionaryBlock.create(ids.length, createSlicesBlock(expectedValues), ids);
    }

    private static DictionaryBlock createDictionaryBlock(Slice[] expectedValues, int positionCount)
    {
        checkArgument(positionCount >= 2, "positionCount must be at least 2 for a dictionary block");
        int dictionarySize = expectedValues.length;
        int[] ids = new int[positionCount];

        for (int i = 0; i < positionCount; i++) {
            ids[i] = i % dictionarySize;
        }
        return (DictionaryBlock) DictionaryBlock.create(ids.length, createSlicesBlock(expectedValues), ids);
    }

    private static BlockBuilder createBlockBuilder()
    {
        return new VariableWidthBlockBuilder(null, 100, 1);
    }

    private static void assertDictionaryIds(DictionaryBlock dictionaryBlock, int... expected)
    {
        assertThat(dictionaryBlock.getPositionCount()).isEqualTo(expected.length);
        for (int position = 0; position < dictionaryBlock.getPositionCount(); position++) {
            assertThat(dictionaryBlock.getId(position)).isEqualTo(expected[position]);
        }
    }

    @Override
    protected <T> void assertPositionValue(Block block, int position, T expectedValue)
    {
        if (expectedValue == null) {
            assertThat(block.isNull(position)).isTrue();
            return;
        }

        assertThat(block.isNull(position)).isFalse();
        VariableWidthBlock variableWidthBlock = (VariableWidthBlock) block.getUnderlyingValueBlock();
        assertThat(variableWidthBlock.getSlice(block.getUnderlyingValuePosition(position))).isEqualTo(expectedValue);
    }
}
