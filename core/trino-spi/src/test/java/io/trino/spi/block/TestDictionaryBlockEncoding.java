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

import io.airlift.slice.DynamicSliceOutput;
import org.junit.jupiter.api.Test;

import static io.trino.spi.block.BlockTestUtils.assertBlockEquals;
import static io.trino.spi.block.PageBuilderStatus.DEFAULT_MAX_PAGE_SIZE_IN_BYTES;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.lang.Math.toIntExact;
import static org.assertj.core.api.Assertions.assertThat;

final class TestDictionaryBlockEncoding
{
    private final BlockEncodingSerde blockEncodingSerde = new TestingBlockEncodingSerde();
    private final Block dictionary = buildTestDictionary();

    @Test
    public void testRoundTrip()
    {
        int positionCount = 40;

        // build ids
        int[] ids = new int[positionCount];
        for (int i = 0; i < 40; i++) {
            ids[i] = i % 4;
        }

        DictionaryBlock dictionaryBlock = (DictionaryBlock) DictionaryBlock.create(ids.length, dictionary, ids);

        Block actualBlock = roundTripBlock(dictionaryBlock);
        assertBlockEquals(VARCHAR, actualBlock, dictionaryBlock);
    }

    @Test
    public void testNonSequentialDictionaryUnnest()
    {
        int[] ids = {3, 2, 1, 0};
        DictionaryBlock dictionaryBlock = (DictionaryBlock) DictionaryBlock.create(ids.length, dictionary, ids);

        Block actualBlock = roundTripBlock(dictionaryBlock);
        assertBlockEquals(VARCHAR, actualBlock, dictionary.getPositions(ids, 0, 4));
    }

    @Test
    public void testNonSequentialDictionaryUnnestWithGaps()
    {
        int[] ids = {3, 2, 0};
        DictionaryBlock dictionaryBlock = (DictionaryBlock) DictionaryBlock.create(ids.length, dictionary, ids);

        Block actualBlock = roundTripBlock(dictionaryBlock);
        assertThat(actualBlock).isInstanceOf(VariableWidthBlock.class);
        assertBlockEquals(VARCHAR, actualBlock, dictionary.getPositions(ids, 0, 3));
    }

    @Test
    public void testSequentialDictionaryUnnest()
    {
        int[] ids = {0, 1, 2, 3};
        DictionaryBlock dictionaryBlock = (DictionaryBlock) DictionaryBlock.create(ids.length, dictionary, ids);

        Block actualBlock = roundTripBlock(dictionaryBlock);
        assertThat(actualBlock).isInstanceOf(VariableWidthBlock.class);
        assertBlockEquals(VARCHAR, actualBlock, dictionary.getPositions(ids, 0, 4));
    }

    @Test
    public void testDictionaryIsKeptWhenFlattenedSizeExceedsPageSize()
    {
        BlockBuilder dictionaryBuilder = VARCHAR.createBlockBuilder(null, 2);
        VARCHAR.writeString(dictionaryBuilder, "a".repeat(1000));
        VARCHAR.writeString(dictionaryBuilder, "b".repeat(1000));
        Block largeDictionary = dictionaryBuilder.build();
        // the largest number of positions that flatten to at most a page
        int flattenedPositionCount = toIntExact(DEFAULT_MAX_PAGE_SIZE_IN_BYTES * 2L / largeDictionary.getSizeInBytes());

        Block flattened = roundTripBlock(alternatingDictionaryBlock(largeDictionary, flattenedPositionCount));
        assertThat(flattened).isInstanceOf(VariableWidthBlock.class);
        assertBlockEquals(VARCHAR, flattened, alternatingDictionaryBlock(largeDictionary, flattenedPositionCount));

        Block kept = roundTripBlock(alternatingDictionaryBlock(largeDictionary, flattenedPositionCount + 1));
        assertThat(kept).isInstanceOf(DictionaryBlock.class);
        assertThat(((DictionaryBlock) kept).getDictionary().getPositionCount()).isEqualTo(2);
        assertBlockEquals(VARCHAR, kept, alternatingDictionaryBlock(largeDictionary, flattenedPositionCount + 1));
    }

    private static Block alternatingDictionaryBlock(Block dictionary, int positionCount)
    {
        int[] ids = new int[positionCount];
        for (int i = 0; i < positionCount; i++) {
            ids[i] = i % dictionary.getPositionCount();
        }
        return DictionaryBlock.create(positionCount, dictionary, ids);
    }

    private Block roundTripBlock(Block block)
    {
        DynamicSliceOutput sliceOutput = new DynamicSliceOutput(1024);
        blockEncodingSerde.writeBlock(sliceOutput, block);
        return blockEncodingSerde.readBlock(sliceOutput.slice().getInput());
    }

    private static Block buildTestDictionary()
    {
        // build dictionary
        BlockBuilder dictionaryBuilder = VARCHAR.createBlockBuilder(null, 4);
        VARCHAR.writeString(dictionaryBuilder, "alice");
        VARCHAR.writeString(dictionaryBuilder, "bob");
        VARCHAR.writeString(dictionaryBuilder, "charlie");
        VARCHAR.writeString(dictionaryBuilder, "dave");
        return dictionaryBuilder.build();
    }
}
