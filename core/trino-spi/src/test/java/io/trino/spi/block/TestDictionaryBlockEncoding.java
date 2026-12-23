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

import java.util.stream.IntStream;

import static io.trino.spi.block.BlockTestUtils.assertBlockEquals;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.VarcharType.VARCHAR;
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
    public void testLargeDictionaryIsKept()
    {
        BlockBuilder dictionaryBuilder = VARCHAR.createBlockBuilder(null, 2);
        VARCHAR.writeString(dictionaryBuilder, "a".repeat(1000));
        VARCHAR.writeString(dictionaryBuilder, "b".repeat(1000));
        int[] ids = IntStream.range(0, 2000).map(position -> position % 2).toArray();
        Block dictionaryBlock = DictionaryBlock.create(ids.length, dictionaryBuilder.build(), ids);

        // 2 MB when flattened
        Block actualBlock = roundTripBlock(dictionaryBlock);
        assertThat(actualBlock).isInstanceOf(DictionaryBlock.class);
        assertBlockEquals(VARCHAR, actualBlock, dictionaryBlock);

        // 1 MB when flattened, which fits in a page
        actualBlock = roundTripBlock(dictionaryBlock.getRegion(0, 1000));
        assertThat(actualBlock).isInstanceOf(VariableWidthBlock.class);
        assertBlockEquals(VARCHAR, actualBlock, dictionaryBlock.getRegion(0, 1000));
    }

    @Test
    public void testSkewedDictionaryIsKept()
    {
        // half of the positions reference the large entry, which the average entry size hides
        int[] ids = new int[10_000];
        BlockBuilder dictionaryBuilder = VARCHAR.createBlockBuilder(null, 5001);
        VARCHAR.writeString(dictionaryBuilder, "a".repeat(450_000));
        for (int i = 1; i <= 5000; i++) {
            VARCHAR.writeString(dictionaryBuilder, "%04d".formatted(i));
            ids[i] = i;
        }
        Block skewedDictionary = dictionaryBuilder.build();

        Block actualBlock = roundTripBlock(DictionaryBlock.create(ids.length, skewedDictionary, ids));
        assertThat(actualBlock).isInstanceOf(DictionaryBlock.class);
        assertBlockEquals(VARCHAR, ((DictionaryBlock) actualBlock).getDictionary(), skewedDictionary);
        assertThat(((DictionaryBlock) actualBlock).getRawIds()).isEqualTo(ids);
    }

    @Test
    public void testNarrowDictionaryIsFlattened()
    {
        BlockBuilder dictionaryBuilder = BOOLEAN.createFixedSizeBlockBuilder(2);
        BOOLEAN.writeBoolean(dictionaryBuilder, true);
        BOOLEAN.writeBoolean(dictionaryBuilder, false);
        int[] ids = IntStream.range(0, 640_800).map(position -> position % 2).toArray();
        Block dictionaryBlock = DictionaryBlock.create(ids.length, dictionaryBuilder.build(), ids);

        // the ids alone are 2.5 MB
        Block actualBlock = roundTripBlock(dictionaryBlock);
        assertThat(actualBlock).isInstanceOf(BitArrayBlock.class);
        assertThat(actualBlock.getRetainedSizeInBytes()).isLessThan(100_000);
        assertBlockEquals(BOOLEAN, actualBlock, dictionaryBlock);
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
