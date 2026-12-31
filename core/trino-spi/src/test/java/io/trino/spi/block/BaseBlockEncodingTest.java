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
import io.airlift.slice.SliceInput;
import io.trino.spi.type.TestingTypeManager;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeId;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Objects;
import java.util.Random;
import java.util.stream.Stream;

import static io.trino.spi.block.BlockTestUtils.assertBlockEquals;
import static org.assertj.core.api.Assertions.assertThat;

abstract class BaseBlockEncodingTest<T>
{
    private static final int[] RANDOM_BLOCK_SIZES = {2, 4, 8, 9, 16, 17, 32, 33, 64, 65, 1000, 1000000};

    private final TestingTypeManager typeManager = new TestingTypeManager();
    private final BlockEncodingSerde blockEncodingSerde = new TestingBlockEncodingSerde(this::findType);

    protected abstract Type getType();

    protected abstract void write(BlockBuilder blockBuilder, T value);

    protected abstract T randomValue(Random random);

    @Test
    public void testEmpty()
    {
        roundTrip();
    }

    @Test
    public void testSingleNull()
    {
        roundTrip((T) null);
    }

    @Test
    public void testSingleValue()
    {
        roundTrip(randomValue(getRandom()));
    }

    @Test
    public void testNullAtTheBeginningAndEnd()
    {
        Random random = getRandom();
        roundTrip(null, null, randomValue(random), null, randomValue(random), null, null);
    }

    @Test
    public void testBlocksOf8()
    {
        Random random = getRandom();

        Object[] values = Stream.of(
                        BlockFill.MIXED,
                        BlockFill.ONLY_NULLS,
                        BlockFill.MIXED,
                        BlockFill.ONLY_VALUES,
                        BlockFill.MIXED,
                        BlockFill.ONLY_NULLS,
                        BlockFill.ONLY_VALUES,
                        BlockFill.MIXED)
                .map(fill -> getObjects(8, fill, random))
                .flatMap(Arrays::stream)
                .toArray();

        roundTrip(values);
    }

    @Test
    public void testRandomData()
    {
        for (int size : RANDOM_BLOCK_SIZES) {
            for (BlockFill fill : BlockFill.values()) {
                roundTrip(getObjects(size, fill, getRandom()));
            }
        }
    }

    @Test
    public void testRegions()
    {
        Random random = getRandom();
        Object[] values = getObjects(200, BlockFill.MIXED, random);
        // position 0 is null, so a region starting at 1 has nested element offsets starting at zero; positions
        // [64, 128) hold no nulls, and the positions on either side are null
        values[0] = null;
        values[63] = null;
        for (int position = 64; position < 128; position++) {
            values[position] = randomValue(random);
        }
        values[128] = null;
        Block block = buildBlock(values);

        // regions starting on and off a 64-position word boundary, ending mid-word and on a word boundary, plus an
        // empty region; a decoded region may have nulls exactly when the region has a null
        int[][] regions = {{0, 64}, {0, 100}, {1, 63}, {1, 100}, {63, 66}, {64, 0}, {64, 64}, {64, 136}, {65, 40}, {65, 63}, {129, 71}};
        for (int[] region : regions) {
            int offset = region[0];
            int length = region[1];
            Block actualBlock = assertRoundTrip(block.getRegion(offset, length));
            assertThat(actualBlock.mayHaveNull())
                    .describedAs("region at %s with length %s", offset, length)
                    .isEqualTo(Arrays.stream(values, offset, offset + length).anyMatch(Objects::isNull));
        }
    }

    private Object[] getObjects(int size, BlockFill fill, Random random)
    {
        Object[] values = new Object[size];
        for (int i = 0; i < size; i++) {
            switch (fill) {
                case ONLY_NULLS -> values[i] = null;
                case ONLY_VALUES -> values[i] = randomValue(random);
                case MIXED -> {
                    if (random.nextBoolean()) {
                        values[i] = null;
                    }
                    else {
                        values[i] = randomValue(random);
                    }
                }
            }
        }
        return values;
    }

    protected final void roundTrip(Object... values)
    {
        assertRoundTrip(buildBlock(values));
    }

    private Block buildBlock(Object... values)
    {
        BlockBuilder blockBuilder = createBlockBuilder(values.length);

        for (Object value : values) {
            if (value == null) {
                blockBuilder.appendNull();
            }
            else {
                //noinspection unchecked
                write(blockBuilder, (T) value);
            }
        }

        return blockBuilder.build();
    }

    private Block assertRoundTrip(Block expectedBlock)
    {
        DynamicSliceOutput sliceOutput = new DynamicSliceOutput(1024);
        blockEncodingSerde.writeBlock(sliceOutput, expectedBlock);
        SliceInput input = sliceOutput.slice().getInput();
        Block actualBlock = blockEncodingSerde.readBlock(input);
        assertThat(input.isReadable()).isFalse();
        assertThat(actualBlock.getPositionCount()).isEqualTo(expectedBlock.getPositionCount());
        assertBlockEquals(getType(), actualBlock, expectedBlock);
        return actualBlock;
    }

    private Type findType(TypeId typeId)
    {
        // the testing type manager resolves only simple types by type id, so resolve the parametric type under test here
        Type type = getType();
        if (type.getTypeId().equals(typeId)) {
            return type;
        }
        return typeManager.getType(typeId);
    }

    private BlockBuilder createBlockBuilder(int length)
    {
        return getType().createBlockBuilder(null, length);
    }

    private static Random getRandom()
    {
        return new Random(32167);
    }

    private enum BlockFill
    {
        ONLY_NULLS,
        ONLY_VALUES,
        MIXED,
    }
}
