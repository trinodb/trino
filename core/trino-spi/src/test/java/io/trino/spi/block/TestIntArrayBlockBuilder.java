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

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

final class TestIntArrayBlockBuilder
        extends AbstractTestBlockBuilder<Integer>
{
    @Test
    public void testAppendPositionsFromSeveralBlocksUpdatesBlockBuilderStatus()
    {
        ValueBlock[] sources = {blockFromValues(List.of(1, 2)), blockFromValues(Arrays.asList(null, 3))};
        PageBuilderStatus pageBuilderStatus = new PageBuilderStatus(Integer.MAX_VALUE);
        BlockBuilder builder = new IntArrayBlockBuilder(pageBuilderStatus.createBlockBuilderStatus(), 1);

        builder.appendPositions(sources, new int[] {0, 1, 0}, new int[] {1, 1, 0}, 0, 3);
        assertThat(pageBuilderStatus.getSizeInBytes()).isEqualTo(3 * IntArrayBlock.SIZE_IN_BYTES_PER_POSITION);
        builder.appendPositions(sources, new int[] {0, 1}, new int[] {1, 0}, 0, 2);
        assertThat(pageBuilderStatus.getSizeInBytes()).isEqualTo(5 * IntArrayBlock.SIZE_IN_BYTES_PER_POSITION);
    }

    @Override
    protected BlockBuilder createBlockBuilder()
    {
        return new IntArrayBlockBuilder(null, 1);
    }

    @Override
    protected List<Integer> getTestValues()
    {
        return List.of(10, 11, 12, 13, 14);
    }

    @Override
    protected Integer getUnusedTestValue()
    {
        return -1;
    }

    @Override
    protected ValueBlock blockFromValues(Iterable<Integer> values)
    {
        IntArrayBlockBuilder blockBuilder = new IntArrayBlockBuilder(null, 1);
        for (Integer value : values) {
            if (value == null) {
                blockBuilder.appendNull();
            }
            else {
                blockBuilder.writeInt(value);
            }
        }
        return blockBuilder.buildValueBlock();
    }

    @Override
    protected List<Integer> blockToValues(ValueBlock valueBlock)
    {
        IntArrayBlock intArrayBlock = (IntArrayBlock) valueBlock;
        List<Integer> actualValues = new ArrayList<>(intArrayBlock.getPositionCount());
        for (int i = 0; i < intArrayBlock.getPositionCount(); i++) {
            if (intArrayBlock.isNull(i)) {
                actualValues.add(null);
            }
            else {
                actualValues.add(intArrayBlock.getInt(i));
            }
        }
        return actualValues;
    }
}
