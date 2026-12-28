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

import com.google.common.collect.Iterables;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static java.util.Collections.nCopies;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

abstract class AbstractTestBlockBuilder<T>
{
    private static final int[] OFFSETS = {0, 2};

    protected abstract BlockBuilder createBlockBuilder();

    protected abstract List<T> getTestValues();

    protected abstract T getUnusedTestValue();

    protected abstract ValueBlock blockFromValues(Iterable<T> values);

    protected abstract List<T> blockToValues(ValueBlock valueBlock);

    @Test
    public void verifyTestData()
    {
        List<T> values = getTestValues();
        verifyTestValues(values);

        ValueBlock valueBlock = blockFromValues(values);
        assertThat(blockToValues(valueBlock)).isEqualTo(values);
    }

    protected void verifyTestValues(List<T> values)
    {
        assertThat(values)
                .hasSize(5)
                .doesNotHaveDuplicates()
                .doesNotContainNull()
                .doesNotContain(getUnusedTestValue());
    }

    @Test
    public void testAppend()
    {
        List<T> values = getTestValues();
        for (int offset : OFFSETS) {
            ValueBlock inputValues = createOffsetBlock(values, offset);

            BlockBuilder blockBuilder = createBlockBuilder();
            blockBuilder.append(inputValues, 1);
            blockBuilder.append(inputValues, 3);
            blockBuilder.append(inputValues, 1);
            blockBuilder.append(inputValues, 3);
            ValueBlock valueBlock = blockBuilder.buildValueBlock();

            assertThat(valueBlock.mayHaveNull()).isFalse();

            List<T> actualValues = blockToValues(valueBlock);
            assertThat(actualValues).containsExactly(values.get(1), values.get(3), values.get(1), values.get(3));
        }
    }

    @Test
    public void testAppendWithNulls()
    {
        List<T> values = getTestValues();
        for (int offset : OFFSETS) {
            ValueBlock inputValues = createOffsetBlockWithOddPositionsNull(values, offset);

            BlockBuilder blockBuilder = createBlockBuilder();
            blockBuilder.append(inputValues, 1);
            blockBuilder.append(inputValues, 3);
            ValueBlock valueBlock = blockBuilder.buildValueBlock();

            assertThat(valueBlock.mayHaveNull()).isTrue();

            List<T> actualValues = blockToValues(valueBlock);
            assertThat(actualValues).hasSize(2).containsOnlyNulls();

            // add a non-null value
            blockBuilder.append(inputValues, 2);
            valueBlock = blockBuilder.buildValueBlock();

            actualValues = blockToValues(valueBlock);
            assertThat(actualValues).containsExactly(null, null, values.get(2));
        }
    }

    @Test
    public void testAppendRepeated()
    {
        List<T> values = getTestValues();
        for (int offset : OFFSETS) {
            ValueBlock inputValues = createOffsetBlock(values, offset);

            BlockBuilder blockBuilder = createBlockBuilder();
            blockBuilder.appendRepeated(inputValues, 1, 10);
            blockBuilder.appendRepeated(inputValues, 3, 10);
            ValueBlock valueBlock = blockBuilder.buildValueBlock();

            assertThat(valueBlock.mayHaveNull()).isFalse();

            List<T> actualValues = blockToValues(valueBlock);
            assertThat(actualValues).containsExactlyElementsOf(Iterables.concat(nCopies(10, values.get(1)), nCopies(10, values.get(3))));
        }
    }

    @Test
    public void testAppendRepeatedWithNulls()
    {
        List<T> values = getTestValues();
        for (int offset : OFFSETS) {
            ValueBlock inputValues = createOffsetBlockWithOddPositionsNull(values, offset);

            BlockBuilder blockBuilder = createBlockBuilder();
            blockBuilder.appendRepeated(inputValues, 1, 10);
            blockBuilder.appendRepeated(inputValues, 3, 10);
            ValueBlock valueBlock = blockBuilder.buildValueBlock();

            assertThat(valueBlock.mayHaveNull()).isTrue();

            List<T> actualValues = blockToValues(valueBlock);
            assertThat(actualValues).hasSize(20).containsOnlyNulls();

            // an all-null block should be converted to a RunLengthEncodedBlock
            assertThat(blockBuilder.build()).isInstanceOf(RunLengthEncodedBlock.class);

            // add some non-null values
            blockBuilder.appendRepeated(inputValues, 2, 10);
            valueBlock = blockBuilder.buildValueBlock();

            actualValues = blockToValues(valueBlock);
            assertThat(actualValues).containsExactlyElementsOf(Iterables.concat(nCopies(20, null), nCopies(10, values.get(2))));
        }
    }

    @Test
    public void testAppendRange()
    {
        List<T> values = getTestValues();
        for (int offset : OFFSETS) {
            ValueBlock inputValues = createOffsetBlock(values, offset);

            BlockBuilder blockBuilder = createBlockBuilder();
            blockBuilder.appendRange(inputValues, 1, 3);
            blockBuilder.appendRange(inputValues, 2, 3);
            ValueBlock valueBlock = blockBuilder.buildValueBlock();

            assertThat(valueBlock.mayHaveNull()).isFalse();

            List<T> actualValues = blockToValues(valueBlock);
            assertThat(actualValues).containsExactlyElementsOf(Iterables.concat(values.subList(1, 4), values.subList(2, 5)));
        }
    }

    @Test
    public void testAppendRangeWithNulls()
    {
        List<T> values = getTestValues();
        for (int offset : OFFSETS) {
            ValueBlock inputValues = createOffsetBlockWithOddPositionsNull(values, offset);

            BlockBuilder blockBuilder = createBlockBuilder();
            blockBuilder.appendRange(inputValues, 1, 3);
            blockBuilder.appendRange(inputValues, 2, 3);
            ValueBlock valueBlock = blockBuilder.buildValueBlock();

            assertThat(valueBlock.mayHaveNull()).isTrue();

            List<T> actualValues = blockToValues(valueBlock);
            assertThat(actualValues).containsExactly(null, values.get(2), null, values.get(2), null, values.get(4));
        }
    }

    @Test
    public void testAppendPositions()
    {
        List<T> values = getTestValues();
        for (int offset : OFFSETS) {
            ValueBlock inputValues = createOffsetBlock(values, offset);

            BlockBuilder blockBuilder = createBlockBuilder();
            blockBuilder.appendPositions(inputValues, new int[] {-100, 1, 3, 2, -100}, 1, 3);
            blockBuilder.appendPositions(inputValues, new int[] {-100, 4, 0, -100}, 1, 2);
            ValueBlock valueBlock = blockBuilder.buildValueBlock();

            assertThat(valueBlock.mayHaveNull()).isFalse();

            List<T> actualValues = blockToValues(valueBlock);
            assertThat(actualValues).containsExactly(values.get(1), values.get(3), values.get(2), values.get(4), values.get(0));
        }
    }

    @Test
    public void testAppendPositionsWithNull()
    {
        List<T> values = getTestValues();
        for (int offset : OFFSETS) {
            ValueBlock inputValues = createOffsetBlockWithOddPositionsNull(values, offset);

            BlockBuilder blockBuilder = createBlockBuilder();
            blockBuilder.appendPositions(inputValues, new int[] {-100, 1, 3, 2, -100}, 1, 3);
            blockBuilder.appendPositions(inputValues, new int[] {-100, 4, 0, -100}, 1, 2);
            ValueBlock valueBlock = blockBuilder.buildValueBlock();

            assertThat(valueBlock.mayHaveNull()).isTrue();

            List<T> actualValues = blockToValues(valueBlock);
            assertThat(actualValues).containsExactly(null, null, values.get(2), values.get(4), values.get(0));
        }
    }

    @Test
    public void testAppendPositionsFromSeveralBlocks()
    {
        List<T> values = getTestValues();
        for (int offset : OFFSETS) {
            ValueBlock[] inputBlocks = {
                    createOffsetBlock(values, offset),
                    createOffsetBlock(values.reversed(), offset),
                    // never selected
                    null,
                    createOffsetBlockWithOddPositionsNull(values, offset),
            };

            BlockBuilder blockBuilder = createBlockBuilder();
            blockBuilder.appendPositions(inputBlocks, new int[] {-100, 0, 1, 1, 0, -100}, new int[] {-100, 0, 1, 0, 2, -100}, 1, 4);
            assertThat(blockBuilder.buildValueBlock().mayHaveNull()).isFalse();
            blockBuilder.appendPositions(inputBlocks, new int[] {-100, 0, 3, 3}, new int[] {-100, 1, 1, 2}, 1, 3);
            assertThat(blockBuilder.buildValueBlock().mayHaveNull()).isTrue();
            // append non-null values to a builder that already has nulls
            blockBuilder.appendPositions(inputBlocks, new int[] {1, 0}, new int[] {4, 4}, 0, 2);
            blockBuilder.appendPositions(inputBlocks, new int[] {-100, 1, -100}, new int[] {-100, 3, -100}, 1, 1);

            assertThat(blockToValues(blockBuilder.buildValueBlock())).containsExactly(
                    values.get(0),
                    values.get(3),
                    values.get(4),
                    values.get(2),
                    values.get(1),
                    null,
                    values.get(2),
                    values.get(0),
                    values.get(4),
                    values.get(1));

            blockBuilder = createBlockBuilder();
            blockBuilder.appendPositions(inputBlocks, new int[] {3, 3}, new int[] {1, 3}, 0, 2);
            // an all-null block should be converted to a RunLengthEncodedBlock
            assertThat(blockBuilder.build()).isInstanceOf(RunLengthEncodedBlock.class);
            assertThat(blockToValues(blockBuilder.buildValueBlock())).containsExactly(null, null);
            blockBuilder.appendPositions(inputBlocks, new int[] {3, 0}, new int[] {1, 2}, 0, 2);
            assertThat(blockToValues((ValueBlock) blockBuilder.build())).containsExactly(null, null, null, values.get(2));

            // select only non-null values from a block with nulls
            blockBuilder = createBlockBuilder();
            blockBuilder.appendPositions(inputBlocks, new int[] {3, 3}, new int[] {4, 0}, 0, 2);
            assertThat(blockBuilder.build().mayHaveNull()).isFalse();
            assertThat(blockToValues((ValueBlock) blockBuilder.build())).containsExactly(values.get(4), values.get(0));
        }
    }

    @Test
    public void testAppendPositionsFromSeveralBlocksChecksRange()
    {
        ValueBlock[] inputBlocks = {createOffsetBlock(getTestValues(), 0)};
        int[] twoElements = new int[2];
        int[] threeElements = new int[3];
        BlockBuilder blockBuilder = createBlockBuilder();

        blockBuilder.appendPositions(inputBlocks, twoElements, twoElements, 2, 0);
        assertThatThrownBy(() -> blockBuilder.appendPositions(inputBlocks, twoElements, twoElements, -1, 2))
                .isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> blockBuilder.appendPositions(inputBlocks, twoElements, twoElements, 1, -1))
                .isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> blockBuilder.appendPositions(inputBlocks, twoElements, threeElements, 1, 2))
                .isInstanceOf(IndexOutOfBoundsException.class);
        assertThatThrownBy(() -> blockBuilder.appendPositions(inputBlocks, threeElements, twoElements, 1, 2))
                .isInstanceOf(IndexOutOfBoundsException.class);
        assertThat(blockBuilder.getPositionCount()).isZero();
    }

    @Test
    public void testResetTo()
    {
        List<T> values = getTestValues();
        for (int offset : OFFSETS) {
            ValueBlock inputValues = createOffsetBlock(values, offset);

            BlockBuilder blockBuilder = createBlockBuilder();
            blockBuilder.appendRange(inputValues, 0, inputValues.getPositionCount());
            assertThat(blockToValues(blockBuilder.buildValueBlock())).containsExactlyElementsOf(values);

            blockBuilder.resetTo(4);
            assertThat(blockToValues(blockBuilder.buildValueBlock())).containsExactlyElementsOf(values.subList(0, 4));

            blockBuilder.appendRange(inputValues, 0, inputValues.getPositionCount());
            assertThat(blockToValues(blockBuilder.buildValueBlock())).containsExactlyElementsOf(Iterables.concat(values.subList(0, 4), values));

            blockBuilder.resetTo(0);
            assertThat(blockToValues(blockBuilder.buildValueBlock())).isEmpty();

            blockBuilder.appendRange(inputValues, 0, inputValues.getPositionCount());
            assertThat(blockToValues(blockBuilder.buildValueBlock())).containsExactlyElementsOf(values);
        }
    }

    @Test
    public void testResetToThenAppendNulls()
    {
        List<T> values = getTestValues();
        for (int offset : OFFSETS) {
            ValueBlock inputValues = createOffsetBlock(values, offset);
            ValueBlock inputValuesWithNull = createOffsetBlockWithOddPositionsNull(values, offset);

            BlockBuilder blockBuilder = createBlockBuilder();
            blockBuilder.appendRange(inputValues, 0, inputValues.getPositionCount());

            blockBuilder.resetTo(0);
            blockBuilder.appendNull();
            assertThat(blockToValues(blockBuilder.buildValueBlock())).containsExactly((T) null);

            blockBuilder.resetTo(0);
            blockBuilder.appendRepeated(inputValuesWithNull, 1, 3);
            assertThat(blockToValues(blockBuilder.buildValueBlock())).containsExactly(null, null, null);

            blockBuilder.resetTo(0);
            blockBuilder.appendRange(inputValuesWithNull, 1, 3);
            assertThat(blockToValues(blockBuilder.buildValueBlock())).containsExactly(null, values.get(2), null);

            blockBuilder.resetTo(0);
            blockBuilder.appendPositions(inputValuesWithNull, new int[] {1, 2, 3}, 0, 3);
            assertThat(blockToValues(blockBuilder.buildValueBlock())).containsExactly(null, values.get(2), null);

            blockBuilder.resetTo(0);
            blockBuilder.appendPositions(new ValueBlock[] {inputValues, inputValuesWithNull}, new int[] {0, 1, 0}, new int[] {0, 1, 2}, 0, 3);
            assertThat(blockToValues(blockBuilder.buildValueBlock())).containsExactly(values.get(0), null, values.get(2));
        }
    }

    /**
     * Create a block that is offset from the start of the underlying array
     */
    private ValueBlock createOffsetBlock(List<T> values, int offset)
    {
        return blockFromValues(Iterables.concat(List.of(nCopies(offset, getUnusedTestValue()), values, nCopies(offset, getUnusedTestValue()))))
                .getRegion(offset, values.size());
    }

    /**
     * Create a block that is offset from the start of the underlying array
     */
    private ValueBlock createOffsetBlockWithOddPositionsNull(List<T> values, int offset)
    {
        ArrayList<T> blockValues = new ArrayList<>();
        for (int i = 0; i < offset; i++) {
            blockValues.add(getUnusedTestValue());
        }
        for (int i = 0; i < values.size(); i++) {
            T value = values.get(i);
            if (i % 2 == 0) {
                blockValues.add(value);
            }
            else {
                blockValues.add(null);
            }
        }
        for (int i = 0; i < offset; i++) {
            blockValues.add(getUnusedTestValue());
        }
        return blockFromValues(blockValues).getRegion(offset, values.size());
    }
}
