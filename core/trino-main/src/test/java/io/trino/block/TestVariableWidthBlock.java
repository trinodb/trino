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

import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.airlift.slice.XxHash64;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.block.VariableWidthBlockBuilder;
import io.trino.spi.type.VarcharType;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;
import java.util.Random;
import java.util.concurrent.ThreadLocalRandom;

import static io.airlift.slice.Slices.EMPTY_SLICE;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.spi.type.VarcharType.createUnboundedVarcharType;
import static java.lang.String.format;
import static java.util.Arrays.copyOfRange;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestVariableWidthBlock
        extends AbstractTestBlock
{
    @Test
    public void test()
    {
        Slice[] expectedValues = createExpectedValues(100);
        assertVariableWithValues(expectedValues);
        assertVariableWithValues(alternatingNullValues(expectedValues));
    }

    @Test
    public void testCopyRegion()
    {
        Slice[] expectedValues = createExpectedValues(100);
        Block block = createBlockBuilderWithValues(expectedValues).build();
        Block actual = block.copyRegion(10, 10);
        Block expected = createBlockBuilderWithValues(copyOfRange(expectedValues, 10, 20)).build();
        assertThat(actual.getPositionCount()).isEqualTo(expected.getPositionCount());
        assertThat(actual.getSizeInBytes()).isEqualTo(expected.getSizeInBytes());
    }

    @Test
    public void testCopyPositions()
    {
        Slice[] expectedValues = alternatingNullValues(createExpectedValues(100));
        BlockBuilder blockBuilder = createBlockBuilderWithValues(expectedValues);
        assertBlockFilteredPositions(expectedValues, blockBuilder.build(), 0, 2, 4, 6, 7, 9, 10, 16);
        assertBlockFilteredPositions(expectedValues, blockBuilder.build());
        assertBlockFilteredPositions(expectedValues, blockBuilder.build(), 1, 2, 3, 7, 8, 9, 10, 11, 50);
        assertBlockFilteredPositions(expectedValues, blockBuilder.build(), 7, 6, 6, 50, 11, 50);
    }

    @Test
    public void testLazyBlockBuilderInitialization()
    {
        Slice[] expectedValues = createExpectedValues(100);
        BlockBuilder emptyBlockBuilder = new VariableWidthBlockBuilder(null, 0, 0);

        BlockBuilder blockBuilder = new VariableWidthBlockBuilder(null, expectedValues.length, 32 * expectedValues.length);
        assertThat(blockBuilder.getSizeInBytes()).isEqualTo(emptyBlockBuilder.getSizeInBytes());
        assertThat(blockBuilder.getRetainedSizeInBytes()).isEqualTo(emptyBlockBuilder.getRetainedSizeInBytes());

        writeValues(expectedValues, blockBuilder);
        assertThat(blockBuilder.getSizeInBytes() > emptyBlockBuilder.getSizeInBytes()).isTrue();
        assertThat(blockBuilder.getRetainedSizeInBytes() > emptyBlockBuilder.getRetainedSizeInBytes()).isTrue();

        blockBuilder = blockBuilder.newBlockBuilderLike(null);
        assertThat(blockBuilder.getSizeInBytes()).isEqualTo(emptyBlockBuilder.getSizeInBytes());
        assertThat(blockBuilder.getRetainedSizeInBytes()).isEqualTo(emptyBlockBuilder.getRetainedSizeInBytes());
    }

    @Test
    public void testGetSizeInBytes()
    {
        int numEntries = 1000;
        VarcharType unboundedVarcharType = createUnboundedVarcharType();
        VariableWidthBlockBuilder blockBuilder = new VariableWidthBlockBuilder(null, numEntries, 20 * numEntries);
        for (int i = 0; i < numEntries; i++) {
            unboundedVarcharType.writeString(blockBuilder, String.valueOf(ThreadLocalRandom.current().nextLong()));
        }
        Block block = blockBuilder.build();

        List<Block> splitQuarter = splitBlock(block, 4);
        long sizeInBytes = block.getSizeInBytes();
        long quarter1size = splitQuarter.get(0).getSizeInBytes();
        long quarter2size = splitQuarter.get(1).getSizeInBytes();
        long quarter3size = splitQuarter.get(2).getSizeInBytes();
        long quarter4size = splitQuarter.get(3).getSizeInBytes();
        double expectedQuarterSizeMin = sizeInBytes * 0.2;
        double expectedQuarterSizeMax = sizeInBytes * 0.3;
        assertThat(quarter1size > expectedQuarterSizeMin && quarter1size < expectedQuarterSizeMax)
                .describedAs(format("quarter1size is %s, should be between %s and %s", quarter1size, expectedQuarterSizeMin, expectedQuarterSizeMax))
                .isTrue();
        assertThat(quarter2size > expectedQuarterSizeMin && quarter2size < expectedQuarterSizeMax)
                .describedAs(format("quarter2size is %s, should be between %s and %s", quarter2size, expectedQuarterSizeMin, expectedQuarterSizeMax))
                .isTrue();
        assertThat(quarter3size > expectedQuarterSizeMin && quarter3size < expectedQuarterSizeMax)
                .describedAs(format("quarter3size is %s, should be between %s and %s", quarter3size, expectedQuarterSizeMin, expectedQuarterSizeMax))
                .isTrue();
        assertThat(quarter4size > expectedQuarterSizeMin && quarter4size < expectedQuarterSizeMax)
                .describedAs(format("quarter4size is %s, should be between %s and %s", quarter4size, expectedQuarterSizeMin, expectedQuarterSizeMax))
                .isTrue();
        assertThat(quarter1size + quarter2size + quarter3size + quarter4size).isEqualTo(sizeInBytes);
    }

    @Test
    public void testEstimatedDataSizeForStats()
    {
        Slice[] expectedValues = createExpectedValues(100);
        assertEstimatedDataSizeForStats(createBlockBuilderWithValues(expectedValues), expectedValues);
    }

    @Test
    public void testCompactBlock()
    {
        Slice compactSlice = createExpectedValue(16).copy();
        Slice incompactSlice = createExpectedValue(20).copy().slice(0, 16);
        int[] offsets = {0, 1, 1, 2, 4, 8, 16};
        long[] valueIsValid = {0b111101};

        testCompactBlock(new VariableWidthBlock(0, EMPTY_SLICE, new int[1], Optional.empty()));
        testCompactBlock(new VariableWidthBlock(6, compactSlice, offsets, Optional.of(valueIsValid)));

        testNotCompactBlock(new VariableWidthBlock(5, compactSlice, offsets, Optional.of(valueIsValid)));
        // underlying slice is not compact
        testNotCompactBlock(new VariableWidthBlock(6, incompactSlice, offsets, Optional.of(valueIsValid)));
    }

    @Test
    public void testValueMethods()
    {
        // empty values, values that share a prefix or are a prefix of another, and bytes that are negative as signed bytes
        Slice[] values = {
                EMPTY_SLICE,
                utf8Slice("a"),
                utf8Slice("ab"),
                utf8Slice("ab"),
                utf8Slice("b"),
                Slices.wrappedBuffer(new byte[] {'a', (byte) 0x80}),
                Slices.wrappedBuffer(new byte[] {(byte) 0xFF}),
                utf8Slice("a value that is longer than the others"),
                utf8Slice("a value that is longer than the rest"),
                EMPTY_SLICE,
        };
        VariableWidthBlock built = (VariableWidthBlock) createBlockBuilderWithValues(values).build();
        // the same values in the middle of an array, and a region that does not start at the first position
        Slice padded = Slices.allocate(built.getRawSlice().length() + 30);
        padded.setBytes(11, built.getRawSlice());
        VariableWidthBlock inArray = new VariableWidthBlock(values.length, padded.slice(11, built.getRawSlice().length()), built.getRawOffsets(), Optional.empty());
        VariableWidthBlock region = inArray.getRegion(1, values.length - 2);

        for (VariableWidthBlock left : List.of(built, inArray, region)) {
            for (int leftPosition = 0; leftPosition < left.getPositionCount(); leftPosition++) {
                Slice leftValue = left.getSlice(leftPosition);
                assertThat(left.valueHash(leftPosition)).isEqualTo(XxHash64.hash(leftValue));
                byte[] target = new byte[leftValue.length() + 5];
                left.copyValue(leftPosition, target, 3);
                assertThat(Slices.wrappedBuffer(target, 3, leftValue.length())).isEqualTo(leftValue);
                assertThat(target).startsWith(0, 0, 0).endsWith(0, 0);

                // same array and offset with a shorter prefix
                if (leftValue.length() > 0) {
                    int rawOffset = left.getRawSlice().byteArrayOffset() + left.getRawSliceOffset(leftPosition);
                    assertThat(left.compareValue(leftPosition, left.getRawSlice().byteArray(), rawOffset, leftValue.length() - 1)).isPositive();
                    assertThat(left.valueEquals(leftPosition, left.getRawSlice().byteArray(), rawOffset, leftValue.length() - 1)).isFalse();
                }

                for (VariableWidthBlock right : List.of(built, inArray, region)) {
                    for (int rightPosition = 0; rightPosition < right.getPositionCount(); rightPosition++) {
                        Slice rightValue = right.getSlice(rightPosition);
                        // the other value in an array of its own, after 3 other bytes
                        byte[] rightBytes = new byte[rightValue.length() + 5];
                        rightValue.getBytes(0, rightBytes, 3, rightValue.length());

                        assertThat(Integer.signum(left.compareValue(leftPosition, right, rightPosition))).isEqualTo(Integer.signum(leftValue.compareTo(rightValue)));
                        assertThat(Integer.signum(left.compareValue(leftPosition, rightBytes, 3, rightValue.length()))).isEqualTo(Integer.signum(leftValue.compareTo(rightValue)));
                        assertThat(left.valueEquals(leftPosition, right, rightPosition)).isEqualTo(leftValue.equals(rightValue));
                        assertThat(left.valueEquals(leftPosition, rightBytes, 3, rightValue.length())).isEqualTo(leftValue.equals(rightValue));
                    }
                }
            }
        }

        for (int invalidPosition : new int[] {-1, region.getPositionCount()}) {
            assertThatThrownBy(() -> region.compareValue(invalidPosition, region, 0)).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> region.compareValue(0, region, invalidPosition)).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> region.valueEquals(invalidPosition, region, 0)).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> region.valueEquals(0, region, invalidPosition)).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> region.valueHash(invalidPosition)).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> region.copyValue(invalidPosition, new byte[0], 0)).isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    public void testCompareValueOfVariousLengths()
    {
        Random random = new Random(9241);
        // values that share prefixes of all lengths, shorter and longer than the words that are compared in place
        byte[] prefix = new byte[80];
        random.nextBytes(prefix);
        Slice[] values = new Slice[300];
        for (int i = 0; i < values.length; i++) {
            byte[] bytes = new byte[random.nextInt(80)];
            random.nextBytes(bytes);
            System.arraycopy(prefix, 0, bytes, 0, Math.min(random.nextInt(80), bytes.length));
            values[i] = Slices.wrappedBuffer(bytes);
        }
        VariableWidthBlock block = (VariableWidthBlock) createBlockBuilderWithValues(values).buildValueBlock();

        for (int left = 0; left < values.length; left++) {
            for (int right = 0; right < values.length; right++) {
                assertThat(Integer.signum(block.compareValue(left, block, right)))
                        .describedAs("values %s and %s", left, right)
                        .isEqualTo(Integer.signum(values[left].compareTo(values[right])));
            }
        }
    }

    private void assertVariableWithValues(Slice[] expectedValues)
    {
        Block block = createBlockBuilderWithValues(expectedValues).build();
        assertBlock(block, expectedValues);
    }

    private static BlockBuilder createBlockBuilderWithValues(Slice[] expectedValues)
    {
        BlockBuilder blockBuilder = new VariableWidthBlockBuilder(null, expectedValues.length, 32 * expectedValues.length);
        return writeValues(expectedValues, blockBuilder);
    }

    private static BlockBuilder writeValues(Slice[] expectedValues, BlockBuilder blockBuilder)
    {
        for (Slice expectedValue : expectedValues) {
            if (expectedValue == null) {
                blockBuilder.appendNull();
            }
            else {
                ((VariableWidthBlockBuilder) blockBuilder).writeEntry(expectedValue);
            }
        }
        return blockBuilder;
    }

    @Override
    protected <T> void assertPositionValue(Block block, int position, T expectedValue)
    {
        if (expectedValue == null) {
            assertThat(block.isNull(position)).isTrue();
            return;
        }

        assertThat(block.isNull(position)).isFalse();
        assertThat(((VariableWidthBlock) block).getSlice(position)).isEqualTo(expectedValue);
    }
}
