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
package io.trino.operator.aggregation.arrayagg;

import io.trino.spi.block.Block;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.LongArrayBlockBuilder;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.block.VariableWidthBlockBuilder;
import org.junit.jupiter.api.Test;

import java.lang.invoke.MethodHandle;
import java.util.List;
import java.util.Optional;
import java.util.stream.IntStream;

import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.operator.PagesIndex.TestingFactory.TYPE_OPERATORS;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.FLAT;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.VALUE_BLOCK_POSITION_NOT_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.BLOCK_BUILDER;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FLAT_RETURN;
import static io.trino.spi.function.InvocationConvention.simpleConvention;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.lang.Math.toIntExact;
import static org.assertj.core.api.Assertions.assertThat;

public class TestFlatArrayBuilder
{
    private final MethodHandle valueReadFlat = TYPE_OPERATORS.getReadValueOperator(BIGINT, simpleConvention(BLOCK_BUILDER, FLAT));
    private final MethodHandle valueWriteFlat = TYPE_OPERATORS.getReadValueOperator(BIGINT, simpleConvention(FLAT_RETURN, VALUE_BLOCK_POSITION_NOT_NULL));

    @Test
    public void testWriteAll()
    {
        int size = 1024;
        FlatArrayBuilder flatArrayBuilder = new FlatArrayBuilder(BIGINT, valueReadFlat, valueWriteFlat, false);

        ValueBlock valueBlock = new LongArrayBlock(
                size,
                Optional.empty(),
                IntStream.range(0, size).mapToLong(i -> i).toArray());

        for (int i = 0; i < size; i++) {
            flatArrayBuilder.add(valueBlock, i);
        }

        LongArrayBlockBuilder blockBuilder = new LongArrayBlockBuilder(null, size);
        flatArrayBuilder.writeAll(blockBuilder);

        Block block = blockBuilder.build();
        assertThat(block.getPositionCount()).isEqualTo(size);
        for (int i = 0; i < size; i++) {
            assertThat(BIGINT.getLong(block, i)).isEqualTo(i);
        }
    }

    @Test
    public void testWrite()
    {
        int size = 1024;
        FlatArrayBuilder flatArrayBuilder = new FlatArrayBuilder(BIGINT, valueReadFlat, valueWriteFlat, true);

        ValueBlock valueBlock = new LongArrayBlock(
                size,
                Optional.empty(),
                IntStream.range(0, size).mapToLong(i -> i).toArray());

        for (int i = 0; i < size; i++) {
            flatArrayBuilder.add(valueBlock, i);
            if (i != size - 1) {
                flatArrayBuilder.setNextIndex(i, i + 1);
            }
        }

        LongArrayBlockBuilder blockBuilder = new LongArrayBlockBuilder(null, size);
        long nextIndex = 0;
        while (nextIndex != -1) {
            nextIndex = flatArrayBuilder.write(nextIndex, blockBuilder);
        }

        Block block = blockBuilder.build();
        assertThat(block.getPositionCount()).isEqualTo(size);
        for (int i = 0; i < size; i++) {
            assertThat(BIGINT.getLong(block, i)).isEqualTo(i);
        }
    }

    @Test
    public void testCopyDoesNotShareNextIndexes()
    {
        FlatArrayBuilder original = new FlatArrayBuilder(BIGINT, valueReadFlat, valueWriteFlat, true);
        ValueBlock valueBlock = new LongArrayBlock(1, Optional.empty(), new long[] {7});
        for (int i = 0; i < 1024; i++) {
            original.add(valueBlock, 0);
        }
        // adding the next record closes the first record group
        original.add(valueBlock, 0);
        original.setNextIndex(1, 2);

        FlatArrayBuilder copy = original.copy();
        long appendedIndex = copy.size();
        copy.setNextIndex(0, appendedIndex);
        copy.add(valueBlock, 0);

        assertThat(original.write(0, new LongArrayBlockBuilder(null, 1))).isEqualTo(-1);
        assertThat(copy.write(0, new LongArrayBlockBuilder(null, 1))).isEqualTo(appendedIndex);
        assertThat(copy.write(1, new LongArrayBlockBuilder(null, 1))).isEqualTo(2);
    }

    @Test
    public void testCopyIsIndependent()
    {
        MethodHandle readFlat = TYPE_OPERATORS.getReadValueOperator(VARCHAR, simpleConvention(BLOCK_BUILDER, FLAT));
        MethodHandle writeFlat = TYPE_OPERATORS.getReadValueOperator(VARCHAR, simpleConvention(FLAT_RETURN, VALUE_BLOCK_POSITION_NOT_NULL));
        String value = "x".repeat(128);
        ValueBlock valueBlock = createStringsBlock(value);

        // an ordered window copies its empty initial state and replays the frame into the copy
        FlatArrayBuilder empty = new FlatArrayBuilder(VARCHAR, readFlat, writeFlat, false);
        long emptySize = empty.getEstimatedSize();
        FlatArrayBuilder emptyCopy = empty.copy();
        emptyCopy.add(valueBlock, 0);
        assertThat(empty.getEstimatedSize()).isEqualTo(emptySize);

        FlatArrayBuilder original = new FlatArrayBuilder(VARCHAR, readFlat, writeFlat, false);
        original.add(valueBlock, 0);
        long originalSize = original.getEstimatedSize();
        FlatArrayBuilder copy = original.copy();
        // 100 values of 128 bytes overflow the first storage chunk, which is sized for 32 values
        for (int i = 0; i < 100; i++) {
            copy.add(valueBlock, 0);
        }

        assertThat(original.getEstimatedSize()).isEqualTo(originalSize);
        assertThat(readStrings(original)).containsExactly(value);
        assertThat(readStrings(copy)).hasSize(101).containsOnly(value);
    }

    private static List<String> readStrings(FlatArrayBuilder flatArrayBuilder)
    {
        VariableWidthBlockBuilder blockBuilder = VARCHAR.createBlockBuilder(null, toIntExact(flatArrayBuilder.size()));
        flatArrayBuilder.writeAll(blockBuilder);
        Block block = blockBuilder.build();
        return IntStream.range(0, block.getPositionCount())
                .mapToObj(position -> VARCHAR.getSlice(block, position).toStringUtf8())
                .toList();
    }
}
