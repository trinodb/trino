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
package io.trino.type;

import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.LongArrayBlockBuilder;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.type.TypeOperators;
import io.trino.type.BlockTypeOperators.BlockPositionHashCode;
import io.trino.type.BlockTypeOperators.BlockPositionXxHash64;
import org.junit.jupiter.api.Test;

import java.lang.invoke.MethodHandle;

import static io.trino.spi.connector.SortOrder.ASC_NULLS_FIRST;
import static io.trino.spi.connector.SortOrder.ASC_NULLS_LAST;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.BLOCK_POSITION_NOT_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.function.InvocationConvention.simpleConvention;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static java.lang.Double.doubleToLongBits;
import static java.lang.Double.doubleToRawLongBits;
import static org.assertj.core.api.Assertions.assertThat;

public class TestDoubleType
        extends AbstractTestType
{
    public TestDoubleType()
    {
        super(DOUBLE, Double.class, createTestBlock());
    }

    public static ValueBlock createTestBlock()
    {
        BlockBuilder blockBuilder = DOUBLE.createFixedSizeBlockBuilder(15);
        DOUBLE.writeDouble(blockBuilder, 11.11);
        DOUBLE.writeDouble(blockBuilder, 11.11);
        DOUBLE.writeDouble(blockBuilder, 11.11);
        DOUBLE.writeDouble(blockBuilder, 22.22);
        DOUBLE.writeDouble(blockBuilder, 22.22);
        DOUBLE.writeDouble(blockBuilder, 22.22);
        DOUBLE.writeDouble(blockBuilder, 22.22);
        DOUBLE.writeDouble(blockBuilder, 22.22);
        DOUBLE.writeDouble(blockBuilder, 33.33);
        DOUBLE.writeDouble(blockBuilder, 33.33);
        DOUBLE.writeDouble(blockBuilder, 44.44);
        return blockBuilder.buildValueBlock();
    }

    @Override
    protected Object getGreaterValue(Object value)
    {
        return ((Double) value) + 0.1;
    }

    @Test
    public void testNaNHash()
    {
        LongArrayBlockBuilder blockBuilder = (LongArrayBlockBuilder) DOUBLE.createFixedSizeBlockBuilder(5);
        DOUBLE.writeDouble(blockBuilder, Double.NaN);
        blockBuilder.writeLong(doubleToLongBits(Double.NaN));
        blockBuilder.writeLong(doubleToRawLongBits(Double.NaN));
        // the following two are the long values of a double NaN
        blockBuilder.writeLong(-0x000FFFFFFFFFFFFFL);
        blockBuilder.writeLong(0x7FF8000000000000L);
        Block block = blockBuilder.build();

        BlockPositionHashCode hashCodeOperator = blockTypeOperators.getHashCodeOperator(DOUBLE);
        assertThat(hashCodeOperator.hashCode(block, 0)).isEqualTo(hashCodeOperator.hashCode(block, 1));
        assertThat(hashCodeOperator.hashCode(block, 0)).isEqualTo(hashCodeOperator.hashCode(block, 2));
        assertThat(hashCodeOperator.hashCode(block, 0)).isEqualTo(hashCodeOperator.hashCode(block, 3));
        assertThat(hashCodeOperator.hashCode(block, 0)).isEqualTo(hashCodeOperator.hashCode(block, 4));

        BlockPositionXxHash64 xxHash64Operator = blockTypeOperators.getXxHash64Operator(DOUBLE);
        assertThat(xxHash64Operator.xxHash64(block, 0)).isEqualTo(xxHash64Operator.xxHash64(block, 1));
        assertThat(xxHash64Operator.xxHash64(block, 0)).isEqualTo(xxHash64Operator.xxHash64(block, 2));
        assertThat(xxHash64Operator.xxHash64(block, 0)).isEqualTo(xxHash64Operator.xxHash64(block, 3));
        assertThat(xxHash64Operator.xxHash64(block, 0)).isEqualTo(xxHash64Operator.xxHash64(block, 4));
    }

    @Test
    public void testRange()
    {
        assertThat(type.getRange())
                .isEmpty();
    }

    @Test
    public void testPreviousValue()
    {
        assertThat(type.getPreviousValue(1.0)).contains(Math.nextDown(1.0));
        assertThat(type.getPreviousValue(0.0)).contains(-Double.MIN_VALUE);
        assertThat(type.getPreviousValue(-0.0)).contains(-Double.MIN_VALUE);
        assertThat(type.getPreviousValue(Double.MIN_VALUE)).contains(0.0);
        assertThat(type.getPreviousValue(Double.POSITIVE_INFINITY)).contains(Double.MAX_VALUE);
        assertThat(type.getPreviousValue(Double.NEGATIVE_INFINITY)).isEmpty();
        assertThat(type.getPreviousValue(Double.NaN)).isEmpty();
    }

    @Test
    public void testNextValue()
    {
        assertThat(type.getNextValue(1.0)).contains(Math.nextUp(1.0));
        assertThat(type.getNextValue(0.0)).contains(Double.MIN_VALUE);
        assertThat(type.getNextValue(-0.0)).contains(Double.MIN_VALUE);
        assertThat(type.getNextValue(-Double.MIN_VALUE)).contains(0.0);
        assertThat(type.getNextValue(Double.NEGATIVE_INFINITY)).contains(-Double.MAX_VALUE);
        assertThat(type.getNextValue(Double.POSITIVE_INFINITY)).isEmpty();
        assertThat(type.getNextValue(Double.NaN)).isEmpty();
    }

    @Test
    public void testSortKeyPrefix()
            throws Throwable
    {
        TypeOperators typeOperators = new TypeOperators();
        MethodHandle unorderedLast = typeOperators.getSortKeyPrefixOperator(DOUBLE, ASC_NULLS_LAST, simpleConvention(FAIL_ON_NULL, BLOCK_POSITION_NOT_NULL));
        MethodHandle unorderedFirst = typeOperators.getSortKeyPrefixOperator(DOUBLE, ASC_NULLS_FIRST, simpleConvention(FAIL_ON_NULL, BLOCK_POSITION_NOT_NULL));

        LongArrayBlockBuilder blockBuilder = (LongArrayBlockBuilder) DOUBLE.createFixedSizeBlockBuilder(13);
        blockBuilder.writeLong(doubleToRawLongBits(Double.NEGATIVE_INFINITY));
        blockBuilder.writeLong(doubleToRawLongBits(-Double.MAX_VALUE));
        blockBuilder.writeLong(doubleToRawLongBits(-1.0));
        blockBuilder.writeLong(doubleToRawLongBits(-Double.MIN_VALUE));
        blockBuilder.writeLong(doubleToRawLongBits(-0.0));
        blockBuilder.writeLong(doubleToRawLongBits(0.0));
        blockBuilder.writeLong(doubleToRawLongBits(Double.MIN_VALUE));
        blockBuilder.writeLong(doubleToRawLongBits(1.0));
        blockBuilder.writeLong(doubleToRawLongBits(Double.MAX_VALUE));
        blockBuilder.writeLong(doubleToRawLongBits(Double.POSITIVE_INFINITY));
        // distinct NaN bit patterns
        blockBuilder.writeLong(doubleToLongBits(Double.NaN));
        blockBuilder.writeLong(-0x000F_FFFF_FFFF_FFFFL);
        blockBuilder.writeLong(0x7FF8_0000_0000_0001L);
        Block block = blockBuilder.build();

        // -0.0 and 0.0 compare equal and must produce equal keys
        assertThat((long) unorderedLast.invokeExact(block, 4)).isEqualTo((long) unorderedLast.invokeExact(block, 5));
        assertThat((long) unorderedFirst.invokeExact(block, 4)).isEqualTo((long) unorderedFirst.invokeExact(block, 5));

        // strictly increasing across ordered values (skipping the -0.0 / 0.0 equal pair)
        for (int i = 0; i < 9; i++) {
            if (i == 4) {
                continue;
            }
            assertThat(Long.compareUnsigned((long) unorderedLast.invokeExact(block, i), (long) unorderedLast.invokeExact(block, i + 1))).isLessThan(0);
            assertThat(Long.compareUnsigned((long) unorderedFirst.invokeExact(block, i), (long) unorderedFirst.invokeExact(block, i + 1))).isLessThan(0);
        }

        // all NaN bit patterns produce equal keys, after +Infinity for unordered-last and before -Infinity for unordered-first
        long nanLast = (long) unorderedLast.invokeExact(block, 10);
        long nanFirst = (long) unorderedFirst.invokeExact(block, 10);
        assertThat(Long.compareUnsigned((long) unorderedLast.invokeExact(block, 9), nanLast)).isLessThan(0);
        assertThat(Long.compareUnsigned(nanFirst, (long) unorderedFirst.invokeExact(block, 0))).isLessThan(0);
        for (int i = 11; i < 13; i++) {
            assertThat((long) unorderedLast.invokeExact(block, i)).isEqualTo(nanLast);
            assertThat((long) unorderedFirst.invokeExact(block, i)).isEqualTo(nanFirst);
        }
    }
}
