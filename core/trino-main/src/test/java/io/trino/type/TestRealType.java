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
import io.trino.spi.block.IntArrayBlockBuilder;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.type.TypeOperators;
import io.trino.type.BlockTypeOperators.BlockPositionHashCode;
import org.junit.jupiter.api.Test;

import java.lang.invoke.MethodHandle;

import static io.trino.spi.connector.SortOrder.ASC_NULLS_FIRST;
import static io.trino.spi.connector.SortOrder.ASC_NULLS_LAST;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.BLOCK_POSITION_NOT_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.function.InvocationConvention.simpleConvention;
import static io.trino.spi.type.RealType.REAL;
import static java.lang.Float.floatToIntBits;
import static java.lang.Float.floatToRawIntBits;
import static java.lang.Float.intBitsToFloat;
import static org.assertj.core.api.Assertions.assertThat;

public class TestRealType
        extends AbstractTestType
{
    public TestRealType()
    {
        super(REAL, Float.class, createTestBlock());
    }

    public static ValueBlock createTestBlock()
    {
        BlockBuilder blockBuilder = REAL.createFixedSizeBlockBuilder(30);
        REAL.writeLong(blockBuilder, floatToRawIntBits(11.11f));
        REAL.writeLong(blockBuilder, floatToRawIntBits(11.11f));
        REAL.writeLong(blockBuilder, floatToRawIntBits(11.11f));
        REAL.writeLong(blockBuilder, floatToRawIntBits(22.22f));
        REAL.writeLong(blockBuilder, floatToRawIntBits(22.22f));
        REAL.writeLong(blockBuilder, floatToRawIntBits(22.22f));
        REAL.writeLong(blockBuilder, floatToRawIntBits(22.22f));
        REAL.writeLong(blockBuilder, floatToRawIntBits(22.22f));
        REAL.writeLong(blockBuilder, floatToRawIntBits(33.33f));
        REAL.writeLong(blockBuilder, floatToRawIntBits(33.33f));
        REAL.writeLong(blockBuilder, floatToRawIntBits(44.44f));
        return blockBuilder.buildValueBlock();
    }

    @Override
    protected Object getGreaterValue(Object value)
    {
        int bits = ((Long) value).intValue();
        float greaterValue = intBitsToFloat(bits) + 0.1f;
        return Long.valueOf(floatToRawIntBits(greaterValue));
    }

    @Test
    public void testNaNHash()
    {
        BlockBuilder blockBuilder = new IntArrayBlockBuilder(null, 5);
        REAL.writeFloat(blockBuilder, Float.NaN);
        REAL.writeInt(blockBuilder, floatToIntBits(Float.NaN));
        REAL.writeInt(blockBuilder, floatToRawIntBits(Float.NaN));
        // the following two are the integer values of a float NaN
        REAL.writeInt(blockBuilder, -0x400000);
        REAL.writeInt(blockBuilder, 0x7FC00000);
        Block block = blockBuilder.build();

        BlockPositionHashCode hashCodeOperator = blockTypeOperators.getHashCodeOperator(REAL);
        assertThat(hashCodeOperator.hashCode(block, 0)).isEqualTo(hashCodeOperator.hashCode(block, 1));
        assertThat(hashCodeOperator.hashCode(block, 0)).isEqualTo(hashCodeOperator.hashCode(block, 2));
        assertThat(hashCodeOperator.hashCode(block, 0)).isEqualTo(hashCodeOperator.hashCode(block, 3));
        assertThat(hashCodeOperator.hashCode(block, 0)).isEqualTo(hashCodeOperator.hashCode(block, 4));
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
        assertThat(type.getPreviousValue(real(1.0f))).contains(real(Math.nextDown(1.0f)));
        assertThat(type.getPreviousValue(real(0.0f))).contains(real(-Float.MIN_VALUE));
        assertThat(type.getPreviousValue(real(-0.0f))).contains(real(-Float.MIN_VALUE));
        assertThat(type.getPreviousValue(real(Float.MIN_VALUE))).contains(real(0.0f));
        assertThat(type.getPreviousValue(real(Float.POSITIVE_INFINITY))).contains(real(Float.MAX_VALUE));
        assertThat(type.getPreviousValue(real(Float.NEGATIVE_INFINITY))).isEmpty();
        assertThat(type.getPreviousValue(real(Float.NaN))).isEmpty();
    }

    @Test
    public void testNextValue()
    {
        assertThat(type.getNextValue(real(1.0f))).contains(real(Math.nextUp(1.0f)));
        assertThat(type.getNextValue(real(0.0f))).contains(real(Float.MIN_VALUE));
        assertThat(type.getNextValue(real(-0.0f))).contains(real(Float.MIN_VALUE));
        assertThat(type.getNextValue(real(-Float.MIN_VALUE))).contains(real(0.0f));
        assertThat(type.getNextValue(real(Float.NEGATIVE_INFINITY))).contains(real(-Float.MAX_VALUE));
        assertThat(type.getNextValue(real(Float.POSITIVE_INFINITY))).isEmpty();
        assertThat(type.getNextValue(real(Float.NaN))).isEmpty();
    }

    @Test
    public void testSortKeyPrefix()
            throws Throwable
    {
        TypeOperators typeOperators = new TypeOperators();
        MethodHandle unorderedLast = typeOperators.getSortKeyPrefixOperator(REAL, ASC_NULLS_LAST, simpleConvention(FAIL_ON_NULL, BLOCK_POSITION_NOT_NULL));
        MethodHandle unorderedFirst = typeOperators.getSortKeyPrefixOperator(REAL, ASC_NULLS_FIRST, simpleConvention(FAIL_ON_NULL, BLOCK_POSITION_NOT_NULL));

        BlockBuilder blockBuilder = new IntArrayBlockBuilder(null, 13);
        REAL.writeInt(blockBuilder, floatToRawIntBits(Float.NEGATIVE_INFINITY));
        REAL.writeInt(blockBuilder, floatToRawIntBits(-Float.MAX_VALUE));
        REAL.writeInt(blockBuilder, floatToRawIntBits(-1.0f));
        REAL.writeInt(blockBuilder, floatToRawIntBits(-Float.MIN_VALUE));
        REAL.writeInt(blockBuilder, floatToRawIntBits(-0.0f));
        REAL.writeInt(blockBuilder, floatToRawIntBits(0.0f));
        REAL.writeInt(blockBuilder, floatToRawIntBits(Float.MIN_VALUE));
        REAL.writeInt(blockBuilder, floatToRawIntBits(1.0f));
        REAL.writeInt(blockBuilder, floatToRawIntBits(Float.MAX_VALUE));
        REAL.writeInt(blockBuilder, floatToRawIntBits(Float.POSITIVE_INFINITY));
        // distinct NaN bit patterns
        REAL.writeInt(blockBuilder, floatToIntBits(Float.NaN));
        REAL.writeInt(blockBuilder, -0x400000);
        REAL.writeInt(blockBuilder, 0x7FC00001);
        Block block = blockBuilder.build();

        // low 32 bits must be zero for every key including NaN
        for (int i = 0; i < block.getPositionCount(); i++) {
            assertThat(((long) unorderedLast.invokeExact(block, i)) & 0xFFFF_FFFFL).isZero();
            assertThat(((long) unorderedFirst.invokeExact(block, i)) & 0xFFFF_FFFFL).isZero();
        }

        // -0.0f and 0.0f compare equal and must produce equal keys
        assertThat((long) unorderedLast.invokeExact(block, 4)).isEqualTo((long) unorderedLast.invokeExact(block, 5));
        assertThat((long) unorderedFirst.invokeExact(block, 4)).isEqualTo((long) unorderedFirst.invokeExact(block, 5));

        for (int i = 0; i < 9; i++) {
            if (i == 4) {
                continue;
            }
            assertThat(Long.compareUnsigned((long) unorderedLast.invokeExact(block, i), (long) unorderedLast.invokeExact(block, i + 1))).isLessThan(0);
            assertThat(Long.compareUnsigned((long) unorderedFirst.invokeExact(block, i), (long) unorderedFirst.invokeExact(block, i + 1))).isLessThan(0);
        }

        long nanLast = (long) unorderedLast.invokeExact(block, 10);
        long nanFirst = (long) unorderedFirst.invokeExact(block, 10);
        assertThat(Long.compareUnsigned((long) unorderedLast.invokeExact(block, 9), nanLast)).isLessThan(0);
        assertThat(Long.compareUnsigned(nanFirst, (long) unorderedFirst.invokeExact(block, 0))).isLessThan(0);
        for (int i = 11; i < 13; i++) {
            assertThat((long) unorderedLast.invokeExact(block, i)).isEqualTo(nanLast);
            assertThat((long) unorderedFirst.invokeExact(block, i)).isEqualTo(nanFirst);
        }
    }

    private static long real(float value)
    {
        return floatToIntBits(value);
    }
}
