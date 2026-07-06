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
package io.trino.spi.type;

import io.airlift.slice.XxHash64;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.function.FlatFixed;
import io.trino.spi.function.FlatFixedOffset;
import io.trino.spi.function.FlatVariableOffset;
import io.trino.spi.function.FlatVariableWidth;
import io.trino.spi.function.IsNull;
import io.trino.spi.function.ScalarOperator;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;
import java.util.Optional;

import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static io.trino.spi.function.OperatorType.COMPARISON_UNORDERED_FIRST;
import static io.trino.spi.function.OperatorType.COMPARISON_UNORDERED_LAST;
import static io.trino.spi.function.OperatorType.EQUAL;
import static io.trino.spi.function.OperatorType.HASH_CODE;
import static io.trino.spi.function.OperatorType.IDENTICAL;
import static io.trino.spi.function.OperatorType.LESS_THAN;
import static io.trino.spi.function.OperatorType.LESS_THAN_OR_EQUAL;
import static io.trino.spi.function.OperatorType.READ_VALUE;
import static io.trino.spi.function.OperatorType.SORT_KEY_PREFIX_UNORDERED_FIRST;
import static io.trino.spi.function.OperatorType.SORT_KEY_PREFIX_UNORDERED_LAST;
import static io.trino.spi.function.OperatorType.XX_HASH_64;
import static java.lang.Float.floatToIntBits;
import static java.lang.Float.intBitsToFloat;
import static java.lang.Math.toIntExact;
import static java.lang.String.format;
import static java.lang.invoke.MethodHandles.lookup;
import static java.lang.runtime.ExactConversionsSupport.isLongToIntExact;

public final class RealType
        extends AbstractIntType
{
    public static final String NAME = "real";
    private static final TypeOperatorDeclaration TYPE_OPERATOR_DECLARATION = TypeOperatorDeclaration.builder(long.class)
            .addOperators(RealType.class, lookup())
            .sortKeyPrefixExact(true)
            .sortKeyPrefixBits(32)
            .build();
    private static final VarHandle INT_HANDLE = MethodHandles.byteArrayViewVarHandle(int[].class, ByteOrder.LITTLE_ENDIAN);

    public static final RealType REAL = new RealType();

    private RealType()
    {
        super(new TypeDescriptor(StandardTypes.REAL));
    }

    @Override
    public TypeOperatorDeclaration getTypeOperatorDeclaration(TypeOperators typeOperators)
    {
        return TYPE_OPERATOR_DECLARATION;
    }

    @Override
    public Object getObjectValue(Block block, int position)
    {
        if (block.isNull(position)) {
            return null;
        }
        return getFloat(block, position);
    }

    public float getFloat(Block block, int position)
    {
        return intBitsToFloat(getInt(block, position));
    }

    @Override
    public void writeLong(BlockBuilder blockBuilder, long value)
    {
        if (!isLongToIntExact(value)) {
            throw new TrinoException(GENERIC_INTERNAL_ERROR, format("Value (%sb) is not a valid single-precision float", Long.toBinaryString(value)));
        }
        writeInt(blockBuilder, (int) value);
    }

    public void writeFloat(BlockBuilder blockBuilder, float value)
    {
        writeInt(blockBuilder, floatToIntBits(value));
    }

    @Override
    public boolean equals(Object other)
    {
        return other == REAL;
    }

    @Override
    public int hashCode()
    {
        return getClass().hashCode();
    }

    @Override
    public Optional<Range> getRange()
    {
        // The range for real is undefined because NaN is a special value that
        // is *not* in any reasonable definition of a range for this type.
        return Optional.empty();
    }

    @Override
    public Optional<Object> getPreviousValue(Object object)
    {
        float value = intBitsToFloat(toIntExact((long) object));
        // NaN compares greater than every other value, but it is not a bound a range can use
        if (Float.isNaN(value) || value == Float.NEGATIVE_INFINITY) {
            return Optional.empty();
        }
        // -0.0 and 0.0 compare equal, so nextUp/nextDown of either zero is the same and needs no normalization first
        return Optional.of(toValue(Math.nextDown(value)));
    }

    @Override
    public Optional<Object> getNextValue(Object object)
    {
        float value = intBitsToFloat(toIntExact((long) object));
        // NaN compares greater than every other value, but it is not a bound a range can use
        if (Float.isNaN(value) || value == Float.POSITIVE_INFINITY) {
            return Optional.empty();
        }
        // -0.0 and 0.0 compare equal, so nextUp/nextDown of either zero is the same and needs no normalization first
        return Optional.of(toValue(Math.nextUp(value)));
    }

    // -0.0 and 0.0 are equal, so keep a single representation of zero
    @SuppressWarnings("FloatingPointEquality")
    private static long toValue(float value)
    {
        return floatToIntBits(value == 0 ? 0.0f : value);
    }

    @ScalarOperator(READ_VALUE)
    private static long readFlat(
            @FlatFixed byte[] fixedSizeSlice,
            @FlatFixedOffset int fixedSizeOffset,
            @FlatVariableWidth byte[] unusedVariableSizeSlice,
            @FlatVariableOffset int unusedVariableSizeOffset)
    {
        return (int) INT_HANDLE.get(fixedSizeSlice, fixedSizeOffset);
    }

    @ScalarOperator(READ_VALUE)
    private static void writeFlat(
            long value,
            @FlatFixed byte[] fixedSizeSlice,
            @FlatFixedOffset int fixedSizeOffset,
            @FlatVariableWidth byte[] unusedVariableSizeSlice,
            @FlatVariableOffset int unusedVariableSizeOffset)
    {
        INT_HANDLE.set(fixedSizeSlice, fixedSizeOffset, (int) value);
    }

    @SuppressWarnings("FloatingPointEquality")
    @ScalarOperator(EQUAL)
    private static boolean equalOperator(long left, long right)
    {
        return intBitsToFloat((int) left) == intBitsToFloat((int) right);
    }

    @ScalarOperator(HASH_CODE)
    private static long hashCodeOperator(long value)
    {
        float realValue = intBitsToFloat((int) value);
        if (realValue == 0) {
            realValue = 0;
        }
        return AbstractLongType.hash(floatToIntBits(realValue));
    }

    @ScalarOperator(XX_HASH_64)
    private static long xxHash64Operator(long value)
    {
        float realValue = intBitsToFloat((int) value);
        if (realValue == 0) {
            realValue = 0;
        }
        return XxHash64.hash(floatToIntBits(realValue));
    }

    @SuppressWarnings("FloatingPointEquality")
    @ScalarOperator(IDENTICAL)
    private static boolean identical(long left, @IsNull boolean leftNull, long right, @IsNull boolean rightNull)
    {
        if (leftNull || rightNull) {
            return leftNull == rightNull;
        }

        float leftFloat = intBitsToFloat((int) left);
        float rightFloat = intBitsToFloat((int) right);
        if (Float.isNaN(leftFloat) && Float.isNaN(rightFloat)) {
            return true;
        }
        return leftFloat == rightFloat;
    }

    @ScalarOperator(SORT_KEY_PREFIX_UNORDERED_LAST)
    private static long sortKeyPrefixUnorderedLastOperator(long value)
    {
        float floatValue = intBitsToFloat((int) value);
        if (Float.isNaN(floatValue)) {
            // above every non-NaN key; no non-NaN float encodes to this key
            return 0xFFFF_FFFF_0000_0000L;
        }
        return sortKeyPrefix(floatValue);
    }

    @ScalarOperator(SORT_KEY_PREFIX_UNORDERED_FIRST)
    private static long sortKeyPrefixUnorderedFirstOperator(long value)
    {
        float floatValue = intBitsToFloat((int) value);
        if (Float.isNaN(floatValue)) {
            // below every non-NaN key; no non-NaN float encodes to this key
            return 0;
        }
        return sortKeyPrefix(floatValue);
    }

    @SuppressWarnings("FloatingPointEquality")
    private static long sortKeyPrefix(float value)
    {
        int bits = floatToIntBits(value == 0 ? 0.0f : value);
        if (bits < 0) {
            bits = ~bits;
        }
        else {
            bits ^= Integer.MIN_VALUE;
        }
        return (bits & 0xFFFF_FFFFL) << 32;
    }

    @ScalarOperator(COMPARISON_UNORDERED_LAST)
    private static long comparisonUnorderedLastOperator(long left, long right)
    {
        return compare(intBitsToFloat((int) left), intBitsToFloat((int) right));
    }

    @ScalarOperator(COMPARISON_UNORDERED_FIRST)
    private static long comparisonUnorderedFirstOperator(long leftBits, long rightBits)
    {
        // Float compare puts NaN last, so we must handle NaNs manually
        float left = intBitsToFloat((int) leftBits);
        float right = intBitsToFloat((int) rightBits);
        if (Float.isNaN(left) && Float.isNaN(right)) {
            return 0;
        }
        if (Float.isNaN(left)) {
            return -1;
        }
        if (Float.isNaN(right)) {
            return 1;
        }
        return compare(left, right);
    }

    @ScalarOperator(LESS_THAN)
    private static boolean lessThanOperator(long left, long right)
    {
        return intBitsToFloat((int) left) < intBitsToFloat((int) right);
    }

    @ScalarOperator(LESS_THAN_OR_EQUAL)
    private static boolean lessThanOrEqualOperator(long left, long right)
    {
        return intBitsToFloat((int) left) <= intBitsToFloat((int) right);
    }

    private static int compare(float left, float right)
    {
        if (left == right) { // Float.compare considers 0.0 and -0.0 different from each other
            return 0;
        }

        return Float.compare(left, right);
    }
}
