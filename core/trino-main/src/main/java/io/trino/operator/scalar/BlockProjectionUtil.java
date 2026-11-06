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
package io.trino.operator.scalar;

import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.spi.block.Block;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.VariableWidthBlock;
import jakarta.annotation.Nullable;

import java.util.Arrays;
import java.util.Optional;

import static io.trino.spi.block.Bitmap.hasUnsetBit;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.lang.Math.toIntExact;

final class BlockProjectionUtil
{
    static final int MAX_INITIAL_RESULT_SIZE = 1 << 20;

    private BlockProjectionUtil() {}

    static boolean isNullRun(@Nullable Block block)
    {
        return block instanceof RunLengthEncodedBlock run && run.isNull(0);
    }

    static boolean isNonNullRun(@Nullable Block block)
    {
        return block instanceof RunLengthEncodedBlock run && !run.isNull(0);
    }

    @Nullable
    static Slice constantSlice(@Nullable Block block)
    {
        return block instanceof RunLengthEncodedBlock run && !run.isNull(0) ? VARCHAR.getSlice(run, 0) : null;
    }

    static Optional<long[]> compactValidBitmap(@Nullable long[] valueIsValid, int positionCount)
    {
        if (valueIsValid == null || !hasUnsetBit(valueIsValid, 0, positionCount)) {
            return Optional.empty();
        }
        return Optional.of(valueIsValid);
    }

    static Block buildSlicePartsBlock(byte[] sourceBytes, int[] partStarts, int[] resultOffsets, @Nullable long[] resultIsValid, int positionCount)
    {
        byte[] result = new byte[resultOffsets[positionCount]];
        for (int index = 0; index < positionCount; index++) {
            int length = resultOffsets[index + 1] - resultOffsets[index];
            if (length > 0) {
                System.arraycopy(sourceBytes, partStarts[index], result, resultOffsets[index], length);
            }
        }
        return new VariableWidthBlock(positionCount, Slices.wrappedBuffer(result), resultOffsets, compactValidBitmap(resultIsValid, positionCount));
    }

    static byte[] ensureCapacity(byte[] buffer, long capacity)
    {
        if (capacity <= buffer.length) {
            return buffer;
        }
        long grownCapacity = Math.min((long) buffer.length + (buffer.length >> 1), Integer.MAX_VALUE - 8L);
        return Arrays.copyOf(buffer, toIntExact(Math.max(capacity, grownCapacity)));
    }

    static Block buildVariableWidthBlock(byte[] buffer, int size, int[] resultOffsets, @Nullable long[] resultIsValid, int positionCount)
    {
        if (buffer.length > 2L * size) {
            // The block retains the whole buffer, so drop the unused part when it is larger than the result
            buffer = Arrays.copyOf(buffer, size);
        }
        return new VariableWidthBlock(positionCount, Slices.wrappedBuffer(buffer, 0, size), resultOffsets, compactValidBitmap(resultIsValid, positionCount));
    }

    static int indexOfByte(byte[] bytes, int start, int end, byte target)
    {
        for (int index = start; index < end; index++) {
            if (bytes[index] == target) {
                return index;
            }
        }
        return -1;
    }

    static int indexOfBytes(byte[] bytes, int start, int end, byte[] pattern, int patternOffset, int patternLength)
    {
        if (patternLength == 1) {
            return indexOfByte(bytes, start, end, pattern[patternOffset]);
        }
        int lastStart = end - patternLength;
        byte first = pattern[patternOffset];
        for (int index = start; index <= lastStart; index++) {
            if (bytes[index] == first && Arrays.equals(bytes, index + 1, index + patternLength, pattern, patternOffset + 1, patternOffset + patternLength)) {
                return index;
            }
        }
        return -1;
    }
}
