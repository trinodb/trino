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
package io.trino.parquet.reader.decoders;

import io.airlift.slice.Slices;
import io.trino.parquet.reader.SimpleSliceInputStream;
import jdk.incubator.vector.IntVector;
import jdk.incubator.vector.LongVector;
import jdk.incubator.vector.VectorMask;
import jdk.incubator.vector.VectorShape;
import jdk.incubator.vector.VectorShuffle;

import java.util.Arrays;

import static io.trino.parquet.reader.decoders.IntBitUnpackers.getIntBitUnpacker;
import static io.trino.parquet.reader.decoders.LongBitUnpackers.getLongBitUnpacker;
import static io.trino.parquet.reader.decoders.Vector128IntBitUnpackers.getVector128IntBitUnpacker;
import static io.trino.parquet.reader.decoders.VectorizedDecodingSupport.isVectorizedDecodingSupported;

public final class DeltaPackingUtils
{
    // Only 128-bit hardware, where isVectorizedDecodingSupported requires SVE 2, as on Graviton 4 and 5; measured on Graviton 5. On x86, the two-lane long operations do not compile to vector code.
    private static final boolean VECTORIZED_DELTA_DECODING_SUPPORTED = isVectorizedDecodingSupported() && VectorShape.preferredShape().vectorBitSize() == 128;

    // The SHIFT shuffles move lane i - 1 or i - 2 into lane i, their masks leave the lanes with no such source unchanged, and BROADCAST_LAST copies the last lane into every lane
    private static final VectorShuffle<Integer> SHIFT_BY_ONE = VectorShuffle.fromValues(IntVector.SPECIES_128, 0, 0, 1, 2);
    private static final VectorMask<Integer> SHIFT_BY_ONE_LANES = VectorMask.fromValues(IntVector.SPECIES_128, false, true, true, true);
    private static final VectorShuffle<Integer> SHIFT_BY_TWO = VectorShuffle.fromValues(IntVector.SPECIES_128, 0, 0, 0, 1);
    private static final VectorMask<Integer> SHIFT_BY_TWO_LANES = VectorMask.fromValues(IntVector.SPECIES_128, false, false, true, true);
    private static final VectorShuffle<Integer> BROADCAST_LAST = VectorShuffle.fromValues(IntVector.SPECIES_128, 3, 3, 3, 3);

    // The same for the two lanes of a long vector
    private static final VectorShuffle<Long> LONG_SHIFT_BY_ONE = VectorShuffle.fromValues(LongVector.SPECIES_128, 0, 0);
    private static final VectorMask<Long> LONG_SHIFT_BY_ONE_LANES = VectorMask.fromValues(LongVector.SPECIES_128, false, true);
    private static final VectorShuffle<Long> LONG_BROADCAST_LAST = VectorShuffle.fromValues(LongVector.SPECIES_128, 1, 1);

    private DeltaPackingUtils() {}

    public static void unpackDelta(int[] output, int outputOffset, int length, SimpleSliceInputStream input, long minDelta, byte bitWidth, boolean vectorized)
    {
        if (bitWidth == 0) {
            unpackEmpty(output, outputOffset, length, (int) minDelta);
        }
        else {
            getDeltaIntBitUnpacker(bitWidth, vectorized).unpack(output, outputOffset, input, length);
            if (vectorized) {
                // After the vector unpackers the scalar prefix sum is slower than after the scalar ones, while the vector prefix sum is faster after either
                vectorPrefixSum(output, outputOffset, length, (int) minDelta);
            }
            else {
                inPlacePrefixSum(output, outputOffset, length, (int) minDelta);
            }
        }
    }

    public static void unpackDelta(long[] output, int outputOffset, int length, SimpleSliceInputStream input, long minDelta, byte bitWidth, boolean vectorized)
    {
        if (bitWidth == 0) {
            unpackEmpty(output, outputOffset, length, minDelta);
        }
        else {
            getLongBitUnpacker(bitWidth).unpack(output, outputOffset, input, length);
            if (vectorized) {
                vectorPrefixSum(output, outputOffset, length, minDelta);
            }
            else {
                inPlacePrefixSum(output, outputOffset, length, minDelta);
            }
        }
    }

    static boolean useVectorizedDeltaDecoding(boolean vectorizedDecodingEnabled)
    {
        return vectorizedDecodingEnabled && VECTORIZED_DELTA_DECODING_SUPPORTED;
    }

    static IntBitUnpacker getDeltaIntBitUnpacker(int bitWidth, boolean vectorized)
    {
        return vectorized ? getVector128IntBitUnpacker(bitWidth) : getIntBitUnpacker(bitWidth);
    }

    /**
     * Fills output array with values that differ by a constant delta.
     * With delta = 0 all values are the same and equal to the last written one
     */
    static void unpackEmpty(byte[] output, int outputOffset, int length, byte delta)
    {
        if (delta == 0) { // Common case
            fillArray8(output, outputOffset, length / 8, output[outputOffset - 1]);
        }
        else {
            fillArray8(output, outputOffset, length / 8, delta);
            for (int i = outputOffset; i < outputOffset + length; i += 32) {
                output[i] += output[i - 1];
                output[i + 1] += output[i];
                output[i + 2] += output[i + 1];
                output[i + 3] += output[i + 2];
                output[i + 4] += output[i + 3];
                output[i + 5] += output[i + 4];
                output[i + 6] += output[i + 5];
                output[i + 7] += output[i + 6];
                output[i + 8] += output[i + 7];
                output[i + 9] += output[i + 8];
                output[i + 10] += output[i + 9];
                output[i + 11] += output[i + 10];
                output[i + 12] += output[i + 11];
                output[i + 13] += output[i + 12];
                output[i + 14] += output[i + 13];
                output[i + 15] += output[i + 14];
                output[i + 16] += output[i + 15];
                output[i + 17] += output[i + 16];
                output[i + 18] += output[i + 17];
                output[i + 19] += output[i + 18];
                output[i + 20] += output[i + 19];
                output[i + 21] += output[i + 20];
                output[i + 22] += output[i + 21];
                output[i + 23] += output[i + 22];
                output[i + 24] += output[i + 23];
                output[i + 25] += output[i + 24];
                output[i + 26] += output[i + 25];
                output[i + 27] += output[i + 26];
                output[i + 28] += output[i + 27];
                output[i + 29] += output[i + 28];
                output[i + 30] += output[i + 29];
                output[i + 31] += output[i + 30];
            }
        }
    }

    /**
     * Fills output array with values that differ by a constant delta.
     * With delta = 0 all values are the same and equal to the last written one
     */
    static void unpackEmpty(short[] output, int outputOffset, int length, short delta)
    {
        if (delta == 0) { // Common case
            Arrays.fill(output, outputOffset, outputOffset + length, output[outputOffset - 1]);
        }
        else {
            Arrays.fill(output, outputOffset, outputOffset + length, delta);
            for (int i = outputOffset; i < outputOffset + length; i += 32) {
                output[i] += output[i - 1];
                output[i + 1] += output[i];
                output[i + 2] += output[i + 1];
                output[i + 3] += output[i + 2];
                output[i + 4] += output[i + 3];
                output[i + 5] += output[i + 4];
                output[i + 6] += output[i + 5];
                output[i + 7] += output[i + 6];
                output[i + 8] += output[i + 7];
                output[i + 9] += output[i + 8];
                output[i + 10] += output[i + 9];
                output[i + 11] += output[i + 10];
                output[i + 12] += output[i + 11];
                output[i + 13] += output[i + 12];
                output[i + 14] += output[i + 13];
                output[i + 15] += output[i + 14];
                output[i + 16] += output[i + 15];
                output[i + 17] += output[i + 16];
                output[i + 18] += output[i + 17];
                output[i + 19] += output[i + 18];
                output[i + 20] += output[i + 19];
                output[i + 21] += output[i + 20];
                output[i + 22] += output[i + 21];
                output[i + 23] += output[i + 22];
                output[i + 24] += output[i + 23];
                output[i + 25] += output[i + 24];
                output[i + 26] += output[i + 25];
                output[i + 27] += output[i + 26];
                output[i + 28] += output[i + 27];
                output[i + 29] += output[i + 28];
                output[i + 30] += output[i + 29];
                output[i + 31] += output[i + 30];
            }
        }
    }

    /**
     * Fills output array with values that differ by a constant delta.
     * With delta = 0 all values are the same and equal to the last written one
     */
    private static void unpackEmpty(int[] output, int outputOffset, int length, int delta)
    {
        if (delta == 0) { // Common case
            Arrays.fill(output, outputOffset, outputOffset + length, output[outputOffset - 1]);
        }
        else {
            Arrays.fill(output, outputOffset, outputOffset + length, delta);
            for (int i = outputOffset; i < outputOffset + length; i += 32) {
                output[i] += output[i - 1];
                output[i + 1] += output[i];
                output[i + 2] += output[i + 1];
                output[i + 3] += output[i + 2];
                output[i + 4] += output[i + 3];
                output[i + 5] += output[i + 4];
                output[i + 6] += output[i + 5];
                output[i + 7] += output[i + 6];
                output[i + 8] += output[i + 7];
                output[i + 9] += output[i + 8];
                output[i + 10] += output[i + 9];
                output[i + 11] += output[i + 10];
                output[i + 12] += output[i + 11];
                output[i + 13] += output[i + 12];
                output[i + 14] += output[i + 13];
                output[i + 15] += output[i + 14];
                output[i + 16] += output[i + 15];
                output[i + 17] += output[i + 16];
                output[i + 18] += output[i + 17];
                output[i + 19] += output[i + 18];
                output[i + 20] += output[i + 19];
                output[i + 21] += output[i + 20];
                output[i + 22] += output[i + 21];
                output[i + 23] += output[i + 22];
                output[i + 24] += output[i + 23];
                output[i + 25] += output[i + 24];
                output[i + 26] += output[i + 25];
                output[i + 27] += output[i + 26];
                output[i + 28] += output[i + 27];
                output[i + 29] += output[i + 28];
                output[i + 30] += output[i + 29];
                output[i + 31] += output[i + 30];
            }
        }
    }

    /**
     * Fills output array with values that differ by a constant delta.
     * With delta = 0 all values are the same and equal to the last written one
     */
    private static void unpackEmpty(long[] output, int outputOffset, int length, long delta)
    {
        if (delta == 0) { // Common case
            Arrays.fill(output, outputOffset, outputOffset + length, output[outputOffset - 1]);
        }
        else {
            Arrays.fill(output, outputOffset, outputOffset + length, delta);
            for (int i = outputOffset; i < outputOffset + length; i += 32) {
                output[i] += output[i - 1];
                output[i + 1] += output[i];
                output[i + 2] += output[i + 1];
                output[i + 3] += output[i + 2];
                output[i + 4] += output[i + 3];
                output[i + 5] += output[i + 4];
                output[i + 6] += output[i + 5];
                output[i + 7] += output[i + 6];
                output[i + 8] += output[i + 7];
                output[i + 9] += output[i + 8];
                output[i + 10] += output[i + 9];
                output[i + 11] += output[i + 10];
                output[i + 12] += output[i + 11];
                output[i + 13] += output[i + 12];
                output[i + 14] += output[i + 13];
                output[i + 15] += output[i + 14];
                output[i + 16] += output[i + 15];
                output[i + 17] += output[i + 16];
                output[i + 18] += output[i + 17];
                output[i + 19] += output[i + 18];
                output[i + 20] += output[i + 19];
                output[i + 21] += output[i + 20];
                output[i + 22] += output[i + 21];
                output[i + 23] += output[i + 22];
                output[i + 24] += output[i + 23];
                output[i + 25] += output[i + 24];
                output[i + 26] += output[i + 25];
                output[i + 27] += output[i + 26];
                output[i + 28] += output[i + 27];
                output[i + 29] += output[i + 28];
                output[i + 30] += output[i + 29];
                output[i + 31] += output[i + 30];
            }
        }
    }

    /**
     * Fill byte array with a value. Fills 8 values at a time
     *
     * @param length Number of LONG values to write i.e. number of bytes / 8
     */
    private static void fillArray8(byte[] output, int outputOffset, int length, byte baseValue)
    {
        int lengthInBytes = length * Long.BYTES;
        Slices.wrappedBuffer(output, outputOffset, lengthInBytes)
                .fill(baseValue);
    }

    /**
     * Same as {@link #inPlacePrefixSum(int[], int, int, int)}, eight values at a time. Each half of the eight is
     * summed within its vector in two shift and add steps, and the running total is carried as a broadcast vector.
     */
    private static void vectorPrefixSum(int[] output, int outputOffset, int length, int minDelta)
    {
        IntVector delta = IntVector.broadcast(IntVector.SPECIES_128, minDelta);
        IntVector carry = IntVector.broadcast(IntVector.SPECIES_128, output[outputOffset - 1]);
        for (int i = outputOffset; i < outputOffset + length; i += 8) {
            IntVector first = IntVector.fromArray(IntVector.SPECIES_128, output, i).add(delta);
            IntVector second = IntVector.fromArray(IntVector.SPECIES_128, output, i + 4).add(delta);
            first = first.add(first.rearrange(SHIFT_BY_ONE), SHIFT_BY_ONE_LANES);
            second = second.add(second.rearrange(SHIFT_BY_ONE), SHIFT_BY_ONE_LANES);
            first = first.add(first.rearrange(SHIFT_BY_TWO), SHIFT_BY_TWO_LANES);
            second = second.add(second.rearrange(SHIFT_BY_TWO), SHIFT_BY_TWO_LANES);
            second = second.add(first.rearrange(BROADCAST_LAST));
            first = first.add(carry);
            second = second.add(carry);
            first.intoArray(output, i);
            second.intoArray(output, i + 4);
            carry = second.rearrange(BROADCAST_LAST);
        }
    }

    /**
     * Same as {@link #inPlacePrefixSum(long[], int, int, long)}, four values at a time. Each half of the four is
     * summed within its vector in one shift and add step, and the running total is carried as a broadcast vector.
     */
    private static void vectorPrefixSum(long[] output, int outputOffset, int length, long minDelta)
    {
        LongVector delta = LongVector.broadcast(LongVector.SPECIES_128, minDelta);
        LongVector carry = LongVector.broadcast(LongVector.SPECIES_128, output[outputOffset - 1]);
        for (int i = outputOffset; i < outputOffset + length; i += 4) {
            LongVector first = LongVector.fromArray(LongVector.SPECIES_128, output, i).add(delta);
            LongVector second = LongVector.fromArray(LongVector.SPECIES_128, output, i + 2).add(delta);
            first = first.add(first.rearrange(LONG_SHIFT_BY_ONE), LONG_SHIFT_BY_ONE_LANES);
            second = second.add(second.rearrange(LONG_SHIFT_BY_ONE), LONG_SHIFT_BY_ONE_LANES);
            second = second.add(first.rearrange(LONG_BROADCAST_LAST));
            first = first.add(carry);
            second = second.add(carry);
            first.intoArray(output, i);
            second.intoArray(output, i + 2);
            carry = second.rearrange(LONG_BROADCAST_LAST);
        }
    }

    private static void inPlacePrefixSum(int[] output, int outputOffset, int length, int minDelta)
    {
        for (int i = outputOffset; i < outputOffset + length; i += 32) {
            output[i] += output[i - 1] + minDelta;
            output[i + 1] += output[i] + minDelta;
            output[i + 2] += output[i + 1] + minDelta;
            output[i + 3] += output[i + 2] + minDelta;
            output[i + 4] += output[i + 3] + minDelta;
            output[i + 5] += output[i + 4] + minDelta;
            output[i + 6] += output[i + 5] + minDelta;
            output[i + 7] += output[i + 6] + minDelta;
            output[i + 8] += output[i + 7] + minDelta;
            output[i + 9] += output[i + 8] + minDelta;
            output[i + 10] += output[i + 9] + minDelta;
            output[i + 11] += output[i + 10] + minDelta;
            output[i + 12] += output[i + 11] + minDelta;
            output[i + 13] += output[i + 12] + minDelta;
            output[i + 14] += output[i + 13] + minDelta;
            output[i + 15] += output[i + 14] + minDelta;
            output[i + 16] += output[i + 15] + minDelta;
            output[i + 17] += output[i + 16] + minDelta;
            output[i + 18] += output[i + 17] + minDelta;
            output[i + 19] += output[i + 18] + minDelta;
            output[i + 20] += output[i + 19] + minDelta;
            output[i + 21] += output[i + 20] + minDelta;
            output[i + 22] += output[i + 21] + minDelta;
            output[i + 23] += output[i + 22] + minDelta;
            output[i + 24] += output[i + 23] + minDelta;
            output[i + 25] += output[i + 24] + minDelta;
            output[i + 26] += output[i + 25] + minDelta;
            output[i + 27] += output[i + 26] + minDelta;
            output[i + 28] += output[i + 27] + minDelta;
            output[i + 29] += output[i + 28] + minDelta;
            output[i + 30] += output[i + 29] + minDelta;
            output[i + 31] += output[i + 30] + minDelta;
        }
    }

    private static void inPlacePrefixSum(long[] output, int outputOffset, int length, long minDelta)
    {
        for (int i = outputOffset; i < outputOffset + length; i += 32) {
            output[i] += output[i - 1] + minDelta;
            output[i + 1] += output[i] + minDelta;
            output[i + 2] += output[i + 1] + minDelta;
            output[i + 3] += output[i + 2] + minDelta;
            output[i + 4] += output[i + 3] + minDelta;
            output[i + 5] += output[i + 4] + minDelta;
            output[i + 6] += output[i + 5] + minDelta;
            output[i + 7] += output[i + 6] + minDelta;
            output[i + 8] += output[i + 7] + minDelta;
            output[i + 9] += output[i + 8] + minDelta;
            output[i + 10] += output[i + 9] + minDelta;
            output[i + 11] += output[i + 10] + minDelta;
            output[i + 12] += output[i + 11] + minDelta;
            output[i + 13] += output[i + 12] + minDelta;
            output[i + 14] += output[i + 13] + minDelta;
            output[i + 15] += output[i + 14] + minDelta;
            output[i + 16] += output[i + 15] + minDelta;
            output[i + 17] += output[i + 16] + minDelta;
            output[i + 18] += output[i + 17] + minDelta;
            output[i + 19] += output[i + 18] + minDelta;
            output[i + 20] += output[i + 19] + minDelta;
            output[i + 21] += output[i + 20] + minDelta;
            output[i + 22] += output[i + 21] + minDelta;
            output[i + 23] += output[i + 22] + minDelta;
            output[i + 24] += output[i + 23] + minDelta;
            output[i + 25] += output[i + 24] + minDelta;
            output[i + 26] += output[i + 25] + minDelta;
            output[i + 27] += output[i + 26] + minDelta;
            output[i + 28] += output[i + 27] + minDelta;
            output[i + 29] += output[i + 28] + minDelta;
            output[i + 30] += output[i + 29] + minDelta;
            output[i + 31] += output[i + 30] + minDelta;
        }
    }
}
