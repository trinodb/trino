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

import io.trino.parquet.reader.SimpleSliceInputStream;
import jdk.incubator.vector.ByteVector;
import jdk.incubator.vector.IntVector;
import jdk.incubator.vector.VectorShuffle;

import static io.trino.parquet.reader.decoders.IntBitUnpackers.getIntBitUnpacker;
import static java.lang.Math.min;
import static jdk.incubator.vector.ByteVector.SPECIES_128;
import static jdk.incubator.vector.VectorOperators.LSHR;

/// Bit unpackers for hardware with 128-bit vectors, such as the Neoverse V2 and V3 cores of AWS Graviton 4 and 5.
///
/// A value of up to 25 bits starting at bit `b` lies within the four bytes starting at byte `b / 8`, so four
/// values are unpacked by gathering those bytes into the four int lanes of a vector. Multiplying a lane by
/// `2^(32 - bitWidth - b % 8)` moves the value to the top of the lane, dropping the bits of the values after it,
/// and shifting the lane right by `32 - bitWidth` moves the value back down, dropping the bits of the values
/// before it. The gather and the multipliers depend only on the bit width and on where the four values start
/// within a byte, which is bit 0 for the first four values of each group of eight and bit `4 * bitWidth % 8` for
/// the second four.
///
/// A 16-byte load holds sixteen values of up to 8 bits, or a group of eight values of up to 16 bits, so those
/// widths gather several groups of four values from one load. Widths 8 and 16 start every value on a byte, so
/// they only mask off the bits of the next value. Each width range has its own class, so each loop
/// compiles on its own; one class with a branch per range measured slower.
public final class Vector128IntBitUnpackers
{
    // Same range as VectorIntBitUnpackers, wider bit widths use the scalar unpackers
    private static final int MAX_BIT_WIDTH = 20;

    private static final IntBitUnpacker[] UNPACKERS = new IntBitUnpacker[MAX_BIT_WIDTH + 1];

    static {
        UNPACKERS[0] = getIntBitUnpacker(0);
        for (int bitWidth = 1; bitWidth <= MAX_BIT_WIDTH; bitWidth++) {
            if (bitWidth < 8) {
                UNPACKERS[bitWidth] = new NarrowUnpacker(bitWidth);
            }
            else if (bitWidth == 8) {
                UNPACKERS[bitWidth] = new Unpacker8();
            }
            else if (bitWidth < 16) {
                UNPACKERS[bitWidth] = new MediumUnpacker(bitWidth);
            }
            else if (bitWidth == 16) {
                UNPACKERS[bitWidth] = new Unpacker16();
            }
            else {
                UNPACKERS[bitWidth] = new WideUnpacker(bitWidth);
            }
        }
    }

    private Vector128IntBitUnpackers() {}

    public static IntBitUnpacker getVector128IntBitUnpacker(int bitWidth)
    {
        if (bitWidth > MAX_BIT_WIDTH) {
            return getIntBitUnpacker(bitWidth);
        }
        return UNPACKERS[bitWidth];
    }

    /// Unpacks widths 1 to 7, where one load holds sixteen values
    private static final class NarrowUnpacker
            implements IntBitUnpacker
    {
        // Bytes past the start of a group of sixteen values that one loop iteration reads
        private static final int BYTES_READ_PER_ITERATION = SPECIES_128.length();

        private final int bitWidth;
        private final int rightShift;
        private final VectorShuffle<Byte> firstQuarterShuffle;
        private final VectorShuffle<Byte> secondQuarterShuffle;
        private final VectorShuffle<Byte> thirdQuarterShuffle;
        private final VectorShuffle<Byte> fourthQuarterShuffle;
        // The third and fourth quarters start at the same bits within a byte as the first and second
        private final ByteVector evenQuarterMultipliers;
        private final ByteVector oddQuarterMultipliers;
        private final IntBitUnpacker scalarUnpacker;

        private NarrowUnpacker(int bitWidth)
        {
            this.bitWidth = bitWidth;
            this.rightShift = Integer.SIZE - bitWidth;
            this.firstQuarterShuffle = gatherShuffle(bitWidth, 0);
            this.secondQuarterShuffle = gatherShuffle(bitWidth, 4 * bitWidth);
            this.thirdQuarterShuffle = gatherShuffle(bitWidth, 8 * bitWidth);
            this.fourthQuarterShuffle = gatherShuffle(bitWidth, 12 * bitWidth);
            this.evenQuarterMultipliers = multipliers(bitWidth, 0);
            this.oddQuarterMultipliers = multipliers(bitWidth, 4 * bitWidth);
            this.scalarUnpacker = getIntBitUnpacker(bitWidth);
        }

        @Override
        public void unpack(int[] output, int outputOffset, SimpleSliceInputStream input, int length)
        {
            if (length * bitWidth / Byte.SIZE > input.available()) {
                // A corrupt run claims more values than the input holds
                scalarUnpacker.unpack(output, outputOffset, input, length);
                return;
            }
            byte[] inputArray = input.getByteArray();
            int startOffset = input.getByteArrayOffset();
            int inputOffset = startOffset;
            // Vector loads read up to 15 bytes past the slice, so the array bounds limit the loop
            int vectorLimit = inputArray.length - BYTES_READ_PER_ITERATION;
            while (length >= 16 && inputOffset <= vectorLimit) {
                ByteVector bytes = ByteVector.fromArray(SPECIES_128, inputArray, inputOffset);
                unpack4(output, outputOffset, bytes, firstQuarterShuffle, evenQuarterMultipliers, rightShift);
                unpack4(output, outputOffset + 4, bytes, secondQuarterShuffle, oddQuarterMultipliers, rightShift);
                unpack4(output, outputOffset + 8, bytes, thirdQuarterShuffle, evenQuarterMultipliers, rightShift);
                unpack4(output, outputOffset + 12, bytes, fourthQuarterShuffle, oddQuarterMultipliers, rightShift);
                outputOffset += 16;
                length -= 16;
                inputOffset += 2 * bitWidth;
            }
            if (length >= 8 && inputOffset <= vectorLimit) {
                ByteVector bytes = ByteVector.fromArray(SPECIES_128, inputArray, inputOffset);
                unpack4(output, outputOffset, bytes, firstQuarterShuffle, evenQuarterMultipliers, rightShift);
                unpack4(output, outputOffset + 4, bytes, secondQuarterShuffle, oddQuarterMultipliers, rightShift);
                outputOffset += 8;
                length -= 8;
                inputOffset += bitWidth;
            }
            input.skip(inputOffset - startOffset);
            if (length > 0) {
                scalarUnpacker.unpack(output, outputOffset, input, length);
            }
        }
    }

    /// Unpacks widths 9 to 15, where one load holds a group of eight values
    private static final class MediumUnpacker
            implements IntBitUnpacker
    {
        // Bytes past the start of a group of eight values that one load reads
        private static final int BYTES_READ_PER_GROUP = SPECIES_128.length();

        private final int bitWidth;
        private final int rightShift;
        // Bytes past the start of a group of sixteen values that one loop iteration reads
        private final int bytesReadPerIteration;
        private final VectorShuffle<Byte> firstHalfShuffle;
        private final VectorShuffle<Byte> secondHalfShuffle;
        private final ByteVector firstHalfMultipliers;
        private final ByteVector secondHalfMultipliers;
        private final IntBitUnpacker scalarUnpacker;

        private MediumUnpacker(int bitWidth)
        {
            this.bitWidth = bitWidth;
            this.rightShift = Integer.SIZE - bitWidth;
            this.bytesReadPerIteration = bitWidth + BYTES_READ_PER_GROUP;
            this.firstHalfShuffle = gatherShuffle(bitWidth, 0);
            this.secondHalfShuffle = gatherShuffle(bitWidth, 4 * bitWidth);
            this.firstHalfMultipliers = multipliers(bitWidth, 0);
            this.secondHalfMultipliers = multipliers(bitWidth, 4 * bitWidth);
            this.scalarUnpacker = getIntBitUnpacker(bitWidth);
        }

        @Override
        public void unpack(int[] output, int outputOffset, SimpleSliceInputStream input, int length)
        {
            if (length * bitWidth / Byte.SIZE > input.available()) {
                // A corrupt run claims more values than the input holds
                scalarUnpacker.unpack(output, outputOffset, input, length);
                return;
            }
            byte[] inputArray = input.getByteArray();
            int startOffset = input.getByteArrayOffset();
            int inputOffset = startOffset;
            // Vector loads read up to 7 bytes past the slice, so the array bounds limit the loop
            int vectorLimit = inputArray.length - bytesReadPerIteration;
            while (length >= 16 && inputOffset <= vectorLimit) {
                unpack8(output, outputOffset, ByteVector.fromArray(SPECIES_128, inputArray, inputOffset));
                unpack8(output, outputOffset + 8, ByteVector.fromArray(SPECIES_128, inputArray, inputOffset + bitWidth));
                outputOffset += 16;
                length -= 16;
                inputOffset += 2 * bitWidth;
            }
            if (length >= 8 && inputOffset <= inputArray.length - BYTES_READ_PER_GROUP) {
                unpack8(output, outputOffset, ByteVector.fromArray(SPECIES_128, inputArray, inputOffset));
                outputOffset += 8;
                length -= 8;
                inputOffset += bitWidth;
            }
            input.skip(inputOffset - startOffset);
            if (length > 0) {
                scalarUnpacker.unpack(output, outputOffset, input, length);
            }
        }

        private void unpack8(int[] output, int outputOffset, ByteVector bytes)
        {
            unpack4(output, outputOffset, bytes, firstHalfShuffle, firstHalfMultipliers, rightShift);
            unpack4(output, outputOffset + 4, bytes, secondHalfShuffle, secondHalfMultipliers, rightShift);
        }
    }

    /// Unpacks width 8, where one load holds sixteen values and each value is one byte
    private static final class Unpacker8
            implements IntBitUnpacker
    {
        private static final int BIT_WIDTH = 8;
        private static final int VALUE_MASK = 0xFF;
        // Bytes past the start of a group of sixteen values that one loop iteration reads
        private static final int BYTES_READ_PER_ITERATION = SPECIES_128.length();

        private final VectorShuffle<Byte> firstQuarterShuffle = gatherShuffle(BIT_WIDTH, 0);
        private final VectorShuffle<Byte> secondQuarterShuffle = gatherShuffle(BIT_WIDTH, 4 * BIT_WIDTH);
        private final VectorShuffle<Byte> thirdQuarterShuffle = gatherShuffle(BIT_WIDTH, 8 * BIT_WIDTH);
        private final VectorShuffle<Byte> fourthQuarterShuffle = gatherShuffle(BIT_WIDTH, 12 * BIT_WIDTH);
        private final IntBitUnpacker scalarUnpacker = getIntBitUnpacker(BIT_WIDTH);

        @Override
        public void unpack(int[] output, int outputOffset, SimpleSliceInputStream input, int length)
        {
            if (length * BIT_WIDTH / Byte.SIZE > input.available()) {
                // A corrupt run claims more values than the input holds
                scalarUnpacker.unpack(output, outputOffset, input, length);
                return;
            }
            byte[] inputArray = input.getByteArray();
            int startOffset = input.getByteArrayOffset();
            int inputOffset = startOffset;
            // The load for a final group of eight reads up to 8 bytes past the slice, so the array bounds limit the loads
            int vectorLimit = inputArray.length - BYTES_READ_PER_ITERATION;
            while (length >= 16 && inputOffset <= vectorLimit) {
                ByteVector bytes = ByteVector.fromArray(SPECIES_128, inputArray, inputOffset);
                unpackByteAligned4(output, outputOffset, bytes, firstQuarterShuffle, VALUE_MASK);
                unpackByteAligned4(output, outputOffset + 4, bytes, secondQuarterShuffle, VALUE_MASK);
                unpackByteAligned4(output, outputOffset + 8, bytes, thirdQuarterShuffle, VALUE_MASK);
                unpackByteAligned4(output, outputOffset + 12, bytes, fourthQuarterShuffle, VALUE_MASK);
                outputOffset += 16;
                length -= 16;
                inputOffset += 2 * BIT_WIDTH;
            }
            if (length >= 8 && inputOffset <= vectorLimit) {
                ByteVector bytes = ByteVector.fromArray(SPECIES_128, inputArray, inputOffset);
                unpackByteAligned4(output, outputOffset, bytes, firstQuarterShuffle, VALUE_MASK);
                unpackByteAligned4(output, outputOffset + 4, bytes, secondQuarterShuffle, VALUE_MASK);
                outputOffset += 8;
                length -= 8;
                inputOffset += BIT_WIDTH;
            }
            input.skip(inputOffset - startOffset);
            if (length > 0) {
                scalarUnpacker.unpack(output, outputOffset, input, length);
            }
        }
    }

    /// Unpacks width 16, where one load holds a group of eight values and each value is two bytes
    private static final class Unpacker16
            implements IntBitUnpacker
    {
        private static final int BIT_WIDTH = 16;
        private static final int VALUE_MASK = 0xFFFF;
        // Bytes past the start of a group of eight values that one load reads
        private static final int BYTES_READ_PER_GROUP = SPECIES_128.length();
        // Bytes past the start of a group of sixteen values that one loop iteration reads
        private static final int BYTES_READ_PER_ITERATION = BIT_WIDTH + BYTES_READ_PER_GROUP;

        private final VectorShuffle<Byte> firstHalfShuffle = gatherShuffle(BIT_WIDTH, 0);
        private final VectorShuffle<Byte> secondHalfShuffle = gatherShuffle(BIT_WIDTH, 4 * BIT_WIDTH);
        private final IntBitUnpacker scalarUnpacker = getIntBitUnpacker(BIT_WIDTH);

        @Override
        public void unpack(int[] output, int outputOffset, SimpleSliceInputStream input, int length)
        {
            if (length * BIT_WIDTH / Byte.SIZE > input.available()) {
                // A corrupt run claims more values than the input holds
                scalarUnpacker.unpack(output, outputOffset, input, length);
                return;
            }
            byte[] inputArray = input.getByteArray();
            int startOffset = input.getByteArrayOffset();
            int inputOffset = startOffset;
            // Vector loads read only the packed values, so the array bounds never stop the loop early
            int vectorLimit = inputArray.length - BYTES_READ_PER_ITERATION;
            while (length >= 16 && inputOffset <= vectorLimit) {
                unpack8(output, outputOffset, ByteVector.fromArray(SPECIES_128, inputArray, inputOffset));
                unpack8(output, outputOffset + 8, ByteVector.fromArray(SPECIES_128, inputArray, inputOffset + BIT_WIDTH));
                outputOffset += 16;
                length -= 16;
                inputOffset += 2 * BIT_WIDTH;
            }
            if (length >= 8 && inputOffset <= inputArray.length - BYTES_READ_PER_GROUP) {
                unpack8(output, outputOffset, ByteVector.fromArray(SPECIES_128, inputArray, inputOffset));
                outputOffset += 8;
                length -= 8;
                inputOffset += BIT_WIDTH;
            }
            input.skip(inputOffset - startOffset);
            if (length > 0) {
                scalarUnpacker.unpack(output, outputOffset, input, length);
            }
        }

        private void unpack8(int[] output, int outputOffset, ByteVector bytes)
        {
            unpackByteAligned4(output, outputOffset, bytes, firstHalfShuffle, VALUE_MASK);
            unpackByteAligned4(output, outputOffset + 4, bytes, secondHalfShuffle, VALUE_MASK);
        }
    }

    /// Unpacks widths 17 to 20, where each half of a group of eight values needs its own load
    private static final class WideUnpacker
            implements IntBitUnpacker
    {
        private final int bitWidth;
        private final int rightShift;
        // Byte where the second four values of a group of eight start
        private final int secondHalfByteOffset;
        // Bytes past the start of a group of sixteen values that one loop iteration reads
        private final int bytesReadPerIteration;
        private final VectorShuffle<Byte> firstHalfShuffle;
        private final VectorShuffle<Byte> secondHalfShuffle;
        private final ByteVector firstHalfMultipliers;
        private final ByteVector secondHalfMultipliers;
        private final IntBitUnpacker scalarUnpacker;

        private WideUnpacker(int bitWidth)
        {
            this.bitWidth = bitWidth;
            this.rightShift = Integer.SIZE - bitWidth;
            this.secondHalfByteOffset = 4 * bitWidth / Byte.SIZE;
            this.bytesReadPerIteration = bitWidth + secondHalfByteOffset + SPECIES_128.length();
            int secondHalfStartBit = 4 * bitWidth % Byte.SIZE;
            this.firstHalfShuffle = gatherShuffle(bitWidth, 0);
            this.secondHalfShuffle = gatherShuffle(bitWidth, secondHalfStartBit);
            this.firstHalfMultipliers = multipliers(bitWidth, 0);
            this.secondHalfMultipliers = multipliers(bitWidth, secondHalfStartBit);
            this.scalarUnpacker = getIntBitUnpacker(bitWidth);
        }

        @Override
        public void unpack(int[] output, int outputOffset, SimpleSliceInputStream input, int length)
        {
            if (length * bitWidth / Byte.SIZE > input.available()) {
                // A corrupt run claims more values than the input holds
                scalarUnpacker.unpack(output, outputOffset, input, length);
                return;
            }
            byte[] inputArray = input.getByteArray();
            int startOffset = input.getByteArrayOffset();
            int inputOffset = startOffset;
            // Vector loads read up to 7 bytes past the slice, so the array bounds limit the loop
            int vectorLimit = inputArray.length - bytesReadPerIteration;
            while (length >= 16 && inputOffset <= vectorLimit) {
                unpack8(output, outputOffset, inputArray, inputOffset);
                unpack8(output, outputOffset + 8, inputArray, inputOffset + bitWidth);
                outputOffset += 16;
                length -= 16;
                inputOffset += 2 * bitWidth;
            }
            input.skip(inputOffset - startOffset);
            if (length > 0) {
                scalarUnpacker.unpack(output, outputOffset, input, length);
            }
        }

        private void unpack8(int[] output, int outputOffset, byte[] input, int inputOffset)
        {
            ByteVector firstHalf = ByteVector.fromArray(SPECIES_128, input, inputOffset);
            unpack4(output, outputOffset, firstHalf, firstHalfShuffle, firstHalfMultipliers, rightShift);
            ByteVector secondHalf = ByteVector.fromArray(SPECIES_128, input, inputOffset + secondHalfByteOffset);
            unpack4(output, outputOffset + 4, secondHalf, secondHalfShuffle, secondHalfMultipliers, rightShift);
        }
    }

    private static void unpack4(int[] output, int outputOffset, ByteVector bytes, VectorShuffle<Byte> shuffle, ByteVector multipliers, int rightShift)
    {
        bytes.rearrange(shuffle)
                .reinterpretAsInts()
                .mul(multipliers.reinterpretAsInts())
                .lanewise(LSHR, rightShift)
                .intoArray(output, outputOffset);
    }

    private static void unpackByteAligned4(int[] output, int outputOffset, ByteVector bytes, VectorShuffle<Byte> shuffle, int valueMask)
    {
        bytes.rearrange(shuffle)
                .reinterpretAsInts()
                .and(valueMask)
                .intoArray(output, outputOffset);
    }

    /// Gathers into int lane `i` the four bytes starting at the byte that holds the first bit of value `i`. Bytes
    /// past the end of the vector are never part of a value, since the values fit in the vector, so their indexes
    /// are clamped to the last byte and the multiply or the mask drops them.
    private static VectorShuffle<Byte> gatherShuffle(int bitWidth, int startBit)
    {
        int[] sourceBytes = new int[SPECIES_128.length()];
        for (int value = 0; value < 4; value++) {
            int firstByte = (startBit + value * bitWidth) / Byte.SIZE;
            for (int i = 0; i < Integer.BYTES; i++) {
                sourceBytes[value * Integer.BYTES + i] = min(firstByte + i, SPECIES_128.length() - 1);
            }
        }
        return VectorShuffle.fromArray(SPECIES_128, sourceBytes, 0);
    }

    /// Multiplies int lane `i` so the last bit of value `i` becomes the top bit of the lane. The multipliers are
    /// held as bytes, which measured faster than an int vector, probably because the compiler cannot tell an int
    /// vector's lanes apart from the int output array.
    private static ByteVector multipliers(int bitWidth, int startBit)
    {
        int[] multipliers = new int[IntVector.SPECIES_128.length()];
        for (int value = 0; value < multipliers.length; value++) {
            int bitInByte = (startBit + value * bitWidth) % Byte.SIZE;
            multipliers[value] = 1 << (Integer.SIZE - bitWidth - bitInByte);
        }
        return IntVector.fromArray(IntVector.SPECIES_128, multipliers, 0).reinterpretAsBytes();
    }
}
