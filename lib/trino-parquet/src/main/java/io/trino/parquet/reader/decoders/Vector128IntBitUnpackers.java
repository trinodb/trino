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
import jdk.incubator.vector.VectorOperators;
import jdk.incubator.vector.VectorShuffle;

import static io.trino.parquet.reader.decoders.IntBitUnpackers.getIntBitUnpacker;

/// Bit unpackers for hardware with 128-bit vectors, such as the Neoverse V2 and V3 cores of AWS Graviton 4 and 5.
///
/// One unpacker serves every bit width. A value of up to 25 bits starting at bit `b` lies within the four bytes
/// starting at byte `b / 8`, so four values are unpacked by gathering those bytes into the four int lanes of a
/// vector, shifting each lane right by `b % 8`, and masking off the bits of the next value. The byte gather and
/// the shifts depend only on the bit width and on where the four values start within a byte, which is bit 0 for
/// the first four values of each group of eight and bit `4 * bitWidth % 8` for the second four.
public final class Vector128IntBitUnpackers
{
    // Same range as VectorIntBitUnpackers, wider bit widths use the scalar unpackers
    private static final int MAX_BIT_WIDTH = 20;

    private static final IntBitUnpacker[] UNPACKERS = new IntBitUnpacker[MAX_BIT_WIDTH + 1];

    static {
        UNPACKERS[0] = getIntBitUnpacker(0);
        for (int bitWidth = 1; bitWidth <= MAX_BIT_WIDTH; bitWidth++) {
            UNPACKERS[bitWidth] = new Unpacker(bitWidth);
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

    private static final class Unpacker
            implements IntBitUnpacker
    {
        private final int bitWidth;
        // Byte where the second four values of a group of eight start
        private final int secondHalfByteOffset;
        // Bytes past the start of a group of sixteen values that one loop iteration reads
        private final int bytesReadPerIteration;
        private final VectorShuffle<Byte> firstHalfShuffle;
        private final VectorShuffle<Byte> secondHalfShuffle;
        private final IntVector firstHalfShift;
        private final IntVector secondHalfShift;
        private final IntVector mask;
        private final IntBitUnpacker scalarUnpacker;

        private Unpacker(int bitWidth)
        {
            this.bitWidth = bitWidth;
            this.secondHalfByteOffset = 4 * bitWidth / Byte.SIZE;
            this.bytesReadPerIteration = bitWidth + secondHalfByteOffset + ByteVector.SPECIES_128.length();
            int secondHalfStartBit = 4 * bitWidth % Byte.SIZE;
            this.firstHalfShuffle = gatherShuffle(bitWidth, 0);
            this.secondHalfShuffle = gatherShuffle(bitWidth, secondHalfStartBit);
            this.firstHalfShift = shifts(bitWidth, 0);
            this.secondHalfShift = shifts(bitWidth, secondHalfStartBit);
            this.mask = IntVector.broadcast(IntVector.SPECIES_128, (1 << bitWidth) - 1);
            this.scalarUnpacker = getIntBitUnpacker(bitWidth);
        }

        @Override
        public void unpack(int[] output, int outputOffset, SimpleSliceInputStream input, int length)
        {
            if (length * bitWidth / Byte.SIZE > input.available()) {
                // A corrupt run claims more values than the input holds. The vector loop would decode bytes past the
                // end of the input, so leave the run to the scalar unpacker, which reads it as it always has.
                scalarUnpacker.unpack(output, outputOffset, input, length);
                return;
            }
            byte[] inputArray = input.getByteArray();
            int startOffset = input.getByteArrayOffset();
            int inputOffset = startOffset;
            // The vector loads read up to 15 bytes past the packed values, which can be past the end of the input slice.
            // That is harmless while inside the array, since the extra bits are masked off, so only the array bounds
            // limit the vector loop and the scalar unpacker handles the values near the end of the array.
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
            ByteVector.fromArray(ByteVector.SPECIES_128, input, inputOffset)
                    .rearrange(firstHalfShuffle)
                    .reinterpretAsInts()
                    .lanewise(VectorOperators.LSHR, firstHalfShift)
                    .and(mask)
                    .intoArray(output, outputOffset);
            ByteVector.fromArray(ByteVector.SPECIES_128, input, inputOffset + secondHalfByteOffset)
                    .rearrange(secondHalfShuffle)
                    .reinterpretAsInts()
                    .lanewise(VectorOperators.LSHR, secondHalfShift)
                    .and(mask)
                    .intoArray(output, outputOffset + 4);
        }

        /// Gathers into int lane `i` the four bytes starting at the byte that holds the first bit of value `i`
        private static VectorShuffle<Byte> gatherShuffle(int bitWidth, int startBit)
        {
            int[] sourceBytes = new int[ByteVector.SPECIES_128.length()];
            for (int value = 0; value < 4; value++) {
                int firstByte = (startBit + value * bitWidth) / Byte.SIZE;
                for (int i = 0; i < Integer.BYTES; i++) {
                    sourceBytes[value * Integer.BYTES + i] = firstByte + i;
                }
            }
            return VectorShuffle.fromArray(ByteVector.SPECIES_128, sourceBytes, 0);
        }

        /// Shifts int lane `i` right by the position of the first bit of value `i` within its first byte
        private static IntVector shifts(int bitWidth, int startBit)
        {
            int[] shifts = new int[IntVector.SPECIES_128.length()];
            for (int value = 0; value < shifts.length; value++) {
                shifts[value] = (startBit + value * bitWidth) % Byte.SIZE;
            }
            return IntVector.fromArray(IntVector.SPECIES_128, shifts, 0);
        }
    }
}
