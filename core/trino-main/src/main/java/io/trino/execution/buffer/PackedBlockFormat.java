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
package io.trino.execution.buffer;

import io.trino.spi.block.Bitmap;

import java.lang.foreign.MemorySegment;
import java.util.Arrays;

import static java.lang.Math.min;

/// Wire constants and kernels shared by the packed block encodings, which write exchange pages more compactly than
/// the default block encodings. Each encoding name is its own format version, so a change to the format of an
/// encoding needs a new name.
///
/// A fixed width block sends its validity, `[0]` when no position is null and otherwise `[1]` and the bitmap re-based
/// to bit zero, and then the values of the non-null positions only. A text block sends its validity, the lengths of
/// its non-null positions as an integer run, and their bytes; array and map blocks send a length for every position.
///
/// A run of integer values starts with its encoding byte. A packed run uses a frame-of-reference encoding over
/// mini-blocks of 1024 values: each mini-block stores its bit width and minimum, so one outlier widens only its own
/// mini-block, and a mini-block whose range is too wide to pay for packing is marked raw and sent at its native width.
/// Full mini-blocks use an interleaved layout of 16 lanes by 64 rows (as in FastLanes): every row packs 16 independent
/// values with the same shift, which compiles to plain SIMD shifts, masks and adds on both 128-bit ARM and x86 vector
/// units. The last, partial mini-block is packed sequentially so short blocks do not pay for padding. A raw run, which
/// the writer picks when the first mini-block does not pack, sends every value at its native width.
///
/// Native width values, of a raw run, a raw mini-block or text, are stored as they are or compressed with LZ4. The
/// encodings compress only when the serde that writes them asks for it, and then only data that a sample shows to be
/// compressible.
final class PackedBlockFormat
{
    static final byte VALIDITY_ALL_VALID = 0;
    static final byte VALIDITY_BITMAP = 1;

    // encoding of an integer run
    static final byte VALUES_RAW = 0;
    static final byte VALUES_PACKED = 1;

    // bit width marker of a mini-block whose values are sent at their native width
    static final int MINI_BLOCK_RAW = 0xFF;

    // encoding of native width values
    static final byte NATIVE_STORED = 0;
    static final byte NATIVE_LZ4 = 1;
    // the largest input LZ4 accepts
    static final int LZ4_MAX_INPUT_BYTES = 0x7E000000;

    static final int MINI_BLOCK_SIZE = 1024;
    static final int LANES = 16;
    static final int ROWS = MINI_BLOCK_SIZE / LANES;

    // the largest array the VM reliably allocates, as in SerializedPagesDecoder
    static final int MAX_ARRAY_SIZE = Integer.MAX_VALUE - 8;
    // a word with up to this many nulls expands faster as runs of copies than position by position
    private static final int MAX_NULLS_COPIED_AROUND = 4;

    private PackedBlockFormat() {}

    /// Returns the number of bits needed to store every value in `[0, range]`, treating `range` as unsigned.
    static int bitWidth(long range)
    {
        return Long.SIZE - Long.numberOfLeadingZeros(range);
    }

    /// Returns the widest bit width the writer packs for values of `nativeBytes`; a wider mini-block is sent raw.
    /// Packing above 7/8 of the native width saves too little to pay for itself. Longs stop at 48 bits, because a long
    /// block does not say whether it holds doubles, whose bits pack poorly but often compress well.
    static int maxPackedBitWidth(int nativeBytes)
    {
        if (nativeBytes == Long.BYTES) {
            return 48;
        }
        return nativeBytes * 7;
    }

    /// Returns the number of 64-bit words a mini-block of `count` values at `bitWidth` bits occupies on the wire.
    static int packedWordCount(int count, int bitWidth)
    {
        if (count == MINI_BLOCK_SIZE) {
            return bitWidth * LANES;
        }
        return (count * bitWidth + Long.SIZE - 1) >>> 6;
    }

    /// Returns the bit width of `values[offset, offset + length)`, or [#MINI_BLOCK_RAW] if it is wider than
    /// `maxBitWidth`. Writes the minimum to `minimum[0]`.
    static int miniBlockBitWidth(long[] values, int offset, int length, int maxBitWidth, long[] minimum)
    {
        long min = values[offset];
        long max = min;
        int index = offset + 1;
        int end = offset + length;
        // random values exceed the packed width within a few values, so check early and then periodically
        int checkpoint = min(offset + 16, end);
        while (true) {
            for (; index < checkpoint; index++) {
                min = Math.min(min, values[index]);
                max = Math.max(max, values[index]);
            }
            if (bitWidth(max - min) > maxBitWidth) {
                return MINI_BLOCK_RAW;
            }
            if (index == end) {
                break;
            }
            checkpoint = min(index + 64, end);
        }
        minimum[0] = min;
        return bitWidth(max - min);
    }

    /// Packs `values[offset, offset + count)` minus `base` into `packed`, with `1 <= bitWidth <= 63`.
    /// Every delta must fit in `bitWidth` bits. Returns the number of words written.
    static int pack(long[] values, int offset, int count, long base, int bitWidth, long[] packed)
    {
        int wordCount = packedWordCount(count, bitWidth);
        Arrays.fill(packed, 0, wordCount, 0);
        if (count == MINI_BLOCK_SIZE) {
            packInterleaved(values, offset, base, bitWidth, packed);
        }
        else {
            packSequential(values, offset, count, base, bitWidth, packed);
        }
        return wordCount;
    }

    private static void packInterleaved(long[] values, int offset, long base, int bitWidth, long[] packed)
    {
        for (int row = 0; row < ROWS; row++) {
            int bitPosition = row * bitWidth;
            int word = (bitPosition >>> 6) * LANES;
            int shift = bitPosition & 63;
            int valueOffset = offset + row * LANES;
            if (shift + bitWidth <= Long.SIZE) {
                for (int lane = 0; lane < LANES; lane++) {
                    packed[word + lane] |= (values[valueOffset + lane] - base) << shift;
                }
            }
            else {
                int spill = Long.SIZE - shift;
                for (int lane = 0; lane < LANES; lane++) {
                    long delta = values[valueOffset + lane] - base;
                    packed[word + lane] |= delta << shift;
                    packed[word + LANES + lane] |= delta >>> spill;
                }
            }
        }
    }

    private static void packSequential(long[] values, int offset, int count, long base, int bitWidth, long[] packed)
    {
        for (int i = 0; i < count; i++) {
            long delta = values[offset + i] - base;
            int bitPosition = i * bitWidth;
            int word = bitPosition >>> 6;
            int shift = bitPosition & 63;
            packed[word] |= delta << shift;
            if (shift + bitWidth > Long.SIZE) {
                packed[word + 1] |= delta >>> (Long.SIZE - shift);
            }
        }
    }

    /// Reverses [#pack], writing `count` values into `values[offset, offset + count)`, with `1 <= bitWidth <= 63`.
    static void unpack(long[] packed, int count, long base, int bitWidth, long[] values, int offset)
    {
        long mask = (1L << bitWidth) - 1;
        if (count == MINI_BLOCK_SIZE) {
            unpackInterleaved(packed, base, bitWidth, mask, values, offset);
        }
        else {
            unpackSequential(packed, count, base, bitWidth, mask, values, offset);
        }
    }

    private static void unpackInterleaved(long[] packed, long base, int bitWidth, long mask, long[] values, int offset)
    {
        for (int row = 0; row < ROWS; row++) {
            int bitPosition = row * bitWidth;
            int word = (bitPosition >>> 6) * LANES;
            int shift = bitPosition & 63;
            int valueOffset = offset + row * LANES;
            if (shift + bitWidth <= Long.SIZE) {
                for (int lane = 0; lane < LANES; lane++) {
                    values[valueOffset + lane] = ((packed[word + lane] >>> shift) & mask) + base;
                }
            }
            else {
                int spill = Long.SIZE - shift;
                for (int lane = 0; lane < LANES; lane++) {
                    values[valueOffset + lane] = (((packed[word + lane] >>> shift) | (packed[word + LANES + lane] << spill)) & mask) + base;
                }
            }
        }
    }

    private static void unpackSequential(long[] packed, int count, long base, int bitWidth, long mask, long[] values, int offset)
    {
        for (int i = 0; i < count; i++) {
            int bitPosition = i * bitWidth;
            int word = bitPosition >>> 6;
            int shift = bitPosition & 63;
            long value = packed[word] >>> shift;
            if (shift + bitWidth > Long.SIZE) {
                value |= packed[word + 1] << (Long.SIZE - shift);
            }
            values[offset + i] = (value & mask) + base;
        }
    }

    // The gathers below copy the values of the non-null positions to the front of `target` without branches: every
    // value is written at the next free slot, which advances only for a non-null position, so `target` must hold one
    // slot more than the non-null values. Words of 64 non-null positions are copied whole.

    static void gatherNonNull(long[] values, int offset, int positionCount, long[] valueIsValid, long[] target)
    {
        int filled = 0;
        for (int position = 0; position < positionCount; position += Long.SIZE) {
            int bitCount = min(Long.SIZE, positionCount - position);
            long valid = Bitmap.getBits(valueIsValid, offset, position, bitCount);
            int source = offset + position;
            if (valid == lowBits(bitCount)) {
                System.arraycopy(values, source, target, filled, bitCount);
                filled += bitCount;
                continue;
            }
            for (int bit = 0; bit < bitCount; bit++) {
                target[filled] = values[source + bit];
                filled += (int) (valid >>> bit) & 1;
            }
        }
    }

    static void gatherNonNull(int[] values, int offset, int positionCount, long[] valueIsValid, int[] target)
    {
        int filled = 0;
        for (int position = 0; position < positionCount; position += Long.SIZE) {
            int bitCount = min(Long.SIZE, positionCount - position);
            long valid = Bitmap.getBits(valueIsValid, offset, position, bitCount);
            int source = offset + position;
            if (valid == lowBits(bitCount)) {
                System.arraycopy(values, source, target, filled, bitCount);
                filled += bitCount;
                continue;
            }
            for (int bit = 0; bit < bitCount; bit++) {
                target[filled] = values[source + bit];
                filled += (int) (valid >>> bit) & 1;
            }
        }
    }

    static void gatherNonNull(short[] values, int offset, int positionCount, long[] valueIsValid, short[] target)
    {
        int filled = 0;
        for (int position = 0; position < positionCount; position += Long.SIZE) {
            int bitCount = min(Long.SIZE, positionCount - position);
            long valid = Bitmap.getBits(valueIsValid, offset, position, bitCount);
            int source = offset + position;
            if (valid == lowBits(bitCount)) {
                System.arraycopy(values, source, target, filled, bitCount);
                filled += bitCount;
                continue;
            }
            for (int bit = 0; bit < bitCount; bit++) {
                target[filled] = values[source + bit];
                filled += (int) (valid >>> bit) & 1;
            }
        }
    }

    // The expansions below spread the non-null values, read into the tail of `values` starting at `source`, forward
    // to their positions: a non-null position takes the next value from the tail and a null position takes zero. A
    // value is read before its slot or any later slot is written, because the tail cursor never falls behind the write
    // position. Words of 64 non-null positions are copied whole, words with a few nulls are copied in runs around
    // them, and other words are spread without branches.

    static void expandNonNull(long[] values, int offset, int positionCount, long[] valueIsValid, int source)
    {
        int last = offset + positionCount - 1;
        for (int position = 0; position < positionCount; position += Long.SIZE) {
            int bitCount = min(Long.SIZE, positionCount - position);
            long valid = Bitmap.getBits(valueIsValid, 0, position, bitCount);
            int destination = offset + position;
            if (valid == lowBits(bitCount)) {
                System.arraycopy(values, source, values, destination, bitCount);
                source += bitCount;
                continue;
            }
            long nulls = ~valid & lowBits(bitCount);
            if (Long.bitCount(nulls) <= MAX_NULLS_COPIED_AROUND) {
                int bit = 0;
                for (long remaining = nulls; remaining != 0; remaining &= remaining - 1) {
                    int nullBit = Long.numberOfTrailingZeros(remaining);
                    System.arraycopy(values, source, values, destination + bit, nullBit - bit);
                    source += nullBit - bit;
                    bit = nullBit + 1;
                }
                System.arraycopy(values, source, values, destination + bit, bitCount - bit);
                source += bitCount - bit;
                for (long remaining = nulls; remaining != 0; remaining &= remaining - 1) {
                    values[destination + Long.numberOfTrailingZeros(remaining)] = 0;
                }
                continue;
            }
            for (int bit = 0; bit < bitCount; bit++) {
                long isValid = (valid >>> bit) & 1;
                values[destination + bit] = values[min(source, last)] & -isValid;
                source += (int) isValid;
            }
        }
    }

    static void expandNonNull(int[] values, int offset, int positionCount, long[] valueIsValid, int source)
    {
        int last = offset + positionCount - 1;
        for (int position = 0; position < positionCount; position += Long.SIZE) {
            int bitCount = min(Long.SIZE, positionCount - position);
            long valid = Bitmap.getBits(valueIsValid, 0, position, bitCount);
            int destination = offset + position;
            if (valid == lowBits(bitCount)) {
                System.arraycopy(values, source, values, destination, bitCount);
                source += bitCount;
                continue;
            }
            long nulls = ~valid & lowBits(bitCount);
            if (Long.bitCount(nulls) <= MAX_NULLS_COPIED_AROUND) {
                int bit = 0;
                for (long remaining = nulls; remaining != 0; remaining &= remaining - 1) {
                    int nullBit = Long.numberOfTrailingZeros(remaining);
                    System.arraycopy(values, source, values, destination + bit, nullBit - bit);
                    source += nullBit - bit;
                    bit = nullBit + 1;
                }
                System.arraycopy(values, source, values, destination + bit, bitCount - bit);
                source += bitCount - bit;
                for (long remaining = nulls; remaining != 0; remaining &= remaining - 1) {
                    values[destination + Long.numberOfTrailingZeros(remaining)] = 0;
                }
                continue;
            }
            for (int bit = 0; bit < bitCount; bit++) {
                int isValid = (int) (valid >>> bit) & 1;
                values[destination + bit] = values[min(source, last)] & -isValid;
                source += isValid;
            }
        }
    }

    static void expandNonNull(short[] values, int offset, int positionCount, long[] valueIsValid, int source)
    {
        int last = offset + positionCount - 1;
        for (int position = 0; position < positionCount; position += Long.SIZE) {
            int bitCount = min(Long.SIZE, positionCount - position);
            long valid = Bitmap.getBits(valueIsValid, 0, position, bitCount);
            int destination = offset + position;
            if (valid == lowBits(bitCount)) {
                System.arraycopy(values, source, values, destination, bitCount);
                source += bitCount;
                continue;
            }
            long nulls = ~valid & lowBits(bitCount);
            if (Long.bitCount(nulls) <= MAX_NULLS_COPIED_AROUND) {
                int bit = 0;
                for (long remaining = nulls; remaining != 0; remaining &= remaining - 1) {
                    int nullBit = Long.numberOfTrailingZeros(remaining);
                    System.arraycopy(values, source, values, destination + bit, nullBit - bit);
                    source += nullBit - bit;
                    bit = nullBit + 1;
                }
                System.arraycopy(values, source, values, destination + bit, bitCount - bit);
                source += bitCount - bit;
                for (long remaining = nulls; remaining != 0; remaining &= remaining - 1) {
                    values[destination + Long.numberOfTrailingZeros(remaining)] = 0;
                }
                continue;
            }
            for (int bit = 0; bit < bitCount; bit++) {
                int isValid = (int) (valid >>> bit) & 1;
                values[destination + bit] = (short) (values[min(source, last)] & -isValid);
                source += isValid;
            }
        }
    }

    /// Expands values of two words each, as in an Int128 block.
    static void expandNonNullPairs(long[] values, int positionCount, long[] valueIsValid, int source)
    {
        int last = positionCount * 2 - 1;
        for (int position = 0; position < positionCount; position += Long.SIZE) {
            int bitCount = min(Long.SIZE, positionCount - position);
            long valid = Bitmap.getBits(valueIsValid, 0, position, bitCount);
            if (valid == lowBits(bitCount)) {
                System.arraycopy(values, source, values, position * 2, bitCount * 2);
                source += bitCount * 2;
                continue;
            }
            for (int bit = 0; bit < bitCount; bit++) {
                long isValid = (valid >>> bit) & 1;
                int destination = (position + bit) * 2;
                values[destination] = values[min(source, last)] & -isValid;
                values[destination + 1] = values[min(source + 1, last)] & -isValid;
                source += (int) isValid * 2;
            }
        }
    }

    /// Returns the number of set bits in `bitmap[offset, offset + positionCount)`.
    static int countValid(long[] bitmap, int offset, int positionCount)
    {
        int count = 0;
        for (int position = 0; position < positionCount; position += Long.SIZE) {
            count += Long.bitCount(Bitmap.getBits(bitmap, offset, position, min(Long.SIZE, positionCount - position)));
        }
        return count;
    }

    static long lowBits(int bitCount)
    {
        if (bitCount == Long.SIZE) {
            return -1L;
        }
        return (1L << bitCount) - 1;
    }

    /// Returns `byteLength` bytes of `values`, a primitive array of `nativeBytes` wide elements, from element `offset`.
    static MemorySegment arraySegment(Object values, int offset, int nativeBytes, int byteLength)
    {
        MemorySegment array = switch (values) {
            case byte[] bytes -> MemorySegment.ofArray(bytes);
            case short[] shorts -> MemorySegment.ofArray(shorts);
            case int[] ints -> MemorySegment.ofArray(ints);
            case long[] longs -> MemorySegment.ofArray(longs);
            default -> throw new IllegalArgumentException("Unsupported native array: " + values.getClass().getName());
        };
        return array.asSlice((long) offset * nativeBytes, byteLength);
    }

    static int checkArraySize(long size)
    {
        if (size < 0 || size > MAX_ARRAY_SIZE) {
            throw corrupt("array of %s elements exceeds the maximum array size".formatted(size));
        }
        return (int) size;
    }

    static IllegalArgumentException corrupt(String message)
    {
        return new IllegalArgumentException("Corrupt packed block: " + message);
    }
}
