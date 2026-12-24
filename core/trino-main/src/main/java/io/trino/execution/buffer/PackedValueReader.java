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

import io.airlift.compress.v3.lz4.Lz4Decompressor;
import io.airlift.compress.v3.lz4.Lz4NativeDecompressor;
import io.airlift.slice.SliceInput;
import io.trino.spi.block.Bitmap;
import jakarta.annotation.Nullable;

import java.lang.foreign.MemorySegment;
import java.util.Arrays;

import static io.trino.execution.buffer.PackedBlockFormat.LZ4_MAX_INPUT_BYTES;
import static io.trino.execution.buffer.PackedBlockFormat.MAX_ARRAY_SIZE;
import static io.trino.execution.buffer.PackedBlockFormat.MINI_BLOCK_RAW;
import static io.trino.execution.buffer.PackedBlockFormat.MINI_BLOCK_SIZE;
import static io.trino.execution.buffer.PackedBlockFormat.NATIVE_LZ4;
import static io.trino.execution.buffer.PackedBlockFormat.NATIVE_STORED;
import static io.trino.execution.buffer.PackedBlockFormat.VALIDITY_ALL_VALID;
import static io.trino.execution.buffer.PackedBlockFormat.VALIDITY_BITMAP;
import static io.trino.execution.buffer.PackedBlockFormat.VALUES_PACKED;
import static io.trino.execution.buffer.PackedBlockFormat.VALUES_RAW;
import static io.trino.execution.buffer.PackedBlockFormat.arraySegment;
import static io.trino.execution.buffer.PackedBlockFormat.checkArraySize;
import static io.trino.execution.buffer.PackedBlockFormat.corrupt;
import static io.trino.execution.buffer.PackedBlockFormat.countValid;
import static io.trino.execution.buffer.PackedBlockFormat.expandNonNull;
import static io.trino.execution.buffer.PackedBlockFormat.maxPackedBitWidth;
import static io.trino.execution.buffer.PackedBlockFormat.packedWordCount;
import static io.trino.execution.buffer.PackedBlockFormat.unpack;
import static java.lang.Math.min;

/// Reads the values written by [PackedValueWriter] from the input of one block.
///
/// The input may hold only part of the page, so the reader cannot bound counts by the bytes that remain. It bounds
/// every count by the largest array, checks bit widths, entry lengths and decompressed lengths, and leaves the rest to
/// the bounds checks of the input and of the block constructors, as the default block encodings do. Like them, it
/// allocates the values of a run only after reading and checking the header of the run.
final class PackedValueReader
{
    // the header of stored native values; the header of LZ4 values is their compressed length
    private static final int NATIVE_STORED_HEADER = -1;

    // stateless, so one instance serves every thread
    private static final Lz4Decompressor DECOMPRESSOR = Lz4Decompressor.create();
    // the native decompressor writes into any array; the Java one writes only into byte arrays
    private static final boolean DECOMPRESSES_INTO_ANY_ARRAY = DECOMPRESSOR instanceof Lz4NativeDecompressor;

    private final SliceInput input;
    @Nullable
    private long[] miniBlock;
    @Nullable
    private long[] packedWords;

    PackedValueReader(SliceInput input)
    {
        this.input = input;
    }

    int readPositionCount()
    {
        return checkArraySize(input.readInt());
    }

    /// Reads the position count of a block with offsets, which take one more entry than the positions.
    int readOffsetsPositionCount()
    {
        int positionCount = readPositionCount();
        checkArraySize(positionCount + 1L);
        return positionCount;
    }

    /// Reads a validity bitmap, or returns null when no position is null.
    @Nullable
    long[] readValidity(int positionCount)
    {
        byte marker = input.readByte();
        if (marker == VALIDITY_ALL_VALID) {
            return null;
        }
        if (marker != VALIDITY_BITMAP) {
            throw corrupt("invalid validity marker " + marker);
        }
        long[] bitmap = new long[Bitmap.wordsForBits(positionCount)];
        input.readLongs(bitmap);
        return bitmap;
    }

    /// Reads the non-null values of a long column; null positions hold zero.
    long[] readLongs(int positionCount, @Nullable long[] valueIsValid)
    {
        int valueCount = valueCount(positionCount, valueIsValid);
        int header = readIntegersHeader(valueCount, Long.BYTES);
        long[] values = new long[positionCount];
        readLongs(header, values, 0, positionCount, valueCount, valueIsValid);
        return values;
    }

    /// Reads the `valueCount` non-null values of a long column, whose `header` [#readIntegersHeader] read, into
    /// `values[offset, offset + positionCount)`; null positions hold zero.
    void readLongs(int header, long[] values, int offset, int positionCount, int valueCount, @Nullable long[] valueIsValid)
    {
        // read the non-null values into the tail and spread them forward in place
        int source = offset + positionCount - valueCount;
        readIntegers(header, valueCount, Long.BYTES, values, source);
        if (valueIsValid != null) {
            expandNonNull(values, offset, positionCount, valueIsValid, source);
        }
    }

    int[] readInts(int positionCount, @Nullable long[] valueIsValid)
    {
        int valueCount = valueCount(positionCount, valueIsValid);
        int header = readIntegersHeader(valueCount, Integer.BYTES);
        int[] values = new int[positionCount];
        int source = positionCount - valueCount;
        readIntegers(header, valueCount, Integer.BYTES, values, source);
        if (valueIsValid != null) {
            expandNonNull(values, 0, positionCount, valueIsValid, source);
        }
        return values;
    }

    short[] readShorts(int positionCount, @Nullable long[] valueIsValid)
    {
        int valueCount = valueCount(positionCount, valueIsValid);
        int header = readIntegersHeader(valueCount, Short.BYTES);
        short[] values = new short[positionCount];
        int source = positionCount - valueCount;
        readIntegers(header, valueCount, Short.BYTES, values, source);
        if (valueIsValid != null) {
            expandNonNull(values, 0, positionCount, valueIsValid, source);
        }
        return values;
    }

    /// Returns the number of non-null positions.
    static int valueCount(int positionCount, @Nullable long[] valueIsValid)
    {
        if (valueIsValid == null) {
            return positionCount;
        }
        return countValid(valueIsValid, 0, positionCount);
    }

    /// Reads the entry count of every position and returns end offsets starting from zero.
    int[] readOffsets(int positionCount)
    {
        return readOffsets(positionCount, null);
    }

    /// Reads the entry counts of the non-null positions, or of every position when `valueIsValid` is null, and returns
    /// end offsets starting from zero, where null positions are empty.
    int[] readOffsets(int positionCount, @Nullable long[] valueIsValid)
    {
        int valueCount = valueCount(positionCount, valueIsValid);
        int header = readIntegersHeader(valueCount, Integer.BYTES);
        int[] offsets = new int[checkArraySize(positionCount + 1L)];
        // read the counts into the tail and spread them forward in place, so null positions take zero
        int source = positionCount + 1 - valueCount;
        readIntegers(header, valueCount, Integer.BYTES, offsets, source);
        if (valueIsValid != null) {
            expandNonNull(offsets, 1, positionCount, valueIsValid, source);
        }
        long offset = 0;
        for (int position = 1; position <= positionCount; position++) {
            int length = offsets[position];
            offset += length;
            if (length < 0 || offset > MAX_ARRAY_SIZE) {
                throw corrupt("invalid length " + length);
            }
            offsets[position] = (int) offset;
        }
        return offsets;
    }

    /// Reads the bytes of a text column whose offsets end at `length`.
    byte[] readText(int length)
    {
        int header = readNativeHeader(length, Byte.BYTES);
        byte[] bytes = new byte[length];
        readNative(header, bytes, 0, length, Byte.BYTES);
        return bytes;
    }

    /// Reads and checks the header of a run of `count` integers of `nativeBytes` each, and returns it: the bit width of
    /// the first mini-block of packed values, or below zero the header of native width values. Callers allocate the
    /// destination only after it, as the default encodings allocate only once the counts they read are checked, and
    /// then pass the header to [#readIntegers]. The header of each later mini-block is read with its values.
    int readIntegersHeader(int count, int nativeBytes)
    {
        byte encoding = input.readByte();
        if (encoding == VALUES_RAW) {
            // -2 - h is its own inverse: it maps the stored header -1 to -1, and a compressed length, which the LZ4 limit
            // keeps well below Integer.MAX_VALUE, to -2 or below, so a raw header never overflows or meets a bit width
            return -2 - readNativeHeader(count, nativeBytes);
        }
        if (encoding != VALUES_PACKED) {
            throw corrupt("unknown integer encoding " + encoding);
        }
        if (count == 0) {
            return 0;
        }
        int bitWidth = input.readByte() & 0xFF;
        if (bitWidth != MINI_BLOCK_RAW && bitWidth > maxPackedBitWidth(nativeBytes)) {
            throw corrupt("invalid bit width " + bitWidth);
        }
        return bitWidth;
    }

    /// Reads the run of `count` integers whose `header` [#readIntegersHeader] read into `values[offset, offset + count)`,
    /// a `long[]`, `int[]` or `short[]` matching `nativeBytes`.
    void readIntegers(int header, int count, int nativeBytes, Object values, int offset)
    {
        if (header < 0) {
            // a raw run; recover its native header, as in readIntegersHeader
            readNative(-2 - header, values, offset, count, nativeBytes);
            return;
        }
        for (int start = 0; start < count; start += MINI_BLOCK_SIZE) {
            int length = min(MINI_BLOCK_SIZE, count - start);
            int bitWidth = start == 0 ? header : input.readByte() & 0xFF;
            if (bitWidth == MINI_BLOCK_RAW) {
                readNative(readNativeHeader(length, nativeBytes), values, offset + start, length, nativeBytes);
                continue;
            }
            if (bitWidth > maxPackedBitWidth(nativeBytes)) {
                throw corrupt("invalid bit width " + bitWidth);
            }
            long base = input.readLong();
            if (values instanceof long[] longs) {
                readMiniBlock(bitWidth, base, length, longs, offset + start);
                continue;
            }
            if (miniBlock == null || miniBlock.length < length) {
                miniBlock = new long[length];
            }
            readMiniBlock(bitWidth, base, length, miniBlock, 0);
            switch (values) {
                case int[] ints -> {
                    for (int index = 0; index < length; index++) {
                        ints[offset + start + index] = (int) miniBlock[index];
                    }
                }
                case short[] shorts -> {
                    for (int index = 0; index < length; index++) {
                        shorts[offset + start + index] = (short) miniBlock[index];
                    }
                }
                default -> throw new IllegalArgumentException("Unsupported integer array: " + values.getClass().getName());
            }
        }
    }

    private void readMiniBlock(int bitWidth, long base, int length, long[] values, int offset)
    {
        if (bitWidth == 0) {
            Arrays.fill(values, offset, offset + length, base);
            return;
        }
        int wordCount = packedWordCount(length, bitWidth);
        if (packedWords == null || packedWords.length < wordCount) {
            packedWords = new long[packedWordCount(MINI_BLOCK_SIZE, bitWidth)];
        }
        input.readLongs(packedWords, 0, wordCount);
        unpack(packedWords, length, base, bitWidth, values, offset);
    }

    /// Reads and checks the header of `count` values of `nativeBytes` each at native width, and returns it: stored, or
    /// the length of their LZ4 compressed bytes, bounded by the values. Callers allocate the destination only after it,
    /// and then pass the header to [#readNative].
    int readNativeHeader(int count, int nativeBytes)
    {
        byte encoding = input.readByte();
        if (encoding == NATIVE_STORED) {
            return NATIVE_STORED_HEADER;
        }
        if (encoding != NATIVE_LZ4) {
            throw corrupt("unknown native encoding " + encoding);
        }
        long byteLength = (long) count * nativeBytes;
        if (byteLength > LZ4_MAX_INPUT_BYTES) {
            throw corrupt("compressed values of %s bytes exceed the LZ4 limit".formatted(byteLength));
        }
        int compressedLength = input.readInt();
        // LZ4 output is never longer than this, which also bounds the compressed bytes by the values allocated next
        if (compressedLength < 0 || compressedLength > byteLength + byteLength / 255 + 16) {
            throw corrupt("invalid compressed length " + compressedLength);
        }
        return compressedLength;
    }

    /// Reads the `count` values at native width whose `header` [#readNativeHeader] read into
    /// `values[offset, offset + count)`, a primitive array matching `nativeBytes`.
    void readNative(int header, Object values, int offset, int count, int nativeBytes)
    {
        if (header == NATIVE_STORED_HEADER) {
            switch (values) {
                case long[] longs -> input.readLongs(longs, offset, count);
                case int[] ints -> input.readInts(ints, offset, count);
                case short[] shorts -> input.readShorts(shorts, offset, count);
                case byte[] bytes -> input.readBytes(bytes, offset, count);
                default -> throw new IllegalArgumentException("Unsupported native array: " + values.getClass().getName());
            }
            return;
        }
        byte[] compressed = new byte[header];
        input.readBytes(compressed);

        // the header checked the length against the LZ4 limit
        int length = count * nativeBytes;
        MemorySegment output = arraySegment(values, offset, nativeBytes, length);
        int decompressedLength;
        if (DECOMPRESSES_INTO_ANY_ARRAY || values instanceof byte[]) {
            decompressedLength = DECOMPRESSOR.decompress(MemorySegment.ofArray(compressed), output);
        }
        else {
            byte[] decompressed = new byte[length];
            decompressedLength = DECOMPRESSOR.decompress(MemorySegment.ofArray(compressed), MemorySegment.ofArray(decompressed));
            output.copyFrom(MemorySegment.ofArray(decompressed));
        }
        if (decompressedLength != length) {
            throw corrupt("decompressed length %s does not match %s".formatted(decompressedLength, length));
        }
    }
}
