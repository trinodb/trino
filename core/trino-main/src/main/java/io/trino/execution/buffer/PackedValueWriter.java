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

import io.airlift.compress.v3.lz4.Lz4Compressor;
import io.airlift.compress.v3.lz4.Lz4NativeCompressor;
import io.airlift.slice.Slice;
import io.airlift.slice.SliceOutput;
import io.trino.spi.block.Bitmap;
import io.trino.spi.block.BlockEncodingSerde;
import jakarta.annotation.Nullable;

import java.lang.foreign.MemorySegment;
import java.util.Arrays;

import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.trino.execution.buffer.PackedBlockFormat.LZ4_MAX_INPUT_BYTES;
import static io.trino.execution.buffer.PackedBlockFormat.MINI_BLOCK_RAW;
import static io.trino.execution.buffer.PackedBlockFormat.MINI_BLOCK_SIZE;
import static io.trino.execution.buffer.PackedBlockFormat.NATIVE_LZ4;
import static io.trino.execution.buffer.PackedBlockFormat.NATIVE_STORED;
import static io.trino.execution.buffer.PackedBlockFormat.VALIDITY_ALL_VALID;
import static io.trino.execution.buffer.PackedBlockFormat.VALIDITY_BITMAP;
import static io.trino.execution.buffer.PackedBlockFormat.VALUES_PACKED;
import static io.trino.execution.buffer.PackedBlockFormat.VALUES_RAW;
import static io.trino.execution.buffer.PackedBlockFormat.arraySegment;
import static io.trino.execution.buffer.PackedBlockFormat.countValid;
import static io.trino.execution.buffer.PackedBlockFormat.gatherNonNull;
import static io.trino.execution.buffer.PackedBlockFormat.maxPackedBitWidth;
import static io.trino.execution.buffer.PackedBlockFormat.miniBlockBitWidth;
import static io.trino.execution.buffer.PackedBlockFormat.pack;
import static java.lang.Math.max;
import static java.lang.Math.min;

/// Writes the values of packed block encodings, with the scratch buffers and compression state of one serializer.
///
/// LZ4 is tried only on native width values of at least 1 KiB, and only if a 4 KiB sample compresses below 0.8 of its
/// size; the result is kept only below 0.9. Each failure skips the next 8, then 16, then 64 attempts of the same
/// compression slot, and a success resets the backoff. [PackedBlockEncodingSerde] gives each column its own slots, so
/// an incompressible column does not stop a compressible one from compressing.
///
/// When it compresses, the writer tells a [HandledBytesOutput] which bytes it handled: everything it writes, apart from
/// native width values too short to sample or too long for LZ4. The page compressor then skips the 64 KiB blocks of the
/// page made almost entirely of them, and compresses the rest, such as the values of default encodings.
final class PackedValueWriter
{
    private static final int INSTANCE_SIZE = instanceSize(PackedValueWriter.class);

    private static final int LZ4_MIN_BYTES = 1024;
    private static final int LZ4_SAMPLE_BYTES = 4 * 1024;
    private static final double LZ4_MAX_SAMPLE_RATIO = 0.8;
    private static final double LZ4_MAX_RATIO = 0.9;
    private static final int[] LZ4_BACKOFF_ATTEMPTS = {8, 16, 64};

    // scratch that grows past this in total between top-level blocks is released; pages are split at 2 MB of
    // estimated size, so a regular page never releases it
    static final int MAX_RETAINED_SCRATCH_BYTES = 4 * 1024 * 1024;

    // values of the mini-block being written, widened to longs
    private final long[] miniBlock = new long[MINI_BLOCK_SIZE];
    private final long[] packedWords = new long[MINI_BLOCK_SIZE];
    private final long[] minimum = new long[1];
    // non-null values and derived columns, such as lengths, of the block being written
    private long[] longScratch = new long[0];
    private int[] intScratch = new int[0];
    private short[] shortScratch = new short[0];

    @Nullable
    private final Lz4Compressor compressor;
    // the native compressor reads long and int arrays in place; the Java one reads only byte arrays
    private final boolean compressesAnyArray;
    private final byte[] sampleScratch;
    private byte[] compressionScratch = new byte[0];
    private byte[] copyScratch = new byte[0];
    private int maxCompressionInputLength;
    private int[] attemptsToSkip = new int[0];
    private int[] backoffLevel = new int[0];
    private int compressionSlot;

    // bytes the values take at native width and uncompressed beyond the bytes written
    private long savedBytes;

    PackedValueWriter(boolean compress)
    {
        if (compress) {
            compressor = Lz4Compressor.create();
            compressesAnyArray = compressor instanceof Lz4NativeCompressor;
            sampleScratch = new byte[compressor.maxCompressedLength(LZ4_SAMPLE_BYTES)];
        }
        else {
            compressor = null;
            compressesAnyArray = false;
            sampleScratch = new byte[0];
        }
    }

    /// Returns the writer of the serde. A serde other than [PackedBlockEncodingSerde], as when an encoding is called
    /// directly, gets a fresh writer that never compresses.
    static PackedValueWriter forSerde(BlockEncodingSerde blockEncodingSerde)
    {
        if (blockEncodingSerde instanceof PackedBlockEncodingSerde packedBlockEncodingSerde) {
            return packedBlockEncodingSerde.valueWriter();
        }
        return new PackedValueWriter(false);
    }

    void setCompressionSlot(int compressionSlot)
    {
        this.compressionSlot = compressionSlot;
    }

    int compressionSlot()
    {
        return compressionSlot;
    }

    long savedBytes()
    {
        return savedBytes;
    }

    void resetSavedBytes()
    {
        savedBytes = 0;
    }

    /// Counts `bytes` of native width values that the encoding does not write, as the high words of decimals that fit in
    /// 64 bits.
    void addSavedBytes(long bytes)
    {
        savedBytes += bytes;
    }

    /// Writes the validity of `[offset, offset + positionCount)` re-based to bit zero, and returns the number of
    /// non-null positions.
    int writeValidity(SliceOutput output, @Nullable long[] valueIsValid, int offset, int positionCount)
    {
        if (valueIsValid == null) {
            output.writeByte(VALIDITY_ALL_VALID);
            return positionCount;
        }
        int nonNullCount = countValid(valueIsValid, offset, positionCount);
        if (nonNullCount == positionCount) {
            output.writeByte(VALIDITY_ALL_VALID);
            return positionCount;
        }
        beginHandled(output);
        output.writeByte(VALIDITY_BITMAP);
        for (int position = 0; position < positionCount; position += Long.SIZE) {
            output.writeLong(Bitmap.getBits(valueIsValid, offset, position, min(Long.SIZE, positionCount - position)));
        }
        endHandled(output);
        return nonNullCount;
    }

    /// Writes the validity and the non-null values of a long column.
    void writeLongColumn(SliceOutput output, long[] values, int offset, int positionCount, @Nullable long[] valueIsValid, boolean compress)
    {
        int nonNullCount = writeValidity(output, valueIsValid, offset, positionCount);
        if (nonNullCount == positionCount) {
            writeIntegers(output, values, offset, positionCount, Long.BYTES, compress);
            return;
        }
        long[] nonNullValues = longScratch(positionCount);
        gatherNonNull(values, offset, positionCount, valueIsValid, nonNullValues);
        writeIntegers(output, nonNullValues, 0, nonNullCount, Long.BYTES, compress);
    }

    /// Writes the validity and the non-null values of an int column.
    void writeIntColumn(SliceOutput output, int[] values, int offset, int positionCount, @Nullable long[] valueIsValid, boolean compress)
    {
        int nonNullCount = writeValidity(output, valueIsValid, offset, positionCount);
        if (nonNullCount == positionCount) {
            writeIntegers(output, values, offset, positionCount, Integer.BYTES, compress);
            return;
        }
        int[] nonNullValues = intScratch(positionCount);
        gatherNonNull(values, offset, positionCount, valueIsValid, nonNullValues);
        writeIntegers(output, nonNullValues, 0, nonNullCount, Integer.BYTES, compress);
    }

    /// Writes the validity and the non-null values of a short column.
    void writeShortColumn(SliceOutput output, short[] values, int offset, int positionCount, @Nullable long[] valueIsValid)
    {
        int nonNullCount = writeValidity(output, valueIsValid, offset, positionCount);
        if (nonNullCount == positionCount) {
            writeIntegers(output, values, offset, positionCount, Short.BYTES, false);
            return;
        }
        if (shortScratch.length < positionCount) {
            shortScratch = new short[positionCount];
        }
        gatherNonNull(values, offset, positionCount, valueIsValid, shortScratch);
        writeIntegers(output, shortScratch, 0, nonNullCount, Short.BYTES, false);
    }

    /// Writes the validity of a variable width column, the packed lengths of its non-null positions, and their bytes.
    void writeText(SliceOutput output, @Nullable long[] valueIsValid, int arrayBase, int[] offsets, Slice data, int positionCount)
    {
        int nonNullCount = writeValidity(output, valueIsValid, arrayBase, positionCount);
        if (nonNullCount == positionCount) {
            writeLengths(output, offsets, arrayBase, positionCount);
        }
        else {
            int[] lengths = intScratch(nonNullCount);
            int nullBytes = 0;
            int filled = 0;
            for (int position = 0; position < positionCount; position++) {
                int length = offsets[arrayBase + position + 1] - offsets[arrayBase + position];
                if (Bitmap.isSet(valueIsValid, arrayBase, position)) {
                    lengths[filled] = length;
                    filled++;
                }
                else {
                    nullBytes += length;
                }
            }
            writeIntegers(output, lengths, 0, nonNullCount, Integer.BYTES, false);
            // the lengths stand in for the offsets of the non-null positions, which have one more entry
            savedBytes += Integer.BYTES;
            if (nullBytes > 0) {
                writeNonNullBytes(output, valueIsValid, arrayBase, offsets, data, positionCount, nullBytes);
                return;
            }
        }
        int start = offsets[arrayBase];
        // airlift slices are always backed by a heap byte array
        writeNative(output, data.byteArray(), data.byteArrayOffset() + start, offsets[arrayBase + positionCount] - start, Byte.BYTES, true);
    }

    /// Writes the bytes of the non-null positions only, for the rare column whose null positions own bytes.
    private void writeNonNullBytes(SliceOutput output, long[] valueIsValid, int arrayBase, int[] offsets, Slice data, int positionCount, int nullBytes)
    {
        byte[] bytes = new byte[offsets[arrayBase + positionCount] - offsets[arrayBase] - nullBytes];
        int filled = 0;
        for (int position = 0; position < positionCount; position++) {
            if (Bitmap.isSet(valueIsValid, arrayBase, position)) {
                int start = offsets[arrayBase + position];
                int length = offsets[arrayBase + position + 1] - start;
                data.getBytes(start, bytes, filled, length);
                filled += length;
            }
        }
        writeNative(output, bytes, 0, bytes.length, Byte.BYTES, true);
        // the default encoding writes the bytes of null positions too
        savedBytes += nullBytes;
    }

    /// Writes the entry count of every position, null or not, so each null position takes the packed width of a length.
    void writeLengths(SliceOutput output, int[] offsets, int offsetBase, int positionCount)
    {
        int[] lengths = intScratch(positionCount);
        for (int position = 0; position < positionCount; position++) {
            lengths[position] = offsets[offsetBase + position + 1] - offsets[offsetBase + position];
        }
        writeIntegers(output, lengths, 0, positionCount, Integer.BYTES, false);
        // the lengths stand in for the offsets, which have one more entry
        savedBytes += Integer.BYTES;
    }

    /// Returns scratch of at least `length` longs, valid until the next value is written.
    long[] longScratch(int length)
    {
        if (longScratch.length < length) {
            longScratch = new long[length];
        }
        return longScratch;
    }

    /// Returns scratch of at least `length` ints, valid until the next value is written.
    int[] intScratch(int length)
    {
        if (intScratch.length < length) {
            intScratch = new int[length];
        }
        return intScratch;
    }

    /// Writes a run of integers held in a `long[]`, `int[]` or `short[]` matching `nativeBytes`. The first mini-block
    /// decides the encoding: if it packs, every mini-block is packed or sent raw on its own, and otherwise the whole run
    /// is sent at its native width. Values at native width are compressed when `compress` is set.
    void writeIntegers(SliceOutput output, Object values, int offset, int count, int nativeBytes, boolean compress)
    {
        int maxBitWidth = maxPackedBitWidth(nativeBytes);
        int length = min(MINI_BLOCK_SIZE, count);
        long[] widened = widen(values, offset, length);
        int widenedOffset = widenedOffset(values, offset);
        int bitWidth = 0;
        if (count > 0) {
            bitWidth = miniBlockBitWidth(widened, widenedOffset, length, maxBitWidth, minimum);
        }
        if (bitWidth == MINI_BLOCK_RAW) {
            output.writeByte(VALUES_RAW);
            writeNative(output, values, offset, count, nativeBytes, compress);
            return;
        }
        output.writeByte(VALUES_PACKED);
        // native width bytes of the packed mini-blocks beyond their bit width, minimum and words; a short run can pack
        // to more than its native width, which is not counted
        long packedSavedBytes = 0;
        for (int start = 0; start < count; start += MINI_BLOCK_SIZE) {
            if (start > 0) {
                length = min(MINI_BLOCK_SIZE, count - start);
                widened = widen(values, offset + start, length);
                widenedOffset = widenedOffset(values, offset + start);
                bitWidth = miniBlockBitWidth(widened, widenedOffset, length, maxBitWidth, minimum);
            }
            if (bitWidth == MINI_BLOCK_RAW) {
                output.writeByte(bitWidth);
                writeNative(output, values, offset + start, length, nativeBytes, compress);
                continue;
            }
            beginHandled(output);
            output.writeByte(bitWidth);
            output.writeLong(minimum[0]);
            int wordCount = 0;
            if (bitWidth > 0) {
                wordCount = pack(widened, widenedOffset, length, minimum[0], bitWidth, packedWords);
                output.writeLongs(packedWords, 0, wordCount);
            }
            endHandled(output);
            packedSavedBytes += (long) length * nativeBytes - Byte.BYTES - Long.BYTES - (long) wordCount * Long.BYTES;
        }
        savedBytes += max(packedSavedBytes, 0);
    }

    /// Returns `values` itself if it holds longs, and otherwise [#miniBlock] holding `values[offset, offset + length)`.
    private long[] widen(Object values, int offset, int length)
    {
        switch (values) {
            case long[] longs -> {
                return longs;
            }
            case int[] ints -> {
                for (int index = 0; index < length; index++) {
                    miniBlock[index] = ints[offset + index];
                }
            }
            case short[] shorts -> {
                for (int index = 0; index < length; index++) {
                    miniBlock[index] = shorts[offset + index];
                }
            }
            default -> throw new IllegalArgumentException("Unsupported integer array: " + values.getClass().getName());
        }
        return miniBlock;
    }

    private static int widenedOffset(Object values, int offset)
    {
        if (values instanceof long[]) {
            return offset;
        }
        return 0;
    }

    /// Writes `count` values of `values`, a primitive array matching `nativeBytes`, at their native width: LZ4
    /// compressed when `compress` is set and the policy accepts them, and otherwise stored. Values to compress that are
    /// too short to sample, or too long for LZ4, are left to the page compressor.
    void writeNative(SliceOutput output, Object values, int offset, int count, int nativeBytes, boolean compress)
    {
        long byteLength = (long) count * nativeBytes;
        boolean handled = !compress || (byteLength >= LZ4_MIN_BYTES && byteLength <= LZ4_MAX_INPUT_BYTES);
        if (handled) {
            beginHandled(output);
        }
        if (compress && compressor != null && byteLength >= LZ4_MIN_BYTES && byteLength <= LZ4_MAX_INPUT_BYTES) {
            int compressedLength = tryCompress(values, offset, nativeBytes, (int) byteLength);
            if (compressedLength >= 0) {
                output.writeByte(NATIVE_LZ4);
                output.writeInt(compressedLength);
                output.writeBytes(compressionScratch, 0, compressedLength);
                // kept compressed values are below 0.9 of at least 1 KiB, so this is positive
                savedBytes += byteLength - Integer.BYTES - compressedLength;
                endHandled(output);
                return;
            }
        }
        output.writeByte(NATIVE_STORED);
        switch (values) {
            case long[] longs -> output.writeLongs(longs, offset, count);
            case int[] ints -> output.writeInts(ints, offset, count);
            case short[] shorts -> output.writeShorts(shorts, offset, count);
            case byte[] bytes -> output.writeBytes(bytes, offset, count);
            default -> throw new IllegalArgumentException("Unsupported native array: " + values.getClass().getName());
        }
        if (handled) {
            endHandled(output);
        }
    }

    // the page compressor needs to know only when the writer compresses; under ZSTD it compresses every byte
    private void beginHandled(SliceOutput output)
    {
        if (compressor != null && output instanceof HandledBytesOutput handledBytesOutput) {
            handledBytesOutput.beginHandledBytes();
        }
    }

    private void endHandled(SliceOutput output)
    {
        if (compressor != null && output instanceof HandledBytesOutput handledBytesOutput) {
            handledBytesOutput.endHandledBytes();
        }
    }

    /// Compresses the values into [#compressionScratch] and returns the compressed length, or -1 if the policy skips or
    /// rejects them.
    private int tryCompress(Object values, int offset, int nativeBytes, int byteLength)
    {
        if (consumeCompressionSkip()) {
            return -1;
        }
        MemorySegment input = inputSegment(values, offset, nativeBytes, byteLength);
        // probe a sample first, so incompressible values such as hashes and UUIDs cost little CPU and no buffer
        boolean compressible = true;
        if (byteLength > LZ4_SAMPLE_BYTES) {
            int sampleCompressedLength = compressor.compress(input.asSlice(0, LZ4_SAMPLE_BYTES), MemorySegment.ofArray(sampleScratch));
            compressible = sampleCompressedLength < LZ4_SAMPLE_BYTES * LZ4_MAX_SAMPLE_RATIO;
        }
        int compressedLength = 0;
        if (compressible) {
            int maxCompressedLength = compressor.maxCompressedLength(byteLength);
            if (compressionScratch.length < maxCompressedLength) {
                compressionScratch = new byte[maxCompressedLength];
            }
            maxCompressionInputLength = max(maxCompressionInputLength, byteLength);
            compressedLength = compressor.compress(input, MemorySegment.ofArray(compressionScratch));
            compressible = compressedLength < byteLength * LZ4_MAX_RATIO;
        }
        recordCompressionResult(compressible);
        if (!compressible) {
            return -1;
        }
        return compressedLength;
    }

    private MemorySegment inputSegment(Object values, int offset, int nativeBytes, int byteLength)
    {
        MemorySegment input = arraySegment(values, offset, nativeBytes, byteLength);
        if (compressesAnyArray || values instanceof byte[]) {
            return input;
        }
        if (copyScratch.length < byteLength) {
            copyScratch = new byte[byteLength];
        }
        MemorySegment copy = MemorySegment.ofArray(copyScratch).asSlice(0, byteLength);
        copy.copyFrom(input);
        return copy;
    }

    private boolean consumeCompressionSkip()
    {
        if (compressionSlot >= attemptsToSkip.length) {
            int length = max(compressionSlot + 1, attemptsToSkip.length * 2);
            attemptsToSkip = Arrays.copyOf(attemptsToSkip, length);
            backoffLevel = Arrays.copyOf(backoffLevel, length);
        }
        if (attemptsToSkip[compressionSlot] > 0) {
            attemptsToSkip[compressionSlot]--;
            return true;
        }
        return false;
    }

    private void recordCompressionResult(boolean compressible)
    {
        if (compressible) {
            backoffLevel[compressionSlot] = 0;
            return;
        }
        int level = backoffLevel[compressionSlot];
        attemptsToSkip[compressionSlot] = LZ4_BACKOFF_ATTEMPTS[level];
        backoffLevel[compressionSlot] = min(level + 1, LZ4_BACKOFF_ATTEMPTS.length - 1);
    }

    /// A compressing output that learns which bytes the writer handled: it already compressed them, or chose not to.
    /// Ranges do not nest.
    interface HandledBytesOutput
    {
        void beginHandledBytes();

        void endHandledBytes();
    }

    /// Releases the scratch buffers once together they grew past [#MAX_RETAINED_SCRATCH_BYTES].
    void releaseOversizedScratch()
    {
        long scratchBytes = sizeOf(longScratch) + sizeOf(intScratch) + sizeOf(shortScratch) + sizeOf(copyScratch) + sizeOf(compressionScratch);
        if (scratchBytes <= MAX_RETAINED_SCRATCH_BYTES) {
            return;
        }
        longScratch = new long[0];
        intScratch = new int[0];
        shortScratch = new short[0];
        copyScratch = new byte[0];
        compressionScratch = new byte[0];
        maxCompressionInputLength = 0;
    }

    long getRetainedSizeInBytes()
    {
        long size = INSTANCE_SIZE +
                sizeOf(miniBlock) +
                sizeOf(packedWords) +
                sizeOf(minimum) +
                sizeOf(longScratch) +
                sizeOf(intScratch) +
                sizeOf(shortScratch) +
                sizeOf(sampleScratch) +
                sizeOf(compressionScratch) +
                sizeOf(copyScratch) +
                sizeOf(attemptsToSkip) +
                sizeOf(backoffLevel);
        if (compressor != null) {
            size += instanceSize(compressor.getClass()) + compressor.getRetainedSizeInBytes(max(maxCompressionInputLength, LZ4_SAMPLE_BYTES));
        }
        return size;
    }
}
