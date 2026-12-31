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
package io.trino.spi.block;

import jdk.incubator.vector.ByteVector;
import jdk.incubator.vector.VectorSpecies;

import static java.lang.Math.ceilDiv;

/// Copies variable width values as whole chunks of 16 bytes, which is a vector register on every supported
/// processor. The same number of chunks is copied from the start of every value, whatever its length, so that the
/// loop over the values has neither a branch on the length nor a call. A chunk that is longer than its value writes
/// over the start of the next value, which the copy of that value then replaces.
///
/// This class needs the Vector API, which blocks and their builders otherwise work without, so a caller must check
/// that the module is there before it touches this class.
final class ChunkedValueCopy
{
    private static final VectorSpecies<Byte> CHUNK_SPECIES = ByteVector.SPECIES_128;
    private static final int CHUNK_SIZE = 16;
    // Four chunks: the longest copy that may leave longer values to be copied by themselves, and the step that the
    // longer copies are rounded up to
    private static final int MAX_COPIED_BYTES = 4 * CHUNK_SIZE;
    // the longest copy, which is used only when no value is longer than it
    private static final int MAX_COPIED_LONG_BYTES = 16 * CHUNK_SIZE;

    // where the JVM would emulate 128-bit vectors, copying in chunks is slower than copying the bytes of the values
    static final boolean SUPPORTED = ByteVector.SPECIES_PREFERRED.vectorBitSize() >= CHUNK_SPECIES.vectorBitSize();

    private ChunkedValueCopy() {}

    /// Returns the number of bytes to copy in chunks for every one of `length` values, or 0 when the values are
    /// too long, or their lengths too far apart, for chunks to be faster than copying ranges of values.
    static int chunkedCopyLength(int length, long totalSize, int maxLength)
    {
        // chunks that cover the longest value
        long coveredLength = maxLength;
        if (maxLength > MAX_COPIED_BYTES) {
            if (maxLength <= MAX_COPIED_LONG_BYTES) {
                // Long values of similar lengths: chunks that cover the longest value, when that is at most twice the
                // bytes of the values. A copy of a fixed size has no branch on the length of a value and no call.
                int chunkedCopyLength = ceilDiv(maxLength, MAX_COPIED_BYTES) * MAX_COPIED_BYTES;
                if ((long) chunkedCopyLength * length <= 2 * totalSize) {
                    return chunkedCopyLength;
                }
            }
            // A few long values among short ones: chunks that cover twice the average length, which is most values of
            // a column. The longer values are copied by themselves afterwards.
            coveredLength = 2 * totalSize / length;
            if (coveredLength > MAX_COPIED_BYTES) {
                return 0;
            }
        }
        int chunkedCopyLength = CHUNK_SIZE;
        while (chunkedCopyLength < coveredLength) {
            chunkedCopyLength *= 2;
        }
        return chunkedCopyLength;
    }

    /// Copies the values at the given increasing positions of a block to `target`, `chunkedCopyLength` bytes from
    /// the start of every value at once. The copy of the value at `positions[offset + i]` starts at
    /// `targetOffsets[targetOffsetsBase + i]`, and `maxLength` is the length of the longest value.
    static void copy(
            byte[] source,
            int sourceBase,
            int[] sourceOffsets,
            int sourceOffsetsBase,
            int[] positions,
            int offset,
            int length,
            byte[] target,
            int[] targetOffsets,
            int targetOffsetsBase,
            int chunkedCopyLength,
            int maxLength)
    {
        // A chunk is read and written whole, so a value is copied in chunks only when they fit in both arrays from its
        // start. The positions are increasing, so no value and no copy starts before the one of the position before:
        // the values whose chunks fit come before all the others, and how many they are is found once.
        int sourceLimit = source.length - chunkedCopyLength - sourceBase;
        int targetLimit = target.length - chunkedCopyLength;
        int chunkedCount = length;
        while (chunkedCount > 0 && (sourceOffsets[sourceOffsetsBase + positions[offset + chunkedCount - 1]] > sourceLimit || targetOffsets[targetOffsetsBase + chunkedCount - 1] > targetLimit)) {
            chunkedCount--;
        }
        // Each number of chunks has its own loop method, so that each is compiled after it has run: the JIT compiler
        // leaves the calls of a loop out of line when the loop has not run by the time its method is compiled.
        switch (chunkedCopyLength) {
            case CHUNK_SIZE -> copyOneChunk(source, sourceBase, sourceOffsets, sourceOffsetsBase, positions, offset, chunkedCount, target, targetOffsets, targetOffsetsBase);
            case 2 * CHUNK_SIZE -> copyTwoChunks(source, sourceBase, sourceOffsets, sourceOffsetsBase, positions, offset, chunkedCount, target, targetOffsets, targetOffsetsBase);
            case 4 * CHUNK_SIZE -> copyFourChunks(source, sourceBase, sourceOffsets, sourceOffsetsBase, positions, offset, chunkedCount, target, targetOffsets, targetOffsetsBase);
            case 8 * CHUNK_SIZE -> copyEightChunks(source, sourceBase, sourceOffsets, sourceOffsetsBase, positions, offset, chunkedCount, target, targetOffsets, targetOffsetsBase);
            case 12 * CHUNK_SIZE -> copyTwelveChunks(source, sourceBase, sourceOffsets, sourceOffsetsBase, positions, offset, chunkedCount, target, targetOffsets, targetOffsetsBase);
            case 16 * CHUNK_SIZE -> copySixteenChunks(source, sourceBase, sourceOffsets, sourceOffsetsBase, positions, offset, chunkedCount, target, targetOffsets, targetOffsetsBase);
            default -> throw new IllegalArgumentException("Unexpected length of a chunked copy: " + chunkedCopyLength);
        }

        if (maxLength > chunkedCopyLength) {
            // Copy the values that are longer than their chunks, which can be anywhere. The lengths are read from the
            // target offsets, which are next to each other, in a scan that only looks for the next long value: the
            // `arraycopy` call stays out of this scan, since a call inside it would make the loop keep its state on
            // the stack.
            int i = 0;
            while (true) {
                while (i < chunkedCount && targetOffsets[targetOffsetsBase + i + 1] - targetOffsets[targetOffsetsBase + i] <= chunkedCopyLength) {
                    i++;
                }
                if (i == chunkedCount) {
                    break;
                }
                int targetStart = targetOffsets[targetOffsetsBase + i];
                System.arraycopy(source, sourceBase + sourceOffsets[sourceOffsetsBase + positions[offset + i]], target, targetStart, targetOffsets[targetOffsetsBase + i + 1] - targetStart);
                i++;
            }
        }
        // copy the values whose chunks would run past the end of either array
        for (int i = chunkedCount; i < length; i++) {
            int position = positions[offset + i];
            int sourceStart = sourceOffsets[sourceOffsetsBase + position];
            System.arraycopy(source, sourceBase + sourceStart, target, targetOffsets[targetOffsetsBase + i], sourceOffsets[sourceOffsetsBase + position + 1] - sourceStart);
        }
    }

    /// Copies one chunk from the start of every value.
    ///
    /// The chunks of a value are written out in every one of these methods: a loop over them inside the loop over
    /// the values keeps the JIT compiler from treating the latter as an innermost loop, which makes it several times
    /// slower.
    private static void copyOneChunk(
            byte[] source,
            int sourceBase,
            int[] sourceOffsets,
            int sourceOffsetsBase,
            int[] positions,
            int offset,
            int length,
            byte[] target,
            int[] targetOffsets,
            int targetOffsetsBase)
    {
        for (int i = 0; i < length; i++) {
            int sourceIndex = sourceBase + sourceOffsets[sourceOffsetsBase + positions[offset + i]];
            int targetIndex = targetOffsets[targetOffsetsBase + i];
            copyChunk(source, sourceIndex, target, targetIndex);
        }
    }

    /// Like [#copyOneChunk], for two chunks
    private static void copyTwoChunks(
            byte[] source,
            int sourceBase,
            int[] sourceOffsets,
            int sourceOffsetsBase,
            int[] positions,
            int offset,
            int length,
            byte[] target,
            int[] targetOffsets,
            int targetOffsetsBase)
    {
        for (int i = 0; i < length; i++) {
            int sourceIndex = sourceBase + sourceOffsets[sourceOffsetsBase + positions[offset + i]];
            int targetIndex = targetOffsets[targetOffsetsBase + i];
            copyChunk(source, sourceIndex, target, targetIndex);
            copyChunk(source, sourceIndex + CHUNK_SIZE, target, targetIndex + CHUNK_SIZE);
        }
    }

    /// Like [#copyOneChunk], for four chunks
    private static void copyFourChunks(
            byte[] source,
            int sourceBase,
            int[] sourceOffsets,
            int sourceOffsetsBase,
            int[] positions,
            int offset,
            int length,
            byte[] target,
            int[] targetOffsets,
            int targetOffsetsBase)
    {
        for (int i = 0; i < length; i++) {
            int sourceIndex = sourceBase + sourceOffsets[sourceOffsetsBase + positions[offset + i]];
            int targetIndex = targetOffsets[targetOffsetsBase + i];
            copy64Bytes(source, sourceIndex, target, targetIndex);
        }
    }

    /// Like [#copyOneChunk], for 8 chunks, which cover every value that is copied
    private static void copyEightChunks(
            byte[] source,
            int sourceBase,
            int[] sourceOffsets,
            int sourceOffsetsBase,
            int[] positions,
            int offset,
            int length,
            byte[] target,
            int[] targetOffsets,
            int targetOffsetsBase)
    {
        for (int i = 0; i < length; i++) {
            int sourceIndex = sourceBase + sourceOffsets[sourceOffsetsBase + positions[offset + i]];
            int targetIndex = targetOffsets[targetOffsetsBase + i];
            copy64Bytes(source, sourceIndex, target, targetIndex);
            copy64Bytes(source, sourceIndex + 4 * CHUNK_SIZE, target, targetIndex + 4 * CHUNK_SIZE);
        }
    }

    /// Like [#copyOneChunk], for 12 chunks, which cover every value that is copied
    private static void copyTwelveChunks(
            byte[] source,
            int sourceBase,
            int[] sourceOffsets,
            int sourceOffsetsBase,
            int[] positions,
            int offset,
            int length,
            byte[] target,
            int[] targetOffsets,
            int targetOffsetsBase)
    {
        for (int i = 0; i < length; i++) {
            int sourceIndex = sourceBase + sourceOffsets[sourceOffsetsBase + positions[offset + i]];
            int targetIndex = targetOffsets[targetOffsetsBase + i];
            copy64Bytes(source, sourceIndex, target, targetIndex);
            copy64Bytes(source, sourceIndex + 4 * CHUNK_SIZE, target, targetIndex + 4 * CHUNK_SIZE);
            copy64Bytes(source, sourceIndex + 8 * CHUNK_SIZE, target, targetIndex + 8 * CHUNK_SIZE);
        }
    }

    /// Like [#copyOneChunk], for 16 chunks, which cover every value that is copied
    private static void copySixteenChunks(
            byte[] source,
            int sourceBase,
            int[] sourceOffsets,
            int sourceOffsetsBase,
            int[] positions,
            int offset,
            int length,
            byte[] target,
            int[] targetOffsets,
            int targetOffsetsBase)
    {
        for (int i = 0; i < length; i++) {
            int sourceIndex = sourceBase + sourceOffsets[sourceOffsetsBase + positions[offset + i]];
            int targetIndex = targetOffsets[targetOffsetsBase + i];
            copy64Bytes(source, sourceIndex, target, targetIndex);
            copy64Bytes(source, sourceIndex + 4 * CHUNK_SIZE, target, targetIndex + 4 * CHUNK_SIZE);
            copy64Bytes(source, sourceIndex + 8 * CHUNK_SIZE, target, targetIndex + 8 * CHUNK_SIZE);
            copy64Bytes(source, sourceIndex + 12 * CHUNK_SIZE, target, targetIndex + 12 * CHUNK_SIZE);
        }
    }

    private static void copyChunk(byte[] source, int sourceIndex, byte[] target, int targetIndex)
    {
        ByteVector.fromArray(CHUNK_SPECIES, source, sourceIndex).intoArray(target, targetIndex);
    }

    private static void copy64Bytes(byte[] source, int sourceIndex, byte[] target, int targetIndex)
    {
        copyChunk(source, sourceIndex, target, targetIndex);
        copyChunk(source, sourceIndex + CHUNK_SIZE, target, targetIndex + CHUNK_SIZE);
        copyChunk(source, sourceIndex + 2 * CHUNK_SIZE, target, targetIndex + 2 * CHUNK_SIZE);
        copyChunk(source, sourceIndex + 3 * CHUNK_SIZE, target, targetIndex + 3 * CHUNK_SIZE);
    }
}
