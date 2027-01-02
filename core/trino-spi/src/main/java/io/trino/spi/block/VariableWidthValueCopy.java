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

/// Copies variable width values from the array of a block to another array, as ranges of adjacent values or as
/// chunks of a fixed size, whichever suits the positions and the lengths of the values.
final class VariableWidthValueCopy
{
    // Values are copied in chunks where the Vector API is there to do it. Blocks and their builders work without
    // that module, so the class that copies chunks is touched only when the module is present.
    static final boolean COPY_VALUES_IN_CHUNKS = ModuleLayer.boot().findModule("jdk.incubator.vector").isPresent() && ChunkedValueCopy.SUPPORTED;
    // increasing positions are copied as ranges when they leave out at most one position for every this many that
    // they include
    private static final int NEARLY_RANGE_POSITIONS_PER_GAP = 32;

    private VariableWidthValueCopy() {}

    /// Copies the values at `length` positions of a block to `target`, where `length` is at least 1. The copy of the
    /// value at `positions[offset + i]` starts at `targetOffsets[targetOffsetsBase + i]`, and `totalSize` is the size
    /// of the copied values. With `copyInChunks`, the positions must be increasing and `maxLength` the length of the
    /// longest value: the values are then copied as whole chunks where that suits their lengths, which is faster
    /// where the processor has 128-bit vectors. Without it, they are copied as ranges, in any order.
    static void copyValues(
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
            long totalSize,
            int maxLength,
            boolean copyInChunks)
    {
        if (totalSize == 0) {
            return;
        }
        int chunkedCopyLength = 0;
        if (copyInChunks && !isNearlyRange(positions, offset, length)) {
            chunkedCopyLength = ChunkedValueCopy.chunkedCopyLength(length, totalSize, maxLength);
        }
        if (chunkedCopyLength == 0) {
            copyRanges(source, sourceBase, sourceOffsets, sourceOffsetsBase, positions, offset, length, target, targetOffsets[targetOffsetsBase]);
            return;
        }
        ChunkedValueCopy.copy(source, sourceBase, sourceOffsets, sourceOffsetsBase, positions, offset, length, target, targetOffsets, targetOffsetsBase, chunkedCopyLength, maxLength);
    }

    /// Returns whether increasing positions are a range of the positions of a block with few gaps. The values of
    /// such positions are next to each other, and copying them as ranges takes few calls. For positions with more
    /// gaps, whether a position follows the one before is a branch that a processor cannot predict, and copying
    /// ranges is slower than copying a fixed number of chunks for every value.
    static boolean isNearlyRange(int[] positions, int offset, int length)
    {
        long gaps = (long) positions[offset + length - 1] - positions[offset] + 1 - length;
        return gaps * NEARLY_RANGE_POSITIONS_PER_GAP <= length;
    }

    /// Returns whether values at increasing positions are long, and follow each other often enough, for ranges to be
    /// the faster copy: a value takes more than four chunks, and the positions leave out less than a third of the
    /// positions from the first to the last. A range copies the values of adjacent positions with one call.
    /// `valueLength` is the length of the longest value, or a length that the longest value is known to reach.
    static boolean isRangeOfLongValues(int[] positions, int offset, int length, int valueLength)
    {
        return valueLength > ChunkedValueCopy.MAX_COPIED_BYTES && 3L * length > 2 * ((long) positions[offset + length - 1] - positions[offset] + 1);
    }

    /// Copies the values one after the other from `targetStart`, with a single call for each run of contiguous source
    /// bytes, even when empty or null values separate the positions.
    private static void copyRanges(byte[] source, int sourceBase, int[] sourceOffsets, int sourceOffsetsBase, int[] positions, int offset, int length, byte[] target, int targetStart)
    {
        // the values that are not copied yet
        int rangeStart = sourceOffsets[sourceOffsetsBase + positions[offset]];
        int rangeEnd = sourceOffsets[sourceOffsetsBase + positions[offset] + 1];
        for (int i = 1; i < length; i++) {
            int position = positions[offset + i];
            int sourceStart = sourceOffsets[sourceOffsetsBase + position];
            if (sourceStart != rangeEnd) {
                System.arraycopy(source, sourceBase + rangeStart, target, targetStart, rangeEnd - rangeStart);
                targetStart += rangeEnd - rangeStart;
                rangeStart = sourceStart;
            }
            rangeEnd = sourceOffsets[sourceOffsetsBase + position + 1];
        }
        System.arraycopy(source, sourceBase + rangeStart, target, targetStart, rangeEnd - rangeStart);
    }
}
