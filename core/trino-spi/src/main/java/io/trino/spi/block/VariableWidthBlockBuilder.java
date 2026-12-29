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

import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.spi.TrinoException;
import io.trino.spi.Unstable;
import jakarta.annotation.Nullable;

import java.util.Arrays;

import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.airlift.slice.Slices.EMPTY_SLICE;
import static io.trino.spi.StandardErrorCode.GENERIC_INSUFFICIENT_RESOURCES;
import static io.trino.spi.block.Bitmap.clear;
import static io.trino.spi.block.Bitmap.clearBits;
import static io.trino.spi.block.Bitmap.copyBits;
import static io.trino.spi.block.Bitmap.hasSetBit;
import static io.trino.spi.block.Bitmap.hasUnsetBit;
import static io.trino.spi.block.Bitmap.set;
import static io.trino.spi.block.Bitmap.setBits;
import static io.trino.spi.block.BlockUtil.MAX_ARRAY_SIZE;
import static io.trino.spi.block.BlockUtil.calculateBlockResetBytes;
import static io.trino.spi.block.BlockUtil.calculateBlockResetSize;
import static io.trino.spi.block.BlockUtil.calculateNewArraySize;
import static io.trino.spi.block.BlockUtil.checkValidArrayGrowth;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.lang.Math.toIntExact;
import static java.util.Objects.checkFromIndexSize;
import static java.util.Objects.checkIndex;

public class VariableWidthBlockBuilder
        implements BlockBuilder
{
    private static final int INSTANCE_SIZE = instanceSize(VariableWidthBlockBuilder.class);
    static final Block NULL_VALUE_BLOCK = new VariableWidthBlock(0, 1, EMPTY_SLICE, new int[] {0, 0}, new long[] {0});
    private static final int SIZE_IN_BYTES_PER_POSITION = Integer.BYTES + Byte.BYTES;

    // Values are copied in chunks where the Vector API is there to do it. A builder works without that module, so the
    // class that copies chunks is touched only when the module is present.
    private static final boolean COPY_VALUES_IN_CHUNKS = ModuleLayer.boot().findModule("jdk.incubator.vector").isPresent() && ChunkedValueCopy.SUPPORTED;
    // increasing positions are copied as ranges when they leave out at most one position for every this many that
    // they include
    private static final int NEARLY_RANGE_POSITIONS_PER_GAP = 32;

    private final BlockBuilderStatus blockBuilderStatus;

    private boolean initialized;
    private final int initialEntryCount;
    private final int initialSliceOutputSize;

    private byte[] bytes = new byte[0];

    private boolean hasNullValue;
    private boolean hasNonNullValue;
    @Nullable
    private long[] valueIsValid;
    private int[] offsets = new int[1];

    private int positionCount;

    private long arraysRetainedSizeInBytes;

    public VariableWidthBlockBuilder(@Nullable BlockBuilderStatus blockBuilderStatus, int expectedEntries, int expectedBytes)
    {
        this.blockBuilderStatus = blockBuilderStatus;

        initialEntryCount = expectedEntries;
        initialSliceOutputSize = min(expectedBytes, MAX_ARRAY_SIZE);

        updateRetainedSize();
    }

    @Override
    public int getPositionCount()
    {
        return positionCount;
    }

    @Override
    public long getSizeInBytes()
    {
        return offsets[positionCount] + SIZE_IN_BYTES_PER_POSITION * (long) positionCount;
    }

    @Override
    public long getRetainedSizeInBytes()
    {
        long size = INSTANCE_SIZE + arraysRetainedSizeInBytes;
        if (blockBuilderStatus != null) {
            size += BlockBuilderStatus.INSTANCE_SIZE;
        }
        return size;
    }

    public VariableWidthBlockBuilder writeEntry(Slice source)
    {
        return writeEntry(source, 0, source.length());
    }

    public VariableWidthBlockBuilder writeEntry(Slice source, int sourceIndex, int length)
    {
        ensureFreeSpace(length);
        source.getBytes(sourceIndex, bytes, offsets[positionCount], length);
        entryAdded(length, false);
        return this;
    }

    public VariableWidthBlockBuilder writeEntry(byte[] source, int sourceIndex, int length)
    {
        ensureFreeSpace(length);
        System.arraycopy(source, sourceIndex, bytes, offsets[positionCount], length);
        entryAdded(length, false);
        return this;
    }

    @Override
    public void append(ValueBlock block, int position)
    {
        ensureCapacity(positionCount + 1);

        VariableWidthBlock variableWidthBlock = (VariableWidthBlock) block;
        int bytesWritten = 0;
        if (variableWidthBlock.isNull(position)) {
            initializeValidityForFirstNull();
            clear(valueIsValid, 0, positionCount);
            hasNullValue = true;
        }
        else {
            int rawArrayBase = variableWidthBlock.getRawArrayBase();
            int[] rawOffsets = variableWidthBlock.getRawOffsets();
            int startValueOffset = rawOffsets[rawArrayBase + position];
            int endValueOffset = rawOffsets[rawArrayBase + position + 1];
            int length = endValueOffset - startValueOffset;
            ensureFreeSpace(length);

            Slice rawSlice = variableWidthBlock.getRawSlice();

            rawSlice.getBytes(startValueOffset, bytes, offsets[positionCount], length);

            bytesWritten = length;
            if (valueIsValid != null) {
                set(valueIsValid, 0, positionCount);
            }
            hasNonNullValue = true;
        }
        offsets[positionCount + 1] = offsets[positionCount] + bytesWritten;
        positionCount++;

        if (blockBuilderStatus != null) {
            blockBuilderStatus.addBytes(SIZE_IN_BYTES_PER_POSITION + bytesWritten);
        }
    }

    @Override
    public void appendRepeated(ValueBlock block, int position, int count)
    {
        if (count == 0) {
            return;
        }
        if (count == 1) {
            append(block, position);
            return;
        }

        ensureCapacity(positionCount + count);

        VariableWidthBlock variableWidthBlock = (VariableWidthBlock) block;
        int bytesWritten = 0;
        if (variableWidthBlock.isNull(position)) {
            initializeValidityForFirstNull();
            clearBits(valueIsValid, 0, positionCount, count);
            Arrays.fill(offsets, positionCount + 1, positionCount + count + 1, offsets[positionCount]);
            hasNullValue = true;
        }
        else {
            int rawArrayBase = variableWidthBlock.getRawArrayBase();
            int[] rawOffsets = variableWidthBlock.getRawOffsets();
            int startValueOffset = rawOffsets[rawArrayBase + position];
            int endValueOffset = rawOffsets[rawArrayBase + position + 1];
            int length = endValueOffset - startValueOffset;

            if (length > 0) {
                bytesWritten = toIntExact((long) length * count);
                ensureFreeSpace(bytesWritten);

                // copy in the value
                Slice rawSlice = variableWidthBlock.getRawSlice();
                int currentOffset = offsets[positionCount];
                rawSlice.getBytes(startValueOffset, bytes, currentOffset, length);

                // repeatedly duplicate the written vales, doubling the number of values copied each time
                int duplicatedBytes = length;
                while (duplicatedBytes * 2 <= bytesWritten) {
                    System.arraycopy(bytes, currentOffset, bytes, currentOffset + duplicatedBytes, duplicatedBytes);
                    duplicatedBytes = duplicatedBytes * 2;
                }
                // copy the remaining values
                System.arraycopy(bytes, currentOffset, bytes, currentOffset + duplicatedBytes, bytesWritten - duplicatedBytes);

                // set the offsets
                int previousOffset = currentOffset;
                for (int i = 0; i < count; i++) {
                    previousOffset += length;
                    offsets[positionCount + i + 1] = previousOffset;
                }
                if (valueIsValid != null) {
                    setBits(valueIsValid, 0, positionCount, count);
                }
            }
            else {
                // zero length array
                Arrays.fill(offsets, positionCount + 1, positionCount + count + 1, offsets[positionCount]);
                if (valueIsValid != null) {
                    setBits(valueIsValid, 0, positionCount, count);
                }
            }

            hasNonNullValue = true;
        }
        positionCount += count;

        if (blockBuilderStatus != null) {
            blockBuilderStatus.addBytes(count * SIZE_IN_BYTES_PER_POSITION + bytesWritten);
        }
    }

    @Override
    public void appendRange(ValueBlock block, int offset, int length)
    {
        if (length == 0) {
            return;
        }
        if (length == 1) {
            append(block, offset);
            return;
        }

        ensureCapacity(positionCount + length);

        VariableWidthBlock variableWidthBlock = (VariableWidthBlock) block;
        int rawArrayBase = variableWidthBlock.getRawArrayBase();
        int[] rawOffsets = variableWidthBlock.getRawOffsets();
        int startValueOffset = rawOffsets[rawArrayBase + offset];
        int totalSize = rawOffsets[rawArrayBase + offset + length] - startValueOffset;
        // grow the buffer for the new data
        ensureFreeSpace(totalSize);

        Slice sourceSlice = variableWidthBlock.getRawSlice();
        sourceSlice.getBytes(startValueOffset, bytes, offsets[positionCount], totalSize);

        // update offsets for copied data
        int offsetDelta = offsets[positionCount] - rawOffsets[rawArrayBase + offset];
        for (int i = 0; i < length; i++) {
            offsets[positionCount + i + 1] = rawOffsets[rawArrayBase + offset + i + 1] + offsetDelta;
        }

        // update nulls
        long[] rawValueIsValid = variableWidthBlock.getRawValueIsValid();
        if (rawValueIsValid == null || !hasUnsetBit(rawValueIsValid, rawArrayBase + offset, length)) {
            if (valueIsValid != null) {
                setBits(valueIsValid, 0, positionCount, length);
            }
            hasNonNullValue = true;
        }
        else {
            initializeValidityForFirstNull();
            copyBits(rawValueIsValid, rawArrayBase + offset, valueIsValid, positionCount, length);
            hasNullValue = true;
            hasNonNullValue |= hasSetBit(rawValueIsValid, rawArrayBase + offset, length);
        }
        positionCount += length;

        if (blockBuilderStatus != null) {
            blockBuilderStatus.addBytes(length * SIZE_IN_BYTES_PER_POSITION + totalSize);
        }
    }

    @Override
    public void appendPositions(ValueBlock block, int[] positions, int offset, int length)
    {
        if (length == 0) {
            return;
        }
        if (length == 1) {
            append(block, positions[offset]);
            return;
        }

        ensureCapacity(positionCount + length);

        VariableWidthBlock variableWidthBlock = (VariableWidthBlock) block;
        int rawArrayBase = variableWidthBlock.getRawArrayBase();
        int[] rawOffsets = variableWidthBlock.getRawOffsets();

        // update the offsets and compute the total size
        int initialOffset = offsets[positionCount];
        int currentOffset = initialOffset;
        int maxLength = 0;
        int previousPosition = -1;
        int index = 0;
        for (; index < length; index++) {
            int position = positions[offset + index];
            if (position <= previousPosition) {
                break;
            }
            previousPosition = position;
            int valueLength = rawOffsets[rawArrayBase + position + 1] - rawOffsets[rawArrayBase + position];
            currentOffset += valueLength;
            maxLength = max(maxLength, valueLength);
            offsets[positionCount + index + 1] = currentOffset;
        }
        boolean increasing = index == length;
        // once the positions break strict order, the rest of the offsets, without the longest value
        for (; index < length; index++) {
            int position = positions[offset + index];
            currentOffset += rawOffsets[rawArrayBase + position + 1] - rawOffsets[rawArrayBase + position];
            offsets[positionCount + index + 1] = currentOffset;
        }
        int totalSize = currentOffset - initialOffset;
        // grow the buffer for the new data
        ensureFreeSpace(totalSize);

        // copy values to buffer
        Slice rawSlice = variableWidthBlock.getRawSlice();
        byte[] sourceBytes = rawSlice.byteArray();
        int sourceBytesOffset = rawSlice.byteArrayOffset();
        if (increasing) {
            copyValues(sourceBytes, sourceBytesOffset, rawOffsets, rawArrayBase, positions, offset, length, bytes, offsets, positionCount, totalSize, maxLength, COPY_VALUES_IN_CHUNKS);
        }
        else {
            // Unordered positions, such as dictionary ids, rarely select values that follow each other, so they are
            // copied one value at a time. The loop reads the builder's fields directly: with them in local variables,
            // it would keep its state on the stack.
            for (int i = 0; i < length; i++) {
                int position = positions[offset + i];
                int sourceStart = rawOffsets[rawArrayBase + position];
                int sourceLength = rawOffsets[rawArrayBase + position + 1] - sourceStart;
                System.arraycopy(sourceBytes, sourceBytesOffset + sourceStart, bytes, offsets[positionCount + i], sourceLength);
            }
        }

        // update nulls
        long[] rawValueIsValid = variableWidthBlock.getRawValueIsValid();
        if (rawValueIsValid == null || !hasUnsetBit(rawValueIsValid, rawArrayBase, positions, offset, length)) {
            if (valueIsValid != null) {
                setBits(valueIsValid, 0, positionCount, length);
            }
            hasNonNullValue = true;
        }
        else {
            initializeValidityForFirstNull();
            copyBits(rawValueIsValid, rawArrayBase, positions, offset, valueIsValid, positionCount, length);
            hasNullValue = true;
            hasNonNullValue |= hasSetBit(rawValueIsValid, rawArrayBase, positions, offset, length);
        }
        positionCount += length;

        if (blockBuilderStatus != null) {
            blockBuilderStatus.addBytes(length * SIZE_IN_BYTES_PER_POSITION + totalSize);
        }
    }

    @Unstable
    @Override
    public void appendPositions(ValueBlock[] blocks, int[] blockIndexes, int[] positions, int offset, int length)
    {
        checkFromIndexSize(offset, length, blockIndexes.length);
        checkFromIndexSize(offset, length, positions.length);
        if (length == 0) {
            return;
        }
        if (length == 1) {
            append(blocks[blockIndexes[offset]], positions[offset]);
            return;
        }

        ensureCapacity(positionCount + length);

        // update the offsets and nulls, and compute the total size
        int initialOffset = offsets[positionCount];
        long totalSize = 0;
        int nullCount = 0;
        for (int i = 0; i < length; i++) {
            VariableWidthBlock variableWidthBlock = (VariableWidthBlock) blocks[blockIndexes[offset + i]];
            int position = positions[offset + i];
            if (variableWidthBlock.isNull(position)) {
                if (nullCount == 0) {
                    initializeValidityForFirstNull();
                    setBits(valueIsValid, 0, positionCount, length);
                }
                clear(valueIsValid, 0, positionCount + i);
                nullCount++;
            }
            else {
                int[] rawOffsets = variableWidthBlock.getRawOffsets();
                int rawPosition = variableWidthBlock.getRawArrayBase() + position;
                totalSize += rawOffsets[rawPosition + 1] - rawOffsets[rawPosition];
            }
            offsets[positionCount + i + 1] = (int) (initialOffset + totalSize);
        }
        if (totalSize > 0) {
            // grow the buffer for the new data, which fails when the size does not fit in an array
            ensureFreeSpace((int) min(totalSize, Integer.MAX_VALUE));

            // copy values to buffer
            for (int i = 0; i < length; i++) {
                int targetStart = offsets[positionCount + i];
                int valueLength = offsets[positionCount + i + 1] - targetStart;
                // a null has no bytes
                if (valueLength > 0) {
                    VariableWidthBlock variableWidthBlock = (VariableWidthBlock) blocks[blockIndexes[offset + i]];
                    int sourceStart = variableWidthBlock.getRawOffsets()[variableWidthBlock.getRawArrayBase() + positions[offset + i]];
                    Slice rawSlice = variableWidthBlock.getRawSlice();
                    System.arraycopy(rawSlice.byteArray(), rawSlice.byteArrayOffset() + sourceStart, bytes, targetStart, valueLength);
                }
            }
        }

        if (nullCount == 0 && valueIsValid != null) {
            setBits(valueIsValid, 0, positionCount, length);
        }
        hasNullValue |= nullCount > 0;
        hasNonNullValue |= nullCount < length;
        positionCount += length;

        if (blockBuilderStatus != null) {
            // two calls, because the sum can exceed the range of an int
            blockBuilderStatus.addBytes(length * SIZE_IN_BYTES_PER_POSITION);
            blockBuilderStatus.addBytes((int) totalSize);
        }
    }

    /// Copies the values at `length` increasing positions of a block to `target`, where `length` is at least 1.
    /// The copy of the value at `positions[offset + i]` starts at `targetOffsets[targetOffsetsBase + i]`. `totalSize`
    /// is the size of the copied values and `maxLength` the length of the longest one. With `copyInChunks`, values
    /// are copied as whole chunks where that suits their lengths, which is faster where the processor has 128-bit
    /// vectors.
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

    @Override
    public BlockBuilder appendNull()
    {
        hasNullValue = true;
        entryAdded(0, true);
        return this;
    }

    @Override
    public void resetTo(int position)
    {
        checkIndex(position, positionCount + 1);
        positionCount = position;
    }

    private void entryAdded(int bytesWritten, boolean isNull)
    {
        ensureCapacity(positionCount + 1);

        if (isNull) {
            initializeValidityForFirstNull();
            clear(valueIsValid, 0, positionCount);
        }
        else if (valueIsValid != null) {
            set(valueIsValid, 0, positionCount);
        }
        offsets[positionCount + 1] = offsets[positionCount] + bytesWritten;

        positionCount++;
        hasNonNullValue |= !isNull;

        if (blockBuilderStatus != null) {
            blockBuilderStatus.addBytes(SIZE_IN_BYTES_PER_POSITION + bytesWritten);
        }
    }

    @Override
    public Block build()
    {
        if (!hasNonNullValue) {
            return RunLengthEncodedBlock.create(NULL_VALUE_BLOCK, positionCount);
        }
        return buildValueBlock();
    }

    @Override
    public VariableWidthBlock buildValueBlock()
    {
        return new VariableWidthBlock(0, positionCount, Slices.wrappedBuffer(bytes, 0, offsets[positionCount]), offsets, hasNullValue ? valueIsValid : null);
    }

    @Override
    public BlockBuilder newBlockBuilderLike(BlockBuilderStatus blockBuilderStatus)
    {
        return new VariableWidthBlockBuilder(blockBuilderStatus, calculateBlockResetSize(positionCount), calculateBlockResetBytes(offsets[positionCount]));
    }

    @Override
    public BlockBuilder newBlockBuilderLike(int expectedEntries, BlockBuilderStatus blockBuilderStatus)
    {
        if (expectedEntries < 0 || expectedEntries > MAX_ARRAY_SIZE) {
            throw new IllegalArgumentException("Invalid expectedEntries: " + expectedEntries);
        }
        int currentSizeInBytes = positionCount == 0 ? positionCount : (getOffset(positionCount) - getOffset(0));
        long scaledBytes = positionCount == 0 ? 0 : (long) currentSizeInBytes * expectedEntries / positionCount;
        // a small sample can be unrepresentative, so limit how far a single reset can grow the estimate
        int expectedBytes = (int) min(min(scaledBytes, 2L * currentSizeInBytes), MAX_ARRAY_SIZE);
        return new VariableWidthBlockBuilder(blockBuilderStatus, expectedEntries, calculateBlockResetBytes(expectedBytes));
    }

    private int getOffset(int position)
    {
        return offsets[position];
    }

    private void ensureCapacity(int capacity)
    {
        if (offsets.length > capacity) {
            return;
        }

        int newSize;
        if (initialized) {
            newSize = calculateNewArraySize(capacity);
        }
        else {
            checkValidArrayGrowth(capacity, initialEntryCount);
            newSize = initialEntryCount;
            initialized = true;
        }
        newSize = max(newSize, capacity);

        if (valueIsValid != null) {
            valueIsValid = Bitmap.ensureCapacity(valueIsValid, newSize);
        }
        offsets = Arrays.copyOf(offsets, newSize + 1);
        updateRetainedSize();
    }

    private boolean initializeValidityForFirstNull()
    {
        if (valueIsValid != null) {
            return false;
        }
        valueIsValid = Bitmap.allocateWords(offsets.length - 1, false);
        setBits(valueIsValid, 0, 0, positionCount);
        updateRetainedSize();
        return true;
    }

    private void ensureFreeSpace(int extraBytesCapacity)
    {
        long requiredSize = (long) offsets[positionCount] + extraBytesCapacity;
        if (requiredSize > MAX_ARRAY_SIZE) {
            throw new TrinoException(
                    GENERIC_INSUFFICIENT_RESOURCES,
                    "Block byte size exceeds limit of " + MAX_ARRAY_SIZE + " bytes");
        }
        if (bytes.length >= requiredSize) {
            return;
        }

        int newSize = calculateNewArraySize((int) requiredSize, initialSliceOutputSize);
        bytes = Arrays.copyOf(bytes, newSize);
        updateRetainedSize();
    }

    private void updateRetainedSize()
    {
        arraysRetainedSizeInBytes = sizeOf(valueIsValid) + sizeOf(offsets) + sizeOf(bytes);
    }

    @Override
    public String toString()
    {
        StringBuilder sb = new StringBuilder("VariableWidthBlockBuilder{");
        sb.append("positionCount=").append(positionCount);
        sb.append(", size=").append(offsets[positionCount]);
        sb.append('}');
        return sb.toString();
    }
}
