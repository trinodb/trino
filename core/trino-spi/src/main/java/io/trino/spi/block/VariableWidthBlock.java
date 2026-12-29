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
import io.airlift.slice.XxHash64;
import io.trino.spi.TrinoException;
import jakarta.annotation.Nullable;

import java.util.Arrays;
import java.util.Optional;
import java.util.function.ObjLongConsumer;

import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.airlift.slice.Slices.EMPTY_SLICE;
import static io.trino.spi.StandardErrorCode.GENERIC_INSUFFICIENT_RESOURCES;
import static io.trino.spi.block.Bitmap.checkBitRange;
import static io.trino.spi.block.Bitmap.compactBitmap;
import static io.trino.spi.block.Bitmap.copyBitmapAndAppendUnset;
import static io.trino.spi.block.Bitmap.copyBitmapPositions;
import static io.trino.spi.block.BlockUtil.MAX_ARRAY_SIZE;
import static io.trino.spi.block.BlockUtil.checkArrayRange;
import static io.trino.spi.block.BlockUtil.checkValidPosition;
import static io.trino.spi.block.BlockUtil.checkValidRegion;
import static io.trino.spi.block.BlockUtil.compactOffsets;
import static io.trino.spi.block.BlockUtil.compactSlice;
import static io.trino.spi.block.BlockUtil.copyOffsetsAndAppendNull;
import static io.trino.spi.block.VariableWidthValueCopy.COPY_VALUES_IN_CHUNKS;
import static io.trino.spi.block.VariableWidthValueCopy.copyValues;
import static io.trino.spi.block.VariableWidthValueCopy.isNearlyRange;
import static io.trino.spi.block.VariableWidthValueCopy.isRangeOfLongValues;
import static java.lang.Math.max;
import static java.lang.Math.min;

public final class VariableWidthBlock
        implements ValueBlock
{
    private static final int INSTANCE_SIZE = instanceSize(VariableWidthBlock.class);

    private final int arrayOffset;
    private final int positionCount;
    private final Slice slice;
    private final int[] offsets;
    @Nullable
    private final long[] valueIsValid;

    private final long retainedSizeInBytes;
    private final long sizeInBytes;

    public VariableWidthBlock(int positionCount, Slice slice, int[] offsets, Optional<long[]> valueIsValid)
    {
        this(0, positionCount, slice, offsets, valueIsValid.orElse(null));
    }

    VariableWidthBlock(int arrayOffset, int positionCount, Slice slice, int[] offsets, long[] valueIsValid)
    {
        if (arrayOffset < 0) {
            throw new IllegalArgumentException("arrayOffset is negative");
        }
        this.arrayOffset = arrayOffset;
        if (positionCount < 0) {
            throw new IllegalArgumentException("positionCount is negative");
        }
        this.positionCount = positionCount;

        if (slice == null) {
            throw new IllegalArgumentException("slice is null");
        }
        this.slice = slice;

        if (offsets.length - arrayOffset < (positionCount + 1)) {
            throw new IllegalArgumentException("offsets length is less than positionCount");
        }
        this.offsets = offsets;

        checkBitRange(valueIsValid, arrayOffset, positionCount);
        this.valueIsValid = valueIsValid;

        sizeInBytes = offsets[arrayOffset + positionCount] - offsets[arrayOffset] + ((Integer.BYTES + Byte.BYTES) * (long) positionCount);
        retainedSizeInBytes = INSTANCE_SIZE + slice.getRetainedSize() + sizeOf(valueIsValid) + sizeOf(offsets);
    }

    /**
     * Gets the raw {@link Slice} that keeps the actual data bytes.
     */
    public Slice getRawSlice()
    {
        return slice;
    }

    /**
     * Gets the offset of the value at the {@code position} in the {@link Slice} returned by {@link #getRawSlice()}.
     */
    public int getRawSliceOffset(int position)
    {
        checkValidPosition(position, positionCount);
        return getPositionOffset(position);
    }

    int getPositionOffset(int position)
    {
        return offsets[position + arrayOffset];
    }

    public int getSliceLength(int position)
    {
        checkValidPosition(position, positionCount);
        return getPositionOffset(position + 1) - getPositionOffset(position);
    }

    @Override
    public int getPositionCount()
    {
        return positionCount;
    }

    @Override
    public long getSizeInBytes()
    {
        return sizeInBytes;
    }

    @Override
    public long getRegionSizeInBytes(int position, int length)
    {
        return offsets[arrayOffset + position + length] - offsets[arrayOffset + position] + ((Integer.BYTES + Byte.BYTES) * (long) length);
    }

    @Override
    public long getRetainedSizeInBytes()
    {
        return retainedSizeInBytes;
    }

    @Override
    public long getEstimatedDataSizeForStats(int position)
    {
        return isNull(position) ? 0 : getSliceLength(position);
    }

    @Override
    public void retainedBytesForEachPart(ObjLongConsumer<Object> consumer)
    {
        consumer.accept(slice, slice.getRetainedSize());
        consumer.accept(offsets, sizeOf(offsets));
        if (valueIsValid != null) {
            consumer.accept(valueIsValid, sizeOf(valueIsValid));
        }
        consumer.accept(this, INSTANCE_SIZE);
    }

    public Slice getSlice(int position)
    {
        checkValidPosition(position, positionCount);
        int offset = offsets[position + arrayOffset];
        int length = offsets[position + 1 + arrayOffset] - offset;
        return slice.slice(offset, length);
    }

    /// Compares the value at `position` with the value at `otherPosition` of `other`, byte by byte as unsigned
    /// bytes, as [Slice#compareTo] does. The values are read in place.
    ///
    /// Both positions must be non-null; the validity bitmaps are not checked.
    public int compareValue(int position, VariableWidthBlock other, int otherPosition)
    {
        checkValidPosition(otherPosition, other.positionCount);
        int otherStart = other.offsets[otherPosition + other.arrayOffset];
        int otherLength = other.offsets[otherPosition + 1 + other.arrayOffset] - otherStart;
        return compareValue(position, other.slice.byteArray(), other.slice.byteArrayOffset() + otherStart, otherLength);
    }

    /// Compares the value at `position` with `otherLength` bytes of `otherBytes` from `otherOffset`, byte by byte as
    /// unsigned bytes, as [Slice#compareTo] does. The value is read in place.
    ///
    /// `position` must be non-null (the validity bitmap is not checked), and `otherBytes` must contain the specified
    /// range.
    public int compareValue(int position, byte[] otherBytes, int otherOffset, int otherLength)
    {
        checkValidPosition(position, positionCount);
        int start = offsets[position + arrayOffset];
        int length = offsets[position + 1 + arrayOffset] - start;
        byte[] bytes = slice.byteArray();
        start += slice.byteArrayOffset();
        if (bytes == otherBytes && start == otherOffset) {
            return length - otherLength;
        }

        // Values that differ in the first byte are told apart here, which is cheaper than setting up a comparison of
        // ranges. The ranges are then compared from their first byte: from the second one it is slower for long values.
        int minLength = min(length, otherLength);
        if (minLength == 0) {
            return length - otherLength;
        }
        int difference = (bytes[start] & 0xFF) - (otherBytes[otherOffset] & 0xFF);
        if (difference != 0) {
            return difference;
        }
        return Arrays.compareUnsigned(bytes, start, start + length, otherBytes, otherOffset, otherOffset + otherLength);
    }

    /// Returns whether the value at `position` has the same bytes as the value at `otherPosition` of `other`.
    ///
    /// Both positions must be non-null; the validity bitmaps are not checked.
    public boolean valueEquals(int position, VariableWidthBlock other, int otherPosition)
    {
        checkValidPosition(otherPosition, other.positionCount);
        int otherStart = other.offsets[otherPosition + other.arrayOffset];
        int otherLength = other.offsets[otherPosition + 1 + other.arrayOffset] - otherStart;
        return valueEquals(position, other.slice.byteArray(), other.slice.byteArrayOffset() + otherStart, otherLength);
    }

    /// Returns whether the value at `position` has the same bytes as `otherLength` bytes of `otherBytes` from
    /// `otherOffset`.
    ///
    /// `position` must be non-null (the validity bitmap is not checked), and `otherBytes` must contain the specified
    /// range.
    public boolean valueEquals(int position, byte[] otherBytes, int otherOffset, int otherLength)
    {
        checkValidPosition(position, positionCount);
        int start = offsets[position + arrayOffset];
        if (offsets[position + 1 + arrayOffset] - start != otherLength) {
            return false;
        }
        byte[] bytes = slice.byteArray();
        start += slice.byteArrayOffset();
        if (bytes == otherBytes && start == otherOffset) {
            return true;
        }
        return Arrays.equals(bytes, start, start + otherLength, otherBytes, otherOffset, otherOffset + otherLength);
    }

    /// Returns the [XxHash64] of the value at `position`.
    ///
    /// `position` must be non-null; the validity bitmap is not checked.
    public long valueHash(int position)
    {
        checkValidPosition(position, positionCount);
        int start = offsets[position + arrayOffset];
        return XxHash64.hash(slice.byteArray(), slice.byteArrayOffset() + start, offsets[position + 1 + arrayOffset] - start);
    }

    /// Copies the value at `position` to `target` from `targetOffset`.
    ///
    /// `position` must be non-null (the validity bitmap is not checked), and `target` must have room for the value
    /// from `targetOffset`.
    public void copyValue(int position, byte[] target, int targetOffset)
    {
        checkValidPosition(position, positionCount);
        int start = offsets[position + arrayOffset];
        System.arraycopy(slice.byteArray(), slice.byteArrayOffset() + start, target, targetOffset, offsets[position + 1 + arrayOffset] - start);
    }

    @Override
    public boolean mayHaveNull()
    {
        return valueIsValid != null;
    }

    @Override
    public boolean hasNull()
    {
        return Bitmap.hasUnsetBit(valueIsValid, arrayOffset, positionCount);
    }

    @Override
    public boolean isNull(int position)
    {
        if (!mayHaveNull()) {
            return false;
        }
        checkValidPosition(position, positionCount);
        return !Bitmap.isSet(valueIsValid, arrayOffset, position);
    }

    @Override
    public VariableWidthBlock getSingleValueBlock(int position)
    {
        if (isNull(position)) {
            return new VariableWidthBlock(0, 1, EMPTY_SLICE, new int[] {0, 0}, new long[] {0});
        }

        int offset = getPositionOffset(position);
        int entrySize = getSliceLength(position);

        Slice copy = slice.copy(offset, entrySize);

        return new VariableWidthBlock(0, 1, copy, new int[] {0, copy.length()}, null);
    }

    @Override
    public VariableWidthBlock copyPositions(int[] positions, int offset, int length)
    {
        checkArrayRange(positions, offset, length);
        if (length == 0) {
            return new VariableWidthBlock(0, 0, EMPTY_SLICE, new int[1], null);
        }

        int[] newOffsets = new int[length + 1];
        long totalSize = 0;
        int maxLength = 0;
        // positions that are nearly a range are copied as ranges, whatever the lengths of their values
        boolean copyInChunks = COPY_VALUES_IN_CHUNKS && !isNearlyRange(positions, offset, length);
        if (copyInChunks) {
            int first = positions[offset];
            int last = positions[offset + length - 1];
            checkValidPosition(first, positionCount);
            checkValidPosition(last, positionCount);
            if (first < last) {
                // The longest value is at least as long as the average one from the first position to the last. When
                // that already calls for ranges, the pass over the positions has no longest value to look for.
                int averageLength = (offsets[last + 1 + arrayOffset] - offsets[first + arrayOffset]) / (last - first + 1);
                copyInChunks = !isRangeOfLongValues(positions, offset, length, averageLength);
            }
        }
        if (copyInChunks) {
            int previousPosition = -1;
            for (int i = 0; i < length; i++) {
                int position = positions[offset + i];
                checkValidPosition(position, positionCount);
                // only the values at increasing positions are copied in chunks
                copyInChunks &= position > previousPosition;
                previousPosition = position;
                int valueLength = offsets[position + 1 + arrayOffset] - offsets[position + arrayOffset];
                totalSize += valueLength;
                maxLength = max(maxLength, valueLength);
                newOffsets[i + 1] = (int) totalSize;
            }
            copyInChunks = copyInChunks && !isRangeOfLongValues(positions, offset, length, maxLength);
        }
        else {
            // a pass that does not look for the longest value, which ranges do not need
            for (int i = 0; i < length; i++) {
                int position = positions[offset + i];
                checkValidPosition(position, positionCount);
                totalSize += offsets[position + 1 + arrayOffset] - offsets[position + arrayOffset];
                newOffsets[i + 1] = (int) totalSize;
            }
        }

        if (totalSize > MAX_ARRAY_SIZE) {
            throw new TrinoException(
                    GENERIC_INSUFFICIENT_RESOURCES,
                    "Block byte size exceeds limit of " + MAX_ARRAY_SIZE + " bytes");
        }

        Slice newSlice;
        if (totalSize == 0) {
            newSlice = EMPTY_SLICE;
        }
        else {
            byte[] newBytes = new byte[(int) totalSize];
            copyValues(slice.byteArray(), slice.byteArrayOffset(), offsets, arrayOffset, positions, offset, length, newBytes, newOffsets, 0, totalSize, maxLength, copyInChunks);
            newSlice = Slices.wrappedBuffer(newBytes);
        }

        return new VariableWidthBlock(0, length, newSlice, newOffsets, copyBitmapPositions(valueIsValid, arrayOffset, positions, offset, length));
    }

    @Override
    public VariableWidthBlock getRegion(int positionOffset, int length)
    {
        checkValidRegion(getPositionCount(), positionOffset, length);

        return new VariableWidthBlock(positionOffset + arrayOffset, length, slice, offsets, valueIsValid);
    }

    @Override
    public VariableWidthBlock copyRegion(int positionOffset, int length)
    {
        checkValidRegion(getPositionCount(), positionOffset, length);
        positionOffset += arrayOffset;

        int[] newOffsets = compactOffsets(offsets, positionOffset, length);
        Slice newSlice = compactSlice(slice, offsets[positionOffset], newOffsets[length]);
        long[] newValueIsValid = compactBitmap(valueIsValid, positionOffset, length);

        if (newOffsets == offsets && newSlice == slice && newValueIsValid == valueIsValid) {
            return this;
        }
        return new VariableWidthBlock(0, length, newSlice, newOffsets, newValueIsValid);
    }

    @Override
    public VariableWidthBlock copyWithAppendedNull()
    {
        long[] newValueIsValid = copyBitmapAndAppendUnset(valueIsValid, arrayOffset, positionCount);
        int[] newOffsets = copyOffsetsAndAppendNull(offsets, arrayOffset, positionCount);

        return new VariableWidthBlock(arrayOffset, positionCount + 1, slice, newOffsets, newValueIsValid);
    }

    public int getRawArrayBase()
    {
        return arrayOffset;
    }

    public int[] getRawOffsets()
    {
        return offsets;
    }

    /// Returns raw validity bitmap words using the [Bitmap] encoding, or null if all positions are valid.
    ///
    /// The returned array is raw block storage. Use [getValidityBitmap()] unless the caller already has the matching
    /// raw bit offset.
    @Nullable
    public long[] getRawValueIsValid()
    {
        return valueIsValid;
    }

    @Override
    public VariableWidthBlock getUnderlyingValueBlock()
    {
        return this;
    }

    @Override
    public String toString()
    {
        return "VariableWidthBlock{positionCount=" + getPositionCount() + ", slice=" + slice + '}';
    }

    @Override
    public Optional<Bitmap> getValidityBitmap()
    {
        if (valueIsValid == null) {
            return Optional.empty();
        }
        return Optional.of(new Bitmap(valueIsValid, arrayOffset, positionCount));
    }
}
