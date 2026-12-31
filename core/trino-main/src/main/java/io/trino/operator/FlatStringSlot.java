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
package io.trino.operator;

import com.google.common.annotations.VisibleForTesting;
import io.airlift.slice.Slice;
import io.airlift.slice.XxHash64;
import io.trino.annotation.UsedByGeneratedCode;
import io.trino.spi.block.Block;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.block.VariableWidthBlockBuilder;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.Arrays;

import static io.trino.operator.AppendOnlyVariableWidthData.getChunkOffset;
import static io.trino.spi.type.TypeUtils.NULL_HASH_CODE;
import static java.nio.ByteOrder.LITTLE_ENDIAN;

/**
 * A nullable varchar or varbinary value in 16 bytes of a record. The first 4 bytes are the length as a little endian
 * int, or -1 for null. A value of up to 12 bytes follows directly, and the bytes after it are undefined. For a longer
 * value the first 4 bytes of the value follow, and then a pointer to the whole value in an
 * {@link AppendOnlyVariableWidthData}.
 */
public final class FlatStringSlot
{
    static final int SIZE = 16;

    private static final int NULL_LENGTH = -1;
    @VisibleForTesting
    static final int MAX_INLINE_LENGTH = 12;

    private static final int VALUE_OFFSET = Integer.BYTES;
    private static final int POINTER_OFFSET = VALUE_OFFSET + Integer.BYTES;

    // bytesEqual compares up to this many bytes itself
    private static final int MAX_SHORT_COMPARISON_LENGTH = 12;

    private static final VarHandle INT_HANDLE = MethodHandles.byteArrayViewVarHandle(int[].class, LITTLE_ENDIAN);
    private static final VarHandle LONG_HANDLE = MethodHandles.byteArrayViewVarHandle(long[].class, LITTLE_ENDIAN);

    private FlatStringSlot() {}

    @UsedByGeneratedCode
    public static void write(Block block, int position, byte[] record, int slotOffset, AppendOnlyVariableWidthData variableWidthData)
    {
        VariableWidthBlock valueBlock = valueBlock(block);
        int valuePosition = valuePosition(block, position);
        if (valueBlock.isNull(valuePosition)) {
            INT_HANDLE.set(record, slotOffset, NULL_LENGTH);
            return;
        }

        int length = valueBlock.getSliceLength(valuePosition);
        Slice rawSlice = valueBlock.getRawSlice();
        byte[] value = rawSlice.byteArray();
        int valueOffset = rawSlice.byteArrayOffset() + valueBlock.getRawSliceOffset(valuePosition);

        INT_HANDLE.set(record, slotOffset, length);
        if (length <= MAX_INLINE_LENGTH) {
            System.arraycopy(value, valueOffset, record, slotOffset + VALUE_OFFSET, length);
            return;
        }
        INT_HANDLE.set(record, slotOffset + VALUE_OFFSET, (int) INT_HANDLE.get(value, valueOffset));
        byte[] chunk = variableWidthData.allocate(record, slotOffset + POINTER_OFFSET, length);
        System.arraycopy(value, valueOffset, chunk, getChunkOffset(record, slotOffset + POINTER_OFFSET), length);
    }

    @UsedByGeneratedCode
    public static void append(byte[] record, int slotOffset, AppendOnlyVariableWidthData variableWidthData, VariableWidthBlockBuilder blockBuilder)
    {
        int length = (int) INT_HANDLE.get(record, slotOffset);
        if (length == NULL_LENGTH) {
            blockBuilder.appendNull();
        }
        else if (length <= MAX_INLINE_LENGTH) {
            blockBuilder.writeEntry(record, slotOffset + VALUE_OFFSET, length);
        }
        else {
            byte[] chunk = variableWidthData.getChunk(record, slotOffset + POINTER_OFFSET);
            blockBuilder.writeEntry(chunk, getChunkOffset(record, slotOffset + POINTER_OFFSET), length);
        }
    }

    /**
     * The same hash that the hash operator of the type computes for the value in a block.
     */
    @UsedByGeneratedCode
    public static long hash(byte[] record, int slotOffset, AppendOnlyVariableWidthData variableWidthData)
    {
        int length = (int) INT_HANDLE.get(record, slotOffset);
        if (length == NULL_LENGTH) {
            return NULL_HASH_CODE;
        }
        if (length <= MAX_INLINE_LENGTH) {
            return XxHash64.hash(record, slotOffset + VALUE_OFFSET, length);
        }
        byte[] chunk = variableWidthData.getChunk(record, slotOffset + POINTER_OFFSET);
        return XxHash64.hash(chunk, getChunkOffset(record, slotOffset + POINTER_OFFSET), length);
    }

    @UsedByGeneratedCode
    public static boolean identical(byte[] record, int slotOffset, AppendOnlyVariableWidthData variableWidthData, Block block, int position)
    {
        VariableWidthBlock valueBlock = valueBlock(block);
        int valuePosition = valuePosition(block, position);
        int length = (int) INT_HANDLE.get(record, slotOffset);
        if (valueBlock.isNull(valuePosition)) {
            return length == NULL_LENGTH;
        }
        // the length of a null slot never matches
        if (length != valueBlock.getSliceLength(valuePosition)) {
            return false;
        }

        Slice rawSlice = valueBlock.getRawSlice();
        byte[] value = rawSlice.byteArray();
        int valueOffset = rawSlice.byteArrayOffset() + valueBlock.getRawSliceOffset(valuePosition);
        if (length > MAX_INLINE_LENGTH) {
            return identicalOutOfLine(record, slotOffset, variableWidthData, value, valueOffset, length);
        }
        return bytesEqual(record, slotOffset + VALUE_OFFSET, value, valueOffset, length);
    }

    private static boolean identicalOutOfLine(byte[] record, int slotOffset, AppendOnlyVariableWidthData variableWidthData, byte[] value, int valueOffset, int length)
    {
        if ((int) INT_HANDLE.get(record, slotOffset + VALUE_OFFSET) != (int) INT_HANDLE.get(value, valueOffset)) {
            return false;
        }
        byte[] chunk = variableWidthData.getChunk(record, slotOffset + POINTER_OFFSET);
        int chunkOffset = getChunkOffset(record, slotOffset + POINTER_OFFSET);
        return Arrays.equals(chunk, chunkOffset, chunkOffset + length, value, valueOffset, valueOffset + length);
    }

    /**
     * The block that holds the values of a varchar or varbinary block, which can be dictionary or run length encoded. The
     * value of a position of the block is at {@link #valuePosition}.
     */
    static VariableWidthBlock valueBlock(Block block)
    {
        if (block instanceof VariableWidthBlock valueBlock) {
            return valueBlock;
        }
        return (VariableWidthBlock) block.getUnderlyingValueBlock();
    }

    static int valuePosition(Block block, int position)
    {
        if (block instanceof VariableWidthBlock) {
            return position;
        }
        return block.getUnderlyingValuePosition(position);
    }

    /**
     * Compares a few bytes with loads that overlap but stay within the ranges, because a range can end where its array
     * ends, and more bytes with {@link Arrays#equals}.
     */
    static boolean bytesEqual(byte[] left, int leftOffset, byte[] right, int rightOffset, int length)
    {
        if (length > MAX_SHORT_COMPARISON_LENGTH) {
            return Arrays.equals(left, leftOffset, leftOffset + length, right, rightOffset, rightOffset + length);
        }
        if (length >= Long.BYTES) {
            int lastOffset = length - Long.BYTES;
            return (long) LONG_HANDLE.get(left, leftOffset) == (long) LONG_HANDLE.get(right, rightOffset) &&
                    (long) LONG_HANDLE.get(left, leftOffset + lastOffset) == (long) LONG_HANDLE.get(right, rightOffset + lastOffset);
        }
        if (length >= Integer.BYTES) {
            int lastOffset = length - Integer.BYTES;
            return (int) INT_HANDLE.get(left, leftOffset) == (int) INT_HANDLE.get(right, rightOffset) &&
                    (int) INT_HANDLE.get(left, leftOffset + lastOffset) == (int) INT_HANDLE.get(right, rightOffset + lastOffset);
        }
        for (int i = 0; i < length; i++) {
            if (left[leftOffset + i] != right[rightOffset + i]) {
                return false;
            }
        }
        return true;
    }
}
