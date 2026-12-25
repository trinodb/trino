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

import io.airlift.slice.Slice;
import io.airlift.slice.XxHash64;
import io.trino.annotation.UsedByGeneratedCode;
import io.trino.spi.block.Block;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.block.VariableWidthBlockBuilder;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;

import static io.airlift.slice.Slices.EMPTY_SLICE;
import static io.trino.operator.FlatStringSlot.bytesEqual;
import static io.trino.operator.FlatStringSlot.valueBlock;
import static io.trino.operator.FlatStringSlot.valuePosition;
import static io.trino.spi.type.TypeUtils.NULL_HASH_CODE;
import static java.lang.Math.max;
import static java.nio.ByteOrder.LITTLE_ENDIAN;

/**
 * A nullable varchar or varbinary value that takes 4 bytes of a record. They are the length as a little endian int, or -1
 * for null. The bytes of the value are in the variable chunk, to which the shared pointer of the record points, directly
 * after the data of the columns before it. So the chunk offset of a value is known only after passing over those columns.
 * For that, {@code write}, {@code append} and {@code identical} return the offset after the value. {@code hash} returns the
 * hash, so its caller has to add {@code variableWidth} to the offset.
 * <p>
 * A record without any bytes in a variable chunk points to the first chunk, which is released before the later records are
 * read for output. So {@code append} and {@code hash} accept a null chunk when the value is empty. {@code write} and
 * {@code identical} run only before the output starts, when no chunk is released.
 */
public final class FlatStringLength
{
    static final int SIZE = 4;

    private static final int NULL_LENGTH = -1;
    private static final long EMPTY_HASH = XxHash64.hash(EMPTY_SLICE);

    private static final VarHandle INT_HANDLE = MethodHandles.byteArrayViewVarHandle(int[].class, LITTLE_ENDIAN);

    private FlatStringLength() {}

    /**
     * The number of bytes that a value of a block takes in the variable chunk.
     */
    @UsedByGeneratedCode
    public static int variableWidth(Block block, int position)
    {
        VariableWidthBlock valueBlock = valueBlock(block);
        int valuePosition = valuePosition(block, position);
        if (valueBlock.isNull(valuePosition)) {
            return 0;
        }
        return valueBlock.getSliceLength(valuePosition);
    }

    /**
     * Returns the chunk offset after the value.
     */
    @UsedByGeneratedCode
    public static int write(Block block, int position, byte[] record, int lengthOffset, byte[] chunk, int chunkOffset)
    {
        VariableWidthBlock valueBlock = valueBlock(block);
        int valuePosition = valuePosition(block, position);
        if (valueBlock.isNull(valuePosition)) {
            INT_HANDLE.set(record, lengthOffset, NULL_LENGTH);
            return chunkOffset;
        }

        int length = valueBlock.getSliceLength(valuePosition);
        Slice rawSlice = valueBlock.getRawSlice();
        INT_HANDLE.set(record, lengthOffset, length);
        System.arraycopy(rawSlice.byteArray(), rawSlice.byteArrayOffset() + valueBlock.getRawSliceOffset(valuePosition), chunk, chunkOffset, length);
        return chunkOffset + length;
    }

    /**
     * Returns the chunk offset after the value.
     */
    @UsedByGeneratedCode
    public static int append(byte[] record, int lengthOffset, byte[] chunk, int chunkOffset, VariableWidthBlockBuilder blockBuilder)
    {
        int length = (int) INT_HANDLE.get(record, lengthOffset);
        if (length == NULL_LENGTH) {
            blockBuilder.appendNull();
            return chunkOffset;
        }
        if (length == 0) {
            blockBuilder.writeEntry(EMPTY_SLICE);
            return chunkOffset;
        }
        blockBuilder.writeEntry(chunk, chunkOffset, length);
        return chunkOffset + length;
    }

    /**
     * The number of bytes that the value of a record takes in the variable chunk.
     */
    @UsedByGeneratedCode
    public static int variableWidth(byte[] record, int lengthOffset)
    {
        // a null, whose length is negative, takes none
        return max((int) INT_HANDLE.get(record, lengthOffset), 0);
    }

    /**
     * The same hash that the hash operator of the type computes for the value in a block.
     */
    @UsedByGeneratedCode
    public static long hash(byte[] record, int lengthOffset, byte[] chunk, int chunkOffset)
    {
        int length = (int) INT_HANDLE.get(record, lengthOffset);
        if (length == NULL_LENGTH) {
            return NULL_HASH_CODE;
        }
        if (length == 0) {
            return EMPTY_HASH;
        }
        return XxHash64.hash(chunk, chunkOffset, length);
    }

    /**
     * Returns the chunk offset after the value, or -1 when the values differ.
     */
    @UsedByGeneratedCode
    public static int identical(byte[] record, int lengthOffset, byte[] chunk, int chunkOffset, Block block, int position)
    {
        VariableWidthBlock valueBlock = valueBlock(block);
        int valuePosition = valuePosition(block, position);
        int length = (int) INT_HANDLE.get(record, lengthOffset);
        if (valueBlock.isNull(valuePosition)) {
            return length == NULL_LENGTH ? chunkOffset : -1;
        }
        // the length of a null never matches
        if (length != valueBlock.getSliceLength(valuePosition)) {
            return -1;
        }

        Slice rawSlice = valueBlock.getRawSlice();
        byte[] value = rawSlice.byteArray();
        int valueOffset = rawSlice.byteArrayOffset() + valueBlock.getRawSliceOffset(valuePosition);
        return bytesEqual(chunk, chunkOffset, value, valueOffset, length) ? chunkOffset + length : -1;
    }
}
