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
package io.trino.operator.aggregation.state;

import com.google.common.annotations.VisibleForTesting;
import io.trino.annotation.UsedByGeneratedCode;
import io.trino.operator.FixedSizeRecords;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;

import static com.google.common.base.Preconditions.checkArgument;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.nio.ByteOrder.LITTLE_ENDIAN;
import static java.util.Objects.requireNonNull;

/**
 * The fixed-width state of one or more grouped aggregations, one row per group in
 * {@link FixedSizeRecords}: a row holds the state fields of all its aggregations, so
 * updating a group touches one row instead of one array per field.
 * <p>
 * Rows are not padded, so a field is generally not aligned in its slab; the accessors read and
 * write through byte array views, which allow unaligned offsets. Every new row starts as a copy
 * of the initial row given to the constructor, which holds the initial value of every state
 * field. Adding rows can replace the array returned by {@link FixedSizeRecords#slabs()}, so
 * readers must fetch it again after {@link #ensureCapacity}.
 */
public final class FlatStateRows
{
    private static final int INSTANCE_SIZE = instanceSize(FlatStateRows.class);
    @UsedByGeneratedCode
    public static final VarHandle LONG_HANDLE = MethodHandles.byteArrayViewVarHandle(long[].class, LITTLE_ENDIAN);
    @UsedByGeneratedCode
    public static final VarHandle DOUBLE_HANDLE = MethodHandles.byteArrayViewVarHandle(double[].class, LITTLE_ENDIAN);
    @UsedByGeneratedCode
    public static final VarHandle INT_HANDLE = MethodHandles.byteArrayViewVarHandle(int[].class, LITTLE_ENDIAN);

    private final FixedSizeRecords records;
    private final byte[] initialRow;
    private final boolean zeroInitialRow;
    private int rowCount;

    FlatStateRows(byte[] initialRow)
    {
        requireNonNull(initialRow, "initialRow is null");
        this.records = new FixedSizeRecords(initialRow.length);
        this.initialRow = initialRow.clone();
        this.zeroInitialRow = isAllZero(initialRow);
    }

    @UsedByGeneratedCode
    public FixedSizeRecords records()
    {
        return records;
    }

    @UsedByGeneratedCode
    public int rowSize()
    {
        return initialRow.length;
    }

    /**
     * Returns the number of groups with a row.
     */
    @VisibleForTesting
    public int rowCount()
    {
        return rowCount;
    }

    /**
     * Ensures there is a row for each group id below {@code groupCount}.
     */
    @UsedByGeneratedCode
    public void ensureCapacity(int groupCount)
    {
        checkArgument(groupCount >= 0, "groupCount is negative: %s", groupCount);
        if (groupCount <= rowCount) {
            return;
        }
        int firstRow = records.appendRows(groupCount - rowCount);
        rowCount = groupCount;
        if (!zeroInitialRow) {
            fillInitialRows(firstRow, groupCount);
        }
    }

    /**
     * Returns the bytes {@link #ensureCapacity} allocates for {@code groupCount} groups: the new arrays, without subtracting
     * those they replace, which stay alive until they are copied. Changes nothing.
     */
    public long bytesRequiredToEnsureCapacity(int groupCount)
    {
        checkArgument(groupCount >= 0, "groupCount is negative: %s", groupCount);
        return records.bytesRequiredToAppend(max(0, groupCount - rowCount));
    }

    public long retainedSizeInBytes()
    {
        return INSTANCE_SIZE + records.retainedSizeInBytes() + sizeOf(initialRow);
    }

    // the records append zeroed rows, and a row never straddles slabs
    private void fillInitialRows(int fromRow, int toRow)
    {
        int row = fromRow;
        while (row < toRow) {
            int slabEndRow = min(toRow, (row | records.mask()) + 1);
            fillInitialRows(records.slab(row), records.offset(row), slabEndRow - row);
            row = slabEndRow;
        }
    }

    private void fillInitialRows(byte[] slab, int offset, int rows)
    {
        int rowSize = initialRow.length;
        int length = rows * rowSize;
        System.arraycopy(initialRow, 0, slab, offset, rowSize);
        // double the initialized region each step
        int filled = rowSize;
        while (filled < length) {
            int copied = min(filled, length - filled);
            System.arraycopy(slab, offset, slab, offset + filled, copied);
            filled += copied;
        }
    }

    private static boolean isAllZero(byte[] bytes)
    {
        for (byte value : bytes) {
            if (value != 0) {
                return false;
            }
        }
        return true;
    }

    @UsedByGeneratedCode
    public static long getLong(byte[] slab, int offset)
    {
        return (long) LONG_HANDLE.get(slab, offset);
    }

    @UsedByGeneratedCode
    public static void setLong(byte[] slab, int offset, long value)
    {
        LONG_HANDLE.set(slab, offset, value);
    }

    @UsedByGeneratedCode
    public static double getDouble(byte[] slab, int offset)
    {
        return (double) DOUBLE_HANDLE.get(slab, offset);
    }

    @UsedByGeneratedCode
    public static void setDouble(byte[] slab, int offset, double value)
    {
        DOUBLE_HANDLE.set(slab, offset, value);
    }

    @UsedByGeneratedCode
    public static int getInt(byte[] slab, int offset)
    {
        return (int) INT_HANDLE.get(slab, offset);
    }

    @UsedByGeneratedCode
    public static void setInt(byte[] slab, int offset, int value)
    {
        INT_HANDLE.set(slab, offset, value);
    }

    @UsedByGeneratedCode
    public static byte getByte(byte[] slab, int offset)
    {
        return slab[offset];
    }

    @UsedByGeneratedCode
    public static void setByte(byte[] slab, int offset, byte value)
    {
        slab[offset] = value;
    }

    @UsedByGeneratedCode
    public static boolean getBoolean(byte[] slab, int offset)
    {
        return slab[offset] != 0;
    }

    @UsedByGeneratedCode
    public static void setBoolean(byte[] slab, int offset, boolean value)
    {
        slab[offset] = (byte) (value ? 1 : 0);
    }
}
