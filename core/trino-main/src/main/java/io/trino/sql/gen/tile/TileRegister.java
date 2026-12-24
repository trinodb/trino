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
package io.trino.sql.gen.tile;

import jakarta.annotation.Nullable;

import static io.trino.spi.block.Bitmap.getBits;
import static io.trino.sql.gen.tile.NullMasks.intNullMask;
import static java.util.Objects.requireNonNull;

/// One operand or result of a kernel: consecutive rows of an array, which is part of a block, a constant, or scratch space.
final class TileRegister
{
    private TileStorage storage;
    private Object values;
    private int offset;
    // Null when every row is valid
    @Nullable
    private long[] validity;
    private int validityOffset;

    /// The layout of the values, which the type of the array does not tell.
    public TileStorage storage()
    {
        return storage;
    }

    public Object values()
    {
        return values;
    }

    public int[] ints()
    {
        return (int[]) values;
    }

    public long[] longs()
    {
        return (long[]) values;
    }

    /// The index of the first element of the first row.
    public int offset()
    {
        return offset;
    }

    @Nullable
    public long[] validity()
    {
        return validity;
    }

    /// The bit of the first row.
    public int validityOffset()
    {
        return validityOffset;
    }

    /// Returns a bit for each of up to 64 rows from `position`, which is set if the row is not null.
    public long validityBits(int position, int count)
    {
        if (validity == null) {
            return -1L >>> (Long.SIZE - count);
        }
        return getBits(validity, validityOffset, position, count);
    }

    /// Returns a bit for each of up to 64 rows from `position`, which is set if the boolean is true.
    public long booleanBits(int position, int count)
    {
        return maskBits(ints(), position, count);
    }

    /// Returns a bit for each of up to 64 rows from `position`, which is set if the mask of the row is -1, and not if it is 0.
    static long maskBits(int[] masks, int position, int count)
    {
        long bits = 0;
        for (int bit = 0; bit < count; bit++) {
            bits |= (masks[position + bit] & 1L) << bit;
        }
        return bits;
    }

    /// Sets the booleans that are null to false.
    public void clearNullBooleans(int length)
    {
        if (validity == null) {
            return;
        }
        int[] values = ints();
        for (int start = 0; start < length; start += Integer.SIZE) {
            int end = Math.min(start + Integer.SIZE, length);
            int groupValidity = (int) validityBits(start, end - start);
            for (int row = start; row < end; row++) {
                values[row] &= ~intNullMask(groupValidity, row);
            }
        }
    }

    public void setValues(TileStorage storage, Object values, int offset)
    {
        this.storage = requireNonNull(storage, "storage is null");
        this.values = requireNonNull(values, "values is null");
        this.offset = offset;
    }

    public void setValidity(@Nullable long[] validity, int validityOffset)
    {
        this.validity = validity;
        this.validityOffset = validityOffset;
    }
}
