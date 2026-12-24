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

import java.util.Arrays;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOfByteArray;
import static io.airlift.slice.SizeOf.sizeOfObjectArray;
import static java.lang.Math.addExact;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.lang.Math.multiplyExact;
import static java.util.Objects.checkIndex;
import static java.util.Objects.requireNonNull;

/**
 * Rows of one fixed record size in {@code byte[]} slabs, addressed by a dense row id. Every full slab holds a power of
 * two rows, so a row id maps to its slab with a shift and to its offset with a mask and a multiply. A slab holds at
 * most {@link #MAX_SLAB_BYTES} bytes, unless a single record is larger than that. Slab 0 starts small and grows by
 * 1.5x up to the full slab size, so a small store does not hold half a megabyte. It does no memory accounting:
 * its owner reports {@link #retainedSizeInBytes()}, and can ask {@link #bytesRequiredToAppend} before it appends.
 * Rows hold no absolute addresses, so slabs can be written out raw and adopted again with {@link #fromSlabs}.
 */
public final class FixedSizeRecords
{
    private static final int INSTANCE_SIZE = instanceSize(FixedSizeRecords.class);

    // with the 16 B array header, an array of at most this many bytes stays below G1's humongous threshold of half a
    // region, even with the smallest region size of 1 MiB
    public static final int MAX_SLAB_BYTES = 512 * 1024 - 64;
    private static final int MIN_FIRST_SLAB_ROWS = 64;
    private static final byte[][] EMPTY_SLABS = new byte[0][];

    private final int recordSize;
    private final int shift;
    private final int mask;
    private final int rowsPerSlab;
    private final int fullSlabLength;
    // rows slab 0 starts with
    private final int initialRows;

    private byte[][] slabs = EMPTY_SLABS;
    private int slabCount;
    // rows slab 0 can hold; less than rowsPerSlab while slab 0 is still growing
    private int firstSlabRows;
    private int rowCount;
    private long slabsRetainedSizeInBytes;

    public FixedSizeRecords(int recordSize)
    {
        this(recordSize, 0);
    }

    /**
     * A store whose slab 0 starts with room for {@code expectedRows} rows, up to a full slab.
     */
    public FixedSizeRecords(int recordSize, int expectedRows)
    {
        checkArgument(expectedRows >= 0, "expectedRows is negative: %s", expectedRows);
        this.recordSize = recordSize;
        this.shift = slabShift(recordSize);
        this.rowsPerSlab = 1 << shift;
        this.mask = rowsPerSlab - 1;
        this.fullSlabLength = multiplyExact(rowsPerSlab, recordSize);
        this.initialRows = min(rowsPerSlab, max(MIN_FIRST_SLAB_ROWS, expectedRows));
    }

    /**
     * Adopts slabs the caller materialized, for example reloaded from a spill, holding {@code rowCount} rows: every
     * slab full size, except that a single slab may hold just the rows.
     */
    public static FixedSizeRecords fromSlabs(int recordSize, byte[][] slabs, int rowCount)
    {
        requireNonNull(slabs, "slabs is null");
        checkArgument(rowCount >= 0, "rowCount is negative: %s", rowCount);
        FixedSizeRecords records = new FixedSizeRecords(recordSize, rowCount);
        checkArgument(slabs.length == (int) ((rowCount + (long) records.mask) >>> records.shift), "%s slabs for %s rows", slabs.length, rowCount);
        long slabsRetainedSizeInBytes = 0;
        for (int slabIndex = 0; slabIndex < slabs.length; slabIndex++) {
            byte[] slab = requireNonNull(slabs[slabIndex], "slab is null");
            if (slabs.length == 1) {
                checkArgument(slab.length % recordSize == 0 && slab.length <= records.fullSlabLength, "slab length %s does not hold whole rows of %s bytes", slab.length, recordSize);
                checkArgument(slab.length / recordSize >= rowCount, "slab holds %s rows, not %s", slab.length / recordSize, rowCount);
            }
            else {
                checkArgument(slab.length == records.fullSlabLength, "slab %s is not full size", slabIndex);
            }
            slabsRetainedSizeInBytes = addExact(slabsRetainedSizeInBytes, sizeOfByteArray(slab.length));
        }
        records.slabs = slabs.length == 0 ? EMPTY_SLABS : slabs;
        records.slabCount = slabs.length;
        records.firstSlabRows = slabs.length == 0 ? 0 : slabs[0].length / recordSize;
        records.rowCount = rowCount;
        records.slabsRetainedSizeInBytes = slabsRetainedSizeInBytes;
        return records;
    }

    /**
     * The shift that maps the row id of a row of {@code recordSize} bytes to its slab: a full slab holds the largest
     * power of two rows that fits in {@link #MAX_SLAB_BYTES}, or one row when a row is larger than that.
     */
    public static int slabShift(int recordSize)
    {
        checkArgument(recordSize > 0, "recordSize must be positive: %s", recordSize);
        return 31 - Integer.numberOfLeadingZeros(max(1, MAX_SLAB_BYTES / recordSize));
    }

    public int recordSize()
    {
        return recordSize;
    }

    public int rowsPerSlab()
    {
        return rowsPerSlab;
    }

    public int rowCount()
    {
        return rowCount;
    }

    public int slabCount()
    {
        return slabCount;
    }

    /**
     * The shift that maps a row id to its slab.
     */
    public int shift()
    {
        return shift;
    }

    /**
     * The mask that maps a row id to its row within its slab.
     */
    public int mask()
    {
        return mask;
    }

    /**
     * Direct access to the slab array for hot loops; it is replaced when the store grows.
     */
    public byte[][] slabs()
    {
        return slabs;
    }

    /**
     * Bytes of slab {@code slabIndex} that hold rows; the rest of the slab is unused.
     */
    public int usedBytes(int slabIndex)
    {
        checkIndex(slabIndex, slabCount);
        return (int) min(slabs[slabIndex].length, (long) (rowCount - (slabIndex << shift)) * recordSize);
    }

    public byte[] slab(int row)
    {
        return slabs[row >>> shift];
    }

    public int offset(int row)
    {
        return (row & mask) * recordSize;
    }

    public long retainedSizeInBytes()
    {
        if (slabs.length == 0) {
            return INSTANCE_SIZE;
        }
        return INSTANCE_SIZE + slabsRetainedSizeInBytes + sizeOfObjectArray(slabs.length);
    }

    /**
     * The bytes {@link #appendRows} allocates to append {@code count} rows: a grown slab array, a grown slab 0 and new
     * full slabs, without the arrays they replace. Changes nothing.
     */
    public long bytesRequiredToAppend(int count)
    {
        checkArgument(count >= 0, "count is negative: %s", count);
        if (count == 0) {
            return 0;
        }
        long newRowCount = checkedNewRowCount(count);
        int neededSlabs = neededSlabs(newRowCount);
        long bytes = 0;
        if (neededSlabs > slabs.length) {
            bytes = sizeOfObjectArray(grownSlabsLength(neededSlabs));
        }
        int fullSlabStart = slabCount;
        int newFirstRows = grownFirstSlabRows(newRowCount);
        if (newFirstRows > firstSlabRows) {
            bytes = addExact(bytes, sizeOfByteArray(multiplyExact(newFirstRows, recordSize)));
            fullSlabStart = max(slabCount, 1);
        }
        return addExact(bytes, multiplyExact((long) max(0, neededSlabs - fullSlabStart), sizeOfByteArray(fullSlabLength)));
    }

    /**
     * Appends {@code count} zeroed rows and returns the row id of the first.
     */
    public int appendRows(int count)
    {
        checkArgument(count >= 0, "count is negative: %s", count);
        if (count == 0) {
            return rowCount;
        }
        long newRowCount = checkedNewRowCount(count);
        int neededSlabs = neededSlabs(newRowCount);
        if (neededSlabs > slabs.length) {
            slabs = Arrays.copyOf(slabs, grownSlabsLength(neededSlabs));
        }
        int newFirstRows = grownFirstSlabRows(newRowCount);
        if (newFirstRows > firstSlabRows) {
            growFirstSlab(newFirstRows);
        }
        while (slabCount < neededSlabs) {
            byte[] slab = new byte[fullSlabLength];
            slabs[slabCount++] = slab;
            slabsRetainedSizeInBytes = addExact(slabsRetainedSizeInBytes, sizeOfByteArray(slab.length));
        }
        int firstRow = rowCount;
        rowCount = (int) newRowCount;
        return firstRow;
    }

    private long checkedNewRowCount(int count)
    {
        long newRowCount = (long) rowCount + count;
        // leave room for a whole last slab, so every row it can hold has an int row id
        checkState(newRowCount <= Integer.MAX_VALUE - rowsPerSlab, "too many rows: %s", newRowCount);
        return newRowCount;
    }

    private int neededSlabs(long newRowCount)
    {
        return (int) ((newRowCount + rowsPerSlab - 1) >>> shift);
    }

    private int grownSlabsLength(int neededSlabs)
    {
        return max(neededSlabs, slabs.length * 2);
    }

    /**
     * The rows slab 0 holds once the store holds {@code newRowCount} rows: unchanged while it has room, else grown by
     * 1.5x, or to the rows needed, up to a full slab.
     */
    private int grownFirstSlabRows(long newRowCount)
    {
        int neededFirstRows = (int) min(newRowCount, rowsPerSlab);
        if (neededFirstRows <= firstSlabRows) {
            return firstSlabRows;
        }
        int grownRows = max(initialRows, firstSlabRows + (firstSlabRows >> 1));
        return min(rowsPerSlab, max(neededFirstRows, grownRows));
    }

    private void growFirstSlab(int newFirstRows)
    {
        byte[] oldFirst = slabs[0];
        int newLength = multiplyExact(newFirstRows, recordSize);
        byte[] newFirst;
        if (oldFirst == null) {
            newFirst = new byte[newLength];
        }
        else {
            newFirst = Arrays.copyOf(oldFirst, newLength);
            slabsRetainedSizeInBytes -= sizeOfByteArray(oldFirst.length);
        }
        slabs[0] = newFirst;
        slabsRetainedSizeInBytes = addExact(slabsRetainedSizeInBytes, sizeOfByteArray(newLength));
        firstSlabRows = newFirstRows;
        slabCount = max(slabCount, 1);
    }

    /**
     * Drops slab {@code slabIndex}, whose rows are no longer needed; reading them afterward fails.
     */
    public void freeSlab(int slabIndex)
    {
        byte[] slab = slabs[slabIndex];
        if (slab != null) {
            slabs[slabIndex] = null;
            slabsRetainedSizeInBytes -= sizeOfByteArray(slab.length);
        }
    }

    /**
     * Drops every slab and the slab array.
     */
    public void release()
    {
        slabs = EMPTY_SLABS;
        slabCount = 0;
        firstSlabRows = 0;
        rowCount = 0;
        slabsRetainedSizeInBytes = 0;
    }
}
