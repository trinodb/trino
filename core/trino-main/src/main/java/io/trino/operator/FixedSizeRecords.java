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

import io.trino.annotation.UsedByGeneratedCode;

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
import static java.lang.Math.toIntExact;
import static java.util.Objects.checkIndex;

/**
 * Rows of one fixed record size in {@code byte[]} slabs, addressed by a dense row id. Every full slab holds a power of
 * two rows, so a row id maps to its slab with a shift and to its offset with a mask and a multiply. A slab holds at
 * most {@link #MAX_SLAB_BYTES} bytes, unless a single record is larger than that. Slab 0 starts small and grows by
 * 1.5x up to the full slab size, so a small store does not hold half a megabyte. It does no memory accounting:
 * its owner reports {@link #retainedSizeInBytes()}.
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

    private byte[][] slabs = EMPTY_SLABS;
    private int slabCount;
    // rows slab 0 can hold; less than rowsPerSlab while slab 0 is still growing
    private int firstSlabRows;
    private int rowCount;
    // rows that fit in the slabs allocated so far
    private int rowCapacity;
    private long slabsRetainedSizeInBytes;

    public FixedSizeRecords(int recordSize)
    {
        this.recordSize = recordSize;
        this.shift = slabShift(recordSize);
        this.rowsPerSlab = 1 << shift;
        this.mask = rowsPerSlab - 1;
        this.fullSlabLength = multiplyExact(rowsPerSlab, recordSize);
    }

    private FixedSizeRecords(FixedSizeRecords other)
    {
        this.recordSize = other.recordSize;
        this.shift = other.shift;
        this.mask = other.mask;
        this.rowsPerSlab = other.rowsPerSlab;
        this.fullSlabLength = other.fullSlabLength;
        this.slabs = other.slabs.clone();
        for (int i = 0; i < slabs.length; i++) {
            if (slabs[i] != null) {
                slabs[i] = slabs[i].clone();
            }
        }
        this.slabCount = other.slabCount;
        this.firstSlabRows = other.firstSlabRows;
        this.rowCount = other.rowCount;
        this.rowCapacity = other.rowCapacity;
        this.slabsRetainedSizeInBytes = other.slabsRetainedSizeInBytes;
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

    /**
     * The shift that maps a row id to its slab, {@link #slabShift} of the record size.
     */
    @UsedByGeneratedCode
    public int shift()
    {
        return shift;
    }

    /**
     * The mask that maps a row id to its row within its slab.
     */
    @UsedByGeneratedCode
    public int mask()
    {
        return mask;
    }

    public int recordSize()
    {
        return recordSize;
    }

    /**
     * Direct access to the slab array for hot loops; it is replaced when the store grows.
     */
    @UsedByGeneratedCode
    public byte[][] slabs()
    {
        return slabs;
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
     * The most memory that appending {@code count} rows, all at once or one at a time, takes in addition to
     * {@link #retainedSizeInBytes()}, with slab 0 counted before and after it grows.
     */
    public long getMaxGrowthSizeInBytes(int count)
    {
        long newRowCount = (long) rowCount + count;
        if (newRowCount <= rowCapacity) {
            return 0;
        }
        long growth = 0;
        // slab 0 grows by half, so it can get that much more room than the rows need
        long newFirstSlabRows = min(rowsPerSlab, max(MIN_FIRST_SLAB_ROWS, newRowCount + (newRowCount >> 1)));
        if (newFirstSlabRows > firstSlabRows) {
            growth = sizeOfByteArray(toIntExact(newFirstSlabRows * recordSize));
        }
        long neededSlabs = (newRowCount + rowsPerSlab - 1) >>> shift;
        return growth + max(0, neededSlabs - max(slabCount, 1)) * sizeOfByteArray(fullSlabLength);
    }

    /**
     * Appends one zeroed row and returns its row id.
     */
    public int appendRow()
    {
        int row = rowCount;
        if (row < rowCapacity) {
            rowCount = row + 1;
            return row;
        }
        return appendRows(1);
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
        long newRowCount = (long) rowCount + count;
        // leave room for a whole last slab, so every row it can hold has an int row id
        checkState(newRowCount <= Integer.MAX_VALUE - rowsPerSlab, "too many rows: %s", newRowCount);
        int neededSlabs = (int) ((newRowCount + rowsPerSlab - 1) >>> shift);
        if (neededSlabs > slabs.length) {
            slabs = Arrays.copyOf(slabs, max(neededSlabs, slabs.length * 2));
        }
        if (firstSlabRows < rowsPerSlab) {
            int neededFirstRows = (int) min(newRowCount, rowsPerSlab);
            if (neededFirstRows > firstSlabRows) {
                int grownRows = max(MIN_FIRST_SLAB_ROWS, firstSlabRows + (firstSlabRows >> 1));
                growFirstSlab(min(rowsPerSlab, max(neededFirstRows, grownRows)));
            }
        }
        while (slabCount < neededSlabs) {
            byte[] slab = new byte[fullSlabLength];
            slabs[slabCount++] = slab;
            slabsRetainedSizeInBytes = addExact(slabsRetainedSizeInBytes, sizeOfByteArray(slab.length));
        }
        rowCapacity = slabCount == 1 ? firstSlabRows : slabCount << shift;
        int firstRow = rowCount;
        rowCount = (int) newRowCount;
        return firstRow;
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
     * Drops one slab, for an owner that is done with its rows and appends no more. The other rows keep their row ids.
     * A slab can be dropped only once.
     */
    public void releaseSlab(int slabIndex)
    {
        checkIndex(slabIndex, slabCount);
        byte[] slab = slabs[slabIndex];
        checkState(slab != null, "slab already released: %s", slabIndex);
        slabs[slabIndex] = null;
        slabsRetainedSizeInBytes -= sizeOfByteArray(slab.length);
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
        rowCapacity = 0;
        slabsRetainedSizeInBytes = 0;
    }

    public FixedSizeRecords copy()
    {
        return new FixedSizeRecords(this);
    }
}
