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
package io.trino.array;

import io.trino.spi.block.Block;
import io.trino.spi.block.SqlRow;

import java.util.function.ObjLongConsumer;

import static io.airlift.slice.SizeOf.instanceSize;
import static io.trino.array.BlockBigArray.isFlatValueBlock;
import static java.lang.Math.min;

public final class SqlRowBigArray
        extends CompactableBigArray<SqlRow>
{
    private static final int INSTANCE_SIZE = instanceSize(SqlRowBigArray.class);
    private static final int SQL_ROW_INSTANCE_SIZE = instanceSize(SqlRow.class);
    // Allow space for a SqlRow wrapper per surviving row, per-field block headers in the
    // compaction trigger, per-field copied block/arrays/Slice allocations in the batch budget,
    // and temporary buffers allocated while copying surviving positions.
    private static final int ROW_OVERHEAD = 32;
    private static final int FIELD_OVERHEAD = 64;
    private static final int FIELD_COPY_OVERHEAD = 192;
    private static final int BUILDER_OVERHEAD = 512;

    // Reusable callbacks avoid per-call lambda allocations in set().
    private final ObjLongConsumer<Object> removePart = this::removePart;
    private final ObjLongConsumer<Object> addPart = this::addPart;
    // Shared field block bytes tracked in trackedObjects, excluding per-row SqlRow wrappers.
    private long sizeOfShared;
    // Per-field block overhead charged once per unique tracked flat field block for passThreshold().
    // A rare ReferenceCountMap hash collision between a flat and non-flat block can leave bounded drift here.
    private long sizeOfFieldOverhead;
    // Conservative per-row field overhead kept for copyBudget() so any single bucket fits in a batch.
    private long sizeOfPerRowFieldOverhead;
    // Count of flat rows whose individual size satisfies the 4x compaction waste threshold.
    private long compactableRowCount;
    private SqlRow updatingRow;

    public SqlRowBigArray()
    {
        this(null);
    }

    public SqlRowBigArray(SqlRow sqlRow)
    {
        super(sqlRow);
    }

    /**
     * Returns the size of this big array in bytes.
     */
    public long sizeOf()
    {
        return INSTANCE_SIZE + retainedSize();
    }

    /**
     * Returns the element of this big array at specified index. Compaction may replace the
     * original row with an equivalent row backed by smaller field blocks.
     *
     * @param index a position in this big array.
     * @return the element of this big array at the specified position.
     */
    public SqlRow get(long index)
    {
        return array.get(index);
    }

    /**
     * Sets the element of this big array at specified index.
     *
     * @param index a position in this big array.
     */
    public void set(long index, SqlRow value)
    {
        SqlRow previousValue = array.getAndSet(index, value);
        updateCopyEstimate(previousValue, value);
        if (previousValue != null) {
            forEachPart(previousValue, removePart);
        }
        if (value != null) {
            forEachPart(value, addPart);
        }
        recordUpdate(index);
    }

    private void forEachPart(SqlRow row, ObjLongConsumer<Object> consumer)
    {
        updatingRow = row;
        try {
            row.retainedBytesForEachPart(consumer);
        }
        finally {
            updatingRow = null;
        }
    }

    private void updateCopyEstimate(SqlRow previousValue, SqlRow value)
    {
        // Only rows whose fields are flat value blocks have an O(1) copy estimate and bounded copy.
        // Retained size is read linearly here rather than deduplicating repeated field blocks on
        // every set(); duplicate fields can over-count slightly and are deduplicated in indexBacking().
        if (isFlatRow(previousValue)) {
            long rowCopySize = sizeOfRowCopy(previousValue);
            int fieldCount = previousValue.getFieldCount();
            sizeOfCopies -= rowCopySize;
            sizeOfPerRowFieldOverhead -= (long) fieldCount * FIELD_COPY_OVERHEAD;
            if (isWorthCompacting(rowCopySize + (long) fieldCount * FIELD_OVERHEAD, previousValue.getRetainedSizeInBytes() - SQL_ROW_INSTANCE_SIZE)) {
                compactableRowCount--;
            }
        }
        if (isFlatRow(value)) {
            long rowCopySize = sizeOfRowCopy(value);
            int fieldCount = value.getFieldCount();
            sizeOfCopies += rowCopySize;
            sizeOfPerRowFieldOverhead += (long) fieldCount * FIELD_COPY_OVERHEAD;
            if (isWorthCompacting(rowCopySize + (long) fieldCount * FIELD_OVERHEAD, value.getRetainedSizeInBytes() - SQL_ROW_INSTANCE_SIZE)) {
                compactableRowCount++;
            }
        }
    }

    private void removePart(Object object, long size)
    {
        if (updatingRow == object) {
            // track instance size separately as the reference count for an instance is always 1
            sizeOfValues -= size;
            return;
        }
        if (trackedObjects.decrementAndGet(object) == 0) {
            // decrement the size only when it is the last reference
            sizeOfValues -= size;
            sizeOfShared -= size;
            if (object instanceof Block block && isFlatValueBlock(block)) {
                sizeOfFieldOverhead -= FIELD_OVERHEAD;
            }
        }
    }

    private void addPart(Object object, long size)
    {
        if (updatingRow == object) {
            // track instance size separately as the reference count for an instance is always 1
            sizeOfValues += size;
            return;
        }
        if (trackedObjects.incrementAndGet(object) == 1) {
            // increment the size only when it is the first reference
            sizeOfValues += size;
            sizeOfShared += size;
            if (object instanceof Block block && isFlatValueBlock(block)) {
                sizeOfFieldOverhead += FIELD_OVERHEAD;
            }
        }
    }

    @Override
    boolean hasCompactableValues()
    {
        return compactableRowCount > 0 && sizeOfCopies > 0;
    }

    @Override
    long compactableSize()
    {
        return sizeOfShared;
    }

    @Override
    long passThreshold()
    {
        return 4 * (sizeOfCopies + sizeOfFieldOverhead);
    }

    @Override
    long copyBudget()
    {
        // Leave room for temporary position arrays and builder growth as well as the copies.
        // Use the conservative per-row field overhead so any single eligible bucket fits in one batch.
        long conservativeCopies = sizeOfCopies + sizeOfPerRowFieldOverhead;
        return min(MAX_COPY_SIZE, conservativeCopies + (conservativeCopies >> 1) + BUILDER_OVERHEAD);
    }

    @Override
    Object backing(SqlRow row)
    {
        return isFlatRow(row) ? row.getRawFieldBlock(0) : null;
    }

    @Override
    Object indexBacking(SqlRow row)
    {
        Object backing = backing(row);
        if (backing == null || !isWorthCompacting(sizeOfRowCopy(row) + (long) row.getFieldCount() * FIELD_OVERHEAD, sharedRetainedSize(row))) {
            return null;
        }
        return backing;
    }

    @Override
    long compactBucket(BucketIndex index, Object lastBacking, long remaining)
    {
        SqlRow first = null;
        Object backing = null;
        int rowCount = 0;
        long bytes = 0;

        // Re-validate the whole chain: a position may have changed since the index
        // was built, or a second backing may have hashed to the same bucket.
        for (int entry = index.firstEntry(); entry >= 0; entry = index.nextEntry(entry)) {
            SqlRow value = array.get(index.position(entry));
            Object valueBacking = backing(value);
            if (valueBacking == null) {
                continue;
            }
            if (valueBacking != backing) {
                if (valueBacking == lastBacking || !index.hashesToCurrentBucket(valueBacking)) {
                    continue;
                }
                if (backing != null) {
                    return 0;
                }
                first = value;
                backing = valueBacking;
            }
            else if (!hasSameFieldBlocks(first, value)) {
                return 0;
            }
            bytes += value.getSizeInBytes();
            if (bytes > MAX_COPY_SIZE) {
                return 0;
            }
            rowCount++;
        }
        if (backing == null) {
            return 0;
        }

        int fieldCount = first.getFieldCount();
        long compactSize = bytes + (long) rowCount * ROW_OVERHEAD + (long) fieldCount * FIELD_OVERHEAD;
        long copySize = bytes + (long) rowCount * ROW_OVERHEAD + (long) fieldCount * FIELD_COPY_OVERHEAD + (bytes >> 1) + BUILDER_OVERHEAD;
        if (copySize > MAX_COPY_SIZE || !isWorthCompacting(compactSize, sharedRetainedSize(first)) || !canReplaceParts(first, rowCount)) {
            return 0;
        }
        if (copySize > remaining) {
            return copySize;
        }

        // Pack surviving rows sharing the same field blocks into one compact set of field blocks.
        Block[] packedFields = packRows(index, first, backing, rowCount);
        replaceSharedParts(first, packedFields, rowCount);
        installPackedRows(index, backing, packedFields);
        return copySize;
    }

    private Block[] packRows(BucketIndex index, SqlRow first, Object backing, int rowCount)
    {
        int[] positions = null;
        if (rowCount > 1) {
            positions = new int[rowCount];
            int positionIndex = 0;
            for (int entry = index.firstEntry(); entry >= 0; entry = index.nextEntry(entry)) {
                SqlRow value = array.get(index.position(entry));
                if (backing(value) == backing) {
                    positions[positionIndex++] = value.getRawIndex();
                }
            }
        }

        int fieldCount = first.getFieldCount();
        int rawIndex = first.getRawIndex();
        Block[] packedFields = new Block[fieldCount];
        for (int i = 0; i < fieldCount; i++) {
            Block field = first.getRawFieldBlock(i);
            int previousIndex = findPreviousFieldIndex(first, field, i);
            if (previousIndex >= 0) {
                packedFields[i] = packedFields[previousIndex];
            }
            else if (positions == null) {
                packedFields[i] = field.copyRegion(rawIndex, 1);
            }
            else {
                packedFields[i] = field.copyPositions(positions, 0, rowCount);
            }
        }
        return packedFields;
    }

    private void replaceSharedParts(SqlRow oldRow, Block[] newFieldBlocks, int rowCount)
    {
        int fieldCount = oldRow.getFieldCount();
        for (int i = 0; i < fieldCount; i++) {
            Block oldField = oldRow.getRawFieldBlock(i);
            if (trackedObjects.addAndGet(oldField, -rowCount) == 0) {
                long size = oldField.getRetainedSizeInBytes();
                sizeOfValues -= size;
                sizeOfShared -= size;
                sizeOfFieldOverhead -= FIELD_OVERHEAD;
            }
        }
        for (Block newField : newFieldBlocks) {
            if (trackedObjects.addAndGet(newField, rowCount) == rowCount) {
                long size = newField.getRetainedSizeInBytes();
                sizeOfValues += size;
                sizeOfShared += size;
                sizeOfFieldOverhead += FIELD_OVERHEAD;
            }
        }
    }

    private void installPackedRows(BucketIndex index, Object backing, Block[] packedFields)
    {
        int compactedIndex = 0;
        for (int entry = index.firstEntry(); entry >= 0; entry = index.nextEntry(entry)) {
            long position = index.position(entry);
            SqlRow value = array.get(position);
            if (backing(value) == backing) {
                SqlRow compacted = new SqlRow(compactedIndex++, packedFields);
                // Both SqlRow instances have the same INSTANCE_SIZE, so per-row instance
                // sizes cancel without adjusting sizeOfValues.
                array.set(position, compacted);
                updateCopyEstimate(value, compacted);
            }
        }
    }

    private static boolean isFlatRow(SqlRow row)
    {
        if (row == null) {
            return false;
        }
        int fieldCount = row.getFieldCount();
        if (fieldCount == 0) {
            return false;
        }
        for (int i = 0; i < fieldCount; i++) {
            if (!isFlatValueBlock(row.getRawFieldBlock(i))) {
                return false;
            }
        }
        return true;
    }

    private static long sizeOfRowCopy(SqlRow row)
    {
        return row.getSizeInBytes() + ROW_OVERHEAD;
    }

    private static boolean isWorthCompacting(long compactSize, long retainedSize)
    {
        return 4 * compactSize + BUILDER_OVERHEAD < retainedSize;
    }

    private static boolean hasSameFieldBlocks(SqlRow first, SqlRow value)
    {
        int fieldCount = first.getFieldCount();
        if (value.getFieldCount() != fieldCount) {
            return false;
        }
        for (int i = 0; i < fieldCount; i++) {
            if (value.getRawFieldBlock(i) != first.getRawFieldBlock(i)) {
                return false;
            }
        }
        return true;
    }

    private static long sharedRetainedSize(SqlRow row)
    {
        int fieldCount = row.getFieldCount();
        long size = 0;
        for (int i = 0; i < fieldCount; i++) {
            Block field = row.getRawFieldBlock(i);
            if (findPreviousFieldIndex(row, field, i) < 0) {
                size += field.getRetainedSizeInBytes();
            }
        }
        return size;
    }

    private boolean canReplaceParts(SqlRow row, int rowCount)
    {
        int fieldCount = row.getFieldCount();
        int distinctFields = 0;
        for (int i = 0; i < fieldCount; i++) {
            Block field = row.getRawFieldBlock(i);
            if (findPreviousFieldIndex(row, field, i) >= 0) {
                continue;
            }
            distinctFields++;
            int occurrences = 1;
            for (int j = i + 1; j < fieldCount; j++) {
                if (row.getRawFieldBlock(j) == field) {
                    occurrences++;
                }
            }
            // A reference outside this bucket would keep the original storage alive.
            if (trackedObjects.referenceCount(field) != (long) occurrences * rowCount) {
                return false;
            }
        }
        return trackedObjects.canReplaceWithoutResizing(distinctFields);
    }

    private static int findPreviousFieldIndex(SqlRow row, Block field, int currentIndex)
    {
        for (int j = 0; j < currentIndex; j++) {
            if (row.getRawFieldBlock(j) == field) {
                return j;
            }
        }
        return -1;
    }
}
