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
package io.trino.plugin.iceberg.delete;

import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.connector.SourcePage;
import org.roaringbitmap.IntConsumer;
import org.roaringbitmap.RoaringBitmap;

import java.io.IOException;
import java.util.Arrays;
import java.util.Optional;
import java.util.function.LongConsumer;
import java.util.zip.CRC32;

import static com.google.common.base.Preconditions.checkArgument;
import static io.airlift.slice.SizeOf.SIZE_OF_LONG;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOfObjectArray;
import static io.trino.plugin.iceberg.IcebergErrorCode.ICEBERG_BAD_DATA;
import static io.trino.plugin.iceberg.IcebergErrorCode.ICEBERG_DELETION_VECTOR_TOO_LARGE;
import static io.trino.spi.type.BigintType.BIGINT;

public final class DeletionVector
{
    private static final int INSTANCE_SIZE = instanceSize(DeletionVector.class);
    private static final int MAGIC_LE = 0x64_39_D3_D1;
    private static final int LENGTH_SIZE_BYTES = 4;
    private static final int CRC_SIZE_BYTES = 4;

    private final int bitmapCount;
    private final RoaringBitmap[] deletedRows;

    private DeletionVector(int bitmapCount, RoaringBitmap[] deletedRows)
    {
        this.bitmapCount = bitmapCount;
        checkArgument(bitmapCount > 0, "bitmapCount must be positive");
        this.deletedRows = deletedRows;
    }

    public boolean isRowDeleted(long filePos)
    {
        int key = key(filePos);
        if (key >= deletedRows.length) {
            return false;
        }
        RoaringBitmap deletedRow = deletedRows[key];
        return deletedRow != null && deletedRow.contains(low(filePos));
    }

    /**
     * Creates a filter that removes the deleted rows of a page, reading the file position of each row from the given channel.
     */
    public PageFilter createPageFilter(int filePositionChannel)
    {
        return new DeletionVectorPageFilter(this, filePositionChannel);
    }

    /**
     * Returns true if the file positions [first, last] share a bitmap that contains all of them.
     * The caller must have found a deleted row in [first, last], so the bitmap of a shared key exists.
     */
    private boolean isEveryRowDeleted(long first, long last)
    {
        int key = key(first);
        return key == key(last) && deletedRows[key].contains(Integer.toUnsignedLong(low(first)), Integer.toUnsignedLong(low(last)) + 1);
    }

    public void forEachDeletedRow(LongConsumer consumer)
    {
        for (int key = 0; key < deletedRows.length; key++) {
            RoaringBitmap bitmap = deletedRows[key];
            if (bitmap != null && !bitmap.isEmpty()) {
                bitmap.forEach(intToLongAdapter(key, consumer));
            }
        }
    }

    private static IntConsumer intToLongAdapter(int keyHigh, LongConsumer consumer)
    {
        return keyLow -> consumer.accept(filePosition(keyHigh, keyLow));
    }

    public Slice serialize()
    {
        // NOTE: the deletion vector randomly mixes big-endian and little-endian integers, so be very careful in this code

        // optimize bitmaps for more compact serialization
        for (RoaringBitmap bitmap : deletedRows) {
            if (bitmap != null) {
                bitmap.runOptimize();
            }
        }

        // calculate bodyLength
        int bodyLength = serializedSizeInBytes();

        // allocate slice
        Slice slice = Slices.allocate(LENGTH_SIZE_BYTES + bodyLength + CRC_SIZE_BYTES);
        int offset = 0;

        // write bodyLength
        slice.setInt(offset, Integer.reverseBytes(bodyLength));
        offset += Integer.BYTES;

        // write magic number
        slice.setInt(offset, MAGIC_LE);
        offset += Integer.BYTES;

        // write bitmaps
        slice.setLong(offset, bitmapCount);
        offset += SIZE_OF_LONG;
        for (int key = 0; key < deletedRows.length; key++) {
            RoaringBitmap bitmap = deletedRows[key];
            if (bitmap != null && !bitmap.isEmpty()) {
                // write key
                slice.setInt(offset, key);
                offset += Integer.BYTES;

                // write bitmap
                int serializedSize = bitmap.serializedSizeInBytes();
                bitmap.serialize(slice.slice(offset, serializedSize).toByteBuffer());
                offset += serializedSize;
            }
        }

        // write checksum
        slice.setInt(offset, Integer.reverseBytes(crc32(slice, LENGTH_SIZE_BYTES, bodyLength)));

        return slice;
    }

    private static int crc32(Slice data, int offset, int length)
    {
        CRC32 crc = new CRC32();
        crc.update(data.byteArray(), data.byteArrayOffset() + offset, length);
        return (int) crc.getValue();
    }

    private int serializedSizeInBytes()
    {
        long size = Integer.BYTES; // magic number
        size += SIZE_OF_LONG; // bitmap count
        for (RoaringBitmap bitmap : deletedRows) {
            if (bitmap != null && !bitmap.isEmpty()) {
                size += Integer.BYTES; // key
                size += bitmap.serializedSizeInBytes(); // bitmap
            }
        }
        long bufferSize = LENGTH_SIZE_BYTES + size + CRC_SIZE_BYTES;
        if (bufferSize > Integer.MAX_VALUE) {
            throw new TrinoException(ICEBERG_DELETION_VECTOR_TOO_LARGE, "Can't serialize deletion vector > 2GB");
        }
        return (int) size;
    }

    public long cardinality()
    {
        long cardinality = 0L;
        for (RoaringBitmap bitmap : deletedRows) {
            if (bitmap != null) {
                cardinality += bitmap.getLongCardinality();
            }
        }
        return cardinality;
    }

    public long retainedSizeInBytes()
    {
        return INSTANCE_SIZE + retainedSizeInBytes(deletedRows);
    }

    private static long retainedSizeInBytes(RoaringBitmap[] deletedRows)
    {
        long size = sizeOfObjectArray(deletedRows.length);
        for (RoaringBitmap bitmap : deletedRows) {
            if (bitmap != null) {
                size += bitmap.getLongSizeInBytes();
            }
        }
        return size;
    }

    private static int key(long pos)
    {
        return (int) (pos >>> 32);
    }

    private static int low(long pos)
    {
        return (int) pos;
    }

    private static long filePosition(int key, int low)
    {
        return (((long) key) << 32) | Integer.toUnsignedLong(low);
    }

    /**
     * Removes the deleted rows of a page. When no row in the span of the file positions is deleted, the positions are
     * returned unchanged, and when every row in a span within one bitmap is deleted, no positions are returned;
     * otherwise each row is checked.
     */
    private static final class DeletionVectorPageFilter
            implements PageFilter
    {
        private final DeletionVector deletionVector;
        private final int filePositionChannel;

        DeletionVectorPageFilter(DeletionVector deletionVector, int filePositionChannel)
        {
            this.deletionVector = deletionVector;
            this.filePositionChannel = filePositionChannel;
        }

        @Override
        public Positions filterPositions(SourcePage page, Positions positions)
        {
            if (positions.isEmpty()) {
                return positions;
            }
            Block block = page.getBlock(filePositionChannel);
            if (!(block instanceof LongArrayBlock longArrayBlock)) {
                return positions.filter(position -> !deletionVector.isRowDeleted(BIGINT.getLong(block, position)));
            }
            long[] filePositions = longArrayBlock.getRawValues();
            int offset = longArrayBlock.getRawValuesOffset();

            long first = filePositions[offset + positions.position(0)];
            long last = first;
            for (int i = 1; i < positions.size(); i++) {
                long filePosition = filePositions[offset + positions.position(i)];
                if (filePosition <= last) {
                    return positions.filter(position -> !deletionVector.isRowDeleted(filePositions[offset + position]));
                }
                last = filePosition;
            }

            DeletedRowCursor cursor = new DeletedRowCursor(deletionVector.deletedRows, first);
            if (cursor.exhausted || cursor.nextDeletedRow > last) {
                return positions;
            }
            if (deletionVector.isEveryRowDeleted(first, last)) {
                return Positions.empty();
            }
            // the positions are tested in order, so the cursor only moves forward
            return positions.filter(position -> !cursor.isRowDeleted(filePositions[offset + position]));
        }
    }

    /**
     * Walks the deleted rows forward from a file position, for checking rows in ascending file position order.
     */
    private static final class DeletedRowCursor
    {
        private final RoaringBitmap[] deletedRows;
        // the first deleted row at or after the furthest file position checked, while one remains
        private long nextDeletedRow;
        private boolean exhausted;

        DeletedRowCursor(RoaringBitmap[] deletedRows, long start)
        {
            this.deletedRows = deletedRows;
            advanceTo(start);
        }

        /**
         * Returns true if the row is deleted. Each file position must be greater than the one checked before it,
         * and at or after the start.
         */
        boolean isRowDeleted(long filePosition)
        {
            if (filePosition < nextDeletedRow) {
                return false;
            }
            if (filePosition > nextDeletedRow) {
                advanceTo(filePosition);
            }
            return !exhausted && filePosition == nextDeletedRow;
        }

        private void advanceTo(long filePosition)
        {
            int low = low(filePosition);
            for (int key = key(filePosition); key < deletedRows.length; key++) {
                RoaringBitmap bitmap = deletedRows[key];
                if (bitmap != null) {
                    // an unsigned low value, or -1 when no row at or after low is deleted in the key
                    long nextLow = bitmap.nextValue(low);
                    if (nextLow >= 0) {
                        nextDeletedRow = filePosition(key, (int) nextLow);
                        return;
                    }
                }
                low = 0;
            }
            // no row at or after this file position is deleted
            exhausted = true;
            nextDeletedRow = Long.MAX_VALUE;
        }
    }

    public static Builder builder()
    {
        return new Builder();
    }

    public static final class Builder
    {
        private static final int INSTANCE_SIZE = instanceSize(Builder.class);

        private int bitmapCount;
        private RoaringBitmap[] deletedRows = new RoaringBitmap[0];

        public Builder deserialize(Slice data)
        {
            // NOTE: the deletion vector randomly mixes big-endian and little-endian integers, so be very careful in this code

            int offset = 0;

            // read and validate length
            int length = Integer.reverseBytes(data.getInt(offset));
            offset += Integer.BYTES;
            long expectedLength = data.length() - LENGTH_SIZE_BYTES - CRC_SIZE_BYTES;
            checkArgument(length == expectedLength, "Invalid bitmap data length: %s, expected %s", length, expectedLength);

            // verify checksum before processing data
            int crcOffset = LENGTH_SIZE_BYTES + length;
            checkArgument(crc32(data, LENGTH_SIZE_BYTES, length) == Integer.reverseBytes(data.getInt(crcOffset)), "Invalid CRC");

            // read and validate magic number
            int magicNumber = data.getInt(offset);
            offset += Integer.BYTES;
            checkArgument(magicNumber == MAGIC_LE, "Invalid magic number: %s", magicNumber);

            // read bitmaps
            long bitmapCount = data.getLong(offset);
            offset += SIZE_OF_LONG;
            checkArgument(bitmapCount >= 0 && bitmapCount <= Integer.MAX_VALUE, "Invalid bitmap count: %s", bitmapCount);
            int lastKey = -1;
            for (int i = 0; i < bitmapCount; i++) {
                // bitmaps are stored as key-value pairs where the
                // key is the high 32 bits of the file position
                // and the value is a roaring bitmap of low 32 bits
                int key = data.getInt(offset);
                offset += Integer.BYTES;

                checkArgument(key >= 0, "Invalid unsigned key: %s", key);
                checkArgument(key <= Integer.MAX_VALUE - 1, "Key is too large: %s", key);
                checkArgument(key > lastKey, "Keys must be sorted in ascending order");

                RoaringBitmap bitmap = new RoaringBitmap();
                try {
                    bitmap.deserialize(data.slice(offset, data.length() - offset).toByteBuffer().asReadOnlyBuffer());
                }
                catch (IOException e) {
                    throw new TrinoException(ICEBERG_BAD_DATA, "Failed to deserialize deletion vector bitmap for key: " + key, e);
                }
                offset += bitmap.serializedSizeInBytes();
                checkArgument(offset <= crcOffset, "Bitmap deserialization read past data boundary");

                RoaringBitmap existing = getOrCreateBitmap(key);
                existing.or(bitmap);

                lastKey = key;
            }

            return this;
        }

        public Builder add(long pos)
        {
            getOrCreateBitmap(key(pos)).add(low(pos));
            return this;
        }

        public Builder addAll(DeletionVector deletionVector)
        {
            return addAll(deletionVector.deletedRows);
        }

        public Builder addAll(Builder other)
        {
            return addAll(other.deletedRows);
        }

        private Builder addAll(RoaringBitmap[] deletedRows)
        {
            for (int key = 0; key < deletedRows.length; key++) {
                RoaringBitmap bitmap = deletedRows[key];
                if (bitmap != null && !bitmap.isEmpty()) {
                    getOrCreateBitmap(key).or(bitmap);
                }
            }
            return this;
        }

        private RoaringBitmap getOrCreateBitmap(int key)
        {
            if (key >= deletedRows.length) {
                deletedRows = Arrays.copyOf(deletedRows, key + 1);
            }
            RoaringBitmap bitmap = deletedRows[key];
            if (bitmap == null) {
                bitmap = new RoaringBitmap();
                deletedRows[key] = bitmap;
                bitmapCount++;
            }
            return bitmap;
        }

        public long retainedSizeInBytes()
        {
            return INSTANCE_SIZE + DeletionVector.retainedSizeInBytes(deletedRows);
        }

        public Optional<DeletionVector> build()
        {
            if (bitmapCount == 0) {
                return Optional.empty();
            }
            return Optional.of(new DeletionVector(bitmapCount, deletedRows));
        }
    }
}
