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
package io.trino.execution.v2.join;

import io.airlift.slice.Slices;
import io.trino.operator.FixedSizeRecords;
import io.trino.spi.block.Bitmap;
import io.trino.spi.block.Block;
import io.trino.spi.block.IntArrayBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.VariableWidthBlock;
import jakarta.annotation.Nullable;

import java.util.Arrays;
import java.util.Optional;
import java.util.stream.IntStream;

import static com.google.common.base.Preconditions.checkArgument;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static io.airlift.slice.SizeOf.sizeOfObjectArray;
import static io.trino.execution.v2.join.JoinRowFormat.INT_HANDLE;
import static io.trino.execution.v2.join.JoinRowFormat.LONG_HANDLE;
import static io.trino.execution.v2.join.JoinRowFormat.MAX_SHORT_FLAT_LENGTH;
import static io.trino.execution.v2.join.JoinVariableWidthData.packedChunkIndex;
import static io.trino.execution.v2.join.JoinVariableWidthData.packedOffset;
import static java.lang.Math.ceilDiv;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.util.Objects.requireNonNull;

/**
 * Copies the output columns of build rows into new blocks, one column at a time, for the tables of a join that share one
 * packed record format. The value arrays are allocated once per page. Each pass over the rows does little work per row, so
 * the cache misses of many rows overlap. The values of a row's variable-width columns lie side by side in the row's entry,
 * so those columns take turns every {@code TILE_ROWS} rows, while the entry is still in the cache.
 */
public final class ColumnarGather
{
    private static final int INSTANCE_SIZE = instanceSize(ColumnarGather.class);
    private static final int PARTITION_SHIFT = Integer.SIZE;
    // Rows whose variable-width columns are read one after the other, few enough that their entries stay in the L1 cache.
    // A multiple of the bits in a word of validity.
    private static final int TILE_ROWS = 256;
    // Values up to this long are copied as words, which may run past the end of the value
    private static final int WORD_COPY_BYTES = 4 * Long.BYTES;
    private static final byte[] EMPTY_CHUNK = new byte[0];

    private final JoinRowFormat format;
    private final int slabShift;
    private final int slabMask;
    private final int recordSize;
    // The record slabs of all tables, those of one table from firstSlabs[partition] on
    private final byte[][] slabs;
    private final int[] firstSlabs;
    // The variable-width chunks of all tables, those of one table from firstChunks[partition] on
    private final byte[][] chunks;
    private final int[] firstChunks;
    // The stored variable-width columns up to the last one that is an output, in the order of their values in an entry
    private final int[] variableColumns;
    private final int outputFixedBytes;

    /**
     * Whether the output columns of tables with this format can be copied a column at a time.
     */
    public static boolean supports(JoinRowFormat format)
    {
        return format.packed() && !format.widePointer();
    }

    /**
     * Gathers from tables that, where they have rows, share the record layout of {@code format}. The caller reserves
     * {@link #retainedBytes} first. The result refers to the slabs and chunks the tables have now, so it must not outlive
     * any of them.
     */
    public static ColumnarGather create(JoinRowFormat format, UnchainedJoinTable[] tables)
    {
        checkArgument(supports(format), "format is not supported");
        int[] firstSlabs = new int[tables.length];
        int[] firstChunks = new int[tables.length];
        int slabCount = 0;
        int chunkCount = 0;
        for (int partition = 0; partition < tables.length; partition++) {
            firstSlabs[partition] = slabCount;
            firstChunks[partition] = chunkCount;
            if (hasRows(tables[partition])) {
                checkArgument(format.sameRecordLayout(tables[partition].format()), "table has another record layout");
                slabCount += tables[partition].records().slabCount();
                chunkCount += tables[partition].variableData().chunkCount();
            }
        }
        byte[][] slabs = new byte[slabCount][];
        // A table whose variable-width values are all NULL or empty has no chunks, but its rows still point at its first
        // one. The extra empty chunk at the end makes that a valid index even for the last table.
        byte[][] chunks = new byte[chunkCount + 1][];
        chunks[chunkCount] = EMPTY_CHUNK;
        for (int partition = 0; partition < tables.length; partition++) {
            if (hasRows(tables[partition])) {
                System.arraycopy(tables[partition].records().slabs(), 0, slabs, firstSlabs[partition], tables[partition].records().slabCount());
                System.arraycopy(tables[partition].variableData().chunks(), 0, chunks, firstChunks[partition], tables[partition].variableData().chunkCount());
            }
        }
        return new ColumnarGather(format, slabs, firstSlabs, chunks, firstChunks);
    }

    /**
     * Bytes {@link #create} allocates for these tables. The slabs and chunks stay charged to the tables' owner.
     */
    public static long retainedBytes(UnchainedJoinTable[] tables)
    {
        int slabCount = 0;
        int chunkCount = 0;
        for (UnchainedJoinTable table : tables) {
            if (hasRows(table)) {
                slabCount += table.records().slabCount();
                chunkCount += table.variableData().chunkCount();
            }
        }
        return INSTANCE_SIZE + 2 * sizeOfIntArray(tables.length) + sizeOfObjectArray(slabCount) + sizeOfObjectArray(chunkCount + 1);
    }

    private static boolean hasRows(@Nullable UnchainedJoinTable table)
    {
        return table != null && table.rowCount() > 0;
    }

    private ColumnarGather(JoinRowFormat format, byte[][] slabs, int[] firstSlabs, byte[][] chunks, int[] firstChunks)
    {
        this.format = requireNonNull(format, "format is null");
        this.recordSize = format.recordSize();
        this.slabShift = FixedSizeRecords.slabShift(recordSize);
        this.slabMask = (1 << slabShift) - 1;
        this.slabs = slabs;
        this.firstSlabs = firstSlabs;
        this.chunks = chunks;
        this.firstChunks = firstChunks;
        int lastOutput = -1;
        for (int column = 0; column < format.storedColumnCount(); column++) {
            if (format.isVariableWidth(column) && format.outputTargets(column).length > 0) {
                lastOutput = column;
            }
        }
        this.variableColumns = IntStream.rangeClosed(0, lastOutput)
                .filter(format::isVariableWidth)
                .toArray();
        this.outputFixedBytes = format.outputFixedBytes();
    }

    /**
     * Copies the output columns of the first {@code count} of {@code rows} to {@code result}, and leaves the element of a
     * column whose values are all NULL unset. No row may be {@link UnchainedJoinTable#NO_ROW}. Stops early after the row
     * that brings the copied values to {@code maxBytes}. Returns the number of rows copied.
     */
    public int gather(long[] rows, int count, long maxBytes, Scratch scratch, Block[] result)
    {
        checkArgument(result.length == format.outputChannelCount(), "result does not match the output columns");
        count = (int) min(count, ceilDiv(maxBytes, max(1, outputFixedBytes)));
        checkArgument(count <= scratch.capacity(), "scratch is too small");
        if (variableColumns.length > 0) {
            count = gatherVariableWidth(rows, count, maxBytes, scratch, result);
        }
        else {
            locate(rows, 0, count, scratch);
        }
        for (int column = 0; column < format.storedColumnCount(); column++) {
            int[] targets = format.outputTargets(column);
            if (targets.length > 0 && !format.isVariableWidth(column)) {
                Block block = gatherFixedWidth(column, count, scratch);
                for (int target : targets) {
                    result[target] = block;
                }
            }
        }
        return count;
    }

    // Finds where the records and entries of rows[from .. to) are
    private void locate(long[] rows, int from, int to, Scratch scratch)
    {
        if (format.outputNeedsRecordSlab()) {
            locateRecords(rows, from, to, scratch);
        }
        if (format.overflow() || format.outputHasVariableWidth()) {
            locateEntries(rows, from, to, scratch);
        }
    }

    private void locateRecords(long[] rows, int from, int to, Scratch scratch)
    {
        int[] recordSlabs = scratch.recordSlabs;
        int[] recordOffsets = scratch.recordOffsets;
        int[] firstSlabs = this.firstSlabs;
        int slabShift = this.slabShift;
        int slabMask = this.slabMask;
        int recordSize = this.recordSize;
        for (int i = from; i < to; i++) {
            long row = rows[i];
            int localRow = (int) row;
            recordSlabs[i] = firstSlabs[(int) (row >>> PARTITION_SHIFT)] + (localRow >>> slabShift);
            recordOffsets[i] = (localRow & slabMask) * recordSize;
        }
    }

    private void locateEntries(long[] rows, int from, int to, Scratch scratch)
    {
        int[] entryChunks = scratch.entryChunks;
        int[] entryOffsets = scratch.entryOffsets;
        int pointerOffset = format.variableWidthPointerOffset();
        int slabShift = this.slabShift;
        int slabMask = this.slabMask;
        for (int i = from; i < to; i++) {
            long row = rows[i];
            int localRow = (int) row;
            byte[] slab = slabs[firstSlabs[(int) (row >>> PARTITION_SHIFT)] + (localRow >>> slabShift)];
            entryOffsets[i] = (int) INT_HANDLE.get(slab, (localRow & slabMask) * recordSize + pointerOffset);
        }
        for (int i = from; i < to; i++) {
            int pointer = entryOffsets[i];
            entryChunks[i] = firstChunks[(int) (rows[i] >>> PARTITION_SHIFT)] + packedChunkIndex(pointer);
            entryOffsets[i] = packedOffset(pointer);
        }
    }

    // Reads the lengths of all rows before it copies a value, so that each value array is allocated once. In both passes the
    // columns take turns every TILE_ROWS rows, while a row's entry is still in the cache. Returns the number of rows copied.
    private int gatherVariableWidth(long[] rows, int count, long maxBytes, Scratch scratch, Block[] result)
    {
        int[][] offsets = new int[variableColumns.length][count + 1];
        long[][] validity = new long[variableColumns.length][];
        for (int from = 0; from < count; from += TILE_ROWS) {
            int to = min(count, from + TILE_ROWS);
            locate(rows, from, to, scratch);
            touchTile(from, to, scratch);
            long bytes = (long) to * outputFixedBytes;
            for (int i = 0; i < variableColumns.length; i++) {
                long columnBytes = readLengths(i, from, to, scratch, offsets[i], validity);
                if (isOutput(variableColumns[i])) {
                    bytes += columnBytes;
                }
            }
            if (bytes >= maxBytes) {
                count = limitRows(from, to, maxBytes, offsets);
                break;
            }
        }

        byte[][] values = new byte[variableColumns.length][];
        for (int i = 0; i < variableColumns.length; i++) {
            if (isOutput(variableColumns[i])) {
                values[i] = new byte[offsets[i][count] + WORD_COPY_BYTES];
            }
        }
        int variableBase = format.keyVariableBase();
        int[] valueOffsets = scratch.valueOffsets;
        for (int from = 0; from < count; from += TILE_ROWS) {
            int to = min(count, from + TILE_ROWS);
            for (int i = from; i < to; i++) {
                valueOffsets[i - from] = scratch.entryOffsets[i] + variableBase;
            }
            for (int i = 0; i < variableColumns.length; i++) {
                copyValues(variableColumns[i], from, to, offsets[i], scratch, values[i]);
            }
        }

        for (int i = 0; i < variableColumns.length; i++) {
            if (!isOutput(variableColumns[i])) {
                continue;
            }
            Block block = null;
            if (validity[i] == null || Bitmap.hasSetBit(validity[i], 0, count)) {
                int[] blockOffsets = offsets[i];
                if (blockOffsets.length > count + 1) {
                    blockOffsets = Arrays.copyOf(blockOffsets, count + 1);
                }
                block = new VariableWidthBlock(count, Slices.wrappedBuffer(values[i], 0, blockOffsets[count]), blockOffsets, Optional.ofNullable(validity[i]));
            }
            for (int target : format.outputTargets(variableColumns[i])) {
                result[target] = block;
            }
        }
        return count;
    }

    private boolean isOutput(int column)
    {
        return format.outputTargets(column).length > 0;
    }

    // Reads one byte where the lengths of each row are. So little work for each row lets the cache misses of many rows
    // overlap.
    private void touchTile(int from, int to, Scratch scratch)
    {
        int column = variableColumns[0];
        boolean inRecord = format.isInRecord(column);
        byte[][] sources = inRecord ? slabs : chunks;
        int[] sourceIndexes = inRecord ? scratch.recordSlabs : scratch.entryChunks;
        int[] sourceOffsets = inRecord ? scratch.recordOffsets : scratch.entryOffsets;
        int nullOffset = format.nullOffset(column);
        int touched = 0;
        for (int i = from; i < to; i++) {
            touched |= sources[sourceIndexes[i]][sourceOffsets[i] + nullOffset];
        }
        scratch.touched = touched;
    }

    // Returns how many rows it takes to reach maxBytes, counting the row that reaches it. The offsets of the rows after it
    // may have overflowed.
    private int limitRows(int from, int to, long maxBytes, int[][] offsets)
    {
        for (int row = from; row < to; row++) {
            long bytes = (row + 1L) * outputFixedBytes;
            for (int i = 0; i < variableColumns.length; i++) {
                if (isOutput(variableColumns[i])) {
                    bytes += offsets[i][row + 1];
                }
            }
            if (bytes >= maxBytes) {
                return row + 1;
            }
        }
        return to;
    }

    // Continues the offsets of a column with the lengths of the rows [from, to), where a NULL has none, and creates its
    // validity at the first NULL. Returns the bytes of the column up to there.
    private long readLengths(int variableIndex, int from, int to, Scratch scratch, int[] offsets, long[][] validity)
    {
        int column = variableColumns[variableIndex];
        boolean inRecord = format.isInRecord(column);
        byte[][] sources = inRecord ? slabs : chunks;
        int[] sourceIndexes = inRecord ? scratch.recordSlabs : scratch.entryChunks;
        int[] sourceOffsets = inRecord ? scratch.recordOffsets : scratch.entryOffsets;
        int nullOffset = format.nullOffset(column);
        int nullBit = format.nullBit(column);
        int valueOffset = format.valueOffset(column);
        boolean keyLayout = format.isKeyLayout(column);
        long bytes = offsets[from];
        for (int wordStart = from; wordStart < to; wordStart += Long.SIZE) {
            int wordEnd = min(to, wordStart + Long.SIZE);
            long nulls = 0;
            for (int i = wordStart; i < wordEnd; i++) {
                byte[] source = sources[sourceIndexes[i]];
                int sourceOffset = sourceOffsets[i];
                int length = (int) INT_HANDLE.get(source, sourceOffset + valueOffset);
                if (keyLayout) {
                    length = keyLength(length);
                }
                boolean isNull = (source[sourceOffset + nullOffset] & nullBit) != 0;
                nulls |= (isNull ? 1L : 0L) << i;
                bytes += isNull ? 0 : length;
                offsets[i + 1] = (int) bytes;
            }
            if (nulls != 0) {
                if (validity[variableIndex] == null) {
                    validity[variableIndex] = Bitmap.allocateWords(offsets.length - 1, true);
                }
                validity[variableIndex][wordStart / Long.SIZE] &= ~nulls;
            }
        }
        return bytes;
    }

    // Decodes the length of a value in the layout of a key from the four bytes at its offset in the record. The first byte
    // of a short value holds the length with the high bit set, and the bytes of the value follow in the record. Any other
    // length is a big-endian int.
    private static int keyLength(int bytes)
    {
        return (bytes & 0x80) != 0 ? bytes & 0x7F : Integer.reverseBytes(bytes);
    }

    // Copies the values of a column for the rows [from, to) and advances past the column in their entries. Without a target
    // it only advances.
    private void copyValues(int column, int from, int to, int[] offsets, Scratch scratch, @Nullable byte[] target)
    {
        int[] entryChunks = scratch.entryChunks;
        int[] valueOffsets = scratch.valueOffsets;
        boolean keyLayout = format.isKeyLayout(column);
        int recordValueOffset = format.valueOffset(column) + 1;
        for (int i = from; i < to; i++) {
            int targetOffset = offsets[i];
            int length = offsets[i + 1] - targetOffset;
            byte[] source;
            int sourceOffset;
            if (keyLayout && length <= MAX_SHORT_FLAT_LENGTH) {
                if (target == null) {
                    continue;
                }
                source = slabs[scratch.recordSlabs[i]];
                sourceOffset = scratch.recordOffsets[i] + recordValueOffset;
            }
            else {
                sourceOffset = valueOffsets[i - from];
                valueOffsets[i - from] = sourceOffset + length;
                if (target == null) {
                    continue;
                }
                source = chunks[entryChunks[i]];
            }
            if (length <= WORD_COPY_BYTES && sourceOffset + WORD_COPY_BYTES <= source.length) {
                LONG_HANDLE.set(target, targetOffset, (long) LONG_HANDLE.get(source, sourceOffset));
                LONG_HANDLE.set(target, targetOffset + Long.BYTES, (long) LONG_HANDLE.get(source, sourceOffset + Long.BYTES));
                if (length > 2 * Long.BYTES) {
                    LONG_HANDLE.set(target, targetOffset + 2 * Long.BYTES, (long) LONG_HANDLE.get(source, sourceOffset + 2 * Long.BYTES));
                    LONG_HANDLE.set(target, targetOffset + 3 * Long.BYTES, (long) LONG_HANDLE.get(source, sourceOffset + 3 * Long.BYTES));
                }
            }
            else {
                System.arraycopy(source, sourceOffset, target, targetOffset, length);
            }
        }
    }

    @Nullable
    private Block gatherFixedWidth(int column, int count, Scratch scratch)
    {
        boolean inRecord = format.isInRecord(column);
        byte[][] sources = inRecord ? slabs : chunks;
        int[] sourceIndexes = inRecord ? scratch.recordSlabs : scratch.entryChunks;
        int[] sourceOffsets = inRecord ? scratch.recordOffsets : scratch.entryOffsets;
        int nullOffset = format.nullOffset(column);
        int nullBit = format.nullBit(column);
        int valueOffset = format.valueOffset(column);
        if (format.isIntWidth(column)) {
            int[] values = new int[count];
            int nulls = 0;
            for (int i = 0; i < count; i++) {
                byte[] source = sources[sourceIndexes[i]];
                int sourceOffset = sourceOffsets[i];
                values[i] = (int) INT_HANDLE.get(source, sourceOffset + valueOffset);
                nulls |= source[sourceOffset + nullOffset];
            }
            if ((nulls & nullBit) == 0) {
                return new IntArrayBlock(count, Optional.empty(), values);
            }
            long[] validity = validity(sources, sourceIndexes, sourceOffsets, nullOffset, nullBit, count);
            return Bitmap.hasSetBit(validity, 0, count) ? new IntArrayBlock(count, Optional.of(validity), values) : null;
        }
        long[] values = new long[count];
        int nulls = 0;
        for (int i = 0; i < count; i++) {
            byte[] source = sources[sourceIndexes[i]];
            int sourceOffset = sourceOffsets[i];
            values[i] = (long) LONG_HANDLE.get(source, sourceOffset + valueOffset);
            nulls |= source[sourceOffset + nullOffset];
        }
        if ((nulls & nullBit) == 0) {
            return new LongArrayBlock(count, Optional.empty(), values);
        }
        long[] validity = validity(sources, sourceIndexes, sourceOffsets, nullOffset, nullBit, count);
        return Bitmap.hasSetBit(validity, 0, count) ? new LongArrayBlock(count, Optional.of(validity), values) : null;
    }

    private static long[] validity(byte[][] sources, int[] sourceIndexes, int[] sourceOffsets, int nullOffset, int nullBit, int count)
    {
        long[] validity = Bitmap.allocateWords(count, true);
        for (int i = 0; i < count; i++) {
            if ((sources[sourceIndexes[i]][sourceOffsets[i] + nullOffset] & nullBit) != 0) {
                Bitmap.clear(validity, 0, i);
            }
        }
        return validity;
    }

    /**
     * Buffers that hold where the records and entries of the rows of one {@link #gather} call are. Only one driver may use
     * a scratch at a time.
     */
    public static final class Scratch
    {
        private static final int INSTANCE_SIZE = instanceSize(Scratch.class);

        private final int[] recordSlabs;
        private final int[] recordOffsets;
        private final int[] entryChunks;
        private final int[] entryOffsets;
        // Where the next variable-width value of each row of a tile starts in its chunk
        private final int[] valueOffsets = new int[TILE_ROWS];
        // Keeps the compiler from dropping the reads of touchTile
        @SuppressWarnings("UnusedVariable")
        private int touched;

        public Scratch(int capacity)
        {
            recordSlabs = new int[capacity];
            recordOffsets = new int[capacity];
            entryChunks = new int[capacity];
            entryOffsets = new int[capacity];
        }

        /**
         * Bytes a scratch of this capacity allocates.
         */
        public static long retainedBytes(int capacity)
        {
            return INSTANCE_SIZE + 4 * sizeOfIntArray(capacity) + sizeOfIntArray(TILE_ROWS);
        }

        private int capacity()
        {
            return recordSlabs.length;
        }
    }
}
