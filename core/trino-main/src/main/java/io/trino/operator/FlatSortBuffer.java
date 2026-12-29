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
import com.google.common.collect.AbstractIterator;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.FlatSortCodecCompiler.CompiledSort;
import io.trino.operator.FlatSortKeyLayout.KeyKind;
import io.trino.operator.FlatSortKeyLayout.KeySegment;
import io.trino.operator.FlatSortRadixSorter.KeyMasks;
import io.trino.operator.FlatSortRadixSorter.SegmentEncoder;
import io.trino.operator.FlatSortRowLayout.Column;
import io.trino.spi.Page;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.type.VariableWidthType;

import java.lang.invoke.MethodHandle;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Throwables.throwIfUnchecked;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.trino.operator.AppendOnlyVariableWidthData.getChunkOffset;
import static io.trino.operator.AppendOnlyVariableWidthData.writePointer;
import static io.trino.operator.FlatSortEntries.resetKey;
import static io.trino.operator.FlatSortEntries.wordIndex;
import static io.trino.operator.FlatSortKeyLayout.encodeNullString;
import static io.trino.operator.FlatSortKeyLayout.encodeString;
import static io.trino.operator.FlatSortRadixSorter.SMALL_SORT_MAX_ENTRIES;
import static io.trino.operator.FlatSortRowLayout.SHORT_STRING_MAX_LENGTH;
import static io.trino.operator.FlatSortRowLayout.isNull;
import static io.trino.spi.StandardErrorCode.GENERIC_INSUFFICIENT_RESOURCES;
import static io.trino.spi.block.PageBuilderStatus.DEFAULT_MAX_PAGE_SIZE_IN_BYTES;
import static java.lang.Math.ceilDiv;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.util.Collections.emptyIterator;

/**
 * Sorts rows by copying them into row-major slabs at ingest, encoding the first 96-bit key segment of every row
 * into a 16-byte sort entry, radix sorting the entries (see {@link FlatSortRadixSorter}), and gathering the output
 * pages column at a time per {@link #TILE_ROWS}-row tile. Rows are measured, copied in, encoded and gathered by the
 * code generated for the sort specification (see {@link CompiledSort}). A row keeps its variable-width bytes in one
 * region (see {@link FlatSortRowLayout}), so a page is added in two passes over its columns: the variable-width columns
 * add up the size of each row's region, the regions are allocated back to back, and then every column is copied, a
 * variable-width column at a cursor per row that moves through the row's region. Gathering a tile moves a cursor per
 * row through the regions the same way.
 * <p>
 * Repeated strings of a payload column that arrives run-length or dictionary-encoded are stored once, and its rows hold
 * references to them (see {@link FlatSortSharedStrings}). Which way a column is stored is decided once per page, and
 * its output follows references only when some page of the column produced one, checked outside the row loops, so the
 * loops of a column without references never check for one.
 * <p>
 * The buffer does no memory accounting of its rows: its owner reports {@link #retainedSizeInBytes()}, the row slabs,
 * the variable-width chunks, the shared strings and the sort entries, after it adds rows. The sort's working memory is
 * charged to the memory context passed to {@link #sort} while it sorts. The buffer's small per-column, per-page and
 * per-tile arrays and the output pages are not counted. Output pages are bounded like those of
 * {@code PagesIndex.getSortedPages()}: a page ends with the row that brings it to
 * {@link io.trino.spi.block.PageBuilderStatus#DEFAULT_MAX_PAGE_SIZE_IN_BYTES}.
 */
public final class FlatSortBuffer
{
    private static final int INSTANCE_SIZE = instanceSize(FlatSortBuffer.class);

    static final int TILE_ROWS = 128;
    /**
     * A buffer, like a pages index, holds fewer rows than this.
     */
    public static final int MAX_ROWS = 2_000_000_000;

    private final FlatSortRowLayout rowLayout;
    private final FlatSortCodec codec;
    private final MethodHandle[] measureColumns;
    private final MethodHandle[] ingestColumns;
    private final Optional<KeySegment> firstSegment;
    private final FixedSizeRecords rows;
    private final AppendOnlyVariableWidthData variableData;
    private final FlatSortSharedStrings sharedStrings;
    private final FlatSortEntries entries;
    private final FlatSortRadixSorter sorter;
    // per column: whether a value may be null, and the variable-width bytes of its values, which size the output pages
    private final boolean[] mayHaveNull;
    private final long[] variableBytes;
    // per column, whether the strings of the page being added are stored once in the shared strings
    private final boolean[] shared;
    private final int[] tileSlabs = new int[TILE_ROWS];
    private final int[] tileOffsets = new int[TILE_ROWS];
    // per row of a tile, the chunk of its variable-width region and the cursor in it
    private final byte[][] tileChunks = new byte[TILE_ROWS][];
    private final int[] tileCursors = new int[TILE_ROWS];
    // the bits of the first key segment that vary between the entries
    private final KeyMasks firstSegmentMasks = new KeyMasks();
    // per row of the page being added, the size of its variable-width region, the region's chunk index, and its chunk
    // and the cursor in it
    private int[] rowSizes = new int[0];
    private int[] rowChunkIndexes = new int[0];
    private byte[][] rowChunks = new byte[0][];
    private int[] rowCursors = new int[0];

    private int rowCount;
    // the bytes of the shared strings in a copy of the rows, where every row has its own
    private long sharedOutputBytes;
    private boolean sorted;
    private boolean released;

    public FlatSortBuffer(CompiledSort compiledSort)
    {
        this(compiledSort, SMALL_SORT_MAX_ENTRIES);
    }

    @VisibleForTesting
    FlatSortBuffer(CompiledSort compiledSort, int smallSortMaxEntries)
    {
        this.rowLayout = compiledSort.rowLayout();
        FlatSortKeyLayout keyLayout = compiledSort.keyLayout();
        this.codec = compiledSort.codec();
        this.measureColumns = compiledSort.measureColumns().toArray(MethodHandle[]::new);
        this.ingestColumns = compiledSort.ingestColumns().toArray(MethodHandle[]::new);
        this.firstSegment = keyLayout.firstSegment();
        this.rows = new FixedSizeRecords(rowLayout.rowSize());
        this.variableData = new AppendOnlyVariableWidthData();
        this.sharedStrings = new FlatSortSharedStrings(rowLayout);
        this.entries = new FlatSortEntries();
        this.sorter = new FlatSortRadixSorter(entries, keyLayout, new RowSegmentEncoder(), smallSortMaxEntries);
        this.mayHaveNull = new boolean[rowLayout.columns().size()];
        for (Column column : rowLayout.columns()) {
            // a nested field is also null where an enclosing row is
            mayHaveNull[column.index()] = column.parent() >= 0;
        }
        this.variableBytes = new long[rowLayout.columns().size()];
        this.shared = new boolean[rowLayout.columns().size()];
    }

    public int positionCount()
    {
        return rowCount;
    }

    public void addPage(Page page)
    {
        checkState(!released, "buffer is released");
        checkState(!sorted, "buffer is already sorted");
        checkArgument(page.getChannelCount() == rowLayout.types().size(), "page has %s channels, expected %s", page.getChannelCount(), rowLayout.types().size());
        int count = page.getPositionCount();
        if (count == 0) {
            return;
        }
        // the cap is a round number, well below the limits of the row and entry indexes
        if ((long) rowCount + count >= MAX_ROWS) {
            throw new TrinoException(GENERIC_INSUFFICIENT_RESOURCES, "Size of flat sort buffer cannot exceed 2 billion rows");
        }
        int firstRow = rows.appendRows(count);
        entries.append(count);
        // channels are the first columns; a nested field may always be null
        for (int channel = 0; channel < page.getChannelCount(); channel++) {
            mayHaveNull[channel] |= page.getBlock(channel).mayHaveNull();
        }
        if (rowLayout.hasVariableWidthData()) {
            allocateRegions(page, count, firstRow);
        }
        for (Column column : rowLayout.copyOrder()) {
            Block block = page.getBlock(column.channel());
            if (shared[column.index()]) {
                long bytes = sharedStrings.ingest(column, block, rows.slabs(), firstRow);
                variableBytes[column.index()] += bytes;
                sharedOutputBytes += bytes;
            }
            else {
                variableBytes[column.index()] += ingestColumn(column, block, count, firstRow);
            }
        }
        if (firstSegment.isPresent() && firstSegment.get().kind() != KeyKind.COMPARATOR) {
            codec.encodeFirstSegment(page, count, entries.chunks(), firstRow);
            firstSegmentMasks.add(entries, firstRow, firstRow + count);
        }
        rowCount += count;
    }

    /**
     * Allocates the variable-width region of each of the {@code count} rows of the page, appended at {@code firstRow},
     * writes its pointer into the row, and starts the cursor of the row at the start of the region. First decides
     * for every variable-width column whether the strings of the page are stored once, since those take no bytes in the
     * regions, and records it in {@code shared}.
     */
    private void allocateRegions(Page page, int count, int firstRow)
    {
        if (rowSizes.length < count) {
            rowSizes = new int[count];
            rowChunkIndexes = new int[count];
            rowChunks = new byte[count][];
            rowCursors = new int[count];
        }
        Arrays.fill(rowSizes, 0, count, 0);
        List<Column> variableColumns = rowLayout.variableColumns();
        for (int i = 0; i < variableColumns.size(); i++) {
            Column column = variableColumns.get(i);
            Block block = page.getBlock(column.channel());
            shared[column.index()] = column.shareable() && sharedStrings.tryShare(column, block);
            // a shared string has no bytes in the region
            if (!shared[column.index()]) {
                measureColumn(i, block, count, firstRow);
            }
        }
        variableData.allocateAll(rowSizes, count, rowChunkIndexes, rowCursors);
        byte[][] slabs = rows.slabs();
        int shift = rowLayout.shift();
        int mask = rowLayout.mask();
        int rowSize = rowLayout.rowSize();
        int rowPointerOffset = rowLayout.rowPointerOffset();
        for (int position = 0; position < count; position++) {
            int row = firstRow + position;
            writePointer(slabs[row >>> shift], (row & mask) * rowSize + rowPointerOffset, rowChunkIndexes[position], rowCursors[position]);
            rowChunks[position] = variableData.chunk(rowChunkIndexes[position]);
        }
    }

    /**
     * For each of the first {@code positionCount} values of variable-width column {@code variableColumn}, an index
     * into {@link FlatSortRowLayout#variableColumns()}, adds the bytes the value takes in its row's region to the row's
     * size.
     */
    private void measureColumn(int variableColumn, Block block, int positionCount, int firstRow)
    {
        try {
            measureColumns[variableColumn].invokeExact(block, positionCount, rows.slabs(), firstRow, rowSizes);
        }
        catch (Throwable throwable) {
            throwIfUnchecked(throwable);
            throw new RuntimeException(throwable);
        }
    }

    /**
     * Copies the first {@code positionCount} positions of a column's channel into the rows {@code firstRow} onward,
     * which are allocated and zeroed, writing the bytes of a variable-width value at its row's cursor, and returns the
     * variable-width bytes of the values.
     */
    private long ingestColumn(Column column, Block block, int positionCount, int firstRow)
    {
        try {
            return (long) ingestColumns[column.index()].invokeExact(block, positionCount, rows.slabs(), firstRow, rowChunks, rowCursors);
        }
        catch (Throwable throwable) {
            throwIfUnchecked(throwable);
            throw new RuntimeException(throwable);
        }
    }

    /**
     * Sorts the rows. The sort's working memory is added to {@code scratchMemoryContext} before it is allocated, which
     * may fail the sort, and is removed again before this returns or throws.
     */
    public void sort(LocalMemoryContext scratchMemoryContext)
    {
        checkState(!released, "buffer is released");
        checkState(!sorted, "buffer is already sorted");
        // set first: the sort rewrites the entries' keys in place, so even a failed sort leaves no buffer to sort again
        sorted = true;
        if (firstSegment.isEmpty()) {
            return;
        }
        sorter.sort(firstSegment.get(), firstSegmentMasks, scratchMemoryContext);
    }

    /**
     * An upper bound on the working memory {@link #sort} adds to its memory context.
     */
    public long maxSortScratchBytes()
    {
        return sorter.maxScratchBytes();
    }

    /**
     * The rows in sort order. The buffer must not be released while the pages are read.
     */
    public Iterator<Page> sortedPages()
    {
        checkState(!released, "buffer is released");
        checkState(sorted, "buffer is not sorted");
        if (rowCount == 0) {
            return emptyIterator();
        }
        // the average bytes per row of each column's values outside the fixed-width row, and of all of them
        long[] columnBytesPerRow = new long[variableBytes.length];
        long variableBytesPerRow = 0;
        for (int column = 0; column < variableBytes.length; column++) {
            columnBytesPerRow[column] = variableBytes[column] / rowCount;
            variableBytesPerRow += columnBytesPerRow[column];
        }
        long bytesPerRow = rowLayout.fixedOutputBytesPerRow() + variableBytesPerRow;
        return new AbstractIterator<>()
        {
            private int position;

            @Override
            protected Page computeNext()
            {
                // the operator can be closed while a spill reads the pages
                checkState(!released, "buffer is released");
                if (position == rowCount) {
                    return endOfData();
                }
                Page page = buildPage(position, columnBytesPerRow, bytesPerRow);
                position += page.getPositionCount();
                return page;
            }
        };
    }

    private Page buildPage(int start, long[] columnBytesPerRow, long bytesPerRow)
    {
        int remaining = rowCount - start;
        long fixedBytesPerRow = rowLayout.fixedOutputBytesPerRow();
        boolean hasVariableWidthData = rowLayout.hasVariableWidthData();
        // like a page builder, the page is full once it reaches the size limit, not just below it
        long expectedRows = ceilDiv(DEFAULT_MAX_PAGE_SIZE_IN_BYTES, max(1, bytesPerRow));
        if (hasVariableWidthData) {
            // room for a quarter more rows than the average predicts, in case the values of this page are smaller; the
            // page ends early when they are larger
            expectedRows += expectedRows / 4;
        }
        int capacity = (int) min(remaining, expectedRows);
        int[] outputBytes = new int[columnBytesPerRow.length];
        for (int column = 0; column < columnBytesPerRow.length; column++) {
            // an eighth more than the average predicts, so values a little larger than average do not grow the arrays
            outputBytes[column] = (int) min(columnBytesPerRow[column] * capacity * 9 / 8, DEFAULT_MAX_PAGE_SIZE_IN_BYTES);
        }

        Object[] outputs = rowLayout.beginOutput(capacity, mayHaveNull, outputBytes, sharedStrings);
        byte[][] slabs = rows.slabs();
        int shift = rowLayout.shift();
        int mask = rowLayout.mask();
        int rowSize = rowLayout.rowSize();
        int pageRows = 0;
        long pageBytes = 0;
        boolean full = false;
        while (pageRows < capacity && !full) {
            int tileCount = min(TILE_ROWS, capacity - pageRows);
            for (int i = 0; i < tileCount; i++) {
                int row = entries.rowIdOf(start + pageRows + i);
                tileSlabs[i] = row >>> shift;
                tileOffsets[i] = (row & mask) * rowSize;
            }
            if (hasVariableWidthData) {
                // measure the rows before gathering them, so the page ends at the row that reaches the size limit
                long tileBytes = tileCount * fixedBytesPerRow + rowLayout.variableOutputBytes(slabs, sharedStrings, tileSlabs, tileOffsets, 0, tileCount);
                if (pageBytes + tileBytes >= DEFAULT_MAX_PAGE_SIZE_IN_BYTES) {
                    tileCount = rowsToLimit(pageBytes, fixedBytesPerRow, slabs, tileCount);
                    full = true;
                }
                else {
                    pageBytes += tileBytes;
                }
                int rowPointerOffset = rowLayout.rowPointerOffset();
                for (int i = 0; i < tileCount; i++) {
                    byte[] slab = slabs[tileSlabs[i]];
                    int pointer = tileOffsets[i] + rowPointerOffset;
                    tileChunks[i] = variableData.getChunk(slab, pointer);
                    tileCursors[i] = getChunkOffset(slab, pointer);
                }
            }
            codec.gatherTile(outputs, pageRows, tileSlabs, tileOffsets, tileCount, slabs, tileChunks, tileCursors);
            pageRows += tileCount;
        }
        return rowLayout.buildPage(outputs, pageRows);
    }

    /**
     * The number of rows of the tile, at most {@code tileCount}, that bring a page of {@code pageBytes} to the size
     * limit.
     */
    private int rowsToLimit(long pageBytes, long fixedBytesPerRow, byte[][] slabs, int tileCount)
    {
        long bytes = pageBytes;
        int count = 0;
        while (count < tileCount && bytes < DEFAULT_MAX_PAGE_SIZE_IN_BYTES) {
            bytes += fixedBytesPerRow + rowLayout.variableOutputBytes(slabs, sharedStrings, tileSlabs, tileOffsets, count, count + 1);
            count++;
        }
        return count;
    }

    /**
     * Bytes held by the buffer, the row slabs, the variable-width chunks, the shared strings and the sort entries.
     */
    public long retainedSizeInBytes()
    {
        return INSTANCE_SIZE + rows.retainedSizeInBytes() + variableData.getRetainedSizeBytes() + sharedStrings.retainedSizeInBytes() + entries.retainedSizeInBytes();
    }

    /**
     * Estimates the memory of a copy of the rows in blocks, as {@link #sortedPages()} makes. Such a copy repeats the
     * shared strings in every row. Otherwise it is mostly smaller than the rows, which also have sort entries, but a block
     * stores the bytes of a short string outside its slot, and the blocks of each page have headers. The estimate can be
     * low for short strings and sparse nulls in arrays and maps, and for variants.
     */
    public long estimateCopyBytes()
    {
        // the fields of a row type are columns of their own
        List<Column> columns = rowLayout.columns();
        long variableWidthColumns = columns.stream().filter(column -> column.type() instanceof VariableWidthType).count();
        return retainedSizeInBytes() + sharedOutputBytes + rowCount * (columns.size() + variableWidthColumns * SHORT_STRING_MAX_LENGTH);
    }

    /**
     * Drops every row and entry; the buffer cannot be used afterwards.
     */
    public void release()
    {
        entries.release();
        variableData.release();
        sharedStrings.release();
        rows.release();
        // drop the references to the chunks
        rowChunks = new byte[0][];
        Arrays.fill(tileChunks, null);
        rowCount = 0;
        released = true;
    }

    /**
     * Encodes key segments from the rows of this buffer, and compares its rows.
     */
    private final class RowSegmentEncoder
            implements SegmentEncoder
    {
        @Override
        public void encodeSegment(KeySegment segment, int from, int to)
        {
            switch (segment.kind()) {
                case PREFIX -> codec.encodePrefixSegment(segment.startKey(), entries.chunks(), from, to, rows.slabs(), variableData);
                case STRING -> encodeStringSegment(segment, from, to);
                case COMPARATOR -> throw new IllegalArgumentException("a comparator segment has no key bits to encode");
            }
        }

        private void encodeStringSegment(KeySegment segment, int from, int to)
        {
            Column column = rowLayout.columns().get(segment.stringChannel());
            int rowPointerOffset = rowLayout.rowPointerOffset();
            for (int entry = from; entry < to; entry++) {
                long[] chunk = entries.chunk(entry);
                int index = wordIndex(entry);
                int row = resetKey(chunk, index);
                byte[] slab = rows.slab(row);
                int rowOffset = rows.offset(row);
                if (isNull(slab, rowOffset + column.nullByte(), column.nullMask())) {
                    encodeNullString(segment.stringNullsFirst(), chunk, index);
                }
                else {
                    encodeString(
                            slab,
                            rowOffset + column.fixedOffset(),
                            variableData.getChunk(slab, rowOffset + rowPointerOffset),
                            rowLayout.keyVariableOffset(slab, rowOffset, column),
                            segment.stringByteOffset(),
                            segment.stringDescending(),
                            segment.stringNullsFirst(),
                            chunk,
                            index);
                }
            }
        }

        @Override
        public int compareRows(int firstKey, int leftRow, int rightRow)
        {
            return codec.compareRows(firstKey, rows.slab(leftRow), rows.offset(leftRow), rows.slab(rightRow), rows.offset(rightRow), variableData);
        }
    }
}
