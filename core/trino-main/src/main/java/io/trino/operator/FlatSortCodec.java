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

import io.trino.spi.Page;

/**
 * Moves rows of one sort specification (types, sort channels, sort orders) between pages, the fixed-width rows of a
 * {@link FlatSortBuffer} (laid out by {@link FlatSortRowLayout}, in slabs of a {@link FixedSizeRecords}) and its
 * 16-byte sort entries ({@link FlatSortEntries}), whose key bits hold one 96-bit key segment ({@link FlatSortKeyLayout})
 * at a time. {@link FlatSortCodecCompiler} generates one implementation per specification, with every column's loop in
 * its own method and every type operator bound as a constant; the column measure and ingest loops are
 * {@link FlatSortCodecCompiler.CompiledSort#measureColumns()} and
 * {@link FlatSortCodecCompiler.CompiledSort#ingestColumns()}. The encode and gather methods are called once per page,
 * bucket or tile of rows and loop over its rows; {@link #compareRows} is called once per comparison.
 */
public interface FlatSortCodec
{
    /**
     * ORs the first prefix or string key segment of the first {@code positionCount} rows of {@code page} into the
     * entries {@code firstEntry} onward.
     */
    void encodeFirstSegment(Page page, int positionCount, long[][] entryChunks, int firstEntry);

    /**
     * Replaces the key bits of the entries {@code [from, to)} with the prefix segment starting at sort key
     * {@code startKey}, read from the rows the entries point to. The segment of {@code startKey} must be a prefix
     * segment, one of {@link FlatSortKeyLayout#startSegments()}.
     */
    void encodePrefixSegment(int startKey, long[][] entryChunks, int from, int to, byte[][] slabs, AppendOnlyVariableWidthData variableData);

    /**
     * Compares two rows by the sort keys from {@code firstKey} on, with null placement and direction applied.
     */
    int compareRows(int firstKey, byte[] leftSlab, int leftOffset, byte[] rightSlab, int rightOffset, AppendOnlyVariableWidthData variableData);

    /**
     * Appends a tile of {@code count} rows to every column's output from {@code outputPosition} on; row {@code i} of the
     * tile is at byte offset {@code tileOffsets[i]} of slab {@code slabs[tileSlabs[i]]}, and its variable-width region
     * starts at {@code tileCursors[i]} of {@code tileChunks[i]}. The cursors move through the regions as the
     * variable-width columns are gathered. {@code outputs} holds the arrays and builders of every column's output slots,
     * from {@link FlatSortRowLayout.Column#outputSlot()} on.
     */
    void gatherTile(Object[] outputs, int outputPosition, int[] tileSlabs, int[] tileOffsets, int count, byte[][] slabs, byte[][] tileChunks, int[] tileCursors);
}
