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
import io.trino.annotation.UsedByGeneratedCode;
import io.trino.operator.FlatSortRowLayout.Column;
import io.trino.spi.block.Bitmap;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.block.VariableWidthBlock;

import java.lang.ref.WeakReference;
import java.util.Arrays;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.trino.operator.FlatSortRowLayout.OUTPUT_BYTES;
import static io.trino.operator.FlatSortRowLayout.OUTPUT_SHARED_STRINGS;
import static io.trino.operator.FlatSortRowLayout.OUTPUT_VALID;
import static io.trino.operator.FlatSortRowLayout.OUTPUT_VALUES;
import static io.trino.operator.FlatSortRowLayout.SHORT_STRING_MAX_LENGTH;
import static io.trino.operator.FlatSortRowLayout.copyString;
import static io.trino.operator.FlatSortRowLayout.ensureByteCapacity;
import static io.trino.operator.FlatSortRowLayout.getStringSlot;
import static io.trino.operator.FlatSortRowLayout.isNull;
import static io.trino.operator.FlatSortRowLayout.setNull;
import static io.trino.operator.FlatSortRowLayout.setStringSlot;
import static io.trino.operator.FlatSortRowLayout.shortStringSlot;
import static io.trino.operator.FlatSortRowLayout.shortStringSlotLength;
import static java.lang.Math.clamp;
import static java.lang.Math.min;
import static java.lang.Math.toIntExact;
import static java.util.Objects.requireNonNull;

/**
 * The strings a {@link FlatSortBuffer} stores once for all the rows that repeat them, each an entry that the string
 * slots of the rows refer to by number. A run-length encoded page of a {@link Column#shareable()} column is stored this
 * way when it has at least {@link #MIN_ROWS_PER_VALUE} rows, and a dictionary page once the consecutive pages over its
 * dictionary, up to and including this one, have at least that many rows per dictionary value. Other pages, including
 * the earlier ones over a dictionary that is shared later, keep their strings in the rows, so a column can hold both
 * forms.
 * <p>
 * Entries are never compared or looked up by content, so equal strings of different pages can be separate entries. Only
 * the dictionary values that rows use become entries, and consecutive pages over one dictionary share them: a look-back
 * per column maps the values of its previous page's dictionary to string slots. The look-back recognizes the dictionary
 * by the identity of its block, because dictionary blocks with equal {@link DictionaryBlock#getDictionarySourceId()} can
 * have different values, and holds the block weakly, so no input block is retained.
 */
final class FlatSortSharedStrings
{
    private static final int INSTANCE_SIZE = instanceSize(FlatSortSharedStrings.class);
    // a reference is a string slot with the top two bits set and the entry number in the other 30
    private static final int REFERENCE_FLAG = 0b11 << 30;
    private static final int MAX_ENTRIES = 1 << 30;
    private static final int ENTRY_MASK = MAX_ENTRIES - 1;
    // an entry costs 12 bytes in the entry arrays, up to 24 after they double, plus its string. This many rows
    // pay for that from about 8 bytes on, and lose at most a few bytes per row on the smallest strings
    private static final int MIN_ROWS_PER_VALUE = 4;
    // slots that no string has, for a dictionary value that no row has used and for a null one
    private static final int UNUSED_SLOT = 0;
    private static final int NULL_SLOT = 1;

    private final FlatSortRowLayout rowLayout;
    // per column: whether a row refers to an entry, and the look-back when the previous page was a dictionary
    private final boolean[] hasReferences;
    private final LookBack[] lookBacks;

    // per entry, the array that holds the string, the string's offset in it and its length; the strings that a page adds
    // share one array of exactly their size
    private byte[][] entryBytes = new byte[0][];
    private int[] entryOffsets = new int[0];
    private int[] entryLengths = new int[0];
    private int entryCount;
    private long bytesRetainedSize;
    // the dictionary values that the page being added is the first to use
    private int[] newValues = new int[0];

    FlatSortSharedStrings(FlatSortRowLayout rowLayout)
    {
        this.rowLayout = requireNonNull(rowLayout, "rowLayout is null");
        this.hasReferences = new boolean[rowLayout.columns().size()];
        this.lookBacks = new LookBack[rowLayout.columns().size()];
    }

    /**
     * Whether a row of the column refers to an entry.
     */
    public boolean hasReferences(Column column)
    {
        return hasReferences[column.index()];
    }

    /**
     * Decides whether the strings of the next page of a shareable column are stored once, and if so returns true, and the
     * page must then be stored with {@link #ingest}. Called once for every page of the column, since each page over a
     * dictionary counts toward sharing the pages after it.
     */
    public boolean tryShare(Column column, Block block)
    {
        // this is decided for every column of the page before any is ingested, and each adds at most one entry per row
        boolean hasRoom = entryCount + (long) block.getPositionCount() * rowLayout.columns().size() <= MAX_ENTRIES;
        return switch (block) {
            case DictionaryBlock dictionaryBlock -> tryShareDictionary(column, dictionaryBlock) && hasRoom;
            case RunLengthEncodedBlock _ -> {
                lookBacks[column.index()] = null;
                yield block.getPositionCount() >= MIN_ROWS_PER_VALUE && hasRoom;
            }
            case ValueBlock _ -> {
                lookBacks[column.index()] = null;
                yield false;
            }
        };
    }

    private boolean tryShareDictionary(Column column, DictionaryBlock block)
    {
        ValueBlock dictionary = block.getDictionary();
        LookBack lookBack = lookBacks[column.index()];
        if (lookBack == null || !lookBack.refersTo(dictionary)) {
            lookBack = new LookBack(dictionary);
            lookBacks[column.index()] = lookBack;
        }
        return lookBack.addRows(block.getPositionCount()) >= (long) MIN_ROWS_PER_VALUE * dictionary.getPositionCount();
    }

    /**
     * Writes the column of a page for which {@link #tryShare} returned true into the string slots of the rows
     * {@code firstRow} onward, which are allocated and zeroed, setting the null bit of the null ones, and returns the
     * bytes of the strings, counted for every row.
     */
    public long ingest(Column column, Block block, byte[][] slabs, int firstRow)
    {
        VariableWidthBlock values = (VariableWidthBlock) block.getUnderlyingValueBlock();
        int positionCount = block.getPositionCount();
        if (block instanceof DictionaryBlock dictionaryBlock) {
            LookBack lookBack = lookBacks[column.index()];
            checkState(lookBack != null && lookBack.refersTo(values), "the previous call to tryShare for column %s was not for this dictionary", column.index());
            int maxNewValues = min(positionCount, values.getPositionCount());
            if (newValues.length < maxNewValues) {
                newValues = new int[maxNewValues];
            }
            int[] valueSlots = lookBack.valueSlots(values);
            int newValueCount = findNewValues(dictionaryBlock.getRawIds(), dictionaryBlock.getRawIdsOffset(), positionCount, valueSlots, newValues);
            if (newValueCount > 0) {
                addValues(column, values, newValues, newValueCount, valueSlots);
            }
            return writeDictionarySlots(
                    dictionaryBlock.getRawIds(),
                    dictionaryBlock.getRawIdsOffset(),
                    valueSlots,
                    values.getRawOffsets(),
                    values.getRawArrayBase(),
                    positionCount,
                    slabs,
                    rowLayout.shift(),
                    rowLayout.mask(),
                    rowLayout.rowSize(),
                    firstRow,
                    column.fixedOffset(),
                    column.nullByte(),
                    column.nullMask());
        }
        checkArgument(block instanceof RunLengthEncodedBlock, "block is not run-length or dictionary-encoded: %s", block.getClass());
        int[] valueSlots = new int[1];
        addValues(column, values, new int[] {0}, 1, valueSlots);
        writeConstantSlots(
                valueSlots[0],
                positionCount,
                slabs,
                rowLayout.shift(),
                rowLayout.mask(),
                rowLayout.rowSize(),
                firstRow,
                column.fixedOffset(),
                column.nullByte(),
                column.nullMask());
        if (valueSlots[0] == NULL_SLOT) {
            return 0;
        }
        return (long) values.getSliceLength(0) * positionCount;
    }

    /**
     * Collects the positions of the dictionary values that the page uses and no page before it did into
     * {@code positions}, each once, and returns their number.
     */
    private static int findNewValues(int[] ids, int idsOffset, int positionCount, int[] valueSlots, int[] positions)
    {
        int count = 0;
        for (int position = 0; position < positionCount; position++) {
            int id = ids[idsOffset + position];
            if (valueSlots[id] == UNUSED_SLOT) {
                // replaced with the value's slot when it is added
                valueSlots[id] = NULL_SLOT;
                positions[count] = id;
                count++;
            }
        }
        return count;
    }

    /**
     * Sets the slots of the values at the first {@code count} of {@code positions}, adding an entry for every string too
     * long for its slot.
     */
    private void addValues(Column column, VariableWidthBlock values, int[] positions, int count, int[] valueSlots)
    {
        int newEntries = 0;
        long newBytes = 0;
        for (int i = 0; i < count; i++) {
            int length = values.isNull(positions[i]) ? 0 : values.getSliceLength(positions[i]);
            if (length > SHORT_STRING_MAX_LENGTH) {
                newEntries++;
                newBytes += length;
            }
        }
        byte[] bytes = null;
        if (newEntries > 0) {
            bytes = new byte[toIntExact(newBytes)];
            ensureEntryCapacity(entryCount + newEntries);
            bytesRetainedSize += sizeOf(bytes);
            hasReferences[column.index()] = true;
        }
        Slice raw = values.getRawSlice();
        int bytesOffset = 0;
        for (int i = 0; i < count; i++) {
            int value = positions[i];
            if (values.isNull(value)) {
                valueSlots[value] = NULL_SLOT;
                continue;
            }
            int start = raw.byteArrayOffset() + values.getRawSliceOffset(value);
            int length = values.getSliceLength(value);
            if (length <= SHORT_STRING_MAX_LENGTH) {
                valueSlots[value] = shortStringSlot(raw.byteArray(), start, length);
                continue;
            }
            System.arraycopy(raw.byteArray(), start, bytes, bytesOffset, length);
            entryBytes[entryCount] = bytes;
            entryOffsets[entryCount] = bytesOffset;
            entryLengths[entryCount] = length;
            valueSlots[value] = REFERENCE_FLAG | entryCount;
            entryCount++;
            bytesOffset += length;
        }
    }

    private void ensureEntryCapacity(int size)
    {
        if (size <= entryLengths.length) {
            return;
        }
        int capacity = clamp(2L * entryLengths.length, size, MAX_ENTRIES);
        entryBytes = Arrays.copyOf(entryBytes, capacity);
        entryOffsets = Arrays.copyOf(entryOffsets, capacity);
        entryLengths = Arrays.copyOf(entryLengths, capacity);
    }

    private static long writeDictionarySlots(
            int[] ids,
            int idsOffset,
            int[] valueSlots,
            int[] valueOffsets,
            int valueBase,
            int positionCount,
            byte[][] slabs,
            int shift,
            int mask,
            int rowSize,
            int firstRow,
            int slotOffset,
            int nullByte,
            int nullMask)
    {
        long bytes = 0;
        for (int position = 0; position < positionCount; position++) {
            int row = firstRow + position;
            byte[] slab = slabs[row >>> shift];
            int rowOffset = (row & mask) * rowSize;
            int id = ids[idsOffset + position];
            int stringSlot = valueSlots[id];
            if (stringSlot == NULL_SLOT) {
                setNull(slab, rowOffset + nullByte, nullMask);
                continue;
            }
            setStringSlot(slab, rowOffset + slotOffset, stringSlot);
            bytes += valueOffsets[valueBase + id + 1] - valueOffsets[valueBase + id];
        }
        return bytes;
    }

    private static void writeConstantSlots(
            int stringSlot,
            int positionCount,
            byte[][] slabs,
            int shift,
            int mask,
            int rowSize,
            int firstRow,
            int slotOffset,
            int nullByte,
            int nullMask)
    {
        for (int row = firstRow; row < firstRow + positionCount; row++) {
            byte[] slab = slabs[row >>> shift];
            int rowOffset = (row & mask) * rowSize;
            if (stringSlot == NULL_SLOT) {
                setNull(slab, rowOffset + nullByte, nullMask);
            }
            else {
                setStringSlot(slab, rowOffset + slotOffset, stringSlot);
            }
        }
    }

    /**
     * The bytes of the strings, in any form, in the slots at {@code slotOffset} of the rows {@code [from, to)} of a tile,
     * given by slab and offset. Null strings have none.
     */
    public long outputBytes(byte[][] slabs, int[] tileSlabs, int[] tileOffsets, int slotOffset, int from, int to)
    {
        int[] entryLengths = this.entryLengths;
        long bytes = 0;
        for (int i = from; i < to; i++) {
            bytes += stringLength(getStringSlot(slabs[tileSlabs[i]], tileOffsets[i] + slotOffset), entryLengths);
        }
        return bytes;
    }

    /**
     * The length of the string, in any form, in a string slot; 0 for a null string, whose slot is zero.
     */
    private static int stringLength(int stringSlot, int[] entryLengths)
    {
        if (stringSlot >= 0) {
            return stringSlot;
        }
        if (isReference(stringSlot)) {
            return entryLengths[stringSlot & ENTRY_MASK];
        }
        return shortStringSlotLength(stringSlot);
    }

    private static boolean isReference(int stringSlot)
    {
        return (stringSlot & REFERENCE_FLAG) == REFERENCE_FLAG;
    }

    /**
     * Appends a tile of {@code count} rows to the output of a top-level string column that has references, whose output
     * slots start at {@code outputSlot} and include these shared strings. Does what the generated gather loop does for a
     * column without them, in the same two passes: the first writes each value's end offset and the nulls, and the second
     * copies the bytes. A string in the row's region moves the row's cursor past it; a reference has no bytes there.
     */
    @UsedByGeneratedCode
    static void gatherStrings(
            Object[] outputs,
            int outputSlot,
            int outputPosition,
            int[] tileSlabs,
            int[] tileOffsets,
            int count,
            byte[][] slabs,
            byte[][] tileChunks,
            int[] tileCursors,
            int slotOffset,
            int nullByte,
            int nullMask)
    {
        FlatSortSharedStrings sharedStrings = (FlatSortSharedStrings) outputs[outputSlot + OUTPUT_SHARED_STRINGS];
        byte[][] entryBytes = sharedStrings.entryBytes;
        int[] entryOffsets = sharedStrings.entryOffsets;
        int[] entryLengths = sharedStrings.entryLengths;
        int[] offsets = (int[]) outputs[outputSlot + OUTPUT_VALUES];
        long[] valid = (long[]) outputs[outputSlot + OUTPUT_VALID];

        int size = offsets[outputPosition];
        for (int i = 0; i < count; i++) {
            byte[] slab = slabs[tileSlabs[i]];
            int rowOffset = tileOffsets[i];
            if (isNull(slab, rowOffset + nullByte, nullMask)) {
                Bitmap.clear(valid, 0, outputPosition + i);
            }
            else {
                size += stringLength(getStringSlot(slab, rowOffset + slotOffset), entryLengths);
            }
            offsets[outputPosition + i + 1] = size;
        }

        byte[] bytes = ensureByteCapacity((byte[]) outputs[outputSlot + OUTPUT_BYTES], size);
        outputs[outputSlot + OUTPUT_BYTES] = bytes;
        for (int i = 0; i < count; i++) {
            int start = offsets[outputPosition + i];
            int length = offsets[outputPosition + i + 1] - start;
            if (length == 0) {
                continue;
            }
            byte[] slab = slabs[tileSlabs[i]];
            int slot = tileOffsets[i] + slotOffset;
            int stringSlot = getStringSlot(slab, slot);
            if (isReference(stringSlot)) {
                int entry = stringSlot & ENTRY_MASK;
                System.arraycopy(entryBytes[entry], entryOffsets[entry], bytes, start, length);
            }
            else {
                tileCursors[i] = copyString(slab, slot, length, tileChunks[i], tileCursors[i], bytes, start);
            }
        }
    }

    /**
     * Bytes held by the entries, their strings and the look-backs.
     */
    public long retainedSizeInBytes()
    {
        long size = INSTANCE_SIZE + bytesRetainedSize + sizeOf(entryBytes) + sizeOf(entryOffsets) + sizeOf(entryLengths);
        for (LookBack lookBack : lookBacks) {
            if (lookBack != null) {
                size += lookBack.retainedSizeInBytes();
            }
        }
        return size;
    }

    /**
     * Drops every entry and look-back; no rows can be added or gathered afterwards.
     */
    public void release()
    {
        entryBytes = new byte[0][];
        entryOffsets = new int[0];
        entryLengths = new int[0];
        entryCount = 0;
        bytesRetainedSize = 0;
        newValues = new int[0];
        Arrays.fill(lookBacks, null);
    }

    private static final class LookBack
    {
        private static final int INSTANCE_SIZE = instanceSize(LookBack.class) + instanceSize(WeakReference.class);

        private final WeakReference<ValueBlock> dictionary;
        // the rows of the consecutive pages over the dictionary, whether their strings were shared or not
        private long rowCount;
        // per dictionary value, its string slot; empty until a page over the dictionary is shared
        private int[] valueSlots = new int[0];

        private LookBack(ValueBlock dictionary)
        {
            this.dictionary = new WeakReference<>(dictionary);
        }

        public boolean refersTo(ValueBlock dictionary)
        {
            return this.dictionary.refersTo(dictionary);
        }

        /**
         * Counts the rows of another page over the dictionary, and returns the rows of all of them.
         */
        public long addRows(int count)
        {
            rowCount += count;
            return rowCount;
        }

        public int[] valueSlots(ValueBlock dictionary)
        {
            if (valueSlots.length == 0) {
                valueSlots = new int[dictionary.getPositionCount()];
            }
            return valueSlots;
        }

        public long retainedSizeInBytes()
        {
            return INSTANCE_SIZE + sizeOf(valueSlots);
        }
    }
}
