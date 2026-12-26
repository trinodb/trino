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
package io.trino.execution.v2;

import com.google.common.annotations.VisibleForTesting;
import io.trino.operator.project.SelectedPositions;
import io.trino.spi.Page;
import io.trino.spi.block.BitArrayBlock;
import io.trino.spi.block.Block;
import io.trino.spi.block.ByteArrayBlock;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.Fixed12Block;
import io.trino.spi.block.Int128ArrayBlock;
import io.trino.spi.block.IntArrayBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.RowBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ShortArrayBlock;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.block.VariantBlock;
import io.trino.spi.type.Type;
import jakarta.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.IntFunction;
import java.util.function.LongConsumer;
import java.util.function.Predicate;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Throwables.throwIfUnchecked;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.airlift.slice.SizeOf.sizeOfObjectArray;
import static io.trino.operator.project.SelectedPositions.positionsList;
import static io.trino.operator.project.SelectedPositions.positionsRange;
import static java.lang.Math.addExact;
import static java.util.Arrays.binarySearch;
import static java.util.Arrays.copyOfRange;
import static java.util.Arrays.fill;
import static java.util.Objects.checkFromIndexSize;
import static java.util.Objects.checkIndex;
import static java.util.Objects.requireNonNull;

/// A synchronous view of logical rows and columns. A consumer may keep neither
/// a view nor a raw block beyond its call. Use retainFinal() to detach.
public final class Batch
{
    private static final long ROW_BLOCK_INSTANCE_SIZE = instanceSize(RowBlock.class);
    private static final long DICTIONARY_BLOCK_INSTANCE_SIZE = instanceSize(DictionaryBlock.class);
    private static final long RLE_BLOCK_INSTANCE_SIZE = instanceSize(RunLengthEncodedBlock.class);
    private static final int[] EMPTY_PATH = new int[0];
    private static final int[] EMPTY_POSITIONS = new int[0];
    private static final int[] SINGLE_POSITION = {0};

    @FunctionalInterface
    public interface Column
    {
        /// Return one dense block in the requested order. Positions are relative
        /// to the batch defining this slot. Only defer work safe to evaluate
        /// repeatedly on different subsets. Narrowing a reader invalidates
        /// cached results, since even computed blocks can alias reader storage.
        /// Read borrowed values through the input batch on each load. Do not
        /// capture a raw reader block or cache it in an unrelated batch.
        Block load(SelectedPositions positions);

        /// Called exactly once for each block load returned, once no active
        /// delivery has read it and the batch no longer caches it. A consumer
        /// can no longer reach the block, so a column that charged the load
        /// can drop that charge. Never called for a fixed column. Must not throw.
        default void release(Block block) {}

        /// For an eager result, including a volatile expression evaluated once.
        /// The caller keeps the block stable and charged across reader narrowing
        /// and until emit returns. Detach any mutable input aliases first.
        static Column fixed(Block block)
        {
            requireNonNull(block, "block is null");
            return new Fixed(block);
        }

        /// Repeat one position of source across every row of the batch without copying
        /// leaves while in flight. The caller keeps source stable and charged until
        /// delivery unwinds; detaching copies only that single position into an RLE.
        static Column singleRow(Block source, int position)
        {
            requireNonNull(source, "source is null");
            checkIndex(position, source.getPositionCount());
            return new SingleRow(source.getUnderlyingValueBlock(), source.getUnderlyingValuePosition(position));
        }

        /// Repeat SQL NULL for type across every row of the batch.
        ///
        /// Built via BlockBuilder.build() so scalar and Variant types reuse their
        /// static NULL_VALUE_BLOCK with zero heap allocation and charge zero leaf bytes
        /// when detaching with shared leaves (only the RLE shell for count >= 2).
        /// Container types (ROW, ARRAY, MAP) allocate a fixed one-row null prototype
        /// per NullRun, so detaching with shared leaves reuses it without copying and
        /// counts its retained bytes once per distinct NullRun slot. Detaching without
        /// leaf sharing (emitCopy) always copies one row independently per channel.
        static Column nullRun(Type type)
        {
            return new NullRun(type);
        }
    }

    /// Reader callbacks use coordinates relative to the last accepted selection.
    /// A rejected selection must leave the reader unchanged. Loading a column
    /// never implies permission to narrow the reader.
    public static Batch source(int positionCount, int channelCount, Predicate<SelectedPositions> trySelect, IntFunction<Block> getBlock)
    {
        return new Batch(new Reader(positionCount, channelCount, trySelect, getBlock, false));
    }

    /// Like source(), for a reader that never writes into a dictionary it has
    /// lent, so a consumer may keep one beyond its call. See isStableDictionary().
    static Batch sourceWithStableDictionaries(int positionCount, int channelCount, Predicate<SelectedPositions> trySelect, IntFunction<Block> getBlock)
    {
        return new Batch(new Reader(positionCount, channelCount, trySelect, getBlock, true));
    }

    static Batch stable(Page page)
    {
        return new Batch(new Blocks(page));
    }

    private final Borrow borrow;
    private final Rows rows;
    // Explicit projections map a prefix. Columns appended later have consecutive
    // addresses, so appending never has to extend or copy this mapping.
    @Nullable
    private final int[] channels;
    private final int firstAppend;

    private Batch(Storage storage)
    {
        this(new Borrow(storage), new Rows(storage.all), null, 0);
    }

    private Batch(Borrow borrow, Rows rows, @Nullable int[] channels, int firstAppend)
    {
        this.borrow = borrow;
        this.rows = rows;
        this.channels = channels;
        this.firstAppend = firstAppend;
    }

    public int positionCount()
    {
        borrow.checkOpen();
        return rows.all.size();
    }

    public int channelCount()
    {
        borrow.checkOpen();
        return channels == null ? borrow.end : channels.length + (borrow.end - firstAppend);
    }

    public Block block(int channel)
    {
        int address = sourceChannel(channel);
        Storage storage = borrow.storage();
        if (storage.structuralSlots > 0 && address >= storage.width && borrow.slot(address).column instanceof Structural) {
            Copies copies = rows.absolute.isList() ? new Copies() : null;
            return borrow.readMemo(address, rows, copies, new Block[borrow.end]);
        }
        return borrow.read(address, rows, null);
    }

    /// Whether the rows are a list of positions. Only then can a column read
    /// return a view over a list, which is a dictionary of all the rows of
    /// its origin, including those outside these rows.
    boolean isListSelection()
    {
        borrow.checkOpen();
        return rows.absolute.isList();
    }

    /// For an expression that reads only reader columns, the positions of these
    /// rows in the blocks unselectedBlock() lends. Null when a channel is
    /// computed, or there are none. Reading the rows at these positions, as a
    /// stock page processor does, takes no view that copies the positions.
    @Nullable
    SelectedPositions unselectedPositions(List<Integer> channels)
    {
        Storage storage = borrow.storage();
        if (channels.isEmpty()) {
            return null;
        }
        for (int channel : channels) {
            if (sourceChannel(channel) >= storage.width) {
                return null;
            }
        }
        return storage.relative(rows);
    }

    /// The reader's own block of a reader column, with all the rows the reader
    /// holds. Like block(), this loads the column on first use. Keep it only
    /// for this call.
    Block unselectedBlock(int channel)
    {
        int address = sourceChannel(channel);
        Storage storage = borrow.storage();
        checkArgument(address < storage.width, "Channel %s is not a reader column", channel);
        return storage.load(address);
    }

    /// The number of rows in the blocks unselectedBlock() lends
    int unselectedPositionCount()
    {
        return borrow.storage().loadPositionCount();
    }

    /// Whether a block read from a reader column shares the dictionary of the
    /// reader's own block, and the reader never writes into a dictionary it
    /// has lent. Only such a dictionary may outlive the call, and a consumer
    /// that keeps it charges it itself.
    boolean isStableDictionary(int channel, DictionaryBlock block)
    {
        int address = sourceChannel(channel);
        return borrow.storage() instanceof Reader reader &&
                reader.stableDictionaries &&
                address < reader.width &&
                reader.loadedBlock(address) instanceof DictionaryBlock lent &&
                lent.getDictionary() == block.getDictionary();
    }

    /// Whether every column of this batch comes directly from storage whose
    /// dictionaries and RLE values outlive the call, so a filter evaluator
    /// reused across batches cannot cache an overwritten dictionary.
    boolean hasStableDictionaries()
    {
        borrow.checkOpen();
        Storage storage = borrow.storage();
        if (borrow.end != storage.width) {
            return false;
        }
        return storage instanceof Blocks || (storage instanceof Reader reader && reader.stableDictionaries);
    }

    @VisibleForTesting
    SelectedPositions relativePositions()
    {
        return borrow.storage().relative(rows);
    }

    /// Like block() for each channel, in order, except that the views of
    /// value blocks this call takes over the same list of positions can
    /// share one copy of it: views of reader columns, and of computed
    /// columns that the batch selects itself.
    Block[] blocks(int[] channels)
    {
        Storage storage = borrow.storage();
        Block[] blocks = new Block[channels.length];
        if (storage.structuralSlots > 0) {
            for (int channel : channels) {
                borrow.preloadBase(sourceChannel(channel));
            }
            Copies copies = rows.absolute.isList() ? new Copies() : null;
            Block[] memo = new Block[borrow.end];
            for (int i = 0; i < channels.length; i++) {
                blocks[i] = borrow.readMemo(sourceChannel(channels[i]), rows, copies, memo);
            }
            return blocks;
        }
        // A computed view is over a list only when a selection after its
        // origin was a list, and then so are these rows.
        boolean share = channels.length > 1 && rows.absolute.isList();
        Copies copies = null;
        // Load every reader column before taking a view of any. A later load
        // may wait for memory, and views taken before it would hold their
        // positions through the wait. A computed column cached for more rows
        // is selected as it is read, so its view can precede a later load.
        boolean loaded = false;
        for (int i = 0; i < channels.length; i++) {
            int channel = sourceChannel(channels[i]);
            if (channel < storage.width) {
                blocks[i] = storage.load(channel);
                loaded = true;
            }
            else {
                if (copies == null && share) {
                    copies = new Copies();
                }
                blocks[i] = borrow.read(channel, rows, copies);
            }
        }
        if (!loaded) {
            return blocks;
        }

        // The reader's positions can be a list even when these rows are not
        SelectedPositions positions = storage.relative(rows);
        int[] ids = null;
        for (int i = 0; i < channels.length; i++) {
            if (sourceChannel(channels[i]) >= storage.width) {
                continue;
            }
            if (positions.isList() && blocks[i] instanceof ValueBlock block) {
                if (ids == null) {
                    ids = copies == null ? copyOf(positions) : copies.share(positions);
                }
                blocks[i] = block.getPositions(ids, 0, ids.length);
            }
            else {
                blocks[i] = positions.select(blocks[i]);
            }
        }
        return blocks;
    }

    // The caller may reuse its positions once the views are taken
    private static Block view(SelectedPositions positions, Block block, @Nullable Copies copies)
    {
        if (copies == null || !positions.isList() || !(block instanceof ValueBlock value)) {
            return positions.select(block);
        }
        int[] ids = copies.share(positions);
        return value.getPositions(ids, 0, ids.length);
    }

    private static int[] copyOf(SelectedPositions list)
    {
        return copyOfRange(list.getPositions(), list.getOffset(), list.getOffset() + list.size());
    }

    // The copies of lists of positions that the views taken in one call
    // share, by the identity of each list. Most calls see a single list.
    // Views over rows of different origins can see several, in any order.
    private static final class Copies
    {
        private SelectedPositions first;
        private int[] firstIds;
        private Map<SelectedPositions, int[]> others;

        private int[] share(SelectedPositions list)
        {
            if (first == null) {
                first = list;
                firstIds = copyOf(list);
            }
            if (list == first) {
                return firstIds;
            }
            if (others == null) {
                others = new IdentityHashMap<>();
            }
            return others.computeIfAbsent(list, Batch::copyOf);
        }
    }

    // The batch selects a fixed block itself, so that views of it over one
    // list of positions can share a copy of the list.
    private record Fixed(Block block)
            implements Column
    {
        @Override
        public Block load(SelectedPositions positions)
        {
            return positions.select(block);
        }
    }

    private sealed interface ConstantColumn
            extends Column
            permits SingleRow, NullRun
    {
        Block view(int count);

        long reserveBytes(int count, boolean shareLeaves);

        Block detach(int count, boolean shareLeaves);

        long detachedRetainedBytes(Block detached, int count, boolean shareLeaves);

        @Override
        default Block load(SelectedPositions positions)
        {
            return view(positions.size());
        }
    }

    private static final class SingleRow
            implements ConstantColumn
    {
        private final ValueBlock value;
        private final int position;
        private final ValueBlock region;

        private SingleRow(ValueBlock value, int position)
        {
            this.value = value;
            this.position = position;
            this.region = value.getPositionCount() == 1 && position == 0 ? value : value.getRegion(position, 1);
        }

        @Override
        public Block view(int count)
        {
            return RunLengthEncodedBlock.create(region, count);
        }

        @Override
        public long reserveBytes(int count, boolean shareLeaves)
        {
            if (count == 0) {
                return 0;
            }
            long payload = BatchCopy.payloadBytes(value, positionsRange(position, 1), false);
            return count >= 2 ? addExact(RLE_BLOCK_INSTANCE_SIZE, payload) : payload;
        }

        @Override
        public Block detach(int count, boolean shareLeaves)
        {
            if (count == 0) {
                return value.copyPositions(EMPTY_POSITIONS, 0, 0);
            }
            return RunLengthEncodedBlock.create(BatchCopy.copy(value, new int[] {position}, 0, 1), count);
        }

        @Override
        public long detachedRetainedBytes(Block detached, int count, boolean shareLeaves)
        {
            return detached.getRetainedSizeInBytes();
        }
    }

    private static final class NullRun
            implements ConstantColumn
    {
        private final ValueBlock value;
        private final boolean staticNullValue;
        @Nullable
        private ValueBlock empty;

        private NullRun(Type type)
        {
            Block built = requireNonNull(type, "type is null").createBlockBuilder(null, 1, 0).appendNull().build();
            value = built instanceof ValueBlock valueBlock
                    ? valueBlock
                    : built.getUnderlyingValueBlock().getRegion(built.getUnderlyingValuePosition(0), 1);
            staticNullValue = isStaticNullBlock(value);
        }

        private ValueBlock empty()
        {
            if (empty == null) {
                empty = value.copyRegion(0, 0);
            }
            return empty;
        }

        @Override
        public Block view(int count)
        {
            if (count == 0) {
                return empty();
            }
            return RunLengthEncodedBlock.create(value, count);
        }

        @Override
        public long reserveBytes(int count, boolean shareLeaves)
        {
            if (count == 0) {
                return shareLeaves && staticNullValue ? 0 : empty().getRetainedSizeInBytes();
            }
            long shell = count >= 2 ? RLE_BLOCK_INSTANCE_SIZE : 0;
            if (shareLeaves) {
                return staticNullValue ? shell : addExact(shell, value.getRetainedSizeInBytes());
            }
            return addExact(shell, BatchCopy.payloadBytes(value, positionsRange(0, 1), false));
        }

        @Override
        public Block detach(int count, boolean shareLeaves)
        {
            if (count == 0) {
                return shareLeaves ? empty() : value.copyPositions(EMPTY_POSITIONS, 0, 0);
            }
            if (shareLeaves) {
                return RunLengthEncodedBlock.create(value, count);
            }
            return RunLengthEncodedBlock.create(BatchCopy.copy(value, SINGLE_POSITION, 0, 1), count);
        }

        @Override
        public long detachedRetainedBytes(Block detached, int count, boolean shareLeaves)
        {
            if (shareLeaves && staticNullValue) {
                return count >= 2 ? RLE_BLOCK_INSTANCE_SIZE : 0;
            }
            return detached.getRetainedSizeInBytes();
        }
    }

    private static boolean isStaticNullBlock(ValueBlock block)
    {
        return block instanceof ByteArrayBlock ||
                block instanceof ShortArrayBlock ||
                block instanceof IntArrayBlock ||
                block instanceof LongArrayBlock ||
                block instanceof Fixed12Block ||
                block instanceof Int128ArrayBlock ||
                block instanceof BitArrayBlock ||
                block instanceof VariableWidthBlock ||
                block instanceof VariantBlock;
    }

    private sealed interface Structural
            extends Column
            permits PackRow, ExtractRowField
    {
        @Override
        default Block load(SelectedPositions positions)
        {
            throw new UnsupportedOperationException("Structural column must be resolved through Batch");
        }
    }

    private record PackRow(int[] fieldAddresses)
            implements Structural {}

    private record ExtractRowField(int parentAddress, int[] fieldPath)
            implements Structural {}

    private record ProjectRow(int[] fieldChannels)
            implements Column
    {
        @Override
        public Block load(SelectedPositions positions)
        {
            throw new UnsupportedOperationException("Projected structural column must be bound through Batch.project");
        }
    }

    private record ProjectRowField(int sourceChannel, int[] fieldPath)
            implements Column
    {
        @Override
        public Block load(SelectedPositions positions)
        {
            throw new UnsupportedOperationException("Projected structural column must be bound through Batch.project");
        }
    }

    static Column projectRow(int... fieldChannels)
    {
        requireNonNull(fieldChannels, "fieldChannels is null");
        checkArgument(fieldChannels.length > 0, "Row requires at least one field");
        int[] copy = new int[fieldChannels.length];
        for (int i = 0; i < fieldChannels.length; i++) {
            checkArgument(fieldChannels[i] >= 0, "Negative field channel: %s", fieldChannels[i]);
            copy[i] = fieldChannels[i];
        }
        return new ProjectRow(copy);
    }

    static Column projectRowField(int sourceChannel, int... fieldPath)
    {
        checkArgument(sourceChannel >= 0, "Negative source channel: %s", sourceChannel);
        return new ProjectRowField(sourceChannel, copyFieldPath(fieldPath));
    }

    public Batch project(int... channels)
    {
        if (channels.length == channelCount() && isIdentity(channels)) {
            return this;
        }
        int[] mapping = new int[channels.length];
        for (int i = 0; i < channels.length; i++) {
            mapping[i] = sourceChannel(channels[i]);
        }
        return new Batch(borrow, rows, mapping, borrow.end);
    }

    static boolean isIdentity(int[] channels)
    {
        for (int i = 0; i < channels.length; i++) {
            if (channels[i] != i) {
                return false;
            }
        }
        return true;
    }

    /// The factory numbers distinct computations after its input channels.
    /// A null layout forwards the entire expected input followed by those slots.
    Batch project(int inputWidth, @Nullable int[] layout, Column[] computed)
    {
        Borrow result = new Borrow(borrow);
        int base = borrow.end;
        for (int i = 0; i < computed.length; i++) {
            Column column = requireNonNull(computed[i], "column is null");
            if (column instanceof ProjectRow projectRow) {
                int[] fields = new int[projectRow.fieldChannels().length];
                for (int field = 0; field < fields.length; field++) {
                    fields[field] = rebaseChannel(projectRow.fieldChannels()[field], inputWidth, base, i);
                }
                result.add(new PackRow(fields), rows);
            }
            else if (column instanceof ProjectRowField projectField) {
                int parent = rebaseChannel(projectField.sourceChannel(), inputWidth, base, i);
                result.add(resolveRowField(result, parent, projectField.fieldPath()), rows);
            }
            else {
                checkArgument(!(column instanceof Structural), "Use projectRow or projectRowField for structural columns");
                result.add(column, rows);
            }
        }
        if (layout == null && inputWidth == channelCount()) {
            return new Batch(result, rows, channels, firstAppend);
        }

        // Only a direct input has the same addresses as the factory layout.
        // Compose with earlier views and rebase new slots on the actual width.
        if (channels == null && inputWidth == borrow.end && inputWidth == borrow.storage().width) {
            return new Batch(result, rows, layout, result.end);
        }
        int[] mapping = new int[layout == null ? inputWidth + computed.length : layout.length];
        for (int i = 0; i < mapping.length; i++) {
            int channel = layout == null ? i : layout[i];
            mapping[i] = channel < inputWidth ? sourceChannel(channel) : borrow.end + (channel - inputWidth);
        }
        return new Batch(result, rows, mapping, result.end);
    }

    private int rebaseChannel(int channel, int inputWidth, int base, int currentSlot)
    {
        if (channel < inputWidth) {
            return sourceChannel(channel);
        }
        return base + checkIndex(channel - inputWidth, currentSlot);
    }

    private static int[] copyFieldPath(int[] fieldPath)
    {
        requireNonNull(fieldPath, "fieldPath is null");
        checkArgument(fieldPath.length > 0, "fieldPath is empty");
        int[] copy = new int[fieldPath.length];
        for (int i = 0; i < fieldPath.length; i++) {
            checkArgument(fieldPath[i] >= 0, "Negative field index: %s", fieldPath[i]);
            copy[i] = fieldPath[i];
        }
        return copy;
    }

    private static ExtractRowField resolveRowField(Borrow borrow, int parent, int[] fieldPath)
    {
        Storage storage = borrow.storage();
        int index = 0;
        while (index < fieldPath.length && parent >= storage.width) {
            Column column = borrow.slotOrPending(parent).column;
            if (column instanceof PackRow pack) {
                int field = checkIndex(fieldPath[index], pack.fieldAddresses().length);
                parent = pack.fieldAddresses()[field];
                index++;
            }
            else if (column instanceof ExtractRowField existing && existing.fieldPath().length == 0) {
                parent = existing.parentAddress();
            }
            else {
                break;
            }
        }
        int[] remaining = index == 0 ? fieldPath : (index == fieldPath.length ? EMPTY_PATH : copyOfRange(fieldPath, index, fieldPath.length));
        return new ExtractRowField(parent, remaining);
    }

    /// Appended columns become readable after delivery (emit or retainFinal).
    public Batch append(Column column)
    {
        requireNonNull(column, "column is null");
        checkArgument(
                !(column instanceof ProjectRow) && !(column instanceof ProjectRowField) && !(column instanceof Structural),
                "Structural columns must be bound through Batch.project");
        Borrow result = new Borrow(borrow);
        result.add(column, rows);
        return new Batch(result, rows, channels, firstAppend);
    }

    public Batch select(SelectedPositions selected)
    {
        borrow.checkOpen();
        Rows result = rows.select(selected);
        return result == rows ? this : new Batch(borrow, result, channels, firstAppend);
    }

    /// The slot a channel reads. Channels that read the same slot hold the same data.
    int sourceChannel(int channel)
    {
        checkIndex(channel, channelCount());
        if (channels != null) {
            return channel < channels.length ? channels[channel] : firstAppend + (channel - channels.length);
        }
        return channel;
    }

    /// Only a selection changes row coordinates. Every intervening append or
    /// projection shares the same mapping, including for repeated aliases.
    private static final class Rows
    {
        private final SelectedPositions all;
        private final SelectedPositions absolute;
        private final Rows parent;
        private final SelectedPositions selection;
        private SelectedPositions request;
        private Rows result;
        private Map<Rows, SelectedPositions> relative;
        private Rows earliest;
        private SelectedPositions readerCurrent;
        private SelectedPositions readerRelative;
        private int[] measuredChannels;
        private int measuredEnd = -1;
        private long pageBytes = -1;

        private Rows(SelectedPositions all)
        {
            this.all = all;
            absolute = all;
            parent = null;
            selection = all;
        }

        private Rows(Rows parent, SelectedPositions selection)
        {
            this.parent = parent;
            this.selection = selection;
            all = positionsRange(0, selection.size());
            absolute = compose(parent.absolute, selection);
        }

        private Rows select(SelectedPositions selected)
        {
            if (!selected.isList() && selected.getOffset() == 0 && selected.size() == all.size()) {
                return this;
            }
            if (request != selected) {
                result = new Rows(this, selected);
                request = selected;
            }
            return result;
        }

        private SelectedPositions from(Rows origin)
        {
            if (this == origin) {
                return all;
            }
            if (origin.parent == null) {
                return absolute;
            }
            if (origin == parent) {
                return selection;
            }
            if (relative == null) {
                relative = new IdentityHashMap<>();
                relative.put(parent, selection);
                earliest = parent;
            }
            // Walk each actual selection at most once for this view, even
            // when several producers defined slots at different points.
            while (!relative.containsKey(origin)) {
                SelectedPositions previous = compose(earliest.selection, relative.get(earliest));
                earliest = earliest.parent;
                relative.put(earliest, previous);
            }
            return relative.get(origin);
        }

        private static SelectedPositions compose(SelectedPositions positions, SelectedPositions selected)
        {
            int size = positions.size();
            int offset = selected.getOffset();
            int count = selected.size();
            if (!selected.isList()) {
                checkFromIndexSize(offset, count, size);
                if (offset == 0 && count == size) {
                    return positions;
                }
                return positions.subRange(offset, offset + count);
            }

            int[] indices = selected.getPositions();
            boolean identity = !positions.isList() && positions.getOffset() == 0;
            int[] result = identity ? null : new int[count];
            for (int i = 0; i < count; i++) {
                int index = checkIndex(indices[offset + i], size);
                if (!identity) {
                    int source = positions.getOffset() + index;
                    result[i] = positions.isList() ? positions.getPositions()[source] : source;
                }
            }
            return identity ? selected : positionsList(result, 0, count);
        }
    }

    record CopiedPage(Page page, long retainedBytes) {}

    /// Test convenience for copyPage(reserve, true). The returned page may share
    /// detached leaves across repeated channels; callers that reconcile memory
    /// should use copyPage() and its deduplicated retainedBytes.
    @VisibleForTesting
    Page copy(@Nullable LongConsumer reserve)
    {
        return copyPage(reserve, true).page();
    }

    CopiedPage copyPage(@Nullable LongConsumer reserve, boolean shareLeaves)
    {
        Storage storage = borrow.storage();
        int count = positionCount();
        Block[] blocks = new Block[channelCount()];
        if (blocks.length == 0) {
            Page empty = new Page(count);
            return new CopiedPage(empty, empty.getRetainedSizeInBytes());
        }
        if (shareLeaves && storage.structuralSlots > 0) {
            return copyStructural(storage, blocks, count, reserve);
        }

        // Resolve in output order before copying. A later loader may wait for
        // memory. Keep raw blocks in reader coordinates instead of retaining
        // a selected dictionary (and its ids) for every output channel.
        SelectedPositions sourceRows = null;
        // A mixed projection can also reference full computed results from
        // different row sets. Save the mapping together with the resolved block.
        SelectedPositions[] mappings = borrow.end == storage.width ? null : new SelectedPositions[blocks.length];
        ConstantColumn[] constants = null;
        Slot[] constantSlots = null;
        int[] firstOutput = shareLeaves && hasRepeatedChannel(borrow.end) ? new int[borrow.end] : null;
        if (firstOutput != null) {
            fill(firstOutput, -1);
        }
        int[] duplicateOf = null;
        boolean direct = false;
        long pageBytes = Page.getInstanceSizeInBytes(blocks.length);
        long bytes = pageBytes;
        long prefixEstimate = 0;
        int firstDictionary = -1;
        int lastDictionary = -1;
        Copies copies = null;
        for (int i = 0; i < blocks.length; i++) {
            int channel = sourceChannel(i);
            if (firstOutput != null) {
                int first = firstOutput[channel];
                if (first >= 0) {
                    if (duplicateOf == null) {
                        duplicateOf = new int[blocks.length];
                        fill(duplicateOf, -1);
                    }
                    duplicateOf[i] = first;
                    continue;
                }
                firstOutput[channel] = i;
            }
            SelectedPositions selected = rows.all;
            if (channel < storage.width) {
                if (sourceRows == null) {
                    sourceRows = storage.relative(rows);
                    direct = sourceRows.isList() && count > 0 && isIncreasing(sourceRows);
                }
                selected = sourceRows;
                blocks[i] = storage.load(channel);
            }
            else {
                Slot slot = borrow.slot(channel);
                if (slot.column instanceof ConstantColumn constant) {
                    if (constants == null) {
                        constants = new ConstantColumn[blocks.length];
                        constantSlots = new Slot[blocks.length];
                    }
                    constants[i] = constant;
                    constantSlots[i] = slot;
                    if (reserve != null) {
                        bytes = addExact(bytes, constant.reserveBytes(count, shareLeaves));
                    }
                    continue;
                }
                if (slot.column instanceof Structural) {
                    if (copies == null && rows.absolute.isList()) {
                        copies = new Copies();
                    }
                    blocks[i] = borrow.readMemo(channel, rows, copies, new Block[borrow.end]);
                }
                else if (slot.cached != null && slot.positions == slot.origin.all && slot.origin != rows) {
                    // Selecting the full cache here would pin a dictionary id
                    // array per alias across loader and reservation waits.
                    selected = rows.from(slot.origin);
                    blocks[i] = slot.cached;
                    borrow.hold(slot.load);
                }
                else {
                    // A later expression may replace this slot's cached subset.
                    // Views of computed columns over one list can share a copy
                    // of it, but a view in the last channel has none to share.
                    if (copies == null && rows.absolute.isList() && i < blocks.length - 1) {
                        copies = new Copies();
                    }
                    blocks[i] = borrow.read(channel, rows, copies);
                }
            }
            if (mappings != null) {
                mappings[i] = selected;
            }
            if (reserve != null) {
                if (BatchCopy.isVariableWidthDictionary(blocks[i], count)) {
                    if (firstDictionary == -1) {
                        firstDictionary = i;
                        prefixEstimate = bytes - pageBytes;
                    }
                    lastDictionary = i;
                }
                else {
                    bytes = addExact(bytes, BatchCopy.payloadBytes(blocks[i], selected, selected == sourceRows && direct));
                }
            }
        }
        if (reserve != null) {
            reserve.accept(bytes);
            // The initial grant covers the entire prefix. No further grant
            // occurs until all its copies have replaced the estimate.
            bytes -= prefixEstimate;
        }

        // Repeated positions can expand a single large value many times.
        // Keep dictionary compaction for these views, one column at a time.
        int[] dense = null;
        long retainedBytes = pageBytes;
        for (int i = 0; i < blocks.length; i++) {
            if (duplicateOf != null && duplicateOf[i] >= 0) {
                blocks[i] = blocks[duplicateOf[i]];
                continue;
            }
            if (constants != null && constants[i] != null) {
                ConstantColumn constant = constants[i];
                Block detachedBlock = constant.detach(count, shareLeaves);
                blocks[i] = detachedBlock;
                recordConstantLoadedBytes(storage, constantSlots[i], detachedBlock);
                long blockBytes = constant.detachedRetainedBytes(detachedBlock, count, shareLeaves);
                retainedBytes = addExact(retainedBytes, blockBytes);
                if (i < lastDictionary) {
                    if (i > firstDictionary) {
                        bytes -= constant.reserveBytes(count, shareLeaves);
                    }
                    bytes = addExact(bytes, blockBytes);
                }
                continue;
            }
            Block block = blocks[i];
            SelectedPositions selected = mappings == null ? sourceRows : mappings[i];
            if (reserve != null && BatchCopy.isVariableWidthDictionary(block, count)) {
                blocks[i] = BatchCopy.copyDictionary((DictionaryBlock) block, selected, addExact(bytes, sizeOf(dense)), reserve);
                long blockBytes = blocks[i].getRetainedSizeInBytes();
                bytes = addExact(bytes, blockBytes);
                retainedBytes = addExact(retainedBytes, blockBytes);
                continue;
            }
            if (selected.isList() && count > 0 && (selected == sourceRows ? direct : isIncreasing(selected))) {
                blocks[i] = BatchCopy.copy(block, selected.getPositions(), selected.getOffset(), count);
            }
            else {
                Block selectedBlock = selected.select(block);
                if (dense == null) {
                    dense = new int[count];
                    for (int position = 0; position < count; position++) {
                        dense[position] = position;
                    }
                }
                blocks[i] = BatchCopy.copy(selectedBlock, dense, 0, count);
            }
            long blockBytes = blocks[i].getRetainedSizeInBytes();
            retainedBytes = addExact(retainedBytes, blockBytes);
            if (i < lastDictionary) {
                // Only columns between dictionaries still have individual
                // estimates in the running total.
                if (i > firstDictionary) {
                    bytes -= BatchCopy.payloadBytes(block, selected, selected == sourceRows && direct);
                }
                bytes = addExact(bytes, blockBytes);
            }
        }
        return new CopiedPage(new Page(count, blocks), retainedBytes);
    }

    private boolean hasRepeatedChannel(int end)
    {
        if (channels == null || channels.length <= 1) {
            return false;
        }
        if (end > Long.SIZE) {
            return true;
        }
        long seen = 0;
        for (int channel : channels) {
            long bit = 1L << channel;
            if ((seen & bit) != 0) {
                return true;
            }
            seen |= bit;
        }
        return false;
    }

    private CopiedPage copyStructural(Storage storage, Block[] blocks, int count, @Nullable LongConsumer reserve)
    {
        boolean[] needed = new boolean[borrow.end];
        boolean[] derived = new boolean[borrow.end];
        for (int i = 0; i < blocks.length; i++) {
            needed[sourceChannel(i)] = true;
        }
        // Pass 1a (backward): close over PackRow fields and empty-path aliases so
        // every required input is known before deciding derived field extracts.
        for (int address = borrow.end - 1; address >= storage.width; address--) {
            if (!needed[address]) {
                continue;
            }
            Column column = borrow.slot(address).column;
            if (column instanceof PackRow pack) {
                for (int field : pack.fieldAddresses()) {
                    needed[field] = true;
                }
            }
            else if (column instanceof ExtractRowField extract && extract.fieldPath().length == 0) {
                needed[extract.parentAddress()] = true;
                derived[address] = true;
            }
        }
        // Pass 1b (backward): any ExtractRowField with a needed ancestor derives
        // directly from that detached ancestor instead of copying its field alone.
        for (int address = borrow.end - 1; address >= storage.width; address--) {
            if (!needed[address] || derived[address]) {
                continue;
            }
            if (borrow.slot(address).column instanceof ExtractRowField extract && hasNeededAncestor(storage, needed, extract.parentAddress())) {
                derived[address] = true;
                int cursor = extract.parentAddress();
                while (!needed[cursor]) {
                    needed[cursor] = true;
                    derived[cursor] = true;
                    cursor = ((ExtractRowField) borrow.slot(cursor).column).parentAddress();
                }
            }
        }

        // Pass 2 (forward): resolve unique leaf and non-derived extracted slots,
        // and reserve their combined 1x estimate before copying.
        Block[] resolved = new Block[borrow.end];
        SelectedPositions[] mappings = new SelectedPositions[borrow.end];
        SelectedPositions sourceRows = null;
        boolean direct = false;
        long pageBytes = Page.getInstanceSizeInBytes(blocks.length);
        long bytes = pageBytes;
        long prefixEstimate = 0;
        int firstDictionary = -1;
        int lastDictionary = -1;
        Copies copies = null;
        Block[] readMemo = null;
        for (int address = 0; address < borrow.end; address++) {
            if (!needed[address] || derived[address]) {
                continue;
            }
            if (address >= storage.width) {
                Column slotColumn = borrow.slot(address).column;
                if (slotColumn instanceof PackRow pack) {
                    if (reserve != null) {
                        bytes = addExact(bytes, packRowShellBytes(pack));
                    }
                    continue;
                }
                if (slotColumn instanceof ConstantColumn constant) {
                    if (reserve != null) {
                        bytes = addExact(bytes, constant.reserveBytes(count, true));
                    }
                    continue;
                }
            }

            SelectedPositions selected = rows.all;
            Block block;
            if (address < storage.width) {
                if (sourceRows == null) {
                    sourceRows = storage.relative(rows);
                    direct = sourceRows.isList() && count > 0 && isIncreasing(sourceRows);
                }
                selected = sourceRows;
                block = storage.load(address);
            }
            else {
                Slot slot = borrow.slot(address);
                if (slot.column instanceof ExtractRowField) {
                    if (copies == null && rows.absolute.isList()) {
                        copies = new Copies();
                    }
                    if (readMemo == null) {
                        readMemo = new Block[borrow.end];
                    }
                    block = borrow.readMemo(address, rows, copies, readMemo);
                }
                else if (slot.cached != null && slot.positions == slot.origin.all && slot.origin != rows) {
                    selected = rows.from(slot.origin);
                    block = slot.cached;
                    borrow.hold(slot.load);
                }
                else {
                    if (copies == null && rows.absolute.isList()) {
                        copies = new Copies();
                    }
                    block = borrow.read(address, rows, copies);
                }
            }
            resolved[address] = block;
            mappings[address] = selected;
            if (reserve != null) {
                if (BatchCopy.isVariableWidthDictionary(block, count)) {
                    if (firstDictionary == -1) {
                        firstDictionary = address;
                        prefixEstimate = bytes - pageBytes;
                    }
                    lastDictionary = address;
                }
                else {
                    bytes = addExact(bytes, BatchCopy.payloadBytes(block, selected, selected == sourceRows && direct));
                }
            }
        }
        if (reserve != null) {
            reserve.accept(bytes);
            bytes -= prefixEstimate;
        }

        // Pass 3 (forward): detach each physical slot once and assemble structural
        // views over the detached leaves.
        Block[] detached = new Block[borrow.end];
        int[] dense = null;
        long retainedBytes = pageBytes;
        for (int address = 0; address < borrow.end; address++) {
            if (!needed[address]) {
                continue;
            }
            if (address >= storage.width) {
                Slot slot = borrow.slot(address);
                if (slot.column instanceof PackRow pack) {
                    int[] fieldAddresses = pack.fieldAddresses();
                    Block[] fields = new Block[fieldAddresses.length];
                    for (int field = 0; field < fields.length; field++) {
                        fields[field] = detached[fieldAddresses[field]];
                    }
                    detached[address] = RowBlock.fromFieldBlocks(count, fields);
                    long shellBytes = packRowShellBytes(pack);
                    retainedBytes = addExact(retainedBytes, shellBytes);
                    if (address < lastDictionary && address <= firstDictionary) {
                        bytes = addExact(bytes, shellBytes);
                    }
                    continue;
                }
                if (slot.column instanceof ConstantColumn constant) {
                    Block detachedBlock = constant.detach(count, true);
                    detached[address] = detachedBlock;
                    recordConstantLoadedBytes(storage, slot, detachedBlock);
                    long blockBytes = constant.detachedRetainedBytes(detachedBlock, count, true);
                    retainedBytes = addExact(retainedBytes, blockBytes);
                    if (address < lastDictionary) {
                        if (address > firstDictionary) {
                            bytes -= constant.reserveBytes(count, true);
                        }
                        bytes = addExact(bytes, blockBytes);
                    }
                    continue;
                }
            }
            if (derived[address]) {
                ExtractRowField extract = (ExtractRowField) borrow.slot(address).column;
                Block parentDetached = detached[extract.parentAddress()];
                long extraBytes;
                if (extract.fieldPath().length == 0) {
                    detached[address] = parentDetached;
                    extraBytes = 0;
                }
                else {
                    Block stepParent = parentDetached;
                    Block current = parentDetached;
                    for (int field : extract.fieldPath()) {
                        stepParent = current;
                        current = extractSingleRowField(current, field);
                    }
                    detached[address] = current;
                    extraBytes = derivedShellBytes(stepParent, current);
                }
                retainedBytes = addExact(retainedBytes, extraBytes);
                if (address < lastDictionary) {
                    bytes = addExact(bytes, extraBytes);
                }
                continue;
            }

            Block block = resolved[address];
            SelectedPositions selected = mappings[address];
            if (reserve != null && BatchCopy.isVariableWidthDictionary(block, count)) {
                detached[address] = BatchCopy.copyDictionary((DictionaryBlock) block, selected, addExact(bytes, sizeOf(dense)), reserve);
                long blockBytes = detached[address].getRetainedSizeInBytes();
                bytes = addExact(bytes, blockBytes);
                retainedBytes = addExact(retainedBytes, blockBytes);
                continue;
            }
            if (selected.isList() && count > 0 && (selected == sourceRows ? direct : isIncreasing(selected))) {
                detached[address] = BatchCopy.copy(block, selected.getPositions(), selected.getOffset(), count);
            }
            else {
                Block selectedBlock = selected.select(block);
                if (dense == null) {
                    dense = new int[count];
                    for (int position = 0; position < count; position++) {
                        dense[position] = position;
                    }
                }
                detached[address] = BatchCopy.copy(selectedBlock, dense, 0, count);
            }
            long blockBytes = detached[address].getRetainedSizeInBytes();
            retainedBytes = addExact(retainedBytes, blockBytes);
            if (address < lastDictionary) {
                if (address > firstDictionary) {
                    bytes -= BatchCopy.payloadBytes(block, selected, selected == sourceRows && direct);
                }
                bytes = addExact(bytes, blockBytes);
            }
        }

        for (int i = 0; i < blocks.length; i++) {
            blocks[i] = detached[sourceChannel(i)];
        }
        return new CopiedPage(new Page(count, blocks), retainedBytes);
    }

    private static void recordConstantLoadedBytes(Storage storage, Slot slot, Block block)
    {
        if (slot.bytes == 0) {
            long size = block.getSizeInBytes();
            slot.bytes = size;
            storage.computedBytes += size;
        }
    }

    private boolean hasNeededAncestor(Storage storage, boolean[] needed, int address)
    {
        int cursor = address;
        while (true) {
            if (needed[cursor]) {
                return true;
            }
            if (cursor < storage.width) {
                return false;
            }
            if (!(borrow.slot(cursor).column instanceof ExtractRowField extract)) {
                return false;
            }
            cursor = extract.parentAddress();
        }
    }

    private static long packRowShellBytes(PackRow pack)
    {
        return ROW_BLOCK_INSTANCE_SIZE + sizeOfObjectArray(pack.fieldAddresses().length);
    }

    private static long derivedShellBytes(Block stepParent, Block derived)
    {
        if (derived == stepParent || stepParent instanceof RowBlock || derived instanceof ValueBlock) {
            return 0;
        }
        if (derived instanceof RunLengthEncodedBlock) {
            return RLE_BLOCK_INSTANCE_SIZE;
        }
        if (derived instanceof DictionaryBlock derivedDictionary) {
            boolean sharedIds = stepParent instanceof DictionaryBlock parentDictionary &&
                    derivedDictionary.getRawIds() == parentDictionary.getRawIds();
            return DICTIONARY_BLOCK_INSTANCE_SIZE + (sharedIds ? 0 : sizeOf(derivedDictionary.getRawIds()));
        }
        return 0;
    }

    private static Block extractRowField(Block block, int[] fieldPath)
    {
        Block current = block;
        for (int field : fieldPath) {
            current = extractSingleRowField(current, field);
        }
        return current;
    }

    private static Block extractSingleRowField(Block block, int field)
    {
        return switch (block) {
            case RowBlock rowBlock -> rowBlock.getFieldBlock(field);
            case DictionaryBlock dictionaryBlock -> dictionaryBlock.createProjection(((RowBlock) dictionaryBlock.getDictionary()).getFieldBlock(field));
            case RunLengthEncodedBlock rleBlock -> RunLengthEncodedBlock.create(((RowBlock) rleBlock.getValue()).getFieldBlock(field), rleBlock.getPositionCount());
            default -> throw new IllegalArgumentException("Unexpected row block type: " + block.getClass().getSimpleName());
        };
    }

    private static boolean isIncreasing(SelectedPositions positions)
    {
        int[] ids = positions.getPositions();
        for (int i = 1; i < positions.size(); i++) {
            int index = positions.getOffset() + i;
            if (ids[index - 1] >= ids[index]) {
                return false;
            }
        }
        return true;
    }

    /// The caller is done with this input and all its aliases. As with emitFinal,
    /// the reader may narrow to the visible rows only if every delivery was final.
    /// The returned page is independent even if the reader refuses selection.
    ///
    /// Detached leaves are shared across repeated source channels and structural
    /// views, cutting copy work and real heap. Reserve known payload before
    /// copying, then the deduplicated retained size before handing the page back.
    /// Owners that re-measure through Page.getRetainedSizeInBytes() (such as
    /// stock containers that sum per channel or include RowBlock field blocks)
    /// still charge shared leaves per channel after installing the page.
    ///
    /// liveBytes is the size of the owner's other state in this allocation, including
    /// any scratch space. It must stay stable through the copy and any memory wait.
    /// This does not bound peak allocation. The owner remeasures after installing
    /// the page and closes its memory on failure.
    public Page retainFinal(OperatorMemory.Allocation allocation, long liveBytes)
    {
        return retainFinalCopy(allocation, liveBytes).page();
    }

    CopiedPage retainFinalCopy(OperatorMemory.Allocation allocation, long liveBytes)
    {
        requireNonNull(allocation, "allocation is null");
        checkArgument(liveBytes >= 0, "liveBytes is negative");
        // Replace this copy's share in one step before each wait. Remap
        // scratch can die before the payload grant, even when it was larger.
        long previous = allocation.bytes();
        return retainFinal(bytes -> allocation.setAndWait(Math.max(previous, addExact(liveBytes, bytes))));
    }

    /// Detach this final input using the caller's reservation callback (for
    /// example, a task-level LocalMemoryContext on a build sink) and return the
    /// detached page together with its deduplicated retained byte size.
    ///
    /// reserve must either hold the requested grant until the next call (or
    /// caller cleanup) or throw to abort the copy. It must never return normally
    /// after its underlying memory context has been closed or abandoned.
    CopiedPage retainFinal(LongConsumer reserve)
    {
        requireNonNull(reserve, "reserve is null");
        Batch input = acquire(true);
        CopiedPage copied;
        try {
            copied = input.copyPage(reserve, true);
        }
        finally {
            input.release();
        }
        reserve.accept(copied.retainedBytes());
        return copied;
    }

    /// Each downstream call gets a separate lifetime, even for a pass-through.
    Batch acquire(boolean lastUse)
    {
        Storage storage = borrow.storage();
        boolean maySelect = lastUse && borrow.maySelect;
        Borrow child = !borrow.active && lastUse ? borrow : new Borrow(storage);
        storage.publish(borrow);
        try {
            if (maySelect && storage.narrow(rows) && storage.cachedSlots != 0) {
                // Even apparently computed slots can alias the old reader buffers.
                for (Slot slot : storage.slots) {
                    if (slot.cached != null) {
                        storage.uncache(slot);
                        if (storage.cachedSlots == 0) {
                            break;
                        }
                    }
                }
                storage.releaseDead();
            }
        }
        catch (RuntimeException | Error failure) {
            storage.restore(child.start);
            try {
                storage.releaseDead();
            }
            catch (RuntimeException | Error releaseFailure) {
                failure.addSuppressed(releaseFailure);
            }
            throw failure;
        }
        child.end = borrow.end;
        child.active = true;
        child.maySelect = maySelect;
        child.parent = null;
        child.storage = storage;
        child.pending = null;
        return child == borrow ? this : new Batch(child, rows, channels, firstAppend);
    }

    void release()
    {
        Storage storage = borrow.storage;
        if (storage == null) {
            borrow.pending = null;
            borrow.parent = null;
            return;
        }
        checkState(Thread.currentThread() == borrow.owner, "Batch used outside its call");
        // Settle every load before any column runs, so a failed release
        // cannot leave this borrow open or skip another load.
        storage.restore(borrow.start);
        borrow.storage = null;
        borrow.pending = null;
        borrow.parent = null;
        if (borrow.holds != null) {
            for (Load load : borrow.holds) {
                load.holders--;
                if (load.holder == borrow) {
                    load.holder = null;
                }
                if (load.holders == 0 && !load.cached) {
                    storage.dead(load);
                }
            }
            borrow.holds = null;
        }
        storage.releaseDead();
    }

    @Nullable
    Page stablePage()
    {
        Storage storage = borrow.storage();
        // Stable regions borrow only the producer's backing. A list may
        // reference recyclable position ids, so leave it on the copy path.
        if (!(storage instanceof Blocks blocks) || rows.absolute.isList() || borrow.end != storage.width) {
            return null;
        }
        Page page = channels == null ? blocks.page : blocks.page.getColumns(channels);
        return page.getRegion(rows.absolute.getOffset(), rows.absolute.size());
    }

    long loadedBytes()
    {
        Storage storage = borrow.storage();
        if (channels != null && channelCount() == 0) {
            return 0;
        }
        SelectedPositions positions = rows.absolute;
        boolean structural = storage.structuralSlots > 0;
        if (storage instanceof Blocks blocks && !positions.isList() && (positions != storage.all || channels != null || structural)) {
            // An append keeps the same physical prefix unless it adds structural slots.
            // Measure it once on unwind, even when several stages shared a projected page.
            if (rows.pageBytes < 0 || rows.measuredChannels != channels || (structural && rows.measuredEnd != borrow.end)) {
                long bytes = 0;
                int count = structural ? channelCount() : (channels == null ? storage.width : channels.length);
                long[] seenMask = storage.width > Long.SIZE ? null : new long[1];
                boolean[] seen = storage.width > Long.SIZE ? new boolean[storage.width] : null;
                for (int i = 0; i < count; i++) {
                    bytes += baseChannelBytes(blocks, sourceChannel(i), positions, seenMask, seen);
                }
                rows.pageBytes = bytes;
                rows.measuredChannels = channels;
                rows.measuredEnd = borrow.end;
            }
            return rows.pageBytes + storage.computedBytes;
        }
        return storage.loadedBytes + storage.computedBytes;
    }

    /// Estimate per-row byte size over channels from already-loaded or cached
    /// storage only. Never triggers a reader or column load, and divides each
    /// loaded block by its own position count rather than a filtered row count.
    long loadedRowSize(int[] channels)
    {
        Storage storage = borrow.storage();
        long rowSize = 0;
        for (int channel : channels) {
            rowSize += loadedAddressRowSize(storage, sourceChannel(channel));
        }
        return rowSize;
    }

    private long loadedAddressRowSize(Storage storage, int address)
    {
        if (address < storage.width) {
            Block block = storage.loadedBlock(address);
            return block == null ? 0 : blockRowSize(block);
        }
        Slot slot = borrow.slot(address);
        if (slot.cached != null) {
            return blockRowSize(slot.cached);
        }
        return switch (slot.column) {
            case Fixed fixed -> blockRowSize(fixed.block());
            case SingleRow singleRow -> singleRow.region.getSizeInBytes();
            case NullRun nullRun -> nullRun.value.getSizeInBytes();
            case PackRow pack -> {
                long size = 0;
                for (int field : pack.fieldAddresses()) {
                    size += loadedAddressRowSize(storage, field);
                }
                yield size;
            }
            case ExtractRowField extract -> {
                Block parent = loadedBlock(storage, extract.parentAddress());
                if (parent == null) {
                    yield 0;
                }
                Block extracted = extract.fieldPath().length == 0 ? parent : extractRowField(parent, extract.fieldPath());
                yield blockRowSize(extracted);
            }
            default -> 0;
        };
    }

    @Nullable
    private Block loadedBlock(Storage storage, int address)
    {
        if (address < storage.width) {
            return storage.loadedBlock(address);
        }
        Slot slot = borrow.slot(address);
        if (slot.cached != null) {
            return slot.cached;
        }
        if (slot.column instanceof Fixed fixed) {
            return fixed.block();
        }
        if (slot.column instanceof SingleRow singleRow) {
            return singleRow.region;
        }
        if (slot.column instanceof NullRun nullRun) {
            return nullRun.value;
        }
        if (slot.column instanceof ExtractRowField extract) {
            Block parent = loadedBlock(storage, extract.parentAddress());
            if (parent == null) {
                return null;
            }
            return extract.fieldPath().length == 0 ? parent : extractRowField(parent, extract.fieldPath());
        }
        return null;
    }

    private static long blockRowSize(Block block)
    {
        int positions = block.getPositionCount();
        return positions == 0 ? 0 : block.getSizeInBytes() / positions;
    }

    private long baseChannelBytes(Blocks blocks, int address, SelectedPositions positions, @Nullable long[] seenMask, @Nullable boolean[] seen)
    {
        if (address < blocks.width) {
            if (seen == null) {
                long bit = 1L << address;
                if ((seenMask[0] & bit) != 0) {
                    return 0;
                }
                seenMask[0] |= bit;
            }
            else if (seen[address]) {
                return 0;
            }
            else {
                seen[address] = true;
            }
            return blocks.page.getBlock(address).getRegionSizeInBytes(positions.getOffset(), positions.size());
        }
        if (blocks.structuralSlots == 0) {
            return 0;
        }
        Column column = borrow.slot(address).column;
        if (column instanceof PackRow pack) {
            long bytes = 0;
            for (int field : pack.fieldAddresses()) {
                bytes += baseChannelBytes(blocks, field, positions, seenMask, seen);
            }
            return bytes;
        }
        if (column instanceof ExtractRowField extract) {
            return baseChannelBytes(blocks, extract.parentAddress(), positions, seenMask, seen);
        }
        return 0;
    }

    private static final class Borrow
    {
        private final Thread owner = Thread.currentThread();
        private final int start;
        private int end;
        private Storage storage;
        private Borrow parent;
        private Slot pending;
        private boolean active;
        private boolean maySelect;
        // The loaded blocks this delivery has read, including from the cache
        @Nullable
        private List<Load> holds;

        private Borrow(Storage storage)
        {
            this.storage = storage;
            start = storage.size();
            end = start;
            maySelect = true;
        }

        private Borrow(Borrow input)
        {
            input.checkOpen();
            parent = input.parent == null ? input : input.parent;
            start = parent.end;
            end = input.end;
            maySelect = input.maySelect;
            // Unpublished siblings can share a prefix, but the prefix must
            // never acquire a reference to a child's loader or cached block.
            pending = input.pending;
        }

        private void add(Column column, Rows origin)
        {
            pending = new Slot(pending, column, origin);
            end++;
        }

        private void checkOpen()
        {
            storage();
        }

        private Storage storage()
        {
            Storage current = parent == null ? storage : parent.storage;
            checkState(current != null && Thread.currentThread() == owner, "Batch used outside its call");
            return current;
        }

        private Slot slot(int address)
        {
            Storage current = storage();
            checkState(pending == null || address < start, "Appended columns require acquire before reading");
            return current.slots.get(address - current.width);
        }

        private Slot slotOrPending(int address)
        {
            Storage current = storage();
            if (address < start) {
                return current.slots.get(address - current.width);
            }
            int cursor = end - 1;
            Slot slot = pending;
            while (cursor > address) {
                slot = slot.previous;
                cursor--;
            }
            return requireNonNull(slot, "Missing pending slot");
        }

        private void preloadBase(int address)
        {
            Storage current = storage();
            if (address < current.width) {
                current.load(address);
                return;
            }
            Column column = slot(address).column;
            if (column instanceof PackRow pack) {
                for (int field : pack.fieldAddresses()) {
                    preloadBase(field);
                }
            }
            else if (column instanceof ExtractRowField extract) {
                preloadBase(extract.parentAddress());
            }
        }

        private Block readMemo(int channel, Rows rows, @Nullable Copies copies, Block[] memo)
        {
            Block existing = memo[channel];
            if (existing != null) {
                return existing;
            }
            Storage current = storage();
            Block result;
            if (channel < current.width) {
                result = view(current.relative(rows), current.load(channel), copies);
            }
            else {
                Slot slot = slot(channel);
                if (slot.column instanceof PackRow pack) {
                    int[] fieldAddresses = pack.fieldAddresses();
                    Block[] fields = new Block[fieldAddresses.length];
                    for (int field = 0; field < fields.length; field++) {
                        fields[field] = readMemo(fieldAddresses[field], rows, copies, memo);
                    }
                    result = RowBlock.fromFieldBlocks(rows.all.size(), fields);
                }
                else if (slot.column instanceof ExtractRowField extract) {
                    Block parent = readMemo(extract.parentAddress(), rows, copies, memo);
                    result = extract.fieldPath().length == 0 ? parent : extractRowField(parent, extract.fieldPath());
                }
                else {
                    result = read(channel, rows, copies);
                }
            }
            memo[channel] = result;
            return result;
        }

        private Block read(int channel, Rows rows, @Nullable Copies copies)
        {
            Storage current = storage();
            if (channel < current.width) {
                return view(current.relative(rows), current.load(channel), copies);
            }
            Slot slot = slot(channel);
            if (slot.column instanceof Structural) {
                return readMemo(channel, rows, copies, new Block[end]);
            }
            SelectedPositions positions = rows.from(slot.origin);
            if (slot.cached != null) {
                if (slot.positions == positions) {
                    hold(slot.load);
                    return slot.cached;
                }
                if (slot.positions == slot.origin.all) {
                    hold(slot.load);
                    if (slot.column instanceof ConstantColumn constant) {
                        return constant.view(positions.size());
                    }
                    return view(positions, slot.cached, copies);
                }
            }
            Block block;
            Load load = null;
            if (slot.column instanceof Fixed fixed) {
                block = view(positions, fixed.block(), copies);
            }
            else if (slot.column instanceof ConstantColumn constant) {
                block = constant.view(positions.size());
            }
            else {
                // Release a cached subset no call holds before the load can wait for memory
                current.uncache(slot);
                current.releaseDead();
                block = requireNonNull(slot.column.load(positions), "column returned null");
                load = new Load(slot.column, block);
                hold(load);
            }
            checkArgument(block.getPositionCount() == positions.size(), "Wrong column position count");
            long bytes = block.getSizeInBytes();
            slot.bytes += bytes;
            current.computedBytes += bytes;
            // A reentrant read during the load may have cached another subset
            current.uncache(slot);
            current.cachedSlots++;
            slot.positions = positions;
            slot.cached = block;
            slot.load = load;
            if (load != null) {
                load.cached = true;
            }
            current.releaseDead();
            return block;
        }

        // The block stays alive until the delivery this call belongs to ends
        private void hold(@Nullable Load load)
        {
            Borrow delivery = parent == null ? this : parent;
            if (load == null || load.holder == delivery) {
                return;
            }
            if (delivery.holds == null) {
                delivery.holds = new ArrayList<>();
            }
            delivery.holds.add(load);
            load.holders++;
            load.holder = delivery;
        }
    }

    /// Only published computations appear on this stack. A suspended call
    /// still sees its own prefix. The caller can prepare other layouts without
    /// putting their storage or cached results in its input.
    private static class Storage
    {
        final SelectedPositions all;
        final int width;
        long loadedBytes;
        int structuralSlots;
        private List<Slot> slots;
        private long computedBytes;
        private int cachedSlots;
        // Loads no delivery holds or cache references, still to be released
        @Nullable
        private List<Load> dead;

        Storage(int size, int width)
        {
            all = positionsRange(0, size);
            checkArgument(width >= 0, "Negative channel count");
            this.width = width;
        }

        private int size()
        {
            return width + (slots == null ? 0 : slots.size());
        }

        private void publish(Borrow borrow)
        {
            if (borrow.pending != null) {
                checkState(size() == borrow.start, "Unrelated batch is active");
                if (slots == null) {
                    slots = new ArrayList<>();
                }
                // The tail links run newest first. Reverse just the newly
                // published suffix when it contains more than one slot.
                int first = slots.size();
                for (Slot slot = borrow.pending; slot != null; slot = slot.previous) {
                    slots.add(slot);
                    if (slot.column instanceof Structural) {
                        structuralSlots++;
                    }
                }
                if (slots.size() > first + 1) {
                    Collections.reverse(slots.subList(first, slots.size()));
                }
            }
        }

        private void restore(int end)
        {
            while (size() > end) {
                Slot slot = slots.removeLast();
                if (slot.column instanceof Structural) {
                    structuralSlots--;
                }
                computedBytes -= slot.bytes;
                uncache(slot);
                slot.bytes = 0;
            }
        }

        private void uncache(Slot slot)
        {
            if (slot.cached == null) {
                return;
            }
            Load load = slot.load;
            cachedSlots--;
            slot.cached = null;
            slot.positions = null;
            slot.load = null;
            if (load != null) {
                load.cached = false;
                if (load.holders == 0) {
                    dead(load);
                }
            }
        }

        private void dead(Load load)
        {
            if (dead == null) {
                dead = new ArrayList<>();
            }
            dead.add(load);
        }

        // Run once the batch is consistent. A failed release does not stop the others.
        private void releaseDead()
        {
            Throwable failure = null;
            while (dead != null) {
                List<Load> loads = dead;
                dead = null;
                for (Load load : loads) {
                    try {
                        load.column.release(load.block);
                    }
                    catch (RuntimeException | Error e) {
                        if (failure == null) {
                            failure = e;
                        }
                        else if (failure != e) {
                            failure.addSuppressed(e);
                        }
                    }
                }
            }
            if (failure != null) {
                throwIfUnchecked(failure);
            }
        }

        Block load(int channel)
        {
            throw new IndexOutOfBoundsException(channel);
        }

        // The rows of each block load() returns
        int loadPositionCount()
        {
            return all.size();
        }

        @Nullable
        Block loadedBlock(int channel)
        {
            return null;
        }

        SelectedPositions relative(Rows rows)
        {
            return rows.absolute;
        }

        boolean narrow(Rows rows)
        {
            return false;
        }
    }

    private static final class Slot
    {
        private final Slot previous;
        private final Column column;
        private final Rows origin;
        private Block cached;
        private SelectedPositions positions;
        // The load that returned the cached block, if any
        @Nullable
        private Load load;
        private long bytes;

        private Slot(@Nullable Slot previous, Column column, Rows origin)
        {
            this.previous = previous;
            this.column = column;
            this.origin = origin;
        }
    }

    /// A block a column returned. It dies once no delivery holds it and no
    /// slot caches it, and the column releases it then.
    private static final class Load
    {
        private final Column column;
        private final Block block;
        private int holders;
        private boolean cached;
        // The delivery that held it most recently, to skip repeated reads
        @Nullable
        private Borrow holder;

        private Load(Column column, Block block)
        {
            this.column = column;
            this.block = block;
        }
    }

    private static final class Blocks
            extends Storage
    {
        private final Page page;

        private Blocks(Page page)
        {
            super(page.getPositionCount(), page.getChannelCount());
            this.page = page;
            loadedBytes = page.getSizeInBytes();
        }

        @Override
        Block load(int channel)
        {
            return page.getBlock(channel);
        }

        @Override
        Block loadedBlock(int channel)
        {
            return page.getBlock(channel);
        }
    }

    private static final class Reader
            extends Storage
    {
        private final Predicate<SelectedPositions> trySelect;
        private final IntFunction<Block> getBlock;
        private final boolean stableDictionaries;
        private SelectedPositions current = all;
        private SelectedPositions attempted;
        private Block[] blocks;

        private Reader(int size, int width, Predicate<SelectedPositions> trySelect, IntFunction<Block> getBlock, boolean stableDictionaries)
        {
            super(size, width);
            this.trySelect = requireNonNull(trySelect, "trySelect is null");
            this.getBlock = requireNonNull(getBlock, "getBlock is null");
            this.stableDictionaries = stableDictionaries;
        }

        @Override
        boolean narrow(Rows rows)
        {
            SelectedPositions positions = rows.absolute;
            if (positions == attempted || positions.size() >= current.size()) {
                return false;
            }
            attempted = positions;
            if (positions.isList() && !isIncreasing(positions)) {
                return false;
            }
            if (!trySelect.test(relative(rows))) {
                return false;
            }
            current = positions;
            blocks = null;
            return true;
        }

        @Override
        Block load(int channel)
        {
            if (blocks == null) {
                blocks = new Block[width];
            }
            if (blocks[channel] == null) {
                Block block = requireNonNull(getBlock.apply(channel), "reader returned null");
                checkArgument(block.getPositionCount() == current.size(), "Wrong reader position count");
                blocks[channel] = block;
                loadedBytes += block.getSizeInBytes();
            }
            return blocks[channel];
        }

        @Override
        @Nullable
        Block loadedBlock(int channel)
        {
            return blocks == null ? null : blocks[channel];
        }

        @Override
        int loadPositionCount()
        {
            return current.size();
        }

        // Slots keep their original coordinates. Only this boundary translates
        // back to positions in the reader's most recently accepted selection.
        @Override
        SelectedPositions relative(Rows rows)
        {
            // A second selection directly over the accepted one is already
            // in reader coordinates, even when both are sparse lists.
            if (rows.parent != null && rows.parent.absolute == current) {
                return rows.selection;
            }
            SelectedPositions positions = rows.absolute;
            if (current == all) {
                return positions;
            }
            if (rows.readerCurrent == current) {
                return rows.readerRelative;
            }
            SelectedPositions translated;
            int count = positions.size();
            int start = current.getOffset();
            if (current.isList() == positions.isList() && (!current.isList() || current.getPositions() == positions.getPositions())) {
                int offset = positions.getOffset() - start;
                checkFromIndexSize(offset, count, current.size());
                translated = positionsRange(offset, count);
            }
            else {
                int[] result = new int[count];
                for (int i = 0; i < count; i++) {
                    int index = positions.getOffset() + i;
                    int row = positions.isList() ? positions.getPositions()[index] : index;
                    int source = current.isList() ? binarySearch(current.getPositions(), start, start + current.size(), row) : row;
                    result[i] = checkIndex(source - start, current.size());
                }
                translated = positionsList(result, 0, count);
            }
            rows.readerCurrent = current;
            rows.readerRelative = translated;
            return translated;
        }
    }
}
