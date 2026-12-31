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
package io.trino.operator.output;

import com.google.common.annotations.VisibleForTesting;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ValueBlock;
import io.trino.type.BlockTypeOperators.BlockPositionIsIdentical;
import it.unimi.dsi.fastutil.ints.IntArrays;
import it.unimi.dsi.fastutil.ints.IntOpenHashSet;
import jakarta.annotation.Nullable;

import java.util.Optional;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Verify.verify;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.trino.operator.output.PositionsAppenderUtil.calculateBlockResetSize;
import static io.trino.operator.output.PositionsAppenderUtil.calculateNewArraySize;
import static java.lang.Math.max;
import static java.util.Objects.checkFromIndexSize;
import static java.util.Objects.requireNonNull;

/**
 * Dispatches the {@link #append} and {@link #appendRle} methods to the {@link #delegate} depending on the input {@link Block} class.
 */
public final class UnnestingPositionsAppender
{
    private static final int INSTANCE_SIZE = instanceSize(UnnestingPositionsAppender.class);
    // the scratch that seals a run is indexed by source id, so runs of larger dictionaries are flattened instead
    private static final int MAX_SEALED_DICTIONARY_SIZE = 1 << 16;
    // a page's local dictionary falls back to flat when it saves less than a tenth of the flattened size; while the page
    // fills, only once it holds enough rows, or a quarter of the page, to judge
    private static final double LOCAL_DICTIONARY_MAX_SIZE_RATIO = 0.9;
    private static final int LOCAL_DICTIONARY_MIN_FALLBACK_ROWS = 256;
    private static final int LOCAL_DICTIONARY_MIN_FALLBACK_PAGE_DIVISOR = 4;

    // The initial state will transition to either the DICTIONARY or RLE state, and from there to the DIRECT state if necessary.
    private enum State
    {
        UNINITIALIZED, DICTIONARY, RLE, DIRECT
    }

    private final PositionsAppender delegate;
    @Nullable
    private final BlockPositionIsIdentical identicalOperator;
    private final boolean allowLocalDictionary;

    private State state = State.UNINITIALIZED;

    @Nullable
    private ValueBlock dictionary;
    private double averageDictionaryEntrySizeInBytes;
    private int initialDictionaryEntryCount = 1024;
    @Nullable
    private DictionaryIdsBuilder dictionaryIdsBuilder;

    // In the DICTIONARY state, the runs of earlier dictionaries can be sealed into a local dictionary whose entries the
    // delegate holds. The first sealedRows ids are local ids into those entries, and the rest are the open run's ids into
    // its dictionary, which is non-null while a run is open.
    private int sealedRows;
    private int localEntryCount;
    private long sealedFlattenedSizeInBytes;

    @Nullable
    private ValueBlock rleValue;
    private int rlePositionCount;

    public UnnestingPositionsAppender(PositionsAppender delegate, Optional<BlockPositionIsIdentical> identicalOperator, boolean allowLocalDictionary)
    {
        this.delegate = requireNonNull(delegate, "delegate is null");
        this.identicalOperator = identicalOperator.orElse(null);
        checkArgument(!allowLocalDictionary || !(delegate instanceof RowPositionsAppender), "Row values cannot use a local dictionary");
        this.allowLocalDictionary = allowLocalDictionary;
    }

    public void appendRange(Block source, int offset, int length)
    {
        if (length == 0) {
            return;
        }

        switch (source) {
            case RunLengthEncodedBlock rleBlock -> {
                appendRle(rleBlock.getValue(), length);
            }
            case DictionaryBlock dictionaryBlock -> {
                ValueBlock dictionary = dictionaryBlock.getDictionary();
                if (state == State.DICTIONARY && this.dictionary == dictionary) {
                    dictionaryIdsBuilder.appendRange(dictionaryBlock, offset, length);
                }
                else if (opensDictionaryRun(dictionary)) {
                    startDictionary(dictionary);
                    dictionaryIdsBuilder.appendRange(dictionaryBlock, offset, length);
                }
                else {
                    transitionToDirect();

                    int[] rawIds = dictionaryBlock.getRawIds();
                    int rawOffset = dictionaryBlock.getRawIdsOffset();
                    checkFromIndexSize(rawOffset + offset, length, rawIds.length);
                    delegate.append(rawIds, rawOffset + offset, length, dictionary);
                }
            }
            case ValueBlock valueBlock -> {
                transitionToDirect();
                delegate.appendRange(valueBlock, offset, length);
            }
        }
    }

    public void append(int[] positions, int offset, int length, Block source)
    {
        if (length == 0) {
            return;
        }

        switch (source) {
            case RunLengthEncodedBlock rleBlock -> {
                appendRle(rleBlock.getValue(), length);
            }
            case DictionaryBlock dictionaryBlock -> {
                ValueBlock dictionary = dictionaryBlock.getDictionary();
                if (state == State.DICTIONARY && this.dictionary == dictionary) {
                    dictionaryIdsBuilder.appendPositions(positions, offset, length, dictionaryBlock);
                }
                else if (opensDictionaryRun(dictionary)) {
                    startDictionary(dictionary);
                    dictionaryIdsBuilder.appendPositions(positions, offset, length, dictionaryBlock);
                }
                else {
                    transitionToDirect();

                    int[] dictionaryPositions = new int[length];
                    for (int i = 0; i < length; i++) {
                        dictionaryPositions[i] = dictionaryBlock.getId(positions[offset + i]);
                    }
                    delegate.append(dictionaryPositions, 0, length, dictionary);
                }
            }
            case ValueBlock valueBlock -> {
                transitionToDirect();
                delegate.append(positions, offset, length, valueBlock);
            }
        }
    }

    public void appendRle(ValueBlock value, int positionCount)
    {
        if (positionCount == 0) {
            return;
        }

        if (state == State.DICTIONARY) {
            transitionToDirect();
        }
        if (identicalOperator == null) {
            transitionToDirect();
        }

        if (state == State.UNINITIALIZED) {
            state = State.RLE;
            rleValue = value;
            rlePositionCount = positionCount;
            return;
        }
        if (state == State.RLE) {
            if (identicalOperator.isIdentical(rleValue, 0, value, 0)) {
                // the values match. we can just add positions.
                rlePositionCount += positionCount;
                return;
            }
            transitionToDirect();
        }

        verify(state == State.DIRECT);
        delegate.appendRle(value, positionCount);
    }

    public void append(int position, Block source)
    {
        if (state == State.DICTIONARY && source instanceof DictionaryBlock dictionaryBlock) {
            if (hasSealedRowsOnly() && isSealable(dictionaryBlock.getDictionary())) {
                // a run was sealed, so open the next one
                startDictionary(dictionaryBlock.getDictionary());
            }
            if (dictionaryBlock.getDictionary() == dictionary) {
                dictionaryIdsBuilder.append(dictionaryBlock.getId(position));
                return;
            }
        }
        if (state != State.DIRECT) {
            transitionToDirect();
        }

        switch (source) {
            case RunLengthEncodedBlock runLengthEncodedBlock -> delegate.append(0, runLengthEncodedBlock.getValue());
            case DictionaryBlock dictionaryBlock -> delegate.append(dictionaryBlock.getId(position), dictionaryBlock.getDictionary());
            case ValueBlock valueBlock -> delegate.append(position, valueBlock);
        }
    }

    /**
     * True when appending a dictionary block of {@code dictionary} that does not continue the open run opens a new run.
     * After a seal, only a dictionary that can be sealed too opens one, so every run beside sealed rows can be sealed.
     */
    private boolean opensDictionaryRun(ValueBlock dictionary)
    {
        return state == State.UNINITIALIZED || (hasSealedRowsOnly() && isSealable(dictionary));
    }

    /**
     * True when earlier dictionary runs were sealed and no run is open.
     */
    private boolean hasSealedRowsOnly()
    {
        return state == State.DICTIONARY && dictionary == null;
    }

    private static boolean isSealable(ValueBlock dictionary)
    {
        return dictionary.getPositionCount() <= MAX_SEALED_DICTIONARY_SIZE;
    }

    private void startDictionary(ValueBlock dictionary)
    {
        state = State.DICTIONARY;
        this.dictionary = dictionary;
        if (dictionaryIdsBuilder == null) {
            dictionaryIdsBuilder = new DictionaryIdsBuilder(initialDictionaryEntryCount);
        }
        // computed once per dictionary because the flattened size is estimated on every fullness check
        this.averageDictionaryEntrySizeInBytes = dictionary.getSizeInBytes() / (double) dictionary.getPositionCount();
    }

    private void transitionToDirect()
    {
        if (state == State.DICTIONARY) {
            int[] dictionaryIds = dictionaryIdsBuilder.getDictionaryIds();
            if (sealedRows > 0) {
                // the delegate holds the local dictionary entries, so replace them with the sealed rows
                Block entries = delegate.build();
                if (entries instanceof RunLengthEncodedBlock rleEntries) {
                    delegate.appendRle(rleEntries.getValue(), sealedRows);
                }
                else {
                    delegate.append(dictionaryIds, 0, sealedRows, (ValueBlock) entries);
                }
            }
            if (dictionary != null) {
                delegate.append(dictionaryIds, sealedRows, dictionaryIdsBuilder.size() - sealedRows, dictionary);
            }
            resetDictionary();
        }
        else if (state == State.RLE) {
            delegate.appendRle(rleValue, rlePositionCount);
            rleValue = null;
            rlePositionCount = 0;
        }
        state = State.DIRECT;
    }

    public Block build()
    {
        Block result = switch (state) {
            case DICTIONARY -> buildDictionary();
            case RLE -> RunLengthEncodedBlock.create(rleValue, rlePositionCount);
            case UNINITIALIZED, DIRECT -> delegate.build();
        };

        reset();

        return result;
    }

    private Block buildDictionary()
    {
        if (sealedRows == 0) {
            return DictionaryBlock.create(dictionaryIdsBuilder.size(), dictionary, dictionaryIdsBuilder.getDictionaryIds());
        }
        checkState(dictionary == null, "open dictionary run must be sealed before building");
        return DictionaryBlock.create(sealedRows, delegate.build(), dictionaryIdsBuilder.getDictionaryIds());
    }

    public void reset()
    {
        state = State.UNINITIALIZED;
        resetDictionary();
        rleValue = null;
        rlePositionCount = 0;
        delegate.reset();
    }

    private void resetDictionary()
    {
        if (dictionaryIdsBuilder != null) {
            // the ids cover the sealed rows and the open run
            initialDictionaryEntryCount = max(initialDictionaryEntryCount, calculateBlockResetSize(dictionaryIdsBuilder.size()));
            dictionaryIdsBuilder = null;
            dictionary = null;
            averageDictionaryEntrySizeInBytes = 0;
            sealedRows = 0;
            localEntryCount = 0;
            sealedFlattenedSizeInBytes = 0;
        }
    }

    public long getRetainedSizeInBytes()
    {
        // the dictionary is excluded because the input page holds the current one; stale ones, including those of row fields,
        // are sealed, flattened or flushed before each page, and all of them before release
        return INSTANCE_SIZE +
                delegate.getRetainedSizeInBytes() +
                (dictionaryIdsBuilder != null ? dictionaryIdsBuilder.getRetainedSizeInBytes() : 0) +
                (rleValue != null ? rleValue.getRetainedSizeInBytes() : 0);
    }

    public long getSizeInBytes()
    {
        return delegate.getSizeInBytes() +
                // dictionary size is not included due to the expense of the calculation, but we can account for the ids size
                (dictionaryIdsBuilder != null ? dictionaryIdsBuilder.size() * (long) Integer.BYTES : 0) +
                (rleValue != null ? rleValue.getSizeInBytes() : 0);
    }

    void addSizesToAccumulator(PositionsAppenderSizeAccumulator accumulator)
    {
        long sizeInBytes = getSizeInBytes();
        long directSizeInBytes = switch (state) {
            case UNINITIALIZED, DIRECT -> sizeInBytes;
            case RLE -> rleValue.getSizeInBytes() * rlePositionCount;
            // the sealed rows count at their exact flattened size, and the open run at the average dictionary entry size; the
            // stale dictionary check before each page sums the entries the open run references when this estimate fits in a page
            case DICTIONARY -> sealedFlattenedSizeInBytes + (long) (averageDictionaryEntrySizeInBytes * (dictionaryIdsBuilder.size() - sealedRows));
        };
        accumulator.accumulate(sizeInBytes, directSizeInBytes);
    }

    /**
     * Flattens the buffered dictionary and those buffered by row field appenders.
     */
    public void flattenPendingDictionary()
    {
        if (state == State.DICTIONARY) {
            transitionToDirect();
        }
        if (state == State.DIRECT && delegate instanceof RowPositionsAppender rowAppender) {
            rowAppender.flattenPendingDictionary();
        }
    }

    /**
     * True when appending positions from {@code source} flattens a buffered dictionary into the delegate, either this
     * appender's own or one buffered by a row field appender. When no run is open, a dictionary that can be sealed opens
     * one, and any other flattens the sealed rows.
     */
    public boolean appendFlattensDictionary(Block source)
    {
        return switch (state) {
            case DICTIONARY -> {
                if (!(source instanceof DictionaryBlock dictionaryBlock)) {
                    yield true;
                }
                if (dictionary == null) {
                    yield !isSealable(dictionaryBlock.getDictionary());
                }
                yield dictionaryBlock.getDictionary() != dictionary;
            }
            case DIRECT -> delegate instanceof RowPositionsAppender rowAppender && rowAppender.appendFlattensDictionary(source);
            case UNINITIALIZED, RLE -> false;
        };
    }

    /**
     * Returns the size of this appender once the dictionaries that appending positions from {@code source} flattens are
     * flattened, stopping once the size reaches {@code maxSizeInBytes}.
     */
    public long computeFlattenedSizeInBytes(Block source, long maxSizeInBytes)
    {
        if (state == State.DICTIONARY && appendFlattensDictionary(source)) {
            long sizeInBytes = sealedFlattenedSizeInBytes;
            if (dictionary != null && sizeInBytes < maxSizeInBytes) {
                sizeInBytes += computeFlattenedDictionarySizeInBytes(maxSizeInBytes - sizeInBytes);
            }
            return sizeInBytes;
        }
        if (state == State.DIRECT && delegate instanceof RowPositionsAppender rowAppender) {
            return rowAppender.computeFlattenedSizeInBytes(source, maxSizeInBytes);
        }
        return getSizeInBytes();
    }

    /**
     * Returns the average entry estimate of the open run when it reaches {@code maxSizeInBytes}, otherwise sums the size of
     * each dictionary entry the run references, stopping once the sum reaches {@code maxSizeInBytes}.
     */
    private long computeFlattenedDictionarySizeInBytes(long maxSizeInBytes)
    {
        long averageSizeInBytes = (long) (averageDictionaryEntrySizeInBytes * (dictionaryIdsBuilder.size() - sealedRows));
        if (averageSizeInBytes >= maxSizeInBytes) {
            return averageSizeInBytes;
        }
        int[] dictionaryIds = dictionaryIdsBuilder.getDictionaryIds();
        long sizeInBytes = 0;
        for (int i = sealedRows; i < dictionaryIdsBuilder.size() && sizeInBytes < maxSizeInBytes; i++) {
            sizeInBytes += dictionary.getRegionSizeInBytes(dictionaryIds[i], 1);
        }
        return sizeInBytes;
    }

    /**
     * Flattens the dictionaries that appending positions from {@code source} would flatten, including those buffered by
     * row field appenders.
     */
    public void flattenStaleDictionaries(Block source)
    {
        if (state == State.DICTIONARY && appendFlattensDictionary(source)) {
            transitionToDirect();
        }
        if (state == State.DIRECT && delegate instanceof RowPositionsAppender rowAppender) {
            rowAppender.flattenStaleDictionaries(source);
        }
    }

    /**
     * Seals the open dictionary run into the local dictionary when {@code source} is a dictionary that does not continue
     * it, so the column stays dictionary encoded and no longer references the run's dictionary. The run is flattened
     * instead when this appender does not allow a local dictionary, when the run's dictionary or that of {@code source}
     * is too large to seal, or when the local dictionary saves too little over flat rows. Otherwise, flattens the
     * dictionaries that appending positions from {@code source} would flatten, as {@link #flattenStaleDictionaries} does.
     */
    void sealStaleDictionaries(Block source, DictionarySealScratch scratch, long maxPageSizeInBytes)
    {
        if (allowLocalDictionary &&
                state == State.DICTIONARY &&
                dictionary != null &&
                isSealable(dictionary) &&
                source instanceof DictionaryBlock dictionaryBlock &&
                dictionaryBlock.getDictionary() != dictionary &&
                isSealable(dictionaryBlock.getDictionary())) {
            sealDictionary(scratch, maxPageSizeInBytes);
            return;
        }
        flattenStaleDictionaries(source);
    }

    /**
     * Finishes the local dictionary before the page is built or released: seals the open dictionary run when earlier runs
     * were sealed, then flattens the local dictionary when it does not save a tenth of the flattened size, since no later
     * run can share its entries.
     */
    void finishLocalDictionary(DictionarySealScratch scratch, long maxPageSizeInBytes)
    {
        if (state != State.DICTIONARY || sealedRows == 0) {
            return;
        }
        if (dictionary != null) {
            sealDictionary(scratch, maxPageSizeInBytes);
            if (state != State.DICTIONARY) {
                return;
            }
        }
        long sealedSizeInBytes = delegate.getSizeInBytes() + Integer.BYTES * (long) sealedRows;
        if (sealedSizeInBytes > LOCAL_DICTIONARY_MAX_SIZE_RATIO * sealedFlattenedSizeInBytes) {
            transitionToDirect();
        }
    }

    /**
     * Appends the entries the open run references to the local dictionary in first reference order, and replaces the id of
     * each row of the run with its local id. The column is flattened instead until the page is built when the local
     * dictionary saves too little over flat rows.
     */
    private void sealDictionary(DictionarySealScratch scratch, long maxPageSizeInBytes)
    {
        checkState(isSealable(dictionary), "open dictionary run must be sealable");

        int[] dictionaryIds = dictionaryIdsBuilder.getDictionaryIds();
        int rows = dictionaryIdsBuilder.size();
        scratch.assignLocalIds(dictionary, dictionaryIds, sealedRows, rows - sealedRows, localEntryCount);

        // decide before copying any entry, so a fallback flattens the run straight from its dictionary
        long sealedSizeInBytes = delegate.getSizeInBytes() + scratch.newEntriesSizeInBytes() + Integer.BYTES * (long) rows;
        long flattenedSizeInBytes = sealedFlattenedSizeInBytes + scratch.flattenedSizeInBytes();
        if (sealedSizeInBytes > LOCAL_DICTIONARY_MAX_SIZE_RATIO * flattenedSizeInBytes &&
                (rows >= LOCAL_DICTIONARY_MIN_FALLBACK_ROWS || sealedSizeInBytes >= maxPageSizeInBytes / LOCAL_DICTIONARY_MIN_FALLBACK_PAGE_DIVISOR)) {
            // restore the run's ids into its dictionary
            int[] newEntries = scratch.newEntries();
            for (int i = sealedRows; i < rows; i++) {
                dictionaryIds[i] = newEntries[dictionaryIds[i] - localEntryCount];
            }
            transitionToDirect();
            return;
        }

        delegate.append(scratch.newEntries(), 0, scratch.newEntryCount(), dictionary);
        sealedRows = rows;
        localEntryCount += scratch.newEntryCount();
        sealedFlattenedSizeInBytes = flattenedSizeInBytes;
        dictionary = null;
        averageDictionaryEntrySizeInBytes = 0;
    }

    /**
     * True when the open dictionary run reads from {@code dictionary}.
     */
    @VisibleForTesting
    boolean retainsDictionary(Block dictionary)
    {
        return this.dictionary == dictionary;
    }

    /**
     * True when the buffered dictionary, or one buffered by a row field appender, has repeated ids, or when this appender
     * has a local dictionary, so flushing preserves its encoding. The local dictionary must be finished by
     * {@link #finishLocalDictionary} first, which keeps it only when it saves a tenth of the flattened size.
     */
    public boolean shouldForceFlushBeforeRelease()
    {
        if (state == State.DICTIONARY && sealedRows > 0) {
            checkState(dictionary == null, "open dictionary run must be sealed before release");
            return true;
        }
        if (state == State.DICTIONARY && dictionary != null) {
            IntOpenHashSet uniqueIdsSet = new IntOpenHashSet();
            int[] dictionaryIds = dictionaryIdsBuilder.getDictionaryIds();
            for (int i = sealedRows; i < dictionaryIdsBuilder.size(); i++) {
                // At least one position is referenced multiple times, preserve the dictionary encoding and force the current page to flush
                if (!uniqueIdsSet.add(dictionaryIds[i])) {
                    return true;
                }
            }
        }
        if (state == State.DIRECT && delegate instanceof RowPositionsAppender rowAppender) {
            return rowAppender.shouldForceFlushBeforeRelease();
        }
        return false;
    }

    private static final class DictionaryIdsBuilder
    {
        private static final int INSTANCE_SIZE = instanceSize(DictionaryIdsBuilder.class);

        private final int initialEntryCount;
        private int[] dictionaryIds;
        private int size;

        public DictionaryIdsBuilder(int initialEntryCount)
        {
            this.initialEntryCount = initialEntryCount;
            this.dictionaryIds = IntArrays.EMPTY_ARRAY;
        }

        public int[] getDictionaryIds()
        {
            return dictionaryIds;
        }

        public int size()
        {
            return size;
        }

        public long getRetainedSizeInBytes()
        {
            return INSTANCE_SIZE + sizeOf(dictionaryIds);
        }

        public void append(int dictionaryId)
        {
            ensureCapacity(size + 1);
            dictionaryIds[size] = dictionaryId;
            size++;
        }

        public void appendPositions(int[] positions, int offset, int length, DictionaryBlock block)
        {
            checkArgument(length > 0, "positions is empty");
            ensureCapacity(size + length);

            for (int i = 0; i < length; i++) {
                dictionaryIds[size + i] = block.getId(positions[offset + i]);
            }
            size += length;
        }

        public void appendRange(DictionaryBlock block, int offset, int length)
        {
            checkArgument(length > 0, "block has no positions");
            checkFromIndexSize(offset, length, block.getPositionCount());
            ensureCapacity(size + length);
            int[] rawIds = block.getRawIds();
            int rawIdsOffset = block.getRawIdsOffset();
            System.arraycopy(rawIds, rawIdsOffset + offset, dictionaryIds, size, length);
            size += length;
        }

        private void ensureCapacity(int capacity)
        {
            if (dictionaryIds.length >= capacity) {
                return;
            }

            int newSize;
            if (dictionaryIds.length > 0) {
                newSize = calculateNewArraySize(dictionaryIds.length);
            }
            else {
                newSize = initialEntryCount;
            }
            newSize = max(newSize, capacity);

            dictionaryIds = IntArrays.ensureCapacity(dictionaryIds, newSize, size);
        }
    }
}
