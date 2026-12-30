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
import it.unimi.dsi.fastutil.ints.IntArrays;
import it.unimi.dsi.fastutil.ints.IntOpenHashSet;
import jakarta.annotation.Nullable;

import java.util.Arrays;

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

    // The initial state transitions to DICTIONARY, RLE, or DIRECT; RLE can transition to DICTIONARY or DIRECT, and
    // DICTIONARY to DIRECT if necessary.
    private enum State
    {
        UNINITIALIZED, DICTIONARY, RLE, DIRECT
    }

    private final PositionsAppender delegate;
    private final boolean allowLocalDictionary;
    private final long maxPageSizeInBytes;

    private State state = State.UNINITIALIZED;

    @Nullable
    private ValueBlock dictionary;
    private double averageDictionaryEntrySizeInBytes;
    private int initialDictionaryEntryCount = 1024;
    @Nullable
    private DictionaryIdsBuilder dictionaryIdsBuilder;

    // In the DICTIONARY state, earlier dictionary or RLE runs can be sealed into a local dictionary whose entries the
    // delegate holds. The first sealedRows ids are local ids into those entries, and the rest are the open run's ids into
    // its dictionary, which is non-null while a run is open. When the last sealed entry came from an RLE run, rleValue
    // holds it so a matching RLE run reuses that entry.
    private int sealedRows;
    private int localEntryCount;
    private long sealedFlattenedSizeInBytes;

    @Nullable
    private ValueBlock rleValue;
    private int rlePositionCount;

    public UnnestingPositionsAppender(PositionsAppender delegate, boolean allowLocalDictionary, long maxPageSizeInBytes)
    {
        this.delegate = requireNonNull(delegate, "delegate is null");
        checkArgument(!allowLocalDictionary || !(delegate instanceof RowPositionsAppender), "Row values cannot use a local dictionary");
        checkArgument(maxPageSizeInBytes > 0, "maxPageSizeInBytes must be positive: %s", maxPageSizeInBytes);
        this.allowLocalDictionary = allowLocalDictionary;
        this.maxPageSizeInBytes = maxPageSizeInBytes;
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
                    startDictionary(dictionary, length);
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
                    startDictionary(dictionary, length);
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

        if (state == State.UNINITIALIZED) {
            state = State.RLE;
            rleValue = value;
            rlePositionCount = positionCount;
            return;
        }
        if (state == State.RLE) {
            if (isSameRleValue(rleValue, value)) {
                // the values match. we can just add positions.
                rleValue = value;
                rlePositionCount += positionCount;
                return;
            }
            if (allowLocalDictionary) {
                long rleValueSizeInBytes = rleValue.getSizeInBytes();
                long valueSizeInBytes = value.getSizeInBytes();
                int totalRows = rlePositionCount + positionCount;
                long flattenedSizeInBytes = rleValueSizeInBytes * rlePositionCount + valueSizeInBytes * positionCount;
                long sealedSizeInBytes = rleValueSizeInBytes + valueSizeInBytes + Integer.BYTES * (long) totalRows;
                if (shouldFallbackToDirect(sealedSizeInBytes, flattenedSizeInBytes, totalRows)) {
                    transitionToDirect();
                    delegate.appendRle(value, positionCount);
                    return;
                }
                sealRleToLocalDictionary(totalRows, rleValueSizeInBytes);
                delegate.append(0, value);
                dictionaryIdsBuilder.appendRle(1, positionCount);
                sealedRows = totalRows;
                localEntryCount = 2;
                sealedFlattenedSizeInBytes = flattenedSizeInBytes;
                rleValue = value;
                return;
            }
            transitionToDirect();
        }
        else if (hasSealedRowsOnly()) {
            appendRleToLocalDictionary(value, positionCount);
            return;
        }
        else if (state == State.DICTIONARY) {
            transitionToDirect();
        }

        verify(state == State.DIRECT);
        delegate.appendRle(value, positionCount);
    }

    private static boolean isSameRleValue(@Nullable ValueBlock left, ValueBlock right)
    {
        if (left == right) {
            return true;
        }
        if (left == null) {
            return false;
        }
        boolean leftNull = left.isNull(0);
        if (leftNull != right.isNull(0)) {
            return false;
        }
        if (leftNull) {
            return true;
        }
        if (left.getClass() != right.getClass()) {
            return false;
        }
        return switch (left) {
            case BitArrayBlock leftBlock -> leftBlock.getBoolean(0) == ((BitArrayBlock) right).getBoolean(0);
            case ByteArrayBlock leftBlock -> leftBlock.getByte(0) == ((ByteArrayBlock) right).getByte(0);
            case ShortArrayBlock leftBlock -> leftBlock.getShort(0) == ((ShortArrayBlock) right).getShort(0);
            case IntArrayBlock leftBlock -> leftBlock.getInt(0) == ((IntArrayBlock) right).getInt(0);
            case LongArrayBlock leftBlock -> leftBlock.getLong(0) == ((LongArrayBlock) right).getLong(0);
            case Fixed12Block leftBlock -> {
                Fixed12Block rightBlock = (Fixed12Block) right;
                yield leftBlock.getFixed12First(0) == rightBlock.getFixed12First(0) &&
                        leftBlock.getFixed12Second(0) == rightBlock.getFixed12Second(0);
            }
            case Int128ArrayBlock leftBlock -> {
                Int128ArrayBlock rightBlock = (Int128ArrayBlock) right;
                yield leftBlock.getInt128High(0) == rightBlock.getInt128High(0) &&
                        leftBlock.getInt128Low(0) == rightBlock.getInt128Low(0);
            }
            case VariableWidthBlock leftBlock -> {
                VariableWidthBlock rightBlock = (VariableWidthBlock) right;
                int length = leftBlock.getSliceLength(0);
                yield length == rightBlock.getSliceLength(0) &&
                        leftBlock.getRawSlice().equals(leftBlock.getRawSliceOffset(0), length, rightBlock.getRawSlice(), rightBlock.getRawSliceOffset(0), length);
            }
            default -> false;
        };
    }

    /**
     * Moves the buffered RLE run into a one-entry local dictionary so a following RLE or dictionary run can stay encoded.
     */
    private void sealRleToLocalDictionary(int expectedRows, long rleValueSizeInBytes)
    {
        verify(state == State.RLE);
        state = State.DICTIONARY;
        dictionaryIdsBuilder = new DictionaryIdsBuilder(max(initialDictionaryEntryCount, expectedRows));
        delegate.append(0, rleValue);
        dictionaryIdsBuilder.appendRle(0, rlePositionCount);
        sealedRows = rlePositionCount;
        localEntryCount = 1;
        sealedFlattenedSizeInBytes = rleValueSizeInBytes * rlePositionCount;
        rlePositionCount = 0;
    }

    /**
     * Appends an RLE run to the sealed local dictionary, reusing the last entry when the value matches or falling back
     * to direct mode when the local dictionary saves too little.
     */
    private void appendRleToLocalDictionary(ValueBlock value, int positionCount)
    {
        long valueSizeInBytes = value.getSizeInBytes();
        long flattenedSizeInBytes = sealedFlattenedSizeInBytes + valueSizeInBytes * positionCount;
        int totalRows = sealedRows + positionCount;
        boolean matchesLast = isSameRleValue(rleValue, value);
        long sealedSizeInBytes = delegate.getSizeInBytes() + (matchesLast ? 0 : valueSizeInBytes) + Integer.BYTES * (long) totalRows;
        if (shouldFallbackToDirect(sealedSizeInBytes, flattenedSizeInBytes, totalRows)) {
            transitionToDirect();
            delegate.appendRle(value, positionCount);
            return;
        }

        if (matchesLast) {
            dictionaryIdsBuilder.appendRle(localEntryCount - 1, positionCount);
        }
        else {
            int localId = localEntryCount++;
            delegate.append(0, value);
            dictionaryIdsBuilder.appendRle(localId, positionCount);
        }
        rleValue = value;
        sealedRows = totalRows;
        sealedFlattenedSizeInBytes = flattenedSizeInBytes;
    }

    public void append(int position, Block source)
    {
        switch (source) {
            case RunLengthEncodedBlock rleBlock -> {
                if (state == State.RLE || hasSealedRowsOnly()) {
                    appendRle(rleBlock.getValue(), 1);
                    return;
                }
                if (state != State.DIRECT) {
                    transitionToDirect();
                }
                delegate.append(0, rleBlock.getValue());
            }
            case DictionaryBlock dictionaryBlock -> {
                ValueBlock dictionary = dictionaryBlock.getDictionary();
                if (state == State.DICTIONARY && this.dictionary == dictionary) {
                    dictionaryIdsBuilder.append(dictionaryBlock.getId(position));
                    return;
                }
                if (state != State.UNINITIALIZED && opensDictionaryRun(dictionary)) {
                    startDictionary(dictionary, 1);
                    dictionaryIdsBuilder.append(dictionaryBlock.getId(position));
                    return;
                }
                if (state != State.DIRECT) {
                    transitionToDirect();
                }
                delegate.append(dictionaryBlock.getId(position), dictionary);
            }
            case ValueBlock valueBlock -> {
                if (state != State.DIRECT) {
                    transitionToDirect();
                }
                delegate.append(position, valueBlock);
            }
        }
    }

    /**
     * True when appending a dictionary block of {@code dictionary} that does not continue the open run opens a new run.
     * After sealed rows or an RLE run, only a dictionary that can be sealed too opens one, so every run beside sealed rows
     * can be sealed.
     */
    private boolean opensDictionaryRun(ValueBlock dictionary)
    {
        return state == State.UNINITIALIZED ||
                ((hasSealedRowsOnly() || (state == State.RLE && allowLocalDictionary)) && isSealable(dictionary));
    }

    /**
     * True when the local dictionary holds sealed rows and no run is open.
     */
    private boolean hasSealedRowsOnly()
    {
        return state == State.DICTIONARY && dictionary == null;
    }

    private static boolean isSealable(ValueBlock dictionary)
    {
        return dictionary.getPositionCount() <= MAX_SEALED_DICTIONARY_SIZE;
    }

    private void startDictionary(ValueBlock dictionary, int additionalRows)
    {
        if (state == State.RLE) {
            sealRleToLocalDictionary(rlePositionCount + additionalRows, rleValue.getSizeInBytes());
        }
        state = State.DICTIONARY;
        this.dictionary = dictionary;
        rleValue = null;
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
            rleValue = null;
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
        return switch (state) {
            case UNINITIALIZED, DIRECT -> delegate.getSizeInBytes();
            case RLE -> rleValue.getSizeInBytes();
            // an open dictionary's size is not included due to the expense of the calculation, but we can account for the
            // local dictionary entries and the ids size
            case DICTIONARY -> delegate.getSizeInBytes() + dictionaryIdsBuilder.size() * (long) Integer.BYTES;
        };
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
     * Flattens an unsealed buffered dictionary and those buffered by row field appenders. A fully sealed local dictionary
     * holds no open input dictionary (its last {@code rleValue}, if any, is counted in retained size) and stays buffered
     * across releases.
     */
    public void flattenPendingDictionary()
    {
        if (state == State.DICTIONARY && dictionary != null) {
            transitionToDirect();
        }
        if (state == State.DIRECT && delegate instanceof RowPositionsAppender rowAppender) {
            rowAppender.flattenPendingDictionary();
        }
    }

    /**
     * True when appending {@code source} expands an RLE or dictionary input block into flat rows in this appender, or
     * appends a row block with encoded fields that may flatten.
     */
    boolean flattensEncodedInput(Block source)
    {
        return switch (source) {
            case RunLengthEncodedBlock rleBlock -> switch (state) {
                case UNINITIALIZED -> false;
                case RLE -> !allowLocalDictionary && !isSameRleValue(rleValue, rleBlock.getValue());
                case DICTIONARY -> dictionary != null;
                case DIRECT -> true;
            };
            case DictionaryBlock dictionaryBlock -> !((state == State.DICTIONARY && dictionary == dictionaryBlock.getDictionary()) ||
                    opensDictionaryRun(dictionaryBlock.getDictionary()));
            case RowBlock rowBlock -> switch (state) {
                case UNINITIALIZED -> false;
                case DIRECT -> delegate instanceof RowPositionsAppender rowAppender && rowAppender.flattensEncodedInput(rowBlock);
                case RLE, DICTIONARY -> hasEncodedField(rowBlock);
            };
            case ValueBlock _ -> false;
        };
    }

    private static boolean hasEncodedField(RowBlock rowBlock)
    {
        for (Block fieldBlock : rowBlock.getRawFieldBlocks()) {
            if (fieldBlock instanceof RunLengthEncodedBlock ||
                    fieldBlock instanceof DictionaryBlock ||
                    (fieldBlock instanceof RowBlock nestedRow && hasEncodedField(nestedRow))) {
                return true;
            }
        }
        return false;
    }

    /**
     * True when appending positions from {@code source} flattens a buffered dictionary into the delegate, either this
     * appender's own or one buffered by a row field appender. When no run is open, an RLE block or a dictionary that
     * can be sealed stays encoded, and any other flattens the sealed rows.
     */
    public boolean appendFlattensDictionary(Block source)
    {
        return switch (state) {
            case DICTIONARY -> switch (source) {
                case RunLengthEncodedBlock _ -> dictionary != null;
                case DictionaryBlock dictionaryBlock -> dictionary == null ? !isSealable(dictionaryBlock.getDictionary()) : dictionaryBlock.getDictionary() != dictionary;
                case ValueBlock _ -> true;
            };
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
     * Seals the open dictionary run into the local dictionary when {@code source} is an RLE block or another dictionary
     * that does not continue it, so the column stays dictionary encoded and no longer references the run's dictionary. The
     * run is flattened instead when this appender does not allow a local dictionary, when the run's dictionary or that of
     * {@code source} is too large to seal, or when the local dictionary saves too little over flat rows. Otherwise,
     * flattens the dictionaries that appending positions from {@code source} would flatten, as
     * {@link #flattenStaleDictionaries} does.
     */
    void sealStaleDictionaries(Block source, DictionarySealScratch scratch)
    {
        if (allowLocalDictionary &&
                state == State.DICTIONARY &&
                dictionary != null &&
                isSealable(dictionary) &&
                (source instanceof RunLengthEncodedBlock ||
                        (source instanceof DictionaryBlock dictionaryBlock &&
                                dictionaryBlock.getDictionary() != dictionary &&
                                isSealable(dictionaryBlock.getDictionary())))) {
            sealDictionary(scratch);
            return;
        }
        flattenStaleDictionaries(source);
    }

    /**
     * Finishes the local dictionary before the page is built or released: seals any open dictionary run beside sealed
     * rows, then flattens the local dictionary when it does not save a tenth of the flattened size. When kept across
     * release, the sealed local dictionary (and its last {@code rleValue}, if any, counted in retained size) stays
     * buffered and later runs can continue extending it.
     */
    void finishLocalDictionary(DictionarySealScratch scratch)
    {
        if (state != State.DICTIONARY || sealedRows == 0) {
            return;
        }
        if (dictionary != null) {
            sealDictionary(scratch);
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
    private void sealDictionary(DictionarySealScratch scratch)
    {
        checkState(isSealable(dictionary), "open dictionary run must be sealable");

        int[] dictionaryIds = dictionaryIdsBuilder.getDictionaryIds();
        int rows = dictionaryIdsBuilder.size();
        scratch.assignLocalIds(dictionary, dictionaryIds, sealedRows, rows - sealedRows, localEntryCount);

        // decide before copying any entry, so a fallback flattens the run straight from its dictionary
        long sealedSizeInBytes = delegate.getSizeInBytes() + scratch.newEntriesSizeInBytes() + Integer.BYTES * (long) rows;
        long flattenedSizeInBytes = sealedFlattenedSizeInBytes + scratch.flattenedSizeInBytes();
        if (shouldFallbackToDirect(sealedSizeInBytes, flattenedSizeInBytes, rows)) {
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

    private boolean shouldFallbackToDirect(long sealedSizeInBytes, long flattenedSizeInBytes, int rows)
    {
        return sealedSizeInBytes > LOCAL_DICTIONARY_MAX_SIZE_RATIO * flattenedSizeInBytes &&
                (rows >= LOCAL_DICTIONARY_MIN_FALLBACK_ROWS || sealedSizeInBytes >= maxPageSizeInBytes / LOCAL_DICTIONARY_MIN_FALLBACK_PAGE_DIVISOR);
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
     * True when an unsealed buffered dictionary, or one buffered by a row field appender, has repeated ids, so flushing
     * preserves its encoding before releasing the input page's dictionary. A fully sealed local dictionary holds no open
     * input dictionary (its last {@code rleValue}, if any, is counted in retained size) and stays buffered across releases.
     */
    public boolean shouldForceFlushBeforeRelease()
    {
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

        public void appendRle(int dictionaryId, int length)
        {
            checkArgument(length > 0, "length must be positive: %s", length);
            ensureCapacity(size + length);
            Arrays.fill(dictionaryIds, size, size + length, dictionaryId);
            size += length;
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
