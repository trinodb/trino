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

import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ValueBlock;
import io.trino.type.BlockTypeOperators.BlockPositionIsIdentical;
import it.unimi.dsi.fastutil.ints.IntArrayList;
import it.unimi.dsi.fastutil.ints.IntArrays;
import it.unimi.dsi.fastutil.ints.IntOpenHashSet;
import jakarta.annotation.Nullable;

import java.util.Arrays;
import java.util.Optional;

import static com.google.common.base.Preconditions.checkArgument;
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

    // The initial state will transition to either the DICTIONARY or RLE state, and from there to the DIRECT state if necessary.
    private enum State
    {
        UNINITIALIZED, DICTIONARY, RLE, DIRECT
    }

    private final PositionsAppender delegate;
    @Nullable
    private final BlockPositionIsIdentical identicalOperator;

    private State state = State.UNINITIALIZED;

    @Nullable
    private ValueBlock dictionary;
    private double averageDictionaryEntrySizeInBytes;
    private int initialDictionaryEntryCount = 1024;
    @Nullable
    private DictionaryIdsBuilder dictionaryIdsBuilder;

    @Nullable
    private ValueBlock rleValue;
    private int rlePositionCount;

    public UnnestingPositionsAppender(PositionsAppender delegate, Optional<BlockPositionIsIdentical> identicalOperator)
    {
        this.delegate = requireNonNull(delegate, "delegate is null");
        this.identicalOperator = identicalOperator.orElse(null);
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
                if (state == State.UNINITIALIZED) {
                    startDictionary(dictionary);
                    dictionaryIdsBuilder.appendRange(dictionaryBlock, offset, length);
                }
                else if (state == State.DICTIONARY && this.dictionary == dictionary) {
                    dictionaryIdsBuilder.appendRange(dictionaryBlock, offset, length);
                }
                else {
                    transitionToDirect();

                    int[] rawIds = dictionaryBlock.getRawIds();
                    int rawOffset = dictionaryBlock.getRawIdsOffset();
                    checkFromIndexSize(rawOffset + offset, length, rawIds.length);
                    IntArrayList positionsList;
                    if (rawOffset + offset == 0) {
                        // Fast path, no copy necessary
                        positionsList = IntArrayList.wrap(rawIds, length);
                    }
                    else {
                        positionsList = IntArrayList.wrap(Arrays.copyOfRange(rawIds, rawOffset + offset, rawOffset + offset + length));
                    }
                    delegate.append(positionsList, dictionary);
                }
            }
            case ValueBlock valueBlock -> {
                transitionToDirect();
                delegate.appendRange(valueBlock, offset, length);
            }
        }
    }

    public void append(IntArrayList positions, Block source)
    {
        if (positions.isEmpty()) {
            return;
        }

        switch (source) {
            case RunLengthEncodedBlock rleBlock -> {
                appendRle(rleBlock.getValue(), positions.size());
            }
            case DictionaryBlock dictionaryBlock -> {
                ValueBlock dictionary = dictionaryBlock.getDictionary();
                if (state == State.UNINITIALIZED) {
                    startDictionary(dictionary);
                    dictionaryIdsBuilder.appendPositions(positions, dictionaryBlock);
                }
                else if (state == State.DICTIONARY && this.dictionary == dictionary) {
                    dictionaryIdsBuilder.appendPositions(positions, dictionaryBlock);
                }
                else {
                    transitionToDirect();

                    int[] positionArray = new int[positions.size()];
                    for (int i = 0; i < positions.size(); i++) {
                        positionArray[i] = dictionaryBlock.getId(positions.getInt(i));
                    }
                    delegate.append(IntArrayList.wrap(positionArray), dictionary);
                }
            }
            case ValueBlock valueBlock -> {
                transitionToDirect();
                delegate.append(positions, valueBlock);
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
        if (state == State.DICTIONARY && source instanceof DictionaryBlock dictionaryBlock && dictionaryBlock.getDictionary() == dictionary) {
            dictionaryIdsBuilder.append(dictionaryBlock.getId(position));
            return;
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

    private void startDictionary(ValueBlock dictionary)
    {
        state = State.DICTIONARY;
        this.dictionary = dictionary;
        dictionaryIdsBuilder = new DictionaryIdsBuilder(initialDictionaryEntryCount);
        // computed once per dictionary because the flattened size is estimated on every fullness check
        this.averageDictionaryEntrySizeInBytes = dictionary.getSizeInBytes() / (double) dictionary.getPositionCount();
    }

    private void transitionToDirect()
    {
        if (state == State.DICTIONARY) {
            int[] dictionaryIds = dictionaryIdsBuilder.getDictionaryIds();
            delegate.append(IntArrayList.wrap(dictionaryIds, dictionaryIdsBuilder.size()), dictionary);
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
            case DICTIONARY -> DictionaryBlock.create(dictionaryIdsBuilder.size(), dictionary, dictionaryIdsBuilder.getDictionaryIds());
            case RLE -> RunLengthEncodedBlock.create(rleValue, rlePositionCount);
            case UNINITIALIZED, DIRECT -> delegate.build();
        };

        reset();

        return result;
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
            initialDictionaryEntryCount = max(initialDictionaryEntryCount, calculateBlockResetSize(dictionaryIdsBuilder.size()));
            dictionaryIdsBuilder = null;
            dictionary = null;
            averageDictionaryEntrySizeInBytes = 0;
        }
    }

    public long getRetainedSizeInBytes()
    {
        // the dictionary is excluded because the input page holds the current one; stale ones, including those of row fields,
        // are flattened or flushed before each page, and all of them before release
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
            // estimate the flattened size from the average dictionary entry size; the stale dictionary check before each page
            // sums the referenced entries instead when this estimate fits in a page
            case DICTIONARY -> (long) (averageDictionaryEntrySizeInBytes * dictionaryIdsBuilder.size());
        };
        accumulator.accumulate(sizeInBytes, directSizeInBytes);
    }

    /**
     * Flattens the buffered dictionary and those buffered by row field appenders.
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
     * True when appending positions from {@code source} flattens a buffered dictionary into the delegate, either this
     * appender's own or one buffered by a row field appender.
     */
    public boolean appendFlattensDictionary(Block source)
    {
        return switch (state) {
            case DICTIONARY -> !(source instanceof DictionaryBlock dictionaryBlock) || dictionaryBlock.getDictionary() != dictionary;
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
            return computeFlattenedDictionarySizeInBytes(maxSizeInBytes);
        }
        if (state == State.DIRECT && delegate instanceof RowPositionsAppender rowAppender) {
            return rowAppender.computeFlattenedSizeInBytes(source, maxSizeInBytes);
        }
        return getSizeInBytes();
    }

    /**
     * Returns the average entry estimate when it reaches {@code maxSizeInBytes}, otherwise sums the size of each dictionary
     * entry the buffered ids reference, stopping once the sum reaches {@code maxSizeInBytes}.
     */
    private long computeFlattenedDictionarySizeInBytes(long maxSizeInBytes)
    {
        long averageSizeInBytes = (long) (averageDictionaryEntrySizeInBytes * dictionaryIdsBuilder.size());
        if (averageSizeInBytes >= maxSizeInBytes) {
            return averageSizeInBytes;
        }
        int[] dictionaryIds = dictionaryIdsBuilder.getDictionaryIds();
        long sizeInBytes = 0;
        for (int i = 0; i < dictionaryIdsBuilder.size() && sizeInBytes < maxSizeInBytes; i++) {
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
     * True when the buffered dictionary, or one buffered by a row field appender, has repeated ids, so flushing preserves
     * its encoding.
     */
    public boolean shouldForceFlushBeforeRelease()
    {
        if (state == State.DICTIONARY && dictionary != null) {
            IntOpenHashSet uniqueIdsSet = new IntOpenHashSet();
            int[] dictionaryIds = dictionaryIdsBuilder.getDictionaryIds();
            for (int i = 0; i < dictionaryIdsBuilder.size(); i++) {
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

        public void appendPositions(IntArrayList positions, DictionaryBlock block)
        {
            checkArgument(!positions.isEmpty(), "positions is empty");
            ensureCapacity(size + positions.size());

            for (int i = 0; i < positions.size(); i++) {
                dictionaryIds[size + i] = block.getId(positions.getInt(i));
            }
            size += positions.size();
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
