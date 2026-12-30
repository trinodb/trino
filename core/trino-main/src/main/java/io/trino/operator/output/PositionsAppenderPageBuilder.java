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
import io.trino.operator.project.PageProcessor;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.RowBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.type.Type;

import java.util.List;
import java.util.Optional;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static java.util.Objects.requireNonNull;

public final class PositionsAppenderPageBuilder
{
    private static final int DEFAULT_INITIAL_EXPECTED_ENTRIES = 8;
    @VisibleForTesting
    static final int MAX_POSITION_COUNT = PageProcessor.MAX_BATCH_SIZE * 4;
    // Maximum page size before being considered full based on current direct appender size and if RLE and dictionary channels were converted to direct.
    private static final int MAXIMUM_DIRECT_SIZE_MULTIPLIER = 8;

    private final UnnestingPositionsAppender[] channelAppenders;
    private final int maxPageSizeInBytes;
    private final long maxDirectPageSizeInBytes;
    private int declaredPositions;

    public static PositionsAppenderPageBuilder withMaxPageSize(int maxPageBytes, List<Type> sourceTypes, PositionsAppenderFactory positionsAppenderFactory)
    {
        return withMaxPageSize(maxPageBytes, maxDirectPageSizeInBytes(maxPageBytes), sourceTypes, positionsAppenderFactory);
    }

    @VisibleForTesting
    static PositionsAppenderPageBuilder withMaxPageSize(int maxPageBytes, long maxDirectSizeInBytes, List<Type> sourceTypes, PositionsAppenderFactory positionsAppenderFactory)
    {
        return new PositionsAppenderPageBuilder(DEFAULT_INITIAL_EXPECTED_ENTRIES, maxPageBytes, maxDirectSizeInBytes, sourceTypes, positionsAppenderFactory);
    }

    private PositionsAppenderPageBuilder(
            int initialExpectedEntries,
            int maxPageSizeInBytes,
            long maxDirectPageSizeInBytes,
            List<? extends Type> types,
            PositionsAppenderFactory positionsAppenderFactory)
    {
        requireNonNull(types, "types is null");
        requireNonNull(positionsAppenderFactory, "positionsAppenderFactory is null");
        checkArgument(maxPageSizeInBytes > 0, "maxPageSizeInBytes is negative: %s", maxPageSizeInBytes);
        checkArgument(maxDirectPageSizeInBytes > 0, "maxDirectPageSizeInBytes is negative: %s", maxDirectPageSizeInBytes);
        checkArgument(maxDirectPageSizeInBytes >= maxPageSizeInBytes, "maxDirectPageSizeInBytes (%s) must be >= maxPageSizeInBytes (%s)", maxDirectPageSizeInBytes, maxPageSizeInBytes);

        this.maxPageSizeInBytes = maxPageSizeInBytes;
        this.maxDirectPageSizeInBytes = maxDirectPageSizeInBytes;
        channelAppenders = new UnnestingPositionsAppender[types.size()];
        for (int i = 0; i < channelAppenders.length; i++) {
            channelAppenders[i] = positionsAppenderFactory.create(types.get(i), initialExpectedEntries, maxPageSizeInBytes);
        }
    }

    public void appendToOutputPartition(Page page)
    {
        int positionCount = page.getPositionCount();
        declarePositions(positionCount);

        for (int channel = 0; channel < channelAppenders.length; channel++) {
            Block block = page.getBlock(channel);
            channelAppenders[channel].appendRange(block, 0, positionCount);
        }
    }

    public void appendToOutputPartition(Page page, int[] positions, int offset, int length)
    {
        declarePositions(length);

        for (int channel = 0; channel < channelAppenders.length; channel++) {
            Block block = page.getBlock(channel);
            channelAppenders[channel].append(positions, offset, length, block);
        }
    }

    public void appendToOutputPartition(Page page, int position)
    {
        declarePositions(1);

        for (int channel = 0; channel < channelAppenders.length; channel++) {
            Block block = page.getBlock(channel);
            channelAppenders[channel].append(position, block);
        }
    }

    public long getRetainedSizeInBytes()
    {
        // We use a foreach loop instead of streams
        // as it has much better performance.
        long retainedSizeInBytes = 0;
        for (UnnestingPositionsAppender positionsAppender : channelAppenders) {
            retainedSizeInBytes += positionsAppender.getRetainedSizeInBytes();
        }
        return retainedSizeInBytes;
    }

    public long getSizeInBytes()
    {
        long sizeInBytes = 0;
        for (UnnestingPositionsAppender positionsAppender : channelAppenders) {
            sizeInBytes += positionsAppender.getSizeInBytes();
        }
        return sizeInBytes;
    }

    private void declarePositions(int positions)
    {
        declaredPositions += positions;
    }

    public boolean isFull()
    {
        if (declaredPositions == 0) {
            return false;
        }
        if (declaredPositions >= MAX_POSITION_COUNT) {
            return true;
        }
        PositionsAppenderSizeAccumulator accumulator = computeAppenderSizes();
        return exceedsSizeLimit(accumulator.getSizeInBytes(), accumulator.getDirectSizeInBytes(), maxPageSizeInBytes, maxDirectPageSizeInBytes);
    }

    /**
     * Estimates whether an empty builder with {@code maxPageSizeInBytes} would be full after appending {@code page}.
     */
    static boolean isFullPage(Page page, int maxPageSizeInBytes)
    {
        if (page.getPositionCount() >= MAX_POSITION_COUNT) {
            return true;
        }

        long maxDirectPageSizeInBytes = maxDirectPageSizeInBytes(maxPageSizeInBytes);
        long sizeInBytes = 0;
        long directSizeInBytes = 0;
        for (int channel = 0; channel < page.getChannelCount(); channel++) {
            Block block = page.getBlock(channel);
            switch (block) {
                case RunLengthEncodedBlock rleBlock -> {
                    sizeInBytes += rleBlock.getValue().getSizeInBytes();
                    directSizeInBytes += rleBlock.getSizeInBytes();
                }
                case DictionaryBlock dictionaryBlock -> {
                    sizeInBytes += Integer.BYTES * (long) dictionaryBlock.getPositionCount();
                    directSizeInBytes += dictionaryBlock.getSizeInBytes();
                }
                case RowBlock rowBlock -> {
                    long blockSizeInBytes = getRowBlockSizeInBytes(rowBlock, 0, rowBlock.getPositionCount());
                    sizeInBytes += blockSizeInBytes;
                    directSizeInBytes += blockSizeInBytes;
                }
                case ValueBlock valueBlock -> {
                    long blockSizeInBytes = valueBlock.getSizeInBytes();
                    sizeInBytes += blockSizeInBytes;
                    directSizeInBytes += blockSizeInBytes;
                }
            }
            if (exceedsSizeLimit(sizeInBytes, directSizeInBytes, maxPageSizeInBytes, maxDirectPageSizeInBytes)) {
                return true;
            }
        }
        return false;
    }

    private static long maxDirectPageSizeInBytes(int maxPageSizeInBytes)
    {
        return (long) maxPageSizeInBytes * MAXIMUM_DIRECT_SIZE_MULTIPLIER;
    }

    private static boolean exceedsSizeLimit(long sizeInBytes, long directSizeInBytes, int maxPageSizeInBytes, long maxDirectPageSizeInBytes)
    {
        return sizeInBytes >= maxPageSizeInBytes || directSizeInBytes >= maxDirectPageSizeInBytes;
    }

    private static long getRowBlockSizeInBytes(RowBlock rowBlock, int offset, int length)
    {
        long sizeInBytes = (Integer.BYTES + Byte.BYTES) * (long) length;
        int fieldOffset = rowBlock.getOffsetBase() + offset;
        for (Block fieldBlock : rowBlock.getRawFieldBlocks()) {
            sizeInBytes += switch (fieldBlock) {
                case RunLengthEncodedBlock rleBlock -> rleBlock.getValue().getSizeInBytes();
                case DictionaryBlock _ -> Integer.BYTES * (long) length;
                case RowBlock nestedRowBlock -> getRowBlockSizeInBytes(nestedRowBlock, fieldOffset, length);
                case ValueBlock valueBlock -> valueBlock.getRegionSizeInBytes(fieldOffset, length);
            };
        }
        return sizeInBytes;
    }

    @VisibleForTesting
    PositionsAppenderSizeAccumulator computeAppenderSizes()
    {
        PositionsAppenderSizeAccumulator accumulator = new PositionsAppenderSizeAccumulator();
        for (UnnestingPositionsAppender positionsAppender : channelAppenders) {
            positionsAppender.addSizesToAccumulator(accumulator);
        }
        return accumulator;
    }

    public boolean isEmpty()
    {
        return declaredPositions == 0;
    }

    /**
     * Flushes the builder dictionary-encoded and returns the flushed page when flattening the buffered dictionaries that
     * {@code page} does not continue, including those of row fields, would fill a page. Other channels count at their
     * current size. Otherwise, seals each such dictionary into its channel's local dictionary, or flattens it when it
     * cannot be sealed or the local dictionary would save too little.
     */
    Optional<Page> flushOrSealStaleDictionaries(Page page, DictionarySealScratch scratch)
    {
        if (declaredPositions == 0) {
            return Optional.empty();
        }

        int firstStaleChannel = 0;
        while (firstStaleChannel < channelAppenders.length && !channelAppenders[firstStaleChannel].appendFlattensDictionary(page.getBlock(firstStaleChannel))) {
            firstStaleChannel++;
        }
        if (firstStaleChannel == channelAppenders.length) {
            return Optional.empty();
        }

        long sizeInBytes = 0;
        for (int channel = 0; channel < firstStaleChannel; channel++) {
            sizeInBytes += channelAppenders[channel].getSizeInBytes();
        }
        for (int channel = firstStaleChannel; channel < channelAppenders.length && sizeInBytes < maxPageSizeInBytes; channel++) {
            sizeInBytes += channelAppenders[channel].computeFlattenedSizeInBytes(page.getBlock(channel), maxPageSizeInBytes - sizeInBytes);
        }
        if (sizeInBytes >= maxPageSizeInBytes) {
            // flattening would fill the page, so flush it with the dictionary encoding preserved
            return Optional.of(build(scratch));
        }

        for (int channel = firstStaleChannel; channel < channelAppenders.length; channel++) {
            channelAppenders[channel].sealStaleDictionaries(page.getBlock(channel), scratch);
        }
        return Optional.empty();
    }

    /**
     * True when appending {@code page} flattens an RLE, dictionary, or encoded-field row channel of {@code page} and would
     * reach a full page.
     */
    boolean appendExpandsPastPageLimit(Page page)
    {
        boolean flattensEncoded = false;
        long sizeInBytes = 0;
        for (int channel = 0; channel < channelAppenders.length; channel++) {
            Block block = page.getBlock(channel);
            boolean channelFlattens = channelAppenders[channel].flattensEncodedInput(block);
            flattensEncoded |= channelFlattens;
            if (sizeInBytes < maxPageSizeInBytes) {
                sizeInBytes += channelAppenders[channel].getSizeInBytes();
            }
            if (sizeInBytes < maxPageSizeInBytes) {
                sizeInBytes += appendedBlockSizeInBytes(block, channelFlattens, maxPageSizeInBytes - sizeInBytes);
            }
            if (flattensEncoded && sizeInBytes >= maxPageSizeInBytes) {
                return true;
            }
        }
        return false;
    }

    private static long appendedBlockSizeInBytes(Block block, boolean flattensEncoded, long maxSizeInBytes)
    {
        return switch (block) {
            case RunLengthEncodedBlock rleBlock -> flattensEncoded ? rleBlock.getSizeInBytes() : rleBlock.getValue().getSizeInBytes() + Integer.BYTES * (long) rleBlock.getPositionCount();
            case DictionaryBlock dictionaryBlock -> flattensEncoded ? computeFlattenedDictionarySizeInBytes(dictionaryBlock, maxSizeInBytes) : Integer.BYTES * (long) dictionaryBlock.getPositionCount();
            case ValueBlock valueBlock -> valueBlock.getSizeInBytes();
        };
    }

    private static long computeFlattenedDictionarySizeInBytes(DictionaryBlock dictionaryBlock, long maxSizeInBytes)
    {
        long averageSizeInBytes = dictionaryBlock.getSizeInBytes();
        if (averageSizeInBytes >= maxSizeInBytes) {
            return averageSizeInBytes;
        }
        ValueBlock dictionary = dictionaryBlock.getDictionary();
        int positionCount = dictionaryBlock.getPositionCount();
        long sizeInBytes = 0;
        for (int i = 0; i < positionCount && sizeInBytes < maxSizeInBytes; i++) {
            sizeInBytes += dictionary.getRegionSizeInBytes(dictionaryBlock.getId(i), 1);
        }
        return sizeInBytes;
    }

    Optional<Page> flushOrFlattenBeforeRelease(DictionarySealScratch scratch)
    {
        if (declaredPositions == 0) {
            return Optional.empty();
        }

        // seal any open dictionary run beside sealed rows and judge each local dictionary before release
        finishLocalDictionaries(scratch);
        for (UnnestingPositionsAppender positionsAppender : channelAppenders) {
            if (positionsAppender.shouldForceFlushBeforeRelease()) {
                // dictionary encoding will be preserved, so force the current page to be flushed
                return Optional.of(build());
            }
        }

        // transition unsealed dictionaries to direct mode, since we won't be able to reuse the
        // same dictionary from the new operator; fully sealed local dictionaries hold no open
        // input dictionary and stay buffered
        for (UnnestingPositionsAppender positionsAppender : channelAppenders) {
            positionsAppender.flattenPendingDictionary();
        }

        // flush the current page if forced or if the builder is now full as a result of transitioning dictionaries to direct mode
        if (isFull()) {
            return Optional.of(build());
        }
        return Optional.empty();
    }

    /**
     * Finishes the local dictionary of each channel that has one, sealing any open dictionary run and flattening it if it
     * saves too little over flat rows.
     */
    void finishLocalDictionaries(DictionarySealScratch scratch)
    {
        for (UnnestingPositionsAppender positionsAppender : channelAppenders) {
            positionsAppender.finishLocalDictionary(scratch);
        }
    }

    /**
     * Finishes the local dictionary of each channel that has one, sealing its open dictionary run, then builds the page.
     */
    Page build(DictionarySealScratch scratch)
    {
        finishLocalDictionaries(scratch);
        return build();
    }

    /**
     * Builds the page; no channel may have an open dictionary run beside a local dictionary.
     */
    private Page build()
    {
        Block[] blocks = new Block[channelAppenders.length];
        for (int i = 0; i < blocks.length; i++) {
            blocks[i] = channelAppenders[i].build();
            checkState(blocks[i].getPositionCount() == declaredPositions, "Declared positions (%s) does not match block %s's number of entries (%s)", declaredPositions, i, blocks[i].getPositionCount());
        }

        Page page = new Page(declaredPositions, blocks);
        reset();
        return page;
    }

    /**
     * True when a channel's open dictionary run reads from {@code dictionary}.
     */
    @VisibleForTesting
    boolean retainsDictionary(Block dictionary)
    {
        for (UnnestingPositionsAppender positionsAppender : channelAppenders) {
            if (positionsAppender.retainsDictionary(dictionary)) {
                return true;
            }
        }
        return false;
    }

    private void reset()
    {
        declaredPositions = 0;
    }
}
