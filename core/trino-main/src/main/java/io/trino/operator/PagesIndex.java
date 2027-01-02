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

import com.google.common.collect.AbstractIterator;
import com.google.common.collect.ImmutableList;
import com.google.inject.Inject;
import io.airlift.log.Logger;
import io.airlift.slice.Slice;
import io.airlift.units.DataSize;
import io.trino.FeaturesConfig;
import io.trino.Session;
import io.trino.geospatial.Rectangle;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.SpatialIndexBuilderOperator.SpatialPredicate;
import io.trino.operator.SpatialRTreeBuilder.SpatialRTree;
import io.trino.operator.join.JoinHashSupplier;
import io.trino.operator.join.LookupSource;
import io.trino.operator.join.LookupSourceSupplier;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.connector.SortOrder;
import io.trino.spi.type.FixedWidthType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.gen.JoinCompiler;
import io.trino.sql.gen.JoinCompiler.LookupSourceSupplierFactory;
import io.trino.sql.gen.JoinFilterFunctionCompiler.JoinFilterFunctionFactory;
import io.trino.sql.gen.OrderingCompiler;
import io.trino.type.BlockTypeOperators;
import it.unimi.dsi.fastutil.Swapper;
import it.unimi.dsi.fastutil.ints.IntArrayList;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import it.unimi.dsi.fastutil.objects.ObjectArrayList;

import java.util.ConcurrentModificationException;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalDouble;
import java.util.OptionalInt;
import java.util.function.Supplier;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static com.google.common.base.MoreObjects.toStringHelper;
import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.trino.operator.HashArraySizeSupplier.defaultHashArraySizeSupplier;
import static io.trino.operator.SyntheticAddress.decodePosition;
import static io.trino.operator.SyntheticAddress.decodeSliceIndex;
import static io.trino.operator.SyntheticAddress.encodeSyntheticAddress;
import static io.trino.operator.join.JoinUtils.getSingleBigintJoinChannel;
import static io.trino.spi.StandardErrorCode.GENERIC_INSUFFICIENT_RESOURCES;
import static io.trino.spi.block.PageBuilderStatus.DEFAULT_MAX_PAGE_SIZE_IN_BYTES;
import static java.util.Objects.checkFromIndexSize;
import static java.util.Objects.requireNonNull;

/**
 * PagesIndex a low-level data structure which contains the address of every value position of every channel.
 * This data structure is not general purpose and is designed for a few specific uses:
 * <ul>
 * <li>Sort via the {@link #sort} method</li>
 * <li>Hash build via the {@link #createLookupSourceSupplier} method</li>
 * <li>Positional output via the {@link #appendTo} method</li>
 * </ul>
 */
public class PagesIndex
        implements Swapper
{
    private static final int INSTANCE_SIZE = instanceSize(PagesIndex.class);
    private static final Logger log = Logger.get(PagesIndex.class);
    // Copying a range has a fixed cost, to find the size of its values and to set up the copy of each column.
    // For a shorter run of rows that costs more than it saves compared to appending the values one at a time.
    private static final int MIN_VARIABLE_WIDTH_RANGE_LENGTH = 8;
    // A block retains excess bytes when it retains over 12.5% and at least 4 KB more than the data it holds,
    // for example the few positions a selective filter keeps from a large block
    private static final int COMPACTION_MAX_SLACK_DIVISOR = 8;
    private static final long COMPACTION_MIN_SLACK_BYTES = 4 * 1024;

    private final OrderingCompiler orderingCompiler;
    private final JoinCompiler joinCompiler;
    private final NullSafeHashCompiler hashCompiler;
    private final BlockTypeOperators blockTypeOperators;

    private final List<Type> types;
    private final LongArrayList valueAddresses;
    private final ObjectArrayList<Block>[] channels;
    private final boolean[] variableWidthChannels;
    private final IntArrayList positionCounts;
    private final boolean eagerCompact;

    private int modificationCount; // may overflow, doesn't matter
    private int pageCount;
    private int nextBlockToCompact;
    private int positionCount;
    private long pagesMemorySize;
    private long estimatedSize;

    private PagesIndex(
            OrderingCompiler orderingCompiler,
            JoinCompiler joinCompiler,
            NullSafeHashCompiler hashCompiler,
            BlockTypeOperators blockTypeOperators,
            List<Type> types,
            int expectedPositions,
            boolean eagerCompact)
    {
        this.orderingCompiler = requireNonNull(orderingCompiler, "orderingCompiler is null");
        this.joinCompiler = requireNonNull(joinCompiler, "joinCompiler is null");
        this.hashCompiler = requireNonNull(hashCompiler, "hashCompiler is null");
        this.blockTypeOperators = requireNonNull(blockTypeOperators, "blockTypeOperators is null");
        this.types = ImmutableList.copyOf(requireNonNull(types, "types is null"));
        this.valueAddresses = new LongArrayList(expectedPositions);
        this.eagerCompact = eagerCompact;

        //noinspection unchecked
        channels = (ObjectArrayList<Block>[]) new ObjectArrayList[types.size()];
        for (int i = 0; i < channels.length; i++) {
            channels[i] = ObjectArrayList.wrap(new Block[1024], 0);
        }

        variableWidthChannels = new boolean[types.size()];
        for (int i = 0; i < variableWidthChannels.length; i++) {
            variableWidthChannels[i] = !(types.get(i) instanceof FixedWidthType);
        }

        positionCounts = new IntArrayList(1024);

        estimatedSize = calculateEstimatedSize();
    }

    public interface Factory
    {
        PagesIndex newPagesIndex(List<Type> types, int expectedPositions);
    }

    public static class TestingFactory
            implements Factory
    {
        public static final TypeOperators TYPE_OPERATORS = new TypeOperators();
        private static final OrderingCompiler ORDERING_COMPILER = new OrderingCompiler(TYPE_OPERATORS);
        private final JoinCompiler joinCompiler;
        private static final NullSafeHashCompiler NULL_SAFE_HASH_COMPILER = new NullSafeHashCompiler(TYPE_OPERATORS);
        private static final BlockTypeOperators TYPE_OPERATOR_FACTORY = new BlockTypeOperators(TYPE_OPERATORS);
        private final boolean eagerCompact;

        public TestingFactory(boolean eagerCompact)
        {
            this(eagerCompact, true);
        }

        public TestingFactory(boolean eagerCompact, boolean enableSingleChannelBigintLookupSource)
        {
            this.eagerCompact = eagerCompact;
            joinCompiler = new JoinCompiler(TYPE_OPERATORS, enableSingleChannelBigintLookupSource);
        }

        @Override
        public PagesIndex newPagesIndex(List<Type> types, int expectedPositions)
        {
            return new PagesIndex(ORDERING_COMPILER, joinCompiler, NULL_SAFE_HASH_COMPILER, TYPE_OPERATOR_FACTORY, types, expectedPositions, eagerCompact);
        }
    }

    public static class DefaultFactory
            implements Factory
    {
        private final OrderingCompiler orderingCompiler;
        private final JoinCompiler joinCompiler;
        private final NullSafeHashCompiler hashCompiler;
        private final boolean eagerCompact;
        private final BlockTypeOperators blockTypeOperators;

        @Inject
        public DefaultFactory(OrderingCompiler orderingCompiler, JoinCompiler joinCompiler, NullSafeHashCompiler hashCompiler, FeaturesConfig featuresConfig, BlockTypeOperators blockTypeOperators)
        {
            this.orderingCompiler = requireNonNull(orderingCompiler, "orderingCompiler is null");
            this.joinCompiler = requireNonNull(joinCompiler, "joinCompiler is null");
            this.hashCompiler = requireNonNull(hashCompiler, "hashCompiler is null");
            this.eagerCompact = featuresConfig.isPagesIndexEagerCompactionEnabled();
            this.blockTypeOperators = requireNonNull(blockTypeOperators, "blockTypeOperators is null");
        }

        @Override
        public PagesIndex newPagesIndex(List<Type> types, int expectedPositions)
        {
            return new PagesIndex(orderingCompiler, joinCompiler, hashCompiler, blockTypeOperators, types, expectedPositions, eagerCompact);
        }
    }

    public List<Type> getTypes()
    {
        return types;
    }

    public int getPositionCount()
    {
        return positionCount;
    }

    public LongArrayList getValueAddresses()
    {
        return valueAddresses;
    }

    public ObjectArrayList<Block> getChannel(int channel)
    {
        return channels[channel];
    }

    public void clear()
    {
        modificationCount++;
        for (ObjectArrayList<Block> channel : channels) {
            channel.clear();
            channel.trim();
        }
        valueAddresses.clear();
        valueAddresses.trim();
        positionCount = 0;
        nextBlockToCompact = 0;
        pagesMemorySize = 0;
        positionCounts.clear();
        positionCounts.trim();
        pageCount = 0;

        estimatedSize = calculateEstimatedSize();
    }

    public void addPage(Page page)
    {
        addPage(page, false);
    }

    /**
     * Adds a page, copying the blocks that retain far more memory than the data they hold.
     * This is for callers that keep the pages until the index is complete, such as a join build.
     */
    public void addPageCompactingSparseBlocks(Page page)
    {
        addPage(page, true);
    }

    private void addPage(Page page, boolean compactSparseBlocks)
    {
        modificationCount++;
        // ignore empty pages
        if (page.getPositionCount() == 0) {
            return;
        }

        pageCount++;
        positionCount += page.getPositionCount();
        positionCounts.add(page.getPositionCount());

        int pageIndex = (channels.length > 0) ? channels[0].size() : 0;
        for (int i = 0; i < channels.length; i++) {
            Block block = page.getBlock(i);
            if (eagerCompact || (compactSparseBlocks && hasExcessRetainedBytes(block))) {
                block = compactBlock(block);
            }
            channels[i].add(block);
            pagesMemorySize += block.getRetainedSizeInBytes();
        }

        // this uses a long[] internally, so cap size to a nice round number for safety
        int resultingSize = valueAddresses.size() + page.getPositionCount();
        if (resultingSize < 0 || resultingSize >= 2_000_000_000) {
            throw new TrinoException(GENERIC_INSUFFICIENT_RESOURCES, "Size of pages index cannot exceed 2 billion entries");
        }

        for (int position = 0; position < page.getPositionCount(); position++) {
            valueAddresses.add(encodeSyntheticAddress(pageIndex, position));
        }
        estimatedSize = calculateEstimatedSize();
    }

    public DataSize getEstimatedSize()
    {
        return DataSize.ofBytes(estimatedSize);
    }

    public void compact()
    {
        modificationCount++;
        if (eagerCompact || channels.length == 0) {
            return;
        }
        for (int channel = 0; channel < types.size(); channel++) {
            ObjectArrayList<Block> blocks = channels[channel];
            for (int i = nextBlockToCompact; i < blocks.size(); i++) {
                Block block = blocks.get(i);

                Block compactedBlock = compactBlock(block);
                blocks.set(i, compactedBlock);
                pagesMemorySize -= block.getRetainedSizeInBytes();
                pagesMemorySize += compactedBlock.getRetainedSizeInBytes();
            }
        }
        nextBlockToCompact = channels[0].size();
        estimatedSize = calculateEstimatedSize();
    }

    private static boolean hasExcessRetainedBytes(Block block)
    {
        long sizeInBytes = block.getSizeInBytes();
        long slackBytes = block.getRetainedSizeInBytes() - sizeInBytes;
        return slackBytes > Math.max(sizeInBytes / COMPACTION_MAX_SLACK_DIVISOR, COMPACTION_MIN_SLACK_BYTES);
    }

    private static Block compactBlock(Block block)
    {
        // Copy the block to compact its size
        Block compactedBlock = block.copyRegion(0, block.getPositionCount());
        if (compactedBlock instanceof DictionaryBlock dictionaryBlock) {
            // copyRegion returns a dictionary block as is when its ids array is already exact,
            // which leaves the dictionary entries that no position references in place
            return dictionaryBlock.compact();
        }
        return compactedBlock;
    }

    private long calculateEstimatedSize()
    {
        long elementsSize = (channels.length > 0) ? sizeOf(channels[0].elements()) : 0;
        long channelsArraySize = elementsSize * channels.length;
        long addressesArraySize = sizeOf(valueAddresses.elements());
        long positionCountsSize = sizeOf(positionCounts.elements());
        return INSTANCE_SIZE + pagesMemorySize + channelsArraySize + addressesArraySize + positionCountsSize;
    }

    public Type getType(int channel)
    {
        return types.get(channel);
    }

    @Override
    public void swap(int a, int b)
    {
        // Not changing modificationCount. This is part of sorting and we change modificationCount for sorting only once.
        // TODO remove the method from PagesIndex interface
        long[] elements = valueAddresses.elements();
        long temp = elements[a];
        elements[a] = elements[b];
        elements[b] = temp;
    }

    private int buildPage(int position, int endPosition, PageBuilder pageBuilder)
    {
        while (!pageBuilder.isFull() && position < endPosition) {
            long pageAddress = valueAddresses.getLong(position);
            int blockIndex = decodeSliceIndex(pageAddress);
            int blockPosition = decodePosition(pageAddress);

            // append the row
            pageBuilder.declarePosition();
            for (int channel = 0; channel < channels.length; channel++) {
                Block block = channels[channel].get(blockIndex);
                pageBuilder.getBlockBuilder(channel).append(block.getUnderlyingValueBlock(), block.getUnderlyingValuePosition(blockPosition));
            }

            position++;
        }

        return position;
    }

    public void appendTo(int channel, int position, BlockBuilder output)
    {
        long pageAddress = valueAddresses.getLong(position);

        Block block = channels[channel].get(decodeSliceIndex(pageAddress));
        int blockPosition = decodePosition(pageAddress);
        output.append(block.getUnderlyingValueBlock(), block.getUnderlyingValuePosition(blockPosition));
    }

    /**
     * Appends up to {@code length} rows, starting at {@code position}, and stops after the row that fills the page
     * with its variable width values. The fixed width values of these rows are not counted. Consecutive rows from
     * the same input page are copied as a range. The page builder must have the default maximum page size.
     *
     * @return the number of appended rows, which is at least one if {@code length} is positive
     */
    public int appendRows(int[] outputChannels, int position, int length, PageBuilder pageBuilder)
    {
        checkFromIndexSize(position, length, positionCount);
        if (length == 1) {
            pageBuilder.declarePosition();
            for (int i = 0; i < outputChannels.length; i++) {
                appendTo(outputChannels[i], position, pageBuilder.getBlockBuilder(i));
            }
            return 1;
        }

        int rowCount = length;
        if (hasVariableWidthChannel(outputChannels)) {
            // the variable width values decide the number of rows
            rowCount = appendVariableWidthValues(outputChannels, position, length, pageBuilder);
        }
        else {
            pageBuilder.declarePositions(length);
        }

        for (int i = 0; i < outputChannels.length; i++) {
            if (!variableWidthChannels[outputChannels[i]]) {
                appendFixedWidthValues(outputChannels[i], position, rowCount, pageBuilder.getBlockBuilder(i));
            }
        }
        return rowCount;
    }

    private void appendFixedWidthValues(int channel, int position, int length, BlockBuilder output)
    {
        int endPosition = position + length;
        while (position < endPosition) {
            int runLength = findRunLength(position, endPosition);
            if (runLength == 1) {
                appendTo(channel, position, output);
            }
            else {
                long pageAddress = valueAddresses.getLong(position);
                output.appendBlockRange(channels[channel].get(decodeSliceIndex(pageAddress)), decodePosition(pageAddress), runLength);
            }
            position += runLength;
        }
    }

    private int appendVariableWidthValues(int[] outputChannels, int position, int length, PageBuilder pageBuilder)
    {
        int currentPosition = position;
        int endPosition = position + length;
        while (currentPosition < endPosition) {
            long pageAddress = valueAddresses.getLong(currentPosition);
            int pageIndex = decodeSliceIndex(pageAddress);
            int blockPosition = decodePosition(pageAddress);

            // One address rules out most rows that do not start a long enough run. If it matches, the rows
            // in between can still be in another order, so the run is counted.
            int lookahead = MIN_VARIABLE_WIDTH_RANGE_LENGTH - 1;
            int runLength = 1;
            if (currentPosition + lookahead < endPosition &&
                    valueAddresses.getLong(currentPosition + lookahead) == pageAddress + lookahead &&
                    hasOnlyVariableWidthBlocks(outputChannels, pageIndex)) {
                runLength = findRunLength(currentPosition, endPosition);
            }

            if (runLength >= MIN_VARIABLE_WIDTH_RANGE_LENGTH) {
                int rangeLength = countRowsToFill(outputChannels, pageIndex, blockPosition, runLength, DEFAULT_MAX_PAGE_SIZE_IN_BYTES - pageBuilder.getSizeInBytes());
                pageBuilder.declarePositions(rangeLength);
                for (int i = 0; i < outputChannels.length; i++) {
                    if (variableWidthChannels[outputChannels[i]]) {
                        pageBuilder.getBlockBuilder(i).appendBlockRange(channels[outputChannels[i]].get(pageIndex), blockPosition, rangeLength);
                    }
                }
                currentPosition += rangeLength;
            }
            else {
                pageBuilder.declarePosition();
                for (int i = 0; i < outputChannels.length; i++) {
                    if (variableWidthChannels[outputChannels[i]]) {
                        Block block = channels[outputChannels[i]].get(pageIndex);
                        pageBuilder.getBlockBuilder(i).append(block.getUnderlyingValueBlock(), block.getUnderlyingValuePosition(blockPosition));
                    }
                }
                currentPosition++;
            }

            if (pageBuilder.isFull()) {
                break;
            }
        }
        return currentPosition - position;
    }

    /**
     * Counts how many of the {@code length} rows are needed for {@code maxBytes} of variable width values, including
     * the row that reaches {@code maxBytes}. Returns {@code length} if the rows have fewer bytes.
     */
    private int countRowsToFill(int[] outputChannels, int pageIndex, int blockPosition, int length, long maxBytes)
    {
        if (calculateVariableWidthSize(outputChannels, pageIndex, blockPosition, length) < maxBytes) {
            return length;
        }

        int low = 1;
        int high = length;
        while (low < high) {
            int middle = (low + high) >>> 1;
            if (calculateVariableWidthSize(outputChannels, pageIndex, blockPosition, middle) < maxBytes) {
                low = middle + 1;
            }
            else {
                high = middle;
            }
        }
        return low;
    }

    private boolean hasVariableWidthChannel(int[] outputChannels)
    {
        for (int channel : outputChannels) {
            if (variableWidthChannels[channel]) {
                return true;
            }
        }
        return false;
    }

    /**
     * Blocks of arrays, maps, rows and variants can report a smaller size than the values have in the page
     * builder, so a range of them cannot be cut at the row that fills the page.
     */
    private boolean hasOnlyVariableWidthBlocks(int[] outputChannels, int pageIndex)
    {
        for (int channel : outputChannels) {
            if (variableWidthChannels[channel] && !(channels[channel].get(pageIndex).getUnderlyingValueBlock() instanceof VariableWidthBlock)) {
                return false;
            }
        }
        return true;
    }

    private long calculateVariableWidthSize(int[] outputChannels, int pageIndex, int blockPosition, int length)
    {
        long size = 0;
        for (int channel : outputChannels) {
            if (variableWidthChannels[channel]) {
                Block block = channels[channel].get(pageIndex);
                if (block instanceof DictionaryBlock dictionaryBlock) {
                    // a dictionary only reports the average size of its values
                    ValueBlock dictionary = dictionaryBlock.getUnderlyingValueBlock();
                    for (int i = 0; i < length; i++) {
                        size += dictionary.getRegionSizeInBytes(dictionaryBlock.getUnderlyingValuePosition(blockPosition + i), 1);
                    }
                }
                else {
                    size += block.getRegionSizeInBytes(blockPosition, length);
                }
            }
        }
        return size;
    }

    /**
     * Counts the rows from {@code position} that are consecutive rows of the same input page.
     */
    private int findRunLength(int position, int endPosition)
    {
        long[] addresses = valueAddresses.elements();
        long firstAddress = addresses[position];
        int runLength = 1;
        while (position + runLength < endPosition && addresses[position + runLength] == firstAddress + runLength) {
            runLength++;
        }
        return runLength;
    }

    public boolean isNull(int channel, int position)
    {
        long pageAddress = valueAddresses.getLong(position);

        Block block = channels[channel].get(decodeSliceIndex(pageAddress));
        int blockPosition = decodePosition(pageAddress);
        return block.isNull(blockPosition);
    }

    public boolean getBoolean(int channel, int position)
    {
        long pageAddress = valueAddresses.getLong(position);

        Block block = channels[channel].get(decodeSliceIndex(pageAddress));
        int blockPosition = decodePosition(pageAddress);
        return types.get(channel).getBoolean(block, blockPosition);
    }

    public long getLong(int channel, int position)
    {
        long pageAddress = valueAddresses.getLong(position);

        Block block = channels[channel].get(decodeSliceIndex(pageAddress));
        int blockPosition = decodePosition(pageAddress);
        return types.get(channel).getLong(block, blockPosition);
    }

    public double getDouble(int channel, int position)
    {
        long pageAddress = valueAddresses.getLong(position);

        Block block = channels[channel].get(decodeSliceIndex(pageAddress));
        int blockPosition = decodePosition(pageAddress);
        return types.get(channel).getDouble(block, blockPosition);
    }

    public Slice getSlice(int channel, int position)
    {
        long pageAddress = valueAddresses.getLong(position);

        Block block = channels[channel].get(decodeSliceIndex(pageAddress));
        int blockPosition = decodePosition(pageAddress);
        return types.get(channel).getSlice(block, blockPosition);
    }

    public Object getObject(int channel, int position)
    {
        long pageAddress = valueAddresses.getLong(position);

        Block block = channels[channel].get(decodeSliceIndex(pageAddress));
        int blockPosition = decodePosition(pageAddress);
        return types.get(channel).getObject(block, blockPosition);
    }

    public Block getSingleValueBlock(int channel, int position)
    {
        long pageAddress = valueAddresses.getLong(position);

        Block block = channels[channel].get(decodeSliceIndex(pageAddress));
        int blockPosition = decodePosition(pageAddress);
        return block.getSingleValueBlock(blockPosition);
    }

    public Block getRawBlock(int channel, int position)
    {
        long pageAddress = valueAddresses.getLong(position);
        return channels[channel].get(decodeSliceIndex(pageAddress));
    }

    public int getRawBlockPosition(int position)
    {
        long pageAddress = valueAddresses.getLong(position);
        return decodePosition(pageAddress);
    }

    public void sort(PagesIndexOrdering pagesIndexOrdering)
    {
        sort(pagesIndexOrdering, 0, getPositionCount());
    }

    public void sort(PagesIndexOrdering pagesIndexOrdering, int startPosition, int endPosition)
    {
        requireNonNull(pagesIndexOrdering, "pagesIndexOrdering is null");
        modificationCount++;
        pagesIndexOrdering.sort(this, startPosition, endPosition);
    }

    public void sort(List<Integer> sortChannels, List<SortOrder> sortOrders, LocalMemoryContext memoryContext)
    {
        sort(createPagesIndexComparator(sortChannels, sortOrders), memoryContext);
    }

    public void sort(PagesIndexOrdering pagesIndexOrdering, LocalMemoryContext memoryContext)
    {
        sort(pagesIndexOrdering, 0, getPositionCount(), memoryContext);
    }

    /**
     * Sorts the given range of positions. Attempts to reserve transient working memory for sort
     * key prefixes in {@code memoryContext}, falling back to comparator-only sorting if there is
     * no room.
     */
    public void sort(PagesIndexOrdering pagesIndexOrdering, int startPosition, int endPosition, LocalMemoryContext memoryContext)
    {
        requireNonNull(pagesIndexOrdering, "pagesIndexOrdering is null");
        modificationCount++;
        pagesIndexOrdering.sort(this, startPosition, endPosition, memoryContext);
    }

    /**
     * Sorts each contiguous presorted group defined by {@code groupHashStrategy}, reserving and
     * reusing a single sort key prefix buffer sized to the largest group.
     */
    public void sortPresortedGroups(PagesIndexOrdering pagesIndexOrdering, PagesHashStrategy groupHashStrategy, LocalMemoryContext memoryContext)
    {
        requireNonNull(pagesIndexOrdering, "pagesIndexOrdering is null");
        requireNonNull(groupHashStrategy, "groupHashStrategy is null");
        if (getPositionCount() <= 1) {
            return;
        }
        modificationCount++;
        pagesIndexOrdering.sortPresortedGroups(this, groupHashStrategy, memoryContext);
    }

    public boolean positionIdenticalToPosition(PagesHashStrategy partitionHashStrategy, int leftPosition, int rightPosition)
    {
        long leftAddress = valueAddresses.getLong(leftPosition);
        int leftPageIndex = decodeSliceIndex(leftAddress);
        int leftPagePosition = decodePosition(leftAddress);

        long rightAddress = valueAddresses.getLong(rightPosition);
        int rightPageIndex = decodeSliceIndex(rightAddress);
        int rightPagePosition = decodePosition(rightAddress);

        return partitionHashStrategy.positionIdenticalToPosition(leftPageIndex, leftPagePosition, rightPageIndex, rightPagePosition);
    }

    public boolean positionIdenticalToRow(PagesHashStrategy pagesHashStrategy, int indexPosition, int rightPosition, Page rightPage)
    {
        long pageAddress = valueAddresses.getLong(indexPosition);
        int pageIndex = decodeSliceIndex(pageAddress);
        int pagePosition = decodePosition(pageAddress);

        return pagesHashStrategy.positionIdenticalToRow(pageIndex, pagePosition, rightPosition, rightPage);
    }

    public PagesIndexOrdering createPagesIndexComparator(List<Integer> sortChannels, List<SortOrder> sortOrders)
    {
        List<Type> sortTypes = sortChannels.stream()
                .map(types::get)
                .collect(toImmutableList());
        return orderingCompiler.compilePagesIndexOrdering(sortTypes, sortChannels, sortOrders);
    }

    public Supplier<LookupSource> createLookupSourceSupplier(Session session, List<Integer> joinChannels)
    {
        return createLookupSourceSupplier(session, joinChannels, Optional.empty(), OptionalInt.empty(), ImmutableList.of());
    }

    public PagesHashStrategy createPagesHashStrategy(List<Integer> joinChannels)
    {
        try {
            return joinCompiler.compilePagesHashStrategyFactory(types, joinChannels)
                    .createPagesHashStrategy(ImmutableList.copyOf(channels));
        }
        catch (Exception e) {
            log.error(e, "Lookup source compile failed for types=%s error=%s", types, e);
        }

        // if compilation fails, use interpreter
        return new SimplePagesHashStrategy(
                types,
                rangeList(types.size()),
                ImmutableList.copyOf(channels),
                joinChannels,
                Optional.empty(),
                blockTypeOperators);
    }

    /**
     * Compares the left channel to the right channel in the given sort order.
     */
    public PagesIndexComparator createChannelComparator(int leftChannel, int rightChannel, SortOrder sortOrder)
    {
        checkArgument(types.get(leftChannel).equals(types.get(rightChannel)), "comparing channels of different types: %s and %s", types.get(leftChannel), types.get(rightChannel));
        return new SimpleChannelComparator(leftChannel, rightChannel, blockTypeOperators.generateBlockPositionOrdering(types.get(leftChannel), sortOrder));
    }

    public LookupSourceSupplier createLookupSourceSupplier(
            Session session,
            List<Integer> joinChannels,
            Optional<JoinFilterFunctionFactory> filterFunctionFactory,
            OptionalInt sortChannel,
            List<JoinFilterFunctionFactory> searchFunctionFactories)
    {
        return createLookupSourceSupplier(session, joinChannels, filterFunctionFactory, sortChannel, searchFunctionFactories, Optional.empty(), defaultHashArraySizeSupplier());
    }

    public PagesSpatialIndexSupplier createPagesSpatialIndex(
            Session session,
            SpatialRTree rtree,
            OptionalInt radiusChannel,
            OptionalDouble constantRadius,
            SpatialPredicate spatialPredicate,
            Optional<JoinFilterFunctionFactory> filterFunctionFactory,
            List<Integer> outputChannels,
            Map<Integer, Rectangle> partitions,
            LocalMemoryContext pointLocatorMemoryContext)
    {
        // TODO probably shouldn't copy to reduce memory and for memory accounting's sake
        List<ObjectArrayList<Block>> channels = ImmutableList.copyOf(this.channels);
        return new PagesSpatialIndexSupplier(session, valueAddresses, outputChannels, channels, rtree, radiusChannel, constantRadius, spatialPredicate, filterFunctionFactory, partitions, pointLocatorMemoryContext);
    }

    public LookupSourceSupplier createLookupSourceSupplier(
            Session session,
            List<Integer> joinChannels,
            Optional<JoinFilterFunctionFactory> filterFunctionFactory,
            OptionalInt sortChannel,
            List<JoinFilterFunctionFactory> searchFunctionFactories,
            Optional<List<Integer>> outputChannels,
            HashArraySizeSupplier hashArraySizeSupplier)
    {
        List<ObjectArrayList<Block>> channels = ImmutableList.copyOf(this.channels);
        LookupSourceSupplierFactory lookupSourceFactory = joinCompiler.compileLookupSourceFactory(types, joinChannels, sortChannel, outputChannels);
        int[] joinChannelsArray = joinChannels.stream().mapToInt(Integer::intValue).toArray();
        List<Type> joinChannelTypes = joinChannels.stream().map(types::get).collect(toImmutableList());
        InterpretedHashGenerator hashGenerator = InterpretedHashGenerator.createChannelsHashGenerator(
                joinChannelTypes, joinChannelsArray, hashCompiler);
        return lookupSourceFactory.createLookupSourceSupplier(
                session,
                valueAddresses,
                channels,
                positionCounts,
                filterFunctionFactory,
                sortChannel,
                searchFunctionFactories,
                hashArraySizeSupplier,
                joinChannels,
                hashGenerator);
    }

    private static List<Integer> rangeList(int endExclusive)
    {
        return IntStream.range(0, endExclusive)
                .boxed()
                .collect(toImmutableList());
    }

    @Override
    public String toString()
    {
        return toStringHelper(this)
                .add("positionCount", positionCount)
                .add("types", types)
                .add("estimatedSize", estimatedSize)
                .toString();
    }

    public Iterator<Page> getPages()
    {
        return new AbstractIterator<>()
        {
            private final int startingModificationCount = modificationCount;
            private int currentPage;

            @Override
            protected Page computeNext()
            {
                if (currentPage == pageCount) {
                    if (startingModificationCount != modificationCount) {
                        throw new ConcurrentModificationException("PagesIndex mutated during iteration: %s != %s".formatted(startingModificationCount, modificationCount));
                    }
                    return endOfData();
                }

                int positions = positionCounts.getInt(currentPage);
                Block[] blocks = Stream.of(channels)
                        .map(channel -> channel.get(currentPage))
                        .toArray(Block[]::new);

                currentPage++;
                return new Page(positions, blocks);
            }
        };
    }

    public Iterator<Page> getSortedPages()
    {
        return getSortedPagesFromRange(0, positionCount);
    }

    /**
     * Get sorted pages from the specified section of the PagesIndex.
     *
     * @param start start position of the section, inclusive
     * @param end end position of the section, exclusive
     * @return iterator of pages
     */
    public Iterator<Page> getSortedPages(int start, int end)
    {
        checkArgument(start >= 0 && end <= positionCount, "position range out of bounds");
        checkArgument(start <= end, "invalid position range");
        return getSortedPagesFromRange(start, end);
    }

    private Iterator<Page> getSortedPagesFromRange(int start, int end)
    {
        return new AbstractIterator<>()
        {
            private final int startingModificationCount = modificationCount;
            private int currentPosition = start;
            private final PageBuilder pageBuilder = new PageBuilder(types);

            @Override
            public Page computeNext()
            {
                currentPosition = buildPage(currentPosition, end, pageBuilder);
                if (pageBuilder.isEmpty()) {
                    if (startingModificationCount != modificationCount) {
                        throw new ConcurrentModificationException("PagesIndex mutated during iteration: %s != %s".formatted(startingModificationCount, modificationCount));
                    }
                    return endOfData();
                }
                Page page = pageBuilder.build();
                pageBuilder.reset();
                return page;
            }
        };
    }

    public long getEstimatedMemoryRequiredToCreateLookupSource(
            HashArraySizeSupplier hashArraySizeSupplier,
            OptionalInt sortChannel,
            List<Integer> joinChannels)
    {
        // channels and valueAddresses are shared between PagesIndex and JoinHashSupplier and are accounted as part of lookupSourceEstimatedRetainedSizeInBytes
        long lookupSourceEstimatedRetainedSizeInBytes = JoinHashSupplier.getEstimatedRetainedSizeInBytes(
                positionCount,
                valueAddresses,
                ImmutableList.copyOf(channels),
                pagesMemorySize,
                sortChannel,
                getSingleBigintJoinChannel(joinChannels, types),
                hashArraySizeSupplier);
        // PageIndex is retained during LookupSource creation, hence any extra memory retained by the PagesIndex must be accounted here
        long pagesIndexAdditionalRetainedSizeInBytes = getExtraPagesIndexMemoryWithLookupSourceBuild();
        return pagesIndexAdditionalRetainedSizeInBytes + lookupSourceEstimatedRetainedSizeInBytes;
    }

    public long getExtraPagesIndexMemoryWithLookupSourceBuild()
    {
        return INSTANCE_SIZE + sizeOf(positionCounts.elements());
    }
}
