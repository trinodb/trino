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
import com.google.common.primitives.Shorts;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.type.Type;
import jakarta.annotation.Nullable;

import java.util.Arrays;
import java.util.List;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Verify.verify;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static io.trino.operator.FlatHash.sumExact;
import static java.lang.Math.min;
import static java.lang.Math.multiplyExact;

// This implementation assumes arrays used in the hash are always a power of 2
public class FlatGroupByHash
        implements GroupByHash
{
    private static final int INSTANCE_SIZE = instanceSize(FlatGroupByHash.class);
    private static final int BATCH_SIZE = 1024;
    // Max (page value count / cumulative dictionary size) to trigger the low cardinality case
    private static final double SMALL_DICTIONARIES_MAX_CARDINALITY_RATIO = 0.25;

    private final FlatHash flatHash;
    private final InterpretedHashGenerator hashGenerator;
    private final int groupByChannelCount;
    // pages end with the raw hashes of their keys, carried from the local exchange
    private final boolean carriedHash;

    private final boolean processDictionary;

    private DictionaryLookBack dictionaryLookBack;

    private long currentPageSizeInBytes;

    // reusable arrays for the blocks and block builders
    private final Block[] currentBlocks;
    private final BlockBuilder[] currentBlockBuilders;
    // reusable array for computing hash batches into
    private long[] currentHashes;

    public FlatGroupByHash(
            List<Type> hashTypes,
            boolean cacheHashValue,
            int expectedSize,
            boolean processDictionary,
            FlatHashStrategyCompiler hashStrategyCompiler,
            UpdateMemory checkMemoryReservation)
    {
        this(hashTypes, cacheHashValue, false, expectedSize, processDictionary, hashStrategyCompiler, checkMemoryReservation);
    }

    public FlatGroupByHash(
            List<Type> hashTypes,
            boolean cacheHashValue,
            boolean carriedHash,
            int expectedSize,
            boolean processDictionary,
            FlatHashStrategyCompiler hashStrategyCompiler,
            UpdateMemory checkMemoryReservation)
    {
        this.flatHash = new FlatHash(hashStrategyCompiler.getFlatHashStrategy(hashTypes), cacheHashValue, expectedSize, checkMemoryReservation);
        this.hashGenerator = hashStrategyCompiler.getInterpretedHashGenerator(hashTypes);
        this.groupByChannelCount = hashTypes.size();
        this.carriedHash = carriedHash;

        checkArgument(expectedSize > 0, "expectedSize must be greater than zero");

        int totalChannels = hashTypes.size();
        this.currentBlocks = new Block[totalChannels];
        this.currentBlockBuilders = new BlockBuilder[totalChannels];

        this.processDictionary = processDictionary && hashTypes.size() == 1;
    }

    public FlatGroupByHash(FlatGroupByHash other)
    {
        this.flatHash = other.flatHash.copy();
        this.hashGenerator = other.hashGenerator;
        groupByChannelCount = other.groupByChannelCount;
        carriedHash = other.carriedHash;
        processDictionary = other.processDictionary;
        dictionaryLookBack = other.dictionaryLookBack == null ? null : other.dictionaryLookBack.copy();
        currentPageSizeInBytes = other.currentPageSizeInBytes;
        currentBlocks = Arrays.copyOf(other.currentBlocks, other.currentBlocks.length);
        currentBlockBuilders = Arrays.stream(other.currentBlockBuilders)
                .map(builder -> {
                    if (builder == null) {
                        return null;
                    }
                    ValueBlock valueBlock = builder.buildValueBlock();
                    BlockBuilder newBuilder = builder.newBlockBuilderLike(null);
                    newBuilder.appendRange(valueBlock, 0, valueBlock.getPositionCount());
                    return newBuilder;
                })
                .toArray(BlockBuilder[]::new);
        currentHashes = other.currentHashes == null ? null : Arrays.copyOf(other.currentHashes, other.currentHashes.length);
    }

    @Override
    public long getRawHash(int groupId)
    {
        return flatHash.hashPosition(groupId);
    }

    @Override
    public long getEstimatedSize()
    {
        return sumExact(
                INSTANCE_SIZE,
                flatHash.getEstimatedSize(),
                currentPageSizeInBytes,
                sizeOf(currentHashes),
                getDictionaryLookBackSizeInBytes());
    }

    @Override
    public long getDictionaryLookBackSizeInBytes()
    {
        return dictionaryLookBack == null ? 0 : dictionaryLookBack.getRetainedSizeInBytes();
    }

    @Override
    public int getGroupCount()
    {
        return flatHash.size();
    }

    @Override
    public void startReleasingOutput()
    {
        currentHashes = null;
        dictionaryLookBack = null;
        releaseInput();
        flatHash.startReleasingOutput();
    }

    @Override
    public void appendValuesTo(int groupId, PageBuilder pageBuilder)
    {
        BlockBuilder[] blockBuilders = currentBlockBuilders;
        for (int i = 0; i < blockBuilders.length; i++) {
            blockBuilders[i] = pageBuilder.getBlockBuilder(i);
        }
        flatHash.appendTo(groupId, blockBuilders);
    }

    @Override
    public Work<?> addPage(Page page)
    {
        if (page.getPositionCount() == 0) {
            return new CompletedWork<>(new int[0]);
        }

        currentPageSizeInBytes = page.getRetainedSizeInBytes();
        Block[] blocks = getBlocksFromPage(page);

        if (isRunLengthEncoded(blocks)) {
            return new AddRunLengthEncodedPageWork(blocks);
        }
        if (canProcessDictionary(blocks)) {
            return new AddDictionaryPageWork(blocks);
        }
        if (canProcessLowCardinalityDictionary(blocks)) {
            return new AddLowCardinalityDictionaryPageWork(blocks);
        }

        return new AddNonDictionaryPageWork(blocks, carriedHashes(page));
    }

    @Override
    public Work<int[]> getGroupIds(Page page)
    {
        if (page.getPositionCount() == 0) {
            return new CompletedWork<>(new int[0]);
        }

        // the page and the group ids it returns are reserved until the caller takes the group ids
        currentPageSizeInBytes = page.getRetainedSizeInBytes() + sizeOfIntArray(page.getPositionCount());
        Block[] blocks = getBlocksFromPage(page);

        if (isRunLengthEncoded(blocks)) {
            return new GetRunLengthEncodedGroupIdsWork(blocks);
        }
        if (canProcessDictionary(blocks)) {
            return new GetDictionaryGroupIdsWork(blocks);
        }
        if (canProcessLowCardinalityDictionary(blocks)) {
            return new GetLowCardinalityDictionaryGroupIdsWork(blocks);
        }

        return new GetNonDictionaryGroupIdsWork(blocks, carriedHashes(page));
    }

    @VisibleForTesting
    @Override
    public int getCapacity()
    {
        return flatHash.getCapacity();
    }

    @Override
    public GroupByHash copy()
    {
        return new FlatGroupByHash(this);
    }

    private int putIfAbsent(Block[] blocks, int position)
    {
        return flatHash.putIfAbsent(blocks, position);
    }

    private long[] getHashesBufferArray()
    {
        if (currentHashes == null) {
            currentHashes = new long[BATCH_SIZE];
        }
        return currentHashes;
    }

    private Block[] getBlocksFromPage(Page page)
    {
        Block[] blocks = currentBlocks;
        checkArgument(page.getChannelCount() == blocks.length + (carriedHash ? 1 : 0));
        for (int i = 0; i < blocks.length; i++) {
            blocks[i] = page.getBlock(i);
        }
        return blocks;
    }

    private void updateDictionaryLookBack(Block dictionary)
    {
        if (dictionaryLookBack == null || dictionaryLookBack.getDictionary() != dictionary) {
            dictionaryLookBack = new DictionaryLookBack(dictionary);
        }
        // the look-back already accounts for the dictionary
        currentPageSizeInBytes -= dictionary.getRetainedSizeInBytes();
    }

    private void releaseInput()
    {
        // the works share currentBlocks; clear it so the hash does not retain the previous input
        Arrays.fill(currentBlocks, null);
        currentPageSizeInBytes = 0;
    }

    @Nullable
    private LongArrayBlock carriedHashes(Page page)
    {
        if (!carriedHash) {
            return null;
        }
        // the exchange carries a null where it skipped the hashes
        Block hashBlock = page.getBlock(groupByChannelCount);
        if (hashBlock.isNull(0)) {
            return null;
        }
        return (LongArrayBlock) hashBlock;
    }

    private void computeHashes(Block[] blocks, @Nullable LongArrayBlock carriedHashes, long[] hashes, int offset, int length)
    {
        if (carriedHashes == null) {
            hashGenerator.hashBlocksBatched(blocks, hashes, offset, length);
        }
        else {
            System.arraycopy(carriedHashes.getRawValues(), carriedHashes.getRawValuesOffset() + offset, hashes, 0, length);
        }
    }

    private boolean canProcessDictionary(Block[] blocks)
    {
        return processDictionary && blocks[0] instanceof DictionaryBlock;
    }

    private boolean canProcessLowCardinalityDictionary(Block[] blocks)
    {
        // We don't have to rely on 'optimizer.dictionary-aggregations' here since there is little to none chance of regression
        int positionCount = blocks[0].getPositionCount();
        long cardinality = 1;
        for (int channel = 0; channel < groupByChannelCount; channel++) {
            Block block = blocks[channel];
            if (block instanceof RunLengthEncodedBlock) {
                continue;
            }
            if (!(block instanceof DictionaryBlock dictionaryBlock)) {
                return false;
            }
            cardinality = multiplyExact(cardinality, dictionaryBlock.getDictionary().getPositionCount());
            if (cardinality > positionCount * SMALL_DICTIONARIES_MAX_CARDINALITY_RATIO
                    || cardinality > Short.MAX_VALUE) { // Must into fit into short[]
                return false;
            }
        }
        return true;
    }

    private boolean isRunLengthEncoded(Block[] blocks)
    {
        for (int channel = 0; channel < groupByChannelCount; channel++) {
            if (!(blocks[channel] instanceof RunLengthEncodedBlock)) {
                return false;
            }
        }
        return true;
    }

    private int registerGroupId(Block[] dictionaries, int positionInDictionary)
    {
        if (dictionaryLookBack.isProcessed(positionInDictionary)) {
            return dictionaryLookBack.getGroupId(positionInDictionary);
        }

        int groupId = putIfAbsent(dictionaries, positionInDictionary);
        dictionaryLookBack.setProcessed(positionInDictionary, groupId);
        return groupId;
    }

    @VisibleForTesting
    class AddNonDictionaryPageWork
            implements Work<Void>
    {
        private final Block[] blocks;
        @Nullable
        private final LongArrayBlock carriedHashes;
        private int lastPosition;
        private boolean finished;

        public AddNonDictionaryPageWork(Block[] blocks, @Nullable LongArrayBlock carriedHashes)
        {
            this.blocks = blocks;
            this.carriedHashes = carriedHashes;
        }

        @Override
        public boolean process()
        {
            checkState(!finished);
            int positionCount = blocks[0].getPositionCount();
            checkState(lastPosition <= positionCount, "position count out of bound");

            int remainingPositions = positionCount - lastPosition;

            long[] hashes = getHashesBufferArray();
            while (remainingPositions != 0) {
                int batchSize = min(remainingPositions, hashes.length);
                if (!flatHash.ensureAvailableCapacity(batchSize)) {
                    return false;
                }

                computeHashes(blocks, carriedHashes, hashes, lastPosition, batchSize);
                for (int i = 0; i < batchSize; i++) {
                    flatHash.putIfAbsent(blocks, lastPosition + i, hashes[i]);
                }

                lastPosition += batchSize;
                remainingPositions -= batchSize;
            }
            verify(lastPosition == positionCount);
            finished = true;
            releaseInput();
            return true;
        }

        @Override
        public Void getResult()
        {
            throw new UnsupportedOperationException();
        }
    }

    @VisibleForTesting
    class AddDictionaryPageWork
            implements Work<Void>
    {
        private final DictionaryBlock dictionaryBlock;
        private final Block[] dictionaries;
        private int lastPosition;
        private boolean finished;

        public AddDictionaryPageWork(Block[] blocks)
        {
            verify(canProcessDictionary(blocks), "invalid call to addDictionaryPage");
            this.dictionaryBlock = (DictionaryBlock) blocks[0];
            this.dictionaries = blocks;
            for (int i = 0; i < dictionaries.length; i++) {
                dictionaries[i] = ((DictionaryBlock) dictionaries[i]).getDictionary();
            }
            updateDictionaryLookBack(dictionaries[0]);
        }

        @Override
        public boolean process()
        {
            checkState(!finished);
            int positionCount = dictionaryBlock.getPositionCount();
            checkState(lastPosition <= positionCount, "position count out of bound");

            while (lastPosition < positionCount && flatHash.ensureAvailableCapacity(1)) {
                registerGroupId(dictionaries, dictionaryBlock.getId(lastPosition));
                lastPosition++;
            }
            if (lastPosition < positionCount) {
                return false;
            }
            finished = true;
            releaseInput();
            return true;
        }

        @Override
        public Void getResult()
        {
            throw new UnsupportedOperationException();
        }
    }

    class AddLowCardinalityDictionaryPageWork
            implements Work<Void>
    {
        private final Block[] blocks;
        private final int[] combinationIdToPosition;
        private int nextCombinationId;
        private boolean finished;

        public AddLowCardinalityDictionaryPageWork(Block[] blocks)
        {
            this.blocks = blocks;
            this.combinationIdToPosition = calculateCombinationIdToPositionMapping(blocks);
        }

        @Override
        public boolean process()
        {
            checkState(!finished);
            for (int combinationId = nextCombinationId; combinationId < combinationIdToPosition.length; combinationId++) {
                int position = combinationIdToPosition[combinationId];
                if (position != -1) {
                    if (!flatHash.ensureAvailableCapacity(1)) {
                        nextCombinationId = combinationId;
                        return false;
                    }
                    putIfAbsent(blocks, position);
                }
            }
            finished = true;
            releaseInput();
            return true;
        }

        @Override
        public Void getResult()
        {
            throw new UnsupportedOperationException();
        }
    }

    @VisibleForTesting
    class AddRunLengthEncodedPageWork
            implements Work<Void>
    {
        private final Block[] blocks;
        private boolean finished;

        public AddRunLengthEncodedPageWork(Block[] blocks)
        {
            for (int i = 0; i < blocks.length; i++) {
                // GroupBy blocks are guaranteed to be RLE, but hash block might not be an RLE due to bugs
                // use getSingleValueBlock here, which for RLE is a no-op, but will still work if hash block is not RLE
                blocks[i] = blocks[i].getSingleValueBlock(0);
            }
            this.blocks = blocks;
        }

        @Override
        public boolean process()
        {
            checkState(!finished);

            if (!flatHash.ensureAvailableCapacity(1)) {
                return false;
            }

            // Only needs to process the first row since it is Run Length Encoded
            putIfAbsent(blocks, 0);
            finished = true;
            releaseInput();
            return true;
        }

        @Override
        public Void getResult()
        {
            throw new UnsupportedOperationException();
        }
    }

    @VisibleForTesting
    class GetNonDictionaryGroupIdsWork
            implements Work<int[]>
    {
        private final Block[] blocks;
        @Nullable
        private final LongArrayBlock carriedHashes;
        private final int[] groupIds;

        private boolean finished;
        private int lastPosition;

        public GetNonDictionaryGroupIdsWork(Block[] blocks, @Nullable LongArrayBlock carriedHashes)
        {
            this.blocks = blocks;
            this.carriedHashes = carriedHashes;
            this.groupIds = new int[blocks[0].getPositionCount()];
        }

        @Override
        public boolean process()
        {
            int positionCount = groupIds.length;
            checkState(lastPosition <= positionCount, "position count out of bound");
            checkState(!finished);

            int remainingPositions = positionCount - lastPosition;

            long[] hashes = getHashesBufferArray();
            while (remainingPositions != 0) {
                int batchSize = min(remainingPositions, hashes.length);
                if (!flatHash.ensureAvailableCapacity(batchSize)) {
                    return false;
                }

                computeHashes(blocks, carriedHashes, hashes, lastPosition, batchSize);
                for (int i = 0, position = lastPosition; i < batchSize; i++, position++) {
                    groupIds[position] = flatHash.putIfAbsent(blocks, position, hashes[i]);
                }

                lastPosition += batchSize;
                remainingPositions -= batchSize;
            }
            verify(lastPosition == positionCount);
            return true;
        }

        @Override
        public int[] getResult()
        {
            checkState(lastPosition == groupIds.length, "process has not yet finished");
            checkState(!finished, "result has produced");
            finished = true;
            releaseInput();
            return groupIds;
        }
    }

    @VisibleForTesting
    class GetLowCardinalityDictionaryGroupIdsWork
            implements Work<int[]>
    {
        private final Block[] blocks;
        private final short[] positionToCombinationId;
        private final int[] combinationIdToGroupId;
        private final int[] groupIds;

        private int nextPosition;
        private boolean finished;

        public GetLowCardinalityDictionaryGroupIdsWork(Block[] blocks)
        {
            this.blocks = blocks;

            int positionCount = blocks[0].getPositionCount();
            positionToCombinationId = new short[positionCount];
            int maxCardinality = calculatePositionToCombinationIdMapping(blocks, positionToCombinationId);

            combinationIdToGroupId = new int[maxCardinality];
            Arrays.fill(combinationIdToGroupId, -1);
            groupIds = new int[positionCount];
        }

        @Override
        public boolean process()
        {
            checkState(!finished);
            for (int position = nextPosition; position < positionToCombinationId.length; position++) {
                short combinationId = positionToCombinationId[position];
                int groupId = combinationIdToGroupId[combinationId];
                if (groupId == -1) {
                    if (!flatHash.ensureAvailableCapacity(1)) {
                        nextPosition = position;
                        return false;
                    }
                    groupId = putIfAbsent(blocks, position);
                    combinationIdToGroupId[combinationId] = groupId;
                }
                groupIds[position] = groupId;
            }
            return true;
        }

        @Override
        public int[] getResult()
        {
            checkState(!finished, "result has produced");
            finished = true;
            releaseInput();
            return groupIds;
        }
    }

    @VisibleForTesting
    class GetDictionaryGroupIdsWork
            implements Work<int[]>
    {
        private final int[] groupIds;
        private final DictionaryBlock dictionaryBlock;
        private final Block[] dictionaries;

        private boolean finished;
        private int lastPosition;

        public GetDictionaryGroupIdsWork(Block[] blocks)
        {
            verify(canProcessDictionary(blocks), "invalid call to processDictionary");

            this.dictionaryBlock = (DictionaryBlock) blocks[0];
            this.dictionaries = blocks;
            for (int i = 0; i < dictionaries.length; i++) {
                dictionaries[i] = ((DictionaryBlock) dictionaries[i]).getDictionary();
            }
            updateDictionaryLookBack(dictionaries[0]);
            this.groupIds = new int[dictionaryBlock.getPositionCount()];
        }

        @Override
        public boolean process()
        {
            checkState(lastPosition <= groupIds.length, "position count out of bound");
            checkState(!finished);

            while (lastPosition < groupIds.length && flatHash.ensureAvailableCapacity(1)) {
                groupIds[lastPosition] = registerGroupId(dictionaries, dictionaryBlock.getId(lastPosition));
                lastPosition++;
            }
            return lastPosition == groupIds.length;
        }

        @Override
        public int[] getResult()
        {
            checkState(lastPosition == groupIds.length, "process has not yet finished");
            checkState(!finished, "result has produced");
            finished = true;
            releaseInput();
            return groupIds;
        }
    }

    @VisibleForTesting
    class GetRunLengthEncodedGroupIdsWork
            implements Work<int[]>
    {
        private final int positionCount;
        private final Block[] blocks;
        private int groupId = -1;
        private boolean processFinished;
        private boolean resultProduced;

        public GetRunLengthEncodedGroupIdsWork(Block[] blocks)
        {
            positionCount = blocks[0].getPositionCount();
            for (int i = 0; i < blocks.length; i++) {
                // GroupBy blocks are guaranteed to be RLE, but hash block might not be an RLE due to bugs
                // use getSingleValueBlock here, which for RLE is a no-op, but will still work if hash block is not RLE
                blocks[i] = blocks[i].getSingleValueBlock(0);
            }
            this.blocks = blocks;
        }

        @Override
        public boolean process()
        {
            checkState(!processFinished);

            if (!flatHash.ensureAvailableCapacity(1)) {
                return false;
            }

            // Only needs to process the first row since it is Run Length Encoded
            groupId = putIfAbsent(blocks, 0);
            processFinished = true;
            return true;
        }

        @Override
        public int[] getResult()
        {
            checkState(processFinished);
            checkState(!resultProduced);
            resultProduced = true;

            int[] groupIds = new int[positionCount];
            Arrays.fill(groupIds, groupId);
            releaseInput();
            return groupIds;
        }
    }

    /**
     * Returns an array containing a position that corresponds to the low cardinality
     * dictionary combinationId, or a value of -1 if no position exists within the page
     * for that combinationId.
     */
    private int[] calculateCombinationIdToPositionMapping(Block[] blocks)
    {
        short[] positionToCombinationId = new short[blocks[0].getPositionCount()];
        int maxCardinality = calculatePositionToCombinationIdMapping(blocks, positionToCombinationId);

        int[] combinationIdToPosition = new int[maxCardinality];
        Arrays.fill(combinationIdToPosition, -1);
        for (int position = 0; position < positionToCombinationId.length; position++) {
            combinationIdToPosition[positionToCombinationId[position]] = position;
        }
        return combinationIdToPosition;
    }

    /**
     * Returns the number of combinations in all dictionary ids in input page blocks and populates
     * positionToCombinationIds with the combinationId for each position in the input Page
     */
    private int calculatePositionToCombinationIdMapping(Block[] blocks, short[] positionToCombinationIds)
    {
        checkArgument(positionToCombinationIds.length == blocks[0].getPositionCount());

        int maxCardinality = 1;
        for (int channel = 0; channel < groupByChannelCount; channel++) {
            Block block = blocks[channel];
            // RLE is equivalent to a dictionary with cardinality one and id zero.
            if (block instanceof RunLengthEncodedBlock) {
                continue;
            }
            verify(block instanceof DictionaryBlock, "Only dictionary blocks are supported");
            DictionaryBlock dictionaryBlock = (DictionaryBlock) block;
            int dictionarySize = dictionaryBlock.getDictionary().getPositionCount();
            maxCardinality *= dictionarySize;
            if (channel == 0) {
                for (int position = 0; position < positionToCombinationIds.length; position++) {
                    positionToCombinationIds[position] = (short) dictionaryBlock.getId(position);
                }
            }
            else {
                for (int position = 0; position < positionToCombinationIds.length; position++) {
                    int combinationId = positionToCombinationIds[position];
                    combinationId *= dictionarySize;
                    combinationId += dictionaryBlock.getId(position);
                    positionToCombinationIds[position] = Shorts.checkedCast(combinationId);
                }
            }
        }
        return maxCardinality;
    }
}
