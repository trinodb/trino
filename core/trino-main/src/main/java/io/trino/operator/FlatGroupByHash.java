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
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.block.VariantBlock;
import io.trino.spi.type.Type;

import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.stream.IntStream;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Verify.verify;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static io.trino.operator.FlatHash.sumExact;
import static io.trino.operator.ShreddedVariantSizeLimit.isBinaryFormWithinLimit;
import static io.trino.spi.type.VariantType.VARIANT;
import static java.lang.Math.min;
import static java.lang.Math.multiplyExact;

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
    private final int[] variantChannels;

    private final boolean borrowedInput;
    private final boolean processDictionary;

    // null when the keys have other types, after findDenseSlots has dropped it, or once the output is being released
    private DenseCombinationLookup denseLookup;

    // Group ids of the last input dictionaries. Which one is used is fixed for the hash: the first for a single key with
    // processDictionary, otherwise the second.
    private DictionaryLookBack dictionaryLookBack;
    private DictionaryCombinationLookBack dictionaryCombinationLookBack;

    private long currentPageSizeInBytes;

    // reusable arrays for the blocks and block builders
    private final Block[] currentBlocks;
    private final BlockBuilder[] currentBlockBuilders;
    // reusable array for computing hash batches into
    private long[] currentHashes;
    // reusable array for the dictionary combination of each position in the page
    private short[] currentCombinationIds;

    public FlatGroupByHash(
            List<Type> hashTypes,
            boolean cacheHashValue,
            int expectedSize,
            boolean processDictionary,
            FlatHashStrategyCompiler hashStrategyCompiler,
            UpdateMemory checkMemoryReservation)
    {
        this.flatHash = new FlatHash(hashStrategyCompiler.getFlatHashStrategy(hashTypes), cacheHashValue, expectedSize, checkMemoryReservation);
        this.hashGenerator = hashStrategyCompiler.getInterpretedHashGenerator(hashTypes);
        this.groupByChannelCount = hashTypes.size();
        this.variantChannels = IntStream.range(0, hashTypes.size())
                .filter(channel -> hashTypes.get(channel).equals(VARIANT))
                .toArray();

        checkArgument(expectedSize > 0, "expectedSize must be greater than zero");

        int totalChannels = hashTypes.size();
        this.currentBlocks = new Block[totalChannels];
        this.currentBlockBuilders = new BlockBuilder[totalChannels];

        this.borrowedInput = checkMemoryReservation.isInputBorrowed();
        this.processDictionary = !borrowedInput && processDictionary && hashTypes.size() == 1;
        this.denseLookup = DenseCombinationLookup.isSupported(hashTypes) ? new DenseCombinationLookup(totalChannels) : null;
    }

    public FlatGroupByHash(FlatGroupByHash other)
    {
        this.flatHash = other.flatHash.copy();
        this.hashGenerator = other.hashGenerator;
        groupByChannelCount = other.groupByChannelCount;
        variantChannels = other.variantChannels;
        borrowedInput = other.borrowedInput;
        processDictionary = other.processDictionary;
        denseLookup = other.denseLookup == null ? null : other.denseLookup.copy();
        dictionaryLookBack = other.dictionaryLookBack == null ? null : other.dictionaryLookBack.copy();
        dictionaryCombinationLookBack = other.dictionaryCombinationLookBack == null ? null : other.dictionaryCombinationLookBack.copy();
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
        currentCombinationIds = other.currentCombinationIds == null ? null : Arrays.copyOf(other.currentCombinationIds, other.currentCombinationIds.length);
    }

    @Override
    public int[] getExistingGroupIds(Page page)
    {
        checkArgument(page.getChannelCount() == groupByChannelCount);
        dictionaryLookBack = null;
        dictionaryCombinationLookBack = null;
        if (page.getPositionCount() == 0) {
            return new int[0];
        }
        // Bypass the dense lookup and dictionary look-backs because they add unseen groups.
        // Use a separate array for input blocks because prepareBlocks reuses currentBlocks and charges for converted variants.
        Block[] blocks = new Block[groupByChannelCount];
        for (int i = 0; i < groupByChannelCount; i++) {
            blocks[i] = page.getBlock(i);
        }

        int[] groupIds = new int[page.getPositionCount()];
        if (isRunLengthEncoded(blocks)) {
            Arrays.fill(groupIds, flatHash.getIfPresent(blocks, 0));
            return groupIds;
        }
        for (int position = 0; position < groupIds.length; position++) {
            groupIds[position] = flatHash.getIfPresent(blocks, position);
        }
        return groupIds;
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
                denseLookup == null ? 0 : denseLookup.getRetainedSizeInBytes(),
                sizeOf(currentHashes),
                sizeOf(currentCombinationIds),
                getDictionaryLookBackSizeInBytes());
    }

    @Override
    public long getMaxGrowthSizeInBytes(int newGroups)
    {
        return flatHash.getMaxGrowthSizeInBytes(newGroups);
    }

    @Override
    public long getDictionaryLookBackSizeInBytes()
    {
        if (dictionaryLookBack != null) {
            return dictionaryLookBack.getRetainedSizeInBytes();
        }
        if (dictionaryCombinationLookBack != null) {
            return dictionaryCombinationLookBack.getRetainedSizeInBytes();
        }
        return 0;
    }

    @Override
    public int getGroupCount()
    {
        return flatHash.size();
    }

    @Override
    public void startReleasingOutput()
    {
        denseLookup = null;
        currentHashes = null;
        currentCombinationIds = null;
        dictionaryLookBack = null;
        dictionaryCombinationLookBack = null;
        releaseInput();
        flatHash.startReleasingOutput();
    }

    @Override
    public int appendValuesTo(int startGroupId, int count, PageBuilder pageBuilder)
    {
        BlockBuilder[] blockBuilders = currentBlockBuilders;
        for (int i = 0; i < blockBuilders.length; i++) {
            blockBuilders[i] = pageBuilder.getBlockBuilder(i);
        }
        return flatHash.appendTo(startGroupId, count, pageBuilder, blockBuilders);
    }

    @Override
    public Work<?> addPage(Page page)
    {
        if (page.getPositionCount() == 0) {
            return new CompletedWork<>(new int[0]);
        }

        currentPageSizeInBytes = borrowedInput ? 0 : page.getRetainedSizeInBytes();
        Block[] blocks = prepareBlocks(page);

        if (isRunLengthEncoded(blocks)) {
            return new AddRunLengthEncodedPageWork(blocks);
        }
        if (canProcessDictionary(blocks)) {
            return new AddDictionaryPageWork(blocks);
        }
        if (canProcessLowCardinalityDictionary(blocks)) {
            return new AddLowCardinalityDictionaryPageWork(blocks);
        }

        return new AddNonDictionaryPageWork(blocks);
    }

    @Override
    public Work<int[]> getGroupIds(Page page)
    {
        if (page.getPositionCount() == 0) {
            return new CompletedWork<>(new int[0]);
        }

        // the page and the group ids it returns are reserved until the caller takes the group ids
        // the caller reserves a borrowed page, but the work owns the group ids
        currentPageSizeInBytes = (borrowedInput ? 0 : page.getRetainedSizeInBytes()) + sizeOfIntArray(page.getPositionCount());
        Block[] blocks = prepareBlocks(page);

        if (isRunLengthEncoded(blocks)) {
            return new GetRunLengthEncodedGroupIdsWork(blocks);
        }
        if (canProcessDictionary(blocks)) {
            return new GetDictionaryGroupIdsWork(blocks);
        }
        if (canProcessLowCardinalityDictionary(blocks)) {
            return new GetLowCardinalityDictionaryGroupIdsWork(blocks);
        }

        return new GetNonDictionaryGroupIdsWork(blocks);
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

    @VisibleForTesting
    boolean hasProbedInBatches()
    {
        return flatHash.hasProbedInBatches();
    }

    /**
     * The number of slots in the dense lookup, or zero when there is none.
     */
    @VisibleForTesting
    int getDenseSlotCount()
    {
        return denseLookup == null ? 0 : denseLookup.getSlotCount();
    }

    /**
     * Returns whether the dense lookup can find the groups of the batch. Otherwise, the hash table has to. The lookup is dropped
     * when it is of no use for later batches either.
     */
    private boolean findDenseSlots(Block[] blocks, int offset, int length)
    {
        if (denseLookup == null) {
            return false;
        }
        if (denseLookup.findSlots(flatHash, blocks, offset, length)) {
            return true;
        }
        if (denseLookup.isExhausted()) {
            denseLookup = null;
        }
        return false;
    }

    private Block[] prepareBlocks(Page page)
    {
        Block[] blocks = currentBlocks;
        checkArgument(page.getChannelCount() == blocks.length);
        for (int i = 0; i < blocks.length; i++) {
            blocks[i] = page.getBlock(i);
        }
        for (int channel : variantChannels) {
            // a dictionary stays as it is, because the look-backs recognize it by identity
            // a page that would grow too much stays shredded, and its variants are rebuilt one at a time
            if (blocks[channel] instanceof VariantBlock variantBlock && variantBlock.isShredded() && isBinaryFormWithinLimit(variantBlock)) {
                blocks[channel] = unshred(variantBlock);
            }
        }
        return blocks;
    }

    /**
     * Returns the block with every variant in binary form, and charges for it until the page is done. Otherwise, each variant would be
     * rebuilt from the shredded columns every time it is hashed, compared, or stored.
     */
    private VariantBlock unshred(VariantBlock block)
    {
        int positionCount = block.getPositionCount();
        Block shreddedMetadata = block.getShreddedMetadata();
        Optional<long[]> valueIsValid = Optional.ofNullable(block.getRawValueIsValid());
        // A shredded block holds on to its binary form. Other operators can keep the input block for much longer than this page takes,
        // so convert another block that shares its columns.
        VariantBlock temporaryBlock = VariantBlock.createShredded(positionCount, shreddedMetadata, block.getShreddingSchema(), block.getShreddedRoot(), valueIsValid);
        Block metadata = temporaryBlock.getMetadata();
        Block values = temporaryBlock.getValues();

        currentPageSizeInBytes += values.getRetainedSizeInBytes();
        if (metadata != shreddedMetadata) {
            currentPageSizeInBytes += metadata.getRetainedSizeInBytes();
        }
        return VariantBlock.create(positionCount, metadata, values, valueIsValid);
    }

    private void updateDictionaryLookBack(Block dictionary)
    {
        if (dictionaryLookBack == null || dictionaryLookBack.getDictionary() != dictionary) {
            dictionaryLookBack = new DictionaryLookBack(dictionary);
        }
        // the look-back already accounts for the dictionary
        currentPageSizeInBytes -= dictionary.getRetainedSizeInBytes();
    }

    /**
     * Returns the group id of each combination of entries in the dictionaries of the page, or -1 while it is not known.
     */
    private int[] updateDictionaryCombinationLookBack(Block[] blocks)
    {
        if (borrowedInput) {
            return createBorrowedCombinationGroupIds(blocks);
        }
        if (dictionaryCombinationLookBack == null || !dictionaryCombinationLookBack.hasSameDictionaries(blocks)) {
            dictionaryCombinationLookBack = new DictionaryCombinationLookBack(blocks);
        }
        // the look-back already accounts for the dictionaries
        currentPageSizeInBytes -= dictionaryCombinationLookBack.getDictionariesRetainedSizeInBytes();
        return dictionaryCombinationLookBack.getRawGroupIds();
    }

    /**
     * The caller owns the dictionaries and may reuse them after this page, so their group ids are known only for the page. The map is
     * reserved until the page is processed.
     */
    private int[] createBorrowedCombinationGroupIds(Block[] blocks)
    {
        int combinationCount = 1;
        for (Block block : blocks) {
            if (block instanceof DictionaryBlock dictionaryBlock) {
                combinationCount = multiplyExact(combinationCount, dictionaryBlock.getDictionary().getPositionCount());
            }
        }
        int[] groupIds = new int[combinationCount];
        Arrays.fill(groupIds, -1);
        currentPageSizeInBytes += sizeOf(groupIds);
        return groupIds;
    }

    private short[] getCombinationIdsBufferArray(int positionCount)
    {
        if (currentCombinationIds == null || currentCombinationIds.length < positionCount) {
            currentCombinationIds = new short[positionCount];
        }
        return currentCombinationIds;
    }

    private void releaseInput()
    {
        // the works share currentBlocks; clear it so the hash does not retain the previous input
        Arrays.fill(currentBlocks, null);
        currentPageSizeInBytes = 0;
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

    /**
     * Returns the group id of a dictionary entry, or -1 if the entry is not in the look-back and the memory to add its key is not
     * available.
     */
    private int registerGroupId(Block[] dictionaries, int positionInDictionary)
    {
        if (dictionaryLookBack.isProcessed(positionInDictionary)) {
            return dictionaryLookBack.getGroupId(positionInDictionary);
        }
        if (!flatHash.ensureAvailableCapacity(1)) {
            return -1;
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
        private int lastPosition;
        private boolean finished;

        public AddNonDictionaryPageWork(Block[] blocks)
        {
            this.blocks = blocks;
        }

        @Override
        public boolean process()
        {
            checkState(!finished);
            int positionCount = blocks[0].getPositionCount();
            checkState(lastPosition <= positionCount, "position count out of bound");

            int remainingPositions = positionCount - lastPosition;

            while (remainingPositions != 0) {
                int batchSize = min(remainingPositions, BATCH_SIZE);
                if (!flatHash.ensureAvailableCapacity(batchSize)) {
                    return false;
                }

                if (findDenseSlots(blocks, lastPosition, batchSize)) {
                    denseLookup.addGroups(flatHash, blocks, lastPosition, batchSize);
                }
                else {
                    long[] hashes = getHashesBufferArray();
                    hashGenerator.hashBlocksBatched(blocks, hashes, lastPosition, batchSize);
                    flatHash.putIfAbsent(blocks, lastPosition, batchSize, hashes);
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

            while (lastPosition < positionCount) {
                if (registerGroupId(dictionaries, dictionaryBlock.getId(lastPosition)) < 0) {
                    return false;
                }
                lastPosition++;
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
    class AddLowCardinalityDictionaryPageWork
            implements Work<Void>
    {
        private final Block[] blocks;
        private final int positionCount;
        private final short[] positionToCombinationId;
        private final int[] combinationIdToGroupId;

        private int nextPosition;
        private boolean finished;

        public AddLowCardinalityDictionaryPageWork(Block[] blocks)
        {
            this.blocks = blocks;

            positionCount = blocks[0].getPositionCount();
            positionToCombinationId = getCombinationIdsBufferArray(positionCount);
            calculatePositionToCombinationIdMapping(blocks, positionToCombinationId);
            combinationIdToGroupId = updateDictionaryCombinationLookBack(blocks);
        }

        @Override
        public boolean process()
        {
            checkState(!finished);
            short[] positionToCombinationId = this.positionToCombinationId;
            int[] combinationIdToGroupId = this.combinationIdToGroupId;
            for (int position = nextPosition; position < positionCount; position++) {
                short combinationId = positionToCombinationId[position];
                if (combinationIdToGroupId[combinationId] == -1) {
                    if (!flatHash.ensureAvailableCapacity(1)) {
                        nextPosition = position;
                        return false;
                    }
                    combinationIdToGroupId[combinationId] = putIfAbsent(blocks, position);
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
        private final int[] groupIds;

        private boolean finished;
        private int lastPosition;

        public GetNonDictionaryGroupIdsWork(Block[] blocks)
        {
            this.blocks = blocks;
            this.groupIds = new int[blocks[0].getPositionCount()];
        }

        @Override
        public boolean process()
        {
            int positionCount = groupIds.length;
            checkState(lastPosition <= positionCount, "position count out of bound");
            checkState(!finished);

            int remainingPositions = positionCount - lastPosition;

            while (remainingPositions != 0) {
                int batchSize = min(remainingPositions, BATCH_SIZE);
                if (!flatHash.ensureAvailableCapacity(batchSize)) {
                    return false;
                }

                if (findDenseSlots(blocks, lastPosition, batchSize)) {
                    denseLookup.getGroupIds(flatHash, blocks, lastPosition, batchSize, groupIds);
                }
                else {
                    long[] hashes = getHashesBufferArray();
                    hashGenerator.hashBlocksBatched(blocks, hashes, lastPosition, batchSize);
                    flatHash.putIfAbsent(blocks, lastPosition, batchSize, hashes, groupIds);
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
            positionToCombinationId = getCombinationIdsBufferArray(positionCount);
            calculatePositionToCombinationIdMapping(blocks, positionToCombinationId);
            combinationIdToGroupId = updateDictionaryCombinationLookBack(blocks);
            groupIds = new int[positionCount];
        }

        @Override
        public boolean process()
        {
            checkState(!finished);
            short[] positionToCombinationId = this.positionToCombinationId;
            int[] combinationIdToGroupId = this.combinationIdToGroupId;
            int[] groupIds = this.groupIds;
            for (int position = nextPosition; position < groupIds.length; position++) {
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
            nextPosition = groupIds.length;
            return true;
        }

        @Override
        public int[] getResult()
        {
            checkState(nextPosition == groupIds.length, "process has not yet finished");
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

            while (lastPosition < groupIds.length) {
                int groupId = registerGroupId(dictionaries, dictionaryBlock.getId(lastPosition));
                if (groupId < 0) {
                    return false;
                }
                groupIds[lastPosition] = groupId;
                lastPosition++;
            }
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
     * Populates positionToCombinationIds, which can be longer than the page, with the combinationId for each position in the input Page
     */
    private void calculatePositionToCombinationIdMapping(Block[] blocks, short[] positionToCombinationIds)
    {
        int positionCount = blocks[0].getPositionCount();
        checkArgument(positionToCombinationIds.length >= positionCount);

        // the array still has the combinations of an earlier page, which the first dictionary overwrites
        boolean firstDictionary = true;
        for (int channel = 0; channel < groupByChannelCount; channel++) {
            Block block = blocks[channel];
            // RLE is equivalent to a dictionary with cardinality one and id zero.
            if (block instanceof RunLengthEncodedBlock) {
                continue;
            }
            verify(block instanceof DictionaryBlock, "Only dictionary blocks are supported");
            DictionaryBlock dictionaryBlock = (DictionaryBlock) block;
            int dictionarySize = dictionaryBlock.getDictionary().getPositionCount();
            if (firstDictionary) {
                firstDictionary = false;
                for (int position = 0; position < positionCount; position++) {
                    positionToCombinationIds[position] = (short) dictionaryBlock.getId(position);
                }
            }
            else {
                for (int position = 0; position < positionCount; position++) {
                    int combinationId = positionToCombinationIds[position];
                    combinationId *= dictionarySize;
                    combinationId += dictionaryBlock.getId(position);
                    positionToCombinationIds[position] = Shorts.checkedCast(combinationId);
                }
            }
        }
    }
}
