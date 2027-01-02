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
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.type.AbstractLongType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Type;
import jakarta.annotation.Nullable;

import java.lang.ref.WeakReference;
import java.util.Arrays;
import java.util.Optional;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Verify.verify;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TinyintType.TINYINT;
import static java.lang.Math.ceilDiv;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.util.Objects.checkFromIndexSize;
import static java.util.Objects.requireNonNull;

/**
 * Groups by a single integer key held in a Java long: a bigint, integer, smallint, tinyint, date, or short decimal.
 */
public class LongGroupByHash
        implements GroupByHash
{
    private static final int INSTANCE_SIZE = instanceSize(LongGroupByHash.class) + LastDictionary.INSTANCE_SIZE;
    private static final int BATCH_SIZE = 1024;
    // Max (dictionary size / page position count) to use the look-back the first time a dictionary is seen. It is twice the limit of
    // FlatGroupByHash, because with many groups, a dictionary of a quarter of the page is still clearly faster with the look-back.
    private static final double SMALL_DICTIONARIES_MAX_CARDINALITY_RATIO = 0.5;
    // Max (dictionary size / rows seen with it) to start the look-back when a dictionary comes again. It bounds the cost of filling the
    // array of group ids to four entries for each row seen. It is larger than the limit for a new dictionary, because a dictionary that
    // came again suggests that more pages follow.
    private static final int REPEATED_DICTIONARIES_MAX_CARDINALITY_RATIO = 4;

    private final Type type;
    private final int expectedSize;
    // The keys and their group ids. This is a dense table while the keys are in a small range, or in one with many groups, and
    // otherwise a hash table with the layout for the width of the type.
    private GroupKeyTable table;

    // whether to use the look-back for every dictionary
    private final boolean processDictionary;
    // the dictionary of the last page with a dictionary, only to recognize it on the next page and to count the rows over it
    @Nullable
    private LastDictionary lastDictionary;
    // the last dictionary and the group ids of its entries, if that page used the look-back
    @Nullable
    private DictionaryLookBack dictionaryLookBack;

    // reserve enough memory before growth
    private final UpdateMemory updateMemory;
    private long preallocatedMemoryInBytes;
    private long currentPageSizeInBytes;

    // whether the caller reserves the pages and may reuse them, and what the work in progress owns for such a page
    private final boolean borrowedInput;
    private long borrowedWorkSizeInBytes;

    public LongGroupByHash(Type type, int expectedSize, boolean processDictionary, UpdateMemory updateMemory)
    {
        this.type = requireNonNull(type, "type is null");
        checkArgument(isSupportedType(type), "Unsupported type: %s", type);
        checkArgument(expectedSize > 0, "expectedSize must be greater than zero");
        this.expectedSize = expectedSize;
        table = new DenseKeyTable();
        this.processDictionary = processDictionary;

        // This interface is used for actively reserving memory (push model) for growth.
        // The caller can also query memory usage on this object (pull model)
        this.updateMemory = requireNonNull(updateMemory, "updateMemory is null");
        borrowedInput = updateMemory.isInputBorrowed();
    }

    private LongGroupByHash(LongGroupByHash other)
    {
        type = other.type;
        expectedSize = other.expectedSize;
        table = other.table.copy();
        processDictionary = other.processDictionary;
        lastDictionary = other.lastDictionary == null ? null : other.lastDictionary.copy();
        dictionaryLookBack = other.dictionaryLookBack == null ? null : other.dictionaryLookBack.copy();
        updateMemory = other.updateMemory;
        preallocatedMemoryInBytes = other.preallocatedMemoryInBytes;
        currentPageSizeInBytes = other.currentPageSizeInBytes;
        borrowedInput = other.borrowedInput;
        borrowedWorkSizeInBytes = other.borrowedWorkSizeInBytes;
    }

    /**
     * Only types whose values are the same exactly when their longs are equal, and whose hash is {@link AbstractLongType#hash}.
     */
    static boolean isSupportedType(Type type)
    {
        return type.equals(BIGINT) ||
                type.equals(INTEGER) ||
                type.equals(SMALLINT) ||
                type.equals(TINYINT) ||
                type.equals(DATE) ||
                (type instanceof DecimalType decimalType && decimalType.isShort());
    }

    static boolean is64BitType(Type type)
    {
        return type.equals(BIGINT) || type instanceof DecimalType;
    }

    @Override
    public long getEstimatedSize()
    {
        return INSTANCE_SIZE +
                table.getRetainedSizeInBytes() +
                getDictionaryLookBackSizeInBytes() +
                preallocatedMemoryInBytes +
                borrowedWorkSizeInBytes;
    }

    @Override
    public long getMaxGrowthSizeInBytes(int newGroups)
    {
        return switch (table) {
            case HashKeyTable hashTable -> hashTable.getMaxGrowthSizeInBytes(newGroups);
            case DenseKeyTable denseTable -> getMaxReplacementSizeInBytes(denseTable, newGroups);
        };
    }

    /**
     * The memory for the hash table that replaces the dense table when a key is too far from the others, and for the keys that the
     * dense table gets before that. Instead of being replaced, the dense table can also get more slots, but they take less than the
     * hash table. Only one of the two happens for a page, because the new slots are for all of its remaining keys. If a dense table
     * replaces the hash table in turn, it takes no more than a larger hash table.
     */
    private long getMaxReplacementSizeInBytes(DenseKeyTable denseTable, int newGroups)
    {
        long groupCount = denseTable.getGroupCount();
        // a hash table cannot have more groups than the limit
        int size = (int) min(max(expectedSize, groupCount + newGroups + BATCH_SIZE), HashKeyTable.MAX_GROUP_COUNT);
        long sizeInBytes = denseTable.getMaxKeysGrowthSizeInBytes(newGroups) + getHashTableSizeInBytes(size);
        int firstSize = (int) min(max(expectedSize, groupCount + BATCH_SIZE), HashKeyTable.MAX_GROUP_COUNT);
        if (HashKeyTable.calculateCapacity(size) > HashKeyTable.calculateCapacity(firstSize)) {
            // the new table may have room for only some of the groups, so it grows for the others, and the last growth reads arrays of half
            // the size
            sizeInBytes += getHashTableSizeInBytes(ceilDiv(size, 2));
        }
        return sizeInBytes;
    }

    private long getHashTableSizeInBytes(int size)
    {
        return is64BitType(type) ? LongKeyTable.getInitialSizeInBytes(size) : IntKeyTable.getInitialSizeInBytes(size);
    }

    @Override
    public long getDictionaryLookBackSizeInBytes()
    {
        return dictionaryLookBack == null ? 0 : dictionaryLookBack.getRetainedSizeInBytes();
    }

    @Override
    public int getGroupCount()
    {
        return table.getGroupCount();
    }

    @Override
    public void startReleasingOutput()
    {
        checkNotReleasingOutput();
        // output reads only the key of each group
        table.releaseSlots();
        lastDictionary = null;
        dictionaryLookBack = null;
        currentPageSizeInBytes = 0;
        // a refused growth leaves a reservation, and output never grows the hash
        preallocatedMemoryInBytes = 0;
    }

    @Override
    public int appendValuesTo(int startGroupId, int count, PageBuilder pageBuilder)
    {
        checkFromIndexSize(startGroupId, count, table.getGroupCount());
        table.appendKeysTo(startGroupId, count, pageBuilder.getBlockBuilder(0));
        return count;
    }

    @Override
    public Work<?> addPage(Page page)
    {
        checkNotReleasingOutput();
        if (borrowedInput) {
            return addBorrowedPage(page);
        }
        currentPageSizeInBytes = page.getRetainedSizeInBytes();
        return switch (page.getBlock(0)) {
            case RunLengthEncodedBlock rleBlock -> new AddRunLengthEncodedPageWork(rleBlock);
            case DictionaryBlock dictionaryBlock -> {
                if (updateDictionaryLookBack(dictionaryBlock)) {
                    yield new AddDictionaryPageWork(dictionaryBlock);
                }
                yield new AddPageWork(copyKeys(dictionaryBlock));
            }
            case ValueBlock valueBlock -> new AddPageWork(valueBlock);
        };
    }

    @Override
    public Work<int[]> getGroupIds(Page page)
    {
        checkNotReleasingOutput();
        if (borrowedInput) {
            return getBorrowedGroupIds(page);
        }
        // the page and the group ids it returns are reserved as part of a growth request
        currentPageSizeInBytes = page.getRetainedSizeInBytes() + sizeOfIntArray(page.getPositionCount());
        return switch (page.getBlock(0)) {
            case RunLengthEncodedBlock rleBlock -> new GetRunLengthEncodedGroupIdsWork(rleBlock);
            case DictionaryBlock dictionaryBlock -> {
                if (updateDictionaryLookBack(dictionaryBlock)) {
                    yield new GetDictionaryGroupIdsWork(dictionaryBlock);
                }
                yield new GetGroupIdsWork(copyKeys(dictionaryBlock));
            }
            case ValueBlock valueBlock -> new GetGroupIdsWork(valueBlock);
        };
    }

    private Work<?> addBorrowedPage(Page page)
    {
        borrowedWorkSizeInBytes = 0;
        return new BorrowedPageWork<>(
                switch (page.getBlock(0)) {
                    case RunLengthEncodedBlock rleBlock -> new AddRunLengthEncodedPageWork(rleBlock);
                    case DictionaryBlock dictionaryBlock -> new AddPageWork(copyBorrowedKeys(dictionaryBlock));
                    case ValueBlock valueBlock -> new AddPageWork(valueBlock);
                },
                0);
    }

    private Work<int[]> getBorrowedGroupIds(Page page)
    {
        long groupIdsSizeInBytes = sizeOfIntArray(page.getPositionCount());
        borrowedWorkSizeInBytes = groupIdsSizeInBytes;
        return new BorrowedPageWork<>(
                switch (page.getBlock(0)) {
                    case RunLengthEncodedBlock rleBlock -> new GetRunLengthEncodedGroupIdsWork(rleBlock);
                    case DictionaryBlock dictionaryBlock -> new GetGroupIdsWork(copyBorrowedKeys(dictionaryBlock));
                    case ValueBlock valueBlock -> new GetGroupIdsWork(valueBlock);
                },
                groupIdsSizeInBytes);
    }

    /**
     * Copies the keys instead of using the look-back, because the caller may reuse the dictionary after this page.
     */
    private ValueBlock copyBorrowedKeys(DictionaryBlock block)
    {
        ValueBlock keys = copyKeys(block);
        // the estimated size has the keys until the page is processed, so a growth request does not add them
        currentPageSizeInBytes = 0;
        borrowedWorkSizeInBytes += keys.getRetainedSizeInBytes();
        return keys;
    }

    @Override
    public int[] getExistingGroupIds(Page page)
    {
        checkNotReleasingOutput();
        lastDictionary = null;
        dictionaryLookBack = null;
        int[] groupIds = new int[page.getPositionCount()];
        if (groupIds.length == 0) {
            return groupIds;
        }
        // keys of a dictionary are read from it, because the look-back adds the groups of the entries it has not seen
        switch (page.getBlock(0)) {
            case RunLengthEncodedBlock rleBlock -> Arrays.fill(groupIds, getExistingGroupId(0, rleBlock.getValue()));
            case DictionaryBlock dictionaryBlock -> {
                ValueBlock dictionary = dictionaryBlock.getDictionary();
                for (int position = 0; position < groupIds.length; position++) {
                    groupIds[position] = getExistingGroupId(dictionaryBlock.getId(position), dictionary);
                }
            }
            case ValueBlock valueBlock -> {
                for (int position = 0; position < groupIds.length; position++) {
                    groupIds[position] = getExistingGroupId(position, valueBlock);
                }
            }
        }
        return groupIds;
    }

    @Override
    public long getRawHash(int groupId)
    {
        // every supported type has this hash code operator, and the null group has the value 0, which hashes to 0 as null does
        return AbstractLongType.hash(getKey(table, groupId));
    }

    @VisibleForTesting
    @Override
    public int getCapacity()
    {
        return table.getCapacity();
    }

    @Override
    public GroupByHash copy()
    {
        return new LongGroupByHash(this);
    }

    private void checkNotReleasingOutput()
    {
        checkState(!table.areSlotsReleased(), "already releasing output");
    }

    // The next three methods run for each row or group. They choose the class of the table themselves, because in a server that has
    // used all three classes, a virtual call would not be inlined.
    private static long getKey(GroupKeyTable table, int groupId)
    {
        return switch (table) {
            case DenseKeyTable denseTable -> denseTable.getKey(groupId);
            case IntKeyTable intTable -> intTable.getKey(groupId);
            case LongKeyTable longTable -> longTable.getKey(groupId);
        };
    }

    private static int getIfPresent(GroupKeyTable table, long key)
    {
        return switch (table) {
            case DenseKeyTable denseTable -> denseTable.getIfPresent(key);
            case IntKeyTable intTable -> intTable.getIfPresent(key);
            case LongKeyTable longTable -> longTable.getIfPresent(key);
        };
    }

    private static int putIfAbsent(GroupKeyTable table, long key)
    {
        return switch (table) {
            case DenseKeyTable denseTable -> denseTable.putIfAbsent(key);
            case IntKeyTable intTable -> intTable.putIfAbsent(key);
            case LongKeyTable longTable -> longTable.putIfAbsent(key);
        };
    }

    /**
     * Returns the group id, or -1 if the key has no group.
     */
    private int getExistingGroupId(int position, ValueBlock block)
    {
        if (block.isNull(position)) {
            return table.getNullGroupId();
        }
        return getIfPresent(table, type.getLong(block, position));
    }

    /**
     * Returns the group id, or -1 if the memory to add the key is not available. The table must have room for one group.
     */
    private int putIfAbsent(int position, ValueBlock block)
    {
        if (block.isNull(position)) {
            return table.putNullIfAbsent();
        }

        long key = type.getLong(block, position);
        int groupId = putIfAbsent(table, key);
        if (groupId < 0) {
            // for the whole block, because the entries of a dictionary are looked up in any order
            if (!widenOrReplaceDenseTable((DenseKeyTable) table, block, 0) || !ensureTableCapacity(block, 0, 1)) {
                return -1;
            }
            groupId = putIfAbsent(table, key);
        }
        return groupId;
    }

    /**
     * Makes the dense table accept the keys at the positions of the block from {@code offset} on. If they are too far apart, a
     * hash table replaces it, and every group keeps its id. Returns false if the memory for that is not available.
     */
    private boolean widenOrReplaceDenseTable(DenseKeyTable denseTable, ValueBlock block, int offset)
    {
        // Always with room for a full batch. For a smaller one, the limit could be less than the one of tryGrow, which could then bring
        // back the dense table for the next page.
        int size = max(expectedSize, denseTable.getGroupCount() + BATCH_SIZE);
        Optional<KeyRange> range = denseTable.findWiderRange(block, offset, DenseKeyTable.getMaxSlots(HashKeyTable.calculateCapacity(size)));
        if (range.isPresent()) {
            long sizeInBytes = DenseKeyTable.getWideningSizeInBytes(range.get());
            if (sizeInBytes > 0 && !reserveGrowth(sizeInBytes)) {
                return false;
            }
            denseTable.widen(range.get());
            if (sizeInBytes > 0) {
                releaseGrowthReservation();
            }
            return true;
        }

        if (!reserveGrowth(getHashTableSizeInBytes(size))) {
            return false;
        }

        HashKeyTable hashTable = is64BitType(type) ? new LongKeyTable(size) : new IntKeyTable(size);
        denseTable.copyGroupsTo(hashTable);
        table = hashTable;
        releaseGrowthReservation();
        return true;
    }

    /**
     * Makes room for more groups, for the keys at the positions of the block from {@code offset} on. A dense table replaces a hash
     * table that has to grow if the keys are close enough together. Returns false if the memory for that is not available.
     */
    private boolean tryGrow(ValueBlock block, int offset)
    {
        if (!reserveGrowth(table.getGrownSizeInBytes())) {
            return false;
        }

        Optional<DenseKeyTable> denseTable = Optional.empty();
        if (table instanceof HashKeyTable hashTable) {
            denseTable = DenseKeyTable.tryReplace(hashTable, block, offset);
        }
        if (denseTable.isPresent()) {
            table = denseTable.get();
        }
        else {
            table.grow();
        }
        releaseGrowthReservation();
        return true;
    }

    /**
     * Reserves the memory for larger arrays, as well as the page in progress plus the group ids it returns. Returns false if that
     * exceeds the limit.
     */
    private boolean reserveGrowth(long sizeInBytes)
    {
        preallocatedMemoryInBytes = sizeInBytes + currentPageSizeInBytes;
        return updateMemory.update();
    }

    private void releaseGrowthReservation()
    {
        preallocatedMemoryInBytes = 0;
        updateMemory.update();
    }

    /**
     * Makes the dictionary of the block the last one, and returns whether to use the look-back, which looks up each entry once and
     * remembers its group id. Unless {@code dictionary_aggregation} is on, this is only done when entries are likely to repeat: the
     * dictionary is small for the page, or the last page with a dictionary had the same one and it is not too large for the rows of all
     * the consecutive pages over it. Once started, the look-back is used until another dictionary comes. Without a look-back, the hash
     * does not keep the dictionary, which stays part of the page.
     */
    private boolean updateDictionaryLookBack(DictionaryBlock block)
    {
        Block dictionary = block.getDictionary();
        boolean sameDictionary = lastDictionary != null && lastDictionary.refersTo(dictionary);
        if (!sameDictionary) {
            lastDictionary = new LastDictionary(dictionary);
            dictionaryLookBack = null;
        }
        long rowCount = lastDictionary.addRows(block.getPositionCount());
        if (dictionaryLookBack == null) {
            boolean likelyToRepeat;
            if (sameDictionary) {
                likelyToRepeat = dictionary.getPositionCount() <= REPEATED_DICTIONARIES_MAX_CARDINALITY_RATIO * rowCount;
            }
            else {
                likelyToRepeat = dictionary.getPositionCount() <= block.getPositionCount() * SMALL_DICTIONARIES_MAX_CARDINALITY_RATIO;
            }
            if (processDictionary || likelyToRepeat) {
                dictionaryLookBack = new DictionaryLookBack(dictionary);
            }
        }
        if (dictionaryLookBack == null) {
            return false;
        }
        // the look-back already accounts for the dictionary
        currentPageSizeInBytes -= dictionary.getRetainedSizeInBytes();
        return true;
    }

    /**
     * Copies the key of every position, to look them up in batches as those of a page without a dictionary.
     */
    private ValueBlock copyKeys(DictionaryBlock block)
    {
        ValueBlock keys = block.getDictionary().copyPositions(block.getRawIds(), block.getRawIdsOffset(), block.getPositionCount());
        currentPageSizeInBytes += keys.getRetainedSizeInBytes();
        return keys;
    }

    /**
     * Looks up the key of a dictionary entry that is not in the look-back, and adds its group id there. Returns the group id, or -1
     * if the memory to add the key is not available.
     */
    private int registerGroupId(ValueBlock dictionary, int positionInDictionary)
    {
        if (!ensureTableCapacity(dictionary, 0, 1)) {
            return -1;
        }

        int groupId = putIfAbsent(positionInDictionary, dictionary);
        if (groupId >= 0) {
            dictionaryLookBack.setProcessed(positionInDictionary, groupId);
        }
        return groupId;
    }

    @VisibleForTesting
    class AddPageWork
            implements Work<Void>
    {
        private final ValueBlock block;

        private int lastPosition;

        public AddPageWork(ValueBlock block)
        {
            this.block = requireNonNull(block, "block is null");
        }

        @Override
        public boolean process()
        {
            int positionCount = block.getPositionCount();
            checkState(lastPosition <= positionCount, "position count out of bound");

            // Each kind of table has a loop of its own, because in a single loop, the JIT compiler would inline both tables, which can
            // make the loop slower for a hash table. A batch is a method of its own to keep this method small.
            while (lastPosition < positionCount) {
                while (lastPosition < positionCount && table instanceof DenseKeyTable denseTable) {
                    if (!processDenseBatch(denseTable)) {
                        return false;
                    }
                }
                while (lastPosition < positionCount && table instanceof HashKeyTable) {
                    if (!processHashBatch()) {
                        return false;
                    }
                }
            }
            verify(lastPosition == positionCount);
            return true;
        }

        private boolean processHashBatch()
        {
            int batchSize = min(block.getPositionCount() - lastPosition, BATCH_SIZE);
            if (!ensureTableCapacity(block, lastPosition, batchSize)) {
                return false;
            }
            // a dense table can have replaced the hash table
            if (table instanceof HashKeyTable hashTable) {
                hashTable.putIfAbsent(block, lastPosition, batchSize);
                lastPosition += batchSize;
            }
            return true;
        }

        private boolean processDenseBatch(DenseKeyTable denseTable)
        {
            int batchSize = min(block.getPositionCount() - lastPosition, BATCH_SIZE);
            if (!ensureTableCapacity(block, lastPosition, batchSize)) {
                return false;
            }

            int batchEnd = lastPosition + batchSize;
            lastPosition = denseTable.putIfAbsent(block, lastPosition, batchSize);
            return lastPosition == batchEnd || widenOrReplaceDenseTable(denseTable, block, lastPosition);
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
        private final ValueBlock dictionary;
        private final DictionaryBlock block;

        private int lastPosition;

        public AddDictionaryPageWork(DictionaryBlock block)
        {
            this.block = requireNonNull(block, "block is null");
            this.dictionary = block.getDictionary();
        }

        @Override
        public boolean process()
        {
            int positionCount = block.getPositionCount();
            checkState(lastPosition <= positionCount, "position count out of bound");

            // most entries are known, so only a new one checks for free space
            int[] dictionaryGroupIds = dictionaryLookBack.getRawGroupIds();
            int[] ids = block.getRawIds();
            int idsOffset = block.getRawIdsOffset();
            for (int position = lastPosition; position < positionCount; position++) {
                int id = ids[idsOffset + position];
                if (dictionaryGroupIds[id] < 0 && registerGroupId(dictionary, id) < 0) {
                    lastPosition = position;
                    return false;
                }
            }
            lastPosition = positionCount;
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
        private final RunLengthEncodedBlock block;

        private boolean finished;

        public AddRunLengthEncodedPageWork(RunLengthEncodedBlock block)
        {
            this.block = requireNonNull(block, "block is null");
        }

        @Override
        public boolean process()
        {
            checkState(!finished);
            if (block.getPositionCount() == 0) {
                finished = true;
                return true;
            }

            if (!ensureTableCapacity(block.getValue(), 0, 1)) {
                return false;
            }

            // Only needs to process the first row since it is Run Length Encoded
            finished = putIfAbsent(0, block.getValue()) >= 0;

            return finished;
        }

        @Override
        public Void getResult()
        {
            throw new UnsupportedOperationException();
        }
    }

    @VisibleForTesting
    class GetGroupIdsWork
            implements Work<int[]>
    {
        private final int[] groupIds;
        private final ValueBlock block;

        private boolean finished;
        private int lastPosition;

        public GetGroupIdsWork(ValueBlock block)
        {
            this.block = requireNonNull(block, "block is null");
            this.groupIds = new int[block.getPositionCount()];
        }

        @Override
        public boolean process()
        {
            int positionCount = block.getPositionCount();
            checkState(lastPosition <= positionCount, "position count out of bound");
            checkState(!finished);

            // two inner loops for the reason given in AddPageWork
            while (lastPosition < positionCount) {
                while (lastPosition < positionCount && table instanceof DenseKeyTable denseTable) {
                    if (!processDenseBatch(denseTable)) {
                        return false;
                    }
                }
                while (lastPosition < positionCount && table instanceof HashKeyTable) {
                    if (!processHashBatch()) {
                        return false;
                    }
                }
            }
            verify(lastPosition == positionCount);
            return true;
        }

        private boolean processHashBatch()
        {
            int batchSize = min(block.getPositionCount() - lastPosition, BATCH_SIZE);
            if (!ensureTableCapacity(block, lastPosition, batchSize)) {
                return false;
            }
            // a dense table can have replaced the hash table
            if (table instanceof HashKeyTable hashTable) {
                hashTable.putIfAbsent(block, lastPosition, batchSize, groupIds);
                lastPosition += batchSize;
            }
            return true;
        }

        private boolean processDenseBatch(DenseKeyTable denseTable)
        {
            int batchSize = min(block.getPositionCount() - lastPosition, BATCH_SIZE);
            if (!ensureTableCapacity(block, lastPosition, batchSize)) {
                return false;
            }

            int batchEnd = lastPosition + batchSize;
            lastPosition = denseTable.putIfAbsent(block, lastPosition, batchSize, groupIds);
            return lastPosition == batchEnd || widenOrReplaceDenseTable(denseTable, block, lastPosition);
        }

        @Override
        public int[] getResult()
        {
            checkState(lastPosition == block.getPositionCount(), "process has not yet finished");
            checkState(!finished, "result has produced");
            finished = true;
            return groupIds;
        }
    }

    @VisibleForTesting
    class GetDictionaryGroupIdsWork
            implements Work<int[]>
    {
        private final int[] groupIds;
        private final ValueBlock dictionary;
        private final DictionaryBlock block;

        private boolean finished;
        private int lastPosition;

        public GetDictionaryGroupIdsWork(DictionaryBlock block)
        {
            this.block = requireNonNull(block, "block is null");
            this.dictionary = block.getDictionary();

            this.groupIds = new int[block.getPositionCount()];
        }

        @Override
        public boolean process()
        {
            int positionCount = block.getPositionCount();
            checkState(lastPosition <= positionCount, "position count out of bound");
            checkState(!finished);

            // most entries are known, so only a new one checks for free space
            int[] dictionaryGroupIds = dictionaryLookBack.getRawGroupIds();
            int[] ids = block.getRawIds();
            int idsOffset = block.getRawIdsOffset();
            int[] groupIds = this.groupIds;
            for (int position = lastPosition; position < positionCount; position++) {
                int id = ids[idsOffset + position];
                int groupId = dictionaryGroupIds[id];
                if (groupId < 0) {
                    groupId = registerGroupId(dictionary, id);
                    if (groupId < 0) {
                        lastPosition = position;
                        return false;
                    }
                }
                groupIds[position] = groupId;
            }
            lastPosition = positionCount;
            return true;
        }

        @Override
        public int[] getResult()
        {
            checkState(lastPosition == block.getPositionCount(), "process has not yet finished");
            checkState(!finished, "result has produced");
            finished = true;
            return groupIds;
        }
    }

    @VisibleForTesting
    class GetRunLengthEncodedGroupIdsWork
            implements Work<int[]>
    {
        private final RunLengthEncodedBlock block;

        int groupId = -1;
        private boolean processFinished;
        private boolean resultProduced;

        public GetRunLengthEncodedGroupIdsWork(RunLengthEncodedBlock block)
        {
            this.block = requireNonNull(block, "block is null");
        }

        @Override
        public boolean process()
        {
            checkState(!processFinished);
            if (block.getPositionCount() == 0) {
                processFinished = true;
                return true;
            }

            if (!ensureTableCapacity(block.getValue(), 0, 1)) {
                return false;
            }

            // Only needs to process the first row since it is Run Length Encoded
            groupId = putIfAbsent(0, block.getValue());
            processFinished = groupId >= 0;
            return processFinished;
        }

        @Override
        public int[] getResult()
        {
            checkState(processFinished);
            checkState(!resultProduced);
            resultProduced = true;

            int[] result = new int[block.getPositionCount()];
            Arrays.fill(result, groupId);
            return result;
        }
    }

    /**
     * Releases the copied keys when the page is processed, and the group ids when the caller takes them.
     */
    private final class BorrowedPageWork<T>
            implements Work<T>
    {
        private final Work<T> work;
        private final long resultSizeInBytes;

        private BorrowedPageWork(Work<T> work, long resultSizeInBytes)
        {
            this.work = requireNonNull(work, "work is null");
            this.resultSizeInBytes = resultSizeInBytes;
        }

        @Override
        public boolean process()
        {
            if (!work.process()) {
                return false;
            }
            borrowedWorkSizeInBytes = resultSizeInBytes;
            return true;
        }

        @Override
        public T getResult()
        {
            T result = work.getResult();
            borrowedWorkSizeInBytes = 0;
            return result;
        }
    }

    private boolean ensureTableCapacity(ValueBlock block, int offset, int batchSize)
    {
        while (table.getAvailableGroups() < batchSize) {
            if (!tryGrow(block, offset)) {
                return false;
            }
        }
        return true;
    }

    private static final class LastDictionary
    {
        private static final int INSTANCE_SIZE = instanceSize(LastDictionary.class) + instanceSize(WeakReference.class);

        private final WeakReference<Block> dictionary;
        // the rows of the consecutive pages over the dictionary, whether they used the look-back or not
        private long rowCount;

        private LastDictionary(Block dictionary)
        {
            this.dictionary = new WeakReference<>(dictionary);
        }

        private LastDictionary(LastDictionary other)
        {
            dictionary = other.dictionary;
            rowCount = other.rowCount;
        }

        public boolean refersTo(Block dictionary)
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

        public LastDictionary copy()
        {
            return new LastDictionary(this);
        }
    }
}
