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
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.type.AbstractLongType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Type;
import jakarta.annotation.Nullable;

import java.lang.ref.WeakReference;
import java.util.Arrays;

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
import static java.lang.Math.min;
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
    // the keys and their group ids, in the layout for the width of the type
    private final GroupKeyTable table;

    // whether to use the look-back for every dictionary
    private final boolean processDictionary;
    // the dictionary of the last page with a dictionary, only to recognize it on the next page and to count the rows over it
    @Nullable
    private LastDictionary lastDictionary;
    // the last dictionary and the group ids of its entries, if that page used the look-back
    @Nullable
    private DictionaryLookBack dictionaryLookBack;

    // reserve enough memory before rehash
    private final UpdateMemory updateMemory;
    private long preallocatedMemoryInBytes;
    private long currentPageSizeInBytes;

    public LongGroupByHash(Type type, int expectedSize, boolean processDictionary, UpdateMemory updateMemory)
    {
        this.type = requireNonNull(type, "type is null");
        checkArgument(isSupportedType(type), "Unsupported type: %s", type);
        table = is64BitType(type) ? new LongKeyTable(expectedSize) : new IntKeyTable(expectedSize);
        this.processDictionary = processDictionary;

        // This interface is used for actively reserving memory (push model) for rehash.
        // The caller can also query memory usage on this object (pull model)
        this.updateMemory = requireNonNull(updateMemory, "updateMemory is null");
    }

    private LongGroupByHash(LongGroupByHash other)
    {
        type = other.type;
        table = other.table.copy();
        processDictionary = other.processDictionary;
        lastDictionary = other.lastDictionary == null ? null : other.lastDictionary.copy();
        dictionaryLookBack = other.dictionaryLookBack == null ? null : other.dictionaryLookBack.copy();
        updateMemory = other.updateMemory;
        preallocatedMemoryInBytes = other.preallocatedMemoryInBytes;
        currentPageSizeInBytes = other.currentPageSizeInBytes;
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
                preallocatedMemoryInBytes;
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
        // a refused rehash leaves a reservation, and output never grows the hash
        preallocatedMemoryInBytes = 0;
    }

    @Override
    public void appendValuesTo(int groupId, PageBuilder pageBuilder)
    {
        checkArgument(groupId >= 0, "groupId is negative");
        BlockBuilder blockBuilder = pageBuilder.getBlockBuilder(0);
        if (groupId == table.getNullGroupId()) {
            blockBuilder.appendNull();
        }
        else {
            type.writeLong(blockBuilder, table.getKey(groupId));
        }
    }

    @Override
    public Work<?> addPage(Page page)
    {
        checkNotReleasingOutput();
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

    @Override
    public long getRawHash(int groupId)
    {
        // every supported type has this hash code operator, and the null group has the value 0, which hashes to 0 as null does
        return AbstractLongType.hash(table.getKey(groupId));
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

    /**
     * Returns the group id. The table must have room for one group.
     */
    private int putIfAbsent(int position, Block block)
    {
        if (block.isNull(position)) {
            return table.putNullIfAbsent();
        }
        return table.putIfAbsent(type.getLong(block, position));
    }

    private boolean tryRehash()
    {
        // An estimate of how much extra memory is needed before we can go ahead and expand the hash table.
        // This includes the arrays of the larger table as well as the page in progress plus the group ids it returns
        preallocatedMemoryInBytes = table.getGrownSizeInBytes() + currentPageSizeInBytes;
        if (!updateMemory.update()) {
            // reserved memory but has exceeded the limit
            return false;
        }

        table.grow();

        preallocatedMemoryInBytes = 0;
        // release temporary memory reservation
        updateMemory.update();
        return true;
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
    private int registerGroupId(Block dictionary, int positionInDictionary)
    {
        if (!ensureHashTableSize(1)) {
            return -1;
        }

        int groupId = putIfAbsent(positionInDictionary, dictionary);
        dictionaryLookBack.setProcessed(positionInDictionary, groupId);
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
            int remainingPositions = positionCount - lastPosition;

            while (remainingPositions != 0) {
                int batchSize = min(remainingPositions, BATCH_SIZE);
                if (!ensureHashTableSize(batchSize)) {
                    return false;
                }

                table.putIfAbsent(block, lastPosition, batchSize);

                lastPosition += batchSize;
                remainingPositions -= batchSize;
            }
            verify(lastPosition == positionCount);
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
        private final Block dictionary;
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

            if (!ensureHashTableSize(1)) {
                return false;
            }

            // Only needs to process the first row since it is Run Length Encoded
            putIfAbsent(0, block.getValue());
            finished = true;

            return true;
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

            int remainingPositions = positionCount - lastPosition;

            while (remainingPositions != 0) {
                int batchSize = min(remainingPositions, BATCH_SIZE);
                if (!ensureHashTableSize(batchSize)) {
                    return false;
                }

                table.putIfAbsent(block, lastPosition, batchSize, groupIds);

                lastPosition += batchSize;
                remainingPositions -= batchSize;
            }
            verify(lastPosition == positionCount);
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
    class GetDictionaryGroupIdsWork
            implements Work<int[]>
    {
        private final int[] groupIds;
        private final Block dictionary;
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

            if (!ensureHashTableSize(1)) {
                return false;
            }

            // Only needs to process the first row since it is Run Length Encoded
            groupId = putIfAbsent(0, block.getValue());
            processFinished = true;
            return true;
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

    private boolean ensureHashTableSize(int batchSize)
    {
        while (table.getAvailableGroups() < batchSize) {
            if (!tryRehash()) {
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
