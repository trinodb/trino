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
package io.trino.spi.block;

import jakarta.annotation.Nullable;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.function.ObjLongConsumer;

import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.trino.spi.block.BlockUtil.checkArrayRange;
import static io.trino.spi.block.BlockUtil.checkValidPosition;
import static io.trino.spi.block.BlockUtil.checkValidRegion;
import static io.trino.spi.block.BlockUtil.compactArray;
import static io.trino.spi.block.DictionaryId.randomDictionaryId;
import static java.lang.Math.min;
import static java.util.Objects.requireNonNull;

/**
 * A dictionary block maps each position to a position in an underlying dictionary.
 * <p>
 * A dictionary block and its underlying dictionary both contain at least two positions.
 * <p>
 * Methods returning {@link Block} may return a simpler equivalent representation:
 * <ul>
 * <li>empty and single-position results are returned directly from the dictionary;</li>
 * <li>multi-position results backed by a single-entry or run-length encoded dictionary are
 * represented as a {@link RunLengthEncodedBlock};</li>
 * <li>compacted identity mappings are returned directly as the underlying value block; and</li>
 * <li>nested dictionaries are flattened to a single dictionary layer.</li>
 * </ul>
 * Callers should not assume the returned block is a {@link DictionaryBlock}.
 */
public final class DictionaryBlock
        implements Block
{
    private static final int INSTANCE_SIZE = instanceSize(DictionaryBlock.class) + instanceSize(DictionaryId.class);
    private static final int NULL_NOT_FOUND = -1;
    private static final byte SEQUENTIAL_IDS_UNCHECKED = 0;
    private static final byte SEQUENTIAL_IDS = 1;
    private static final byte NON_SEQUENTIAL_IDS = 2;
    private static final int SPARSE_COMPACTION_FACTOR = 64;

    private final int positionCount;
    private final ValueBlock dictionary;
    private final int idsOffset;
    private final int[] ids;
    private final long retainedSizeInBytes;
    private volatile long sizeInBytes = -1;
    private volatile int uniqueIds = -1;
    // SEQUENTIAL_IDS_UNCHECKED means the ids have not been inspected. The computed states are valid
    // independently from uniqueIds because some construction paths know only one fact. countUniqueIds and compact
    // publish uniqueIds before the computed sequential state.
    private volatile byte sequentialIdsState = SEQUENTIAL_IDS_UNCHECKED;
    private final DictionaryId dictionarySourceId;
    private final boolean mayHaveNull;

    public static Block create(int positionCount, Block dictionary, int[] ids)
    {
        return createInternal(0, positionCount, dictionary, ids, randomDictionaryId());
    }

    /**
     * This should not only be used when creating a projection of another dictionary block.
     */
    public static Block createProjectedDictionaryBlock(int positionCount, Block dictionary, int[] ids, DictionaryId dictionarySourceId)
    {
        return createInternal(0, positionCount, dictionary, ids, dictionarySourceId);
    }

    static Block createInternal(int idsOffset, int positionCount, Block dictionary, int[] ids, DictionaryId dictionarySourceId)
    {
        if (dictionary instanceof ValueBlock valueBlock) {
            return createInternal(idsOffset, positionCount, valueBlock, ids, false, SEQUENTIAL_IDS_UNCHECKED, dictionarySourceId);
        }

        // if dictionary is an RLE then this can just be a new RLE
        if (dictionary instanceof RunLengthEncodedBlock rle) {
            return RunLengthEncodedBlock.create(rle.getValue(), positionCount);
        }

        // unwrap dictionary in dictionary
        int[] newIds = new int[positionCount];
        for (int position = 0; position < positionCount; position++) {
            newIds[position] = dictionary.getUnderlyingValuePosition(ids[idsOffset + position]);
        }
        return createInternal(0, positionCount, dictionary.getUnderlyingValueBlock(), newIds, false, SEQUENTIAL_IDS_UNCHECKED, randomDictionaryId());
    }

    private static Block createInternal(int idsOffset, int positionCount, ValueBlock dictionary, int[] ids, boolean dictionaryIsCompacted, byte sequentialIdsState, DictionaryId dictionarySourceId)
    {
        if (positionCount == 0) {
            return dictionary.copyRegion(0, 0);
        }
        if (positionCount == 1) {
            return dictionary.getRegion(ids[idsOffset], 1);
        }

        // A dictionary with a single entry contains the same value at every position.
        if (dictionary.getPositionCount() == 1) {
            return RunLengthEncodedBlock.create(dictionary, positionCount);
        }

        return new DictionaryBlock(idsOffset, positionCount, dictionary, ids, dictionaryIsCompacted, sequentialIdsState, dictionarySourceId);
    }

    private DictionaryBlock(int idsOffset, int positionCount, ValueBlock dictionary, int[] ids, boolean dictionaryIsCompacted, byte sequentialIdsState, DictionaryId dictionarySourceId)
    {
        requireNonNull(dictionary, "dictionary is null");
        requireNonNull(ids, "ids is null");

        if (positionCount < 0) {
            throw new IllegalArgumentException("positionCount is negative");
        }
        if (positionCount < 2) {
            throw new IllegalArgumentException("positionCount must be at least 2");
        }
        if (dictionary.getPositionCount() < 2) {
            throw new IllegalArgumentException("dictionary must have at least 2 positions");
        }

        this.idsOffset = idsOffset;
        if (ids.length - idsOffset < positionCount) {
            throw new IllegalArgumentException("ids length is less than positionCount");
        }

        this.positionCount = positionCount;
        this.dictionary = dictionary;
        this.ids = ids;
        this.dictionarySourceId = requireNonNull(dictionarySourceId, "dictionarySourceId is null");
        this.retainedSizeInBytes = INSTANCE_SIZE + sizeOf(ids);
        this.mayHaveNull = dictionary.mayHaveNull();

        if (dictionaryIsCompacted) {
            this.uniqueIds = dictionary.getPositionCount();
        }

        this.sequentialIdsState = sequentialIdsState;
    }

    public int[] getRawIds()
    {
        return ids;
    }

    public int getRawIdsOffset()
    {
        return idsOffset;
    }

    @Override
    public ValueBlock getSingleValueBlock(int position)
    {
        return dictionary.getSingleValueBlock(getId(position));
    }

    @Override
    public int getPositionCount()
    {
        return positionCount;
    }

    @Override
    public long getSizeInBytes()
    {
        long sizeInBytes = this.sizeInBytes;
        if (sizeInBytes == -1) {
            // size is estimated based on the average dictionary entry size
            double averageEntrySize = dictionary.getSizeInBytes() / (double) dictionary.getPositionCount();
            sizeInBytes = (long) (averageEntrySize * positionCount);
            this.sizeInBytes = sizeInBytes;
        }
        return sizeInBytes;
    }

    private void countUniqueIds()
    {
        int uniqueIds = 0;
        boolean[] used = new boolean[dictionary.getPositionCount()];
        boolean sequentialIds = true;
        int previousPosition = -1;
        for (int i = 0; i < positionCount; i++) {
            int position = ids[idsOffset + i];
            // Avoid branching
            uniqueIds += used[position] ? 0 : 1;
            used[position] = true;
            if (sequentialIds) {
                // this branch is predictable and will switch paths at most once while looping
                sequentialIds = previousPosition < position;
                previousPosition = position;
            }
        }

        this.uniqueIds = uniqueIds;
        this.sequentialIdsState = sequentialIds ? SEQUENTIAL_IDS : NON_SEQUENTIAL_IDS;
    }

    @Override
    public long getRegionSizeInBytes(int positionOffset, int length)
    {
        if (positionOffset == 0 && length == getPositionCount()) {
            // Calculation of getRegionSizeInBytes is expensive in this class.
            // On the other hand, getSizeInBytes result is cached.
            return getSizeInBytes();
        }

        if (length == 0) {
            return 0;
        }
        if (length == 1) {
            return dictionary.getRegionSizeInBytes(getId(positionOffset), 1);
        }

        double averageEntrySize = dictionary.getSizeInBytes() / (double) dictionary.getPositionCount();
        return (long) (averageEntrySize * length);
    }

    @Override
    public long getRetainedSizeInBytes()
    {
        return retainedSizeInBytes + dictionary.getRetainedSizeInBytes();
    }

    @Override
    public long getEstimatedDataSizeForStats(int position)
    {
        return dictionary.getEstimatedDataSizeForStats(getId(position));
    }

    @Override
    public void retainedBytesForEachPart(ObjLongConsumer<Object> consumer)
    {
        consumer.accept(dictionary, dictionary.getRetainedSizeInBytes());
        consumer.accept(ids, sizeOf(ids));
        consumer.accept(this, INSTANCE_SIZE);
    }

    @Override
    public Block copyPositions(int[] positions, int offset, int length)
    {
        checkArrayRange(positions, offset, length);

        if (length <= 1 || uniqueIds == positionCount) {
            // each block position is unique or the dictionary is a nested dictionary block,
            // therefore it makes sense to unwrap this outer dictionary layer directly
            int[] positionsToCopy = new int[length];
            for (int i = 0; i < length; i++) {
                positionsToCopy[i] = getId(positions[offset + i]);
            }
            return dictionary.copyPositions(positionsToCopy, 0, length);
        }

        IntArrayList positionsToCopy = new IntArrayList();
        Int2IntOpenHashMap oldIndexToNewIndex = new Int2IntOpenHashMap(min(length, dictionary.getPositionCount()));
        int[] newIds = new int[length];

        for (int i = 0; i < length; i++) {
            int position = positions[offset + i];
            int oldIndex = getId(position);
            int newId = oldIndexToNewIndex.putIfAbsent(oldIndex, positionsToCopy.size());
            if (newId == -1) {
                newId = positionsToCopy.size();
                positionsToCopy.add(oldIndex);
            }
            newIds[i] = newId;
        }
        ValueBlock compactDictionary = dictionary.copyPositions(positionsToCopy.elements(), 0, positionsToCopy.size());
        if (positionsToCopy.size() == length) {
            // discovered that all positions are unique, so return the unwrapped underlying dictionary directly
            return compactDictionary;
        }
        return createInternal(
                0,
                length,
                compactDictionary,
                newIds,
                true, // new dictionary is compact
                NON_SEQUENTIAL_IDS,
                randomDictionaryId());
    }

    @Override
    public Block getRegion(int positionOffset, int length)
    {
        checkValidRegion(positionCount, positionOffset, length);

        if (length == positionCount) {
            return this;
        }

        return createInternal(idsOffset + positionOffset, length, dictionary, ids, false, SEQUENTIAL_IDS_UNCHECKED, dictionarySourceId);
    }

    @Override
    public Block copyRegion(int position, int length)
    {
        checkValidRegion(positionCount, position, length);
        if (length == 0) {
            // explicit support for case when length == 0 which might otherwise fail
            // on getId(position) if position == positionCount
            return dictionary.copyRegion(0, 0);
        }
        // Avoid repeated volatile reads to the uniqueIds field
        int uniqueIds = this.uniqueIds;
        if (length <= 1 || (uniqueIds == dictionary.getPositionCount() && sequentialIdsState == SEQUENTIAL_IDS)) {
            // copy the contiguous range directly via copyRegion
            return dictionary.copyRegion(getId(position), length);
        }
        if (uniqueIds == positionCount) {
            // each block position is unique or the dictionary is a nested dictionary block,
            // therefore it makes sense to unwrap this outer dictionary layer directly
            return dictionary.copyPositions(ids, idsOffset + position, length);
        }
        int[] newIds = compactArray(ids, idsOffset + position, length);
        if (newIds == ids) {
            return this;
        }
        DictionaryBlock result = (DictionaryBlock) createInternal(
                0,
                length,
                dictionary,
                newIds,
                false,
                SEQUENTIAL_IDS_UNCHECKED,
                randomDictionaryId());
        return result.compact();
    }

    @Override
    public boolean mayHaveNull()
    {
        return mayHaveNull;
    }

    @Override
    public boolean hasNull()
    {
        return mayHaveNull && dictionary.hasNull();
    }

    @Override
    public boolean isNull(int position)
    {
        if (!mayHaveNull()) {
            return false;
        }
        checkValidPosition(position, positionCount);
        return dictionary.isNull(getIdUnchecked(position));
    }

    @Override
    public Block getPositions(int[] positions, int offset, int length)
    {
        checkArrayRange(positions, offset, length);

        int[] newIds = new int[length];
        boolean isCompact = length >= dictionary.getPositionCount() && isCompact();
        boolean[] usedIds = isCompact ? new boolean[dictionary.getPositionCount()] : null;
        int uniqueIds = 0;
        boolean sequentialIds = true;
        int previousId = -1;
        for (int i = 0; i < length; i++) {
            int id = getId(positions[offset + i]);
            newIds[i] = id;
            if (usedIds != null) {
                uniqueIds += usedIds[id] ? 0 : 1;
                usedIds[id] = true;
                if (sequentialIds) {
                    sequentialIds = previousId < id;
                    previousId = id;
                }
            }
        }
        // All positions must have been referenced in order to be compact
        isCompact &= (usedIds != null && usedIds.length == uniqueIds);
        byte sequentialIdsState = SEQUENTIAL_IDS_UNCHECKED;
        if (isCompact) {
            sequentialIdsState = sequentialIds ? SEQUENTIAL_IDS : NON_SEQUENTIAL_IDS;
        }
        Block result = createInternal(0, newIds.length, dictionary, newIds, isCompact, sequentialIdsState, getDictionarySourceId());
        if (result instanceof DictionaryBlock dictionaryBlock && usedIds != null && !isCompact) {
            // resulting dictionary is not compact, but we know the number of unique ids and which positions are used
            dictionaryBlock.uniqueIds = uniqueIds;
        }
        return result;
    }

    @Override
    public Block copyWithAppendedNull()
    {
        int desiredLength = idsOffset + positionCount + 1;
        int[] newIds = Arrays.copyOf(ids, desiredLength);
        ValueBlock newDictionary = dictionary;

        int nullIndex = NULL_NOT_FOUND;

        if (dictionary.mayHaveNull()) {
            int dictionaryPositionCount = dictionary.getPositionCount();
            for (int i = 0; i < dictionaryPositionCount; i++) {
                if (dictionary.isNull(i)) {
                    nullIndex = i;
                    break;
                }
            }
        }

        if (nullIndex == NULL_NOT_FOUND) {
            newIds[idsOffset + positionCount] = dictionary.getPositionCount();
            newDictionary = dictionary.copyWithAppendedNull();
        }
        else {
            newIds[idsOffset + positionCount] = nullIndex;
        }

        boolean compact = isCompact();
        byte sequentialIdsState = SEQUENTIAL_IDS_UNCHECKED;
        if (compact) {
            sequentialIdsState = nullIndex == NULL_NOT_FOUND ? this.sequentialIdsState : NON_SEQUENTIAL_IDS;
        }
        return new DictionaryBlock(idsOffset, positionCount + 1, newDictionary, newIds, compact, sequentialIdsState, getDictionarySourceId());
    }

    @Override
    public String toString()
    {
        StringBuilder sb = new StringBuilder("DictionaryBlock{");
        sb.append("positionCount=").append(getPositionCount());
        sb.append('}');
        return sb.toString();
    }

    @Override
    public ValueBlock getUnderlyingValueBlock()
    {
        return dictionary;
    }

    @Override
    public int getUnderlyingValuePosition(int position)
    {
        return getId(position);
    }

    public ValueBlock getDictionary()
    {
        return dictionary;
    }

    public Block createProjection(Block newDictionary)
    {
        if (newDictionary.getPositionCount() != dictionary.getPositionCount()) {
            throw new IllegalArgumentException("newDictionary must have the same position count");
        }

        if (newDictionary instanceof ValueBlock valueBlock) {
            boolean compact = isCompact();
            return new DictionaryBlock(idsOffset, positionCount, valueBlock, ids, compact, sequentialIdsState, dictionarySourceId);
        }
        if (newDictionary instanceof RunLengthEncodedBlock rle) {
            return RunLengthEncodedBlock.create(rle.getValue(), positionCount);
        }

        // unwrap dictionary in dictionary
        int[] newIds = new int[positionCount];
        for (int position = 0; position < positionCount; position++) {
            newIds[position] = newDictionary.getUnderlyingValuePosition(getIdUnchecked(position));
        }
        return new DictionaryBlock(0, positionCount, newDictionary.getUnderlyingValueBlock(), newIds, false, SEQUENTIAL_IDS_UNCHECKED, randomDictionaryId());
    }

    private boolean isSequentialIds()
    {
        byte sequentialIdsState = this.sequentialIdsState;
        if (sequentialIdsState == SEQUENTIAL_IDS_UNCHECKED) {
            countUniqueIds();
            sequentialIdsState = this.sequentialIdsState;
        }

        return sequentialIdsState == SEQUENTIAL_IDS;
    }

    public int getId(int position)
    {
        checkValidPosition(position, positionCount);
        return getIdUnchecked(position);
    }

    private int getIdUnchecked(int position)
    {
        return ids[position + idsOffset];
    }

    public DictionaryId getDictionarySourceId()
    {
        return dictionarySourceId;
    }

    public boolean isCompact()
    {
        if (positionCount < dictionary.getPositionCount()) {
            return false;
        }
        if (uniqueIds == -1) {
            countUniqueIds();
        }
        return uniqueIds == dictionary.getPositionCount();
    }

    /**
     * Returns this block, or its dictionary when the ids are the identity, if every dictionary entry is referenced;
     * otherwise returns a block over only the referenced entries.
     */
    public Block compact()
    {
        RemappedIds remapped = remapForCompaction();
        if (remapped == null) {
            if (isSequentialIds()) {
                return dictionary;
            }
            return this;
        }

        try {
            // copy positions even for a prefix, because copying a region of a row, array or map block leaves its nested
            // dictionary blocks in a different form than copying positions does, which would change the serialized block
            ValueBlock compactDictionary = dictionary.copyPositions(remapped.dictionaryPositionsToCopy(), 0, remapped.referencedEntryCount());
            if (remapped.referencedEntryCount() == positionCount) {
                return compactDictionary;
            }
            int[] newIds = remapped.newIds();
            if (newIds == null) {
                // the referenced entries are a prefix of the dictionary, so the ids are unchanged
                newIds = compactArray(ids, idsOffset, positionCount);
            }

            return createInternal(
                    0,
                    positionCount,
                    compactDictionary,
                    newIds,
                    true,
                    NON_SEQUENTIAL_IDS,
                    randomDictionaryId());
        }
        catch (UnsupportedOperationException e) {
            // ignore if copy positions is not supported for the dictionary block
            return this;
        }
    }

    /**
     * Compact the dictionary down to only the used positions for a set of
     * blocks that share a dictionary source id and position count, or throw
     * {@link IllegalArgumentException}. If any block differs from the first in
     * dictionary size or ids, every block is compacted independently.
     */
    public static List<? extends Block> compactRelatedBlocks(List<DictionaryBlock> blocks)
    {
        DictionaryBlock firstDictionaryBlock = blocks.get(0);
        if (blocks.size() == 1) {
            List<Block> outputBlocks = new ArrayList<>(1);
            outputBlocks.add(firstDictionaryBlock.compact());
            return outputBlocks;
        }

        boolean compactTogether = true;
        for (int i = 1; i < blocks.size(); i++) {
            DictionaryBlock dictionaryBlock = blocks.get(i);
            if (!firstDictionaryBlock.getDictionarySourceId().equals(dictionaryBlock.getDictionarySourceId())) {
                throw new IllegalArgumentException("dictionarySourceIds must be the same");
            }
            if (dictionaryBlock.getPositionCount() != firstDictionaryBlock.getPositionCount()) {
                throw new IllegalArgumentException("blocks must have the same position count");
            }
            // getRegion, getPositions and copyWithAppendedNull keep the source id but can change the ids or the dictionary.
            compactTogether = compactTogether && firstDictionaryBlock.hasSameMapping(dictionaryBlock);
        }

        if (!compactTogether) {
            List<Block> outputBlocks = new ArrayList<>(blocks.size());
            for (DictionaryBlock dictionaryBlock : blocks) {
                outputBlocks.add(dictionaryBlock.compact());
            }
            return outputBlocks;
        }

        RemappedIds remapped = firstDictionaryBlock.remapForCompaction();
        if (remapped == null) {
            if (firstDictionaryBlock.isSequentialIds()) {
                List<Block> outputBlocks = new ArrayList<>(blocks.size());
                for (DictionaryBlock dictionaryBlock : blocks) {
                    outputBlocks.add(dictionaryBlock.getDictionary());
                }
                return outputBlocks;
            }
            return blocks;
        }

        int positionCount = firstDictionaryBlock.getPositionCount();
        int referencedEntryCount = remapped.referencedEntryCount();
        int[] dictionaryPositionsToCopy = remapped.dictionaryPositionsToCopy();
        boolean isIdentity = referencedEntryCount == positionCount;
        int[] newIds = null;
        if (!isIdentity) {
            newIds = remapped.newIds();
            if (newIds == null) {
                // the referenced entries are a prefix of the dictionary, so the ids are unchanged
                newIds = compactArray(firstDictionaryBlock.ids, firstDictionaryBlock.idsOffset, positionCount);
            }
        }

        List<Block> outputBlocks = new ArrayList<>(blocks.size());
        DictionaryId newDictionaryId = randomDictionaryId();
        for (DictionaryBlock dictionaryBlock : blocks) {
            try {
                ValueBlock compactDictionary = dictionaryBlock.getDictionary().copyPositions(dictionaryPositionsToCopy, 0, referencedEntryCount);
                if (isIdentity) {
                    outputBlocks.add(compactDictionary);
                }
                else {
                    outputBlocks.add(createInternal(
                            0,
                            positionCount,
                            compactDictionary,
                            newIds,
                            true,
                            NON_SEQUENTIAL_IDS,
                            newDictionaryId));
                }
            }
            catch (UnsupportedOperationException e) {
                // ignore if copy positions is not supported for the dictionary
                outputBlocks.add(dictionaryBlock);
            }
        }
        return outputBlocks;
    }

    @Nullable
    private RemappedIds remapForCompaction()
    {
        int dictionarySize = dictionary.getPositionCount();
        if (uniqueIds == dictionarySize) {
            return null;
        }

        // starting at index 0, while no id is more than one past the largest id before it, each id is its own new index, so
        // the referenced entries are a prefix of the dictionary and the ids need no remapping
        int referencedEntryCount = 0;
        int position = 0;
        for (; position < positionCount && referencedEntryCount < dictionarySize; position++) {
            int dictionaryIndex = ids[idsOffset + position];
            if (dictionaryIndex > referencedEntryCount || dictionaryIndex < 0) {
                break;
            }
            referencedEntryCount += dictionaryIndex == referencedEntryCount ? 1 : 0;
        }

        if (referencedEntryCount == dictionarySize) {
            // entire dictionary is referenced, which takes at least dictionarySize positions, and every id after those
            // repeats an entry, so the ids are sequential only when they are exactly the identity
            boolean sequentialIds = positionCount == dictionarySize;
            // publish uniqueIds before the sequential state, as countUniqueIds does
            this.uniqueIds = dictionarySize;
            this.sequentialIdsState = sequentialIds ? SEQUENTIAL_IDS : NON_SEQUENTIAL_IDS;
            return null;
        }

        if (position == positionCount) {
            // the ids reference only the first referencedEntryCount entries, and they are sequential only if each was a new entry
            this.uniqueIds = referencedEntryCount;
            this.sequentialIdsState = referencedEntryCount == positionCount ? SEQUENTIAL_IDS : NON_SEQUENTIAL_IDS;
            int[] dictionaryPositionsToCopy = new int[referencedEntryCount];
            for (int i = 0; i < referencedEntryCount; i++) {
                dictionaryPositionsToCopy[i] = i;
            }
            return new RemappedIds(dictionaryPositionsToCopy, referencedEntryCount, null);
        }

        if (positionCount <= dictionarySize / SPARSE_COMPACTION_FACTOR) {
            return remapSparse(dictionarySize);
        }

        return remapDense(dictionarySize);
    }

    private RemappedIds remapSparse(int dictionarySize)
    {
        int[] dictionaryPositionsToCopy = new int[positionCount];
        Int2IntOpenHashMap remapIndex = new Int2IntOpenHashMap(positionCount);
        int[] newIds = new int[positionCount];
        int referencedEntryCount = 0;
        for (int i = 0; i < positionCount; i++) {
            int dictionaryIndex = ids[idsOffset + i];
            if (dictionaryIndex < 0 || dictionaryIndex >= dictionarySize) {
                throw new ArrayIndexOutOfBoundsException(dictionaryIndex);
            }
            int newId = remapIndex.putIfAbsent(dictionaryIndex, referencedEntryCount);
            if (newId == Int2IntOpenHashMap.DEFAULT_RETURN_VALUE) {
                newId = referencedEntryCount;
                dictionaryPositionsToCopy[referencedEntryCount] = dictionaryIndex;
                referencedEntryCount++;
            }
            newIds[i] = newId;
        }
        this.uniqueIds = referencedEntryCount;
        return new RemappedIds(dictionaryPositionsToCopy, referencedEntryCount, newIds);
    }

    @Nullable
    private RemappedIds remapDense(int dictionarySize)
    {
        // in one pass over all ids from position 0, determine which dictionary entries are referenced, build a reindex
        // for them, and remap the ids
        int[] dictionaryPositionsToCopy = new int[min(dictionarySize, positionCount)];
        // each entry holds its new index plus one, so zero means unreferenced
        int[] remapIndex = new int[dictionarySize];
        int[] newIds = new int[positionCount];
        int referencedEntryCount = 0;
        for (int i = 0; i < positionCount; i++) {
            int dictionaryIndex = ids[idsOffset + i];
            int newIdPlusOne = remapIndex[dictionaryIndex];
            if (newIdPlusOne == 0) {
                dictionaryPositionsToCopy[referencedEntryCount] = dictionaryIndex;
                referencedEntryCount++;
                if (referencedEntryCount == dictionarySize) {
                    // not sequential: the only increasing ids that reference every entry are the identity, which the prefix loop handles
                    this.uniqueIds = dictionarySize;
                    this.sequentialIdsState = NON_SEQUENTIAL_IDS;
                    return null;
                }
                newIdPlusOne = referencedEntryCount;
                remapIndex[dictionaryIndex] = newIdPlusOne;
            }
            newIds[i] = newIdPlusOne - 1;
        }
        this.uniqueIds = referencedEntryCount;
        return new RemappedIds(dictionaryPositionsToCopy, referencedEntryCount, newIds);
    }

    private boolean hasSameMapping(DictionaryBlock other)
    {
        if (dictionary.getPositionCount() != other.dictionary.getPositionCount()) {
            return false;
        }
        if (ids == other.ids && idsOffset == other.idsOffset) {
            return true;
        }
        return Arrays.equals(
                ids,
                idsOffset,
                idsOffset + positionCount,
                other.ids,
                other.idsOffset,
                other.idsOffset + positionCount);
    }

    private static final class RemappedIds
    {
        private final int[] dictionaryPositionsToCopy;
        private final int referencedEntryCount;
        @Nullable
        private final int[] newIds;

        RemappedIds(int[] dictionaryPositionsToCopy, int referencedEntryCount, @Nullable int[] newIds)
        {
            this.dictionaryPositionsToCopy = dictionaryPositionsToCopy;
            this.referencedEntryCount = referencedEntryCount;
            this.newIds = newIds;
        }

        int[] dictionaryPositionsToCopy()
        {
            return dictionaryPositionsToCopy;
        }

        int referencedEntryCount()
        {
            return referencedEntryCount;
        }

        @Nullable
        int[] newIds()
        {
            return newIds;
        }
    }
}
