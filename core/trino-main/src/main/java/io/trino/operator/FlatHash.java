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
import io.trino.spi.BlocksHash;
import io.trino.spi.PageBuilder;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.Arrays;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.airlift.slice.SizeOf.sizeOfLongArray;
import static io.trino.operator.AppendOnlyVariableWidthData.getChunkOffset;
import static io.trino.spi.StandardErrorCode.GENERIC_INSUFFICIENT_RESOURCES;
import static it.unimi.dsi.fastutil.HashCommon.mix;
import static it.unimi.dsi.fastutil.HashCommon.nextPowerOfTwo;
import static java.lang.Math.addExact;
import static java.lang.Math.ceilDiv;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.lang.Math.multiplyExact;
import static java.lang.Math.toIntExact;
import static java.nio.ByteOrder.LITTLE_ENDIAN;
import static java.util.Objects.checkFromIndexSize;
import static java.util.Objects.requireNonNull;

public final class FlatHash
        implements BlocksHash
{
    private static final int INSTANCE_SIZE = instanceSize(FlatHash.class);

    private static final int MIN_CAPACITY = 16;
    private static final int MAX_CAPACITY = 1 << 30;

    // The directory is split into buckets of 8 slots, and a probe tests a whole bucket at once. Each bucket is 5 longs: one
    // long with a control byte for each slot, slot 0 in the lowest byte, then four longs with two int group ids each, the
    // even slot in the low half. A control byte is zero when the slot is empty, and otherwise has the high bit set above
    // the low 7 bits of the mixed hash. A zeroed directory is empty.
    private static final int SLOTS_PER_BUCKET_SHIFT = 3;
    private static final int SLOTS_PER_BUCKET = 1 << SLOTS_PER_BUCKET_SHIFT;
    private static final int LONGS_PER_BUCKET = 5;
    private static final int CONTROL_HASH_BITS = 7;
    private static final long CONTROL_HIGH_BITS = 0x80_80_80_80_80_80_80_80L;
    private static final long CONTROL_LOW_BITS = 0x01_01_01_01_01_01_01_01L;

    // The positions to probe together in a large table: enough for many cache misses to overlap, and few enough that what they
    // load is still in the L1 cache when the batch ends.
    private static final int LARGE_TABLE_BATCH_SIZE = 128;
    // about the L2 cache of a core, beyond which most probes miss it on the directory and again on the record
    private static final long MAX_SMALL_TABLE_BYTES = 1024 * 1024;
    private static final int NO_GROUP = -1;

    private static final VarHandle LONG_HANDLE = MethodHandles.byteArrayViewVarHandle(long[].class, LITTLE_ENDIAN);

    private final FlatHashStrategy flatHashStrategy;
    private final AppendOnlyVariableWidthData variableWidthData;
    private final FixedSizeRecords records;
    private final UpdateMemory checkMemoryReservation;

    private final boolean cacheHashValue;
    private final boolean usesSharedPointer;
    private final int variableWidthOffset;
    private final int fixedValueOffset;

    private long[] directory;
    // For each slab of records, the variable width chunk that was open before its first record was added. The records of a
    // slab have no data in earlier chunks. Null when there is no variable width data.
    private int[] slabFirstChunks;
    // reusable array for the group id of each position in a batch, or null until the table is large
    private int[] batchGroupIds;

    private long temporaryRehashRetainedSize;
    private int capacity;
    private int bucketMask;
    private int nextGroupId;
    private int maxFill;

    public FlatHash(FlatHashStrategy flatHashStrategy, boolean cacheHashValue, int expectedSize, UpdateMemory checkMemoryReservation)
    {
        this.flatHashStrategy = requireNonNull(flatHashStrategy, "flatHashStrategy is null");
        // every column takes at least one byte
        checkArgument(flatHashStrategy.getTotalFlatFixedLength() > 0, "flatHashStrategy has no columns");
        this.checkMemoryReservation = requireNonNull(checkMemoryReservation, "checkMemoryReservation is null");
        boolean hasVariableData = flatHashStrategy.usesVariableWidthData();
        this.variableWidthData = hasVariableData ? new AppendOnlyVariableWidthData() : null;
        this.cacheHashValue = cacheHashValue;
        this.usesSharedPointer = flatHashStrategy.usesSharedPointer();

        // the record is laid out as follows:
        // 1. optional raw hash (long)
        // 2. optional variable width pointer (int chunkIndex, int chunkOffset), shared by all variable width types that are
        //    not a FlatStringSlot
        // 3. fixed data for each type; in a key with few varchar or varbinary columns, each of them is a FlatStringSlot with
        //    its own pointer, and otherwise a FlatStringLength
        this.variableWidthOffset = cacheHashValue ? Long.BYTES : 0;
        this.fixedValueOffset = variableWidthOffset + (usesSharedPointer ? AppendOnlyVariableWidthData.POINTER_SIZE : 0);
        this.records = new FixedSizeRecords(fixedValueOffset + flatHashStrategy.getTotalFlatFixedLength());
        this.slabFirstChunks = hasVariableData ? new int[1] : null;

        this.capacity = computeCapacity(requiredCapacity(expectedSize), MIN_CAPACITY);
        this.bucketMask = calculateBucketMask(capacity);
        this.maxFill = calculateMaxFill(capacity);

        this.directory = new long[directoryLength(capacity)];
    }

    public FlatHash(FlatHash other)
    {
        this.flatHashStrategy = other.flatHashStrategy;
        this.checkMemoryReservation = other.checkMemoryReservation;
        this.variableWidthData = other.variableWidthData == null ? null : new AppendOnlyVariableWidthData(other.variableWidthData);
        this.records = other.records.copy();
        this.slabFirstChunks = other.slabFirstChunks == null ? null : other.slabFirstChunks.clone();
        this.cacheHashValue = other.cacheHashValue;
        this.usesSharedPointer = other.usesSharedPointer;
        this.variableWidthOffset = other.variableWidthOffset;
        this.fixedValueOffset = other.fixedValueOffset;
        this.capacity = other.capacity;
        this.bucketMask = other.bucketMask;
        this.nextGroupId = other.nextGroupId;
        this.maxFill = other.maxFill;
        this.directory = other.directory == null ? null : Arrays.copyOf(other.directory, other.directory.length);
        this.batchGroupIds = other.batchGroupIds == null ? null : Arrays.copyOf(other.batchGroupIds, other.batchGroupIds.length);
    }

    @Override
    public long getEstimatedSize()
    {
        return sumExact(
                INSTANCE_SIZE,
                records.retainedSizeInBytes(),
                sizeOf(slabFirstChunks),
                variableWidthData == null ? 0 : variableWidthData.getRetainedSizeBytes(),
                getInputOnlySizeInBytes());
    }

    /**
     * The part of {@link #getEstimatedSize()} that {@link #startReleasingOutput()} frees.
     */
    public long getInputOnlySizeInBytes()
    {
        return sizeOf(directory) + sizeOf(batchGroupIds) + temporaryRehashRetainedSize;
    }

    /**
     * Whether the table has outgrown the cache, so that {@link #putBatchIfAbsent} is faster than one probe after the other.
     */
    private boolean isLarge()
    {
        return getEstimatedSize() > MAX_SMALL_TABLE_BYTES;
    }

    @VisibleForTesting
    boolean hasProbedInBatches()
    {
        return batchGroupIds != null;
    }

    public int size()
    {
        return nextGroupId;
    }

    public int getCapacity()
    {
        return capacity;
    }

    /**
     * Releases memory associated with the hash table which is no longer necessary to produce output. Subsequent
     * calls to insert new elements are rejected, and calls to {@link FlatHash#appendTo(int, int, PageBuilder, BlockBuilder[])} will
     * incrementally release memory associated with prior groupId values assuming that the caller will only call into
     * the method to produce output in a sequential fashion.
     */
    public void startReleasingOutput()
    {
        checkState(!isReleasingOutput(), "already releasing output");
        directory = null;
        batchGroupIds = null;
        // a refused rehash leaves a reservation, and output never grows the hash
        temporaryRehashRetainedSize = 0;
    }

    private boolean isReleasingOutput()
    {
        return directory == null;
    }

    public long hashPosition(int groupId)
    {
        if (groupId < 0 || groupId >= nextGroupId) {
            throw new IllegalArgumentException("groupId out of range: " + groupId);
        }
        byte[] slab = records.slab(groupId);
        int fixedRecordOffset = records.offset(groupId);
        checkState(!isReleasingOutput() || slab != null, "groupId already released");
        if (cacheHashValue) {
            return (long) LONG_HANDLE.get(slab, fixedRecordOffset);
        }
        byte[] variableWidthChunk = null;
        int variableChunkOffset = 0;
        if (usesSharedPointer) {
            variableWidthChunk = variableWidthData.getChunk(slab, fixedRecordOffset + variableWidthOffset);
            variableChunkOffset = getChunkOffset(slab, fixedRecordOffset + variableWidthOffset);
        }
        return flatHashStrategy.hash(slab, fixedRecordOffset + fixedValueOffset, variableWidthData, variableWidthChunk, variableChunkOffset);
    }

    /**
     * Appends the values of up to {@code count} consecutive groups, and returns the number of groups appended. If any value varies in
     * size, this stops after the group that fills the page, and otherwise it appends all groups.
     *
     * @param blockBuilders the builders of the page for the values
     */
    public int appendTo(int startGroupId, int count, PageBuilder pageBuilder, BlockBuilder[] blockBuilders)
    {
        checkFromIndexSize(startGroupId, count, nextGroupId);

        int shift = records.shift();
        int endGroupId = startGroupId + count;
        int groupId = startGroupId;
        while (groupId < endGroupId) {
            int slabIndex = groupId >>> shift;
            int slabEndGroupId = min(endGroupId, (slabIndex + 1) << shift);
            int recordOffset = records.offset(groupId);
            // every record in the previous slab was read before the first record of a slab
            if (isReleasingOutput() && recordOffset == 0 && slabIndex > 0) {
                releaseRecordsBefore(slabIndex);
            }
            groupId += appendRecordsTo(records.slab(groupId), recordOffset, slabEndGroupId - groupId, pageBuilder, blockBuilders);
            if (variableWidthData != null && pageBuilder.isFull()) {
                break;
            }
        }
        return groupId - startGroupId;
    }

    private void releaseRecordsBefore(int slabIndex)
    {
        records.releaseSlab(slabIndex - 1);
        if (variableWidthData != null) {
            variableWidthData.freeChunksBefore(slabFirstChunks[slabIndex]);
        }
    }

    private int appendRecordsTo(byte[] slab, int recordOffset, int count, PageBuilder pageBuilder, BlockBuilder[] blockBuilders)
    {
        FlatHashStrategy flatHashStrategy = this.flatHashStrategy;
        AppendOnlyVariableWidthData variableWidthData = this.variableWidthData;
        boolean usesSharedPointer = this.usesSharedPointer;
        int variableWidthOffset = this.variableWidthOffset;
        int fixedValueOffset = this.fixedValueOffset;
        int recordSize = records.recordSize();

        byte[] variableWidthChunk = null;
        int variableChunkOffset = 0;
        for (int i = 0; i < count; i++) {
            if (usesSharedPointer) {
                variableWidthChunk = variableWidthData.getChunk(slab, recordOffset + variableWidthOffset);
                variableChunkOffset = getChunkOffset(slab, recordOffset + variableWidthOffset);
            }
            flatHashStrategy.readFlat(
                    slab,
                    recordOffset + fixedValueOffset,
                    variableWidthData,
                    variableWidthChunk,
                    variableChunkOffset,
                    blockBuilders);
            if (variableWidthData != null && pageBuilder.isFull()) {
                return i + 1;
            }
            recordOffset += recordSize;
        }
        return count;
    }

    /**
     * Several threads may look up concurrently while no thread inserts, so a lookup must not write to this object.
     */
    @Override
    public int getIfPresent(Block[] blocks, int position)
    {
        checkState(!isReleasingOutput(), "already releasing output");
        long hash = flatHashStrategy.hash(blocks, position);
        int groupIdOrEmptySlot = findGroupIdOrEmptySlot(directory, bucketMask, blocks, position, hash, mix(hash));
        return groupIdOrEmptySlot >= 0 ? groupIdOrEmptySlot : -1;
    }

    @Override
    public int putIfAbsent(Block[] blocks, int position)
    {
        checkState(!isReleasingOutput(), "already releasing output");
        long hash = flatHashStrategy.hash(blocks, position);
        int groupId = putIfAbsent(directory, bucketMask, blocks, position, hash);
        if (nextGroupId >= maxFill) {
            rehash(computeCapacity(capacity * 2L, capacity * 2L));
        }
        return groupId;
    }

    /**
     * Inserts the values in {@code length} positions starting at {@code offset}, and writes the group id of each
     * position to the same position in {@code groupIds}. The hash of position {@code offset + i} is {@code hashes[i]}.
     * The caller must have ensured capacity for {@code length} new groups.
     */
    public void putIfAbsent(Block[] blocks, int offset, int length, long[] hashes, int[] groupIds)
    {
        checkInput(blocks, offset, length, hashes);
        checkFromIndexSize(offset, length, groupIds.length);
        checkAvailableCapacity(length);
        if (isLarge()) {
            for (int start = 0; start < length; start += LARGE_TABLE_BATCH_SIZE) {
                int batchSize = min(LARGE_TABLE_BATCH_SIZE, length - start);
                System.arraycopy(putBatchIfAbsent(blocks, offset + start, batchSize, hashes, start), 0, groupIds, offset + start, batchSize);
            }
            return;
        }
        long[] directory = this.directory;
        int bucketMask = this.bucketMask;
        for (int i = 0; i < length; i++) {
            groupIds[offset + i] = putIfAbsent(directory, bucketMask, blocks, offset + i, hashes[i]);
        }
    }

    /**
     * Same as {@link #putIfAbsent(Block[], int, int, long[], int[])} for a caller that does not need the group ids.
     */
    public void putIfAbsent(Block[] blocks, int offset, int length, long[] hashes)
    {
        checkInput(blocks, offset, length, hashes);
        checkAvailableCapacity(length);
        if (isLarge()) {
            for (int start = 0; start < length; start += LARGE_TABLE_BATCH_SIZE) {
                putBatchIfAbsent(blocks, offset + start, min(LARGE_TABLE_BATCH_SIZE, length - start), hashes, start);
            }
            return;
        }
        long[] directory = this.directory;
        int bucketMask = this.bucketMask;
        for (int i = 0; i < length; i++) {
            putIfAbsent(directory, bucketMask, blocks, offset + i, hashes[i]);
        }
    }

    /**
     * Inserts a batch of at most {@link #LARGE_TABLE_BATCH_SIZE} positions in short passes over all of them, so that the
     * cache misses of many positions overlap. One full probe after the other would wait for the directory and then for the
     * record of each position. The first pass takes a candidate group for each position from the directory. The second
     * rejects the candidates whose cached hash does not match or, without cached hashes, whose values do not match. The
     * last pass compares the values of the candidates that passed on their hash, and probes for every position still
     * without a group. It reads the current directory, so it finds the groups that earlier positions of the batch have
     * added. A candidate that matches stays right, because the table has one group for each value and never changes it.
     *
     * @param hashesOffset the index of the hash of position {@code offset}
     * @return the group id of each position of the batch, in an array that the next batch overwrites
     */
    private int[] putBatchIfAbsent(Block[] blocks, int offset, int length, long[] hashes, int hashesOffset)
    {
        if (batchGroupIds == null) {
            batchGroupIds = new int[LARGE_TABLE_BATCH_SIZE];
        }
        int[] groupIds = batchGroupIds;
        findCandidates(hashes, hashesOffset, length, groupIds);
        boolean cacheHashValue = this.cacheHashValue;
        if (cacheHashValue) {
            rejectMismatchedHashes(hashes, hashesOffset, length, groupIds);
        }
        else {
            rejectMismatchedValues(blocks, offset, length, hashes, hashesOffset, groupIds);
        }

        long[] directory = this.directory;
        int bucketMask = this.bucketMask;
        for (int i = 0; i < length; i++) {
            int groupId = groupIds[i];
            // without a cached hash, the previous pass has compared the values
            if (groupId == NO_GROUP || (cacheHashValue && !valueIdentical(groupId, blocks, offset + i, hashes[hashesOffset + i]))) {
                groupIds[i] = putIfAbsent(directory, bucketMask, blocks, offset + i, hashes[hashesOffset + i]);
            }
        }
        return groupIds;
    }

    /**
     * Writes the group id in the first matching slot of each hash's home bucket, which is nearly always the group of the value
     * if the table has one, or {@link #NO_GROUP}.
     */
    private void findCandidates(long[] hashes, int hashesOffset, int length, int[] candidates)
    {
        long[] directory = this.directory;
        int bucketMask = this.bucketMask;
        for (int i = 0; i < length; i++) {
            long mixedHash = mix(hashes[hashesOffset + i]);
            int bucketStart = homeBucket(mixedHash, bucketMask) * LONGS_PER_BUCKET;
            long matches = match(directory[bucketStart], controlByte(mixedHash) * CONTROL_LOW_BITS);
            // Without a match, this reads slot 0. The group id is read before the test for a match, because a mispredicted
            // branch would hold up the loads of the next positions until the control bytes arrive.
            int slotInBucket = (Long.numberOfTrailingZeros(matches) >>> 3) & (SLOTS_PER_BUCKET - 1);
            int groupId = getGroupId(directory, bucketStart, slotInBucket);
            candidates[i] = matches == 0 ? NO_GROUP : groupId;
        }
    }

    private void rejectMismatchedHashes(long[] hashes, int hashesOffset, int length, int[] candidates)
    {
        byte[][] slabs = records.slabs();
        int shift = records.shift();
        int slabMask = records.mask();
        int recordSize = records.recordSize();
        for (int i = 0; i < length; i++) {
            int groupId = candidates[i];
            if (groupId != NO_GROUP && hashes[hashesOffset + i] != (long) LONG_HANDLE.get(slabs[groupId >>> shift], (groupId & slabMask) * recordSize)) {
                candidates[i] = NO_GROUP;
            }
        }
    }

    private void rejectMismatchedValues(Block[] blocks, int offset, int length, long[] hashes, int hashesOffset, int[] candidates)
    {
        for (int i = 0; i < length; i++) {
            int groupId = candidates[i];
            if (groupId != NO_GROUP && !valueIdentical(groupId, blocks, offset + i, hashes[hashesOffset + i])) {
                candidates[i] = NO_GROUP;
            }
        }
    }

    private void checkInput(Block[] blocks, int offset, int length, long[] hashes)
    {
        checkState(!isReleasingOutput(), "already releasing output");
        checkFromIndexSize(offset, length, blocks[0].getPositionCount());
        checkArgument(length <= hashes.length, "%s hashes for %s positions", hashes.length, length);
    }

    private void checkAvailableCapacity(int batchSize)
    {
        checkState((long) nextGroupId + batchSize < maxFill, "capacity is not available for %s positions", batchSize);
    }

    private int putIfAbsent(long[] directory, int bucketMask, Block[] blocks, int position, long hash)
    {
        long mixedHash = mix(hash);
        int groupIdOrEmptySlot = findGroupIdOrEmptySlot(directory, bucketMask, blocks, position, hash, mixedHash);
        if (groupIdOrEmptySlot >= 0) {
            return groupIdOrEmptySlot;
        }
        int groupId = addNewGroup(blocks, position, hash);
        setSlot(directory, ~groupIdOrEmptySlot, mixedHash, groupId);
        return groupId;
    }

    /**
     * Returns the group id of the value, or when it is absent, the bitwise complement of the empty slot to insert it in.
     */
    private int findGroupIdOrEmptySlot(long[] directory, int bucketMask, Block[] blocks, int position, long hash, long mixedHash)
    {
        long repeatedControl = controlByte(mixedHash) * CONTROL_LOW_BITS;
        int bucket = homeBucket(mixedHash, bucketMask);
        // advancing by 1, 2, 3, ... buckets visits every bucket, because the number of buckets is a power of two
        for (int step = 1; ; step++) {
            int bucketStart = bucket * LONGS_PER_BUCKET;
            long control = directory[bucketStart];

            // The borrow of the subtraction in match can also mark a slot above a true match, which valueIdentical rejects.
            // It never marks an empty slot.
            long matches = match(control, repeatedControl);
            while (matches != 0) {
                int slotInBucket = Long.numberOfTrailingZeros(matches) >>> 3;
                int groupId = getGroupId(directory, bucketStart, slotInBucket);
                if (valueIdentical(groupId, blocks, position, hash)) {
                    return groupId;
                }
                matches &= matches - 1;
            }

            long empty = matchEmpty(control);
            if (empty != 0) {
                return ~((bucket << SLOTS_PER_BUCKET_SHIFT) + (Long.numberOfTrailingZeros(empty) >>> 3));
            }
            bucket = (bucket + step) & bucketMask;
        }
    }

    private static int findEmptySlot(long[] directory, int bucketMask, long mixedHash)
    {
        int bucket = homeBucket(mixedHash, bucketMask);
        for (int step = 1; ; step++) {
            long empty = matchEmpty(directory[bucket * LONGS_PER_BUCKET]);
            if (empty != 0) {
                return (bucket << SLOTS_PER_BUCKET_SHIFT) + (Long.numberOfTrailingZeros(empty) >>> 3);
            }
            bucket = (bucket + step) & bucketMask;
        }
    }

    /**
     * Fills an empty slot.
     */
    private static void setSlot(long[] directory, int slot, long mixedHash, int groupId)
    {
        int bucketStart = (slot >>> SLOTS_PER_BUCKET_SHIFT) * LONGS_PER_BUCKET;
        int slotInBucket = slot & (SLOTS_PER_BUCKET - 1);
        directory[bucketStart] |= controlByte(mixedHash) << (slotInBucket << 3);
        directory[bucketStart + 1 + (slotInBucket >>> 1)] |= (long) groupId << groupIdShift(slotInBucket);
    }

    private static int getGroupId(long[] directory, int bucketStart, int slotInBucket)
    {
        return (int) (directory[bucketStart + 1 + (slotInBucket >>> 1)] >>> groupIdShift(slotInBucket));
    }

    private static int groupIdShift(int slotInBucket)
    {
        return (slotInBucket & 1) << 5;
    }

    // The home bucket and the control byte come from the mixed hash. The raw hashes of small whole numbers stored as doubles,
    // for example, share their low bits, and a fold to 32 bits would repeat the bits that partition exchanges.
    private static int homeBucket(long mixedHash, int bucketMask)
    {
        return (int) (mixedHash >>> CONTROL_HASH_BITS) & bucketMask;
    }

    private static long controlByte(long mixedHash)
    {
        return (mixedHash & 0x7F) | 0x80;
    }

    private int addNewGroup(Block[] blocks, int position, long hash)
    {
        int groupId = records.appendRow();
        nextGroupId = groupId + 1;
        byte[] slab = records.slab(groupId);
        int fixedRecordOffset = records.offset(groupId);

        if (cacheHashValue) {
            LONG_HANDLE.set(slab, fixedRecordOffset, hash);
        }

        if (variableWidthData != null && fixedRecordOffset == 0) {
            recordSlabFirstChunk(groupId >>> records.shift());
        }

        byte[] variableWidthChunk = null;
        int variableWidthChunkOffset = 0;
        if (usesSharedPointer) {
            int variableWidthSize = flatHashStrategy.getTotalVariableWidth(blocks, position);
            variableWidthChunk = variableWidthData.allocate(slab, fixedRecordOffset + variableWidthOffset, variableWidthSize);
            variableWidthChunkOffset = getChunkOffset(slab, fixedRecordOffset + variableWidthOffset);
        }

        flatHashStrategy.writeFlat(
                blocks,
                position,
                slab,
                fixedRecordOffset + fixedValueOffset,
                variableWidthData,
                variableWidthChunk,
                variableWidthChunkOffset);

        return groupId;
    }

    private void recordSlabFirstChunk(int slabIndex)
    {
        if (slabIndex == slabFirstChunks.length) {
            slabFirstChunks = Arrays.copyOf(slabFirstChunks, slabFirstChunks.length * 2);
        }
        slabFirstChunks[slabIndex] = variableWidthData.openChunkIndex();
    }

    /**
     * Makes room for {@code batchSize} new groups, so that inserting them does not rehash. Returns false if the memory to
     * do so is not available.
     */
    public boolean ensureAvailableCapacity(int batchSize)
    {
        checkState(!isReleasingOutput(), "already releasing output");
        long requiredSize = (long) nextGroupId + batchSize;
        if (requiredSize >= maxFill) {
            return tryRehash(requiredCapacity(requiredSize));
        }
        return true;
    }

    /**
     * See {@link GroupByHash#getMaxGrowthSizeInBytes}.
     */
    public long getMaxGrowthSizeInBytes(int newGroups)
    {
        long growth = records.getMaxGrowthSizeInBytes(newGroups);
        long requiredSize = (long) nextGroupId + newGroups;
        if (requiredSize < maxFill) {
            return growth;
        }
        int newCapacity = toIntExact(min(MAX_CAPACITY, max(capacity * 2L, nextPowerOfTwo(requiredCapacity(requiredSize)))));
        // the last rehash may read a directory that is larger than the current one, up to half of the new one
        return growth +
                sizeOfLongArray(directoryLength(newCapacity)) +
                sizeOfLongArray(directoryLength(newCapacity / 2)) -
                sizeOfLongArray(directoryLength(capacity));
    }

    private boolean tryRehash(long requiredCapacity)
    {
        int newCapacity = computeCapacity(requiredCapacity, capacity * 2L);
        temporaryRehashRetainedSize = sizeOfLongArray(directoryLength(newCapacity));
        if (!checkMemoryReservation.update()) {
            return false;
        }

        rehash(newCapacity);
        return true;
    }

    private void rehash(int newCapacity)
    {
        capacity = newCapacity;
        maxFill = calculateMaxFill(capacity);
        bucketMask = calculateBucketMask(capacity);

        // Construct the new directory
        long[] newDirectory = new long[directoryLength(capacity)];
        for (int groupId = 0; groupId < nextGroupId; groupId++) {
            long mixedHash = mix(hashPosition(groupId));
            // values are already distinct, so just find the first empty slot
            setSlot(newDirectory, findEmptySlot(newDirectory, bucketMask, mixedHash), mixedHash, groupId);
        }
        directory = newDirectory;

        // release temporary memory reservation
        temporaryRehashRetainedSize = 0;
        checkMemoryReservation.update();
    }

    private boolean valueIdentical(int groupId, Block[] rightBlocks, int rightPosition, long rightHash)
    {
        byte[] slab = records.slab(groupId);
        int fixedRecordsOffset = records.offset(groupId);

        if (cacheHashValue && rightHash != (long) LONG_HANDLE.get(slab, fixedRecordsOffset)) {
            return false;
        }

        byte[] variableWidthChunk = null;
        int variableWidthChunkOffset = 0;
        if (usesSharedPointer) {
            variableWidthChunk = variableWidthData.getChunk(slab, fixedRecordsOffset + variableWidthOffset);
            variableWidthChunkOffset = getChunkOffset(slab, fixedRecordsOffset + variableWidthOffset);
        }

        return flatHashStrategy.valueIdentical(
                slab,
                fixedRecordsOffset + fixedValueOffset,
                variableWidthData,
                variableWidthChunk,
                variableWidthChunkOffset,
                rightBlocks,
                rightPosition);
    }

    /**
     * Doubles {@code initialCapacity}, a power of two, until it is at least {@code requiredCapacity}.
     */
    private static int computeCapacity(long requiredCapacity, long initialCapacity)
    {
        long capacity = initialCapacity;
        while (capacity < requiredCapacity) {
            capacity = multiplyExact(capacity, 2);
        }
        if (capacity > Integer.MAX_VALUE) {
            throw new TrinoException(GENERIC_INSUFFICIENT_RESOURCES, "Size of hash table cannot exceed 1 billion entries");
        }
        return toIntExact(capacity);
    }

    /**
     * The capacity required to hold {@code size} groups without reaching the maximum fill, which triggers a rehash.
     */
    private static long requiredCapacity(long size)
    {
        return ceilDiv((size + 1) * 8, 7);
    }

    private static int calculateMaxFill(int capacity)
    {
        return toIntExact(capacity * 7L / 8);
    }

    private static int calculateBucketMask(int capacity)
    {
        return (capacity >>> SLOTS_PER_BUCKET_SHIFT) - 1;
    }

    private static int directoryLength(int capacity)
    {
        return multiplyExact(capacity >>> SLOTS_PER_BUCKET_SHIFT, LONGS_PER_BUCKET);
    }

    private static long matchEmpty(long control)
    {
        return ~control & CONTROL_HIGH_BITS;
    }

    private static long match(long control, long repeatedControl)
    {
        // HD 6-1
        long comparison = control ^ repeatedControl;
        return (comparison - CONTROL_LOW_BITS) & ~comparison & CONTROL_HIGH_BITS;
    }

    public static long sumExact(long... values)
    {
        long result = 0;
        for (long value : values) {
            result = addExact(result, value);
        }
        return result;
    }

    public FlatHash copy()
    {
        return new FlatHash(this);
    }
}
