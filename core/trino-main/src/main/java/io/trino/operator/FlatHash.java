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

import io.trino.spi.BlocksHash;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.Arrays;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Throwables.throwIfUnchecked;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.airlift.slice.SizeOf.sizeOfLongArray;
import static io.trino.operator.AppendOnlyVariableWidthData.getChunkOffset;
import static io.trino.spi.StandardErrorCode.GENERIC_INSUFFICIENT_RESOURCES;
import static it.unimi.dsi.fastutil.HashCommon.mix;
import static java.lang.Math.addExact;
import static java.lang.Math.ceilDiv;
import static java.lang.Math.max;
import static java.lang.Math.multiplyExact;
import static java.lang.Math.toIntExact;
import static java.nio.ByteOrder.LITTLE_ENDIAN;
import static java.util.Objects.requireNonNull;

public final class FlatHash
        implements BlocksHash
{
    private static final int INSTANCE_SIZE = instanceSize(FlatHash.class);

    private static final int MIN_CAPACITY = 16;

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

    private static final int RECORDS_PER_GROUP_SHIFT = 10;
    private static final int RECORDS_PER_GROUP = 1 << RECORDS_PER_GROUP_SHIFT;
    private static final int RECORDS_PER_GROUP_MASK = RECORDS_PER_GROUP - 1;

    private static final VarHandle LONG_HANDLE = MethodHandles.byteArrayViewVarHandle(long[].class, LITTLE_ENDIAN);

    private final FlatHashStrategy flatHashStrategy;
    private final AppendOnlyVariableWidthData variableWidthData;
    private final UpdateMemory checkMemoryReservation;

    private final boolean cacheHashValue;
    private final int fixedRecordSize;
    private final int variableWidthOffset;
    private final int fixedValueOffset;

    private long[] directory;
    private byte[][] fixedSizeRecords;

    private long fixedRecordGroupsRetainedSize;
    private long temporaryRehashRetainedSize;
    private int capacity;
    private int bucketMask;
    private int nextGroupId;
    private int maxFill;

    public FlatHash(FlatHashStrategy flatHashStrategy, boolean cacheHashValue, int expectedSize, UpdateMemory checkMemoryReservation)
    {
        this.flatHashStrategy = requireNonNull(flatHashStrategy, "flatHashStrategy is null");
        this.checkMemoryReservation = requireNonNull(checkMemoryReservation, "checkMemoryReservation is null");
        boolean hasVariableData = flatHashStrategy.isAnyVariableWidth();
        this.variableWidthData = hasVariableData ? new AppendOnlyVariableWidthData() : null;
        this.cacheHashValue = cacheHashValue;

        // the record is laid out as follows:
        // 1. optional raw hash (long)
        // 2. optional variable width pointer (int chunkIndex, int chunkOffset)
        // 3. fixed data for each type
        this.variableWidthOffset = cacheHashValue ? Long.BYTES : 0;
        this.fixedValueOffset = variableWidthOffset + (hasVariableData ? AppendOnlyVariableWidthData.POINTER_SIZE : 0);
        this.fixedRecordSize = fixedValueOffset + flatHashStrategy.getTotalFlatFixedLength();

        this.capacity = computeCapacity(requiredCapacity(expectedSize), MIN_CAPACITY);
        this.bucketMask = calculateBucketMask(capacity);
        this.maxFill = calculateMaxFill(capacity);

        int groupsRequired = recordGroupsRequiredForCapacity(capacity);
        this.directory = new long[directoryLength(capacity)];
        this.fixedSizeRecords = new byte[groupsRequired][];
    }

    public FlatHash(FlatHash other)
    {
        this.flatHashStrategy = other.flatHashStrategy;
        this.checkMemoryReservation = other.checkMemoryReservation;
        this.variableWidthData = other.variableWidthData == null ? null : new AppendOnlyVariableWidthData(other.variableWidthData);
        this.cacheHashValue = other.cacheHashValue;
        this.fixedRecordSize = other.fixedRecordSize;
        this.variableWidthOffset = other.variableWidthOffset;
        this.fixedValueOffset = other.fixedValueOffset;
        this.fixedRecordGroupsRetainedSize = other.fixedRecordGroupsRetainedSize;
        this.capacity = other.capacity;
        this.bucketMask = other.bucketMask;
        this.nextGroupId = other.nextGroupId;
        this.maxFill = other.maxFill;
        this.directory = other.directory == null ? null : Arrays.copyOf(other.directory, other.directory.length);
        this.fixedSizeRecords = Arrays.stream(other.fixedSizeRecords)
                .map(fixedSizeRecords -> fixedSizeRecords == null ? null : Arrays.copyOf(fixedSizeRecords, fixedSizeRecords.length))
                .toArray(byte[][]::new);
    }

    @Override
    public long getEstimatedSize()
    {
        return sumExact(
                INSTANCE_SIZE,
                fixedRecordGroupsRetainedSize,
                temporaryRehashRetainedSize,
                sizeOf(directory),
                sizeOf(fixedSizeRecords),
                variableWidthData == null ? 0 : variableWidthData.getRetainedSizeBytes());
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
     * calls to insert new elements are rejected, and calls to {@link FlatHash#appendTo(int, BlockBuilder[])} will
     * incrementally release memory associated with prior groupId values assuming that the caller will only call into
     * the method to produce output in a sequential fashion.
     */
    public void startReleasingOutput()
    {
        checkState(!isReleasingOutput(), "already releasing output");
        directory = null;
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
        byte[] fixedSizeRecords = getFixedSizeRecords(groupId);
        int fixedRecordOffset = getFixedRecordOffset(groupId);
        checkState(!isReleasingOutput() || fixedSizeRecords != null, "groupId already released");
        if (cacheHashValue) {
            return (long) LONG_HANDLE.get(fixedSizeRecords, fixedRecordOffset);
        }
        byte[] variableWidthChunk = null;
        int variableChunkOffset = 0;
        if (variableWidthData != null) {
            variableWidthChunk = variableWidthData.getChunk(fixedSizeRecords, fixedRecordOffset + variableWidthOffset);
            variableChunkOffset = getChunkOffset(fixedSizeRecords, fixedRecordOffset + variableWidthOffset);
        }
        try {
            return flatHashStrategy.hash(fixedSizeRecords, fixedRecordOffset + fixedValueOffset, variableWidthChunk, variableChunkOffset);
        }
        catch (Throwable throwable) {
            throwIfUnchecked(throwable);
            throw new RuntimeException(throwable);
        }
    }

    public void appendTo(int groupId, BlockBuilder[] blockBuilders)
    {
        checkArgument(groupId < nextGroupId, "groupId out of range");

        int recordGroupIndex = recordGroupIndexForGroupId(groupId);
        byte[] fixedSizeRecords = this.fixedSizeRecords[recordGroupIndex];
        int recordOffset = getFixedRecordOffset(groupId);

        byte[] variableWidthChunk = null;
        int variableChunkOffset = 0;
        if (variableWidthData != null) {
            variableWidthChunk = variableWidthData.getChunk(fixedSizeRecords, recordOffset + variableWidthOffset);
            variableChunkOffset = getChunkOffset(fixedSizeRecords, recordOffset + variableWidthOffset);
        }

        flatHashStrategy.readFlat(
                fixedSizeRecords,
                recordOffset + fixedValueOffset,
                variableWidthChunk,
                variableChunkOffset,
                blockBuilders);

        // Release memory from the previous fixed size records batch
        if (isReleasingOutput() && recordOffset == 0 && recordGroupIndex > 0) {
            byte[] releasedRecords = this.fixedSizeRecords[recordGroupIndex - 1];
            this.fixedSizeRecords[recordGroupIndex - 1] = null;
            if (releasedRecords == null) {
                throw new IllegalStateException("already released previous record batch");
            }
            fixedRecordGroupsRetainedSize -= sizeOf(releasedRecords);
            if (variableWidthData != null) {
                variableWidthData.freeChunksBefore(fixedSizeRecords, recordOffset + variableWidthOffset);
            }
        }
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
        checkAvailableCapacity(length);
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
        checkAvailableCapacity(length);
        long[] directory = this.directory;
        int bucketMask = this.bucketMask;
        for (int i = 0; i < length; i++) {
            putIfAbsent(directory, bucketMask, blocks, offset + i, hashes[i]);
        }
    }

    private void checkAvailableCapacity(int batchSize)
    {
        checkState(!isReleasingOutput(), "already releasing output");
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
                int groupId = (int) (directory[bucketStart + 1 + (slotInBucket >>> 1)] >>> groupIdShift(slotInBucket));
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
        int groupId = nextGroupId++;
        int recordGroupIndex = recordGroupIndexForGroupId(groupId);
        int fixedRecordOffset = getFixedRecordOffset(groupId);
        byte[] fixedSizeRecords = this.fixedSizeRecords[recordGroupIndex];
        if (fixedRecordOffset == 0) {
            if (fixedSizeRecords != null) {
                throw new IllegalStateException("fixedSizeRecords already exists");
            }
            // new record batch start, populate the record batch fields
            fixedSizeRecords = new byte[multiplyExact(RECORDS_PER_GROUP, fixedRecordSize)];
            this.fixedSizeRecords[recordGroupIndex] = fixedSizeRecords;
            fixedRecordGroupsRetainedSize = addExact(fixedRecordGroupsRetainedSize, sizeOf(fixedSizeRecords));
        }

        if (cacheHashValue) {
            LONG_HANDLE.set(fixedSizeRecords, fixedRecordOffset, hash);
        }

        byte[] variableWidthChunk = null;
        int variableWidthChunkOffset = 0;
        if (variableWidthData != null) {
            int variableWidthSize = flatHashStrategy.getTotalVariableWidth(blocks, position);
            variableWidthChunk = variableWidthData.allocate(fixedSizeRecords, fixedRecordOffset + variableWidthOffset, variableWidthSize);
            variableWidthChunkOffset = getChunkOffset(fixedSizeRecords, fixedRecordOffset + variableWidthOffset);
        }

        flatHashStrategy.writeFlat(
                blocks,
                position,
                fixedSizeRecords,
                fixedRecordOffset + fixedValueOffset,
                variableWidthChunk,
                variableWidthChunkOffset);

        return groupId;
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

        // Resize the record groups top level array to accommodate the new record groups
        fixedSizeRecords = Arrays.copyOf(fixedSizeRecords, recordGroupsRequiredForCapacity(capacity));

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

    private static int recordGroupIndexForGroupId(int groupId)
    {
        return groupId >> RECORDS_PER_GROUP_SHIFT;
    }

    private byte[] getFixedSizeRecords(int groupId)
    {
        return fixedSizeRecords[recordGroupIndexForGroupId(groupId)];
    }

    private int getFixedRecordOffset(int groupId)
    {
        return (groupId & RECORDS_PER_GROUP_MASK) * fixedRecordSize;
    }

    private boolean valueIdentical(int groupId, Block[] rightBlocks, int rightPosition, long rightHash)
    {
        byte[] fixedSizeRecords = getFixedSizeRecords(groupId);
        int fixedRecordsOffset = getFixedRecordOffset(groupId);

        if (cacheHashValue && rightHash != (long) LONG_HANDLE.get(fixedSizeRecords, fixedRecordsOffset)) {
            return false;
        }

        byte[] variableWidthChunk = null;
        int variableWidthChunkOffset = 0;
        if (variableWidthData != null) {
            variableWidthChunk = variableWidthData.getChunk(fixedSizeRecords, fixedRecordsOffset + variableWidthOffset);
            variableWidthChunkOffset = getChunkOffset(fixedSizeRecords, fixedRecordsOffset + variableWidthOffset);
        }

        return flatHashStrategy.valueIdentical(
                fixedSizeRecords,
                fixedRecordsOffset + fixedValueOffset,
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

    private static int recordGroupsRequiredForCapacity(int capacity)
    {
        checkArgument(capacity > 0, "capacity must be positive");
        return max(1, (capacity + 1) >> RECORDS_PER_GROUP_SHIFT);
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
