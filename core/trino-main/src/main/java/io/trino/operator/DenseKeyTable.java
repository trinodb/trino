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

import io.trino.spi.block.Bitmap;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.ByteArrayBlockBuilder;
import io.trino.spi.block.IntArrayBlock;
import io.trino.spi.block.IntArrayBlockBuilder;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.LongArrayBlockBuilder;
import io.trino.spi.block.ShortArrayBlockBuilder;
import io.trino.spi.block.ValueBlock;

import java.util.Arrays;
import java.util.Optional;

import static com.google.common.base.Preconditions.checkArgument;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static it.unimi.dsi.fastutil.HashCommon.nextPowerOfTwo;
import static java.lang.Math.clamp;
import static java.lang.Math.max;
import static java.lang.Math.min;

/**
 * Keys in a small range, or in a range with many groups. The slot of a key is its distance from the smallest key of the range, so
 * a lookup is one load, without a hash and without a comparison of keys. The table starts with an empty range, which
 * {@link #widen} extends.
 */
final class DenseKeyTable
        extends GroupKeyTable
{
    private static final int INSTANCE_SIZE = instanceSize(DenseKeyTable.class);

    // A table of 256 KiB is fast even if most of the slots are empty. Every key of 16 bits has a slot, so only wider types need a
    // hash table.
    private static final int SMALL_SLOTS = 1 << 16;
    private static final int MAX_SLOTS = 1 << 30;
    private static final int MIN_SLOTS = 16;
    private static final int MIN_KEYS_LENGTH = 1024;

    // the key of slot 0
    private long base;
    // indexed by the slot, zero when the slot is empty; null once the output is being released
    private int[] groupIdsPlusOne;
    // the number of slots, also after they have been released
    private int capacity;

    // Keys are stored as their distance from the origin, which is set once. The origin and the first keys are in one range of at most
    // MAX_SLOTS, and so are the first keys and any later one, so the distance is less than twice that, and it fits.
    private long origin;
    private int[] keyOffsetsByGroupId;

    public DenseKeyTable()
    {
        groupIdsPlusOne = new int[0];
        // room for the null group
        keyOffsetsByGroupId = new int[1];
        updateMaxGroupCount();
    }

    private DenseKeyTable(DenseKeyTable other)
    {
        super(other);
        base = other.base;
        groupIdsPlusOne = other.groupIdsPlusOne == null ? null : other.groupIdsPlusOne.clone();
        capacity = other.capacity;
        origin = other.origin;
        keyOffsetsByGroupId = other.keyOffsetsByGroupId.clone();
    }

    private DenseKeyTable(HashKeyTable table, KeyRange range)
    {
        super(table);
        base = range.first();
        origin = range.first();
        groupIdsPlusOne = new int[range.size()];
        capacity = groupIdsPlusOne.length;
        // as many as the larger hash table would have, but at most a key for each slot, and null
        keyOffsetsByGroupId = new int[min(HashKeyTable.calculateMaxFill(table.getGrownCapacity()), capacity + 1)];
        for (int groupId = 0; groupId < getGroupCount(); groupId++) {
            if (groupId != getNullGroupId()) {
                int slot = (int) (table.getKey(groupId) - base);
                keyOffsetsByGroupId[groupId] = slot;
                groupIdsPlusOne[slot] = groupId + 1;
            }
        }
        updateMaxGroupCount();
    }

    /**
     * The largest number of slots for a table that would otherwise be a hash table with {@code hashCapacity} slots. A slot takes
     * at most half of the memory of a slot there, so all of them take no more than those of the hash table, unless the table is small.
     */
    public static int getMaxSlots(int hashCapacity)
    {
        return clamp(hashCapacity * 2L, SMALL_SLOTS, MAX_SLOTS);
    }

    /**
     * Returns a table with the same group ids instead of growing the hash table, or empty if the keys are too far apart. It also
     * has slots for the keys at the positions of the block from {@code offset} on, so that they do not need a hash table again.
     * If a table is returned, only the keys of the hash table can be read after this. The new arrays take at most
     * {@link HashKeyTable#getGrownSizeInBytes}.
     */
    public static Optional<DenseKeyTable> tryReplace(HashKeyTable table, ValueBlock block, int offset)
    {
        // not getMaxSlots, because the slots of a small table could take more than the larger hash table
        int maxSlots = (int) min(table.getGrownCapacity() * 2L, MAX_SLOTS);
        KeyRange range = KeyRange.ofKeys(block, offset);
        if (range.isLargerThan(maxSlots)) {
            return Optional.empty();
        }
        for (int groupId = 0; groupId < table.getGroupCount(); groupId++) {
            long key = table.getKey(groupId);
            if (groupId != table.getNullGroupId() && (key < range.first() || key > range.last())) {
                range = range.union(new KeyRange(key, key));
                if (range.isLargerThan(maxSlots)) {
                    // for keys that are far apart, this is after a few of them
                    return Optional.empty();
                }
            }
        }
        // Add free slots, because otherwise the next key could be outside of the range, and a hash table would replace this table again
        range = range.expand(min(nextPowerOfTwo(range.size()), maxSlots), range, IntegerKeys.possibleKeys(block));
        table.releaseSlots();
        return Optional.of(new DenseKeyTable(table, range));
    }

    @Override
    public GroupKeyTable copy()
    {
        return new DenseKeyTable(this);
    }

    @Override
    public long getRetainedSizeInBytes()
    {
        return INSTANCE_SIZE + sizeOf(groupIdsPlusOne) + sizeOf(keyOffsetsByGroupId);
    }

    @Override
    public long getKey(int groupId)
    {
        return groupId == getNullGroupId() ? 0 : origin + keyOffsetsByGroupId[groupId];
    }

    @Override
    protected void appendNonNullKeysTo(int startGroupId, int count, BlockBuilder blockBuilder)
    {
        long origin = this.origin;
        int[] keyOffsetsByGroupId = this.keyOffsetsByGroupId;
        int endGroupId = startGroupId + count;
        switch (blockBuilder) {
            case LongArrayBlockBuilder longs -> {
                for (int groupId = startGroupId; groupId < endGroupId; groupId++) {
                    longs.writeLong(origin + keyOffsetsByGroupId[groupId]);
                }
            }
            case IntArrayBlockBuilder ints -> {
                for (int groupId = startGroupId; groupId < endGroupId; groupId++) {
                    ints.writeInt((int) (origin + keyOffsetsByGroupId[groupId]));
                }
            }
            case ShortArrayBlockBuilder shorts -> {
                for (int groupId = startGroupId; groupId < endGroupId; groupId++) {
                    shorts.writeShort((short) (origin + keyOffsetsByGroupId[groupId]));
                }
            }
            case ByteArrayBlockBuilder bytes -> {
                for (int groupId = startGroupId; groupId < endGroupId; groupId++) {
                    bytes.writeByte((byte) (origin + keyOffsetsByGroupId[groupId]));
                }
            }
            default -> throw new IllegalArgumentException("Unexpected block builder: " + blockBuilder.getClass().getName());
        }
    }

    @Override
    public void releaseSlots()
    {
        groupIdsPlusOne = null;
    }

    @Override
    public boolean areSlotsReleased()
    {
        return groupIdsPlusOne == null;
    }

    @Override
    public int getCapacity()
    {
        return capacity;
    }

    @Override
    public long getGrownSizeInBytes()
    {
        return sizeOfIntArray(calculateGrownKeysLength());
    }

    @Override
    public void grow()
    {
        keyOffsetsByGroupId = Arrays.copyOf(keyOffsetsByGroupId, calculateGrownKeysLength());
        updateMaxGroupCount();
    }

    private int calculateGrownKeysLength()
    {
        // at most a key for each slot, and null
        return (int) min(max(keyOffsetsByGroupId.length * 2L, MIN_KEYS_LENGTH), capacity + 1L);
    }

    /**
     * The most memory that the array of keys takes in addition to the current one while {@code newGroups} groups are added.
     */
    public long getMaxKeysGrowthSizeInBytes(int newGroups)
    {
        // at most a key for each slot, and null
        long groupCount = min((long) getGroupCount() + newGroups, MAX_SLOTS + 1);
        if (groupCount <= keyOffsetsByGroupId.length) {
            return 0;
        }
        // The array doubles until it has room for the groups. The last growth may read an array that is larger than the current one, but
        // does not have room for them.
        return sizeOfIntArray(clamp(groupCount * 2, MIN_KEYS_LENGTH, MAX_SLOTS + 1)) + (groupCount - keyOffsetsByGroupId.length) * Integer.BYTES;
    }

    private void updateMaxGroupCount()
    {
        // With room for a key in every slot, and null, there is no limit: a key without a slot is refused before it gets a group.
        setMaxGroupCount(keyOffsetsByGroupId.length > capacity ? Integer.MAX_VALUE : keyOffsetsByGroupId.length);
    }

    /**
     * Returns a range with the keys that have a group and the keys at the positions of the block from {@code offset} on, or empty if
     * this needs more than {@code maxSlots} slots.
     */
    public Optional<KeyRange> findWiderRange(ValueBlock block, int offset, int maxSlots)
    {
        KeyRange usedRange = getUsedRange();
        KeyRange range = usedRange.union(KeyRange.ofKeys(block, offset));
        if (range.isLargerThan(maxSlots)) {
            return Optional.empty();
        }
        return Optional.of(range.expand(clamp(nextPowerOfTwo(range.size()), MIN_SLOTS, maxSlots), usedRange, IntegerKeys.possibleKeys(block)));
    }

    /**
     * The memory to reserve before {@link #widen}, in addition to the current arrays. It is zero for a small range, because its slots
     * are at most 256 KiB, which the caller accounts for after the page.
     */
    public static long getWideningSizeInBytes(KeyRange range)
    {
        return range.isLargerThan(SMALL_SLOTS) ? sizeOfIntArray(range.size()) : 0;
    }

    /**
     * Replaces the slots with those for a range from {@link #findWiderRange}.
     */
    public void widen(KeyRange range)
    {
        KeyRange usedRange = getUsedRange();
        int[] newGroupIdsPlusOne = new int[range.size()];
        if (usedRange.isEmpty()) {
            origin = range.first();
        }
        else {
            System.arraycopy(groupIdsPlusOne, (int) (usedRange.first() - base), newGroupIdsPlusOne, (int) (usedRange.first() - range.first()), usedRange.size());
        }
        base = range.first();
        groupIdsPlusOne = newGroupIdsPlusOne;
        capacity = newGroupIdsPlusOne.length;
        updateMaxGroupCount();
    }

    /**
     * Returns the range of the keys that have a group, without the empty slots at both ends.
     */
    private KeyRange getUsedRange()
    {
        int first = 0;
        int last = groupIdsPlusOne.length - 1;
        while (first <= last && groupIdsPlusOne[first] == 0) {
            first++;
        }
        while (first < last && groupIdsPlusOne[last] == 0) {
            last--;
        }
        return first > last ? KeyRange.empty() : new KeyRange(base + first, base + last);
    }

    /**
     * Adds every group to an empty table with room for all of them, which gives each the same group id.
     */
    public void copyGroupsTo(HashKeyTable table)
    {
        checkArgument(table.getGroupCount() == 0, "table is not empty");
        checkArgument(table.getAvailableGroups() >= getGroupCount(), "table does not have room for the groups");
        for (int groupId = 0; groupId < getGroupCount(); groupId++) {
            if (groupId == getNullGroupId()) {
                table.putNullIfAbsent();
            }
            else {
                table.putIfAbsent(getKey(groupId));
            }
        }
    }

    @Override
    public int getIfPresent(long key)
    {
        long distance = key - base;
        if (Long.compareUnsigned(distance, groupIdsPlusOne.length) >= 0) {
            return -1;
        }
        // an empty slot is zero
        return groupIdsPlusOne[(int) distance] - 1;
    }

    /**
     * Returns the group id of a non-null key, and adds a group if it is absent. Returns -1 if the key is outside of the range.
     */
    public int putIfAbsent(long key)
    {
        long distance = key - base;
        if (Long.compareUnsigned(distance, groupIdsPlusOne.length) >= 0) {
            return -1;
        }
        int slot = (int) distance;
        int groupIdPlusOne = groupIdsPlusOne[slot];
        if (groupIdPlusOne == 0) {
            groupIdPlusOne = addSlot(slot);
        }
        return groupIdPlusOne - 1;
    }

    /**
     * Adds the keys at {@code length} positions of the block, starting at {@code offset}, and writes the group id of each
     * to the same position of {@code groupIds}. The table must have room for {@code length} new groups. Returns the end of these
     * positions, or the first one with a key outside of the range, which is not added.
     */
    public int putIfAbsent(ValueBlock block, int offset, int length, int[] groupIds)
    {
        int end = offset + length;
        Bitmap validity = block.getValidityBitmap().orElse(null);
        if (validity == null && block instanceof IntArrayBlock ints) {
            return putInts(ints.getRawValues(), ints.getRawValuesOffset(), offset, end, groupIds);
        }
        if (validity == null && block instanceof LongArrayBlock longs) {
            return putLongs(longs.getRawValues(), longs.getRawValuesOffset(), offset, end, groupIds);
        }

        for (int position = offset; position < end; position++) {
            int groupId;
            if (validity == null || validity.isSet(position)) {
                groupId = putIfAbsent(IntegerKeys.getKey(block, position));
                if (groupId < 0) {
                    return position;
                }
            }
            else {
                groupId = putNullIfAbsent();
            }
            groupIds[position] = groupId;
        }
        return end;
    }

    /**
     * Same as {@link #putIfAbsent(ValueBlock, int, int, int[])} for a caller that does not need the group ids.
     */
    public int putIfAbsent(ValueBlock block, int offset, int length)
    {
        int end = offset + length;
        Bitmap validity = block.getValidityBitmap().orElse(null);
        if (validity == null && block instanceof IntArrayBlock ints) {
            return putInts(ints.getRawValues(), ints.getRawValuesOffset(), offset, end);
        }
        if (validity == null && block instanceof LongArrayBlock longs) {
            return putLongs(longs.getRawValues(), longs.getRawValuesOffset(), offset, end);
        }

        for (int position = offset; position < end; position++) {
            if (validity == null || validity.isSet(position)) {
                if (putIfAbsent(IntegerKeys.getKey(block, position)) < 0) {
                    return position;
                }
            }
            else {
                putNullIfAbsent();
            }
        }
        return end;
    }

    private int putInts(int[] values, int valuesOffset, int offset, int end, int[] groupIds)
    {
        int[] groupIdsPlusOne = this.groupIdsPlusOne;
        int base = (int) this.base;
        for (int position = offset; position < end; position++) {
            // The distance can wrap around, but a key outside of the range never gets a slot that way, because the slots do not go
            // past the end of the type, see KeyRange.expand.
            int slot = values[valuesOffset + position] - base;
            if (Integer.compareUnsigned(slot, groupIdsPlusOne.length) >= 0) {
                return position;
            }
            int groupIdPlusOne = groupIdsPlusOne[slot];
            if (groupIdPlusOne == 0) {
                groupIdPlusOne = addSlot(slot);
            }
            groupIds[position] = groupIdPlusOne - 1;
        }
        return end;
    }

    private int putLongs(long[] values, int valuesOffset, int offset, int end, int[] groupIds)
    {
        int[] groupIdsPlusOne = this.groupIdsPlusOne;
        long base = this.base;
        for (int position = offset; position < end; position++) {
            long distance = values[valuesOffset + position] - base;
            if (Long.compareUnsigned(distance, groupIdsPlusOne.length) >= 0) {
                return position;
            }
            int slot = (int) distance;
            int groupIdPlusOne = groupIdsPlusOne[slot];
            if (groupIdPlusOne == 0) {
                groupIdPlusOne = addSlot(slot);
            }
            groupIds[position] = groupIdPlusOne - 1;
        }
        return end;
    }

    private int putInts(int[] values, int valuesOffset, int offset, int end)
    {
        int[] groupIdsPlusOne = this.groupIdsPlusOne;
        int base = (int) this.base;
        for (int position = offset; position < end; position++) {
            int slot = values[valuesOffset + position] - base;
            if (Integer.compareUnsigned(slot, groupIdsPlusOne.length) >= 0) {
                return position;
            }
            if (groupIdsPlusOne[slot] == 0) {
                addSlot(slot);
            }
        }
        return end;
    }

    private int putLongs(long[] values, int valuesOffset, int offset, int end)
    {
        int[] groupIdsPlusOne = this.groupIdsPlusOne;
        long base = this.base;
        for (int position = offset; position < end; position++) {
            long distance = values[valuesOffset + position] - base;
            if (Long.compareUnsigned(distance, groupIdsPlusOne.length) >= 0) {
                return position;
            }
            int slot = (int) distance;
            if (groupIdsPlusOne[slot] == 0) {
                addSlot(slot);
            }
        }
        return end;
    }

    /**
     * Adds a group for the key of an empty slot, and returns its group id plus one.
     */
    private int addSlot(int slot)
    {
        int groupId = addGroup();
        keyOffsetsByGroupId[groupId] = (int) (base + slot - origin);
        groupIdsPlusOne[slot] = groupId + 1;
        return groupId + 1;
    }
}
