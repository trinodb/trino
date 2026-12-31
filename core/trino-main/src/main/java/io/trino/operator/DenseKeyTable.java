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

import static com.google.common.base.Preconditions.checkArgument;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static it.unimi.dsi.fastutil.HashCommon.nextPowerOfTwo;
import static java.lang.Math.clamp;
import static java.lang.Math.max;
import static java.lang.Math.min;

/**
 * Keys in a small range. The slot of a key is its distance from the smallest key of the range, so a lookup is one load, without
 * a hash and without a comparison of keys. The table starts with an empty range, which {@link #tryWiden} extends.
 */
final class DenseKeyTable
        extends GroupKeyTable
{
    private static final int INSTANCE_SIZE = instanceSize(DenseKeyTable.class);

    // with a key in every slot and the null group, the largest group id plus one still fits in a char
    private static final int MAX_SLOTS = Character.MAX_VALUE - 1;
    private static final int MIN_SLOTS = 16;
    private static final int MIN_KEYS_LENGTH = 1024;

    // the key of slot 0
    private long base;
    // indexed by the slot, zero when the slot is empty; null once the output is being released
    private char[] groupIdsPlusOne;
    // the number of slots, also after they have been released
    private int capacity;

    // Keys are stored as their distance from the origin, which is set once. All of them are in one small range, so it fits.
    private long origin;
    private int[] keyOffsetsByGroupId;

    public DenseKeyTable()
    {
        groupIdsPlusOne = new char[0];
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

    @Override
    public GroupKeyTable copy()
    {
        return new DenseKeyTable(this);
    }

    @Override
    public long getRetainedSizeInBytes()
    {
        return INSTANCE_SIZE + sizeOf(keyOffsetsByGroupId) + getInputOnlySizeInBytes();
    }

    @Override
    public long getInputOnlySizeInBytes()
    {
        return sizeOf(groupIdsPlusOne);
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
    public long getGrowthInBytes()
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
        return min(max(keyOffsetsByGroupId.length * 2, MIN_KEYS_LENGTH), capacity + 1);
    }

    private void updateMaxGroupCount()
    {
        // With room for a key in every slot, and null, there is no limit: a key without a slot is refused before it gets a group.
        setMaxGroupCount(keyOffsetsByGroupId.length > capacity ? Integer.MAX_VALUE : keyOffsetsByGroupId.length);
    }

    /**
     * Extends the range to the keys at the positions of the block from {@code offset} on. Returns false, and leaves the table as
     * it is, if the range would be too large.
     */
    public boolean tryWiden(ValueBlock block, int offset)
    {
        KeyRange usedRange = getUsedRange();
        KeyRange range = usedRange.union(KeyRange.ofKeys(block, offset));
        if (range.isLargerThan(MAX_SLOTS)) {
            return false;
        }
        range = range.expand(clamp(nextPowerOfTwo(range.size()), MIN_SLOTS, MAX_SLOTS), usedRange, IntegerKeys.possibleKeys(block));

        char[] newGroupIdsPlusOne = new char[range.size()];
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
        return true;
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
        char[] groupIdsPlusOne = this.groupIdsPlusOne;
        int base = (int) this.base;
        for (int position = offset; position < end; position++) {
            // The distance can wrap around, but a key outside of the range never gets a slot that way, because the slots do not go
            // past the end of the type, see tryWiden.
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
        char[] groupIdsPlusOne = this.groupIdsPlusOne;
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
        char[] groupIdsPlusOne = this.groupIdsPlusOne;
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
        char[] groupIdsPlusOne = this.groupIdsPlusOne;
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
        groupIdsPlusOne[slot] = (char) (groupId + 1);
        return groupId + 1;
    }
}
