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
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.LongArrayBlockBuilder;
import io.trino.spi.block.ValueBlock;

import java.util.Arrays;
import java.util.Optional;

import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static io.airlift.slice.SizeOf.sizeOfLongArray;

/**
 * Keys of 64 bits. A slot is a long with the key in one array and an int with {@code groupId + 1} in another, which is zero
 * when the slot is empty. The arrays are separate because both loads of a probe depend only on the slot, so they run in
 * parallel, and packing the key and the group id together was measured to be slower.
 */
final class LongKeyTable
        extends HashKeyTable
{
    private static final int INSTANCE_SIZE = instanceSize(LongKeyTable.class);

    // both are indexed by the slot, and null once the output is being released
    private long[] keys;
    private int[] groupIdsPlusOne;
    private long[] keysByGroupId;

    public LongKeyTable(int expectedSize)
    {
        super(expectedSize);
        keys = new long[getCapacity()];
        groupIdsPlusOne = new int[getCapacity()];
        keysByGroupId = new long[calculateMaxFill(getCapacity())];
    }

    private LongKeyTable(LongKeyTable other)
    {
        super(other);
        keys = other.keys == null ? null : other.keys.clone();
        groupIdsPlusOne = other.groupIdsPlusOne == null ? null : other.groupIdsPlusOne.clone();
        keysByGroupId = other.keysByGroupId.clone();
    }

    @Override
    public GroupKeyTable copy()
    {
        return new LongKeyTable(this);
    }

    @Override
    public long getRetainedSizeInBytes()
    {
        return INSTANCE_SIZE + sizeOf(keysByGroupId) + getInputOnlySizeInBytes();
    }

    @Override
    public long getInputOnlySizeInBytes()
    {
        return sizeOf(keys) + sizeOf(groupIdsPlusOne);
    }

    /**
     * The size of the arrays of a new table.
     */
    public static long getInitialSizeInBytes(int expectedSize)
    {
        int capacity = calculateCapacity(expectedSize);
        return sizeOfSlots(capacity) + sizeOfLongArray(calculateMaxFill(capacity));
    }

    @Override
    protected long getSlotsSizeInBytes(int capacity)
    {
        return sizeOfSlots(capacity);
    }

    private static long sizeOfSlots(int capacity)
    {
        return sizeOfLongArray(capacity) + sizeOfIntArray(capacity);
    }

    @Override
    protected long getKeysSizeInBytes(int maxFill)
    {
        return sizeOfLongArray(maxFill);
    }

    @Override
    public long getKey(int groupId)
    {
        return keysByGroupId[groupId];
    }

    @Override
    protected void appendNonNullKeysTo(int startGroupId, int count, BlockBuilder blockBuilder)
    {
        LongArrayBlockBuilder longs = (LongArrayBlockBuilder) blockBuilder;
        long[] keysByGroupId = this.keysByGroupId;
        int endGroupId = startGroupId + count;
        for (int groupId = startGroupId; groupId < endGroupId; groupId++) {
            longs.writeLong(keysByGroupId[groupId]);
        }
    }

    @Override
    public void releaseSlots()
    {
        keys = null;
        groupIdsPlusOne = null;
    }

    @Override
    public boolean areSlotsReleased()
    {
        return groupIdsPlusOne == null;
    }

    @Override
    public int getIfPresent(long key)
    {
        int groupIdOrEmptySlot = findGroupIdOrEmptySlot(keys, groupIdsPlusOne, getCapacity() - 1, key);
        return groupIdOrEmptySlot >= 0 ? groupIdOrEmptySlot : -1;
    }

    @Override
    public int putIfAbsent(long key)
    {
        return putIfAbsent(keys, groupIdsPlusOne, getCapacity() - 1, keysByGroupId, key);
    }

    @Override
    public void putIfAbsent(ValueBlock block, int offset, int length, int[] groupIds)
    {
        LongArrayBlock longs = (LongArrayBlock) block;
        long[] values = longs.getRawValues();
        int valuesOffset = longs.getRawValuesOffset();
        Optional<Bitmap> validity = longs.getValidityBitmap();

        if (validity.isEmpty()) {
            putNonNullIfAbsent(values, valuesOffset, offset, length, groupIds);
        }
        else {
            putNullableIfAbsent(values, valuesOffset, validity.get(), offset, length, groupIds);
        }
    }

    // one method with both this loop and the nullable loop would be slower
    private void putNonNullIfAbsent(long[] values, int valuesOffset, int offset, int length, int[] groupIds)
    {
        long[] keys = this.keys;
        int[] groupIdsPlusOne = this.groupIdsPlusOne;
        int mask = getCapacity() - 1;
        long[] keysByGroupId = this.keysByGroupId;
        int end = offset + length;

        for (int position = offset; position < end; position++) {
            groupIds[position] = putIfAbsent(keys, groupIdsPlusOne, mask, keysByGroupId, values[valuesOffset + position]);
        }
    }

    private void putNullableIfAbsent(long[] values, int valuesOffset, Bitmap validity, int offset, int length, int[] groupIds)
    {
        long[] keys = this.keys;
        int[] groupIdsPlusOne = this.groupIdsPlusOne;
        int mask = getCapacity() - 1;
        long[] keysByGroupId = this.keysByGroupId;
        int end = offset + length;

        for (int position = offset; position < end; position++) {
            if (validity.isSet(position)) {
                groupIds[position] = putIfAbsent(keys, groupIdsPlusOne, mask, keysByGroupId, values[valuesOffset + position]);
            }
            else {
                groupIds[position] = putNullIfAbsent();
            }
        }
    }

    @Override
    public void putIfAbsent(ValueBlock block, int offset, int length)
    {
        LongArrayBlock longs = (LongArrayBlock) block;
        long[] values = longs.getRawValues();
        int valuesOffset = longs.getRawValuesOffset();
        Optional<Bitmap> validity = longs.getValidityBitmap();

        if (validity.isEmpty()) {
            putNonNullIfAbsent(values, valuesOffset, offset, length);
        }
        else {
            putNullableIfAbsent(values, valuesOffset, validity.get(), offset, length);
        }
    }

    private void putNonNullIfAbsent(long[] values, int valuesOffset, int offset, int length)
    {
        long[] keys = this.keys;
        int[] groupIdsPlusOne = this.groupIdsPlusOne;
        int mask = getCapacity() - 1;
        long[] keysByGroupId = this.keysByGroupId;
        int end = offset + length;

        for (int position = offset; position < end; position++) {
            putIfAbsent(keys, groupIdsPlusOne, mask, keysByGroupId, values[valuesOffset + position]);
        }
    }

    private void putNullableIfAbsent(long[] values, int valuesOffset, Bitmap validity, int offset, int length)
    {
        long[] keys = this.keys;
        int[] groupIdsPlusOne = this.groupIdsPlusOne;
        int mask = getCapacity() - 1;
        long[] keysByGroupId = this.keysByGroupId;
        int end = offset + length;

        for (int position = offset; position < end; position++) {
            if (validity.isSet(position)) {
                putIfAbsent(keys, groupIdsPlusOne, mask, keysByGroupId, values[valuesOffset + position]);
            }
            else {
                putNullIfAbsent();
            }
        }
    }

    private int putIfAbsent(long[] keys, int[] groupIdsPlusOne, int mask, long[] keysByGroupId, long key)
    {
        int groupIdOrEmptySlot = findGroupIdOrEmptySlot(keys, groupIdsPlusOne, mask, key);
        if (groupIdOrEmptySlot >= 0) {
            return groupIdOrEmptySlot;
        }

        int slot = ~groupIdOrEmptySlot;
        int groupId = addGroup();
        keys[slot] = key;
        groupIdsPlusOne[slot] = groupId + 1;
        keysByGroupId[groupId] = key;
        return groupId;
    }

    /**
     * Returns the group id of the key, or when it is absent, the bitwise complement of the empty slot to insert it in.
     */
    private static int findGroupIdOrEmptySlot(long[] keys, int[] groupIdsPlusOne, int mask, long key)
    {
        int slot = homeSlot(key, mask);
        while (true) {
            int groupIdPlusOne = groupIdsPlusOne[slot];
            if (groupIdPlusOne == 0) {
                return ~slot;
            }

            if (keys[slot] == key) {
                return groupIdPlusOne - 1;
            }

            // increment position and mask to handle wrap around
            slot = (slot + 1) & mask;
        }
    }

    @Override
    protected void rehash(int newCapacity)
    {
        int newMask = newCapacity - 1;
        long[] oldKeys = keys;
        int[] oldGroupIdsPlusOne = groupIdsPlusOne;
        long[] newKeys = new long[newCapacity];
        int[] newGroupIdsPlusOne = new int[newCapacity];
        for (int oldSlot = 0; oldSlot < oldKeys.length; oldSlot++) {
            int groupIdPlusOne = oldGroupIdsPlusOne[oldSlot];
            if (groupIdPlusOne != 0) {
                long key = oldKeys[oldSlot];
                // keys are already distinct, so just find the first empty slot
                int slot = homeSlot(key, newMask);
                while (newGroupIdsPlusOne[slot] != 0) {
                    slot = (slot + 1) & newMask;
                }
                newKeys[slot] = key;
                newGroupIdsPlusOne[slot] = groupIdPlusOne;
            }
        }
        keys = newKeys;
        groupIdsPlusOne = newGroupIdsPlusOne;
    }

    @Override
    protected void growKeysByGroupId(int newMaxFill)
    {
        keysByGroupId = Arrays.copyOf(keysByGroupId, newMaxFill);
    }
}
