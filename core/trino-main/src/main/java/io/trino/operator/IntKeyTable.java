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
import io.trino.spi.block.IntArrayBlock;
import io.trino.spi.block.IntArrayBlockBuilder;
import io.trino.spi.block.ShortArrayBlock;
import io.trino.spi.block.ShortArrayBlockBuilder;
import io.trino.spi.block.ValueBlock;

import java.util.Arrays;
import java.util.Optional;

import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static io.airlift.slice.SizeOf.sizeOfLongArray;

/**
 * Keys of 32 or 16 bits. Keys of 8 bits always fit in a {@link DenseKeyTable}. A slot is one long, with the key in the high half
 * and {@code groupId + 1} in the low half. The low half of a used slot is never zero, so an empty slot is zero.
 */
final class IntKeyTable
        extends HashKeyTable
{
    private static final int INSTANCE_SIZE = instanceSize(IntKeyTable.class);

    // a zeroed array is an empty table; null once the output is being released
    private long[] slots;
    private int[] keysByGroupId;

    // reusable array for the values of a smallint batch
    private int[] convertedValues;

    public IntKeyTable(int expectedSize)
    {
        super(expectedSize);
        slots = new long[getCapacity()];
        keysByGroupId = new int[calculateMaxFill(getCapacity())];
    }

    private IntKeyTable(IntKeyTable other)
    {
        super(other);
        slots = other.slots == null ? null : other.slots.clone();
        keysByGroupId = other.keysByGroupId.clone();
    }

    @Override
    public GroupKeyTable copy()
    {
        return new IntKeyTable(this);
    }

    @Override
    public long getRetainedSizeInBytes()
    {
        return INSTANCE_SIZE + sizeOf(keysByGroupId) + getInputOnlySizeInBytes();
    }

    @Override
    public long getInputOnlySizeInBytes()
    {
        return sizeOf(slots) + sizeOf(convertedValues);
    }

    /**
     * The size of the arrays of a new table.
     */
    public static long getInitialSizeInBytes(int expectedSize)
    {
        int capacity = calculateCapacity(expectedSize);
        return sizeOfLongArray(capacity) + sizeOfIntArray(calculateMaxFill(capacity));
    }

    @Override
    protected long getSlotsSizeInBytes(int capacity)
    {
        return sizeOfLongArray(capacity);
    }

    @Override
    protected long getKeysSizeInBytes(int maxFill)
    {
        return sizeOfIntArray(maxFill);
    }

    @Override
    public long getKey(int groupId)
    {
        return keysByGroupId[groupId];
    }

    @Override
    protected void appendNonNullKeysTo(int startGroupId, int count, BlockBuilder blockBuilder)
    {
        int[] keysByGroupId = this.keysByGroupId;
        int endGroupId = startGroupId + count;
        switch (blockBuilder) {
            case IntArrayBlockBuilder ints -> {
                for (int groupId = startGroupId; groupId < endGroupId; groupId++) {
                    ints.writeInt(keysByGroupId[groupId]);
                }
            }
            case ShortArrayBlockBuilder shorts -> {
                for (int groupId = startGroupId; groupId < endGroupId; groupId++) {
                    shorts.writeShort((short) keysByGroupId[groupId]);
                }
            }
            default -> throw new IllegalArgumentException("Unexpected block builder: " + blockBuilder.getClass().getName());
        }
    }

    @Override
    public void releaseSlots()
    {
        slots = null;
        convertedValues = null;
    }

    @Override
    public boolean areSlotsReleased()
    {
        return slots == null;
    }

    @Override
    public int getIfPresent(long key)
    {
        int groupIdOrEmptySlot = findGroupIdOrEmptySlot(slots, getCapacity() - 1, key);
        return groupIdOrEmptySlot >= 0 ? groupIdOrEmptySlot : -1;
    }

    @Override
    public int putIfAbsent(long key)
    {
        return putIfAbsent(slots, getCapacity() - 1, keysByGroupId, key);
    }

    @Override
    public void putIfAbsent(ValueBlock block, int offset, int length, int[] groupIds)
    {
        int[] values = readValues(block, offset, length);
        int valuesOffset = getValuesOffset(block, offset);
        Optional<Bitmap> validity = block.getValidityBitmap();

        if (validity.isEmpty()) {
            putNonNullIfAbsent(values, valuesOffset, offset, length, groupIds);
        }
        else {
            putNullableIfAbsent(values, valuesOffset, validity.get(), offset, length, groupIds);
        }
    }

    // one method with both this loop and the nullable loop would be slower
    private void putNonNullIfAbsent(int[] values, int valuesOffset, int offset, int length, int[] groupIds)
    {
        long[] slots = this.slots;
        int mask = getCapacity() - 1;
        int[] keysByGroupId = this.keysByGroupId;
        int end = offset + length;

        for (int position = offset; position < end; position++) {
            groupIds[position] = putIfAbsent(slots, mask, keysByGroupId, values[valuesOffset + position]);
        }
    }

    private void putNullableIfAbsent(int[] values, int valuesOffset, Bitmap validity, int offset, int length, int[] groupIds)
    {
        long[] slots = this.slots;
        int mask = getCapacity() - 1;
        int[] keysByGroupId = this.keysByGroupId;
        int end = offset + length;

        for (int position = offset; position < end; position++) {
            if (validity.isSet(position)) {
                groupIds[position] = putIfAbsent(slots, mask, keysByGroupId, values[valuesOffset + position]);
            }
            else {
                groupIds[position] = putNullIfAbsent();
            }
        }
    }

    @Override
    public void putIfAbsent(ValueBlock block, int offset, int length)
    {
        int[] values = readValues(block, offset, length);
        int valuesOffset = getValuesOffset(block, offset);
        Optional<Bitmap> validity = block.getValidityBitmap();

        if (validity.isEmpty()) {
            putNonNullIfAbsent(values, valuesOffset, offset, length);
        }
        else {
            putNullableIfAbsent(values, valuesOffset, validity.get(), offset, length);
        }
    }

    private void putNonNullIfAbsent(int[] values, int valuesOffset, int offset, int length)
    {
        long[] slots = this.slots;
        int mask = getCapacity() - 1;
        int[] keysByGroupId = this.keysByGroupId;
        int end = offset + length;

        for (int position = offset; position < end; position++) {
            putIfAbsent(slots, mask, keysByGroupId, values[valuesOffset + position]);
        }
    }

    private void putNullableIfAbsent(int[] values, int valuesOffset, Bitmap validity, int offset, int length)
    {
        long[] slots = this.slots;
        int mask = getCapacity() - 1;
        int[] keysByGroupId = this.keysByGroupId;
        int end = offset + length;

        for (int position = offset; position < end; position++) {
            if (validity.isSet(position)) {
                putIfAbsent(slots, mask, keysByGroupId, values[valuesOffset + position]);
            }
            else {
                putNullIfAbsent();
            }
        }
    }

    private int putIfAbsent(long[] slots, int mask, int[] keysByGroupId, long key)
    {
        int groupIdOrEmptySlot = findGroupIdOrEmptySlot(slots, mask, key);
        if (groupIdOrEmptySlot >= 0) {
            return groupIdOrEmptySlot;
        }

        int groupId = addGroup();
        slots[~groupIdOrEmptySlot] = (key << 32) | (groupId + 1);
        keysByGroupId[groupId] = (int) key;
        return groupId;
    }

    /**
     * Returns the group id of the key, or when it is absent, the bitwise complement of the empty slot to insert it in.
     */
    private static int findGroupIdOrEmptySlot(long[] slots, int mask, long key)
    {
        int slot = homeSlot(key, mask);
        while (true) {
            long entry = slots[slot];
            if (entry == 0) {
                return ~slot;
            }

            if (entry >> 32 == key) {
                return (int) entry - 1;
            }

            // increment position and mask to handle wrap around
            slot = (slot + 1) & mask;
        }
    }

    @Override
    protected void rehash(int newCapacity)
    {
        int newMask = newCapacity - 1;
        long[] newSlots = new long[newCapacity];
        for (long entry : slots) {
            if (entry != 0) {
                // keys are already distinct, so just find the first empty slot
                int slot = homeSlot(entry >> 32, newMask);
                while (newSlots[slot] != 0) {
                    slot = (slot + 1) & newMask;
                }
                newSlots[slot] = entry;
            }
        }
        slots = newSlots;
    }

    @Override
    protected void growKeysByGroupId(int newMaxFill)
    {
        keysByGroupId = Arrays.copyOf(keysByGroupId, newMaxFill);
    }

    /**
     * Returns an array with the values of the batch, for positions relative to {@link #getValuesOffset}. This is the array of
     * the block when it has ints, and otherwise a copy, so that the probe loop is the same for both types. The value of a null
     * position is unspecified.
     */
    private int[] readValues(ValueBlock block, int offset, int length)
    {
        if (block instanceof IntArrayBlock ints) {
            return ints.getRawValues();
        }

        if (convertedValues == null || convertedValues.length < length) {
            convertedValues = new int[length];
        }
        int[] values = convertedValues;
        ShortArrayBlock shorts = (ShortArrayBlock) block;
        short[] rawValues = shorts.getRawValues();
        int rawOffset = shorts.getRawValuesOffset() + offset;
        for (int i = 0; i < length; i++) {
            values[i] = rawValues[rawOffset + i];
        }
        return values;
    }

    /**
     * Returns the index of position zero of the block in the array from {@link #readValues}. For a copy, which starts at the
     * first position of the batch, this is {@code -offset}.
     */
    private static int getValuesOffset(ValueBlock block, int offset)
    {
        if (block instanceof IntArrayBlock ints) {
            return ints.getRawValuesOffset();
        }
        return -offset;
    }
}
