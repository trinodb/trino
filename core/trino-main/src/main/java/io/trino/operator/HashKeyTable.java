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

import io.trino.spi.TrinoException;
import io.trino.spi.block.ValueBlock;

import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.spi.StandardErrorCode.GENERIC_INSUFFICIENT_RESOURCES;
import static it.unimi.dsi.fastutil.HashCommon.arraySize;
import static it.unimi.dsi.fastutil.HashCommon.murmurHash3;
import static java.lang.Math.max;
import static java.lang.Math.toIntExact;

/**
 * A hash table from the key to its group id, probed linearly.
 */
abstract sealed class HashKeyTable
        extends GroupKeyTable
        permits IntKeyTable, LongKeyTable
{
    private static final float FILL_RATIO = 0.75f;
    private static final int MAX_CAPACITY = 1 << 30;

    private int capacity;

    protected HashKeyTable(int expectedSize)
    {
        capacity = calculateCapacity(expectedSize);
        setMaxGroupCount(calculateMaxFill(capacity));
    }

    protected HashKeyTable(HashKeyTable other)
    {
        super(other);
        capacity = other.capacity;
    }

    /**
     * Returns the group id of a non-null key, and adds a group if it is absent.
     */
    public abstract int putIfAbsent(long key);

    /**
     * Adds the keys at {@code length} positions of the block, starting at {@code offset}, and writes the group id of each
     * to the same position of {@code groupIds}. The table must have room for {@code length} new groups.
     */
    public abstract void putIfAbsent(ValueBlock block, int offset, int length, int[] groupIds);

    /**
     * Same as {@link #putIfAbsent(ValueBlock, int, int, int[])} for a caller that does not need the group ids.
     */
    public abstract void putIfAbsent(ValueBlock block, int offset, int length);

    protected abstract long getSlotsSizeInBytes(int capacity);

    protected abstract long getKeysSizeInBytes(int maxFill);

    /**
     * Moves the entries to more slots.
     */
    protected abstract void rehash(int newCapacity);

    /**
     * Moves the keys in the order of their group ids to a longer array.
     */
    protected abstract void growKeysByGroupId(int newMaxFill);

    @Override
    public final int getCapacity()
    {
        return capacity;
    }

    /**
     * The most memory that adding {@code newGroups} groups takes in addition to the current arrays.
     */
    public final long getMaxGrowthSizeInBytes(int newGroups)
    {
        if (getAvailableGroups() >= newGroups) {
            return 0;
        }
        int newCapacity = capacity;
        while (newCapacity < MAX_CAPACITY && calculateMaxFill(newCapacity) - getGroupCount() < newGroups) {
            newCapacity *= 2;
        }
        // the table doubles until it is large enough, and takes the most memory the last time
        int lastCapacity = newCapacity / 2;
        return getSizeInBytes(lastCapacity) + getGrowthInBytes(lastCapacity, newCapacity) - getSizeInBytes(capacity);
    }

    @Override
    public final long getGrowthInBytes()
    {
        return getGrowthInBytes(capacity, calculateGrownCapacity());
    }

    // The slots are replaced first, so the old ones are free by the time the keys are copied
    private long getGrowthInBytes(int oldCapacity, int newCapacity)
    {
        long newSlotsSize = getSlotsSizeInBytes(newCapacity);
        long newKeysSize = getKeysSizeInBytes(calculateMaxFill(newCapacity));
        return newSlotsSize + max(0, newKeysSize - getSlotsSizeInBytes(oldCapacity));
    }

    private long getSizeInBytes(int capacity)
    {
        return getSlotsSizeInBytes(capacity) + getKeysSizeInBytes(calculateMaxFill(capacity));
    }

    @Override
    public final void grow()
    {
        int newCapacity = calculateGrownCapacity();
        int newMaxFill = calculateMaxFill(newCapacity);
        // Two methods, so that no local variable keeps the old slots while the keys are copied
        rehash(newCapacity);
        capacity = newCapacity;
        growKeysByGroupId(newMaxFill);
        setMaxGroupCount(newMaxFill);
    }

    private int calculateGrownCapacity()
    {
        long newCapacity = capacity * 2L;
        if (newCapacity > Integer.MAX_VALUE) {
            throw new TrinoException(GENERIC_INSUFFICIENT_RESOURCES, "Size of hash table cannot exceed 1 billion entries");
        }
        return toIntExact(newCapacity);
    }

    protected static int homeSlot(long key, int mask)
    {
        // the hash of the type would cluster, because its low bits are nearly constant for multiples of a large power of two
        return (int) (murmurHash3(key) & mask);
    }

    protected static int calculateCapacity(int expectedSize)
    {
        checkArgument(expectedSize > 0, "expectedSize must be greater than zero");
        return arraySize(expectedSize, FILL_RATIO);
    }

    protected static int calculateMaxFill(int capacity)
    {
        // the product is exact, because the capacity is a power of two
        return (int) (capacity * FILL_RATIO);
    }
}
