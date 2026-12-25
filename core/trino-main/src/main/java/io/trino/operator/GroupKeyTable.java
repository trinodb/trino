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
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.ValueBlock;

import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.spi.StandardErrorCode.GENERIC_INSUFFICIENT_RESOURCES;
import static it.unimi.dsi.fastutil.HashCommon.arraySize;
import static it.unimi.dsi.fastutil.HashCommon.murmurHash3;
import static java.lang.Math.toIntExact;

/**
 * The keys of a {@link LongGroupByHash}: a hash table from the key to its group id, probed linearly, and the reverse index
 * from the group id to the key. The null key has a group id but no slot in the table. The subclasses differ in how they
 * lay out both, and each has its own loops over a batch of keys, so that the layout and the array of the block are chosen
 * once for a batch.
 */
abstract sealed class GroupKeyTable
        permits IntKeyTable, LongKeyTable
{
    private static final float FILL_RATIO = 0.75f;

    private int capacity;
    private int maxFill;
    private int groupCount;
    private int nullGroupId = -1;

    protected GroupKeyTable(int expectedSize)
    {
        checkArgument(expectedSize > 0, "expectedSize must be greater than zero");
        capacity = arraySize(expectedSize, FILL_RATIO);
        maxFill = calculateMaxFill(capacity);
    }

    protected GroupKeyTable(GroupKeyTable other)
    {
        capacity = other.capacity;
        maxFill = other.maxFill;
        groupCount = other.groupCount;
        nullGroupId = other.nullGroupId;
    }

    public abstract GroupKeyTable copy();

    public abstract long getRetainedSizeInBytes();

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

    /**
     * Returns the key of the group, or zero for the null group.
     */
    public abstract long getKey(int groupId);

    /**
     * Appends the keys of {@code count} consecutive groups, and null for the null group.
     */
    public final void appendKeysTo(int startGroupId, int count, BlockBuilder blockBuilder)
    {
        int nonNullCount = count;
        if (nullGroupId >= startGroupId && nullGroupId < startGroupId + count) {
            nonNullCount = nullGroupId - startGroupId;
        }
        appendNonNullKeysTo(startGroupId, nonNullCount, blockBuilder);
        if (nonNullCount < count) {
            blockBuilder.appendNull();
            appendNonNullKeysTo(nullGroupId + 1, count - nonNullCount - 1, blockBuilder);
        }
    }

    /**
     * Appends the keys of {@code count} consecutive groups, none of which is the null group.
     */
    protected abstract void appendNonNullKeysTo(int startGroupId, int count, BlockBuilder blockBuilder);

    /**
     * Drops the hash table. Only the keys can be read after this.
     */
    public abstract void releaseSlots();

    public abstract boolean areSlotsReleased();

    protected abstract long getSizeInBytes(int capacity, int maxFill);

    /**
     * Moves the keys to larger arrays.
     */
    protected abstract void rehash(int newCapacity, int newMaxFill);

    public final int putNullIfAbsent()
    {
        if (nullGroupId < 0) {
            nullGroupId = addGroup();
        }
        return nullGroupId;
    }

    protected final int addGroup()
    {
        return groupCount++;
    }

    public final int getGroupCount()
    {
        return groupCount;
    }

    public final int getCapacity()
    {
        return capacity;
    }

    /**
     * The number of groups that can be added before the table must grow.
     */
    public final int getAvailableGroups()
    {
        return maxFill - groupCount;
    }

    /**
     * The size of the arrays that {@link #grow} allocates.
     */
    public final long getGrownSizeInBytes()
    {
        int newCapacity = calculateGrownCapacity();
        return getSizeInBytes(newCapacity, calculateMaxFill(newCapacity));
    }

    public final void grow()
    {
        int newCapacity = calculateGrownCapacity();
        int newMaxFill = calculateMaxFill(newCapacity);
        rehash(newCapacity, newMaxFill);
        capacity = newCapacity;
        maxFill = newMaxFill;
    }

    private int calculateGrownCapacity()
    {
        long newCapacity = capacity * 2L;
        if (newCapacity > Integer.MAX_VALUE) {
            throw new TrinoException(GENERIC_INSUFFICIENT_RESOURCES, "Size of hash table cannot exceed 1 billion entries");
        }
        return toIntExact(newCapacity);
    }

    protected final int getMaxFill()
    {
        return maxFill;
    }

    protected static int homeSlot(long key, int mask)
    {
        // the hash of the type would cluster, because its low bits are nearly constant for multiples of a large power of two
        return (int) (murmurHash3(key) & mask);
    }

    private static int calculateMaxFill(int capacity)
    {
        // the product is exact, because the capacity is a power of two
        return (int) (capacity * FILL_RATIO);
    }
}
