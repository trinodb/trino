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

import io.trino.spi.block.BlockBuilder;

/**
 * The keys of a {@link LongGroupByHash}: a table from the key to its group id, and the reverse index from the group id to the
 * key. The null key has a group id but no slot in the table. The subclasses differ in how they lay out both, and each has its
 * own loops over a batch of keys, so that the layout and the array of the block are chosen once for a batch.
 */
abstract sealed class GroupKeyTable
        permits DenseKeyTable, HashKeyTable
{
    private int groupCount;
    private int maxGroupCount;
    private int nullGroupId = -1;

    protected GroupKeyTable() {}

    protected GroupKeyTable(GroupKeyTable other)
    {
        groupCount = other.groupCount;
        maxGroupCount = other.maxGroupCount;
        nullGroupId = other.nullGroupId;
    }

    public abstract GroupKeyTable copy();

    public abstract long getRetainedSizeInBytes();

    /**
     * The part of {@link #getRetainedSizeInBytes()} that {@link #releaseSlots()} drops.
     */
    public abstract long getInputOnlySizeInBytes();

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
     * Returns the group id of a non-null key, or -1 if it has no group. No group is added.
     */
    public abstract int getIfPresent(long key);

    /**
     * Drops the table from the key to the group id. Only the keys can be read after this.
     */
    public abstract void releaseSlots();

    public abstract boolean areSlotsReleased();

    /**
     * The number of slots.
     */
    public abstract int getCapacity();

    /**
     * The number of groups that can be added before the table must grow.
     */
    public final int getAvailableGroups()
    {
        return maxGroupCount - groupCount;
    }

    /**
     * Sets the number of groups that the table has room for until it grows.
     */
    protected final void setMaxGroupCount(int maxGroupCount)
    {
        this.maxGroupCount = maxGroupCount;
    }

    /**
     * The most memory that {@link #grow} takes next to the present arrays.
     */
    public abstract long getGrowthInBytes();

    public abstract void grow();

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

    /**
     * Returns the group id of the null key, or -1 if it has no group.
     */
    public final int getNullGroupId()
    {
        return nullGroupId;
    }

    public final int getGroupCount()
    {
        return groupCount;
    }
}
