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
import io.trino.Session;
import io.trino.annotation.NotThreadSafe;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.type.Type;

import java.util.List;

import static io.trino.SystemSessionProperties.isDictionaryAggregationEnabled;
import static io.trino.spi.type.TypeUtils.isStructural;

@NotThreadSafe
public interface GroupByHash
{
    static GroupByHash createGroupByHash(
            Session session,
            List<Type> types,
            boolean spillable,
            int expectedSize,
            FlatHashStrategyCompiler hashStrategyCompiler,
            UpdateMemory updateMemory)
    {
        boolean dictionaryAggregationEnabled = isDictionaryAggregationEnabled(session);
        return createGroupByHash(
                types,
                shouldCacheHashValue(spillable, types),
                expectedSize,
                dictionaryAggregationEnabled,
                hashStrategyCompiler,
                updateMemory);
    }

    static boolean shouldCacheHashValue(boolean spillable, List<Type> types)
    {
        // Spillable aggregations should always cache hash values since spilling requires sorting by the hash value
        if (spillable) {
            return true;
        }
        // When 3 or more columns are present, always cache the hash value
        if (types.size() >= 3) {
            return true;
        }

        for (Type type : types) {
            // The presence of any container types should trigger hash value caching since computing the hash and
            // checking valueIdentical is so much more expensive for these values
            if (isStructural(type)) {
                return true;
            }
            // Without the cached hash, every rehash reads the variable width data of every group to compute it again
            if (type.isFlatVariableWidth()) {
                return true;
            }
        }
        // All remaining scenarios will use re-compute the hash on-demand during rehashing
        return false;
    }

    static GroupByHash createGroupByHash(
            List<Type> types,
            boolean cacheHashValue,
            int expectedSize,
            boolean dictionaryAggregationEnabled,
            FlatHashStrategyCompiler hashStrategyCompiler,
            UpdateMemory updateMemory)
    {
        if (types.size() == 1 && LongGroupByHash.isSupportedType(types.get(0))) {
            return new LongGroupByHash(types.get(0), expectedSize, dictionaryAggregationEnabled, updateMemory);
        }
        return new FlatGroupByHash(
                types,
                cacheHashValue,
                expectedSize,
                dictionaryAggregationEnabled,
                hashStrategyCompiler,
                updateMemory);
    }

    long getEstimatedSize();

    /**
     * Returns the most memory that adding {@code newGroups} groups takes in addition to {@link #getEstimatedSize()}. While the
     * table grows, this is for both the old and the new arrays. What depends on the values of the keys is not included: variable
     * width data, and the slots for keys in a small range, which are at most 128 KiB.
     */
    long getMaxGrowthSizeInBytes(int newGroups);

    /**
     * Returns the part of {@link #getEstimatedSize()} held for the current input dictionary,
     * which would soon be rebuilt after a partial aggregation flush.
     */
    long getDictionaryLookBackSizeInBytes();

    /**
     * Returns the part of {@link #getEstimatedSize()} that {@link #startReleasingOutput()} frees.
     */
    long getInputOnlySizeInBytes();

    int getGroupCount();

    default void appendValuesTo(int groupId, PageBuilder pageBuilder)
    {
        appendValuesTo(groupId, 1, pageBuilder);
    }

    /**
     * Appends the values of up to {@code count} consecutive groups, and returns the number of groups appended. If any value varies in
     * size, this stops after the group that fills the page, so at least one group is appended. Otherwise it appends all groups.
     */
    int appendValuesTo(int startGroupId, int count, PageBuilder pageBuilder);

    /**
     * Signals that no more entries will be inserted, and that only calls to {@link GroupByHash#appendValuesTo(int, int, PageBuilder)}
     * or its form for one group, with sequential groupId values, will be observed after this point, allowing the implementation to potentially
     * release memory associated with structures required for inserts or associated with values that have already been
     * output.
     */
    void startReleasingOutput();

    Work<?> addPage(Page page);

    /**
     * The order of new group ids need to be the same as the order of incoming rows,
     * i.e. new group ids should be assigned in rows iteration order
     * Example:
     * rows:      A B C B D A E
     * group ids: 1 2 3 2 4 1 5
     * <p>
     * Only one work may be in progress, so take its result before starting another page.
     */
    Work<int[]> getGroupIds(Page page);

    /**
     * Returns the group id of each row, or -1 for a row whose group does not exist. No groups are added.
     */
    int[] getExistingGroupIds(Page page);

    long getRawHash(int groupId);

    @VisibleForTesting
    int getCapacity();

    GroupByHash copy();
}
