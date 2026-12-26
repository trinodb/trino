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
package io.trino.execution;

import com.google.common.collect.ImmutableList;
import io.airlift.slice.Slice;

import java.util.List;

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

/**
 * The keys whose rows a task spreads over several partitions of its output. A higher version replaces every key of a lower one.
 */
public record SaltedKeys(long version, List<SaltedKey> keys)
{
    public SaltedKeys
    {
        checkArgument(version > 0, "version must be positive");
        keys = ImmutableList.copyOf(keys);
    }

    /**
     * @param key the partitioning arguments, encoded by {@link io.trino.operator.output.PartitioningKeySerde}
     * @param homePartition the partition the output partitioning gives the key
     * @param targetPartitions the partitions that take the rows in turn, with the home partition when it is to keep a share
     */
    public record SaltedKey(Slice key, int homePartition, List<Integer> targetPartitions)
    {
        public SaltedKey
        {
            requireNonNull(key, "key is null");
            checkArgument(homePartition >= 0, "homePartition is negative");
            targetPartitions = ImmutableList.copyOf(targetPartitions);
            checkArgument(!targetPartitions.isEmpty(), "targetPartitions is empty");
        }
    }
}
