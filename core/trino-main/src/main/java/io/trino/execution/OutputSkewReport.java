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
import static java.lang.Math.min;
import static java.util.Objects.requireNonNull;

/**
 * The keys that hold many of the rows a task has partitioned for the next stage.
 *
 * @param rowCount the rows the task has partitioned
 * @param hotKeys the hottest keys first
 */
public record OutputSkewReport(long rowCount, List<HotKey> hotKeys)
{
    public OutputSkewReport
    {
        checkArgument(rowCount >= 0, "rowCount is negative");
        hotKeys = ImmutableList.copyOf(hotKeys);
    }

    /**
     * The share of all rows that makes a key hot.
     */
    public static double minHotKeyShare(int partitionCount)
    {
        return min(0.05, 4.0 / partitionCount);
    }

    /**
     * @param key the partitioning arguments, encoded by {@link io.trino.operator.output.PartitioningKeySerde}
     * @param homePartition the partition the output partitioning gives the key
     * @param rowCount an estimate of the rows with the key, which leans low
     */
    public record HotKey(Slice key, int homePartition, long rowCount)
    {
        public HotKey
        {
            requireNonNull(key, "key is null");
            checkArgument(homePartition >= 0, "homePartition is negative");
            checkArgument(rowCount >= 0, "rowCount is negative");
        }
    }
}
