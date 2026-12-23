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
package io.trino.execution.scheduler.faulttolerant;

import io.airlift.units.DataSize;
import io.trino.Session;
import io.trino.sql.planner.MergePartitioningHandle;
import io.trino.sql.planner.PartitioningHandle;

import java.util.function.IntSupplier;
import java.util.function.LongSupplier;

import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.SystemSessionProperties.FAULT_TOLERANT_EXECUTION_ARBITRARY_DISTRIBUTION_COMPUTE_TASK_TARGET_SIZE_MAX;
import static io.trino.SystemSessionProperties.FAULT_TOLERANT_EXECUTION_ARBITRARY_DISTRIBUTION_COMPUTE_TASK_TARGET_SIZE_MIN;
import static io.trino.SystemSessionProperties.FAULT_TOLERANT_EXECUTION_ARBITRARY_DISTRIBUTION_WRITE_TASK_TARGET_SIZE_MAX;
import static io.trino.SystemSessionProperties.FAULT_TOLERANT_EXECUTION_ARBITRARY_DISTRIBUTION_WRITE_TASK_TARGET_SIZE_MIN;
import static io.trino.SystemSessionProperties.getFaultTolerantExecutionArbitraryDistributionComputeTaskTargetSizeGrowthFactor;
import static io.trino.SystemSessionProperties.getFaultTolerantExecutionArbitraryDistributionComputeTaskTargetSizeGrowthPeriod;
import static io.trino.SystemSessionProperties.getFaultTolerantExecutionArbitraryDistributionComputeTaskTargetSizeMax;
import static io.trino.SystemSessionProperties.getFaultTolerantExecutionArbitraryDistributionComputeTaskTargetSizeMin;
import static io.trino.SystemSessionProperties.getFaultTolerantExecutionArbitraryDistributionWriteTaskTargetSizeGrowthFactor;
import static io.trino.SystemSessionProperties.getFaultTolerantExecutionArbitraryDistributionWriteTaskTargetSizeGrowthPeriod;
import static io.trino.SystemSessionProperties.getFaultTolerantExecutionArbitraryDistributionWriteTaskTargetSizeMax;
import static io.trino.SystemSessionProperties.getFaultTolerantExecutionArbitraryDistributionWriteTaskTargetSizeMin;
import static io.trino.SystemSessionProperties.getFaultTolerantExecutionHashDistributionComputeTaskTargetSize;
import static io.trino.SystemSessionProperties.getFaultTolerantExecutionHashDistributionComputeTasksToNodesMinRatio;
import static io.trino.SystemSessionProperties.getFaultTolerantExecutionHashDistributionWriteTaskTargetMaxCount;
import static io.trino.SystemSessionProperties.getFaultTolerantExecutionHashDistributionWriteTaskTargetSize;
import static io.trino.SystemSessionProperties.getFaultTolerantExecutionHashDistributionWriteTasksToNodesMinRatio;
import static io.trino.SystemSessionProperties.getFaultTolerantExecutionMaxTaskSplitCount;
import static io.trino.SystemSessionProperties.getFaultTolerantExecutionStandardSplitSize;
import static io.trino.sql.planner.SystemPartitioningHandle.COORDINATOR_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_ARBITRARY_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_HASH_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.SCALED_WRITER_HASH_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.SCALED_WRITER_ROUND_ROBIN_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.SINGLE_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.SOURCE_DISTRIBUTION;
import static java.lang.Math.round;
import static java.lang.Math.toIntExact;

/**
 * Parameters the split assigner uses to decide how much input goes into each task of a stage.
 * These describe input size and parallelism, not the task's memory reservation.
 */
sealed interface TaskSizing
{
    static TaskSizing forStage(Session session, PartitioningHandle partitioning, IntSupplier activeNodeCount)
    {
        if (partitioning.equals(SINGLE_DISTRIBUTION) || partitioning.equals(COORDINATOR_DISTRIBUTION)) {
            return new Single();
        }

        long standardSplitSizeInBytes = getFaultTolerantExecutionStandardSplitSize(session).toBytes();
        int maxSplitCount = getFaultTolerantExecutionMaxTaskSplitCount(session);
        DataSize computeMinSize = getFaultTolerantExecutionArbitraryDistributionComputeTaskTargetSizeMin(session);
        DataSize computeMaxSize = getFaultTolerantExecutionArbitraryDistributionComputeTaskTargetSizeMax(session);
        checkTargetSizeRange(
                FAULT_TOLERANT_EXECUTION_ARBITRARY_DISTRIBUTION_COMPUTE_TASK_TARGET_SIZE_MIN,
                computeMinSize,
                FAULT_TOLERANT_EXECUTION_ARBITRARY_DISTRIBUTION_COMPUTE_TASK_TARGET_SIZE_MAX,
                computeMaxSize);
        Arbitrary arbitraryCompute = new Arbitrary(
                getFaultTolerantExecutionArbitraryDistributionComputeTaskTargetSizeGrowthPeriod(session),
                getFaultTolerantExecutionArbitraryDistributionComputeTaskTargetSizeGrowthFactor(session),
                computeMinSize.toBytes(),
                computeMaxSize.toBytes(),
                standardSplitSizeInBytes,
                maxSplitCount);
        DataSize writeMinSize = getFaultTolerantExecutionArbitraryDistributionWriteTaskTargetSizeMin(session);
        DataSize writeMaxSize = getFaultTolerantExecutionArbitraryDistributionWriteTaskTargetSizeMax(session);
        checkTargetSizeRange(
                FAULT_TOLERANT_EXECUTION_ARBITRARY_DISTRIBUTION_WRITE_TASK_TARGET_SIZE_MIN,
                writeMinSize,
                FAULT_TOLERANT_EXECUTION_ARBITRARY_DISTRIBUTION_WRITE_TASK_TARGET_SIZE_MAX,
                writeMaxSize);
        Arbitrary arbitraryWrite = new Arbitrary(
                getFaultTolerantExecutionArbitraryDistributionWriteTaskTargetSizeGrowthPeriod(session),
                getFaultTolerantExecutionArbitraryDistributionWriteTaskTargetSizeGrowthFactor(session),
                writeMinSize.toBytes(),
                writeMaxSize.toBytes(),
                standardSplitSizeInBytes,
                maxSplitCount);
        if (partitioning.equals(FIXED_ARBITRARY_DISTRIBUTION) || partitioning.equals(SOURCE_DISTRIBUTION)) {
            return arbitraryCompute;
        }
        if (partitioning.equals(SCALED_WRITER_ROUND_ROBIN_DISTRIBUTION)) {
            return arbitraryWrite;
        }
        if (partitioning.equals(FIXED_HASH_DISTRIBUTION)) {
            return new Hash(
                    getFaultTolerantExecutionHashDistributionComputeTaskTargetSize(session).toBytes(),
                    toIntExact(round(getFaultTolerantExecutionHashDistributionComputeTasksToNodesMinRatio(session) * activeNodeCount.getAsInt())),
                    Integer.MAX_VALUE); // compute tasks are bounded by the number of partitions
        }
        if (partitioning.equals(SCALED_WRITER_HASH_DISTRIBUTION)
                || partitioning.getCatalogHandle().isPresent()
                || partitioning.getConnectorHandle() instanceof MergePartitioningHandle) {
            return new Hash(
                    getFaultTolerantExecutionHashDistributionWriteTaskTargetSize(session).toBytes(),
                    toIntExact(round(getFaultTolerantExecutionHashDistributionWriteTasksToNodesMinRatio(session) * activeNodeCount.getAsInt())),
                    getFaultTolerantExecutionHashDistributionWriteTaskTargetMaxCount(session));
        }
        throw new IllegalArgumentException("Unexpected partitioning: " + partitioning);
    }

    private static void checkTargetSizeRange(String minProperty, DataSize minSize, String maxProperty, DataSize maxSize)
    {
        checkArgument(maxSize.compareTo(minSize) >= 0, "%s %s is smaller than %s %s", maxProperty, maxSize, minProperty, minSize);
    }

    /**
     * All splits go to one task; there is no input size target.
     */
    record Single()
            implements TaskSizing {}

    /**
     * Splits are batched by estimated bytes and split count, with a byte target that grows as tasks are created.
     */
    record Arbitrary(int growthPeriod, double growthFactor, long minSizeInBytes, long maxSizeInBytes, long standardSplitSizeInBytes, int maxSplitCount)
            implements TaskSizing {}

    /**
     * Partitioned input is grouped using a byte target adjusted toward the desired range of task counts.
     */
    record Hash(long targetSizeInBytes, int minTaskCount, int maxTaskCount)
            implements TaskSizing
    {
        long effectiveTargetSizeInBytes(LongSupplier partitionedInputBytes)
        {
            if (minTaskCount == 0 && maxTaskCount == Integer.MAX_VALUE) {
                return targetSizeInBytes;
            }
            long totalBytes = partitionedInputBytes.getAsLong();
            long target = targetSizeInBytes;
            if (totalBytes / target > maxTaskCount) {
                target = (totalBytes + maxTaskCount - 1) / maxTaskCount;
            }
            if (totalBytes / target < minTaskCount) {
                target = Math.max(totalBytes / minTaskCount, 1);
            }
            return target;
        }
    }
}
