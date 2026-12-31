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
package io.trino.operator.output;

import io.trino.Session;
import io.trino.operator.PartitionFunction;
import io.trino.spi.type.Type;
import io.trino.sql.planner.PartitionFunctionProvider;
import io.trino.sql.planner.PartitioningHandle;
import io.trino.sql.planner.PartitioningScheme;

import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;

import static io.trino.SystemSessionProperties.getSkewedPartitionMinDataProcessedRebalanceThreshold;
import static io.trino.SystemSessionProperties.getWriterScalingMinDataProcessed;
import static io.trino.operator.output.SkewedPartitionRebalancer.createPartitionFunction;
import static io.trino.operator.output.SkewedPartitionRebalancer.getTaskCount;
import static io.trino.sql.planner.LocalExecutionPlanner.getPartitionedWriterCountBasedOnMemory;
import static java.lang.Math.ceil;
import static java.util.Objects.requireNonNull;

/**
 * The function that routes rows to a fragment's output partitions. Scaled writers also get a
 * rebalancer, which spreads a skewed partition over more writer tasks.
 */
public record OutputPartitionFunction(PartitionFunction partitionFunction, Optional<SkewedPartitionRebalancer> rebalancer)
{
    public OutputPartitionFunction
    {
        requireNonNull(partitionFunction, "partitionFunction is null");
        requireNonNull(rebalancer, "rebalancer is null");
    }

    public static OutputPartitionFunction create(
            Session session,
            PartitionFunctionProvider partitionFunctionProvider,
            PartitioningScheme scheme,
            OptionalInt outputSkewedBucketCount,
            List<Type> partitionChannelTypes)
    {
        PartitioningHandle handle = scheme.getPartitioning().getHandle();
        if (outputSkewedBucketCount.isEmpty()) {
            return new OutputPartitionFunction(
                    partitionFunctionProvider.getPartitionFunction(
                            session,
                            handle,
                            partitionChannelTypes,
                            scheme.getBucketToPartition()
                                    .orElseThrow(() -> new IllegalArgumentException("Bucket to partition must be set before a partition function can be created"))),
                    Optional.empty());
        }
        PartitionFunction partitionFunction = createPartitionFunction(session, partitionFunctionProvider, handle, outputSkewedBucketCount.orElseThrow(), partitionChannelTypes);
        // Keep the task bucket count to 50% of total local writers
        int taskBucketCount = (int) ceil(0.5 * getPartitionedWriterCountBasedOnMemory(session));
        return new OutputPartitionFunction(
                partitionFunction,
                Optional.of(new SkewedPartitionRebalancer(
                        partitionFunction.partitionCount(),
                        getTaskCount(scheme),
                        taskBucketCount,
                        getWriterScalingMinDataProcessed(session).toBytes(),
                        getSkewedPartitionMinDataProcessedRebalanceThreshold(session).toBytes())));
    }
}
