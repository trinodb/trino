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
package io.trino.sql.planner.optimizations;

import com.google.common.collect.ImmutableList;
import io.trino.Session;
import io.trino.metadata.Metadata;
import io.trino.operator.RetryPolicy;
import io.trino.spi.connector.WriterScalingOptions;
import io.trino.sql.planner.Partitioning;
import io.trino.sql.planner.PartitioningHandle;
import io.trino.sql.planner.PartitioningScheme;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SystemPartitioningHandle;
import io.trino.sql.planner.plan.TableWriterNode.WriterTarget;

import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;

import static com.google.common.base.Verify.verify;
import static io.trino.SystemSessionProperties.getMaxWriterTaskCount;
import static io.trino.SystemSessionProperties.getRetryPolicy;
import static io.trino.SystemSessionProperties.isRedistributeWrites;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_ARBITRARY_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_HASH_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.SCALED_WRITER_HASH_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.SCALED_WRITER_ROUND_ROBIN_DISTRIBUTION;

public final class WriterPartitioning
{
    private WriterPartitioning() {}

    /**
     * Returns the partitioning of the exchange below a table writer, or empty if the writer runs in the
     * stage that produces the rows.
     *
     * @param requiredPartitioning the partitioning that the connector requires, which the rows do not have yet
     */
    public static Optional<PartitioningScheme> writerExchangePartitioning(
            Optional<PartitioningScheme> requiredPartitioning,
            WriterTarget target,
            List<Symbol> inputSymbols,
            boolean scaleWriters,
            Metadata metadata,
            Session session)
    {
        WriterScalingOptions scalingOptions = target.getWriterScalingOptions(metadata, session);
        boolean scaleWriterTasks = scaleWriters && scalingOptions.isWriterTasksScalingEnabled();
        if (requiredPartitioning.isEmpty()) {
            if (!scaleWriterTasks && !isRedistributeWrites(session)) {
                return Optional.empty();
            }
            // use maxWritersTasks to set PartitioningScheme.partitionCount field to limit number of tasks that will take part in executing writing stage
            int maxWriterTasks = target.getMaxWriterTasks(metadata, session).orElse(getMaxWriterTaskCount(session));
            OptionalInt maxWritersNodesCount = getRetryPolicy(session) != RetryPolicy.TASK
                    ? OptionalInt.of(Math.min(maxWriterTasks, getMaxWriterTaskCount(session)))
                    : OptionalInt.empty();
            PartitioningHandle handle = scaleWriterTasks ? SCALED_WRITER_ROUND_ROBIN_DISTRIBUTION : FIXED_ARBITRARY_DISTRIBUTION;
            return Optional.of(new PartitioningScheme(Partitioning.create(handle, ImmutableList.of()), inputSymbols, false, Optional.empty(), OptionalInt.empty(), maxWritersNodesCount));
        }

        if (!scaleWriterTasks || !target.supportsMultipleWritersPerPartition(metadata, session)) {
            return requiredPartitioning;
        }
        PartitioningScheme partitioningScheme = requiredPartitioning.get();
        Partitioning partitioning = partitioningScheme.getPartitioning();
        PartitioningHandle handle = partitioning.getHandle();
        if (handle.equals(FIXED_HASH_DISTRIBUTION)) {
            return Optional.of(partitioningScheme.withPartitioningHandle(SCALED_WRITER_HASH_DISTRIBUTION));
        }
        verify(!(handle.getConnectorHandle() instanceof SystemPartitioningHandle));
        verify(partitioning.getArguments().stream().noneMatch(Partitioning.ArgumentBinding::isConstant),
                "Table writer partitioning has constant arguments");
        return Optional.of(partitioningScheme.withPartitioningHandle(
                new PartitioningHandle(
                        handle.getCatalogHandle(),
                        handle.getTransactionHandle(),
                        handle.getConnectorHandle(),
                        true)));
    }
}
