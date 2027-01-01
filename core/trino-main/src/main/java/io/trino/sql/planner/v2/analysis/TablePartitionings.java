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
package io.trino.sql.planner.v2.analysis;

import io.trino.Session;
import io.trino.cost.TaskCountEstimator;
import io.trino.metadata.TableHandle;
import io.trino.metadata.TableProperties;
import io.trino.metadata.TableProperties.TablePartitioning;
import io.trino.spi.connector.ConnectorBucketNodeMap;
import io.trino.sql.planner.NodePartitioningManager;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.TableScanNode;

import java.util.Optional;
import java.util.function.Function;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.SystemSessionProperties.getTableScanNodePartitioningMinBucketToTaskRatio;
import static io.trino.SystemSessionProperties.isUseTableScanNodePartitioning;
import static io.trino.sql.planner.plan.ChildReplacer.replaceChildren;
import static java.lang.Math.max;
import static java.util.Objects.requireNonNull;

/**
 * Decides which table scans read their table in the partitioning that the connector has for it.
 */
public final class TablePartitionings
{
    private final NodePartitioningManager nodePartitioningManager;
    private final TaskCountEstimator taskCountEstimator;

    public TablePartitionings(NodePartitioningManager nodePartitioningManager, TaskCountEstimator taskCountEstimator)
    {
        this.nodePartitioningManager = requireNonNull(nodePartitioningManager, "nodePartitioningManager is null");
        this.taskCountEstimator = requireNonNull(taskCountEstimator, "taskCountEstimator is null");
    }

    /**
     * Must run after everything that replaces a table handle
     */
    public PlanNode choosePartitionings(PlanNode node, Session session, Function<TableHandle, TableProperties> tableProperties)
    {
        if (node instanceof TableScanNode tableScan) {
            return tableScan.getUseConnectorNodePartitioning().isPresent() ? tableScan : choosePartitioning(tableScan, session, tableProperties);
        }
        return replaceChildren(node, node.getSources().stream()
                .map(source -> choosePartitionings(source, session, tableProperties))
                .collect(toImmutableList()));
    }

    public TableScanNode choosePartitioning(TableScanNode tableScan, Session session, Function<TableHandle, TableProperties> tableProperties)
    {
        Optional<TablePartitioning> partitioning = tableProperties.apply(tableScan.getTable()).getTablePartitioning();
        return tableScan.withUseConnectorNodePartitioning(partitioning.isPresent() && usePartitioning(partitioning.get(), session));
    }

    /**
     * If a table has a fixed bucket to node mapping, the partitioning must be used.
     * Otherwise, the partitioning is used if the number of buckets is greater
     * than some percentage of the available workers.
     */
    private boolean usePartitioning(TablePartitioning partitioning, Session session)
    {
        Optional<ConnectorBucketNodeMap> bucketNodeMap = nodePartitioningManager.getConnectorBucketNodeMap(session, partitioning.partitioningHandle());
        if (bucketNodeMap.map(ConnectorBucketNodeMap::hasFixedMapping).orElse(false)) {
            // The table requires a partitioning across a specific set of nodes, so the partitioning must be used
            return true;
        }
        if (!isUseTableScanNodePartitioning(session)) {
            return false;
        }
        int numberOfBuckets = bucketNodeMap.map(ConnectorBucketNodeMap::getBucketCount)
                .orElseGet(() -> nodePartitioningManager.getNodeCount(session));
        int numberOfTasks = max(taskCountEstimator.estimateSourceDistributedTaskCount(session), 1);
        return (double) numberOfBuckets / numberOfTasks >= getTableScanNodePartitioningMinBucketToTaskRatio(session);
    }
}
