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
package io.trino.plugin.iceberg;

import com.google.common.collect.ImmutableList;
import com.google.common.util.concurrent.ListeningExecutorService;
import com.google.inject.Inject;
import io.trino.filesystem.cache.SplitAffinityProvider;
import io.trino.plugin.base.classloader.ClassLoaderSafeConnectorSplitSource;
import io.trino.plugin.iceberg.functions.tablechanges.TableChangesFunctionHandle;
import io.trino.plugin.iceberg.functions.tablechanges.TableChangesSplitSource;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorExpressionEvaluator;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorSplitManager;
import io.trino.spi.connector.ConnectorSplitSource;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.ConnectorTransactionHandle;
import io.trino.spi.connector.Constraint;
import io.trino.spi.connector.FixedSplitSource;
import io.trino.spi.function.table.ConnectorTableFunctionHandle;
import io.trino.spi.type.TypeManager;
import org.apache.iceberg.CombinedScanTask;
import org.apache.iceberg.DataOperations;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Scan;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.metrics.InMemoryMetricsReporter;
import org.apache.iceberg.metrics.MetricsReporter;
import org.apache.iceberg.types.TypeUtil;
import org.apache.iceberg.util.SnapshotUtil;

import java.util.Set;
import java.util.concurrent.ExecutorService;

import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.plugin.iceberg.IcebergSessionProperties.getMinimumAssignedSplitWeight;
import static io.trino.plugin.iceberg.IcebergUtil.withPrivateMetadata;
import static io.trino.spi.connector.FixedSplitSource.emptySplitSource;
import static java.util.Objects.requireNonNull;
import static org.apache.iceberg.util.SnapshotUtil.schemaFor;

public class IcebergSplitManager
        implements ConnectorSplitManager
{
    private final IcebergTransactionManager transactionManager;
    private final TypeManager typeManager;
    private final IcebergFileSystemFactory fileSystemFactory;
    private final ListeningExecutorService splitSourceExecutor;
    private final ExecutorService icebergPlanningExecutor;
    private final SplitAffinityProvider splitAffinityProvider;
    private final ConnectorExpressionEvaluator evaluator;

    @Inject
    public IcebergSplitManager(
            IcebergTransactionManager transactionManager,
            TypeManager typeManager,
            IcebergFileSystemFactory fileSystemFactory,
            @ForIcebergSplitSource ListeningExecutorService splitSourceExecutor,
            @ForIcebergSplitManager ExecutorService icebergPlanningExecutor,
            SplitAffinityProvider splitAffinityProvider,
            ConnectorExpressionEvaluator evaluator)
    {
        this.transactionManager = requireNonNull(transactionManager, "transactionManager is null");
        this.typeManager = requireNonNull(typeManager, "typeManager is null");
        this.fileSystemFactory = requireNonNull(fileSystemFactory, "fileSystemFactory is null");
        this.splitSourceExecutor = requireNonNull(splitSourceExecutor, "splitSourceExecutor is null");
        this.icebergPlanningExecutor = requireNonNull(icebergPlanningExecutor, "icebergPlanningExecutor is null");
        this.splitAffinityProvider = requireNonNull(splitAffinityProvider, "splitAffinityProvider is null");
        this.evaluator = requireNonNull(evaluator, "evaluator is null");
    }

    @Override
    public ConnectorSplitSource getSplits(
            ConnectorTransactionHandle transaction,
            ConnectorSession session,
            ConnectorTableHandle handle,
            Set<ColumnHandle> dynamicFilterColumns,
            Constraint constraint)
    {
        if (handle instanceof IcebergMetadataAggregationTableHandle aggregationHandle) {
            if (aggregationHandle.rows().isEmpty()) {
                return emptySplitSource();
            }
            return new FixedSplitSource(new IcebergMetadataAggregationSplit(aggregationHandle.rows()));
        }
        IcebergTableHandle table = (IcebergTableHandle) handle;

        if (table.getSnapshotId().isEmpty()) {
            if (table.isRecordScannedFiles()) {
                return new FixedSplitSource(ImmutableList.of(), ImmutableList.of());
            }
            return emptySplitSource();
        }

        IcebergMetadata icebergMetadata = transactionManager.get(transaction, session.getIdentity());
        Table icebergTable = icebergMetadata.getIcebergTable(session, table.getSchemaTableName());
        InMemoryMetricsReporter metricsReporter = new InMemoryMetricsReporter();
        Scan scan = getScan(session, icebergMetadata, icebergTable, table, metricsReporter, icebergPlanningExecutor);

        IcebergSplitSource splitSource = new IcebergSplitSource(
                fileSystemFactory,
                session,
                table,
                icebergTable,
                scan,
                table.getMaxScannedFileSize(),
                constraint,
                typeManager,
                table.isRecordScannedFiles(),
                getMinimumAssignedSplitWeight(session),
                splitAffinityProvider,
                metricsReporter,
                splitSourceExecutor,
                dynamicFilterColumns,
                evaluator);

        return new ClassLoaderSafeConnectorSplitSource(splitSource, IcebergSplitManager.class.getClassLoader());
    }

    private Scan<?, FileScanTask, CombinedScanTask> getScan(ConnectorSession session, IcebergMetadata icebergMetadata, Table icebergTable, IcebergTableHandle table, MetricsReporter metricsReporter, ExecutorService executor)
    {
        long toSnapshotId = table.getSnapshotId().orElseThrow();
        if (icebergMetadata.getIncrementalRefreshFromSnapshot().isPresent()) {
            long fromSnapshotId = icebergMetadata.getIncrementalRefreshFromSnapshot().orElseThrow();
            // Matching on parent ids keeps the append scan usable after the start snapshot expires.
            if (SnapshotUtil.isParentAncestorOf(icebergTable, toSnapshotId, fromSnapshotId)) {
                boolean containsModifiedRows = false;
                for (Snapshot snapshot : SnapshotUtil.ancestorsBetween(icebergTable, toSnapshotId, fromSnapshotId)) {
                    if (snapshot.operation().equals(DataOperations.OVERWRITE) || snapshot.operation().equals(DataOperations.DELETE)) {
                        containsModifiedRows = true;
                        break;
                    }
                }
                if (!containsModifiedRows) {
                    return withPrivateMetadata(icebergTable).newIncrementalAppendScan()
                            .fromSnapshotExclusive(fromSnapshotId)
                            .toSnapshot(toSnapshotId)
                            .planWith(executor)
                            .metricsReporter(metricsReporter);
                }
            }
            // The interval is empty, unavailable, or contains modifications, so rebuild at the selected snapshot.
            icebergMetadata.disableIncrementalRefresh();
        }

        Schema schema = schemaFor(icebergTable, toSnapshotId);
        Set<Integer> projectedIds = table.getProjectedColumns().stream()
                .map(IcebergColumnHandle::getId)
                .filter(id -> schema.findField(id) != null) // Newly added column may not be found in current snapshot schema until new files are added
                .collect(toImmutableSet());

        // Reading a snapshot other than the current one scans a private copy of shared metadata, while the split
        // source keeps the loaded table for its encryption manager
        return icebergMetadata.getIcebergTable(session, table).newScan()
                .useSnapshot(toSnapshotId)
                .project(TypeUtil.select(schema, projectedIds)) // Using Scan.project method because Scan.select throws an exception for nested variant
                .planWith(executor)
                .metricsReporter(metricsReporter);
    }

    @Override
    public ConnectorSplitSource getSplits(
            ConnectorTransactionHandle transaction,
            ConnectorSession session,
            ConnectorTableFunctionHandle function)
    {
        if (function instanceof TableChangesFunctionHandle functionHandle) {
            Table icebergTable = transactionManager.get(transaction, session.getIdentity()).getIcebergTable(session, functionHandle.schemaTableName());

            TableChangesSplitSource tableChangesSplitSource = new TableChangesSplitSource(
                    icebergTable,
                    withPrivateMetadata(icebergTable).newIncrementalChangelogScan()
                            .fromSnapshotExclusive(functionHandle.startSnapshotId())
                            .toSnapshot(functionHandle.endSnapshotId()));
            return new ClassLoaderSafeConnectorSplitSource(tableChangesSplitSource, IcebergSplitManager.class.getClassLoader());
        }

        throw new IllegalStateException("Unknown table function: " + function);
    }
}
