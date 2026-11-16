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
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.connector.ConnectorSplit;
import io.trino.spi.connector.ConnectorSplitSource;
import io.trino.spi.connector.DynamicFilterSnapshot;
import io.trino.spi.predicate.Domain;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Table;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.CloseableIterator;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;

import static io.airlift.concurrent.MoreFutures.toCompletableFuture;
import static io.trino.plugin.iceberg.ExpressionConverter.toIcebergExpression;
import static io.trino.plugin.iceberg.IcebergErrorCode.ICEBERG_INVALID_METADATA;
import static io.trino.plugin.iceberg.IcebergTypes.convertIcebergValueToTrino;
import static io.trino.plugin.iceberg.IcebergUtil.getFileScanPartitionSpec;
import static io.trino.spi.type.TypeUtils.writeNativeValue;
import static java.util.Objects.requireNonNull;
import static org.apache.iceberg.util.SnapshotUtil.schemaFor;

/// Returns distinct identity partition values as a single split, without reading data files.
public class PartitionValuesSplitSource
        implements ConnectorSplitSource
{
    private final Table icebergTable;
    private final IcebergTableHandle tableHandle;
    private final ExecutorService planningExecutor;
    private final ListeningExecutorService executor;
    private boolean finished;

    public PartitionValuesSplitSource(
            Table icebergTable,
            IcebergTableHandle tableHandle,
            ExecutorService planningExecutor,
            ListeningExecutorService executor)
    {
        this.icebergTable = requireNonNull(icebergTable, "icebergTable is null");
        this.tableHandle = requireNonNull(tableHandle, "tableHandle is null");
        this.planningExecutor = requireNonNull(planningExecutor, "planningExecutor is null");
        this.executor = requireNonNull(executor, "executor is null");
    }

    @Override
    public CompletableFuture<List<ConnectorSplit>> getNextBatch(int maxSize, DynamicFilterSnapshot dynamicFilterSnapshot)
    {
        finished = true;
        return toCompletableFuture(executor.submit(() -> ImmutableList.of(readPartitionValues())));
    }

    private PartitionValuesSplit readPartitionValues()
    {
        List<IcebergColumnHandle> outputColumns = ImmutableList.copyOf(tableHandle.getPartitionValuesColumns());
        Map<IcebergColumnHandle, Domain> enforcedDomains = tableHandle.getEnforcedPredicate().getDomains().orElseThrow();

        // Also read columns used only by the predicate
        Map<Integer, IcebergColumnHandle> columns = new LinkedHashMap<>();
        outputColumns.forEach(column -> columns.put(column.getId(), column));
        enforcedDomains.keySet().forEach(column -> columns.put(column.getId(), column));
        List<IcebergColumnHandle> readColumns = ImmutableList.copyOf(columns.values());

        Set<List<Object>> rows = new LinkedHashSet<>();
        Map<Integer, PartitionSpec> specs = icebergTable.specs();
        try (CloseableIterable<FileScanTask> tasks = icebergTable.newScan()
                .useSnapshot(tableHandle.getSnapshotId().orElseThrow())
                .filter(toIcebergExpression(tableHandle.getEnforcedPredicate(), schemaFor(icebergTable, tableHandle.getSnapshotId().orElseThrow())))
                .planWith(planningExecutor)
                .planFiles();
                CloseableIterator<FileScanTask> iterator = tasks.iterator()) {
            while (iterator.hasNext()) {
                FileScanTask task = iterator.next();
                if (task.file().recordCount() == 0) {
                    continue;
                }
                PartitionSpec spec = getFileScanPartitionSpec(task, specs);
                List<Object> values = new ArrayList<>(readColumns.size());
                for (IcebergColumnHandle column : readColumns) {
                    values.add(partitionValue(task, spec, column));
                }
                if (matchesEnforcedPredicate(readColumns, values, enforcedDomains)) {
                    rows.add(values.subList(0, outputColumns.size()));
                }
            }
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }

        ImmutableList.Builder<Integer> columnIds = ImmutableList.builder();
        ImmutableList.Builder<Block> blocks = ImmutableList.builder();
        for (int index = 0; index < outputColumns.size(); index++) {
            IcebergColumnHandle column = outputColumns.get(index);
            BlockBuilder builder = column.getType().createBlockBuilder(null, rows.size());
            for (List<Object> row : rows) {
                writeNativeValue(column.getType(), builder, row.get(index));
            }
            columnIds.add(column.getId());
            blocks.add(builder.build());
        }
        return new PartitionValuesSplit(columnIds.build(), blocks.build());
    }

    private static Object partitionValue(FileScanTask task, PartitionSpec spec, IcebergColumnHandle column)
    {
        List<PartitionField> fields = spec.fields();
        for (int index = 0; index < fields.size(); index++) {
            PartitionField field = fields.get(index);
            if (field.transform().isIdentity() && field.sourceId() == column.getId()) {
                org.apache.iceberg.types.Type icebergType = spec.partitionType().field(field.fieldId()).type();
                return convertIcebergValueToTrino(icebergType, task.file().partition().get(index, Object.class));
            }
        }
        throw new TrinoException(ICEBERG_INVALID_METADATA, "Column %s is not an identity partition column in spec %s".formatted(column.getName(), spec.specId()));
    }

    private static boolean matchesEnforcedPredicate(List<IcebergColumnHandle> columns, List<Object> values, Map<IcebergColumnHandle, Domain> domains)
    {
        for (Entry<IcebergColumnHandle, Domain> entry : domains.entrySet()) {
            if (!entry.getValue().includesNullableValue(values.get(columns.indexOf(entry.getKey())))) {
                return false;
            }
        }
        return true;
    }

    @Override
    public boolean isFinished()
    {
        return finished;
    }

    @Override
    public void close() {}
}
