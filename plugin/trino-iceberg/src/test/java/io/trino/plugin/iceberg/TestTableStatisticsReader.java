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

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.statistics.Estimate;
import io.trino.spi.statistics.TableStatistics;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.PartitionSpecParser;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SchemaParser;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.Table;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicReference;

import static com.google.common.collect.Maps.transformValues;
import static com.google.common.util.concurrent.MoreExecutors.newDirectExecutorService;
import static com.google.common.util.concurrent.Uninterruptibles.awaitUninterruptibly;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.testing.assertions.Assert.assertEventually;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestTableStatisticsReader
{
    @Test
    void testZeroRecordDataFileDoesNotDivideByZero(@TempDir Path tempDir)
    {
        Schema schema = new Schema(optional(1, "a", Types.LongType.get()));
        HadoopTables hadoopTables = new HadoopTables();
        Table table = hadoopTables.create(
                schema,
                PartitionSpec.unpartitioned(),
                SortOrder.unsorted(),
                ImmutableMap.of(),
                tempDir.resolve("empty_file_table").toUri().toString());

        Metrics emptyFileMetrics = new Metrics(
                0L,
                ImmutableMap.of(1, 48L),
                ImmutableMap.of(1, 0L),
                ImmutableMap.of(1, 0L),
                ImmutableMap.of(),
                ImmutableMap.of(),
                ImmutableMap.of());
        DataFile emptyDataFile = DataFiles.builder(PartitionSpec.unpartitioned())
                .withPath(tempDir.resolve("empty_file_table/data/empty.parquet").toUri().toString())
                .withFormat(FileFormat.PARQUET)
                .withFileSizeInBytes(48L)
                .withRecordCount(0L)
                .withMetrics(emptyFileMetrics)
                .build();
        table.newFastAppend()
                .appendFile(emptyDataFile)
                .commit();

        IcebergColumnHandle column = IcebergColumnHandle.optional(ColumnIdentity.primitiveColumnIdentity(1, "a"))
                .columnType(BIGINT)
                .build();
        TableStatistics statistics = TableStatisticsReader.makeTableStatistics(
                TESTING_TYPE_MANAGER,
                table,
                OptionalLong.of(table.currentSnapshot().snapshotId()),
                TupleDomain.all(),
                TupleDomain.all(),
                ImmutableSet.of(column),
                newDirectExecutorService());

        assertThat(statistics.getRowCount()).isEqualTo(Estimate.of(0));
        assertThat(statistics.getColumnStatistics()).isEmpty();
    }

    @Test
    void testFailedLoadOfAnotherQuery(@TempDir Path tempDir)
            throws Exception
    {
        BaseTable table = (BaseTable) new HadoopTables().create(
                new Schema(optional(1, "a", Types.LongType.get())),
                PartitionSpec.unpartitioned(),
                SortOrder.unsorted(),
                ImmutableMap.of(),
                tempDir.resolve("failed_load_table").toUri().toString());
        table.newFastAppend()
                .appendFile(DataFiles.builder(PartitionSpec.unpartitioned())
                        .withPath(tempDir.resolve("failed_load_table/data/file.parquet").toUri().toString())
                        .withFormat(FileFormat.PARQUET)
                        .withFileSizeInBytes(48L)
                        .withRecordCount(5L)
                        .build())
                .commit();

        // Both queries read the same metadata file, and the load of the first one fails while the second one waits for it
        CountDownLatch firstLoadStarted = new CountDownLatch(1);
        CountDownLatch failFirstLoad = new CountDownLatch(1);
        Table firstTable = new BaseTable(table.operations(), table.name())
        {
            @Override
            public FileIO io()
            {
                firstLoadStarted.countDown();
                awaitUninterruptibly(failFirstLoad);
                throw new RuntimeException("first query was cancelled");
            }
        };

        TableStatisticsReader reader = new TableStatisticsReader(TESTING_TYPE_MANAGER, newDirectExecutorService(), new IcebergConfig());
        IcebergTableHandle tableHandle = tableHandle(table);
        IcebergColumnHandle column = IcebergColumnHandle.optional(ColumnIdentity.primitiveColumnIdentity(1, "a"))
                .columnType(BIGINT)
                .build();
        AtomicReference<Thread> secondThread = new AtomicReference<>();
        try (ExecutorService executor = newCachedThreadPool(daemonThreadsNamed("test-failed-load-%s"))) {
            try {
                Future<TableStatistics> first = executor.submit(() -> reader.getTableStatistics(tableHandle, ImmutableSet.of(column), firstTable));
                assertThat(firstLoadStarted.await(10, SECONDS)).isTrue();
                Future<TableStatistics> second = executor.submit(() -> {
                    secondThread.set(Thread.currentThread());
                    return reader.getTableStatistics(tableHandle, ImmutableSet.of(column), table);
                });
                assertEventually(() -> assertThat(secondThread.get()).isNotNull()
                        .extracting(Thread::getState).isEqualTo(Thread.State.WAITING));
                assertThat(second).isNotDone();
                failFirstLoad.countDown();

                assertThatThrownBy(() -> first.get(10, SECONDS)).hasStackTraceContaining("first query was cancelled");
                TableStatistics statistics = second.get(10, SECONDS);
                assertThat(statistics.getRowCount()).isEqualTo(Estimate.of(5));
                assertThat(statistics.getColumnStatistics()).containsOnlyKeys(column);
            }
            finally {
                failFirstLoad.countDown();
            }
        }
    }

    private static IcebergTableHandle tableHandle(Table table)
    {
        return new IcebergTableHandle(
                "schema",
                "table",
                TableType.DATA,
                OptionalLong.of(table.currentSnapshot().snapshotId()),
                SchemaParser.toJson(table.schema()),
                OptionalInt.of(table.spec().specId()),
                transformValues(table.specs(), PartitionSpecParser::toJson),
                Optional.empty(),
                2,
                TupleDomain.all(),
                TupleDomain.all(),
                ImmutableSet.of(),
                OptionalLong.empty(),
                ImmutableSet.of(),
                Optional.empty(),
                table.location(),
                table.properties(),
                Optional.empty(),
                false,
                Optional.empty(),
                ImmutableSet.of(),
                Optional.empty());
    }
}
