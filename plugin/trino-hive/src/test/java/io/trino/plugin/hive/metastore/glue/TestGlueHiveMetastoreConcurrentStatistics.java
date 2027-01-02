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
package io.trino.plugin.hive.metastore.glue;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import io.trino.metastore.Column;
import io.trino.metastore.Database;
import io.trino.metastore.HiveBasicStatistics;
import io.trino.metastore.HiveColumnStatistics;
import io.trino.metastore.Partition;
import io.trino.metastore.PartitionStatistics;
import io.trino.metastore.PartitionWithStatistics;
import io.trino.metastore.Table;
import io.trino.plugin.base.util.AutoCloseableCloser;
import io.trino.plugin.hive.FlociS3AndGlue;
import io.trino.plugin.hive.metastore.glue.GlueHiveMetastore.TableKind;
import io.trino.spi.catalog.CatalogName;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;
import software.amazon.awssdk.services.glue.GlueClient;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;

import static io.trino.metastore.HiveType.HIVE_STRING;
import static io.trino.metastore.PrincipalPrivileges.NO_PRIVILEGES;
import static io.trino.metastore.StatisticsUpdateMode.MERGE_INCREMENTAL;
import static io.trino.metastore.StatisticsUpdateMode.OVERWRITE_ALL;
import static io.trino.plugin.hive.HiveStorageFormat.PARQUET;
import static io.trino.plugin.hive.TableType.EXTERNAL_TABLE;
import static io.trino.plugin.hive.metastore.MetastoreUtil.getHiveBasicStatistics;
import static io.trino.plugin.hive.metastore.glue.GlueMetastoreModule.createGlueClient;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static java.util.concurrent.Executors.newFixedThreadPool;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.SAME_THREAD;

@TestInstance(PER_CLASS)
@Execution(SAME_THREAD)
final class TestGlueHiveMetastoreConcurrentStatistics
{
    private static final String DATABASE_NAME = "test_database_" + randomNameSuffix();
    private static final PartitionStatistics ZERO_ROWS = new PartitionStatistics(new HiveBasicStatistics(0, 0, 0, 0), Map.of());
    private static final Set<String> PAUSED_READS = ImmutableSet.of("batchGetPartition", "getTable");

    private final AutoCloseableCloser closer = AutoCloseableCloser.create();
    private final GlueHiveMetastore metastore;
    private volatile CountDownLatch readBarrier;

    TestGlueHiveMetastoreConcurrentStatistics()
    {
        FlociS3AndGlue floci = closer.register(new FlociS3AndGlue());
        String bucketName = "test-glue-concurrent-statistics-" + randomNameSuffix();
        floci.createBucket(bucketName);

        GlueHiveMetastoreConfig config = new GlueHiveMetastoreConfig()
                .setDefaultWarehouseDir("s3://%s/".formatted(bucketName));
        floci.configureGlueHiveMetastore(config);
        GlueClient glueClient = closer.register(createGlueClient(config, ImmutableSet.of()));
        metastore = new GlueHiveMetastore(
                pauseAfterReads(glueClient),
                GlueCache.NOOP,
                new GlueMetastoreStats(),
                floci.createFileSystemFactory(),
                config,
                new CatalogName("test"),
                EnumSet.allOf(TableKind.class));
        metastore.createDatabase(Database.builder()
                .setDatabaseName(DATABASE_NAME)
                .setOwnerName(Optional.empty())
                .setOwnerType(Optional.empty())
                .build());
    }

    @AfterAll
    void tearDown()
            throws Exception
    {
        metastore.dropDatabase(DATABASE_NAME, false);
        closer.close();
    }

    @Test
    void testConcurrentMergeIncrementalPartitionStatistics()
            throws Exception
    {
        Table table = createTable(ImmutableList.of(new Column("part", HIVE_STRING, Optional.empty(), Map.of())));
        try {
            Partition partition = Partition.builder()
                    .setDatabaseName(DATABASE_NAME)
                    .setTableName(table.getTableName())
                    .setValues(ImmutableList.of("a"))
                    .setColumns(table.getDataColumns())
                    .withStorage(storage -> storage
                            .setLocation(Optional.of("/tmp/location/part=a"))
                            .setStorageFormat(PARQUET.toStorageFormat()))
                    .build();
            metastore.addPartitions(DATABASE_NAME, table.getTableName(), ImmutableList.of(new PartitionWithStatistics(partition, "part=a", ZERO_ROWS)));

            runConcurrently(() -> metastore.updatePartitionStatistics(table, MERGE_INCREMENTAL, Map.of("part=a", singleRowStatistics())));

            Partition updated = metastore.getPartition(table, ImmutableList.of("a")).orElseThrow();
            assertThat(getHiveBasicStatistics(updated.getParameters()).getRowCount()).hasValue(2);
            assertThat(metastore.getPartitionColumnStatistics(DATABASE_NAME, table.getTableName(), ImmutableSet.of("part=a"), ImmutableSet.of("value")).get("part=a").get("value").getNullsCount())
                    .hasValue(2);
        }
        finally {
            metastore.dropTable(DATABASE_NAME, table.getTableName(), false);
        }
    }

    @Test
    void testConcurrentMergeIncrementalTableStatistics()
            throws Exception
    {
        Table table = createTable(ImmutableList.of());
        try {
            metastore.updateTableStatistics(DATABASE_NAME, table.getTableName(), OptionalLong.empty(), OVERWRITE_ALL, ZERO_ROWS);
            runConcurrently(() -> metastore.updateTableStatistics(DATABASE_NAME, table.getTableName(), OptionalLong.empty(), MERGE_INCREMENTAL, singleRowStatistics()));

            Table updated = metastore.getTable(DATABASE_NAME, table.getTableName()).orElseThrow();
            assertThat(getHiveBasicStatistics(updated.getParameters()).getRowCount()).hasValue(2);
            assertThat(metastore.getTableColumnStatistics(DATABASE_NAME, table.getTableName(), ImmutableSet.of("value")).get("value").getNullsCount())
                    .hasValue(2);
        }
        finally {
            metastore.dropTable(DATABASE_NAME, table.getTableName(), false);
        }
    }

    private void runConcurrently(Runnable update)
            throws Exception
    {
        ExecutorService executor = newFixedThreadPool(2);
        readBarrier = new CountDownLatch(2);
        try {
            List<Future<?>> futures = ImmutableList.of(executor.submit(update), executor.submit(update));
            for (Future<?> future : futures) {
                future.get(30, SECONDS);
            }
        }
        finally {
            readBarrier = null;
            executor.shutdownNow();
        }
    }

    private Table createTable(List<Column> partitionColumns)
    {
        Table.Builder tableBuilder = Table.builder()
                .setDatabaseName(DATABASE_NAME)
                .setTableName("test_table_" + randomNameSuffix())
                .setTableType(EXTERNAL_TABLE.name())
                .setDataColumns(ImmutableList.of(new Column("value", HIVE_STRING, Optional.empty(), Map.of())))
                .setPartitionColumns(partitionColumns)
                .setOwner(Optional.empty());
        tableBuilder.getStorageBuilder()
                .setLocation(Optional.of("/tmp/location"))
                .setStorageFormat(PARQUET.toStorageFormat());
        Table table = tableBuilder.build();
        metastore.createTable(table, NO_PRIVILEGES);
        return metastore.getTable(DATABASE_NAME, table.getTableName()).orElseThrow();
    }

    private static PartitionStatistics singleRowStatistics()
    {
        return new PartitionStatistics(
                new HiveBasicStatistics(1, 1, 10, 10),
                Map.of("value", HiveColumnStatistics.builder()
                        .setNullsCount(1)
                        .setMaxValueSizeInBytes(0)
                        .setAverageColumnLength(0.0)
                        .setDistinctValuesWithNullCount(1)
                        .build()));
    }

    // Holds each reader after its read until both updates have read, or the timeout passes when the updates are serialized
    private GlueClient pauseAfterReads(GlueClient delegate)
    {
        return (GlueClient) Proxy.newProxyInstance(
                GlueClient.class.getClassLoader(),
                new Class<?>[] {GlueClient.class},
                (_, method, arguments) -> {
                    Object result;
                    try {
                        result = method.invoke(delegate, arguments);
                    }
                    catch (InvocationTargetException e) {
                        throw e.getCause();
                    }
                    CountDownLatch barrier = readBarrier;
                    if (barrier != null && PAUSED_READS.contains(method.getName())) {
                        barrier.countDown();
                        barrier.await(2, SECONDS);
                    }
                    return result;
                });
    }
}
