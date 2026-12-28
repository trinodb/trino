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
import com.google.common.collect.ImmutableMap;
import io.trino.filesystem.Location;
import io.trino.filesystem.local.LocalFileSystemFactory;
import io.trino.metastore.Column;
import io.trino.metastore.HiveBasicStatistics;
import io.trino.metastore.HiveColumnStatistics;
import io.trino.metastore.Partition;
import io.trino.metastore.PartitionStatistics;
import io.trino.metastore.PartitionWithStatistics;
import io.trino.metastore.Table;
import io.trino.plugin.hive.TableInvalidationCallback;
import io.trino.plugin.hive.metastore.SemiTransactionalHiveMetastore;
import io.trino.spi.catalog.CatalogName;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.services.glue.GlueClient;
import software.amazon.awssdk.services.glue.model.BatchCreatePartitionRequest;
import software.amazon.awssdk.services.glue.model.BatchCreatePartitionResponse;
import software.amazon.awssdk.services.glue.model.ColumnStatistics;
import software.amazon.awssdk.services.glue.model.CreateTableRequest;
import software.amazon.awssdk.services.glue.model.CreateTableResponse;
import software.amazon.awssdk.services.glue.model.DeleteColumnStatisticsForPartitionRequest;
import software.amazon.awssdk.services.glue.model.DeleteColumnStatisticsForPartitionResponse;
import software.amazon.awssdk.services.glue.model.DeleteColumnStatisticsForTableRequest;
import software.amazon.awssdk.services.glue.model.DeleteColumnStatisticsForTableResponse;
import software.amazon.awssdk.services.glue.model.EntityNotFoundException;
import software.amazon.awssdk.services.glue.model.GetColumnStatisticsForTableRequest;
import software.amazon.awssdk.services.glue.model.GetColumnStatisticsForTableResponse;
import software.amazon.awssdk.services.glue.model.GetTableRequest;
import software.amazon.awssdk.services.glue.model.GetTableResponse;
import software.amazon.awssdk.services.glue.model.PartitionInput;
import software.amazon.awssdk.services.glue.model.TableInput;
import software.amazon.awssdk.services.glue.model.UpdateColumnStatisticsForPartitionRequest;
import software.amazon.awssdk.services.glue.model.UpdateColumnStatisticsForPartitionResponse;
import software.amazon.awssdk.services.glue.model.UpdateColumnStatisticsForTableRequest;
import software.amazon.awssdk.services.glue.model.UpdateColumnStatisticsForTableResponse;
import software.amazon.awssdk.services.glue.model.UpdatePartitionRequest;
import software.amazon.awssdk.services.glue.model.UpdatePartitionResponse;
import software.amazon.awssdk.services.glue.model.UpdateTableRequest;
import software.amazon.awssdk.services.glue.model.UpdateTableResponse;

import java.io.IOException;
import java.nio.file.Path;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.io.MoreFiles.deleteRecursively;
import static com.google.common.io.RecursiveDeleteOption.ALLOW_INSECURE;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.trino.metastore.HiveBasicStatistics.createEmptyStatistics;
import static io.trino.metastore.HiveBasicStatistics.createZeroStatistics;
import static io.trino.metastore.HiveColumnStatistics.createIntegerColumnStatistics;
import static io.trino.metastore.HiveType.HIVE_INT;
import static io.trino.metastore.PrincipalPrivileges.NO_PRIVILEGES;
import static io.trino.plugin.hive.HiveMetadata.TRINO_QUERY_ID_NAME;
import static io.trino.plugin.hive.HiveStorageFormat.ORC;
import static io.trino.plugin.hive.HiveTestUtils.SESSION;
import static io.trino.plugin.hive.TableType.MANAGED_TABLE;
import static io.trino.plugin.hive.metastore.MetastoreUtil.getHiveBasicStatistics;
import static io.trino.plugin.hive.metastore.glue.GlueMetastoreMethod.DELETE_COLUMN_STATISTICS_FOR_TABLE;
import static io.trino.plugin.hive.metastore.glue.GlueMetastoreMethod.GET_COLUMN_STATISTICS_FOR_TABLE;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static java.nio.file.Files.createTempDirectory;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static org.assertj.core.api.Assertions.assertThat;

final class TestGlueHiveMetastoreStatisticsApiCalls
{
    private static final String DATABASE = "test_db";
    private static final int COLUMN_COUNT = 10;

    private Path tempDir;
    private ScheduledExecutorService heartbeatService;
    private CountingGlueClient glueClient;
    private GlueMetastoreStats glueStats;
    private GlueHiveMetastore metastore;
    private LocalFileSystemFactory fileSystemFactory;

    @BeforeEach
    void setUp()
            throws IOException
    {
        tempDir = createTempDirectory("test-glue-stats");
        heartbeatService = newSingleThreadScheduledExecutor();
        fileSystemFactory = new LocalFileSystemFactory(tempDir);
        glueClient = new CountingGlueClient();
        glueStats = new GlueMetastoreStats();
        metastore = new GlueHiveMetastore(
                glueClient,
                GlueCache.NOOP,
                glueStats,
                fileSystemFactory,
                new GlueHiveMetastoreConfig(),
                new CatalogName("test"),
                EnumSet.allOf(GlueHiveMetastore.TableKind.class));
    }

    @AfterEach
    void tearDown()
            throws IOException
    {
        metastore.shutdown();
        heartbeatService.shutdownNow();
        deleteRecursively(tempDir, ALLOW_INSECURE);
    }

    @Test
    void testCreateEmptyUnpartitionedTableDoesNotDeleteColumnStatistics()
    {
        Table table = createTableObject("empty_unpartitioned", ImmutableList.of());
        PartitionStatistics zeroBasicStats = new PartitionStatistics(createZeroStatistics(), ImmutableMap.of());

        SemiTransactionalHiveMetastore transactionalMetastore = newSemiTransactionalMetastore();
        transactionalMetastore.createTable(
                SESSION,
                table,
                NO_PRIVILEGES,
                Optional.of(Location.of("local:///data/empty_unpartitioned")),
                Optional.of(ImmutableList.of()),
                false,
                zeroBasicStats,
                false);
        transactionalMetastore.commit();

        assertThat(glueClient.createTableCalls.get()).isEqualTo(1);
        assertThat(glueClient.updateTableCalls.get()).isEqualTo(1);
        assertThat(glueClient.updateColumnStatisticsForTableCalls.get()).isEqualTo(0);
        assertThat(glueClient.deleteColumnStatisticsForTableCalls.get()).isEqualTo(0);

        Table storedTable = metastore.getTable(DATABASE, "empty_unpartitioned").orElseThrow();
        assertThat(getHiveBasicStatistics(storedTable.getParameters())).isEqualTo(createZeroStatistics());
    }

    @Test
    void testCreateEmptyPartitionedTableDoesNotDeleteColumnStatisticsOrUpdateTable()
    {
        Table table = createTableObject(
                "empty_partitioned",
                ImmutableList.of(new Column("ds", HIVE_INT, Optional.empty(), ImmutableMap.of())));
        PartitionStatistics emptyStats = new PartitionStatistics(createEmptyStatistics(), ImmutableMap.of());

        SemiTransactionalHiveMetastore transactionalMetastore = newSemiTransactionalMetastore();
        transactionalMetastore.createTable(
                SESSION,
                table,
                NO_PRIVILEGES,
                Optional.of(Location.of("local:///data/empty_partitioned")),
                Optional.empty(),
                false,
                emptyStats,
                false);
        transactionalMetastore.commit();

        assertThat(glueClient.createTableCalls.get()).isEqualTo(1);
        assertThat(glueClient.updateTableCalls.get()).isEqualTo(0);
        assertThat(glueClient.updateColumnStatisticsForTableCalls.get()).isEqualTo(0);
        assertThat(glueClient.deleteColumnStatisticsForTableCalls.get()).isEqualTo(0);
    }

    @Test
    void testCreateTableWithPartialColumnStatisticsDoesNotDeleteMissingColumns()
    {
        Table table = createTableObject("partial_stats_table", ImmutableList.of());
        HiveColumnStatistics intStats = createIntegerColumnStatistics(OptionalLong.of(1), OptionalLong.of(100), OptionalLong.of(0), OptionalLong.of(50));
        PartitionStatistics partialStats = new PartitionStatistics(
                new HiveBasicStatistics(1, 50, 500, 250),
                ImmutableMap.of("c0", intStats, "c1", intStats, "c2", intStats));

        SemiTransactionalHiveMetastore transactionalMetastore = newSemiTransactionalMetastore();
        transactionalMetastore.createTable(
                SESSION,
                table,
                NO_PRIVILEGES,
                Optional.of(Location.of("local:///data/partial_stats_table")),
                Optional.of(ImmutableList.of()),
                false,
                partialStats,
                false);
        transactionalMetastore.commit();

        assertThat(glueClient.createTableCalls.get()).isEqualTo(1);
        assertThat(glueClient.updateTableCalls.get()).isEqualTo(1);
        assertThat(glueClient.updateColumnStatisticsForTableCalls.get()).isEqualTo(1);
        assertThat(glueClient.deleteColumnStatisticsForTableCalls.get()).isEqualTo(0);
        assertThat(glueClient.tableColumnStats.get("partial_stats_table")).containsOnlyKeys("c0", "c1", "c2");
    }

    @Test
    void testAddPartitionsBasicStatsOnlyDoesNotDeleteColumnStatistics()
    {
        int partitionCount = 20;
        HiveBasicStatistics basicStats = new HiveBasicStatistics(1, 100, 1000, 500);
        List<PartitionWithStatistics> partitions = IntStream.range(0, partitionCount)
                .mapToObj(i -> partitionWithStatistics("part_table", i, new PartitionStatistics(basicStats, ImmutableMap.of())))
                .collect(toImmutableList());

        metastore.addPartitions(DATABASE, "part_table", partitions);

        assertThat(glueClient.batchCreatePartitionCalls.get()).isEqualTo(1);
        assertThat(glueClient.updateColumnStatisticsForPartitionCalls.get()).isEqualTo(0);
        assertThat(glueClient.deleteColumnStatisticsForPartitionCalls.get()).isEqualTo(0);

        for (int i = 0; i < partitionCount; i++) {
            PartitionInput created = glueClient.partitions.get(List.of(Integer.toString(i)));
            assertThat(created).isNotNull();
            assertThat(getHiveBasicStatistics(created.parameters())).isEqualTo(basicStats);
        }
    }

    @Test
    void testAddPartitionsWithPartialColumnStatisticsDoesNotDeleteMissingColumns()
    {
        int partitionCount = 20;
        HiveBasicStatistics basicStats = new HiveBasicStatistics(1, 100, 1000, 500);
        HiveColumnStatistics intStats = createIntegerColumnStatistics(OptionalLong.of(1), OptionalLong.of(10), OptionalLong.of(0), OptionalLong.of(5));
        PartitionStatistics partialStats = new PartitionStatistics(
                basicStats,
                ImmutableMap.of("c0", intStats, "c1", intStats, "c2", intStats));

        List<PartitionWithStatistics> partitions = IntStream.range(0, partitionCount)
                .mapToObj(i -> partitionWithStatistics("part_table_partial", i, partialStats))
                .collect(toImmutableList());

        metastore.addPartitions(DATABASE, "part_table_partial", partitions);

        assertThat(glueClient.batchCreatePartitionCalls.get()).isEqualTo(1);
        assertThat(glueClient.updateColumnStatisticsForPartitionCalls.get()).isEqualTo(partitionCount);
        assertThat(glueClient.deleteColumnStatisticsForPartitionCalls.get()).isEqualTo(0);
        for (int i = 0; i < partitionCount; i++) {
            assertThat(glueClient.partitionColumnStats.get(List.of(Integer.toString(i)))).containsOnlyKeys("c0", "c1", "c2");
        }
    }

    @Test
    void testAlterPartitionStillDeletesMissingColumnStatistics()
    {
        HiveBasicStatistics basicStats = new HiveBasicStatistics(1, 10, 100, 50);
        HiveColumnStatistics intStats = createIntegerColumnStatistics(OptionalLong.of(1), OptionalLong.of(10), OptionalLong.of(0), OptionalLong.of(5));
        PartitionWithStatistics partition = partitionWithStatistics(
                "overwrite_table",
                1,
                new PartitionStatistics(basicStats, ImmutableMap.of("c0", intStats, "c1", intStats)));

        metastore.alterPartition(DATABASE, "overwrite_table", partition);

        assertThat(glueClient.updatePartitionCalls.get()).isEqualTo(1);
        assertThat(glueClient.updateColumnStatisticsForPartitionCalls.get()).isEqualTo(1);
        assertThat(glueClient.deleteColumnStatisticsForPartitionCalls.get()).isEqualTo(COLUMN_COUNT - 2);
    }

    @Test
    void testGetColumnStatisticsForTableStatMapping()
    {
        Table table = createTableObject("stats_mapping_table", ImmutableList.of());
        metastore.createTable(table, NO_PRIVILEGES);

        assertThat(GET_COLUMN_STATISTICS_FOR_TABLE.getInvocationCount(glueStats)).isEqualTo(0);
        assertThat(DELETE_COLUMN_STATISTICS_FOR_TABLE.getInvocationCount(glueStats)).isEqualTo(0);

        metastore.getTableColumnStatistics(DATABASE, "stats_mapping_table", ImmutableMap.of("c0", HIVE_INT).keySet());

        assertThat(GET_COLUMN_STATISTICS_FOR_TABLE.getInvocationCount(glueStats)).isEqualTo(1);
        assertThat(DELETE_COLUMN_STATISTICS_FOR_TABLE.getInvocationCount(glueStats)).isEqualTo(0);
    }

    private SemiTransactionalHiveMetastore newSemiTransactionalMetastore()
    {
        SemiTransactionalHiveMetastore transactionalMetastore = new SemiTransactionalHiveMetastore(
                TESTING_TYPE_MANAGER,
                false,
                fileSystemFactory,
                metastore,
                directExecutor(),
                directExecutor(),
                directExecutor(),
                2,
                false,
                false,
                false,
                Optional.empty(),
                heartbeatService,
                new TableInvalidationCallback() {});
        transactionalMetastore.beginQuery(SESSION);
        return transactionalMetastore;
    }

    private static List<Column> dataColumns()
    {
        return IntStream.range(0, COLUMN_COUNT)
                .mapToObj(i -> new Column("c" + i, HIVE_INT, Optional.empty(), ImmutableMap.of()))
                .collect(toImmutableList());
    }

    private static Table createTableObject(String tableName, List<Column> partitionColumns)
    {
        return Table.builder()
                .setDatabaseName(DATABASE)
                .setTableName(tableName)
                .setTableType(MANAGED_TABLE.name())
                .setOwner(Optional.of("test"))
                .setDataColumns(dataColumns())
                .setPartitionColumns(partitionColumns)
                .setParameters(ImmutableMap.of(TRINO_QUERY_ID_NAME, SESSION.getQueryId()))
                .withStorage(storage -> storage
                        .setStorageFormat(ORC.toStorageFormat())
                        .setLocation("local:///data/" + tableName))
                .build();
    }

    private static PartitionWithStatistics partitionWithStatistics(String tableName, int value, PartitionStatistics statistics)
    {
        String valueString = Integer.toString(value);
        Partition partition = Partition.builder()
                .setDatabaseName(DATABASE)
                .setTableName(tableName)
                .setValues(ImmutableList.of(valueString))
                .setColumns(dataColumns())
                .setParameters(ImmutableMap.of())
                .withStorage(storage -> storage
                        .setStorageFormat(ORC.toStorageFormat())
                        .setLocation("local:///data/" + tableName + "/ds=" + valueString))
                .build();
        return new PartitionWithStatistics(partition, "ds=" + valueString, statistics);
    }

    private static final class CountingGlueClient
            implements GlueClient
    {
        final AtomicInteger createTableCalls = new AtomicInteger();
        final AtomicInteger updateTableCalls = new AtomicInteger();
        final AtomicInteger updateColumnStatisticsForTableCalls = new AtomicInteger();
        final AtomicInteger deleteColumnStatisticsForTableCalls = new AtomicInteger();
        final AtomicInteger batchCreatePartitionCalls = new AtomicInteger();
        final AtomicInteger updatePartitionCalls = new AtomicInteger();
        final AtomicInteger updateColumnStatisticsForPartitionCalls = new AtomicInteger();
        final AtomicInteger deleteColumnStatisticsForPartitionCalls = new AtomicInteger();

        final Map<String, software.amazon.awssdk.services.glue.model.Table> tables = new ConcurrentHashMap<>();
        final Map<String, Map<String, ColumnStatistics>> tableColumnStats = new ConcurrentHashMap<>();
        final Map<List<String>, PartitionInput> partitions = new ConcurrentHashMap<>();
        final Map<List<String>, Map<String, ColumnStatistics>> partitionColumnStats = new ConcurrentHashMap<>();

        @Override
        public String serviceName()
        {
            return SERVICE_NAME;
        }

        @Override
        public void close() {}

        @Override
        public CreateTableResponse createTable(CreateTableRequest request)
        {
            createTableCalls.incrementAndGet();
            TableInput input = request.tableInput();
            tables.put(input.name(), toTable(request.databaseName(), input));
            return CreateTableResponse.builder().build();
        }

        @Override
        public GetTableResponse getTable(GetTableRequest request)
        {
            software.amazon.awssdk.services.glue.model.Table table = tables.get(request.name());
            if (table == null) {
                throw EntityNotFoundException.builder().message("Table not found: " + request.name()).build();
            }
            return GetTableResponse.builder().table(table).build();
        }

        @Override
        public UpdateTableResponse updateTable(UpdateTableRequest request)
        {
            updateTableCalls.incrementAndGet();
            TableInput input = request.tableInput();
            tables.put(input.name(), toTable(request.databaseName(), input));
            return UpdateTableResponse.builder().build();
        }

        @Override
        public GetColumnStatisticsForTableResponse getColumnStatisticsForTable(GetColumnStatisticsForTableRequest request)
        {
            Map<String, ColumnStatistics> statsByColumn = tableColumnStats.getOrDefault(request.tableName(), ImmutableMap.of());
            List<ColumnStatistics> result = request.columnNames().stream()
                    .filter(statsByColumn::containsKey)
                    .map(statsByColumn::get)
                    .collect(toImmutableList());
            return GetColumnStatisticsForTableResponse.builder()
                    .columnStatisticsList(result)
                    .build();
        }

        @Override
        public UpdateColumnStatisticsForTableResponse updateColumnStatisticsForTable(UpdateColumnStatisticsForTableRequest request)
        {
            updateColumnStatisticsForTableCalls.incrementAndGet();
            Map<String, ColumnStatistics> statsByColumn = tableColumnStats.computeIfAbsent(request.tableName(), _ -> new ConcurrentHashMap<>());
            for (ColumnStatistics stats : request.columnStatisticsList()) {
                statsByColumn.put(stats.columnName(), stats);
            }
            return UpdateColumnStatisticsForTableResponse.builder().build();
        }

        @Override
        public DeleteColumnStatisticsForTableResponse deleteColumnStatisticsForTable(DeleteColumnStatisticsForTableRequest request)
        {
            deleteColumnStatisticsForTableCalls.incrementAndGet();
            tableColumnStats.computeIfPresent(request.tableName(), (_, map) -> {
                map.remove(request.columnName());
                return map;
            });
            return DeleteColumnStatisticsForTableResponse.builder().build();
        }

        @Override
        public BatchCreatePartitionResponse batchCreatePartition(BatchCreatePartitionRequest request)
        {
            batchCreatePartitionCalls.incrementAndGet();
            for (PartitionInput partitionInput : request.partitionInputList()) {
                partitions.put(ImmutableList.copyOf(partitionInput.values()), partitionInput);
            }
            return BatchCreatePartitionResponse.builder().build();
        }

        @Override
        public UpdatePartitionResponse updatePartition(UpdatePartitionRequest request)
        {
            updatePartitionCalls.incrementAndGet();
            partitions.put(ImmutableList.copyOf(request.partitionValueList()), request.partitionInput());
            return UpdatePartitionResponse.builder().build();
        }

        @Override
        public UpdateColumnStatisticsForPartitionResponse updateColumnStatisticsForPartition(UpdateColumnStatisticsForPartitionRequest request)
        {
            updateColumnStatisticsForPartitionCalls.incrementAndGet();
            Map<String, ColumnStatistics> statsByColumn = partitionColumnStats.computeIfAbsent(
                    ImmutableList.copyOf(request.partitionValues()),
                    _ -> new ConcurrentHashMap<>());
            for (ColumnStatistics stats : request.columnStatisticsList()) {
                statsByColumn.put(stats.columnName(), stats);
            }
            return UpdateColumnStatisticsForPartitionResponse.builder().build();
        }

        @Override
        public DeleteColumnStatisticsForPartitionResponse deleteColumnStatisticsForPartition(DeleteColumnStatisticsForPartitionRequest request)
        {
            deleteColumnStatisticsForPartitionCalls.incrementAndGet();
            partitionColumnStats.computeIfPresent(ImmutableList.copyOf(request.partitionValues()), (_, map) -> {
                map.remove(request.columnName());
                return map;
            });
            return DeleteColumnStatisticsForPartitionResponse.builder().build();
        }

        private static software.amazon.awssdk.services.glue.model.Table toTable(String databaseName, TableInput input)
        {
            return software.amazon.awssdk.services.glue.model.Table.builder()
                    .databaseName(databaseName)
                    .name(input.name())
                    .description(input.description())
                    .owner(input.owner())
                    .storageDescriptor(input.storageDescriptor())
                    .partitionKeys(input.partitionKeys())
                    .parameters(input.parameters())
                    .tableType(input.tableType())
                    .viewOriginalText(input.viewOriginalText())
                    .viewExpandedText(input.viewExpandedText())
                    .build();
        }
    }
}
