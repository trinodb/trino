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
package io.trino.plugin.hive.metastore;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.filesystem.Location;
import io.trino.filesystem.local.LocalFileSystemFactory;
import io.trino.metastore.AcidOperation;
import io.trino.metastore.Column;
import io.trino.metastore.Database;
import io.trino.metastore.HiveBasicStatistics;
import io.trino.metastore.HiveColumnStatistics;
import io.trino.metastore.HiveMetastore;
import io.trino.metastore.MeasuredHiveMetastore;
import io.trino.metastore.Partition;
import io.trino.metastore.PartitionStatistics;
import io.trino.metastore.PartitionWithStatistics;
import io.trino.metastore.StatisticsUpdateMode;
import io.trino.metastore.Table;
import io.trino.plugin.hive.PartitionNotFoundException;
import io.trino.plugin.hive.TableInvalidationCallback;
import io.trino.plugin.hive.metastore.SemiTransactionalHiveMetastore.PartitionUpdateInfo;
import io.trino.plugin.hive.metastore.SemiTransactionalHiveMetastore.UpdateStatisticsBatch;
import io.trino.plugin.hive.metastore.SemiTransactionalHiveMetastore.UpdateStatisticsOperation;
import io.trino.plugin.hive.metastore.file.FileHiveMetastore;
import io.trino.plugin.hive.metastore.file.FileHiveMetastoreConfig;
import io.trino.spi.NodeVersion;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.connector.TableNotFoundException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicInteger;

import static com.google.common.collect.Iterables.getOnlyElement;
import static com.google.common.io.MoreFiles.deleteRecursively;
import static com.google.common.io.RecursiveDeleteOption.ALLOW_INSECURE;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.trino.metastore.HiveColumnStatistics.createIntegerColumnStatistics;
import static io.trino.metastore.HiveType.HIVE_INT;
import static io.trino.metastore.Partitions.toPartitionValues;
import static io.trino.metastore.PrincipalPrivileges.NO_PRIVILEGES;
import static io.trino.metastore.StatisticsUpdateMode.MERGE_INCREMENTAL;
import static io.trino.metastore.StatisticsUpdateMode.OVERWRITE_ALL;
import static io.trino.plugin.hive.HiveErrorCode.HIVE_CORRUPTED_COLUMN_STATISTICS;
import static io.trino.plugin.hive.HiveErrorCode.HIVE_METASTORE_ERROR;
import static io.trino.plugin.hive.HiveMetadata.TRINO_QUERY_ID_NAME;
import static io.trino.plugin.hive.HiveStorageFormat.ORC;
import static io.trino.plugin.hive.HiveTestUtils.SESSION;
import static io.trino.plugin.hive.TableType.EXTERNAL_TABLE;
import static io.trino.plugin.hive.acid.AcidTransaction.NO_ACID_TRANSACTION;
import static io.trino.plugin.hive.metastore.MetastoreUtil.getHiveBasicStatistics;
import static io.trino.spi.StandardErrorCode.TRANSACTION_CONFLICT;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static java.nio.file.Files.createTempDirectory;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestSemiTransactionalHiveMetastore
{
    private static final SchemaTableName TABLE = new SchemaTableName("test_database", "test_table");
    private static final Location TABLE_LOCATION = Location.of("local:///data/test_table");
    private static final SchemaTableName PARTITIONED_TABLE = new SchemaTableName("test_database", "test_partitioned_table");
    private static final String PARTITION_NAME = "ds=1";
    private static final String SECOND_PARTITION_NAME = "ds=2";
    private static final PartitionStatistics EXISTING_STATISTICS = new PartitionStatistics(
            new HiveBasicStatistics(1, 10, 100, 1000),
            ImmutableMap.of(
                    "a", createIntegerColumnStatistics(OptionalLong.of(1), OptionalLong.of(10), OptionalLong.of(0), OptionalLong.of(10)),
                    "b", createIntegerColumnStatistics(OptionalLong.of(5), OptionalLong.of(6), OptionalLong.of(1), OptionalLong.of(2))));
    private static final PartitionStatistics STATISTICS_UPDATE = new PartitionStatistics(
            new HiveBasicStatistics(1, 5, 50, 500),
            ImmutableMap.of("a", createIntegerColumnStatistics(OptionalLong.of(20), OptionalLong.of(30), OptionalLong.of(0), OptionalLong.of(5))));

    private Path tempDir;
    private LocalFileSystemFactory fileSystemFactory;
    private ScheduledExecutorService heartbeatService;
    private PartiallyFailingMetastore metastore;
    private SemiTransactionalHiveMetastore transactionalMetastore;

    @BeforeEach
    void setUp()
            throws IOException
    {
        tempDir = createTempDirectory("test");
        Files.createDirectories(tempDir.resolve("data").resolve(TABLE.getTableName()));
        Files.createDirectories(tempDir.resolve("data").resolve(PARTITION_NAME));
        Files.createDirectories(tempDir.resolve("data").resolve(SECOND_PARTITION_NAME));
        heartbeatService = newSingleThreadScheduledExecutor();
        fileSystemFactory = new LocalFileSystemFactory(tempDir);
        metastore = new PartiallyFailingMetastore(fileSystemFactory);
        metastore.createDatabase(Database.builder()
                .setDatabaseName(TABLE.getSchemaName())
                .setOwnerName(Optional.empty())
                .setOwnerType(Optional.empty())
                .build());
        createTable(TABLE, ImmutableList.of());
        metastore.updateTableStatistics(TABLE.getSchemaName(), TABLE.getTableName(), OptionalLong.empty(), OVERWRITE_ALL, EXISTING_STATISTICS);

        createTable(PARTITIONED_TABLE, ImmutableList.of(new Column("ds", HIVE_INT, Optional.empty(), Map.of())));
        metastore.addPartitions(PARTITIONED_TABLE.getSchemaName(), PARTITIONED_TABLE.getTableName(), ImmutableList.of(
                partitionWithStatistics("1", PARTITION_NAME),
                partitionWithStatistics("2", SECOND_PARTITION_NAME)));

        transactionalMetastore = new SemiTransactionalHiveMetastore(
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
    }

    @AfterEach
    void tearDown()
            throws IOException
    {
        heartbeatService.shutdownNow();
        deleteRecursively(tempDir, ALLOW_INSECURE);
    }

    @Test
    void testCommitMergesStatistics()
    {
        insertIntoExistingTable();
        transactionalMetastore.commit();
        assertThat(storedStatistics()).isEqualTo(MERGE_INCREMENTAL.updatePartitionStatistics(EXISTING_STATISTICS, STATISTICS_UPDATE));
    }

    @Test
    void testFailedCommitRestoresStatistics()
    {
        insertIntoExistingTable();
        metastore.failAfterNextUpdate = true;
        assertThatThrownBy(transactionalMetastore::commit).isInstanceOf(TrinoException.class);
        assertThat(storedStatistics()).isEqualTo(EXISTING_STATISTICS);
    }

    @Test
    void testFailedCommitRestoresPartitionStatistics()
    {
        transactionalMetastore.finishInsertIntoExistingPartitions(
                SESSION,
                PARTITIONED_TABLE.getSchemaName(),
                PARTITIONED_TABLE.getTableName(),
                ImmutableList.of(partitionUpdate("1", PARTITION_NAME), partitionUpdate("2", SECOND_PARTITION_NAME)),
                false);
        metastore.failAfterNextUpdate = true;
        assertThatThrownBy(transactionalMetastore::commit).isInstanceOf(TrinoException.class);
        assertThat(storedPartitionStatistics(PARTITION_NAME)).isEqualTo(EXISTING_STATISTICS);
        assertThat(storedPartitionStatistics(SECOND_PARTITION_NAME)).isEqualTo(EXISTING_STATISTICS);
    }

    @Test
    void testCommitRejectsConcurrentColumnChange()
    {
        Table table = metastore.getTable(TABLE.getSchemaName(), TABLE.getTableName()).orElseThrow();
        transactionalMetastore.dropTable(SESSION, TABLE.getSchemaName(), TABLE.getTableName());
        transactionalMetastore.createTable(SESSION, table, NO_PRIVILEGES, Optional.of(TABLE_LOCATION), Optional.of(ImmutableList.of()), false, STATISTICS_UPDATE, false);

        Table tableWithExtraColumn = Table.builder(table)
                .setDataColumns(ImmutableList.<Column>builder()
                        .addAll(dataColumns())
                        .add(new Column("c", HIVE_INT, Optional.empty(), Map.of()))
                        .build())
                .build();
        metastore.replaceTable(TABLE.getSchemaName(), TABLE.getTableName(), tableWithExtraColumn, NO_PRIVILEGES, ImmutableMap.of());

        assertTrinoExceptionThrownBy(transactionalMetastore::commit).hasErrorCode(TRANSACTION_CONFLICT);
    }

    @Test
    void testUndoRestoresStatisticsAfterMerge()
    {
        UpdateStatisticsOperation operation = tableOperation(EXISTING_STATISTICS, MERGE_INCREMENTAL);
        operation.run(metastore, NO_ACID_TRANSACTION);
        assertThat(storedStatistics()).isEqualTo(MERGE_INCREMENTAL.updatePartitionStatistics(EXISTING_STATISTICS, STATISTICS_UPDATE));

        operation.undo(metastore, NO_ACID_TRANSACTION);
        assertThat(storedStatistics()).isEqualTo(EXISTING_STATISTICS);
    }

    @Test
    void testUndoRestoresDroppedColumnStatisticsAfterOverwrite()
    {
        UpdateStatisticsOperation operation = tableOperation(EXISTING_STATISTICS, OVERWRITE_ALL);
        operation.run(metastore, NO_ACID_TRANSACTION);
        assertThat(storedStatistics()).isEqualTo(STATISTICS_UPDATE);

        operation.undo(metastore, NO_ACID_TRANSACTION);
        assertThat(storedStatistics()).isEqualTo(EXISTING_STATISTICS);
    }

    @Test
    void testUndoRestoresPartitionStatisticsAfterMerge()
    {
        UpdateStatisticsOperation operation = partitionOperation(PARTITION_NAME, MERGE_INCREMENTAL);
        operation.run(metastore, NO_ACID_TRANSACTION);
        assertThat(storedPartitionStatistics(PARTITION_NAME)).isEqualTo(MERGE_INCREMENTAL.updatePartitionStatistics(EXISTING_STATISTICS, STATISTICS_UPDATE));

        operation.undo(metastore, NO_ACID_TRANSACTION);
        assertThat(storedPartitionStatistics(PARTITION_NAME)).isEqualTo(EXISTING_STATISTICS);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testStatisticsOfPartitionDroppedInTransaction(boolean deleteData)
    {
        transactionalMetastore.dropPartition(SESSION, PARTITIONED_TABLE.getSchemaName(), PARTITIONED_TABLE.getTableName(), toPartitionValues(SECOND_PARTITION_NAME), deleteData);

        assertThatThrownBy(() -> partitionStatistics(SECOND_PARTITION_NAME)).isInstanceOf(PartitionNotFoundException.class);
        assertThatThrownBy(() -> partitionStatistics(PARTITION_NAME, SECOND_PARTITION_NAME)).isInstanceOf(PartitionNotFoundException.class);
        assertThat(partitionStatistics(PARTITION_NAME)).isEqualTo(ImmutableMap.of(PARTITION_NAME, EXISTING_STATISTICS));
    }

    @Test
    void testStatisticsOfMissingPartitionOfTableCreatedInTransaction()
    {
        Table table = Table.builder(metastore.getTable(PARTITIONED_TABLE.getSchemaName(), PARTITIONED_TABLE.getTableName()).orElseThrow())
                .setTableName("test_new_partitioned_table")
                .build();
        transactionalMetastore.createTable(SESSION, table, NO_PRIVILEGES, Optional.empty(), Optional.empty(), false, PartitionStatistics.empty(), false);

        assertThatThrownBy(() -> transactionalMetastore.getPartitionStatistics(table.getDatabaseName(), table.getTableName(), ImmutableSet.of("a", "b"), ImmutableSet.of(PARTITION_NAME)))
                .isInstanceOf(PartitionNotFoundException.class);
    }

    @Test
    void testBatchesGroupPartitionsByTableAndMode()
    {
        UpdateStatisticsOperation tableOperation = tableOperation(EXISTING_STATISTICS, MERGE_INCREMENTAL);
        UpdateStatisticsOperation firstMerge = partitionOperation("ds=1", MERGE_INCREMENTAL);
        UpdateStatisticsOperation overwrite = partitionOperation("ds=2", OVERWRITE_ALL);
        UpdateStatisticsOperation secondMerge = partitionOperation("ds=3", MERGE_INCREMENTAL);
        UpdateStatisticsOperation thirdMerge = partitionOperation("ds=4", MERGE_INCREMENTAL);

        List<UpdateStatisticsBatch> batches = UpdateStatisticsBatch.createBatches(ImmutableList.of(tableOperation, firstMerge, overwrite, secondMerge, thirdMerge), 2);

        assertThat(batches).map(UpdateStatisticsBatch::getOperations).containsExactly(
                ImmutableList.of(tableOperation),
                ImmutableList.of(firstMerge, secondMerge),
                ImmutableList.of(thirdMerge),
                ImmutableList.of(overwrite));
        assertThat(batches.get(1).getDescription()).isEqualTo("replace partition parameters test_database.test_partitioned_table ds=1; replace partition parameters test_database.test_partitioned_table ds=3");
    }

    @Test
    void testBatchUndoRestoresAllPartitionsAfterMerge()
    {
        UpdateStatisticsBatch batch = partitionBatch(MERGE_INCREMENTAL);
        batch.run(metastore, NO_ACID_TRANSACTION);
        PartitionStatistics merged = MERGE_INCREMENTAL.updatePartitionStatistics(EXISTING_STATISTICS, STATISTICS_UPDATE);
        assertThat(storedPartitionStatistics(PARTITION_NAME)).isEqualTo(merged);
        assertThat(storedPartitionStatistics(SECOND_PARTITION_NAME)).isEqualTo(merged);

        batch.undo(metastore, NO_ACID_TRANSACTION);
        assertThat(storedPartitionStatistics(PARTITION_NAME)).isEqualTo(EXISTING_STATISTICS);
        assertThat(storedPartitionStatistics(SECOND_PARTITION_NAME)).isEqualTo(EXISTING_STATISTICS);
    }

    @Test
    void testBatchUndoWithoutRunWritesNothing()
    {
        UpdateStatisticsBatch batch = partitionBatch(OVERWRITE_ALL);
        batch.undo(metastore, NO_ACID_TRANSACTION);
        assertThat(storedPartitionStatistics(PARTITION_NAME)).isEqualTo(EXISTING_STATISTICS);
        assertThat(storedPartitionStatistics(SECOND_PARTITION_NAME)).isEqualTo(EXISTING_STATISTICS);
    }

    @Test
    void testUndoWithoutRunWritesNothing()
    {
        UpdateStatisticsOperation operation = tableOperation(STATISTICS_UPDATE, OVERWRITE_ALL);
        operation.undo(metastore, NO_ACID_TRANSACTION);
        assertThat(storedStatistics()).isEqualTo(EXISTING_STATISTICS);
    }

    @Test
    void testUndoAttemptsRestoreAfterFailedRun()
    {
        UpdateStatisticsOperation operation = new UpdateStatisticsOperation(
                new SchemaTableName(TABLE.getSchemaName(), "missing"),
                Optional.empty(),
                EXISTING_STATISTICS,
                STATISTICS_UPDATE,
                OVERWRITE_ALL);
        assertThatThrownBy(() -> operation.run(metastore, NO_ACID_TRANSACTION)).isInstanceOf(TableNotFoundException.class);
        assertThatThrownBy(() -> operation.undo(metastore, NO_ACID_TRANSACTION)).isInstanceOf(TableNotFoundException.class);
    }

    @Test
    void testAlterPartitionsBatchesMetastorePrefetch()
            throws IOException
    {
        SchemaTableName tableName = new SchemaTableName("test_database", "batch_alter_table");
        int partitionCount = 20;
        int maxPartitionBatchSize = 5;
        createPartitionedTableWithPartitions(tableName, partitionCount);

        CountingMetastore countingMetastore = new CountingMetastore(metastore);
        SemiTransactionalHiveMetastore batchTransactionalMetastore = createTransactionalMetastore(countingMetastore, maxPartitionBatchSize);
        for (int i = 0; i < partitionCount; i++) {
            stageOverwritePartition(batchTransactionalMetastore, tableName, String.valueOf(i), dataColumns());
        }

        countingMetastore.resetCounts();
        batchTransactionalMetastore.commit();

        assertThat(countingMetastore.getTableCalls()).isEqualTo(1);
        assertThat(countingMetastore.getPartitionCalls()).isZero();
        assertThat(countingMetastore.getPartitionsByNamesCalls()).isEqualTo(4);
        assertThat(countingMetastore.getPartitionColumnStatisticsCalls()).isEqualTo(4);
        assertThat(countingMetastore.getAlterPartitionCalls()).isEqualTo(partitionCount);

        for (int i = 0; i < partitionCount; i++) {
            assertThat(storedPartitionStatistics(tableName, "ds=" + i)).isEqualTo(STATISTICS_UPDATE);
        }
    }

    @Test
    void testAlterPartitionsConcurrentDeletionThrowsConflictBeforeRename()
            throws IOException
    {
        SchemaTableName tableName = new SchemaTableName("test_database", "concurrent_delete_table");
        createPartitionedTableWithPartitions(tableName, 4);
        for (int i = 0; i < 4; i++) {
            Files.writeString(tempDir.resolve("data").resolve(tableName.getTableName()).resolve("ds=" + i).resolve("existing.orc"), "old-" + i);
        }

        CountingMetastore countingMetastore = new CountingMetastore(metastore);
        SemiTransactionalHiveMetastore batchTransactionalMetastore = createTransactionalMetastore(countingMetastore, 5);
        for (int i = 0; i < 4; i++) {
            stageOverwritePartition(batchTransactionalMetastore, tableName, String.valueOf(i), dataColumns());
        }

        metastore.dropPartition(tableName.getSchemaName(), tableName.getTableName(), ImmutableList.of("3"), false);

        countingMetastore.resetCounts();
        assertTrinoExceptionThrownBy(batchTransactionalMetastore::commit)
                .hasErrorCode(TRANSACTION_CONFLICT);

        assertThat(countingMetastore.getPartitionColumnStatisticsCalls()).isZero();
        assertThat(countingMetastore.getAlterPartitionCalls()).isZero();
        for (int i = 0; i < 3; i++) {
            assertThat(tempDir.resolve("data").resolve(tableName.getTableName()).resolve("ds=" + i).resolve("existing.orc"))
                    .hasContent("old-" + i);
        }
    }

    @Test
    void testAlterPartitionsConcurrentTableDeletionThrowsConflict()
            throws IOException
    {
        SchemaTableName tableName = new SchemaTableName("test_database", "concurrent_table_delete");
        createPartitionedTableWithPartitions(tableName, 2);

        CountingMetastore countingMetastore = new CountingMetastore(metastore);
        SemiTransactionalHiveMetastore batchTransactionalMetastore = createTransactionalMetastore(countingMetastore, 5);
        stageOverwritePartition(batchTransactionalMetastore, tableName, "0", dataColumns());
        stageOverwritePartition(batchTransactionalMetastore, tableName, "1", dataColumns());

        metastore.dropTable(tableName.getSchemaName(), tableName.getTableName(), false);

        countingMetastore.resetCounts();
        assertTrinoExceptionThrownBy(batchTransactionalMetastore::commit)
                .hasErrorCode(TRANSACTION_CONFLICT);
        assertThat(countingMetastore.getPartitionsByNamesCalls()).isZero();
        assertThat(countingMetastore.getPartitionColumnStatisticsCalls()).isZero();
    }

    @Test
    void testAlterPartitionsCorruptedStatisticsFallsBackPerPartition()
            throws IOException
    {
        SchemaTableName tableName = new SchemaTableName("test_database", "corrupted_stats_table");
        createPartitionedTableWithPartitions(tableName, 4);

        CountingMetastore countingMetastore = new CountingMetastore(metastore);
        countingMetastore.corruptedStatisticsPartition = Optional.of("ds=1");

        SemiTransactionalHiveMetastore batchTransactionalMetastore = createTransactionalMetastore(countingMetastore, 5);
        for (int i = 0; i < 4; i++) {
            stageOverwritePartition(batchTransactionalMetastore, tableName, String.valueOf(i), dataColumns());
        }
        // Trigger a commit failure after executeAlterPartitionOperations completes so undoAlterPartitionOperations restores all 4 partitions
        batchTransactionalMetastore.finishChangingExistingTable(
                AcidOperation.INSERT,
                SESSION,
                TABLE.getSchemaName(),
                TABLE.getTableName(),
                TABLE_LOCATION,
                ImmutableList.of(),
                STATISTICS_UPDATE,
                false);
        metastore.failAfterNextUpdate = true;

        countingMetastore.resetCounts();
        assertTrinoExceptionThrownBy(batchTransactionalMetastore::commit)
                .hasErrorCode(HIVE_METASTORE_ERROR);

        // 1 failed batch call + 4 per-partition fallback calls
        assertThat(countingMetastore.getPartitionColumnStatisticsCalls()).isEqualTo(5);

        // Healthy partitions preserve their rollback column statistics
        assertThat(storedPartitionStatistics(tableName, "ds=0").columnStatistics()).isEqualTo(EXISTING_STATISTICS.columnStatistics());
        assertThat(storedPartitionStatistics(tableName, "ds=2").columnStatistics()).isEqualTo(EXISTING_STATISTICS.columnStatistics());
        assertThat(storedPartitionStatistics(tableName, "ds=3").columnStatistics()).isEqualTo(EXISTING_STATISTICS.columnStatistics());
        // Only the corrupted partition falls back to empty statistics
        assertThat(storedPartitionStatistics(tableName, "ds=1").columnStatistics()).isEmpty();
    }

    @Test
    void testAlterSinglePartitionCorruptedStatisticsDoesNotRetry()
            throws IOException
    {
        SchemaTableName tableName = new SchemaTableName("test_database", "single_corrupted_stats_table");
        createPartitionedTableWithPartitions(tableName, 1);

        CountingMetastore countingMetastore = new CountingMetastore(metastore);
        countingMetastore.corruptedStatisticsPartition = Optional.of("ds=0");

        SemiTransactionalHiveMetastore batchTransactionalMetastore = createTransactionalMetastore(countingMetastore, 5);
        stageOverwritePartition(batchTransactionalMetastore, tableName, "0", dataColumns());

        countingMetastore.resetCounts();
        batchTransactionalMetastore.commit();

        assertThat(countingMetastore.getPartitionColumnStatisticsCalls()).isEqualTo(1);
        assertThat(storedPartitionStatistics(tableName, "ds=0")).isEqualTo(STATISTICS_UPDATE);
    }

    @Test
    void testAlterPartitionsGroupsColumnStatisticsByColumnSet()
            throws IOException
    {
        SchemaTableName tableName = new SchemaTableName("test_database", "mixed_columns_table");
        createPartitionedTableWithPartitions(tableName, 2);

        CountingMetastore countingMetastore = new CountingMetastore(metastore);
        SemiTransactionalHiveMetastore batchTransactionalMetastore = createTransactionalMetastore(countingMetastore, 5);
        stageOverwritePartition(batchTransactionalMetastore, tableName, "0", dataColumns());
        stageOverwritePartition(batchTransactionalMetastore, tableName, "1", ImmutableList.of(new Column("a", HIVE_INT, Optional.empty(), Map.of())));

        countingMetastore.resetCounts();
        batchTransactionalMetastore.commit();

        assertThat(countingMetastore.getPartitionsByNamesCalls()).isEqualTo(1);
        assertThat(countingMetastore.getPartitionColumnStatisticsCalls()).isEqualTo(2);
        assertThat(countingMetastore.requestedColumnSets).containsExactlyInAnyOrder(
                ImmutableSet.of("a", "b"),
                ImmutableSet.of("a"));
    }

    @Test
    void testAlterPartitionsMissingColumnStatisticsThrowsConflict()
            throws IOException
    {
        SchemaTableName tableName = new SchemaTableName("test_database", "missing_stats_table");
        createPartitionedTableWithPartitions(tableName, 2);

        CountingMetastore countingMetastore = new CountingMetastore(metastore);
        countingMetastore.omitStatisticsPartition = Optional.of("ds=1");

        SemiTransactionalHiveMetastore batchTransactionalMetastore = createTransactionalMetastore(countingMetastore, 5);
        stageOverwritePartition(batchTransactionalMetastore, tableName, "0", dataColumns());
        stageOverwritePartition(batchTransactionalMetastore, tableName, "1", dataColumns());

        assertTrinoExceptionThrownBy(batchTransactionalMetastore::commit)
                .hasErrorCode(TRANSACTION_CONFLICT);
    }

    private SemiTransactionalHiveMetastore createTransactionalMetastore(HiveMetastore delegate, int maxPartitionBatchSize)
    {
        SemiTransactionalHiveMetastore result = new SemiTransactionalHiveMetastore(
                TESTING_TYPE_MANAGER,
                false,
                fileSystemFactory,
                delegate,
                directExecutor(),
                directExecutor(),
                directExecutor(),
                maxPartitionBatchSize,
                false,
                false,
                false,
                Optional.empty(),
                heartbeatService,
                new TableInvalidationCallback() {});
        result.beginQuery(SESSION);
        return result;
    }

    private void createPartitionedTableWithPartitions(SchemaTableName tableName, int partitionCount)
            throws IOException
    {
        Files.createDirectories(tempDir.resolve("data").resolve(tableName.getTableName()));
        createTable(tableName, ImmutableList.of(new Column("ds", HIVE_INT, Optional.empty(), Map.of())));
        ImmutableList.Builder<PartitionWithStatistics> partitions = ImmutableList.builder();
        for (int i = 0; i < partitionCount; i++) {
            String value = String.valueOf(i);
            String partitionName = "ds=" + value;
            Files.createDirectories(tempDir.resolve("data").resolve(tableName.getTableName()).resolve(partitionName));
            Partition partition = Partition.builder()
                    .setDatabaseName(tableName.getSchemaName())
                    .setTableName(tableName.getTableName())
                    .setValues(ImmutableList.of(value))
                    .setColumns(dataColumns())
                    .setParameters(ImmutableMap.of())
                    .withStorage(storage -> storage
                            .setStorageFormat(ORC.toStorageFormat())
                            .setLocation("local:///data/" + tableName.getTableName() + "/" + partitionName))
                    .build();
            partitions.add(new PartitionWithStatistics(partition, partitionName, EXISTING_STATISTICS));
        }
        metastore.addPartitions(tableName.getSchemaName(), tableName.getTableName(), partitions.build());
    }

    private void stageOverwritePartition(
            SemiTransactionalHiveMetastore targetMetastore,
            SchemaTableName tableName,
            String value,
            List<Column> columns)
            throws IOException
    {
        String partitionName = "ds=" + value;
        Path stagingPath = tempDir.resolve("staging").resolve(tableName.getTableName()).resolve(partitionName);
        Files.createDirectories(stagingPath);
        Location stagingLocation = Location.of("local:///staging/" + tableName.getTableName() + "/" + partitionName);

        Partition partition = Partition.builder()
                .setDatabaseName(tableName.getSchemaName())
                .setTableName(tableName.getTableName())
                .setValues(ImmutableList.of(value))
                .setColumns(columns)
                .setParameters(ImmutableMap.of(TRINO_QUERY_ID_NAME, SESSION.getQueryId()))
                .withStorage(storage -> storage
                        .setStorageFormat(ORC.toStorageFormat())
                        .setLocation("local:///data/" + tableName.getTableName() + "/" + partitionName))
                .build();

        targetMetastore.dropPartition(SESSION, tableName.getSchemaName(), tableName.getTableName(), ImmutableList.of(value), true);
        targetMetastore.addPartition(
                SESSION,
                tableName.getSchemaName(),
                tableName.getTableName(),
                partition,
                stagingLocation,
                Optional.of(ImmutableList.of()),
                STATISTICS_UPDATE,
                false);
    }

    private void insertIntoExistingTable()
    {
        transactionalMetastore.finishChangingExistingTable(
                AcidOperation.INSERT,
                SESSION,
                TABLE.getSchemaName(),
                TABLE.getTableName(),
                TABLE_LOCATION,
                ImmutableList.of(),
                STATISTICS_UPDATE,
                false);
    }

    private void createTable(SchemaTableName tableName, List<Column> partitionColumns)
    {
        metastore.createTable(
                Table.builder()
                        .setDatabaseName(tableName.getSchemaName())
                        .setTableName(tableName.getTableName())
                        .setTableType(EXTERNAL_TABLE.name())
                        .setOwner(Optional.of("test"))
                        .setDataColumns(dataColumns())
                        .setPartitionColumns(partitionColumns)
                        .setParameters(ImmutableMap.of("EXTERNAL", "TRUE"))
                        .withStorage(storage -> storage
                                .setStorageFormat(ORC.toStorageFormat())
                                .setLocation("local:///data/" + tableName.getTableName()))
                        .build(),
                NO_PRIVILEGES);
    }

    private static List<Column> dataColumns()
    {
        return ImmutableList.of(
                new Column("a", HIVE_INT, Optional.empty(), Map.of()),
                new Column("b", HIVE_INT, Optional.empty(), Map.of()));
    }

    private static UpdateStatisticsOperation tableOperation(PartitionStatistics statisticsBeforeUpdate, StatisticsUpdateMode mode)
    {
        return new UpdateStatisticsOperation(TABLE, Optional.empty(), statisticsBeforeUpdate, STATISTICS_UPDATE, mode);
    }

    private static UpdateStatisticsOperation partitionOperation(String partitionName, StatisticsUpdateMode mode)
    {
        return new UpdateStatisticsOperation(PARTITIONED_TABLE, Optional.of(partitionName), EXISTING_STATISTICS, STATISTICS_UPDATE, mode);
    }

    private static UpdateStatisticsBatch partitionBatch(StatisticsUpdateMode mode)
    {
        return getOnlyElement(UpdateStatisticsBatch.createBatches(
                ImmutableList.of(partitionOperation(PARTITION_NAME, mode), partitionOperation(SECOND_PARTITION_NAME, mode)),
                10));
    }

    private static PartitionWithStatistics partitionWithStatistics(String value, String partitionName)
    {
        Partition partition = Partition.builder()
                .setDatabaseName(PARTITIONED_TABLE.getSchemaName())
                .setTableName(PARTITIONED_TABLE.getTableName())
                .setValues(ImmutableList.of(value))
                .setColumns(dataColumns())
                .setParameters(ImmutableMap.of())
                .withStorage(storage -> storage
                        .setStorageFormat(ORC.toStorageFormat())
                        .setLocation("local:///data/" + partitionName))
                .build();
        return new PartitionWithStatistics(partition, partitionName, EXISTING_STATISTICS);
    }

    private static PartitionUpdateInfo partitionUpdate(String value, String partitionName)
    {
        return new PartitionUpdateInfo(ImmutableList.of(value), Location.of("local:///data/" + partitionName), ImmutableList.of(), STATISTICS_UPDATE, MERGE_INCREMENTAL);
    }

    private PartitionStatistics storedStatistics()
    {
        Table table = metastore.getTable(TABLE.getSchemaName(), TABLE.getTableName()).orElseThrow();
        return new PartitionStatistics(
                getHiveBasicStatistics(table.getParameters()),
                metastore.getTableColumnStatistics(TABLE.getSchemaName(), TABLE.getTableName(), ImmutableSet.of("a", "b")));
    }

    private PartitionStatistics storedPartitionStatistics(String partitionName)
    {
        return storedPartitionStatistics(PARTITIONED_TABLE, partitionName);
    }

    private PartitionStatistics storedPartitionStatistics(SchemaTableName tableName, String partitionName)
    {
        Table table = metastore.getTable(tableName.getSchemaName(), tableName.getTableName()).orElseThrow();
        Partition partition = metastore.getPartition(table, toPartitionValues(partitionName)).orElseThrow();
        return new PartitionStatistics(
                getHiveBasicStatistics(partition.getParameters()),
                metastore.getPartitionColumnStatistics(tableName.getSchemaName(), tableName.getTableName(), ImmutableSet.of(partitionName), ImmutableSet.of("a", "b")).get(partitionName));
    }

    private static class CountingMetastore
            extends MeasuredHiveMetastore
    {
        private final AtomicInteger getTableCalls = new AtomicInteger();
        private final AtomicInteger getPartitionCalls = new AtomicInteger();
        private final AtomicInteger getPartitionsByNamesCalls = new AtomicInteger();
        private final AtomicInteger getPartitionColumnStatisticsCalls = new AtomicInteger();
        private final AtomicInteger alterPartitionCalls = new AtomicInteger();
        private final List<Set<String>> requestedColumnSets = new ArrayList<>();
        private Optional<String> corruptedStatisticsPartition = Optional.empty();
        private Optional<String> omitStatisticsPartition = Optional.empty();

        CountingMetastore(HiveMetastore delegate)
        {
            super(delegate);
        }

        void resetCounts()
        {
            getTableCalls.set(0);
            getPartitionCalls.set(0);
            getPartitionsByNamesCalls.set(0);
            getPartitionColumnStatisticsCalls.set(0);
            alterPartitionCalls.set(0);
            requestedColumnSets.clear();
        }

        int getTableCalls()
        {
            return getTableCalls.get();
        }

        int getPartitionCalls()
        {
            return getPartitionCalls.get();
        }

        int getPartitionsByNamesCalls()
        {
            return getPartitionsByNamesCalls.get();
        }

        int getPartitionColumnStatisticsCalls()
        {
            return getPartitionColumnStatisticsCalls.get();
        }

        int getAlterPartitionCalls()
        {
            return alterPartitionCalls.get();
        }

        @Override
        public Optional<Table> getTable(String databaseName, String tableName)
        {
            getTableCalls.incrementAndGet();
            return super.getTable(databaseName, tableName);
        }

        @Override
        public Optional<Partition> getPartition(Table table, List<String> partitionValues)
        {
            getPartitionCalls.incrementAndGet();
            return super.getPartition(table, partitionValues);
        }

        @Override
        public Map<String, Optional<Partition>> getPartitionsByNames(Table table, List<String> partitionNames)
        {
            getPartitionsByNamesCalls.incrementAndGet();
            return super.getPartitionsByNames(table, partitionNames);
        }

        @Override
        public Map<String, Map<String, HiveColumnStatistics>> getPartitionColumnStatistics(
                String databaseName,
                String tableName,
                Set<String> partitionNames,
                Set<String> columnNames)
        {
            getPartitionColumnStatisticsCalls.incrementAndGet();
            requestedColumnSets.add(ImmutableSet.copyOf(columnNames));
            if (corruptedStatisticsPartition.isPresent() && partitionNames.contains(corruptedStatisticsPartition.get())) {
                throw new TrinoException(HIVE_CORRUPTED_COLUMN_STATISTICS, "Corrupted column statistics");
            }
            Map<String, Map<String, HiveColumnStatistics>> result = super.getPartitionColumnStatistics(databaseName, tableName, partitionNames, columnNames);
            if (omitStatisticsPartition.isPresent() && result.containsKey(omitStatisticsPartition.get())) {
                ImmutableMap.Builder<String, Map<String, HiveColumnStatistics>> filtered = ImmutableMap.builder();
                for (Map.Entry<String, Map<String, HiveColumnStatistics>> entry : result.entrySet()) {
                    if (!entry.getKey().equals(omitStatisticsPartition.get())) {
                        filtered.put(entry);
                    }
                }
                return filtered.buildOrThrow();
            }
            return result;
        }

        @Override
        public void alterPartition(String databaseName, String tableName, PartitionWithStatistics partitionWithStatistics)
        {
            alterPartitionCalls.incrementAndGet();
            super.alterPartition(databaseName, tableName, partitionWithStatistics);
        }
    }

    private Map<String, PartitionStatistics> partitionStatistics(String... partitionNames)
    {
        return transactionalMetastore.getPartitionStatistics(PARTITIONED_TABLE.getSchemaName(), PARTITIONED_TABLE.getTableName(), ImmutableSet.of("a", "b"), ImmutableSet.copyOf(partitionNames));
    }

    // applies the update, then reports it as failed, like a metastore response lost after the write
    private static class PartiallyFailingMetastore
            extends FileHiveMetastore
    {
        private boolean failAfterNextUpdate;

        PartiallyFailingMetastore(LocalFileSystemFactory fileSystemFactory)
        {
            super(new NodeVersion("testversion"),
                    fileSystemFactory,
                    false,
                    new FileHiveMetastoreConfig()
                            .setCatalogDirectory("local:///metastore")
                            .setMetastoreUser("test")
                            .setDisableLocationChecks(true));
        }

        @Override
        public synchronized void updateTableStatistics(String databaseName, String tableName, OptionalLong acidWriteId, StatisticsUpdateMode mode, PartitionStatistics statisticsUpdate)
        {
            super.updateTableStatistics(databaseName, tableName, acidWriteId, mode, statisticsUpdate);
            if (failAfterNextUpdate) {
                failAfterNextUpdate = false;
                throw new TrinoException(HIVE_METASTORE_ERROR, "statistics update response lost");
            }
        }

        @Override
        public synchronized void updatePartitionStatistics(Table table, StatisticsUpdateMode mode, Map<String, PartitionStatistics> partitionUpdates)
        {
            super.updatePartitionStatistics(table, mode, partitionUpdates);
            if (failAfterNextUpdate) {
                failAfterNextUpdate = false;
                throw new TrinoException(HIVE_METASTORE_ERROR, "statistics update response lost");
            }
        }
    }
}
