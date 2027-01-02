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
package io.trino.plugin.hudi;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystemFactory;
import io.trino.filesystem.memory.MemoryFileSystemFactory;
import io.trino.metastore.Column;
import io.trino.metastore.Database;
import io.trino.metastore.HiveColumnStatistics;
import io.trino.metastore.HiveMetastore;
import io.trino.metastore.HiveMetastoreFactory;
import io.trino.metastore.HivePrincipal;
import io.trino.metastore.HivePrivilegeInfo;
import io.trino.metastore.HivePrivilegeInfo.HivePrivilege;
import io.trino.metastore.HiveType;
import io.trino.metastore.Partition;
import io.trino.metastore.PartitionStatistics;
import io.trino.metastore.PartitionWithStatistics;
import io.trino.metastore.PrincipalPrivileges;
import io.trino.metastore.StatisticsUpdateMode;
import io.trino.metastore.StorageFormat;
import io.trino.metastore.Table;
import io.trino.metastore.TableInfo;
import io.trino.plugin.hive.HiveColumnHandle;
import io.trino.plugin.hive.HiveTransactionHandle;
import io.trino.plugin.hive.parquet.ParquetReaderConfig;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorSplit;
import io.trino.spi.connector.ConnectorSplitSource;
import io.trino.spi.connector.ConnectorTransactionHandle;
import io.trino.spi.connector.Constraint;
import io.trino.spi.connector.DynamicFilterSnapshot;
import io.trino.spi.function.LanguageFunction;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.security.ConnectorIdentity;
import io.trino.spi.security.RoleGrant;
import io.trino.testing.TestingConnectorSession;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.atomic.AtomicInteger;

import static com.google.common.io.Resources.getResource;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.trino.hive.formats.HiveClassNames.HUDI_PARQUET_INPUT_FORMAT;
import static io.trino.hive.formats.HiveClassNames.MAPRED_PARQUET_OUTPUT_FORMAT_CLASS;
import static io.trino.hive.formats.HiveClassNames.PARQUET_HIVE_SERDE_CLASS;
import static io.trino.metastore.HiveType.HIVE_LONG;
import static io.trino.metastore.HiveType.HIVE_STRING;
import static io.trino.plugin.hive.HiveColumnHandle.ColumnType.PARTITION_KEY;
import static io.trino.plugin.hive.HiveColumnHandle.createBaseColumn;
import static io.trino.plugin.hive.TableType.EXTERNAL_TABLE;
import static io.trino.plugin.hudi.testing.ResourceHudiTablesInitializer.copyDir;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static java.util.Objects.requireNonNull;
import static org.apache.hudi.common.model.HoodieTableType.COPY_ON_WRITE;
import static org.assertj.core.api.Assertions.assertThat;

final class TestHudiSplitManager
{
    private static final String SCHEMA_NAME = "test_schema";
    private static final String PARTITIONED_TABLE_NAME = "partitioned_table";
    private static final String UNPARTITIONED_TABLE_NAME = "hudi_non_part_cow";

    private static final HiveColumnHandle PARTITION_COLUMN = createBaseColumn("dt", 0, HIVE_STRING, VARCHAR, PARTITION_KEY, Optional.empty());

    private static final StorageFormat STORAGE_FORMAT = StorageFormat.create(
            PARQUET_HIVE_SERDE_CLASS,
            HUDI_PARQUET_INPUT_FORMAT,
            MAPRED_PARQUET_OUTPUT_FORMAT_CLASS);

    @Test
    void testShortCircuitWhenPartitionPredicatesIsNone()
            throws Exception
    {
        assertPredicateShortCircuit(TupleDomain.none(), TupleDomain.all(), Constraint.alwaysTrue());
    }

    @Test
    void testShortCircuitWhenRegularPredicatesIsNone()
            throws Exception
    {
        assertPredicateShortCircuit(TupleDomain.all(), TupleDomain.none(), Constraint.alwaysTrue());
    }

    @Test
    void testShortCircuitWhenConstraintSummaryIsNone()
            throws Exception
    {
        assertPredicateShortCircuit(TupleDomain.all(), TupleDomain.all(), Constraint.alwaysFalse());
    }

    @Test
    void testShortCircuitWhenNoMatchingPartitions()
            throws Exception
    {
        String basePath = "memory:///hudi/partitioned_table";
        Table table = createTable(PARTITIONED_TABLE_NAME, basePath, ImmutableList.of(new Column("dt", HIVE_STRING, Optional.empty(), Map.of())));
        CountingHiveMetastore metastore = new CountingHiveMetastore(table, Optional.of(ImmutableList.of()));
        AtomicInteger fileSystemCreateCalls = new AtomicInteger();
        TrinoFileSystemFactory failingFileSystemFactory = _ -> {
            fileSystemCreateCalls.incrementAndGet();
            throw new AssertionError("Filesystem should not be accessed when no partitions match");
        };

        HudiTableHandle tableHandle = new HudiTableHandle(
                SCHEMA_NAME,
                PARTITIONED_TABLE_NAME,
                basePath,
                COPY_ON_WRITE,
                ImmutableList.of(PARTITION_COLUMN),
                TupleDomain.all(),
                TupleDomain.all());

        try (ScheduledThreadPoolExecutor executor = new ScheduledThreadPoolExecutor(1, daemonThreadsNamed("hudi-split-manager-test-%s"));
                ScheduledThreadPoolExecutor splitLoaderExecutor = new ScheduledThreadPoolExecutor(1, daemonThreadsNamed("hudi-split-loader-test-%s"))) {
            ConnectorTransactionHandle transaction = new HiveTransactionHandle(true);
            HudiTransactionManager transactionManager = createTransactionManager(metastore, failingFileSystemFactory);
            transactionManager.put(transaction);
            HudiSplitManager splitManager = new HudiSplitManager(
                    TESTING_TYPE_MANAGER,
                    transactionManager,
                    executor,
                    failingFileSystemFactory,
                    splitLoaderExecutor,
                    (_, _, _) -> Optional.empty(),
                    new HudiConfig());

            try (ConnectorSplitSource splitSource = splitManager.getSplits(
                    transaction,
                    createSession(),
                    tableHandle,
                    ImmutableSet.of(),
                    Constraint.alwaysTrue())) {
                assertThat(splitSource.isFinished()).isTrue();
                assertThat(splitSource.getNextBatch(100, DynamicFilterSnapshot.EMPTY).get()).isEmpty();
            }

            assertThat(metastore.tableCalls()).isEqualTo(1);
            assertThat(metastore.partitionNamesByFilterCalls()).isEqualTo(1);
            assertThat(fileSystemCreateCalls.get()).isZero();
            assertThat(executor.getTaskCount()).isZero();
            assertThat(splitLoaderExecutor.getTaskCount()).isZero();
        }
    }

    @Test
    void testUnpartitionedTableGeneratesSplits()
            throws Exception
    {
        Location tableLocation = Location.of("memory:///hudi/" + UNPARTITIONED_TABLE_NAME);
        MemoryFileSystemFactory delegateFileSystemFactory = new MemoryFileSystemFactory();
        copyDir(new File(getResource("hudi-testing-data/hudi_non_part_cow").toURI()).toPath(),
                delegateFileSystemFactory.create(ConnectorIdentity.ofUser("test")),
                tableLocation);

        AtomicInteger fileSystemCreateCalls = new AtomicInteger();
        TrinoFileSystemFactory countingFileSystemFactory = identity -> {
            fileSystemCreateCalls.incrementAndGet();
            return delegateFileSystemFactory.create(identity);
        };

        Table table = createTable(UNPARTITIONED_TABLE_NAME, tableLocation.toString(), ImmutableList.of());
        CountingHiveMetastore metastore = new CountingHiveMetastore(table, Optional.empty());
        HudiTableHandle tableHandle = new HudiTableHandle(
                SCHEMA_NAME,
                UNPARTITIONED_TABLE_NAME,
                tableLocation.toString(),
                COPY_ON_WRITE,
                ImmutableList.of(),
                TupleDomain.all(),
                TupleDomain.all());

        try (ScheduledThreadPoolExecutor executor = new ScheduledThreadPoolExecutor(1, daemonThreadsNamed("hudi-split-manager-test-%s"));
                ScheduledThreadPoolExecutor splitLoaderExecutor = new ScheduledThreadPoolExecutor(1, daemonThreadsNamed("hudi-split-loader-test-%s"))) {
            ConnectorTransactionHandle transaction = new HiveTransactionHandle(true);
            HudiTransactionManager transactionManager = createTransactionManager(metastore, countingFileSystemFactory);
            transactionManager.put(transaction);
            HudiSplitManager splitManager = new HudiSplitManager(
                    TESTING_TYPE_MANAGER,
                    transactionManager,
                    executor,
                    countingFileSystemFactory,
                    splitLoaderExecutor,
                    (_, _, _) -> Optional.empty(),
                    new HudiConfig());

            List<ConnectorSplit> splits = new ArrayList<>();
            try (ConnectorSplitSource splitSource = splitManager.getSplits(
                    transaction,
                    createSession(),
                    tableHandle,
                    ImmutableSet.of(),
                    Constraint.alwaysTrue())) {
                while (!splitSource.isFinished()) {
                    splits.addAll(splitSource.getNextBatch(100, DynamicFilterSnapshot.EMPTY).get());
                }
            }

            assertThat(splits).hasSize(1);
            assertThat(metastore.tableCalls()).isEqualTo(1);
            assertThat(metastore.partitionNamesByFilterCalls()).isZero();
            assertThat(fileSystemCreateCalls.get()).isEqualTo(1);
            assertThat(splitLoaderExecutor.getTaskCount()).isEqualTo(1);
        }
    }

    private static void assertPredicateShortCircuit(
            TupleDomain<HiveColumnHandle> partitionPredicates,
            TupleDomain<HiveColumnHandle> regularPredicates,
            Constraint constraint)
            throws Exception
    {
        String basePath = "memory:///hudi/partitioned_table";
        Table table = createTable(PARTITIONED_TABLE_NAME, basePath, ImmutableList.of(new Column("dt", HIVE_STRING, Optional.empty(), Map.of())));
        CountingHiveMetastore metastore = new CountingHiveMetastore(table, Optional.of(ImmutableList.of("dt=2021-12-09")));
        AtomicInteger fileSystemCreateCalls = new AtomicInteger();
        TrinoFileSystemFactory failingFileSystemFactory = _ -> {
            fileSystemCreateCalls.incrementAndGet();
            throw new AssertionError("Filesystem should not be accessed when predicates are empty");
        };

        HudiTableHandle tableHandle = new HudiTableHandle(
                SCHEMA_NAME,
                PARTITIONED_TABLE_NAME,
                basePath,
                COPY_ON_WRITE,
                ImmutableList.of(PARTITION_COLUMN),
                partitionPredicates,
                regularPredicates);

        try (ScheduledThreadPoolExecutor executor = new ScheduledThreadPoolExecutor(1, daemonThreadsNamed("hudi-split-manager-test-%s"));
                ScheduledThreadPoolExecutor splitLoaderExecutor = new ScheduledThreadPoolExecutor(1, daemonThreadsNamed("hudi-split-loader-test-%s"))) {
            ConnectorTransactionHandle transaction = new HiveTransactionHandle(true);
            HudiTransactionManager transactionManager = createTransactionManager(metastore, failingFileSystemFactory);
            transactionManager.put(transaction);
            HudiSplitManager splitManager = new HudiSplitManager(
                    TESTING_TYPE_MANAGER,
                    transactionManager,
                    executor,
                    failingFileSystemFactory,
                    splitLoaderExecutor,
                    (_, _, _) -> Optional.empty(),
                    new HudiConfig());

            try (ConnectorSplitSource splitSource = splitManager.getSplits(
                    transaction,
                    createSession(),
                    tableHandle,
                    ImmutableSet.of(),
                    constraint)) {
                assertThat(splitSource.isFinished()).isTrue();
                assertThat(splitSource.getNextBatch(100, DynamicFilterSnapshot.EMPTY).get()).isEmpty();
            }

            assertThat(metastore.tableCalls()).isZero();
            assertThat(metastore.partitionNamesByFilterCalls()).isZero();
            assertThat(fileSystemCreateCalls.get()).isZero();
            assertThat(executor.getTaskCount()).isZero();
            assertThat(splitLoaderExecutor.getTaskCount()).isZero();
        }
    }

    private static HudiTransactionManager createTransactionManager(HiveMetastore metastore, TrinoFileSystemFactory fileSystemFactory)
    {
        return new HudiTransactionManager(new HudiMetadataFactory(
                HiveMetastoreFactory.ofInstance(metastore, false),
                fileSystemFactory,
                TESTING_TYPE_MANAGER,
                new HudiConfig()));
    }

    private static ConnectorSession createSession()
    {
        return TestingConnectorSession.builder()
                .setPropertyMetadata(new HudiSessionProperties(new HudiConfig(), new ParquetReaderConfig()).getSessionProperties())
                .build();
    }

    private static Table createTable(String tableName, String location, List<Column> partitionColumns)
    {
        return Table.builder()
                .setDatabaseName(SCHEMA_NAME)
                .setTableName(tableName)
                .setTableType(EXTERNAL_TABLE.name())
                .setOwner(Optional.of("public"))
                .setDataColumns(ImmutableList.of(
                        new Column("_hoodie_commit_time", HIVE_STRING, Optional.empty(), Map.of()),
                        new Column("_hoodie_commit_seqno", HIVE_STRING, Optional.empty(), Map.of()),
                        new Column("_hoodie_record_key", HIVE_STRING, Optional.empty(), Map.of()),
                        new Column("_hoodie_partition_path", HIVE_STRING, Optional.empty(), Map.of()),
                        new Column("_hoodie_file_name", HIVE_STRING, Optional.empty(), Map.of()),
                        new Column("id", HIVE_LONG, Optional.empty(), Map.of()),
                        new Column("name", HIVE_STRING, Optional.empty(), Map.of()),
                        new Column("ts", HIVE_LONG, Optional.empty(), Map.of())))
                .setPartitionColumns(partitionColumns)
                .setParameters(ImmutableMap.of("serialization.format", "1", "EXTERNAL", "TRUE"))
                .withStorage(storageBuilder -> storageBuilder
                        .setStorageFormat(STORAGE_FORMAT)
                        .setLocation(location))
                .build();
    }

    private static final class CountingHiveMetastore
            implements HiveMetastore
    {
        private final Table table;
        private final Optional<List<String>> partitionNames;
        private final AtomicInteger tableCalls = new AtomicInteger();
        private final AtomicInteger partitionNamesByFilterCalls = new AtomicInteger();

        CountingHiveMetastore(Table table, Optional<List<String>> partitionNames)
        {
            this.table = requireNonNull(table, "table is null");
            this.partitionNames = requireNonNull(partitionNames, "partitionNames is null");
        }

        int tableCalls()
        {
            return tableCalls.get();
        }

        int partitionNamesByFilterCalls()
        {
            return partitionNamesByFilterCalls.get();
        }

        @Override
        public Optional<Table> getTable(String databaseName, String tableName)
        {
            tableCalls.incrementAndGet();
            if (table.getDatabaseName().equals(databaseName) && table.getTableName().equals(tableName)) {
                return Optional.of(table);
            }
            return Optional.empty();
        }

        @Override
        public Optional<List<String>> getPartitionNamesByFilter(
                String databaseName,
                String tableName,
                List<String> columnNames,
                TupleDomain<String> partitionKeysFilter)
        {
            partitionNamesByFilterCalls.incrementAndGet();
            return partitionNames;
        }

        @Override
        public Optional<Database> getDatabase(String databaseName)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public List<String> getAllDatabases()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public Map<String, HiveColumnStatistics> getTableColumnStatistics(String databaseName, String tableName, Set<String> columnNames)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public Map<String, Map<String, HiveColumnStatistics>> getPartitionColumnStatistics(
                String databaseName,
                String tableName,
                Set<String> partitionNames,
                Set<String> columnNames)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void updateTableStatistics(String databaseName, String tableName, OptionalLong acidWriteId, StatisticsUpdateMode mode, PartitionStatistics statisticsUpdate)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void updatePartitionStatistics(Table table, StatisticsUpdateMode mode, Map<String, PartitionStatistics> partitionUpdates)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public List<TableInfo> getTables(String databaseName)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public List<String> getTableNamesWithParameters(String databaseName, String parameterKey, Set<String> parameterValues)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void createDatabase(Database database)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void dropDatabase(String databaseName, boolean deleteData)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void renameDatabase(String databaseName, String newDatabaseName)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void setDatabaseOwner(String databaseName, HivePrincipal principal)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void createTable(Table table, PrincipalPrivileges principalPrivileges)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void dropTable(String databaseName, String tableName, boolean deleteData)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void replaceTable(String databaseName, String tableName, Table newTable, PrincipalPrivileges principalPrivileges, Map<String, String> environmentContext)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void renameTable(String databaseName, String tableName, String newDatabaseName, String newTableName)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void commentTable(String databaseName, String tableName, Optional<String> comment)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void setTableOwner(String databaseName, String tableName, HivePrincipal principal)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void commentColumn(String databaseName, String tableName, String columnName, Optional<String> comment)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void addColumn(String databaseName, String tableName, String columnName, HiveType columnType, String columnComment)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void renameColumn(String databaseName, String tableName, String oldColumnName, String newColumnName)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void dropColumn(String databaseName, String tableName, String columnName)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public Optional<Partition> getPartition(Table table, List<String> partitionValues)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public Map<String, Optional<Partition>> getPartitionsByNames(Table table, List<String> partitionNames)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void addPartitions(String databaseName, String tableName, List<PartitionWithStatistics> partitions)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void dropPartition(String databaseName, String tableName, List<String> parts, boolean deleteData)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void alterPartition(String databaseName, String tableName, PartitionWithStatistics partition)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void createRole(String role, String grantor)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void dropRole(String role)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public Set<String> listRoles()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void grantRoles(Set<String> roles, Set<HivePrincipal> grantees, boolean adminOption, HivePrincipal grantor)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void revokeRoles(Set<String> roles, Set<HivePrincipal> grantees, boolean adminOption, HivePrincipal grantor)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public Set<RoleGrant> listRoleGrants(HivePrincipal principal)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void grantTablePrivileges(String databaseName, String tableName, String tableOwner, HivePrincipal grantee, HivePrincipal grantor, Set<HivePrivilege> privileges, boolean grantOption)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void revokeTablePrivileges(String databaseName, String tableName, String tableOwner, HivePrincipal grantee, HivePrincipal grantor, Set<HivePrivilege> privileges, boolean grantOption)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public Set<HivePrivilegeInfo> listTablePrivileges(String databaseName, String tableName, Optional<String> tableOwner, Optional<HivePrincipal> principal)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean functionExists(String databaseName, String functionName, String signatureToken)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public Collection<LanguageFunction> getAllFunctions(String databaseName)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public Collection<LanguageFunction> getFunctions(String databaseName, String functionName)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void createFunction(String databaseName, String functionName, LanguageFunction function)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void replaceFunction(String databaseName, String functionName, LanguageFunction function)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void dropFunction(String databaseName, String functionName, String signatureToken)
        {
            throw new UnsupportedOperationException();
        }
    }
}
