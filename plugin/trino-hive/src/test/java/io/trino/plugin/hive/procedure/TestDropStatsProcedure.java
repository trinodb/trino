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
package io.trino.plugin.hive.procedure;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.filesystem.memory.MemoryFileSystemFactory;
import io.trino.metastore.Column;
import io.trino.metastore.Database;
import io.trino.metastore.HiveColumnStatistics;
import io.trino.metastore.HiveMetastore;
import io.trino.metastore.HivePrincipal;
import io.trino.metastore.HivePrivilegeInfo;
import io.trino.metastore.HivePrivilegeInfo.HivePrivilege;
import io.trino.metastore.HiveType;
import io.trino.metastore.Partition;
import io.trino.metastore.PartitionStatistics;
import io.trino.metastore.PartitionWithStatistics;
import io.trino.metastore.PrincipalPrivileges;
import io.trino.metastore.StatisticsUpdateMode;
import io.trino.metastore.Table;
import io.trino.metastore.TableInfo;
import io.trino.plugin.hive.HiveConfig;
import io.trino.plugin.hive.TableInvalidationCallback;
import io.trino.plugin.hive.TransactionalMetadata;
import io.trino.plugin.hive.TransactionalMetadataFactory;
import io.trino.plugin.hive.fs.DirectoryLister;
import io.trino.plugin.hive.metastore.SemiTransactionalHiveMetastore;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorAccessControl;
import io.trino.spi.connector.ConnectorSecurityContext;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.ConnectorTableVersion;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.function.LanguageFunction;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.security.RoleGrant;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.ScheduledExecutorService;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.trino.metastore.HiveType.HIVE_INT;
import static io.trino.metastore.HiveType.HIVE_STRING;
import static io.trino.metastore.StatisticsUpdateMode.CLEAR_ALL;
import static io.trino.plugin.hive.HiveColumnHandle.ColumnType.PARTITION_KEY;
import static io.trino.plugin.hive.HiveColumnHandle.ColumnType.REGULAR;
import static io.trino.plugin.hive.HiveColumnHandle.createBaseColumn;
import static io.trino.plugin.hive.HiveStorageFormat.ORC;
import static io.trino.plugin.hive.HiveTestUtils.SESSION;
import static io.trino.plugin.hive.TableType.EXTERNAL_TABLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static org.assertj.core.api.Assertions.assertThat;

final class TestDropStatsProcedure
{
    private static final String SCHEMA_NAME = "test_schema";
    private static final String TABLE_NAME = "test_table";
    private static final String PARTITION_COLUMN = "part";

    private static final ConnectorAccessControl ALLOW_INSERT_ACCESS_CONTROL = new ConnectorAccessControl()
    {
        @Override
        public void checkCanInsertIntoTable(ConnectorSecurityContext context, SchemaTableName tableName, Optional<String> branch) {}
    };

    private static final Table PARTITIONED_TABLE = Table.builder()
            .setDatabaseName(SCHEMA_NAME)
            .setTableName(TABLE_NAME)
            .setTableType(EXTERNAL_TABLE.name())
            .setOwner(Optional.of("test"))
            .setDataColumns(ImmutableList.of(new Column("data", HIVE_INT, Optional.empty(), Map.of())))
            .setPartitionColumns(ImmutableList.of(new Column(PARTITION_COLUMN, HIVE_STRING, Optional.empty(), Map.of())))
            .setParameters(ImmutableMap.of("EXTERNAL", "TRUE"))
            .withStorage(storage -> storage
                    .setStorageFormat(ORC.toStorageFormat())
                    .setLocation("memory:///data/" + TABLE_NAME))
            .build();

    @Test
    void testDropAllPartitionStatsBatched()
    {
        List<String> partitionNames = IntStream.range(0, 20)
                .mapToObj(i -> PARTITION_COLUMN + "=p" + i)
                .collect(toImmutableList());
        CountingHiveMetastore metastore = new CountingHiveMetastore(Optional.of(PARTITIONED_TABLE), Optional.of(partitionNames));

        dropStats(metastore, new HiveConfig().setMaxPartitionBatchSize(5), null);

        // 1 getTable from SemiTransactionalHiveMetastore.getPartitionNamesByFilter + 1 from DropStatsProcedure
        assertThat(metastore.getTableCalls).isEqualTo(2);
        assertThat(metastore.updatePartitionStatisticsCalls).isEqualTo(4);
        assertThat(metastore.recordedBatches).containsExactly(
                partitionNames.subList(0, 5),
                partitionNames.subList(5, 10),
                partitionNames.subList(10, 15),
                partitionNames.subList(15, 20));
    }

    @Test
    void testDropAllPartitionStatsDefaultBatchSize()
    {
        List<String> partitionNames = IntStream.range(0, 100)
                .mapToObj(i -> PARTITION_COLUMN + "=p" + i)
                .collect(toImmutableList());
        CountingHiveMetastore metastore = new CountingHiveMetastore(Optional.of(PARTITIONED_TABLE), Optional.of(partitionNames));

        dropStats(metastore, new HiveConfig(), null);

        // 1 getTable from SemiTransactionalHiveMetastore.getPartitionNamesByFilter + 1 from DropStatsProcedure
        assertThat(metastore.getTableCalls).isEqualTo(2);
        assertThat(metastore.updatePartitionStatisticsCalls).isEqualTo(1);
        assertThat(metastore.recordedBatches).containsExactly(partitionNames);
    }

    @Test
    void testDropExplicitPartitionStatsBatched()
    {
        CountingHiveMetastore metastore = new CountingHiveMetastore(Optional.of(PARTITIONED_TABLE), Optional.of(ImmutableList.of()));
        List<List<String>> partitionValues = IntStream.range(0, 20)
                .mapToObj(i -> ImmutableList.of("p" + i))
                .collect(toImmutableList());

        dropStats(metastore, new HiveConfig().setMaxPartitionBatchSize(5), partitionValues);

        assertThat(metastore.getTableCalls).isEqualTo(1);
        assertThat(metastore.updatePartitionStatisticsCalls).isEqualTo(4);
        assertThat(metastore.recordedBatches).containsExactly(
                ImmutableList.of("part=p0", "part=p1", "part=p2", "part=p3", "part=p4"),
                ImmutableList.of("part=p5", "part=p6", "part=p7", "part=p8", "part=p9"),
                ImmutableList.of("part=p10", "part=p11", "part=p12", "part=p13", "part=p14"),
                ImmutableList.of("part=p15", "part=p16", "part=p17", "part=p18", "part=p19"));
    }

    @Test
    void testDropExplicitPartitionStatsDefaultBatchSize()
    {
        CountingHiveMetastore metastore = new CountingHiveMetastore(Optional.of(PARTITIONED_TABLE), Optional.of(ImmutableList.of()));
        List<List<String>> partitionValues = IntStream.range(0, 100)
                .mapToObj(i -> ImmutableList.of("p" + i))
                .collect(toImmutableList());
        List<String> expectedPartitionNames = IntStream.range(0, 100)
                .mapToObj(i -> PARTITION_COLUMN + "=p" + i)
                .collect(toImmutableList());

        dropStats(metastore, new HiveConfig(), partitionValues);

        assertThat(metastore.getTableCalls).isEqualTo(1);
        assertThat(metastore.updatePartitionStatisticsCalls).isEqualTo(1);
        assertThat(metastore.recordedBatches).containsExactly(expectedPartitionNames);
    }

    @Test
    void testDropExplicitPartitionStatsDeduplicatesPreservingOrder()
    {
        CountingHiveMetastore metastore = new CountingHiveMetastore(Optional.of(PARTITIONED_TABLE), Optional.of(ImmutableList.of()));
        List<List<String>> partitionValues = ImmutableList.of(
                ImmutableList.of("p2"),
                ImmutableList.of("p1"),
                ImmutableList.of("p2"),
                ImmutableList.of("p3"),
                ImmutableList.of("p1"));

        dropStats(metastore, new HiveConfig().setMaxPartitionBatchSize(2), partitionValues);

        assertThat(metastore.getTableCalls).isEqualTo(1);
        assertThat(metastore.updatePartitionStatisticsCalls).isEqualTo(2);
        assertThat(metastore.recordedBatches).containsExactly(
                ImmutableList.of("part=p2", "part=p1"),
                ImmutableList.of("part=p3"));
    }

    @Test
    void testDropAllPartitionStatsEmptyPartitionedTable()
    {
        CountingHiveMetastore emptyListMetastore = new CountingHiveMetastore(Optional.of(PARTITIONED_TABLE), Optional.of(ImmutableList.of()));
        dropStats(emptyListMetastore, new HiveConfig().setMaxPartitionBatchSize(5), null);

        // Only the 1 getTable inside SemiTransactionalHiveMetastore.getPartitionNamesByFilter; 0 from DropStatsProcedure
        assertThat(emptyListMetastore.getTableCalls).isEqualTo(1);
        assertThat(emptyListMetastore.updatePartitionStatisticsCalls).isZero();
        assertThat(emptyListMetastore.recordedBatches).isEmpty();

        // When table disappears before getPartitionNamesByFilter, it returns Optional.empty() and DropStatsProcedure does no extra calls
        CountingHiveMetastore missingTableMetastore = new CountingHiveMetastore(Optional.empty(), Optional.empty());
        dropStats(missingTableMetastore, new HiveConfig().setMaxPartitionBatchSize(5), null);

        assertThat(missingTableMetastore.getTableCalls).isEqualTo(1);
        assertThat(missingTableMetastore.updatePartitionStatisticsCalls).isZero();
        assertThat(missingTableMetastore.recordedBatches).isEmpty();
    }

    private static void dropStats(CountingHiveMetastore metastore, HiveConfig hiveConfig, List<?> partitionValues)
    {
        ScheduledExecutorService heartbeatService = newSingleThreadScheduledExecutor();
        try {
            SemiTransactionalHiveMetastore transactionalMetastore = new SemiTransactionalHiveMetastore(
                    TESTING_TYPE_MANAGER,
                    false,
                    new MemoryFileSystemFactory(),
                    metastore,
                    directExecutor(),
                    directExecutor(),
                    directExecutor(),
                    hiveConfig.getMaxPartitionBatchSize(),
                    false,
                    false,
                    false,
                    Optional.empty(),
                    heartbeatService,
                    new TableInvalidationCallback() {});

            TransactionalMetadataFactory metadataFactory = (_, _) -> new TestingTransactionalMetadata(transactionalMetastore);
            DropStatsProcedure procedure = new DropStatsProcedure(metadataFactory, hiveConfig);
            procedure.dropStats(SESSION, ALLOW_INSERT_ACCESS_CONTROL, SCHEMA_NAME, TABLE_NAME, partitionValues);
        }
        finally {
            heartbeatService.shutdownNow();
        }
    }

    private static final class TestingTransactionalMetadata
            implements TransactionalMetadata
    {
        private static final ConnectorTableHandle TABLE_HANDLE = new ConnectorTableHandle() {};
        private static final Map<String, ColumnHandle> COLUMN_HANDLES = ImmutableMap.of(
                "data", createBaseColumn("data", 0, HIVE_INT, INTEGER, REGULAR, Optional.empty()),
                PARTITION_COLUMN, createBaseColumn(PARTITION_COLUMN, 1, HIVE_STRING, VARCHAR, PARTITION_KEY, Optional.empty()));

        private final SemiTransactionalHiveMetastore metastore;

        private TestingTransactionalMetadata(SemiTransactionalHiveMetastore metastore)
        {
            this.metastore = metastore;
        }

        @Override
        public void beginQuery(ConnectorSession session)
        {
            metastore.beginQuery(session);
        }

        @Override
        public void cleanupQuery(ConnectorSession session)
        {
            metastore.cleanupQuery(session);
        }

        @Override
        public ConnectorTableHandle getTableHandle(ConnectorSession session, SchemaTableName tableName, Optional<ConnectorTableVersion> startVersion, Optional<ConnectorTableVersion> endVersion)
        {
            if (tableName.equals(new SchemaTableName(SCHEMA_NAME, TABLE_NAME))) {
                return TABLE_HANDLE;
            }
            return null;
        }

        @Override
        public Map<String, ColumnHandle> getColumnHandles(ConnectorSession session, ConnectorTableHandle tableHandle)
        {
            return COLUMN_HANDLES;
        }

        @Override
        public SemiTransactionalHiveMetastore getMetastore()
        {
            return metastore;
        }

        @Override
        public DirectoryLister getDirectoryLister()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void commit()
        {
            metastore.commit();
        }

        @Override
        public void rollback()
        {
            metastore.rollback();
        }
    }

    private static final class CountingHiveMetastore
            implements HiveMetastore
    {
        private final Optional<Table> table;
        private final Optional<List<String>> partitionNames;
        private final List<List<String>> recordedBatches = new ArrayList<>();
        private int getTableCalls;
        private int updatePartitionStatisticsCalls;

        private CountingHiveMetastore(Optional<Table> table, Optional<List<String>> partitionNames)
        {
            this.table = table;
            this.partitionNames = partitionNames;
        }

        @Override
        public Optional<Table> getTable(String databaseName, String tableName)
        {
            getTableCalls++;
            return table.filter(existing -> databaseName.equals(existing.getDatabaseName()) && tableName.equals(existing.getTableName()));
        }

        @Override
        public Optional<List<String>> getPartitionNamesByFilter(String databaseName, String tableName, List<String> columnNames, TupleDomain<String> partitionKeysFilter)
        {
            return partitionNames;
        }

        @Override
        public void updatePartitionStatistics(Table table, StatisticsUpdateMode mode, Map<String, PartitionStatistics> partitionUpdates)
        {
            assertThat(this.table).contains(table);
            assertThat(mode).isEqualTo(CLEAR_ALL);
            assertThat(partitionUpdates.values()).containsOnly(PartitionStatistics.empty());
            updatePartitionStatisticsCalls++;
            recordedBatches.add(ImmutableList.copyOf(partitionUpdates.keySet()));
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
        public Map<String, Map<String, HiveColumnStatistics>> getPartitionColumnStatistics(String databaseName, String tableName, Set<String> partitionNames, Set<String> columnNames)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void updateTableStatistics(String databaseName, String tableName, OptionalLong acidWriteId, StatisticsUpdateMode mode, PartitionStatistics statisticsUpdate)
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
