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
import io.trino.filesystem.TrinoFileSystemFactory;
import io.trino.metastore.Column;
import io.trino.metastore.Database;
import io.trino.metastore.HiveColumnStatistics;
import io.trino.metastore.HiveMetastore;
import io.trino.metastore.HivePrincipal;
import io.trino.metastore.HivePrivilegeInfo;
import io.trino.metastore.HiveType;
import io.trino.metastore.Partition;
import io.trino.metastore.PartitionStatistics;
import io.trino.metastore.PartitionWithStatistics;
import io.trino.metastore.PrincipalPrivileges;
import io.trino.metastore.StatisticsUpdateMode;
import io.trino.metastore.StorageFormat;
import io.trino.metastore.Table;
import io.trino.metastore.TableInfo;
import io.trino.metastore.TableInfo.ExtendedRelationType;
import io.trino.plugin.hive.parquet.ParquetReaderConfig;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.RelationColumnsMetadata;
import io.trino.spi.connector.RelationCommentMetadata;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.function.LanguageFunction;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.security.RoleGrant;
import io.trino.testing.TestingConnectorSession;
import org.junit.jupiter.api.Test;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.UnaryOperator;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.hive.formats.HiveClassNames.HUDI_PARQUET_INPUT_FORMAT;
import static io.trino.hive.formats.HiveClassNames.MAPRED_PARQUET_INPUT_FORMAT_CLASS;
import static io.trino.hive.formats.HiveClassNames.MAPRED_PARQUET_OUTPUT_FORMAT_CLASS;
import static io.trino.hive.formats.HiveClassNames.PARQUET_HIVE_SERDE_CLASS;
import static io.trino.metastore.HiveType.HIVE_LONG;
import static io.trino.metastore.HiveType.HIVE_STRING;
import static io.trino.metastore.StorageFormat.VIEW_STORAGE_FORMAT;
import static io.trino.metastore.Table.TABLE_COMMENT;
import static io.trino.metastore.TableInfo.ICEBERG_MATERIALIZED_VIEW_COMMENT;
import static io.trino.metastore.TableInfo.PRESTO_VIEW_COMMENT;
import static io.trino.plugin.hive.TableType.EXTERNAL_TABLE;
import static io.trino.plugin.hive.TableType.VIRTUAL_VIEW;
import static io.trino.testing.assertions.Assert.assertEqualsIgnoreOrder;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static org.assertj.core.api.Assertions.assertThat;

final class TestHudiMetadataListing
{
    private static final String SCHEMA = "default";

    private static final StorageFormat HUDI_STORAGE_FORMAT = StorageFormat.create(
            PARQUET_HIVE_SERDE_CLASS,
            HUDI_PARQUET_INPUT_FORMAT,
            MAPRED_PARQUET_OUTPUT_FORMAT_CLASS);

    private static final StorageFormat HIVE_PARQUET_STORAGE_FORMAT = StorageFormat.create(
            PARQUET_HIVE_SERDE_CLASS,
            MAPRED_PARQUET_INPUT_FORMAT_CLASS,
            MAPRED_PARQUET_OUTPUT_FORMAT_CLASS);

    private static final TrinoFileSystemFactory FAILING_FILE_SYSTEM_FACTORY = _ -> {
        throw new AssertionError("Filesystem must not be accessed");
    };

    private static final ConnectorSession SESSION = TestingConnectorSession.builder()
            .setPropertyMetadata(new HudiSessionProperties(new HudiConfig(), new ParquetReaderConfig()).getSessionProperties())
            .build();

    @Test
    void testStreamRelationColumnsAppliesFilterUpfront()
    {
        ImmutableMap.Builder<SchemaTableName, Table> tables = ImmutableMap.builder();
        for (int i = 0; i < 20; i++) {
            SchemaTableName name = new SchemaTableName(SCHEMA, "hudi_table_" + i);
            tables.put(name, hudiTable(name, Optional.of("comment " + i)));
        }

        CountingHiveMetastore metastore = new CountingHiveMetastore(tables.buildOrThrow());
        HudiMetadata metadata = new HudiMetadata(metastore, FAILING_FILE_SYSTEM_FACTORY, TESTING_TYPE_MANAGER);

        SchemaTableName target = new SchemaTableName(SCHEMA, "hudi_table_7");
        List<RelationColumnsMetadata> results = ImmutableList.copyOf(
                metadata.streamRelationColumns(
                        SESSION,
                        Optional.of(SCHEMA),
                        candidates -> candidates.contains(target) ? ImmutableSet.of(target) : ImmutableSet.of()));

        assertThat(metastore.getTableCallCount()).isEqualTo(1);
        assertThat(results).hasSize(1);
        assertThat(results.getFirst().name()).isEqualTo(target);
        assertThat(results.getFirst().tableColumns()).isPresent();
        assertThat(results.getFirst().tableColumns().orElseThrow().stream()
                .filter(column -> !column.isHidden())
                .map(ColumnMetadata::getName)
                .collect(toImmutableList()))
                .containsExactly("id", "name");
    }

    @Test
    void testStreamRelationColumnsEmptyFilter()
    {
        ImmutableMap.Builder<SchemaTableName, Table> tables = ImmutableMap.builder();
        for (int i = 0; i < 20; i++) {
            SchemaTableName name = new SchemaTableName(SCHEMA, "hudi_table_" + i);
            tables.put(name, hudiTable(name, Optional.empty()));
        }

        CountingHiveMetastore metastore = new CountingHiveMetastore(tables.buildOrThrow());
        HudiMetadata metadata = new HudiMetadata(metastore, FAILING_FILE_SYSTEM_FACTORY, TESTING_TYPE_MANAGER);

        AtomicBoolean filterInvoked = new AtomicBoolean();
        List<RelationColumnsMetadata> results = ImmutableList.copyOf(
                metadata.streamRelationColumns(
                        SESSION,
                        Optional.of(SCHEMA),
                        candidates -> {
                            filterInvoked.set(true);
                            assertThat(candidates).hasSize(20);
                            return ImmutableSet.of();
                        }));

        assertThat(filterInvoked).isTrue();
        assertThat(results).isEmpty();
        assertThat(metastore.getTableCallCount()).isZero();
    }

    @Test
    void testStreamRelationColumnsSkipsConcurrentlyDroppedTable()
    {
        SchemaTableName existing = new SchemaTableName(SCHEMA, "hudi_existing");
        SchemaTableName dropped = new SchemaTableName(SCHEMA, "hudi_dropped");

        CountingHiveMetastore metastore = new CountingHiveMetastore(
                ImmutableList.of(
                        new TableInfo(existing, ExtendedRelationType.TABLE),
                        new TableInfo(dropped, ExtendedRelationType.TABLE)),
                ImmutableMap.of(existing, hudiTable(existing, Optional.empty())),
                ImmutableSet.of());
        HudiMetadata metadata = new HudiMetadata(metastore, FAILING_FILE_SYSTEM_FACTORY, TESTING_TYPE_MANAGER);

        List<RelationColumnsMetadata> results = ImmutableList.copyOf(
                metadata.streamRelationColumns(SESSION, Optional.of(SCHEMA), UnaryOperator.identity()));

        assertThat(results).extracting(RelationColumnsMetadata::name).containsExactly(existing);
        assertThat(metastore.getTableCallCount()).isEqualTo(2);
    }

    @Test
    void testStreamRelationCommentsAvoidsFilesystemAccess()
    {
        ImmutableMap.Builder<SchemaTableName, Table> tables = ImmutableMap.builder();
        ImmutableList.Builder<RelationCommentMetadata> expected = ImmutableList.builder();
        for (int i = 0; i < 10; i++) {
            SchemaTableName name = new SchemaTableName(SCHEMA, "hudi_table_" + i);
            Optional<String> comment = (i % 2 == 0) ? Optional.of("Hudi table comment " + i) : Optional.empty();
            tables.put(name, hudiTable(name, comment));
            expected.add(RelationCommentMetadata.forRelation(name, comment));
        }

        CountingHiveMetastore metastore = new CountingHiveMetastore(tables.buildOrThrow());
        HudiMetadata metadata = new HudiMetadata(metastore, FAILING_FILE_SYSTEM_FACTORY, TESTING_TYPE_MANAGER);

        List<RelationCommentMetadata> results = ImmutableList.copyOf(
                metadata.streamRelationComments(SESSION, Optional.of(SCHEMA), UnaryOperator.identity()));

        assertEqualsIgnoreOrder(results, expected.build());
        assertThat(metastore.getTableCallCount()).isEqualTo(10);
    }

    @Test
    void testStreamRelationCommentsAppliesFilterUpfront()
    {
        ImmutableMap.Builder<SchemaTableName, Table> tables = ImmutableMap.builder();
        for (int i = 0; i < 20; i++) {
            SchemaTableName name = new SchemaTableName(SCHEMA, "hudi_table_" + i);
            tables.put(name, hudiTable(name, Optional.of("comment " + i)));
        }

        CountingHiveMetastore metastore = new CountingHiveMetastore(tables.buildOrThrow());
        HudiMetadata metadata = new HudiMetadata(metastore, FAILING_FILE_SYSTEM_FACTORY, TESTING_TYPE_MANAGER);

        SchemaTableName target = new SchemaTableName(SCHEMA, "hudi_table_3");
        List<RelationCommentMetadata> singleResult = ImmutableList.copyOf(
                metadata.streamRelationComments(
                        SESSION,
                        Optional.of(SCHEMA),
                        candidates -> candidates.contains(target) ? ImmutableSet.of(target) : ImmutableSet.of()));

        assertThat(singleResult).containsExactly(RelationCommentMetadata.forRelation(target, Optional.of("comment 3")));
        assertThat(metastore.getTableCallCount()).isEqualTo(1);

        metastore.resetTableCallCount();
        AtomicBoolean filterInvoked = new AtomicBoolean();
        List<RelationCommentMetadata> emptyResult = ImmutableList.copyOf(
                metadata.streamRelationComments(
                        SESSION,
                        Optional.of(SCHEMA),
                        candidates -> {
                            filterInvoked.set(true);
                            assertThat(candidates).hasSize(20);
                            return ImmutableSet.of();
                        }));

        assertThat(filterInvoked).isTrue();
        assertThat(emptyResult).isEmpty();
        assertThat(metastore.getTableCallCount()).isZero();
    }

    @Test
    void testStreamRelationCommentsSharedMetastoreDoesNotLeakNonHudiComments()
    {
        SchemaTableName hudiTable = new SchemaTableName(SCHEMA, "hudi_table");
        SchemaTableName hiveTable = new SchemaTableName(SCHEMA, "hive_table");
        SchemaTableName trinoView = new SchemaTableName(SCHEMA, "trino_view");
        SchemaTableName icebergMaterializedView = new SchemaTableName(SCHEMA, "iceberg_mv");

        CountingHiveMetastore metastore = new CountingHiveMetastore(
                ImmutableList.of(
                        new TableInfo(hudiTable, ExtendedRelationType.TABLE),
                        new TableInfo(hiveTable, ExtendedRelationType.TABLE),
                        new TableInfo(trinoView, ExtendedRelationType.TRINO_VIEW),
                        new TableInfo(icebergMaterializedView, ExtendedRelationType.TRINO_MATERIALIZED_VIEW)),
                ImmutableMap.of(
                        hudiTable, hudiTable(hudiTable, Optional.of("Hudi comment")),
                        hiveTable, hiveTable(hiveTable, Optional.of("Hive table comment")),
                        trinoView, viewTable(trinoView, PRESTO_VIEW_COMMENT),
                        icebergMaterializedView, viewTable(icebergMaterializedView, ICEBERG_MATERIALIZED_VIEW_COMMENT)),
                ImmutableSet.of());
        HudiMetadata metadata = new HudiMetadata(metastore, FAILING_FILE_SYSTEM_FACTORY, TESTING_TYPE_MANAGER);

        List<RelationCommentMetadata> results = ImmutableList.copyOf(
                metadata.streamRelationComments(SESSION, Optional.of(SCHEMA), UnaryOperator.identity()));

        assertThat(results).containsExactlyInAnyOrder(
                RelationCommentMetadata.forRelation(hudiTable, Optional.of("Hudi comment")),
                RelationCommentMetadata.forRelation(hiveTable, Optional.empty()),
                RelationCommentMetadata.forRelation(trinoView, Optional.empty()),
                RelationCommentMetadata.forRelation(icebergMaterializedView, Optional.empty()));
    }

    @Test
    void testStreamRelationCommentsOmitsConcurrentlyDroppedTable()
    {
        SchemaTableName existing = new SchemaTableName(SCHEMA, "hudi_existing");
        SchemaTableName dropped = new SchemaTableName(SCHEMA, "hudi_dropped");

        CountingHiveMetastore metastore = new CountingHiveMetastore(
                ImmutableList.of(
                        new TableInfo(existing, ExtendedRelationType.TABLE),
                        new TableInfo(dropped, ExtendedRelationType.TABLE)),
                ImmutableMap.of(existing, hudiTable(existing, Optional.of("Existing comment"))),
                ImmutableSet.of());
        HudiMetadata metadata = new HudiMetadata(metastore, FAILING_FILE_SYSTEM_FACTORY, TESTING_TYPE_MANAGER);

        List<RelationCommentMetadata> results = ImmutableList.copyOf(
                metadata.streamRelationComments(SESSION, Optional.of(SCHEMA), UnaryOperator.identity()));

        assertThat(results).containsExactly(RelationCommentMetadata.forRelation(existing, Optional.of("Existing comment")));
    }

    @Test
    void testStreamRelationCommentsHandlesCorruptedMetastoreTable()
    {
        SchemaTableName firstGood = new SchemaTableName(SCHEMA, "hudi_good_1");
        SchemaTableName corrupted = new SchemaTableName(SCHEMA, "hudi_corrupted");
        SchemaTableName secondGood = new SchemaTableName(SCHEMA, "hudi_good_2");

        CountingHiveMetastore metastore = new CountingHiveMetastore(
                ImmutableList.of(
                        new TableInfo(firstGood, ExtendedRelationType.TABLE),
                        new TableInfo(corrupted, ExtendedRelationType.TABLE),
                        new TableInfo(secondGood, ExtendedRelationType.TABLE)),
                ImmutableMap.of(
                        firstGood, hudiTable(firstGood, Optional.of("First comment")),
                        secondGood, hudiTable(secondGood, Optional.of("Second comment"))),
                ImmutableSet.of(corrupted));
        HudiMetadata metadata = new HudiMetadata(metastore, FAILING_FILE_SYSTEM_FACTORY, TESTING_TYPE_MANAGER);

        List<RelationCommentMetadata> results = ImmutableList.copyOf(
                metadata.streamRelationComments(SESSION, Optional.of(SCHEMA), UnaryOperator.identity()));

        assertThat(results).containsExactlyInAnyOrder(
                RelationCommentMetadata.forRelation(firstGood, Optional.of("First comment")),
                RelationCommentMetadata.forRelation(corrupted, Optional.empty()),
                RelationCommentMetadata.forRelation(secondGood, Optional.of("Second comment")));
    }

    private static Table hudiTable(SchemaTableName name, Optional<String> comment)
    {
        ImmutableMap.Builder<String, String> parameters = ImmutableMap.builder();
        comment.ifPresent(value -> parameters.put(TABLE_COMMENT, value));
        return Table.builder()
                .setDatabaseName(name.getSchemaName())
                .setTableName(name.getTableName())
                .setTableType(EXTERNAL_TABLE.name())
                .setOwner(Optional.of("owner"))
                .setDataColumns(ImmutableList.of(
                        new Column("id", HIVE_LONG, Optional.empty(), ImmutableMap.of()),
                        new Column("name", HIVE_STRING, Optional.empty(), ImmutableMap.of())))
                .setPartitionColumns(ImmutableList.of())
                .setParameters(parameters.buildOrThrow())
                .withStorage(storage -> storage
                        .setStorageFormat(HUDI_STORAGE_FORMAT)
                        .setLocation("s3://bucket/" + name.getSchemaName() + "/" + name.getTableName()))
                .build();
    }

    private static Table hiveTable(SchemaTableName name, Optional<String> comment)
    {
        ImmutableMap.Builder<String, String> parameters = ImmutableMap.builder();
        comment.ifPresent(value -> parameters.put(TABLE_COMMENT, value));
        return Table.builder()
                .setDatabaseName(name.getSchemaName())
                .setTableName(name.getTableName())
                .setTableType(EXTERNAL_TABLE.name())
                .setOwner(Optional.of("owner"))
                .setDataColumns(ImmutableList.of(new Column("id", HIVE_LONG, Optional.empty(), ImmutableMap.of())))
                .setPartitionColumns(ImmutableList.of())
                .setParameters(parameters.buildOrThrow())
                .withStorage(storage -> storage
                        .setStorageFormat(HIVE_PARQUET_STORAGE_FORMAT)
                        .setLocation("s3://bucket/" + name.getSchemaName() + "/" + name.getTableName()))
                .build();
    }

    private static Table viewTable(SchemaTableName name, String comment)
    {
        return Table.builder()
                .setDatabaseName(name.getSchemaName())
                .setTableName(name.getTableName())
                .setTableType(VIRTUAL_VIEW.name())
                .setOwner(Optional.of("owner"))
                .setDataColumns(ImmutableList.of())
                .setPartitionColumns(ImmutableList.of())
                .setParameters(ImmutableMap.of(TABLE_COMMENT, comment))
                .withStorage(storage -> storage.setStorageFormat(VIEW_STORAGE_FORMAT))
                .build();
    }

    private static final class CountingHiveMetastore
            implements HiveMetastore
    {
        private final List<TableInfo> tableInfos;
        private final Map<SchemaTableName, Table> tables;
        private final Set<SchemaTableName> failingTables;
        private final AtomicInteger getTableCalls = new AtomicInteger();

        private CountingHiveMetastore(Map<SchemaTableName, Table> tables)
        {
            this(tables.keySet().stream()
                            .map(name -> new TableInfo(name, ExtendedRelationType.TABLE))
                            .collect(toImmutableList()),
                    tables,
                    ImmutableSet.of());
        }

        private CountingHiveMetastore(
                List<TableInfo> tableInfos,
                Map<SchemaTableName, Table> tables,
                Set<SchemaTableName> failingTables)
        {
            this.tableInfos = ImmutableList.copyOf(tableInfos);
            this.tables = ImmutableMap.copyOf(tables);
            this.failingTables = ImmutableSet.copyOf(failingTables);
        }

        int getTableCallCount()
        {
            return getTableCalls.get();
        }

        void resetTableCallCount()
        {
            getTableCalls.set(0);
        }

        @Override
        public List<String> getAllDatabases()
        {
            return ImmutableList.of(SCHEMA);
        }

        @Override
        public List<TableInfo> getTables(String databaseName)
        {
            if (!SCHEMA.equals(databaseName)) {
                return ImmutableList.of();
            }
            return tableInfos;
        }

        @Override
        public Optional<Table> getTable(String databaseName, String tableName)
        {
            getTableCalls.incrementAndGet();
            SchemaTableName name = new SchemaTableName(databaseName, tableName);
            if (failingTables.contains(name)) {
                throw new RuntimeException("Corrupted metastore entry: " + name);
            }
            return Optional.ofNullable(tables.get(name));
        }

        @Override
        public Optional<Database> getDatabase(String databaseName)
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
        public void updatePartitionStatistics(Table table, StatisticsUpdateMode mode, Map<String, PartitionStatistics> partitionUpdates)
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
        public Optional<List<String>> getPartitionNamesByFilter(String databaseName, String tableName, List<String> columnNames, TupleDomain<String> partitionKeysFilter)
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
        public void grantTablePrivileges(String databaseName, String tableName, String tableOwner, HivePrincipal grantee, HivePrincipal grantor, Set<HivePrivilegeInfo.HivePrivilege> privileges, boolean grantOption)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void revokeTablePrivileges(String databaseName, String tableName, String tableOwner, HivePrincipal grantee, HivePrincipal grantor, Set<HivePrivilegeInfo.HivePrivilege> privileges, boolean grantOption)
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
