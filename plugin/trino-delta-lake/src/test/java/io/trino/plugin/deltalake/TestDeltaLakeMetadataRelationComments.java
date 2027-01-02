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
package io.trino.plugin.deltalake;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.inject.Injector;
import io.airlift.bootstrap.Bootstrap;
import io.airlift.bootstrap.LifeCycleManager;
import io.airlift.json.JsonModule;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystemFactory;
import io.trino.filesystem.cache.NoopSplitAffinityProvider;
import io.trino.filesystem.cache.SplitAffinityProvider;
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
import io.trino.plugin.base.ConnectorContextModule;
import io.trino.plugin.deltalake.metastore.TestingDeltaLakeMetastoreModule;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.ConnectorTableMetadata;
import io.trino.spi.connector.ConnectorViewDefinition;
import io.trino.spi.connector.ConnectorViewDefinition.ViewColumn;
import io.trino.spi.connector.RelationCommentMetadata;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.connector.TableNotFoundException;
import io.trino.spi.connector.ViewNotFoundException;
import io.trino.spi.function.LanguageFunction;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.security.RoleGrant;
import io.trino.testing.TestingConnectorContext;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.function.Supplier;

import static io.trino.metastore.HiveType.HIVE_STRING;
import static io.trino.metastore.PrincipalPrivileges.NO_PRIVILEGES;
import static io.trino.metastore.StorageFormat.VIEW_STORAGE_FORMAT;
import static io.trino.metastore.Table.TABLE_COMMENT;
import static io.trino.metastore.TableInfo.PRESTO_VIEW_COMMENT;
import static io.trino.plugin.deltalake.DeltaLakeTableProperties.COLUMN_MAPPING_MODE_PROPERTY;
import static io.trino.plugin.deltalake.DeltaTestingConnectorSession.SESSION;
import static io.trino.plugin.hive.TableType.VIRTUAL_VIEW;
import static io.trino.plugin.hive.metastore.file.TestingFileHiveMetastore.createTestingFileHiveMetastore;
import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static io.trino.spi.StandardErrorCode.TABLE_NOT_FOUND;
import static io.trino.spi.connector.SaveMode.FAIL;
import static io.trino.spi.security.PrincipalType.USER;
import static io.trino.spi.type.BigintType.BIGINT;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestDeltaLakeMetadataRelationComments
{
    private static final String SCHEMA_NAME = "test_schema";

    @Test
    void testFilterSelectingSingleView()
    {
        try (TestFixture fixture = createFixture()) {
            populateSchemaWithTablesAndViews(fixture, 10, 10);

            SchemaTableName selectedView = new SchemaTableName(SCHEMA_NAME, "view_3");
            AtomicInteger filterInvocations = new AtomicInteger();
            List<Set<SchemaTableName>> filterInputs = new ArrayList<>();

            fixture.metastore.resetCounters();
            DeltaLakeMetadata metadata = fixture.metadataFactory.create(SESSION.getIdentity());
            List<RelationCommentMetadata> comments = ImmutableList.copyOf(metadata.streamRelationComments(
                    SESSION,
                    Optional.of(SCHEMA_NAME),
                    relations -> {
                        filterInvocations.incrementAndGet();
                        filterInputs.add(ImmutableSet.copyOf(relations));
                        return relations.contains(selectedView) ? ImmutableSet.of(selectedView) : ImmutableSet.of();
                    }));
            metadata.cleanupQuery(SESSION);

            assertThat(comments).containsExactly(RelationCommentMetadata.forRelation(selectedView, Optional.of("view comment 3")));
            assertThat(filterInvocations.get()).isEqualTo(1);
            assertThat(filterInputs).hasSize(1);
            assertThat(filterInputs.getFirst()).hasSize(20);
            assertThat(fixture.metastore.getTablesCalls()).containsExactly(SCHEMA_NAME);
            assertThat(fixture.metastore.getTableCalls()).containsExactly(selectedView);
        }
    }

    @Test
    void testEmptyRelationFilterAvoidsAllGetTableRpcs()
    {
        try (TestFixture fixture = createFixture()) {
            populateSchemaWithTablesAndViews(fixture, 10, 10);

            AtomicInteger filterInvocations = new AtomicInteger();

            fixture.metastore.resetCounters();
            DeltaLakeMetadata metadata = fixture.metadataFactory.create(SESSION.getIdentity());
            List<RelationCommentMetadata> comments = ImmutableList.copyOf(metadata.streamRelationComments(
                    SESSION,
                    Optional.of(SCHEMA_NAME),
                    _ -> {
                        filterInvocations.incrementAndGet();
                        return ImmutableSet.of();
                    }));
            metadata.cleanupQuery(SESSION);

            assertThat(comments).isEmpty();
            assertThat(filterInvocations.get()).isEqualTo(1);
            assertThat(fixture.metastore.getTablesCalls()).containsExactly(SCHEMA_NAME);
            assertThat(fixture.metastore.getTableCalls()).isEmpty();
        }
    }

    @Test
    void testConcurrentlyDroppedViewsAreOmitted()
    {
        try (TestFixture fixture = createFixture()) {
            SchemaTableName intactView = new SchemaTableName(SCHEMA_NAME, "intact_view");
            SchemaTableName droppedTableNotFound = new SchemaTableName(SCHEMA_NAME, "dropped_table_not_found");
            SchemaTableName droppedViewNotFound = new SchemaTableName(SCHEMA_NAME, "dropped_view_not_found");
            SchemaTableName droppedTrinoTableNotFound = new SchemaTableName(SCHEMA_NAME, "dropped_trino_table_not_found");
            SchemaTableName droppedEmpty = new SchemaTableName(SCHEMA_NAME, "dropped_empty");
            SchemaTableName intactTable = new SchemaTableName(SCHEMA_NAME, "intact_table");

            createView(fixture, intactView, Optional.of("intact view comment"));
            createView(fixture, droppedTableNotFound, Optional.of("dropped 1"));
            createView(fixture, droppedViewNotFound, Optional.of("dropped 2"));
            createView(fixture, droppedTrinoTableNotFound, Optional.of("dropped 3"));
            createView(fixture, droppedEmpty, Optional.of("dropped 4"));
            createDeltaTable(fixture, intactTable, Optional.of("intact table comment"));

            fixture.metastore.setGetTableOverride(droppedTableNotFound, () -> {
                throw new TableNotFoundException(droppedTableNotFound);
            });
            fixture.metastore.setGetTableOverride(droppedViewNotFound, () -> {
                throw new ViewNotFoundException(droppedViewNotFound);
            });
            fixture.metastore.setGetTableOverride(droppedTrinoTableNotFound, () -> {
                throw new TrinoException(TABLE_NOT_FOUND, "Table dropped concurrently");
            });
            fixture.metastore.setGetTableOverride(droppedEmpty, Optional::empty);

            fixture.metastore.resetCounters();
            DeltaLakeMetadata metadata = fixture.metadataFactory.create(SESSION.getIdentity());
            List<RelationCommentMetadata> comments = ImmutableList.copyOf(metadata.streamRelationComments(
                    SESSION,
                    Optional.of(SCHEMA_NAME),
                    relations -> relations));
            metadata.cleanupQuery(SESSION);

            assertThat(comments).containsExactlyInAnyOrder(
                    RelationCommentMetadata.forRelation(intactView, Optional.of("intact view comment")),
                    RelationCommentMetadata.forRelation(intactTable, Optional.of("intact table comment")));
            assertThat(fixture.metastore.getTablesCalls()).containsExactly(SCHEMA_NAME);
        }
    }

    @Test
    void testNonTableNotFoundExceptionOnViewIsRethrown()
    {
        try (TestFixture fixture = createFixture()) {
            SchemaTableName failingView = new SchemaTableName(SCHEMA_NAME, "failing_view");
            createView(fixture, failingView, Optional.of("view comment"));

            fixture.metastore.setGetTableOverride(failingView, () -> {
                throw new TrinoException(GENERIC_INTERNAL_ERROR, "Unexpected metastore error");
            });

            DeltaLakeMetadata metadata = fixture.metadataFactory.create(SESSION.getIdentity());
            assertThatThrownBy(() -> ImmutableList.copyOf(metadata.streamRelationComments(
                    SESSION,
                    Optional.of(SCHEMA_NAME),
                    relations -> relations)))
                    .isInstanceOf(TrinoException.class)
                    .hasMessage("Unexpected metastore error");
            metadata.cleanupQuery(SESSION);
        }
    }

    @Test
    void testNonTrinoVirtualViewFallbackAndDeltaTableComments()
    {
        try (TestFixture fixture = createFixture()) {
            SchemaTableName deltaWithComment = new SchemaTableName(SCHEMA_NAME, "delta_with_comment");
            SchemaTableName deltaWithoutComment = new SchemaTableName(SCHEMA_NAME, "delta_without_comment");
            SchemaTableName trinoViewWithComment = new SchemaTableName(SCHEMA_NAME, "trino_view_with_comment");
            SchemaTableName trinoViewWithoutComment = new SchemaTableName(SCHEMA_NAME, "trino_view_without_comment");
            SchemaTableName nonTrinoVirtualView = new SchemaTableName(SCHEMA_NAME, "non_trino_virtual_view");

            createDeltaTable(fixture, deltaWithComment, Optional.of("delta table comment"));
            createDeltaTable(fixture, deltaWithoutComment, Optional.empty());
            createView(fixture, trinoViewWithComment, Optional.of("trino view comment"));
            createView(fixture, trinoViewWithoutComment, Optional.empty());

            // VIRTUAL_VIEW with "Presto View" comment (classified as TRINO_VIEW by getTables)
            // but missing PRESTO_VIEW_FLAG so TrinoViewHiveMetastore.getView returns Optional.empty()
            Table.Builder fakeView = Table.builder()
                    .setDatabaseName(SCHEMA_NAME)
                    .setTableName(nonTrinoVirtualView.getTableName())
                    .setOwner(Optional.of("test"))
                    .setTableType(VIRTUAL_VIEW.name())
                    .setDataColumns(ImmutableList.of(new Column("col", HIVE_STRING, Optional.empty(), ImmutableMap.of())))
                    .setPartitionColumns(ImmutableList.of())
                    .setParameters(ImmutableMap.of(TABLE_COMMENT, PRESTO_VIEW_COMMENT))
                    .setViewOriginalText(Optional.of("SELECT 1"))
                    .setViewExpandedText(Optional.of("SELECT 1"));
            fakeView.getStorageBuilder()
                    .setStorageFormat(VIEW_STORAGE_FORMAT)
                    .setLocation("");
            fixture.metastore.createTable(fakeView.build(), NO_PRIVILEGES);

            fixture.metastore.resetCounters();
            DeltaLakeMetadata metadata = fixture.metadataFactory.create(SESSION.getIdentity());
            List<RelationCommentMetadata> comments = ImmutableList.copyOf(metadata.streamRelationComments(
                    SESSION,
                    Optional.of(SCHEMA_NAME),
                    relations -> relations));
            metadata.cleanupQuery(SESSION);

            assertThat(comments).containsExactlyInAnyOrder(
                    RelationCommentMetadata.forRelation(deltaWithComment, Optional.of("delta table comment")),
                    RelationCommentMetadata.forRelation(deltaWithoutComment, Optional.empty()),
                    RelationCommentMetadata.forRelation(trinoViewWithComment, Optional.of("trino view comment")),
                    RelationCommentMetadata.forRelation(trinoViewWithoutComment, Optional.empty()),
                    RelationCommentMetadata.forRelation(nonTrinoVirtualView, Optional.empty()));
            assertThat(fixture.metastore.getTablesCalls()).containsExactly(SCHEMA_NAME);
            // Fallback for nonTrinoVirtualView reuses the per-transaction metastore cache (1 getTable RPC, not 2)
            assertThat(fixture.metastore.getTableCalls()).containsExactlyInAnyOrder(
                    deltaWithComment,
                    deltaWithoutComment,
                    trinoViewWithComment,
                    trinoViewWithoutComment,
                    nonTrinoVirtualView);
        }
    }

    @Test
    void testDuplicateMetastoreEntriesDoNotThrow()
    {
        try (TestFixture fixture = createFixture()) {
            SchemaTableName viewName = new SchemaTableName(SCHEMA_NAME, "dup_view");
            createView(fixture, viewName, Optional.of("dup view comment"));

            fixture.metastore.setGetTablesTransform(tables -> ImmutableList.<TableInfo>builder()
                    .add(new TableInfo(viewName, TableInfo.ExtendedRelationType.TABLE))
                    .addAll(tables)
                    .build());

            fixture.metastore.resetCounters();
            DeltaLakeMetadata metadata = fixture.metadataFactory.create(SESSION.getIdentity());
            List<RelationCommentMetadata> comments = ImmutableList.copyOf(metadata.streamRelationComments(
                    SESSION,
                    Optional.of(SCHEMA_NAME),
                    relations -> relations));
            metadata.cleanupQuery(SESSION);

            // Second entry (TRINO_VIEW) wins via (_, second) -> second
            assertThat(comments).containsExactly(RelationCommentMetadata.forRelation(viewName, Optional.of("dup view comment")));
        }
    }

    private static void populateSchemaWithTablesAndViews(TestFixture fixture, int tableCount, int viewCount)
    {
        for (int i = 0; i < tableCount; i++) {
            createDeltaTable(fixture, new SchemaTableName(SCHEMA_NAME, "table_" + i), Optional.of("table comment " + i));
        }
        for (int i = 0; i < viewCount; i++) {
            createView(fixture, new SchemaTableName(SCHEMA_NAME, "view_" + i), Optional.of("view comment " + i));
        }
    }

    private static void createDeltaTable(TestFixture fixture, SchemaTableName tableName, Optional<String> comment)
    {
        DeltaLakeMetadata metadata = fixture.metadataFactory.create(SESSION.getIdentity());
        metadata.createTable(
                SESSION,
                new ConnectorTableMetadata(
                        tableName,
                        ImmutableList.of(new ColumnMetadata("col", BIGINT)),
                        ImmutableMap.of(COLUMN_MAPPING_MODE_PROPERTY, "none"),
                        comment),
                FAIL);
        metadata.cleanupQuery(SESSION);
    }

    private static void createView(TestFixture fixture, SchemaTableName viewName, Optional<String> comment)
    {
        DeltaLakeMetadata metadata = fixture.metadataFactory.create(SESSION.getIdentity());
        metadata.createView(
                SESSION,
                viewName,
                new ConnectorViewDefinition(
                        "SELECT 1",
                        Optional.empty(),
                        Optional.empty(),
                        ImmutableList.of(new ViewColumn("col", BIGINT.getTypeId(), Optional.empty())),
                        comment,
                        Optional.of("test"),
                        false,
                        ImmutableList.of()),
                ImmutableMap.of(),
                false);
        metadata.cleanupQuery(SESSION);
    }

    private static TestFixture createFixture()
    {
        MemoryFileSystemFactory fileSystemFactory = new MemoryFileSystemFactory();
        HiveMetastore backingMetastore = createTestingFileHiveMetastore(fileSystemFactory, Location.of("memory:///metastore"));
        CountingHiveMetastore countingMetastore = new CountingHiveMetastore(backingMetastore);

        TestingConnectorContext context = new TestingConnectorContext();
        Bootstrap app = new Bootstrap(
                new JsonModule(),
                new ConnectorContextModule("test", context),
                new DeltaLakeSecurityModule(),
                new TestingDeltaLakeMetastoreModule(countingMetastore),
                new DeltaLakeModule(),
                new TestingDeltaLakeExtensionsModule(),
                binder -> {
                    binder.bind(TrinoFileSystemFactory.class).toInstance(fileSystemFactory);
                    binder.bind(SplitAffinityProvider.class).toInstance(new NoopSplitAffinityProvider());
                });

        Injector injector = app
                .doNotInitializeLogging()
                .initialize();

        countingMetastore.createDatabase(Database.builder()
                .setDatabaseName(SCHEMA_NAME)
                .setOwnerName(Optional.of("test"))
                .setOwnerType(Optional.of(USER))
                .setLocation(Optional.empty())
                .build());

        return new TestFixture(
                injector.getInstance(DeltaLakeMetadataFactory.class),
                countingMetastore,
                injector.getInstance(LifeCycleManager.class));
    }

    private record TestFixture(
            DeltaLakeMetadataFactory metadataFactory,
            CountingHiveMetastore metastore,
            LifeCycleManager lifeCycleManager)
            implements AutoCloseable
    {
        @Override
        public void close()
        {
            lifeCycleManager.stop();
        }
    }

    private static final class CountingHiveMetastore
            implements HiveMetastore
    {
        private final HiveMetastore delegate;
        private final List<String> getTablesCalls = Collections.synchronizedList(new ArrayList<>());
        private final List<SchemaTableName> getTableCalls = Collections.synchronizedList(new ArrayList<>());
        private final Map<SchemaTableName, Supplier<Optional<Table>>> getTableOverrides = new ConcurrentHashMap<>();
        private volatile Function<List<TableInfo>, List<TableInfo>> getTablesTransform = Function.identity();

        private CountingHiveMetastore(HiveMetastore delegate)
        {
            this.delegate = requireNonNull(delegate, "delegate is null");
        }

        public void resetCounters()
        {
            getTablesCalls.clear();
            getTableCalls.clear();
        }

        public List<String> getTablesCalls()
        {
            return ImmutableList.copyOf(getTablesCalls);
        }

        public List<SchemaTableName> getTableCalls()
        {
            return ImmutableList.copyOf(getTableCalls);
        }

        public void setGetTableOverride(SchemaTableName tableName, Supplier<Optional<Table>> override)
        {
            getTableOverrides.put(tableName, override);
        }

        public void setGetTablesTransform(Function<List<TableInfo>, List<TableInfo>> transform)
        {
            this.getTablesTransform = requireNonNull(transform, "transform is null");
        }

        @Override
        public Optional<Database> getDatabase(String databaseName)
        {
            return delegate.getDatabase(databaseName);
        }

        @Override
        public List<String> getAllDatabases()
        {
            return delegate.getAllDatabases();
        }

        @Override
        public Optional<Table> getTable(String databaseName, String tableName)
        {
            SchemaTableName schemaTableName = new SchemaTableName(databaseName, tableName);
            getTableCalls.add(schemaTableName);
            Supplier<Optional<Table>> override = getTableOverrides.get(schemaTableName);
            if (override != null) {
                return override.get();
            }
            return delegate.getTable(databaseName, tableName);
        }

        @Override
        public Map<String, HiveColumnStatistics> getTableColumnStatistics(String databaseName, String tableName, Set<String> columnNames)
        {
            return delegate.getTableColumnStatistics(databaseName, tableName, columnNames);
        }

        @Override
        public Map<String, Map<String, HiveColumnStatistics>> getPartitionColumnStatistics(String databaseName, String tableName, Set<String> partitionNames, Set<String> columnNames)
        {
            return delegate.getPartitionColumnStatistics(databaseName, tableName, partitionNames, columnNames);
        }

        @Override
        public void updateTableStatistics(String databaseName, String tableName, OptionalLong acidWriteId, StatisticsUpdateMode mode, PartitionStatistics statisticsUpdate)
        {
            delegate.updateTableStatistics(databaseName, tableName, acidWriteId, mode, statisticsUpdate);
        }

        @Override
        public void updatePartitionStatistics(Table table, StatisticsUpdateMode mode, Map<String, PartitionStatistics> partitionUpdates)
        {
            delegate.updatePartitionStatistics(table, mode, partitionUpdates);
        }

        @Override
        public List<TableInfo> getTables(String databaseName)
        {
            getTablesCalls.add(databaseName);
            return getTablesTransform.apply(delegate.getTables(databaseName));
        }

        @Override
        public List<String> getTableNamesWithParameters(String databaseName, String parameterKey, Set<String> parameterValues)
        {
            return delegate.getTableNamesWithParameters(databaseName, parameterKey, parameterValues);
        }

        @Override
        public void createDatabase(Database database)
        {
            delegate.createDatabase(database);
        }

        @Override
        public void dropDatabase(String databaseName, boolean deleteData)
        {
            delegate.dropDatabase(databaseName, deleteData);
        }

        @Override
        public void renameDatabase(String databaseName, String newDatabaseName)
        {
            delegate.renameDatabase(databaseName, newDatabaseName);
        }

        @Override
        public void setDatabaseOwner(String databaseName, HivePrincipal principal)
        {
            delegate.setDatabaseOwner(databaseName, principal);
        }

        @Override
        public void createTable(Table table, PrincipalPrivileges principalPrivileges)
        {
            delegate.createTable(table, principalPrivileges);
        }

        @Override
        public void dropTable(String databaseName, String tableName, boolean deleteData)
        {
            delegate.dropTable(databaseName, tableName, deleteData);
        }

        @Override
        public void replaceTable(String databaseName, String tableName, Table newTable, PrincipalPrivileges principalPrivileges, Map<String, String> environmentContext)
        {
            delegate.replaceTable(databaseName, tableName, newTable, principalPrivileges, environmentContext);
        }

        @Override
        public void renameTable(String databaseName, String tableName, String newDatabaseName, String newTableName)
        {
            delegate.renameTable(databaseName, tableName, newDatabaseName, newTableName);
        }

        @Override
        public void commentTable(String databaseName, String tableName, Optional<String> comment)
        {
            delegate.commentTable(databaseName, tableName, comment);
        }

        @Override
        public void setTableOwner(String databaseName, String tableName, HivePrincipal principal)
        {
            delegate.setTableOwner(databaseName, tableName, principal);
        }

        @Override
        public void commentColumn(String databaseName, String tableName, String columnName, Optional<String> comment)
        {
            delegate.commentColumn(databaseName, tableName, columnName, comment);
        }

        @Override
        public void addColumn(String databaseName, String tableName, String columnName, HiveType columnType, String columnComment)
        {
            delegate.addColumn(databaseName, tableName, columnName, columnType, columnComment);
        }

        @Override
        public void renameColumn(String databaseName, String tableName, String oldColumnName, String newColumnName)
        {
            delegate.renameColumn(databaseName, tableName, oldColumnName, newColumnName);
        }

        @Override
        public void dropColumn(String databaseName, String tableName, String columnName)
        {
            delegate.dropColumn(databaseName, tableName, columnName);
        }

        @Override
        public Optional<Partition> getPartition(Table table, List<String> partitionValues)
        {
            return delegate.getPartition(table, partitionValues);
        }

        @Override
        public Optional<List<String>> getPartitionNamesByFilter(String databaseName, String tableName, List<String> columnNames, TupleDomain<String> partitionKeysFilter)
        {
            return delegate.getPartitionNamesByFilter(databaseName, tableName, columnNames, partitionKeysFilter);
        }

        @Override
        public Map<String, Optional<Partition>> getPartitionsByNames(Table table, List<String> partitionNames)
        {
            return delegate.getPartitionsByNames(table, partitionNames);
        }

        @Override
        public void addPartitions(String databaseName, String tableName, List<PartitionWithStatistics> partitions)
        {
            delegate.addPartitions(databaseName, tableName, partitions);
        }

        @Override
        public void dropPartition(String databaseName, String tableName, List<String> parts, boolean deleteData)
        {
            delegate.dropPartition(databaseName, tableName, parts, deleteData);
        }

        @Override
        public void alterPartition(String databaseName, String tableName, PartitionWithStatistics partition)
        {
            delegate.alterPartition(databaseName, tableName, partition);
        }

        @Override
        public void createRole(String role, String grantor)
        {
            delegate.createRole(role, grantor);
        }

        @Override
        public void dropRole(String role)
        {
            delegate.dropRole(role);
        }

        @Override
        public Set<String> listRoles()
        {
            return delegate.listRoles();
        }

        @Override
        public void grantRoles(Set<String> roles, Set<HivePrincipal> grantees, boolean adminOption, HivePrincipal grantor)
        {
            delegate.grantRoles(roles, grantees, adminOption, grantor);
        }

        @Override
        public void revokeRoles(Set<String> roles, Set<HivePrincipal> grantees, boolean adminOption, HivePrincipal grantor)
        {
            delegate.revokeRoles(roles, grantees, adminOption, grantor);
        }

        @Override
        public Set<RoleGrant> listRoleGrants(HivePrincipal principal)
        {
            return delegate.listRoleGrants(principal);
        }

        @Override
        public void grantTablePrivileges(String databaseName, String tableName, String tableOwner, HivePrincipal grantee, HivePrincipal grantor, Set<HivePrivilege> privileges, boolean grantOption)
        {
            delegate.grantTablePrivileges(databaseName, tableName, tableOwner, grantee, grantor, privileges, grantOption);
        }

        @Override
        public void revokeTablePrivileges(String databaseName, String tableName, String tableOwner, HivePrincipal grantee, HivePrincipal grantor, Set<HivePrivilege> privileges, boolean grantOption)
        {
            delegate.revokeTablePrivileges(databaseName, tableName, tableOwner, grantee, grantor, privileges, grantOption);
        }

        @Override
        public Set<HivePrivilegeInfo> listTablePrivileges(String databaseName, String tableName, Optional<String> tableOwner, Optional<HivePrincipal> principal)
        {
            return delegate.listTablePrivileges(databaseName, tableName, tableOwner, principal);
        }

        @Override
        public boolean functionExists(String databaseName, String functionName, String signatureToken)
        {
            return delegate.functionExists(databaseName, functionName, signatureToken);
        }

        @Override
        public Collection<LanguageFunction> getAllFunctions(String databaseName)
        {
            return delegate.getAllFunctions(databaseName);
        }

        @Override
        public Collection<LanguageFunction> getFunctions(String databaseName, String functionName)
        {
            return delegate.getFunctions(databaseName, functionName);
        }

        @Override
        public void createFunction(String databaseName, String functionName, LanguageFunction function)
        {
            delegate.createFunction(databaseName, functionName, function);
        }

        @Override
        public void replaceFunction(String databaseName, String functionName, LanguageFunction function)
        {
            delegate.replaceFunction(databaseName, functionName, function);
        }

        @Override
        public void dropFunction(String databaseName, String functionName, String signatureToken)
        {
            delegate.dropFunction(databaseName, functionName, signatureToken);
        }
    }
}
