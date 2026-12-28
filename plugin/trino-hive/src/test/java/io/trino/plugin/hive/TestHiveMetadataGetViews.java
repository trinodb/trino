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
package io.trino.plugin.hive;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.filesystem.TrinoFileSystemFactory;
import io.trino.filesystem.memory.MemoryFileSystemFactory;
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
import io.trino.plugin.hive.fs.DirectoryLister;
import io.trino.plugin.hive.metastore.SemiTransactionalHiveMetastore;
import io.trino.plugin.hive.metastore.glue.GlueCache;
import io.trino.plugin.hive.metastore.glue.GlueHiveMetastore;
import io.trino.plugin.hive.metastore.glue.GlueHiveMetastore.TableKind;
import io.trino.plugin.hive.metastore.glue.GlueHiveMetastoreConfig;
import io.trino.plugin.hive.metastore.glue.GlueMetastoreStats;
import io.trino.plugin.hive.security.AccessControlMetadata;
import io.trino.plugin.hive.statistics.MetastoreHiveStatisticsProvider;
import io.trino.spi.catalog.CatalogName;
import io.trino.spi.connector.ConnectorViewDefinition;
import io.trino.spi.connector.ConnectorViewDefinition.ViewColumn;
import io.trino.spi.connector.MetadataProvider;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.function.LanguageFunction;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.security.RoleGrant;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.services.glue.GlueClient;
import software.amazon.awssdk.services.glue.model.GetTableRequest;
import software.amazon.awssdk.services.glue.model.GetTableResponse;
import software.amazon.awssdk.services.glue.model.GetTablesRequest;
import software.amazon.awssdk.services.glue.model.GetTablesResponse;

import java.util.ArrayList;
import java.util.Collection;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.json.JsonCodec.jsonCodec;
import static io.trino.metastore.StorageFormat.VIEW_STORAGE_FORMAT;
import static io.trino.metastore.Table.TABLE_COMMENT;
import static io.trino.metastore.TableInfo.ExtendedRelationType.OTHER_VIEW;
import static io.trino.metastore.TableInfo.ExtendedRelationType.TRINO_VIEW;
import static io.trino.metastore.TableInfo.PRESTO_VIEW_COMMENT;
import static io.trino.plugin.hive.HiveMetadata.PRESTO_VIEW_EXPANDED_TEXT_MARKER;
import static io.trino.plugin.hive.HiveTestUtils.SESSION;
import static io.trino.plugin.hive.TableType.MANAGED_TABLE;
import static io.trino.plugin.hive.TableType.VIRTUAL_VIEW;
import static io.trino.plugin.hive.ViewReaderUtil.PRESTO_VIEW_FLAG;
import static io.trino.plugin.hive.ViewReaderUtil.encodeViewData;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.testing.assertions.Assert.assertEqualsIgnoreOrder;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static org.assertj.core.api.Assertions.assertThat;

final class TestHiveMetadataGetViews
{
    private static final String SCHEMA_NAME = "test_schema";

    @Test
    void testSkipsOtherViewsWhenTranslateHiveViewsDisabled()
    {
        Map<SchemaTableName, Table> tables = new LinkedHashMap<>();
        SchemaTableName trinoView1 = new SchemaTableName(SCHEMA_NAME, "trino_view_1");
        SchemaTableName trinoView2 = new SchemaTableName(SCHEMA_NAME, "trino_view_2");
        tables.put(trinoView1, createTrinoView(SCHEMA_NAME, "trino_view_1", PRESTO_VIEW_COMMENT));
        tables.put(trinoView2, createTrinoView(SCHEMA_NAME, "trino_view_2", PRESTO_VIEW_COMMENT));

        List<SchemaTableName> expectedAllViews = new ArrayList<>();
        expectedAllViews.add(trinoView1);
        expectedAllViews.add(trinoView2);

        for (int i = 0; i < 20; i++) {
            SchemaTableName hiveViewName = new SchemaTableName(SCHEMA_NAME, "hive_view_" + i);
            tables.put(hiveViewName, createHiveView(SCHEMA_NAME, hiveViewName.getTableName(), Optional.empty()));
            expectedAllViews.add(hiveViewName);
        }
        tables.put(new SchemaTableName(SCHEMA_NAME, "regular_table"), createRegularTable(SCHEMA_NAME, "regular_table"));

        CountingHiveMetastore metastore = new CountingHiveMetastore(new InMemoryViewMetastore(tables));
        HiveMetadata metadata = createHiveMetadata(metastore, false);

        Map<SchemaTableName, ConnectorViewDefinition> views = metadata.getViews(SESSION, Optional.of(SCHEMA_NAME));
        assertThat(views.keySet()).containsExactlyInAnyOrder(trinoView1, trinoView2);
        assertThat(metastore.getTableCallCount()).isEqualTo(2);
        assertThat(metastore.getFetchedTables()).containsExactlyInAnyOrder(trinoView1, trinoView2);

        // listViews must remain unchanged and still return both TRINO_VIEW and OTHER_VIEW
        assertEqualsIgnoreOrder(metadata.listViews(SESSION, Optional.of(SCHEMA_NAME)), expectedAllViews);
    }

    @Test
    void testReturnsCaseVariantCommentTrinoViewWhenTranslateHiveViewsDisabled()
    {
        Map<SchemaTableName, Table> tables = new LinkedHashMap<>();
        SchemaTableName lowerCaseCommentView = new SchemaTableName(SCHEMA_NAME, "trino_view_lower");
        SchemaTableName upperCaseCommentView = new SchemaTableName(SCHEMA_NAME, "trino_view_upper");
        SchemaTableName hiveView = new SchemaTableName(SCHEMA_NAME, "hive_view");

        tables.put(lowerCaseCommentView, createTrinoView(SCHEMA_NAME, "trino_view_lower", "presto view"));
        tables.put(upperCaseCommentView, createTrinoView(SCHEMA_NAME, "trino_view_upper", "PRESTO VIEW"));
        tables.put(hiveView, createHiveView(SCHEMA_NAME, "hive_view", Optional.of("Hive view")));

        CountingHiveMetastore metastore = new CountingHiveMetastore(new InMemoryViewMetastore(tables));
        HiveMetadata metadata = createHiveMetadata(metastore, false);

        Map<SchemaTableName, ConnectorViewDefinition> views = metadata.getViews(SESSION, Optional.of(SCHEMA_NAME));
        assertThat(views.keySet()).containsExactlyInAnyOrder(lowerCaseCommentView, upperCaseCommentView);
        assertThat(metastore.getTableCallCount()).isEqualTo(2);
        assertThat(metastore.getFetchedTables()).containsExactlyInAnyOrder(lowerCaseCommentView, upperCaseCommentView);
    }

    @Test
    void testOmitsNonTrinoHiveViewWithPrestoViewComment()
    {
        Map<SchemaTableName, Table> tables = new LinkedHashMap<>();
        SchemaTableName trinoView = new SchemaTableName(SCHEMA_NAME, "trino_view");
        SchemaTableName spoofingHiveView = new SchemaTableName(SCHEMA_NAME, "hive_view_with_presto_comment");

        tables.put(trinoView, createTrinoView(SCHEMA_NAME, "trino_view", PRESTO_VIEW_COMMENT));
        // A Hive view whose comment happens to be "Presto View" but lacks presto_view = "true"
        tables.put(spoofingHiveView, createHiveView(SCHEMA_NAME, "hive_view_with_presto_comment", Optional.of(PRESTO_VIEW_COMMENT)));

        CountingHiveMetastore metastore = new CountingHiveMetastore(new InMemoryViewMetastore(tables));
        HiveMetadata metadata = createHiveMetadata(metastore, false);

        Map<SchemaTableName, ConnectorViewDefinition> views = metadata.getViews(SESSION, Optional.of(SCHEMA_NAME));
        assertThat(views.keySet()).containsExactly(trinoView);
        assertThat(metastore.getTableCallCount()).isEqualTo(2);
        assertThat(metastore.getFetchedTables()).containsExactlyInAnyOrder(trinoView, spoofingHiveView);
    }

    @Test
    void testFetchesOtherViewsWhenTranslateHiveViewsEnabled()
    {
        Map<SchemaTableName, Table> tables = new LinkedHashMap<>();
        SchemaTableName trinoView = new SchemaTableName(SCHEMA_NAME, "trino_view");
        SchemaTableName hiveView1 = new SchemaTableName(SCHEMA_NAME, "hive_view_1");
        SchemaTableName hiveView2 = new SchemaTableName(SCHEMA_NAME, "hive_view_2");

        tables.put(trinoView, createTrinoView(SCHEMA_NAME, "trino_view", PRESTO_VIEW_COMMENT));
        tables.put(hiveView1, createHiveView(SCHEMA_NAME, "hive_view_1", Optional.empty()));
        tables.put(hiveView2, createHiveView(SCHEMA_NAME, "hive_view_2", Optional.of("Hive view")));

        CountingHiveMetastore metastore = new CountingHiveMetastore(new InMemoryViewMetastore(tables));
        HiveMetadata metadata = createHiveMetadata(metastore, true);

        Map<SchemaTableName, ConnectorViewDefinition> views = metadata.getViews(SESSION, Optional.of(SCHEMA_NAME));
        assertThat(views.keySet()).containsExactlyInAnyOrder(trinoView, hiveView1, hiveView2);
        // Coral view translation also reloads each Hive view via getTable when no per-transaction cache is present
        assertThat(ImmutableSet.copyOf(metastore.getFetchedTables())).containsExactlyInAnyOrder(trinoView, hiveView1, hiveView2);
        assertThat(metastore.getTableCallCount()).isGreaterThanOrEqualTo(3);
    }

    @Test
    void testGlueDescriptionClassifiesTrinoView()
    {
        String encodedView = encodeViewData(new ConnectorViewDefinition(
                "SELECT 1",
                Optional.of("hive"),
                Optional.of(SCHEMA_NAME),
                ImmutableList.of(ViewColumn.fromType("col", INTEGER, Optional.empty())),
                Optional.empty(),
                Optional.of("owner"),
                false,
                ImmutableList.of()));

        software.amazon.awssdk.services.glue.model.Table trinoViewByDescription = software.amazon.awssdk.services.glue.model.Table.builder()
                .databaseName(SCHEMA_NAME)
                .name("trino_view_by_description")
                .tableType(VIRTUAL_VIEW.name())
                .description(PRESTO_VIEW_COMMENT)
                .parameters(ImmutableMap.of(PRESTO_VIEW_FLAG, "true"))
                .viewOriginalText(encodedView)
                .viewExpandedText(PRESTO_VIEW_EXPANDED_TEXT_MARKER)
                .build();

        software.amazon.awssdk.services.glue.model.Table trinoViewByCaseVariantDescription = software.amazon.awssdk.services.glue.model.Table.builder()
                .databaseName(SCHEMA_NAME)
                .name("trino_view_by_lower_description")
                .tableType(VIRTUAL_VIEW.name())
                .description("presto view")
                .parameters(ImmutableMap.of(PRESTO_VIEW_FLAG, "true", TABLE_COMMENT, "overridden comment"))
                .viewOriginalText(encodedView)
                .viewExpandedText(PRESTO_VIEW_EXPANDED_TEXT_MARKER)
                .build();

        software.amazon.awssdk.services.glue.model.Table hiveViewOverridingParam = software.amazon.awssdk.services.glue.model.Table.builder()
                .databaseName(SCHEMA_NAME)
                .name("hive_view_overriding_param")
                .tableType(VIRTUAL_VIEW.name())
                .description("Hive view")
                .parameters(ImmutableMap.of(TABLE_COMMENT, PRESTO_VIEW_COMMENT))
                .viewOriginalText("SELECT 1")
                .viewExpandedText("SELECT 1")
                .build();

        software.amazon.awssdk.services.glue.model.Table trinoViewByParameter = software.amazon.awssdk.services.glue.model.Table.builder()
                .databaseName(SCHEMA_NAME)
                .name("trino_view_by_parameter")
                .tableType(VIRTUAL_VIEW.name())
                .parameters(ImmutableMap.of(PRESTO_VIEW_FLAG, "true", TABLE_COMMENT, PRESTO_VIEW_COMMENT))
                .viewOriginalText(encodedView)
                .viewExpandedText(PRESTO_VIEW_EXPANDED_TEXT_MARKER)
                .build();

        FakeGlueClient glueClient = new FakeGlueClient(ImmutableList.of(
                trinoViewByDescription,
                trinoViewByCaseVariantDescription,
                hiveViewOverridingParam,
                trinoViewByParameter));

        GlueHiveMetastore glueMetastore = new GlueHiveMetastore(
                glueClient,
                GlueCache.NOOP,
                new GlueMetastoreStats(),
                new MemoryFileSystemFactory(),
                new GlueHiveMetastoreConfig(),
                new CatalogName("hive"),
                EnumSet.allOf(TableKind.class));
        try {
            assertThat(glueMetastore.getTables(SCHEMA_NAME)).containsExactlyInAnyOrder(
                    new TableInfo(new SchemaTableName(SCHEMA_NAME, "trino_view_by_description"), TRINO_VIEW),
                    new TableInfo(new SchemaTableName(SCHEMA_NAME, "trino_view_by_lower_description"), TRINO_VIEW),
                    new TableInfo(new SchemaTableName(SCHEMA_NAME, "hive_view_overriding_param"), OTHER_VIEW),
                    new TableInfo(new SchemaTableName(SCHEMA_NAME, "trino_view_by_parameter"), TRINO_VIEW));

            CountingHiveMetastore countingMetastore = new CountingHiveMetastore(glueMetastore);
            HiveMetadata metadata = createHiveMetadata(countingMetastore, false);
            Map<SchemaTableName, ConnectorViewDefinition> views = metadata.getViews(SESSION, Optional.of(SCHEMA_NAME));
            assertThat(views.keySet()).containsExactlyInAnyOrder(
                    new SchemaTableName(SCHEMA_NAME, "trino_view_by_description"),
                    new SchemaTableName(SCHEMA_NAME, "trino_view_by_lower_description"),
                    new SchemaTableName(SCHEMA_NAME, "trino_view_by_parameter"));
            assertThat(countingMetastore.getTableCallCount()).isEqualTo(3);
        }
        finally {
            glueMetastore.shutdown();
        }
    }

    private static HiveMetadata createHiveMetadata(HiveMetastore rawMetastore, boolean translateHiveViews)
    {
        TrinoFileSystemFactory fileSystemFactory = new MemoryFileSystemFactory();
        DirectoryLister directoryLister = (_, _, _) -> {
            throw new UnsupportedOperationException();
        };
        SemiTransactionalHiveMetastore metastore = new SemiTransactionalHiveMetastore(
                TESTING_TYPE_MANAGER,
                false,
                fileSystemFactory,
                rawMetastore,
                directExecutor(),
                directExecutor(),
                directExecutor(),
                100,
                false,
                false,
                false,
                Optional.empty(),
                null,
                directoryLister);

        return new HiveMetadata(
                new CatalogName("hive"),
                metastore,
                true,
                ImmutableSet.of(),
                fileSystemFactory,
                new HivePartitionManager(100, 100),
                false,
                false,
                translateHiveViews,
                false,
                false,
                TESTING_TYPE_MANAGER,
                MetadataProvider.NOOP_METADATA_PROVIDER,
                new HiveLocationService(fileSystemFactory, new HiveConfig()),
                jsonCodec(PartitionUpdate.class),
                "test",
                new MetastoreHiveStatisticsProvider(metastore),
                ImmutableSet.of(),
                new AccessControlMetadata() {},
                directoryLister,
                false,
                false,
                false,
                0,
                HiveTimestampPrecision.DEFAULT_PRECISION,
                directExecutor());
    }

    private static Table createTrinoView(String schemaName, String viewName, String comment)
    {
        ConnectorViewDefinition definition = new ConnectorViewDefinition(
                "SELECT 1",
                Optional.of("hive"),
                Optional.of(schemaName),
                ImmutableList.of(ViewColumn.fromType("col", INTEGER, Optional.empty())),
                Optional.empty(),
                Optional.of("owner"),
                false,
                ImmutableList.of());
        return Table.builder()
                .setDatabaseName(schemaName)
                .setTableName(viewName)
                .setOwner(Optional.of("owner"))
                .setTableType(VIRTUAL_VIEW.name())
                .setDataColumns(ImmutableList.of(new Column("col", HiveType.HIVE_INT, Optional.empty(), ImmutableMap.of())))
                .setPartitionColumns(ImmutableList.of())
                .setParameters(ImmutableMap.of(PRESTO_VIEW_FLAG, "true", TABLE_COMMENT, comment))
                .setViewOriginalText(Optional.of(encodeViewData(definition)))
                .setViewExpandedText(Optional.of(PRESTO_VIEW_EXPANDED_TEXT_MARKER))
                .withStorage(storage -> storage
                        .setStorageFormat(VIEW_STORAGE_FORMAT)
                        .setLocation(""))
                .build();
    }

    private static Table createHiveView(String schemaName, String viewName, Optional<String> comment)
    {
        ImmutableMap.Builder<String, String> parameters = ImmutableMap.builder();
        comment.ifPresent(value -> parameters.put(TABLE_COMMENT, value));
        return Table.builder()
                .setDatabaseName(schemaName)
                .setTableName(viewName)
                .setOwner(Optional.of("owner"))
                .setTableType(VIRTUAL_VIEW.name())
                .setDataColumns(ImmutableList.of(new Column("col", HiveType.HIVE_INT, Optional.empty(), ImmutableMap.of())))
                .setPartitionColumns(ImmutableList.of())
                .setParameters(parameters.buildOrThrow())
                .setViewOriginalText(Optional.of("SELECT 1"))
                .setViewExpandedText(Optional.of("SELECT 1"))
                .withStorage(storage -> storage
                        .setStorageFormat(VIEW_STORAGE_FORMAT)
                        .setLocation(""))
                .build();
    }

    private static Table createRegularTable(String schemaName, String tableName)
    {
        return Table.builder()
                .setDatabaseName(schemaName)
                .setTableName(tableName)
                .setOwner(Optional.of("owner"))
                .setTableType(MANAGED_TABLE.name())
                .setDataColumns(ImmutableList.of(new Column("col", HiveType.HIVE_INT, Optional.empty(), ImmutableMap.of())))
                .setPartitionColumns(ImmutableList.of())
                .setParameters(ImmutableMap.of())
                .withStorage(storage -> storage
                        .setStorageFormat(StorageFormat.create("serde", "input", "output"))
                        .setLocation("memory://test/" + tableName))
                .build();
    }

    private static final class FakeGlueClient
            implements GlueClient
    {
        private final List<software.amazon.awssdk.services.glue.model.Table> tables;

        private FakeGlueClient(List<software.amazon.awssdk.services.glue.model.Table> tables)
        {
            this.tables = ImmutableList.copyOf(tables);
        }

        @Override
        public String serviceName()
        {
            return "glue";
        }

        @Override
        public void close() {}

        @Override
        public GetTablesResponse getTables(GetTablesRequest request)
        {
            return GetTablesResponse.builder()
                    .tableList(tables.stream()
                            .filter(table -> table.databaseName().equals(request.databaseName()))
                            .toList())
                    .build();
        }

        @Override
        public GetTableResponse getTable(GetTableRequest request)
        {
            return tables.stream()
                    .filter(table -> table.databaseName().equals(request.databaseName()) && table.name().equals(request.name()))
                    .findFirst()
                    .map(table -> GetTableResponse.builder().table(table).build())
                    .orElseThrow();
        }
    }

    private static final class InMemoryViewMetastore
            implements HiveMetastore
    {
        private final Map<SchemaTableName, Table> tables;

        private InMemoryViewMetastore(Map<SchemaTableName, Table> tables)
        {
            this.tables = ImmutableMap.copyOf(tables);
        }

        @Override
        public List<String> getAllDatabases()
        {
            return ImmutableList.of(SCHEMA_NAME);
        }

        @Override
        public List<TableInfo> getTables(String databaseName)
        {
            return tables.values().stream()
                    .filter(table -> table.getDatabaseName().equals(databaseName))
                    .map(table -> new TableInfo(
                            table.getSchemaTableName(),
                            ExtendedRelationType.fromTableTypeAndComment(table.getTableType(), table.getParameters().get(TABLE_COMMENT))))
                    .toList();
        }

        @Override
        public Optional<Table> getTable(String databaseName, String tableName)
        {
            return Optional.ofNullable(tables.get(new SchemaTableName(databaseName, tableName)));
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

    private static final class CountingHiveMetastore
            implements HiveMetastore
    {
        private final HiveMetastore delegate;
        private final AtomicInteger getTableCalls = new AtomicInteger();
        private final List<SchemaTableName> fetchedTables = new ArrayList<>();

        private CountingHiveMetastore(HiveMetastore delegate)
        {
            this.delegate = delegate;
        }

        int getTableCallCount()
        {
            return getTableCalls.get();
        }

        List<SchemaTableName> getFetchedTables()
        {
            return ImmutableList.copyOf(fetchedTables);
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
            getTableCalls.incrementAndGet();
            fetchedTables.add(new SchemaTableName(databaseName, tableName));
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
            return delegate.getTables(databaseName);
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
        public void grantTablePrivileges(String databaseName, String tableName, String tableOwner, HivePrincipal grantee, HivePrincipal grantor, Set<HivePrivilegeInfo.HivePrivilege> privileges, boolean grantOption)
        {
            delegate.grantTablePrivileges(databaseName, tableName, tableOwner, grantee, grantor, privileges, grantOption);
        }

        @Override
        public void revokeTablePrivileges(String databaseName, String tableName, String tableOwner, HivePrincipal grantee, HivePrincipal grantor, Set<HivePrivilegeInfo.HivePrivilege> privileges, boolean grantOption)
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
