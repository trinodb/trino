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
package io.trino.plugin.iceberg.catalog.glue;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.filesystem.TrinoFileSystemFactory;
import io.trino.filesystem.local.LocalFileSystemFactory;
import io.trino.plugin.hive.metastore.glue.GlueMetastoreStats;
import io.trino.plugin.hive.orc.OrcReaderConfig;
import io.trino.plugin.hive.parquet.ParquetReaderConfig;
import io.trino.plugin.iceberg.CommitTaskData;
import io.trino.plugin.iceberg.IcebergMaterializedViewDefinition;
import io.trino.plugin.iceberg.IcebergMetadata;
import io.trino.plugin.iceberg.NdvSketchAlgorithm;
import io.trino.plugin.iceberg.TableStatisticsWriter;
import io.trino.plugin.iceberg.fileio.ForwardingFileIo;
import io.trino.spi.NodeVersion;
import io.trino.spi.catalog.CatalogName;
import io.trino.spi.connector.ConnectorExpressionEvaluator;
import io.trino.spi.connector.ConnectorMaterializedViewDefinition;
import io.trino.spi.connector.ConnectorViewDefinition;
import io.trino.spi.connector.MaterializedViewFreshness;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.security.ConnectorIdentity;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import software.amazon.awssdk.services.glue.GlueClient;
import software.amazon.awssdk.services.glue.model.Database;
import software.amazon.awssdk.services.glue.model.EntityNotFoundException;
import software.amazon.awssdk.services.glue.model.GetDatabasesRequest;
import software.amazon.awssdk.services.glue.model.GetDatabasesResponse;
import software.amazon.awssdk.services.glue.model.GetTableRequest;
import software.amazon.awssdk.services.glue.model.GetTableResponse;
import software.amazon.awssdk.services.glue.model.GetTablesRequest;
import software.amazon.awssdk.services.glue.model.GetTablesResponse;
import software.amazon.awssdk.services.glue.model.Table;

import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static com.google.common.util.concurrent.MoreExecutors.newDirectExecutorService;
import static io.airlift.json.JsonCodec.jsonCodec;
import static io.airlift.units.Duration.ZERO;
import static io.trino.metastore.Table.TABLE_COMMENT;
import static io.trino.metastore.TableInfo.ICEBERG_MATERIALIZED_VIEW_COMMENT;
import static io.trino.metastore.TableInfo.PRESTO_VIEW_COMMENT;
import static io.trino.plugin.hive.HiveErrorCode.HIVE_INVALID_VIEW_DATA;
import static io.trino.plugin.hive.TableType.EXTERNAL_TABLE;
import static io.trino.plugin.hive.TableType.VIRTUAL_VIEW;
import static io.trino.plugin.hive.ViewReaderUtil.PRESTO_VIEW_FLAG;
import static io.trino.plugin.hive.ViewReaderUtil.encodeViewData;
import static io.trino.plugin.iceberg.IcebergMaterializedViewDefinition.encodeMaterializedViewData;
import static io.trino.plugin.iceberg.IcebergMaterializedViewDefinition.fromConnectorMaterializedViewDefinition;
import static io.trino.plugin.iceberg.IcebergTestUtils.ENCRYPTION_MANAGER_FACTORY;
import static io.trino.plugin.iceberg.IcebergTestUtils.FILE_IO_FACTORY;
import static io.trino.plugin.iceberg.IcebergTestUtils.SESSION;
import static io.trino.plugin.iceberg.IcebergTestUtils.TABLE_STATISTICS_READER;
import static io.trino.plugin.iceberg.delete.DeletionVectorWriter.UNSUPPORTED_DELETION_VECTOR_WRITER;
import static io.trino.spi.connector.MaterializedViewFreshness.Freshness.STALE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.sql.planner.TestingPlannerContext.PLANNER_CONTEXT;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static java.lang.String.format;
import static java.util.UUID.randomUUID;
import static org.apache.iceberg.BaseMetastoreTableOperations.ICEBERG_TABLE_TYPE_VALUE;
import static org.apache.iceberg.BaseMetastoreTableOperations.METADATA_LOCATION_PROP;
import static org.apache.iceberg.BaseMetastoreTableOperations.TABLE_TYPE_PROP;
import static org.assertj.core.api.Assertions.assertThat;

final class TestTrinoGlueCatalogBulkViews
{
    @Test
    void testGetViewsAvoidsGetTableRpcs(@TempDir Path tempDir)
    {
        CountingGlueClient glueClient = new CountingGlueClient();
        for (String schema : List.of("schema_a", "schema_b")) {
            ImmutableList.Builder<Table> tables = ImmutableList.builder();
            tables.add(icebergTable(schema, "regular_table", "local:///unused/metadata.json"));
            tables.add(hiveView(schema, "hive_view"));
            tables.add(materializedViewTable(schema, "some_mv", "local:///unused/mv_metadata.json"));
            for (int i = 0; i < 10; i++) {
                tables.add(trinoViewTable(schema, "view_" + i, "SELECT " + i));
            }
            glueClient.addDatabase(schema, tables.build());
        }

        // Listing 2 schemas explicitly: 2 GetTables + 0 GetTable (vs 2 GetTables + 20 GetTable previously)
        GlueMetastoreStats stats = new GlueMetastoreStats();
        TrinoGlueCatalog catalog = createCatalog(tempDir, glueClient, stats, directExecutor());

        Map<SchemaTableName, ConnectorViewDefinition> schemaAViews = catalog.getViews(SESSION, Optional.of("schema_a"));
        Map<SchemaTableName, ConnectorViewDefinition> schemaBViews = catalog.getViews(SESSION, Optional.of("schema_b"));

        assertThat(schemaAViews).hasSize(10);
        assertThat(schemaBViews).hasSize(10);
        assertThat(schemaAViews.get(new SchemaTableName("schema_a", "view_0")).getOriginalSql()).isEqualTo("SELECT 0");
        assertThat(schemaAViews.get(new SchemaTableName("schema_a", "view_0")).getOwner()).contains("view_owner");
        assertThat(glueClient.getDatabasesCalls()).isEqualTo(0);
        assertThat(glueClient.getTablesCalls()).isEqualTo(2);
        assertThat(glueClient.getTableCalls()).isEqualTo(0);

        // Subsequent getView calls hit viewCache without issuing GetTable
        for (SchemaTableName viewName : schemaAViews.keySet()) {
            assertThat(catalog.getView(SESSION, viewName)).contains(schemaAViews.get(viewName));
        }
        assertThat(glueClient.getTableCalls()).isEqualTo(0);

        // Listing all namespaces (Optional.empty()) in parallel
        glueClient.resetCounts();
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            TrinoGlueCatalog parallelCatalog = createCatalog(tempDir, glueClient, new GlueMetastoreStats(), executor);
            Map<SchemaTableName, ConnectorViewDefinition> allViews = parallelCatalog.getViews(SESSION, Optional.empty());
            assertThat(allViews).hasSize(20);
            assertThat(glueClient.getDatabasesCalls()).isEqualTo(1);
            assertThat(glueClient.getTablesCalls()).isEqualTo(2);
            assertThat(glueClient.getTableCalls()).isEqualTo(0);
        }
        finally {
            executor.shutdownNow();
        }
    }

    @Test
    void testGetMaterializedViewsAndFreshnessAvoidGetTableRpcs(@TempDir Path tempDir)
    {
        LocalFileSystemFactory fileSystemFactory = new LocalFileSystemFactory(tempDir);
        FileIO fileIo = new ForwardingFileIo(fileSystemFactory.create(ConnectorIdentity.ofUser("test")), false);

        CountingGlueClient glueClient = new CountingGlueClient();
        for (String schema : List.of("schema_a", "schema_b")) {
            ImmutableList.Builder<Table> tables = ImmutableList.builder();
            tables.add(icebergTable(schema, "regular_table", "local:///unused/metadata.json"));
            tables.add(trinoViewTable(schema, "regular_view", "SELECT 1"));
            for (int i = 0; i < 10; i++) {
                String mvName = "mv_" + i;
                String metadataLocation = writeEmptyTableMetadata(fileIo, schema, mvName);
                tables.add(materializedViewTable(schema, mvName, metadataLocation));
            }
            glueClient.addDatabase(schema, tables.build());
        }

        // Listing 2 schemas explicitly: 2 GetTables + 0 GetTable (vs 2 GetTables + 20 GetTable previously)
        GlueMetastoreStats stats = new GlueMetastoreStats();
        TrinoGlueCatalog catalog = createCatalog(fileSystemFactory, glueClient, stats, directExecutor());

        Map<SchemaTableName, ConnectorMaterializedViewDefinition> schemaAMvs = catalog.getMaterializedViews(SESSION, Optional.of("schema_a"));
        Map<SchemaTableName, ConnectorMaterializedViewDefinition> schemaBMvs = catalog.getMaterializedViews(SESSION, Optional.of("schema_b"));

        assertThat(schemaAMvs).hasSize(10);
        assertThat(schemaBMvs).hasSize(10);
        assertThat(glueClient.getDatabasesCalls()).isEqualTo(0);
        assertThat(glueClient.getTablesCalls()).isEqualTo(2);
        assertThat(glueClient.getTableCalls()).isEqualTo(0);

        // Freshness check path: getMaterializedView, getMaterializedViewStorageTable, and IcebergMetadata.getMaterializedViewFreshness
        // all hit warmed materializedViewCache and glueTableCache with 0 GetTable calls
        IcebergMetadata metadata = createIcebergMetadata(catalog);
        for (Map<SchemaTableName, ConnectorMaterializedViewDefinition> mvs : List.of(schemaAMvs, schemaBMvs)) {
            for (SchemaTableName mvName : mvs.keySet()) {
                assertThat(catalog.getMaterializedView(SESSION, mvName)).contains(mvs.get(mvName));
                Optional<BaseTable> storageTable = catalog.getMaterializedViewStorageTable(SESSION, mvName);
                assertThat(storageTable).isPresent();
                MaterializedViewFreshness freshness = metadata.getMaterializedViewFreshness(SESSION, mvName, false);
                assertThat(freshness.getFreshness()).isEqualTo(STALE);
            }
        }
        assertThat(glueClient.getTableCalls()).isEqualTo(0);
        assertThat(glueClient.getTablesCalls()).isEqualTo(2);

        // Listing all namespaces (Optional.empty()) via IcebergMetadata in parallel
        glueClient.resetCounts();
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            TrinoGlueCatalog parallelCatalog = createCatalog(fileSystemFactory, glueClient, new GlueMetastoreStats(), executor);
            IcebergMetadata parallelMetadata = createIcebergMetadata(parallelCatalog);
            Map<SchemaTableName, ConnectorMaterializedViewDefinition> allMvs = parallelMetadata.getMaterializedViews(SESSION, Optional.empty());
            assertThat(allMvs).hasSize(20);
            assertThat(glueClient.getDatabasesCalls()).isEqualTo(1);
            assertThat(glueClient.getTablesCalls()).isEqualTo(2);
            assertThat(glueClient.getTableCalls()).isEqualTo(0);
        }
        finally {
            executor.shutdownNow();
        }
    }

    @Test
    void testCorruptedMaterializedViewDoesNotFailListing(@TempDir Path tempDir)
    {
        CountingGlueClient glueClient = new CountingGlueClient();
        Table healthyMv1 = materializedViewTable("schema_a", "healthy_mv_1", "local:///mv1/metadata.json");
        Table healthyMv2 = materializedViewTable("schema_a", "healthy_mv_2", "local:///mv2/metadata.json");
        Table corruptPayloadMv = Table.builder()
                .databaseName("schema_a")
                .name("corrupt_payload_mv")
                .tableType(VIRTUAL_VIEW.name())
                .viewOriginalText("not-a-valid-mv-payload")
                .parameters(ImmutableMap.of(
                        PRESTO_VIEW_FLAG, "true",
                        TABLE_COMMENT, ICEBERG_MATERIALIZED_VIEW_COMMENT,
                        METADATA_LOCATION_PROP, "local:///corrupt/metadata.json"))
                .build();
        Table missingStorageMv = Table.builder()
                .databaseName("schema_a")
                .name("missing_storage_mv")
                .tableType(VIRTUAL_VIEW.name())
                .viewOriginalText(encodeMaterializedViewData(fromConnectorMaterializedViewDefinition(sampleMaterializedViewDefinition("SELECT 1"))))
                .parameters(ImmutableMap.of(
                        PRESTO_VIEW_FLAG, "true",
                        TABLE_COMMENT, ICEBERG_MATERIALIZED_VIEW_COMMENT))
                .build();
        glueClient.addDatabase("schema_a", ImmutableList.of(healthyMv1, corruptPayloadMv, missingStorageMv, healthyMv2));

        TrinoGlueCatalog catalog = createCatalog(tempDir, glueClient, new GlueMetastoreStats(), directExecutor());
        Map<SchemaTableName, ConnectorMaterializedViewDefinition> result = catalog.getMaterializedViews(SESSION, Optional.of("schema_a"));

        assertThat(result).containsOnlyKeys(
                new SchemaTableName("schema_a", "healthy_mv_1"),
                new SchemaTableName("schema_a", "healthy_mv_2"));
        assertThat(glueClient.getTablesCalls()).isEqualTo(1);
        assertThat(glueClient.getTableCalls()).isEqualTo(0);
    }

    @Test
    void testCorruptedViewPropagatesError(@TempDir Path tempDir)
    {
        CountingGlueClient glueClient = new CountingGlueClient();
        Table corruptView = Table.builder()
                .databaseName("schema_a")
                .name("corrupt_view")
                .tableType(VIRTUAL_VIEW.name())
                .viewOriginalText("not-a-valid-view")
                .parameters(ImmutableMap.of(
                        PRESTO_VIEW_FLAG, "true",
                        TABLE_COMMENT, PRESTO_VIEW_COMMENT))
                .build();
        glueClient.addDatabase("schema_a", ImmutableList.of(corruptView));

        TrinoGlueCatalog catalog = createCatalog(tempDir, glueClient, new GlueMetastoreStats(), directExecutor());
        assertTrinoExceptionThrownBy(() -> catalog.getViews(SESSION, Optional.of("schema_a")))
                .hasErrorCode(HIVE_INVALID_VIEW_DATA);
        assertThat(glueClient.getTableCalls()).isEqualTo(0);
    }

    @Test
    void testConcurrentlyDroppedNamespaceHandledCleanly(@TempDir Path tempDir)
    {
        CountingGlueClient glueClient = new CountingGlueClient();
        glueClient.addDatabase("schema_a", ImmutableList.of(
                trinoViewTable("schema_a", "v1", "SELECT 1"),
                materializedViewTable("schema_a", "mv1", "local:///mv1/metadata.json")));
        glueClient.addMissingDatabase("schema_dropped");

        TrinoGlueCatalog catalog = createCatalog(tempDir, glueClient, new GlueMetastoreStats(), directExecutor());

        assertThat(catalog.getViews(SESSION, Optional.empty()))
                .containsOnlyKeys(new SchemaTableName("schema_a", "v1"));
        assertThat(catalog.getMaterializedViews(SESSION, Optional.empty()))
                .containsOnlyKeys(new SchemaTableName("schema_a", "mv1"));
        assertThat(catalog.getViews(SESSION, Optional.of("non_existent"))).isEmpty();
        assertThat(catalog.getMaterializedViews(SESSION, Optional.of("non_existent"))).isEmpty();
        assertThat(glueClient.getTableCalls()).isEqualTo(0);
    }

    @Test
    void testCacheConsistencyInvariantPreserved(@TempDir Path tempDir)
    {
        LocalFileSystemFactory fileSystemFactory = new LocalFileSystemFactory(tempDir);
        FileIO fileIo = new ForwardingFileIo(fileSystemFactory.create(ConnectorIdentity.ofUser("test")), false);
        String metadataLocation = writeEmptyTableMetadata(fileIo, "schema_a", "shared_name");

        CountingGlueClient glueClient = new CountingGlueClient();
        glueClient.addDatabase("schema_a", ImmutableList.of(icebergTable("schema_a", "shared_name", metadataLocation)));

        TrinoGlueCatalog catalog = createCatalog(fileSystemFactory, glueClient, new GlueMetastoreStats(), directExecutor());
        SchemaTableName sharedName = new SchemaTableName("schema_a", "shared_name");

        // Warm tableMetadataCache with an Iceberg table entry
        assertThat(catalog.loadTable(SESSION, sharedName)).isNotNull();

        // Simulate concurrent replacement of the table by a view and then an MV in Glue
        glueClient.addDatabase("schema_a", ImmutableList.of(trinoViewTable("schema_a", "shared_name", "SELECT 1")));
        assertThat(catalog.getViews(SESSION, Optional.of("schema_a"))).containsKey(sharedName);
        // tableMetadataCache still takes precedence and viewCache was not populated inconsistently
        assertThat(catalog.getView(SESSION, sharedName)).isEmpty();

        glueClient.addDatabase("schema_a", ImmutableList.of(materializedViewTable("schema_a", "shared_name", metadataLocation)));
        assertThat(catalog.getMaterializedViews(SESSION, Optional.of("schema_a"))).containsKey(sharedName);
        assertThat(catalog.getMaterializedView(SESSION, sharedName)).isEmpty();
    }

    private static TrinoGlueCatalog createCatalog(Path tempDir, GlueClient glueClient, GlueMetastoreStats stats, Executor metadataFetchingExecutor)
    {
        return createCatalog(new LocalFileSystemFactory(tempDir), glueClient, stats, metadataFetchingExecutor);
    }

    private static TrinoGlueCatalog createCatalog(
            TrinoFileSystemFactory fileSystemFactory,
            GlueClient glueClient,
            GlueMetastoreStats stats,
            Executor metadataFetchingExecutor)
    {
        IcebergGlueCatalogConfig catalogConfig = new IcebergGlueCatalogConfig();
        return new TrinoGlueCatalog(
                new CatalogName("iceberg"),
                fileSystemFactory,
                FILE_IO_FACTORY,
                TESTING_TYPE_MANAGER,
                catalogConfig.isCacheTableMetadata(),
                new GlueIcebergTableOperationsProvider(
                        fileSystemFactory,
                        FILE_IO_FACTORY,
                        TESTING_TYPE_MANAGER,
                        catalogConfig,
                        stats,
                        glueClient,
                        ENCRYPTION_MANAGER_FACTORY),
                "test",
                new StatsRecordingGlueClient(glueClient, stats),
                false,
                Optional.empty(),
                false,
                true,
                metadataFetchingExecutor,
                newDirectExecutorService());
    }

    private static IcebergMetadata createIcebergMetadata(TrinoGlueCatalog catalog)
    {
        return new IcebergMetadata(
                new CatalogName("iceberg"),
                PLANNER_CONTEXT.getTypeManager(),
                jsonCodec(CommitTaskData.class),
                catalog,
                (_, _) -> {
                    throw new UnsupportedOperationException();
                },
                TABLE_STATISTICS_READER,
                new TableStatisticsWriter(new NodeVersion("test-version")),
                UNSUPPORTED_DELETION_VECTOR_WRITER,
                Optional.empty(),
                false,
                new OrcReaderConfig().toOrcReaderOptions(),
                new ParquetReaderConfig().toParquetReaderOptions(),
                _ -> false,
                newDirectExecutorService(),
                directExecutor(),
                newDirectExecutorService(),
                newDirectExecutorService(),
                0,
                ZERO,
                ConnectorExpressionEvaluator.NO_OP,
                NdvSketchAlgorithm.THETA);
    }

    private static String writeEmptyTableMetadata(FileIO fileIo, String schema, String mvName)
    {
        String tableLocation = "local:///%s/%s".formatted(schema, mvName);
        String metadataLocation = tableLocation + format("/metadata/%05d-%s.metadata.json", 0, randomUUID());
        Schema icebergSchema = new Schema(Types.NestedField.optional(1, "col1", Types.IntegerType.get()));
        TableMetadata metadata = TableMetadata.newTableMetadata(icebergSchema, PartitionSpec.unpartitioned(), tableLocation, ImmutableMap.of());
        TableMetadataParser.write(metadata, fileIo.newOutputFile(metadataLocation));
        return metadataLocation;
    }

    private static Table icebergTable(String schema, String name, String metadataLocation)
    {
        return Table.builder()
                .databaseName(schema)
                .name(name)
                .tableType(EXTERNAL_TABLE.name())
                .parameters(ImmutableMap.of(
                        TABLE_TYPE_PROP, ICEBERG_TABLE_TYPE_VALUE,
                        METADATA_LOCATION_PROP, metadataLocation))
                .build();
    }

    private static Table hiveView(String schema, String name)
    {
        return Table.builder()
                .databaseName(schema)
                .name(name)
                .tableType(VIRTUAL_VIEW.name())
                .viewOriginalText("SELECT 1")
                .parameters(ImmutableMap.of())
                .build();
    }

    private static Table trinoViewTable(String schema, String name, String sql)
    {
        ConnectorViewDefinition definition = new ConnectorViewDefinition(
                sql,
                Optional.of("iceberg"),
                Optional.of(schema),
                ImmutableList.of(new ConnectorViewDefinition.ViewColumn("col1", INTEGER.getTypeId(), Optional.empty())),
                Optional.of("view comment"),
                Optional.of("view_owner"),
                false,
                ImmutableList.of());
        return Table.builder()
                .databaseName(schema)
                .name(name)
                .tableType(VIRTUAL_VIEW.name())
                .owner("view_owner")
                .viewOriginalText(encodeViewData(definition))
                .parameters(ImmutableMap.of(
                        PRESTO_VIEW_FLAG, "true",
                        TABLE_COMMENT, PRESTO_VIEW_COMMENT))
                .build();
    }

    private static Table materializedViewTable(String schema, String name, String storageMetadataLocation)
    {
        ConnectorMaterializedViewDefinition definition = sampleMaterializedViewDefinition("SELECT 1");
        IcebergMaterializedViewDefinition icebergDefinition = fromConnectorMaterializedViewDefinition(definition);
        return Table.builder()
                .databaseName(schema)
                .name(name)
                .tableType(VIRTUAL_VIEW.name())
                .owner("mv_owner")
                .viewOriginalText(encodeMaterializedViewData(icebergDefinition))
                .parameters(ImmutableMap.of(
                        PRESTO_VIEW_FLAG, "true",
                        TABLE_COMMENT, ICEBERG_MATERIALIZED_VIEW_COMMENT,
                        METADATA_LOCATION_PROP, storageMetadataLocation))
                .build();
    }

    private static ConnectorMaterializedViewDefinition sampleMaterializedViewDefinition(String sql)
    {
        return new ConnectorMaterializedViewDefinition(
                sql,
                Optional.empty(),
                Optional.of("iceberg"),
                Optional.of("schema_a"),
                ImmutableList.of(new ConnectorMaterializedViewDefinition.Column("col1", INTEGER.getTypeId(), Optional.empty())),
                Optional.empty(),
                Optional.empty(),
                Optional.of("mv comment"),
                Optional.of("mv_owner"),
                ImmutableList.of());
    }

    private static final class CountingGlueClient
            implements GlueClient
    {
        private final Map<String, List<Table>> tablesByDatabase = new HashMap<>();
        private final Map<String, Boolean> missingDatabases = new HashMap<>();
        private final AtomicInteger getDatabasesCalls = new AtomicInteger();
        private final AtomicInteger getTablesCalls = new AtomicInteger();
        private final AtomicInteger getTableCalls = new AtomicInteger();

        void addDatabase(String databaseName, List<Table> tables)
        {
            tablesByDatabase.put(databaseName, ImmutableList.copyOf(tables));
        }

        void addMissingDatabase(String databaseName)
        {
            missingDatabases.put(databaseName, true);
        }

        void resetCounts()
        {
            getDatabasesCalls.set(0);
            getTablesCalls.set(0);
            getTableCalls.set(0);
        }

        int getDatabasesCalls()
        {
            return getDatabasesCalls.get();
        }

        int getTablesCalls()
        {
            return getTablesCalls.get();
        }

        int getTableCalls()
        {
            return getTableCalls.get();
        }

        @Override
        public String serviceName()
        {
            return "glue";
        }

        @Override
        public void close() {}

        @Override
        public GetDatabasesResponse getDatabases(GetDatabasesRequest request)
        {
            getDatabasesCalls.incrementAndGet();
            ImmutableList.Builder<Database> databases = ImmutableList.builder();
            for (String name : tablesByDatabase.keySet()) {
                databases.add(Database.builder().name(name).build());
            }
            for (String name : missingDatabases.keySet()) {
                databases.add(Database.builder().name(name).build());
            }
            return GetDatabasesResponse.builder()
                    .databaseList(databases.build())
                    .build();
        }

        @Override
        public GetTablesResponse getTables(GetTablesRequest request)
        {
            getTablesCalls.incrementAndGet();
            String databaseName = request.databaseName();
            if (missingDatabases.containsKey(databaseName) || !tablesByDatabase.containsKey(databaseName)) {
                throw EntityNotFoundException.builder().message("Database not found: " + databaseName).build();
            }
            return GetTablesResponse.builder()
                    .tableList(tablesByDatabase.get(databaseName))
                    .build();
        }

        @Override
        public GetTableResponse getTable(GetTableRequest request)
        {
            getTableCalls.incrementAndGet();
            List<Table> tables = tablesByDatabase.get(request.databaseName());
            if (tables != null) {
                for (Table table : tables) {
                    if (table.name().equals(request.name())) {
                        return GetTableResponse.builder().table(table).build();
                    }
                }
            }
            throw EntityNotFoundException.builder()
                    .message("Table not found: " + request.databaseName() + "." + request.name())
                    .build();
        }
    }
}
