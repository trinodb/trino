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
import com.google.common.collect.ImmutableSet;
import io.trino.filesystem.FileIterator;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoFileSystemFactory;
import io.trino.filesystem.TrinoInput;
import io.trino.filesystem.TrinoInputFile;
import io.trino.filesystem.TrinoInputStream;
import io.trino.filesystem.TrinoOutputFile;
import io.trino.filesystem.memory.MemoryFileSystem;
import io.trino.plugin.hive.metastore.glue.GlueMetastoreStats;
import io.trino.plugin.hive.orc.OrcReaderConfig;
import io.trino.plugin.hive.orc.OrcWriterConfig;
import io.trino.plugin.hive.parquet.ParquetReaderConfig;
import io.trino.plugin.hive.parquet.ParquetWriterConfig;
import io.trino.plugin.iceberg.CommitTaskData;
import io.trino.plugin.iceberg.IcebergConfig;
import io.trino.plugin.iceberg.IcebergMetadata;
import io.trino.plugin.iceberg.IcebergSessionProperties;
import io.trino.plugin.iceberg.NdvSketchAlgorithm;
import io.trino.plugin.iceberg.TableStatisticsWriter;
import io.trino.plugin.iceberg.encryption.IcebergEncryptionConfig;
import io.trino.spi.NodeVersion;
import io.trino.spi.catalog.CatalogName;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.ConnectorExpressionEvaluator;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.RelationColumnsMetadata;
import io.trino.spi.connector.RelationCommentMetadata;
import io.trino.spi.connector.SchemaTableName;
import io.trino.testing.TestingConnectorSession;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.services.glue.GlueClient;
import software.amazon.awssdk.services.glue.model.Column;
import software.amazon.awssdk.services.glue.model.EntityNotFoundException;
import software.amazon.awssdk.services.glue.model.GetTableRequest;
import software.amazon.awssdk.services.glue.model.GetTableResponse;
import software.amazon.awssdk.services.glue.model.GetTablesRequest;
import software.amazon.awssdk.services.glue.model.GetTablesResponse;
import software.amazon.awssdk.services.glue.model.StorageDescriptor;
import software.amazon.awssdk.services.glue.model.Table;
import software.amazon.awssdk.services.glue.model.TableInput;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.UnaryOperator;

import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static com.google.common.util.concurrent.MoreExecutors.newDirectExecutorService;
import static io.airlift.json.JsonCodec.jsonCodec;
import static io.airlift.units.Duration.ZERO;
import static io.trino.metastore.Table.TABLE_COMMENT;
import static io.trino.plugin.hive.TableType.EXTERNAL_TABLE;
import static io.trino.plugin.hive.TableType.VIRTUAL_VIEW;
import static io.trino.plugin.hive.metastore.glue.GlueMetastoreMethod.GET_TABLE;
import static io.trino.plugin.hive.metastore.glue.GlueMetastoreMethod.GET_TABLES;
import static io.trino.plugin.iceberg.IcebergTestUtils.ENCRYPTION_MANAGER_FACTORY;
import static io.trino.plugin.iceberg.IcebergTestUtils.FILE_IO_FACTORY;
import static io.trino.plugin.iceberg.IcebergTestUtils.TABLE_STATISTICS_READER;
import static io.trino.plugin.iceberg.catalog.glue.GlueIcebergUtil.getTableInput;
import static io.trino.plugin.iceberg.delete.DeletionVectorWriter.UNSUPPORTED_DELETION_VECTOR_WRITER;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static java.util.Objects.requireNonNull;
import static java.util.function.Function.identity;
import static org.apache.iceberg.TableMetadata.newTableMetadata;
import static org.apache.iceberg.TableProperties.FORMAT_VERSION;
import static org.assertj.core.api.Assertions.assertThat;

public class TestTrinoGlueCatalogStreamRelationRedirection
{
    private static final String SCHEMA = "test_schema";
    private static final String HIVE_CATALOG_NAME = "hive";

    @Test
    public void testStreamRelationColumnsWithHiveRedirectionAndCachedMetadata()
    {
        TestFixture fixture = createMixedSchemaFixture(true, Optional.of(HIVE_CATALOG_NAME));

        List<RelationColumnsMetadata> results = ImmutableList.copyOf(
                fixture.metadata().streamRelationColumns(fixture.session(), Optional.of(SCHEMA), UnaryOperator.identity()));

        assertThat(fixture.glueClient().getTablesCalls()).isEqualTo(1);
        assertThat(fixture.glueClient().getTableCalls()).isEqualTo(0);
        assertThat(GET_TABLES.getInvocationCount(fixture.glueStats())).isEqualTo(1);
        assertThat(GET_TABLE.getInvocationCount(fixture.glueStats())).isEqualTo(0);
        assertThat(fixture.fileSystem().readLocations()).isEmpty();

        Map<SchemaTableName, RelationColumnsMetadata> byName = results.stream()
                .collect(toImmutableMap(RelationColumnsMetadata::name, identity()));
        assertThat(byName).hasSize(15);

        for (int i = 0; i < 10; i++) {
            SchemaTableName name = new SchemaTableName(SCHEMA, "iceberg_table_" + i);
            RelationColumnsMetadata metadata = byName.get(name);
            assertThat(metadata).isNotNull();
            assertThat(metadata.redirected()).isFalse();
            assertThat(metadata.tableColumns()).contains(ImmutableList.of(
                    ColumnMetadata.builder().setName("id").setType(INTEGER).build(),
                    ColumnMetadata.builder().setName("name").setType(VARCHAR).build()));
        }

        for (int i = 0; i < 5; i++) {
            SchemaTableName name = new SchemaTableName(SCHEMA, "hive_table_" + i);
            RelationColumnsMetadata metadata = byName.get(name);
            assertThat(metadata).isEqualTo(RelationColumnsMetadata.forRedirectedTable(name));
        }

        for (int i = 0; i < 2; i++) {
            assertThat(byName).doesNotContainKey(new SchemaTableName(SCHEMA, "hive_view_" + i));
        }
    }

    @Test
    public void testStreamRelationCommentsWithHiveRedirectionAndCachedMetadata()
    {
        TestFixture fixture = createMixedSchemaFixture(true, Optional.of(HIVE_CATALOG_NAME));

        List<RelationCommentMetadata> results = ImmutableList.copyOf(
                fixture.metadata().streamRelationComments(fixture.session(), Optional.of(SCHEMA), UnaryOperator.identity()));

        assertThat(fixture.glueClient().getTablesCalls()).isEqualTo(1);
        assertThat(fixture.glueClient().getTableCalls()).isEqualTo(0);
        assertThat(GET_TABLES.getInvocationCount(fixture.glueStats())).isEqualTo(1);
        assertThat(GET_TABLE.getInvocationCount(fixture.glueStats())).isEqualTo(0);
        assertThat(fixture.fileSystem().readLocations()).isEmpty();

        Map<SchemaTableName, RelationCommentMetadata> byName = results.stream()
                .collect(toImmutableMap(RelationCommentMetadata::name, identity()));
        assertThat(byName).hasSize(17);

        for (int i = 0; i < 10; i++) {
            SchemaTableName name = new SchemaTableName(SCHEMA, "iceberg_table_" + i);
            assertThat(byName.get(name)).isEqualTo(RelationCommentMetadata.forRelation(name, Optional.of("comment " + i)));
        }

        for (int i = 0; i < 5; i++) {
            SchemaTableName name = new SchemaTableName(SCHEMA, "hive_table_" + i);
            assertThat(byName.get(name)).isEqualTo(RelationCommentMetadata.forRedirectedTable(name));
        }

        for (int i = 0; i < 2; i++) {
            SchemaTableName name = new SchemaTableName(SCHEMA, "hive_view_" + i);
            assertThat(byName.get(name)).isEqualTo(RelationCommentMetadata.forRelation(name, Optional.empty()));
        }
    }

    @Test
    public void testIcebergTableWithDollarSignNotRedirectedWhenHiveBaseTableExists()
    {
        CountingTrinoFileSystem fileSystem = new CountingTrinoFileSystem(new MemoryFileSystem());
        List<Table> tables = ImmutableList.of(
                createHiveTable("foo"),
                createIcebergTable(fileSystem, "foo$bar", "iceberg dollar comment", true));
        fileSystem.clearReads();

        TestFixture fixture = createFixture(fileSystem, tables, true, Optional.of(HIVE_CATALOG_NAME));

        List<RelationColumnsMetadata> columns = ImmutableList.copyOf(
                fixture.metadata().streamRelationColumns(fixture.session(), Optional.of(SCHEMA), UnaryOperator.identity()));
        assertThat(fixture.glueClient().getTablesCalls()).isEqualTo(1);
        assertThat(fixture.glueClient().getTableCalls()).isEqualTo(0);
        assertThat(fixture.fileSystem().readLocations()).isEmpty();

        Map<SchemaTableName, RelationColumnsMetadata> columnsByName = columns.stream()
                .collect(toImmutableMap(RelationColumnsMetadata::name, identity()));
        assertThat(columnsByName).containsOnlyKeys(
                new SchemaTableName(SCHEMA, "foo"),
                new SchemaTableName(SCHEMA, "foo$bar"));
        assertThat(columnsByName.get(new SchemaTableName(SCHEMA, "foo")))
                .isEqualTo(RelationColumnsMetadata.forRedirectedTable(new SchemaTableName(SCHEMA, "foo")));
        assertThat(columnsByName.get(new SchemaTableName(SCHEMA, "foo$bar")).redirected()).isFalse();
        assertThat(columnsByName.get(new SchemaTableName(SCHEMA, "foo$bar")).tableColumns()).contains(ImmutableList.of(
                ColumnMetadata.builder().setName("id").setType(INTEGER).build(),
                ColumnMetadata.builder().setName("name").setType(VARCHAR).build()));

        // Verify streamRelationComments as well on a fresh catalog instance
        TestFixture commentsFixture = createFixture(fileSystem, tables, true, Optional.of(HIVE_CATALOG_NAME));
        List<RelationCommentMetadata> comments = ImmutableList.copyOf(
                commentsFixture.metadata().streamRelationComments(commentsFixture.session(), Optional.of(SCHEMA), UnaryOperator.identity()));
        assertThat(commentsFixture.glueClient().getTablesCalls()).isEqualTo(1);
        assertThat(commentsFixture.glueClient().getTableCalls()).isEqualTo(0);
        assertThat(commentsFixture.fileSystem().readLocations()).isEmpty();

        Map<SchemaTableName, RelationCommentMetadata> commentsByName = comments.stream()
                .collect(toImmutableMap(RelationCommentMetadata::name, identity()));
        assertThat(commentsByName).containsExactlyInAnyOrderEntriesOf(ImmutableMap.of(
                new SchemaTableName(SCHEMA, "foo"), RelationCommentMetadata.forRedirectedTable(new SchemaTableName(SCHEMA, "foo")),
                new SchemaTableName(SCHEMA, "foo$bar"), RelationCommentMetadata.forRelation(new SchemaTableName(SCHEMA, "foo$bar"), Optional.of("iceberg dollar comment"))));
    }

    @Test
    public void testStreamRelationColumnsWithCacheTableMetadataDisabledAndRelationFilter()
    {
        TestFixture fixture = createMixedSchemaFixture(false, Optional.of(HIVE_CATALOG_NAME));

        Set<SchemaTableName> allowed = ImmutableSet.of(
                new SchemaTableName(SCHEMA, "iceberg_table_0"),
                new SchemaTableName(SCHEMA, "iceberg_table_1"),
                new SchemaTableName(SCHEMA, "hive_table_0"),
                new SchemaTableName(SCHEMA, "hive_table_1"),
                new SchemaTableName(SCHEMA, "hive_view_0"));
        UnaryOperator<Set<SchemaTableName>> relationFilter = names -> names.stream()
                .filter(allowed::contains)
                .collect(toImmutableSet());

        List<RelationColumnsMetadata> results = ImmutableList.copyOf(
                fixture.metadata().streamRelationColumns(fixture.session(), Optional.of(SCHEMA), relationFilter));

        assertThat(fixture.glueClient().getTablesCalls()).isEqualTo(1);
        assertThat(fixture.glueClient().getTableCalls()).isEqualTo(0);
        assertThat(GET_TABLES.getInvocationCount(fixture.glueStats())).isEqualTo(1);
        assertThat(GET_TABLE.getInvocationCount(fixture.glueStats())).isEqualTo(0);

        // Only the 2 allowed Iceberg tables should have their metadata.json read; the 8 denied Iceberg tables must not be read
        assertThat(fixture.fileSystem().readLocations()).containsExactlyInAnyOrder(
                Location.of(metadataLocation("iceberg_table_0")),
                Location.of(metadataLocation("iceberg_table_1")));

        Map<SchemaTableName, RelationColumnsMetadata> byName = results.stream()
                .collect(toImmutableMap(RelationColumnsMetadata::name, identity()));
        assertThat(byName).containsOnlyKeys(
                new SchemaTableName(SCHEMA, "iceberg_table_0"),
                new SchemaTableName(SCHEMA, "iceberg_table_1"),
                new SchemaTableName(SCHEMA, "hive_table_0"),
                new SchemaTableName(SCHEMA, "hive_table_1"));
        assertThat(byName.get(new SchemaTableName(SCHEMA, "hive_table_0")))
                .isEqualTo(RelationColumnsMetadata.forRedirectedTable(new SchemaTableName(SCHEMA, "hive_table_0")));
        assertThat(byName.get(new SchemaTableName(SCHEMA, "hive_table_1")))
                .isEqualTo(RelationColumnsMetadata.forRedirectedTable(new SchemaTableName(SCHEMA, "hive_table_1")));
        assertThat(byName.get(new SchemaTableName(SCHEMA, "iceberg_table_0")).tableColumns().orElseThrow().stream()
                .filter(column -> !column.isHidden())
                .toList())
                .containsExactly(
                        ColumnMetadata.builder().setName("id").setType(INTEGER).build(),
                        ColumnMetadata.builder().setName("name").setType(VARCHAR).build());
        assertThat(byName.get(new SchemaTableName(SCHEMA, "iceberg_table_1")).tableColumns().orElseThrow().stream()
                .filter(column -> !column.isHidden())
                .toList())
                .containsExactly(
                        ColumnMetadata.builder().setName("id").setType(INTEGER).build(),
                        ColumnMetadata.builder().setName("name").setType(VARCHAR).build());
    }

    @Test
    public void testStreamRelationWithoutHiveRedirection()
    {
        TestFixture columnsFixture = createMixedSchemaFixture(true, Optional.empty());
        List<RelationColumnsMetadata> columns = ImmutableList.copyOf(
                columnsFixture.metadata().streamRelationColumns(columnsFixture.session(), Optional.of(SCHEMA), UnaryOperator.identity()));
        assertThat(columnsFixture.glueClient().getTablesCalls()).isEqualTo(1);
        assertThat(columnsFixture.glueClient().getTableCalls()).isEqualTo(0);
        assertThat(columnsFixture.fileSystem().readLocations()).isEmpty();
        assertThat(columns).hasSize(10);
        assertThat(columns).allSatisfy(metadata -> assertThat(metadata.redirected()).isFalse());

        TestFixture commentsFixture = createMixedSchemaFixture(true, Optional.empty());
        List<RelationCommentMetadata> comments = ImmutableList.copyOf(
                commentsFixture.metadata().streamRelationComments(commentsFixture.session(), Optional.of(SCHEMA), UnaryOperator.identity()));
        assertThat(commentsFixture.glueClient().getTablesCalls()).isEqualTo(1);
        assertThat(commentsFixture.glueClient().getTableCalls()).isEqualTo(0);
        assertThat(commentsFixture.fileSystem().readLocations()).isEmpty();
        assertThat(comments).hasSize(17);

        Map<SchemaTableName, RelationCommentMetadata> commentsByName = comments.stream()
                .collect(toImmutableMap(RelationCommentMetadata::name, identity()));
        for (int i = 0; i < 5; i++) {
            SchemaTableName name = new SchemaTableName(SCHEMA, "hive_table_" + i);
            assertThat(commentsByName.get(name)).isEqualTo(RelationCommentMetadata.forRelation(name, Optional.empty()));
        }
        for (int i = 0; i < 2; i++) {
            SchemaTableName name = new SchemaTableName(SCHEMA, "hive_view_" + i);
            assertThat(commentsByName.get(name)).isEqualTo(RelationCommentMetadata.forRelation(name, Optional.empty()));
        }
    }

    private static TestFixture createMixedSchemaFixture(boolean cacheTableMetadata, Optional<String> hiveCatalogName)
    {
        CountingTrinoFileSystem fileSystem = new CountingTrinoFileSystem(new MemoryFileSystem());
        List<Table> tables = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            tables.add(createIcebergTable(fileSystem, "iceberg_table_" + i, "comment " + i, cacheTableMetadata));
        }
        for (int i = 0; i < 5; i++) {
            tables.add(createHiveTable("hive_table_" + i));
        }
        for (int i = 0; i < 2; i++) {
            tables.add(createHiveVirtualView("hive_view_" + i));
        }
        fileSystem.clearReads();

        return createFixture(fileSystem, tables, cacheTableMetadata, hiveCatalogName);
    }

    private static TestFixture createFixture(
            CountingTrinoFileSystem fileSystem,
            List<Table> tables,
            boolean cacheTableMetadata,
            Optional<String> hiveCatalogName)
    {
        TrinoFileSystemFactory fileSystemFactory = _ -> fileSystem;
        CountingGlueClient glueClient = new CountingGlueClient(SCHEMA, tables);
        GlueMetastoreStats glueStats = new GlueMetastoreStats();
        IcebergGlueCatalogConfig glueCatalogConfig = new IcebergGlueCatalogConfig()
                .setCacheTableMetadata(cacheTableMetadata);

        TrinoGlueCatalog catalog = new TrinoGlueCatalog(
                new CatalogName("iceberg"),
                fileSystemFactory,
                FILE_IO_FACTORY,
                TESTING_TYPE_MANAGER,
                cacheTableMetadata,
                new GlueIcebergTableOperationsProvider(
                        fileSystemFactory,
                        FILE_IO_FACTORY,
                        TESTING_TYPE_MANAGER,
                        glueCatalogConfig,
                        glueStats,
                        glueClient,
                        ENCRYPTION_MANAGER_FACTORY),
                "test",
                new StatsRecordingGlueClient(glueClient, glueStats),
                false,
                Optional.empty(),
                false,
                true,
                directExecutor(),
                newDirectExecutorService());

        IcebergConfig icebergConfig = new IcebergConfig();
        hiveCatalogName.ifPresent(icebergConfig::setHiveCatalogName);

        ConnectorSession session = TestingConnectorSession.builder()
                .setPropertyMetadata(new IcebergSessionProperties(
                        icebergConfig,
                        new IcebergEncryptionConfig(),
                        new OrcReaderConfig(),
                        new OrcWriterConfig(),
                        new ParquetReaderConfig(),
                        new ParquetWriterConfig()).getSessionProperties())
                .build();

        IcebergMetadata metadata = new IcebergMetadata(
                new CatalogName("iceberg"),
                TESTING_TYPE_MANAGER,
                jsonCodec(CommitTaskData.class),
                catalog,
                (_, _) -> fileSystem,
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

        return new TestFixture(metadata, session, glueClient, glueStats, fileSystem);
    }

    private static Table createIcebergTable(TrinoFileSystem fileSystem, String tableName, String comment, boolean cacheTableMetadata)
    {
        Schema schema = new Schema(ImmutableList.of(
                Types.NestedField.optional(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "name", Types.StringType.get())));
        String tableLocation = "memory:///" + SCHEMA + "/" + tableName;
        String metadataLocation = metadataLocation(tableName);
        TableMetadata metadata = newTableMetadata(
                schema,
                PartitionSpec.unpartitioned(),
                SortOrder.unsorted(),
                tableLocation,
                ImmutableMap.of(
                        FORMAT_VERSION, "2",
                        TABLE_COMMENT, comment));

        FileIO fileIo = FILE_IO_FACTORY.create(fileSystem, false);
        TableMetadataParser.write(metadata, fileIo.newOutputFile(metadataLocation));

        TableInput input = getTableInput(
                TESTING_TYPE_MANAGER,
                tableName,
                Optional.of("owner"),
                metadata,
                tableLocation,
                metadataLocation,
                ImmutableMap.of(),
                cacheTableMetadata);

        return Table.builder()
                .databaseName(SCHEMA)
                .name(input.name())
                .owner(input.owner())
                .tableType(input.tableType())
                .storageDescriptor(input.storageDescriptor())
                .parameters(input.parameters())
                .build();
    }

    private static Table createHiveTable(String tableName)
    {
        return Table.builder()
                .databaseName(SCHEMA)
                .name(tableName)
                .tableType(EXTERNAL_TABLE.name())
                .storageDescriptor(StorageDescriptor.builder()
                        .location("memory:///" + SCHEMA + "/" + tableName)
                        .columns(Column.builder().name("col1").type("string").build())
                        .build())
                .parameters(ImmutableMap.of("EXTERNAL", "TRUE"))
                .build();
    }

    private static Table createHiveVirtualView(String viewName)
    {
        return Table.builder()
                .databaseName(SCHEMA)
                .name(viewName)
                .tableType(VIRTUAL_VIEW.name())
                .viewOriginalText("SELECT 1")
                .viewExpandedText("SELECT 1")
                .parameters(ImmutableMap.of())
                .build();
    }

    private static String metadataLocation(String tableName)
    {
        return "memory:///" + SCHEMA + "/" + tableName + "/metadata/00000-00000000-0000-0000-0000-000000000000.metadata.json";
    }

    private record TestFixture(
            IcebergMetadata metadata,
            ConnectorSession session,
            CountingGlueClient glueClient,
            GlueMetastoreStats glueStats,
            CountingTrinoFileSystem fileSystem) {}

    private static final class CountingGlueClient
            implements GlueClient
    {
        private final String databaseName;
        private final Map<String, Table> tablesByName;
        private final AtomicInteger getTablesCalls = new AtomicInteger();
        private final AtomicInteger getTableCalls = new AtomicInteger();

        private CountingGlueClient(String databaseName, List<Table> tables)
        {
            this.databaseName = requireNonNull(databaseName, "databaseName is null");
            Map<String, Table> map = new LinkedHashMap<>();
            for (Table table : tables) {
                map.put(table.name(), table);
            }
            this.tablesByName = ImmutableMap.copyOf(map);
        }

        public int getTablesCalls()
        {
            return getTablesCalls.get();
        }

        public int getTableCalls()
        {
            return getTableCalls.get();
        }

        @Override
        public GetTablesResponse getTables(GetTablesRequest request)
        {
            getTablesCalls.incrementAndGet();
            if (!databaseName.equals(request.databaseName())) {
                throw EntityNotFoundException.builder().message("Database not found: " + request.databaseName()).build();
            }
            return GetTablesResponse.builder()
                    .tableList(tablesByName.values())
                    .build();
        }

        @Override
        public GetTableResponse getTable(GetTableRequest request)
        {
            getTableCalls.incrementAndGet();
            if (!databaseName.equals(request.databaseName())) {
                throw EntityNotFoundException.builder().message("Database not found: " + request.databaseName()).build();
            }
            Table table = tablesByName.get(request.name());
            if (table == null) {
                throw EntityNotFoundException.builder().message("Table not found: " + request.name()).build();
            }
            return GetTableResponse.builder()
                    .table(table)
                    .build();
        }

        @Override
        public String serviceName()
        {
            return SERVICE_NAME;
        }

        @Override
        public void close() {}
    }

    private static final class CountingTrinoFileSystem
            implements TrinoFileSystem
    {
        private final TrinoFileSystem delegate;
        private final List<Location> readLocations = new CopyOnWriteArrayList<>();

        private CountingTrinoFileSystem(TrinoFileSystem delegate)
        {
            this.delegate = requireNonNull(delegate, "delegate is null");
        }

        public List<Location> readLocations()
        {
            return ImmutableList.copyOf(readLocations);
        }

        public void clearReads()
        {
            readLocations.clear();
        }

        @Override
        public TrinoInputFile newInputFile(Location location)
        {
            return new CountingInputFile(delegate.newInputFile(location));
        }

        @Override
        public TrinoInputFile newInputFile(Location location, long length)
        {
            return new CountingInputFile(delegate.newInputFile(location, length));
        }

        @Override
        public TrinoInputFile newInputFile(Location location, long length, Instant lastModified)
        {
            return new CountingInputFile(delegate.newInputFile(location, length, lastModified));
        }

        @Override
        public TrinoOutputFile newOutputFile(Location location)
        {
            return delegate.newOutputFile(location);
        }

        @Override
        public void deleteFile(Location location)
                throws IOException
        {
            delegate.deleteFile(location);
        }

        @Override
        public void deleteDirectory(Location location)
                throws IOException
        {
            delegate.deleteDirectory(location);
        }

        @Override
        public void renameFile(Location source, Location target)
                throws IOException
        {
            delegate.renameFile(source, target);
        }

        @Override
        public FileIterator listFiles(Location location)
                throws IOException
        {
            return delegate.listFiles(location);
        }

        @Override
        public Optional<Boolean> directoryExists(Location location)
                throws IOException
        {
            return delegate.directoryExists(location);
        }

        @Override
        public void createDirectory(Location location)
                throws IOException
        {
            delegate.createDirectory(location);
        }

        @Override
        public void renameDirectory(Location source, Location target)
                throws IOException
        {
            delegate.renameDirectory(source, target);
        }

        @Override
        public Set<Location> listDirectories(Location location)
                throws IOException
        {
            return delegate.listDirectories(location);
        }

        @Override
        public Optional<Location> createTemporaryDirectory(Location targetPath, String temporaryPrefix, String relativePrefix)
                throws IOException
        {
            return delegate.createTemporaryDirectory(targetPath, temporaryPrefix, relativePrefix);
        }

        private final class CountingInputFile
                implements TrinoInputFile
        {
            private final TrinoInputFile inputFile;

            private CountingInputFile(TrinoInputFile inputFile)
            {
                this.inputFile = requireNonNull(inputFile, "inputFile is null");
            }

            @Override
            public TrinoInput newInput()
                    throws IOException
            {
                readLocations.add(inputFile.location());
                return inputFile.newInput();
            }

            @Override
            public TrinoInputStream newStream()
                    throws IOException
            {
                readLocations.add(inputFile.location());
                return inputFile.newStream();
            }

            @Override
            public long length()
                    throws IOException
            {
                return inputFile.length();
            }

            @Override
            public Instant lastModified()
                    throws IOException
            {
                return inputFile.lastModified();
            }

            @Override
            public boolean exists()
                    throws IOException
            {
                return inputFile.exists();
            }

            @Override
            public Location location()
            {
                return inputFile.location();
            }
        }
    }
}
