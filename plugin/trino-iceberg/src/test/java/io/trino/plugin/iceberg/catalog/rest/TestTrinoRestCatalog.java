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
package io.trino.plugin.iceberg.catalog.rest;

import com.google.common.cache.Cache;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.airlift.units.Duration;
import io.trino.cache.EvictableCacheBuilder;
import io.trino.metastore.TableInfo;
import io.trino.plugin.hive.orc.OrcReaderConfig;
import io.trino.plugin.hive.orc.OrcWriterConfig;
import io.trino.plugin.hive.parquet.ParquetReaderConfig;
import io.trino.plugin.hive.parquet.ParquetWriterConfig;
import io.trino.plugin.iceberg.DefaultIcebergFileSystemFactory;
import io.trino.plugin.iceberg.IcebergConfig;
import io.trino.plugin.iceberg.IcebergSessionProperties;
import io.trino.plugin.iceberg.catalog.BaseTrinoCatalogTest;
import io.trino.plugin.iceberg.catalog.TrinoCatalog;
import io.trino.plugin.iceberg.catalog.rest.IcebergRestCatalogConfig.Security;
import io.trino.plugin.iceberg.catalog.rest.IcebergRestCatalogConfig.SessionType;
import io.trino.plugin.iceberg.encryption.IcebergEncryptionConfig;
import io.trino.plugin.iceberg.procedure.IcebergExpireSnapshotsHandle;
import io.trino.plugin.iceberg.procedure.IcebergOptimizeManifestsHandle;
import io.trino.plugin.iceberg.procedure.IcebergRollbackToSnapshotHandle;
import io.trino.plugin.iceberg.procedure.IcebergTableExecuteHandle;
import io.trino.spi.TrinoException;
import io.trino.spi.catalog.CatalogName;
import io.trino.spi.connector.CatalogSchemaTableName;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.ColumnPosition;
import io.trino.spi.connector.ConnectorMetadata;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorTableMetadata;
import io.trino.spi.connector.ConnectorViewDefinition;
import io.trino.spi.connector.ConnectorViewDefinition.ViewColumn;
import io.trino.spi.connector.ReferencingView;
import io.trino.spi.connector.RelationColumnsMetadata;
import io.trino.spi.connector.RelationCommentMetadata;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.security.ConnectorIdentity;
import io.trino.spi.security.PrincipalType;
import io.trino.spi.security.TrinoPrincipal;
import io.trino.testing.TestingConnectorSession;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.LoadContext;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.catalog.ViewCatalog;
import org.apache.iceberg.exceptions.NoSuchNamespaceException;
import org.apache.iceberg.exceptions.NoSuchViewException;
import org.apache.iceberg.exceptions.RESTException;
import org.apache.iceberg.rest.DelegatingRestSessionCatalog;
import org.apache.iceberg.rest.Endpoint;
import org.apache.iceberg.rest.HTTPRequest;
import org.apache.iceberg.rest.RESTCatalogAdapter;
import org.apache.iceberg.rest.RESTResponse;
import org.apache.iceberg.rest.RESTSessionCatalog;
import org.apache.iceberg.rest.responses.ConfigResponse;
import org.apache.iceberg.rest.responses.ErrorResponse;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.view.View;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.Test;

import java.io.Closeable;
import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.UnaryOperator;

import static io.trino.hdfs.HdfsTestUtils.HDFS_FILE_SYSTEM_FACTORY;
import static io.trino.metastore.TableInfo.ExtendedRelationType.OTHER_VIEW;
import static io.trino.plugin.iceberg.ColumnIdentity.primitiveColumnIdentity;
import static io.trino.plugin.iceberg.IcebergErrorCode.ICEBERG_CATALOG_ERROR;
import static io.trino.plugin.iceberg.IcebergFileFormat.PARQUET;
import static io.trino.plugin.iceberg.IcebergTableProperties.FILE_FORMAT_PROPERTY;
import static io.trino.plugin.iceberg.IcebergTableProperties.FORMAT_VERSION_PROPERTY;
import static io.trino.plugin.iceberg.IcebergTableProperties.LOCATION_PROPERTY;
import static io.trino.plugin.iceberg.catalog.rest.IcebergRestCatalogConfig.SessionType.NONE;
import static io.trino.plugin.iceberg.catalog.rest.IcebergRestCatalogConfig.SessionType.USER;
import static io.trino.plugin.iceberg.catalog.rest.RestCatalogTestUtils.backendCatalog;
import static io.trino.plugin.iceberg.procedure.IcebergTableProcedureId.EXPIRE_SNAPSHOTS;
import static io.trino.plugin.iceberg.procedure.IcebergTableProcedureId.OPTIMIZE_MANIFESTS;
import static io.trino.plugin.iceberg.procedure.IcebergTableProcedureId.ROLLBACK_TO_SNAPSHOT;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.StandardErrorCode.SCHEMA_NOT_EMPTY;
import static io.trino.spi.connector.RetryMode.NO_RETRIES;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static java.util.Locale.ENGLISH;
import static java.util.concurrent.TimeUnit.DAYS;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.MINUTES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.InstanceOfAssertFactories.INTEGER;

public class TestTrinoRestCatalog
        extends BaseTrinoCatalogTest
{
    @Override
    protected TrinoCatalog createTrinoCatalog(boolean useUniqueTableLocations)
            throws IOException
    {
        return createTrinoRestCatalog(useUniqueTableLocations, ImmutableMap.of());
    }

    @Override
    protected void createNamespaceWithProperties(TrinoCatalog catalog, String namespace, Map<String, String> properties)
    {
        catalog.createNamespace(
                SESSION,
                namespace,
                ImmutableMap.copyOf(properties),
                new TrinoPrincipal(PrincipalType.USER, SESSION.getUser()));
    }

    private static TrinoRestCatalog createTrinoRestCatalog(boolean useUniqueTableLocations, Map<String, String> properties)
            throws IOException
    {
        Path warehouseLocation = Files.createTempDirectory(null);

        String catalogName = "iceberg_rest";
        RESTSessionCatalog restSessionCatalog = DelegatingRestSessionCatalog
                .builder()
                .delegate(backendCatalog(warehouseLocation))
                .build();

        restSessionCatalog.initialize(catalogName, properties);

        return createTrinoRestCatalog(useUniqueTableLocations, restSessionCatalog, false, false);
    }

    private static TrinoRestCatalog createTrinoRestCatalog(
            boolean useUniqueTableLocations,
            RESTSessionCatalog restSessionCatalog,
            boolean nestedNamespaceEnabled,
            boolean caseInsensitiveNameMatching)
    {
        return createTrinoRestCatalog(
                useUniqueTableLocations,
                restSessionCatalog,
                nestedNamespaceEnabled,
                caseInsensitiveNameMatching,
                NONE,
                Optional.empty(),
                Optional.empty());
    }

    private static TrinoRestCatalog createTrinoRestCatalog(
            boolean useUniqueTableLocations,
            RESTSessionCatalog restSessionCatalog,
            boolean nestedNamespaceEnabled,
            boolean caseInsensitiveNameMatching,
            SessionType sessionType,
            Optional<Cache<NamespaceListingKey, List<TableIdentifier>>> namespaceTableListingCache,
            Optional<Cache<NamespaceListingKey, List<TableIdentifier>>> namespaceViewListingCache)
    {
        return createTrinoRestCatalog(
                useUniqueTableLocations,
                restSessionCatalog,
                nestedNamespaceEnabled,
                caseInsensitiveNameMatching,
                sessionType,
                namespaceTableListingCache,
                namespaceViewListingCache,
                true);
    }

    private static TrinoRestCatalog createTrinoRestCatalog(
            boolean useUniqueTableLocations,
            RESTSessionCatalog restSessionCatalog,
            boolean nestedNamespaceEnabled,
            boolean caseInsensitiveNameMatching,
            SessionType sessionType,
            Optional<Cache<NamespaceListingKey, List<TableIdentifier>>> namespaceTableListingCache,
            Optional<Cache<NamespaceListingKey, List<TableIdentifier>>> namespaceViewListingCache,
            boolean viewEndpointsEnabled)
    {
        return createTrinoRestCatalog(
                useUniqueTableLocations,
                restSessionCatalog,
                nestedNamespaceEnabled,
                caseInsensitiveNameMatching,
                sessionType,
                namespaceTableListingCache,
                namespaceViewListingCache,
                viewEndpointsEnabled,
                true,
                false);
    }

    private static TrinoRestCatalog createTrinoRestCatalog(
            boolean useUniqueTableLocations,
            RESTSessionCatalog restSessionCatalog,
            boolean nestedNamespaceEnabled,
            boolean caseInsensitiveNameMatching,
            SessionType sessionType,
            Optional<Cache<NamespaceListingKey, List<TableIdentifier>>> namespaceTableListingCache,
            Optional<Cache<NamespaceListingKey, List<TableIdentifier>>> namespaceViewListingCache,
            boolean referencedByEnabled,
            boolean referencedByAllowIncompleteChain)
    {
        return createTrinoRestCatalog(
                useUniqueTableLocations,
                restSessionCatalog,
                nestedNamespaceEnabled,
                caseInsensitiveNameMatching,
                sessionType,
                namespaceTableListingCache,
                namespaceViewListingCache,
                true,
                referencedByEnabled,
                referencedByAllowIncompleteChain);
    }

    private static TrinoRestCatalog createTrinoRestCatalog(
            boolean useUniqueTableLocations,
            RESTSessionCatalog restSessionCatalog,
            boolean nestedNamespaceEnabled,
            boolean caseInsensitiveNameMatching,
            SessionType sessionType,
            Optional<Cache<NamespaceListingKey, List<TableIdentifier>>> namespaceTableListingCache,
            Optional<Cache<NamespaceListingKey, List<TableIdentifier>>> namespaceViewListingCache,
            boolean viewEndpointsEnabled,
            boolean referencedByEnabled,
            boolean referencedByAllowIncompleteChain)
    {
        String catalogName = "iceberg_rest";
        return new TrinoRestCatalog(
                new DefaultIcebergFileSystemFactory(HDFS_FILE_SYSTEM_FACTORY),
                restSessionCatalog,
                new CatalogName(catalogName),
                Security.NONE,
                sessionType,
                ImmutableMap.of(),
                nestedNamespaceEnabled,
                "test",
                TESTING_TYPE_MANAGER,
                useUniqueTableLocations,
                caseInsensitiveNameMatching,
                EvictableCacheBuilder.newBuilder().expireAfterWrite(1000, MILLISECONDS).shareNothingWhenDisabled().build(),
                EvictableCacheBuilder.newBuilder().expireAfterWrite(1000, MILLISECONDS).shareNothingWhenDisabled().build(),
                namespaceTableListingCache,
                namespaceViewListingCache,
                viewEndpointsEnabled,
                false,
                referencedByEnabled,
                referencedByAllowIncompleteChain);
    }

    private static Cache<NamespaceListingKey, List<TableIdentifier>> createNamespaceListingCache()
    {
        return EvictableCacheBuilder.newBuilder()
                .expireAfterWrite(1, MINUTES)
                .maximumWeight(10_000)
                .<NamespaceListingKey, List<TableIdentifier>>weigher((_, identifiers) -> identifiers.size() + 1)
                .shareNothingWhenDisabled()
                .build();
    }

    /**
     * Delegating catalog that counts single-argument invocations for the methods in {@code counters},
     * so tests can assert on the REST-layer traffic actually reaching the backend.
     */
    private Catalog countingBackend(Catalog backend, Map<String, AtomicInteger> counters)
    {
        return (Catalog) Proxy.newProxyInstance(
                getClass().getClassLoader(),
                new Class<?>[] {Catalog.class, SupportsNamespaces.class, ViewCatalog.class, Closeable.class},
                (_, method, args) -> {
                    AtomicInteger counter = counters.get(method.getName());
                    if (counter != null && args != null && args.length == 1) {
                        counter.incrementAndGet();
                    }
                    try {
                        return method.invoke(backend, args);
                    }
                    catch (InvocationTargetException e) {
                        throw e.getCause();
                    }
                });
    }

    private Catalog countingBackend(Catalog backend, String methodName, AtomicInteger counter)
    {
        return countingBackend(backend, ImmutableMap.of(methodName, counter));
    }

    @Test
    @Override
    public void testNonLowercaseNamespace()
            throws Exception
    {
        TrinoCatalog catalog = createTrinoCatalog(false);

        String namespace = "testNonLowercaseNamespace" + randomNameSuffix();
        String schema = namespace.toLowerCase(ENGLISH);

        catalog.createNamespace(SESSION, namespace, defaultNamespaceProperties(namespace), new TrinoPrincipal(PrincipalType.USER, SESSION.getUser()));
        try {
            assertThat(catalog.namespaceExists(SESSION, namespace)).as("catalog.namespaceExists(namespace)")
                    .isTrue();
            assertThat(catalog.namespaceExists(SESSION, schema)).as("catalog.namespaceExists(schema)")
                    .isFalse();
            assertThat(catalog.listNamespaces(SESSION)).as("catalog.listNamespaces")
                    // Catalog listNamespaces may be used as a default implementation for ConnectorMetadata.schemaExists
                    .doesNotContain(schema)
                    .contains(namespace);

            // Test with IcebergMetadata, should the ConnectorMetadata implementation behavior depend on that class
            ConnectorMetadata icebergMetadata = createIcebergMetadata(catalog);
            assertThat(icebergMetadata.schemaExists(SESSION, namespace)).as("icebergMetadata.schemaExists(namespace)")
                    .isTrue();
            assertThat(icebergMetadata.schemaExists(SESSION, schema)).as("icebergMetadata.schemaExists(schema)")
                    .isFalse();
            assertThat(icebergMetadata.listSchemaNames(SESSION)).as("icebergMetadata.listSchemaNames")
                    .doesNotContain(schema)
                    .contains(namespace);
        }
        finally {
            catalog.dropNamespace(SESSION, namespace);
        }
    }

    @Test
    public void testUnsupportedViewEndpoints()
            throws IOException
    {
        try (RESTSessionCatalog restSessionCatalog = restCatalogWithEndpoints(ImmutableList.of(Endpoint.V1_LOAD_NAMESPACE))) {
            TrinoRestCatalog catalog = createTrinoRestCatalog(false, restSessionCatalog, false, false);
            SchemaTableName viewName = new SchemaTableName("test", "test_view");
            ConnectorViewDefinition definition = viewDefinition("SELECT 1 AS c", new ViewColumn("c", BIGINT.getTypeId(), Optional.empty()));

            assertUnsupportedOperation(() -> catalog.createView(SESSION, viewName, definition, ImmutableMap.of(), false), Endpoint.V1_CREATE_VIEW);
            assertUnsupportedOperation(() -> catalog.createView(SESSION, viewName, definition, ImmutableMap.of(), true), Endpoint.V1_CREATE_VIEW);
            assertUnsupportedOperation(() -> catalog.dropView(SESSION, viewName), Endpoint.V1_DELETE_VIEW);
            assertUnsupportedOperation(() -> catalog.renameView(SESSION, viewName, new SchemaTableName("test", "renamed_view")), Endpoint.V1_RENAME_VIEW);

            assertThat(catalog.getView(SESSION, viewName)).isEmpty();
            assertThat(catalog.listViews(SESSION, Optional.of("test"))).isEmpty();
            assertThat(catalog.getViews(SESSION, Optional.of("test"))).isEmpty();
        }
    }

    @Test
    public void testGetViewsSkipsRestCallWhenViewEndpointsDisabled()
            throws IOException
    {
        Path warehouseLocation = Files.createTempDirectory(null);
        warehouseLocation.toFile().deleteOnExit();

        Catalog backend = backendCatalog(warehouseLocation);
        AtomicInteger listViewsCount = new AtomicInteger();

        try (RESTSessionCatalog restSessionCatalog = DelegatingRestSessionCatalog.builder()
                .delegate(countingBackend(backend, "listViews", listViewsCount))
                .build()) {
            restSessionCatalog.initialize("iceberg_rest", ImmutableMap.of());
            TrinoRestCatalog catalog = createTrinoRestCatalog(false, restSessionCatalog, false, false, NONE, Optional.empty(), Optional.empty(), false);

            String schema = "disabled_views_" + randomNameSuffix();
            catalog.createNamespace(SESSION, schema, ImmutableMap.of(), new TrinoPrincipal(PrincipalType.USER, SESSION.getUser()));
            try {
                listViewsCount.set(0);
                assertThat(catalog.getViews(SESSION, Optional.of(schema))).isEmpty();
                assertThat(listViewsCount.get()).isEqualTo(0);
            }
            finally {
                catalog.dropNamespace(SESSION, schema);
            }
        }
    }

    @Test
    public void testRelationListingListsTablesAndViewsOnce()
            throws IOException
    {
        Path warehouseLocation = Files.createTempDirectory(null);
        warehouseLocation.toFile().deleteOnExit();

        Catalog backend = backendCatalog(warehouseLocation);
        AtomicInteger listTablesCount = new AtomicInteger();
        AtomicInteger listViewsCount = new AtomicInteger();
        AtomicInteger loadTableCount = new AtomicInteger();
        AtomicInteger loadViewCount = new AtomicInteger();

        try (RESTSessionCatalog restSessionCatalog = DelegatingRestSessionCatalog.builder()
                .delegate(countingBackend(backend, ImmutableMap.of(
                        "listTables", listTablesCount,
                        "listViews", listViewsCount,
                        "loadTable", loadTableCount,
                        "loadView", loadViewCount)))
                .build()) {
            restSessionCatalog.initialize("iceberg_rest", ImmutableMap.of());
            TrinoRestCatalog catalog = createTrinoRestCatalog(false, restSessionCatalog, false, false);

            String schema = "rest_relation_listing_" + randomNameSuffix();
            catalog.createNamespace(SESSION, schema, ImmutableMap.of(), new TrinoPrincipal(PrincipalType.USER, SESSION.getUser()));
            try {
                Schema tableSchema = new Schema(Types.NestedField.required(1, "c", Types.LongType.get()));
                for (int i = 0; i < 4; i++) {
                    backend.buildTable(TableIdentifier.of(schema, "table_" + i), tableSchema)
                            .withProperty("comment", "table comment " + i)
                            .create();
                }
                for (int i = 0; i < 2; i++) {
                    catalog.createView(
                            SESSION,
                            new SchemaTableName(schema, "view_" + i),
                            new ConnectorViewDefinition(
                                    "SELECT 1 AS c",
                                    Optional.empty(),
                                    Optional.empty(),
                                    ImmutableList.of(new ViewColumn("c", BIGINT.getTypeId(), Optional.empty())),
                                    Optional.of("view comment " + i),
                                    Optional.of(SESSION.getUser()),
                                    false,
                                    ImmutableList.of()),
                            ImmutableMap.of(),
                            false);
                }

                // Fresh catalog instance so tableCache is cold
                TrinoRestCatalog freshCatalog = createTrinoRestCatalog(false, restSessionCatalog, false, false);
                ConnectorMetadata metadata = createIcebergMetadata(freshCatalog);

                listTablesCount.set(0);
                listViewsCount.set(0);
                loadTableCount.set(0);
                loadViewCount.set(0);

                List<RelationColumnsMetadata> columns = ImmutableList.copyOf(metadata.streamRelationColumns(SESSION, Optional.of(schema), UnaryOperator.identity()));
                assertThat(columns).hasSize(6);
                assertThat(columns.stream().filter(c -> c.tableColumns().isPresent())).hasSize(4);
                assertThat(columns.stream().filter(c -> c.viewColumns().isPresent())).hasSize(2);
                assertThat(listTablesCount.get()).isEqualTo(1);
                assertThat(listViewsCount.get()).isEqualTo(1);
                assertThat(loadTableCount.get()).isEqualTo(4);
                assertThat(loadViewCount.get()).isEqualTo(2);

                // Selective filter on a fresh catalog instance loads only the single allowed table
                TrinoRestCatalog filteredCatalog = createTrinoRestCatalog(false, restSessionCatalog, false, false);
                ConnectorMetadata filteredMetadata = createIcebergMetadata(filteredCatalog);
                SchemaTableName allowedTable = new SchemaTableName(schema, "table_0");

                listTablesCount.set(0);
                listViewsCount.set(0);
                loadTableCount.set(0);
                loadViewCount.set(0);

                List<RelationColumnsMetadata> filteredColumns = ImmutableList.copyOf(
                        filteredMetadata.streamRelationColumns(SESSION, Optional.of(schema), _ -> ImmutableSet.of(allowedTable)));
                assertThat(filteredColumns).extracting(RelationColumnsMetadata::name).containsExactly(allowedTable);
                assertThat(listTablesCount.get()).isEqualTo(1);
                assertThat(listViewsCount.get()).isEqualTo(1);
                assertThat(loadTableCount.get()).isEqualTo(1);
                assertThat(loadViewCount.get()).isEqualTo(0);

                // streamRelationComments on a fresh catalog instance also lists once and resolves both table and view comments
                TrinoRestCatalog commentsCatalog = createTrinoRestCatalog(false, restSessionCatalog, false, false);
                ConnectorMetadata commentsMetadata = createIcebergMetadata(commentsCatalog);

                listTablesCount.set(0);
                listViewsCount.set(0);
                loadTableCount.set(0);
                loadViewCount.set(0);

                List<RelationCommentMetadata> comments = ImmutableList.copyOf(commentsMetadata.streamRelationComments(SESSION, Optional.of(schema), UnaryOperator.identity()));
                assertThat(comments).containsExactlyInAnyOrder(
                        RelationCommentMetadata.forRelation(new SchemaTableName(schema, "table_0"), Optional.of("table comment 0")),
                        RelationCommentMetadata.forRelation(new SchemaTableName(schema, "table_1"), Optional.of("table comment 1")),
                        RelationCommentMetadata.forRelation(new SchemaTableName(schema, "table_2"), Optional.of("table comment 2")),
                        RelationCommentMetadata.forRelation(new SchemaTableName(schema, "table_3"), Optional.of("table comment 3")),
                        RelationCommentMetadata.forRelation(new SchemaTableName(schema, "view_0"), Optional.of("view comment 0")),
                        RelationCommentMetadata.forRelation(new SchemaTableName(schema, "view_1"), Optional.of("view comment 1")));
                assertThat(listTablesCount.get()).isEqualTo(1);
                assertThat(listViewsCount.get()).isEqualTo(1);
                assertThat(loadTableCount.get()).isEqualTo(4);
                assertThat(loadViewCount.get()).isEqualTo(2);
            }
            finally {
                for (int i = 0; i < 2; i++) {
                    catalog.dropView(SESSION, new SchemaTableName(schema, "view_" + i));
                }
                for (int i = 0; i < 4; i++) {
                    catalog.dropTable(SESSION, new SchemaTableName(schema, "table_" + i));
                }
                catalog.dropNamespace(SESSION, schema);
            }
        }
    }

    @Test
    public void testUnsupportedTableEndpoints()
            throws IOException
    {
        try (RESTSessionCatalog restSessionCatalog = restCatalogWithEndpoints(ImmutableList.of(Endpoint.V1_LOAD_NAMESPACE))) {
            TrinoRestCatalog catalog = createTrinoRestCatalog(false, restSessionCatalog, false, false);
            SchemaTableName tableName = new SchemaTableName("test", "test_table");
            Schema schema = new Schema(Types.NestedField.required(1, "c", Types.LongType.get()));
            TableMetadata metadata = TableMetadata.newTableMetadata(schema, PartitionSpec.unpartitioned(), "file:///unused", ImmutableMap.of());

            assertUnsupportedOperation(() -> catalog.registerTable(SESSION, tableName, metadata), Endpoint.V1_REGISTER_TABLE);
            assertUnsupportedOperation(() -> catalog.unregisterTable(SESSION, tableName), Endpoint.V1_DELETE_TABLE);
            assertUnsupportedOperation(() -> catalog.dropTable(SESSION, tableName), Endpoint.V1_DELETE_TABLE);
            assertUnsupportedOperation(() -> catalog.renameTable(SESSION, tableName, new SchemaTableName("test", "renamed_table")), Endpoint.V1_RENAME_TABLE);
            assertUnsupportedOperation(
                    () -> catalog.newCreateTableTransaction(SESSION, tableName, schema, PartitionSpec.unpartitioned(), SortOrder.unsorted(), Optional.of("file:///unused"), ImmutableMap.of()),
                    Endpoint.V1_CREATE_TABLE);
            assertUnsupportedOperation(
                    () -> catalog.newCreateOrReplaceTableTransaction(SESSION, tableName, schema, PartitionSpec.unpartitioned(), SortOrder.unsorted(), "file:///unused", ImmutableMap.of()),
                    Endpoint.V1_UPDATE_TABLE);
        }
    }

    @Test
    public void testUnsupportedCreateTableCommitEndpoint()
            throws IOException
    {
        try (RESTSessionCatalog restSessionCatalog = restCatalogWithEndpoints(ImmutableList.of(Endpoint.V1_LOAD_NAMESPACE, Endpoint.V1_CREATE_TABLE))) {
            TrinoRestCatalog catalog = createTrinoRestCatalog(false, restSessionCatalog, false, false);
            ConnectorMetadata metadata = createIcebergMetadata(catalog, new DefaultIcebergFileSystemFactory(HDFS_FILE_SYSTEM_FACTORY));
            ConnectorTableMetadata tableMetadata = new ConnectorTableMetadata(
                    new SchemaTableName("test", "test_table"),
                    ImmutableList.of(new ColumnMetadata("c", BIGINT)),
                    ImmutableMap.of(
                            FILE_FORMAT_PROPERTY, PARQUET,
                            FORMAT_VERSION_PROPERTY, 2,
                            LOCATION_PROPERTY, Files.createTempDirectory(null).toUri().toString()));
            var handle = metadata.beginCreateTable(SESSION, tableMetadata, Optional.empty(), NO_RETRIES, false);

            assertTrinoExceptionThrownBy(() -> metadata.finishCreateTable(SESSION, handle, ImmutableList.of(), ImmutableList.of()))
                    .hasErrorCode(NOT_SUPPORTED)
                    .hasMessageContaining(Endpoint.V1_UPDATE_TABLE.toString())
                    .hasCauseInstanceOf(UnsupportedOperationException.class);
        }
    }

    @Test
    public void testUnsupportedNamespaceEndpoints()
            throws IOException
    {
        try (RESTSessionCatalog restSessionCatalog = restCatalogWithEndpoints(ImmutableList.of(Endpoint.V1_LIST_NAMESPACES))) {
            TrinoRestCatalog catalog = createTrinoRestCatalog(false, restSessionCatalog, false, false);

            assertUnsupportedOperation(
                    () -> catalog.createNamespace(SESSION, "new_namespace", ImmutableMap.of(), new TrinoPrincipal(PrincipalType.USER, SESSION.getUser())),
                    Endpoint.V1_CREATE_NAMESPACE);
            assertUnsupportedOperation(() -> catalog.dropNamespace(SESSION, "test"), Endpoint.V1_DELETE_NAMESPACE);
            assertUnsupportedOperation(() -> catalog.loadNamespaceMetadata(SESSION, "test"), Endpoint.V1_LOAD_NAMESPACE);
            assertUnsupportedOperation(() -> catalog.namespaceExists(SESSION, "test"), Endpoint.V1_LOAD_NAMESPACE);
        }
    }

    @Test
    public void testUnsupportedUpdateEndpoints()
            throws IOException
    {
        Catalog backend = backendCatalog(Files.createTempDirectory(null));
        Namespace namespace = Namespace.of("test");
        ((SupportsNamespaces) backend).createNamespace(namespace);
        Schema schema = new Schema(Types.NestedField.required(1, "c", Types.LongType.get()));
        backend.buildTable(TableIdentifier.of(namespace, "test_table"), schema).create();
        ((ViewCatalog) backend).buildView(TableIdentifier.of(namespace, "test_view"))
                .withSchema(schema)
                .withQuery("trino", "SELECT 1 AS c")
                .withDefaultNamespace(namespace)
                .create();

        try (RESTSessionCatalog restSessionCatalog = restCatalogWithEndpoints(backend, ImmutableList.of(Endpoint.V1_LOAD_NAMESPACE, Endpoint.V1_LOAD_TABLE, Endpoint.V1_LOAD_VIEW))) {
            TrinoRestCatalog catalog = createTrinoRestCatalog(false, restSessionCatalog, false, false);
            SchemaTableName viewName = new SchemaTableName("test", "test_view");
            SchemaTableName tableName = new SchemaTableName("test", "test_table");
            ConnectorViewDefinition definition = viewDefinition("SELECT 2 AS c", new ViewColumn("c", BIGINT.getTypeId(), Optional.empty()));

            assertUnsupportedOperation(() -> catalog.createView(SESSION, viewName, definition, ImmutableMap.of(), true), Endpoint.V1_UPDATE_VIEW);
            assertUnsupportedOperation(() -> catalog.updateViewComment(SESSION, viewName, Optional.of("comment")), Endpoint.V1_UPDATE_VIEW);
            assertUnsupportedOperation(() -> catalog.updateViewColumnComment(SESSION, viewName, "c", Optional.of("comment")), Endpoint.V1_UPDATE_VIEW);
            assertUnsupportedOperation(() -> catalog.updateTableComment(SESSION, tableName, Optional.of("comment")), Endpoint.V1_UPDATE_TABLE);
            assertUnsupportedOperation(() -> catalog.updateColumnComment(SESSION, tableName, primitiveColumnIdentity(1, "c"), Optional.of("comment")), Endpoint.V1_UPDATE_TABLE);

            ConnectorMetadata metadata = createIcebergMetadata(catalog);
            var tableHandle = metadata.getTableHandle(SESSION, tableName, Optional.empty(), Optional.empty(), ImmutableList.of());
            var columnHandle = metadata.getColumnHandles(SESSION, tableHandle).get("c");
            assertUnsupportedOperation(() -> metadata.setTableComment(SESSION, tableHandle, Optional.of("comment")), Endpoint.V1_UPDATE_TABLE);
            assertUnsupportedOperation(() -> metadata.setColumnComment(SESSION, tableHandle, columnHandle, Optional.of("comment")), Endpoint.V1_UPDATE_TABLE);
            assertUnsupportedOperation(() -> metadata.setViewComment(SESSION, viewName, Optional.of("comment")), Endpoint.V1_UPDATE_VIEW);
            assertUnsupportedOperation(() -> metadata.setViewColumnComment(SESSION, viewName, "c", Optional.of("comment")), Endpoint.V1_UPDATE_VIEW);
        }
    }

    @Test
    public void testDropNonEmptyNamespace()
            throws IOException
    {
        Catalog backend = backendCatalog(Files.createTempDirectory(null));
        Namespace namespace = Namespace.of("test");
        ((SupportsNamespaces) backend).createNamespace(namespace);
        backend.buildTable(TableIdentifier.of(namespace, "test_table"), new Schema(Types.NestedField.required(1, "c", Types.LongType.get()))).create();

        try (RESTSessionCatalog restSessionCatalog = restCatalogWithEndpoints(backend, ImmutableList.of(Endpoint.V1_DELETE_NAMESPACE))) {
            TrinoRestCatalog catalog = createTrinoRestCatalog(false, restSessionCatalog, false, false);
            assertTrinoExceptionThrownBy(() -> catalog.dropNamespace(SESSION, "test"))
                    .hasErrorCode(SCHEMA_NOT_EMPTY);
        }
    }

    @Test
    public void testUnsupportedColumnUpdateEndpoint()
            throws IOException
    {
        Catalog backend = backendCatalog(Files.createTempDirectory(null));
        Namespace namespace = Namespace.of("test");
        ((SupportsNamespaces) backend).createNamespace(namespace);
        Schema schema = new Schema(
                Types.NestedField.required(1, "c", Types.IntegerType.get()),
                Types.NestedField.optional(2, "r", Types.StructType.of(
                        Types.NestedField.optional(3, "x", Types.IntegerType.get()),
                        Types.NestedField.optional(4, "y", Types.IntegerType.get()))));
        backend.buildTable(TableIdentifier.of(namespace, "test_table"), schema)
                .withProperty("format-version", "3")
                .create();

        try (RESTSessionCatalog restSessionCatalog = restCatalogWithEndpoints(backend, ImmutableList.of(Endpoint.V1_LOAD_NAMESPACE, Endpoint.V1_LOAD_TABLE))) {
            TrinoRestCatalog catalog = createTrinoRestCatalog(false, restSessionCatalog, false, false);
            ConnectorMetadata metadata = createIcebergMetadata(catalog);
            var tableHandle = metadata.getTableHandle(SESSION, new SchemaTableName("test", "test_table"), Optional.empty(), Optional.empty(), ImmutableList.of());
            var columns = metadata.getColumnHandles(SESSION, tableHandle);
            var columnHandle = columns.get("c");

            assertUnsupportedOperation(() -> metadata.addColumn(SESSION, tableHandle, new ColumnMetadata("new_column", BIGINT), new ColumnPosition.Last()), Endpoint.V1_UPDATE_TABLE);
            assertUnsupportedOperation(() -> metadata.dropColumn(SESSION, tableHandle, columnHandle), Endpoint.V1_UPDATE_TABLE);
            assertUnsupportedOperation(() -> metadata.renameColumn(SESSION, tableHandle, columnHandle, "renamed_column"), Endpoint.V1_UPDATE_TABLE);
            assertUnsupportedOperation(() -> metadata.setColumnType(SESSION, tableHandle, columnHandle, BIGINT), Endpoint.V1_UPDATE_TABLE);
            assertUnsupportedOperation(() -> metadata.dropNotNullConstraint(SESSION, tableHandle, columnHandle), Endpoint.V1_UPDATE_TABLE);
            assertUnsupportedOperation(() -> metadata.setDefaultValue(SESSION, tableHandle, columnHandle, "1"), Endpoint.V1_UPDATE_TABLE);
            assertUnsupportedOperation(() -> metadata.dropDefaultValue(SESSION, tableHandle, columnHandle), Endpoint.V1_UPDATE_TABLE);
            assertUnsupportedOperation(() -> metadata.addField(SESSION, tableHandle, ImmutableList.of("r"), "z", BIGINT, false), Endpoint.V1_UPDATE_TABLE);
            assertUnsupportedOperation(() -> metadata.dropField(SESSION, tableHandle, columns.get("r"), ImmutableList.of("x")), Endpoint.V1_UPDATE_TABLE);
            assertUnsupportedOperation(() -> metadata.renameField(SESSION, tableHandle, ImmutableList.of("r", "x"), "renamed_field"), Endpoint.V1_UPDATE_TABLE);
            assertUnsupportedOperation(() -> metadata.setFieldType(SESSION, tableHandle, ImmutableList.of("r", "x"), BIGINT), Endpoint.V1_UPDATE_TABLE);
        }
    }

    @Test
    public void testUnsupportedSnapshotUpdateEndpoint()
            throws IOException
    {
        Catalog backend = backendCatalog(Files.createTempDirectory(null));
        Namespace namespace = Namespace.of("test");
        ((SupportsNamespaces) backend).createNamespace(namespace);
        var table = backend.buildTable(TableIdentifier.of(namespace, "test_table"), new Schema(Types.NestedField.required(1, "c", Types.LongType.get()))).create();
        table.newAppend().appendFile(dataFile(table.location() + "/data/file1.parquet")).commit();
        long snapshotId = table.currentSnapshot().snapshotId();
        table.newAppend().appendFile(dataFile(table.location() + "/data/file2.parquet")).commit();

        try (RESTSessionCatalog restSessionCatalog = restCatalogWithEndpoints(backend, ImmutableList.of(Endpoint.V1_LOAD_NAMESPACE, Endpoint.V1_LOAD_TABLE))) {
            ConnectorMetadata metadata = createIcebergMetadata(createTrinoRestCatalog(false, restSessionCatalog, false, false));
            SchemaTableName tableName = new SchemaTableName("test", "test_table");
            var rollbackHandle = new IcebergTableExecuteHandle(tableName, ROLLBACK_TO_SNAPSHOT, new IcebergRollbackToSnapshotHandle(snapshotId), table.location());
            assertUnsupportedOperation(() -> metadata.executeTableExecute(SESSION, rollbackHandle), Endpoint.V1_UPDATE_TABLE);
            var expireHandle = new IcebergTableExecuteHandle(tableName, EXPIRE_SNAPSHOTS, new IcebergExpireSnapshotsHandle(new Duration(7, DAYS), 1, false), table.location());
            assertUnsupportedOperation(() -> metadata.executeTableExecute(SESSION, expireHandle), Endpoint.V1_UPDATE_TABLE);
            var optimizeManifestsHandle = new IcebergTableExecuteHandle(tableName, OPTIMIZE_MANIFESTS, new IcebergOptimizeManifestsHandle(), table.location());
            assertUnsupportedOperation(() -> metadata.executeTableExecute(SESSION, optimizeManifestsHandle), Endpoint.V1_UPDATE_TABLE);
            var tableHandle = metadata.getTableHandle(SESSION, tableName, Optional.empty(), Optional.empty(), ImmutableList.of());
            assertUnsupportedOperation(() -> metadata.truncateTable(SESSION, tableHandle), Endpoint.V1_UPDATE_TABLE);
            assertUnsupportedOperation(() -> metadata.executeDelete(SESSION, tableHandle), Endpoint.V1_UPDATE_TABLE);
        }
    }

    private static DataFile dataFile(String path)
    {
        return DataFiles.builder(PartitionSpec.unpartitioned())
                .withPath(path)
                .withFormat(FileFormat.PARQUET)
                .withFileSizeInBytes(10)
                .withRecordCount(1)
                .build();
    }

    private static RESTSessionCatalog restCatalogWithEndpoints(List<Endpoint> endpoints)
            throws IOException
    {
        Catalog backend = backendCatalog(Files.createTempDirectory(null));
        ((SupportsNamespaces) backend).createNamespace(Namespace.of("test"));
        return restCatalogWithEndpoints(backend, endpoints);
    }

    private static RESTSessionCatalog restCatalogWithEndpoints(Catalog backend, List<Endpoint> endpoints)
    {
        RESTSessionCatalog restSessionCatalog = new RESTSessionCatalog(
                _ -> new RESTCatalogAdapter(backend)
                {
                    @Override
                    protected <T extends RESTResponse> T execute(HTTPRequest request, Class<T> responseType, Consumer<ErrorResponse> errorHandler, Consumer<Map<String, String>> responseHeaders)
                    {
                        if (responseType == ConfigResponse.class) {
                            return responseType.cast(ConfigResponse.builder().withEndpoints(endpoints).build());
                        }
                        return super.execute(request, responseType, errorHandler, responseHeaders);
                    }
                },
                null)
        {
            @Override
            public void close()
                    throws IOException
            {
                try {
                    super.close();
                }
                finally {
                    if (backend instanceof Closeable closeable) {
                        closeable.close();
                    }
                }
            }
        };
        restSessionCatalog.initialize("iceberg_rest", ImmutableMap.of());
        return restSessionCatalog;
    }

    private static void assertUnsupportedOperation(Runnable operation, Endpoint endpoint)
    {
        assertTrinoExceptionThrownBy(operation::run)
                .hasErrorCode(NOT_SUPPORTED)
                .hasMessageContaining("does not support")
                .hasMessageContaining(endpoint.toString())
                .hasCauseInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    public void testPrefix()
            throws Exception
    {
        TrinoCatalog catalog = createTrinoRestCatalog(false, ImmutableMap.of("prefix", "dev"));

        String namespace = "testPrefixNamespace" + randomNameSuffix();

        assertTrinoExceptionThrownBy(() ->
                catalog.createNamespace(
                        SESSION,
                        namespace,
                        defaultNamespaceProperties(namespace),
                        new TrinoPrincipal(PrincipalType.USER, SESSION.getUser())))
                .hasErrorCode(ICEBERG_CATALOG_ERROR)
                .hasMessageContaining("Failed to create namespace")
                .cause()
                .as("should fail as the prefix dev is not implemented for the current endpoint")
                .hasMessageContaining("Malformed request: No route for request: POST v1/dev/namespaces");
    }

    @Test
    public void testNestedListNamespacesIgnoresNamespaceDeletedDuringRecursiveListing()
    {
        TrinoCatalog catalog = createTrinoRestCatalog(false, new NamespaceDeletedDuringRecursiveListingCatalog(), true, false);

        assertThat(catalog.listNamespaces(SESSION))
                .containsExactly("ExIsTiNg", "ExIsTiNg.child");
    }

    @Test
    public void testCaseInsensitiveNamespaceLookupIgnoresNamespaceDeletedDuringRecursiveListing()
    {
        TrinoCatalog catalog = createTrinoRestCatalog(false, new NamespaceDeletedDuringRecursiveListingCatalog(), false, true);

        assertThat(catalog.namespaceExists(SESSION, "existing")).isTrue();
    }

    @Test
    public void testNestedListNamespacesReusesSessionContext()
    {
        Map<String, Integer> sessionIdCounts = new ConcurrentHashMap<>();
        RESTSessionCatalog restSessionCatalog = new NamespaceDeletedDuringRecursiveListingCatalog()
        {
            @Override
            public List<Namespace> listNamespaces(SessionContext context, Namespace namespace)
            {
                sessionIdCounts.merge(context.sessionId(), 1, Integer::sum);
                return super.listNamespaces(context, namespace);
            }
        };

        TrinoRestCatalog catalog = createTrinoRestCatalog(false, restSessionCatalog, true, false);

        catalog.listNamespaces(SESSION);

        assertThat(sessionIdCounts.values()).singleElement(INTEGER).isGreaterThan(1);
    }

    @Test
    public void testNestedListNamespacesPropagatesRecursiveRestFailures()
    {
        RESTSessionCatalog restSessionCatalog = new RESTSessionCatalog()
        {
            @Override
            public List<Namespace> listNamespaces(SessionContext context, Namespace namespace)
            {
                if (namespace.isEmpty()) {
                    return List.of(Namespace.of("failing"));
                }
                throw new RESTException("catalog failure");
            }
        };
        TrinoCatalog catalog = createTrinoRestCatalog(false, restSessionCatalog, true, false);

        assertThatThrownBy(() -> catalog.listNamespaces(SESSION))
                .isInstanceOf(TrinoException.class)
                .hasMessage("Failed to list namespaces")
                .cause()
                .isInstanceOf(RESTException.class)
                .hasMessage("catalog failure");
    }

    @Test
    public void testLoadTableSendsOnlyViewsOfThisCatalog()
    {
        RecordingLoadContextCatalog restSessionCatalog = new RecordingLoadContextCatalog();
        TrinoRestCatalog catalog = createTrinoRestCatalog(false, restSessionCatalog, false, false);

        catalog.loadTable(SESSION, new SchemaTableName("schema", "table"), List.of(
                new ReferencingView(new CatalogSchemaTableName("iceberg_rest", "schema", "outer_view"), false),
                new ReferencingView(new CatalogSchemaTableName("other_catalog", "schema", "foreign_view"), true),
                new ReferencingView(new CatalogSchemaTableName("iceberg_rest", "schema", "inner_view"), false)));

        assertThat(restSessionCatalog.referencedByOfLoads())
                .containsExactly(List.of(TableIdentifier.of("schema", "outer_view"), TableIdentifier.of("schema", "inner_view")));
    }

    @Test
    public void testDirectLoadTableIsServedFromTableCache()
    {
        RecordingLoadContextCatalog restSessionCatalog = new RecordingLoadContextCatalog();
        TrinoRestCatalog catalog = createTrinoRestCatalog(false, restSessionCatalog, false, false);
        SchemaTableName table = new SchemaTableName("schema", "table");

        catalog.loadTable(SESSION, table);
        catalog.loadTable(SESSION, table);

        assertThat(restSessionCatalog.referencedByOfLoads())
                .as("the second load must not reach the REST catalog")
                .hasSize(1);
    }

    @Test
    public void testLoadTableThroughViewIsNotServedFromTableCache()
    {
        RecordingLoadContextCatalog restSessionCatalog = new RecordingLoadContextCatalog();
        TrinoRestCatalog catalog = createTrinoRestCatalog(false, restSessionCatalog, false, false);
        SchemaTableName table = new SchemaTableName("schema", "table");
        TableIdentifier view = TableIdentifier.of("schema", "view");

        catalog.loadTable(SESSION, table);
        assertThat(restSessionCatalog.referencedByOfLoads()).hasSize(1);

        catalog.loadTable(SESSION, table, List.of(new ReferencingView(new CatalogSchemaTableName("iceberg_rest", "schema", "view"), false)));
        assertThat(restSessionCatalog.referencedByOfLoads())
                .as("the load through the view must reach the REST catalog although the table is cached")
                .containsExactly(List.of(), List.of(view));
    }

    @Test
    public void testLoadTableThroughViewIsNotCached()
    {
        RecordingLoadContextCatalog restSessionCatalog = new RecordingLoadContextCatalog();
        TrinoRestCatalog catalog = createTrinoRestCatalog(false, restSessionCatalog, false, false);
        SchemaTableName table = new SchemaTableName("schema", "table");
        List<ReferencingView> views = List.of(new ReferencingView(new CatalogSchemaTableName("iceberg_rest", "schema", "view"), false));
        TableIdentifier view = TableIdentifier.of("schema", "view");

        catalog.loadTable(SESSION, table, views);
        catalog.loadTable(SESSION, table, views);
        assertThat(restSessionCatalog.referencedByOfLoads())
                .as("both loads through the view must reach the REST catalog")
                .containsExactly(List.of(view), List.of(view));

        catalog.loadTable(SESSION, table);
        assertThat(restSessionCatalog.referencedByOfLoads())
                .as("a direct load after the view loads must reach the REST catalog without views")
                .containsExactly(List.of(view), List.of(view), List.of());
    }

    @Test
    public void testLoadTableDoesNotSendViewsWhenDisabled()
    {
        RecordingLoadContextCatalog restSessionCatalog = new RecordingLoadContextCatalog();
        TrinoRestCatalog catalog = createTrinoRestCatalog(false, restSessionCatalog, false, false, NONE, Optional.empty(), Optional.empty(), false, false);
        SchemaTableName table = new SchemaTableName("schema", "table");
        List<ReferencingView> views = List.of(new ReferencingView(new CatalogSchemaTableName("iceberg_rest", "schema", "view"), false));

        catalog.loadTable(SESSION, table, views);
        assertThat(restSessionCatalog.referencedByOfLoads()).containsExactly(List.of());

        catalog.loadTable(SESSION, table, views);
        assertThat(restSessionCatalog.referencedByOfLoads()).containsExactly(List.of());
    }

    @Test
    public void testLoadTableFailsThroughForeignDefinerView()
    {
        RecordingLoadContextCatalog restSessionCatalog = new RecordingLoadContextCatalog();
        TrinoRestCatalog catalog = createTrinoRestCatalog(false, restSessionCatalog, false, false, NONE, Optional.empty(), Optional.empty(), true, false);
        SchemaTableName table = new SchemaTableName("schema", "table");
        List<ReferencingView> views = List.of(
                new ReferencingView(new CatalogSchemaTableName("other", "schema", "foreign_view"), false),
                new ReferencingView(new CatalogSchemaTableName("iceberg_rest", "schema", "view"), true));

        assertThatThrownBy(() -> catalog.loadTable(SESSION, table, views))
                .hasMessageContaining("DEFINER view 'other.schema.foreign_view'")
                .hasMessageContaining("iceberg.rest-catalog.referenced-by-allow-incomplete-chain");
        assertThat(restSessionCatalog.referencedByOfLoads()).isEmpty();
    }

    @Test
    public void testLoadTableDropsForeignDefinerViewWhenIncompleteChainAllowed()
    {
        RecordingLoadContextCatalog restSessionCatalog = new RecordingLoadContextCatalog();
        TrinoRestCatalog catalog = createTrinoRestCatalog(false, restSessionCatalog, false, false, NONE, Optional.empty(), Optional.empty(), true, true);
        SchemaTableName table = new SchemaTableName("schema", "table");
        List<ReferencingView> views = List.of(
                new ReferencingView(new CatalogSchemaTableName("other", "schema", "foreign_view"), false),
                new ReferencingView(new CatalogSchemaTableName("iceberg_rest", "schema", "view"), true));

        catalog.loadTable(SESSION, table, views);
        assertThat(restSessionCatalog.referencedByOfLoads())
                .containsExactly(List.of(TableIdentifier.of("schema", "view")));
    }

    @Test
    public void testLoadTableDropsForeignInvokerView()
    {
        RecordingLoadContextCatalog restSessionCatalog = new RecordingLoadContextCatalog();
        TrinoRestCatalog catalog = createTrinoRestCatalog(false, restSessionCatalog, false, false, NONE, Optional.empty(), Optional.empty(), true, false);
        SchemaTableName table = new SchemaTableName("schema", "table");
        List<ReferencingView> views = List.of(new ReferencingView(new CatalogSchemaTableName("other", "schema", "foreign_view"), true));

        catalog.loadTable(SESSION, table, views);
        assertThat(restSessionCatalog.referencedByOfLoads()).containsExactly(List.of());
    }

    @Test
    public void testLoadViewSendsOnlyViewsOfThisCatalog()
    {
        RecordingLoadContextCatalog restSessionCatalog = new RecordingLoadContextCatalog();
        TrinoRestCatalog catalog = createTrinoRestCatalog(false, restSessionCatalog, false, false);

        assertThat(catalog.getView(SESSION, new SchemaTableName("schema", "nested_view"), List.of(
                new ReferencingView(new CatalogSchemaTableName("iceberg_rest", "schema", "outer_view"), false),
                new ReferencingView(new CatalogSchemaTableName("other_catalog", "schema", "foreign_view"), true),
                new ReferencingView(new CatalogSchemaTableName("iceberg_rest", "schema", "middle_view"), false)))).isEmpty();

        assertThat(restSessionCatalog.referencedByOfViewLoads())
                .containsExactly(List.of(TableIdentifier.of("schema", "outer_view"), TableIdentifier.of("schema", "middle_view")));
    }

    @Test
    public void testDirectLoadViewSendsNothing()
    {
        RecordingLoadContextCatalog restSessionCatalog = new RecordingLoadContextCatalog();
        TrinoRestCatalog catalog = createTrinoRestCatalog(false, restSessionCatalog, false, false);

        assertThat(catalog.getView(SESSION, new SchemaTableName("schema", "view"))).isEmpty();

        assertThat(restSessionCatalog.referencedByOfViewLoads()).containsExactly(List.of());
    }

    @Test
    public void testLoadViewDoesNotSendViewsWhenDisabled()
    {
        RecordingLoadContextCatalog restSessionCatalog = new RecordingLoadContextCatalog();
        TrinoRestCatalog catalog = createTrinoRestCatalog(false, restSessionCatalog, false, false, NONE, Optional.empty(), Optional.empty(), false, false);
        List<ReferencingView> views = List.of(new ReferencingView(new CatalogSchemaTableName("iceberg_rest", "schema", "outer_view"), false));

        assertThat(catalog.getView(SESSION, new SchemaTableName("schema", "view"), views)).isEmpty();

        assertThat(restSessionCatalog.referencedByOfViewLoads()).containsExactly(List.of());
    }

    @Test
    public void testLoadViewSendsNothingThroughForeignDefinerView()
    {
        RecordingLoadContextCatalog restSessionCatalog = new RecordingLoadContextCatalog();
        TrinoRestCatalog catalog = createTrinoRestCatalog(false, restSessionCatalog, false, false, NONE, Optional.empty(), Optional.empty(), true, false);
        List<ReferencingView> views = List.of(
                new ReferencingView(new CatalogSchemaTableName("other", "schema", "foreign_view"), false),
                new ReferencingView(new CatalogSchemaTableName("iceberg_rest", "schema", "outer_view"), true));

        // An incomplete chain must not authorize the load, and the view itself may be probed before a table
        assertThat(catalog.getView(SESSION, new SchemaTableName("schema", "view"), views)).isEmpty();

        assertThat(restSessionCatalog.referencedByOfViewLoads()).containsExactly(List.of());
    }

    @Test
    public void testLoadViewDropsForeignDefinerViewWhenIncompleteChainAllowed()
    {
        RecordingLoadContextCatalog restSessionCatalog = new RecordingLoadContextCatalog();
        TrinoRestCatalog catalog = createTrinoRestCatalog(false, restSessionCatalog, false, false, NONE, Optional.empty(), Optional.empty(), true, true);
        List<ReferencingView> views = List.of(
                new ReferencingView(new CatalogSchemaTableName("other", "schema", "foreign_view"), false),
                new ReferencingView(new CatalogSchemaTableName("iceberg_rest", "schema", "outer_view"), true));

        assertThat(catalog.getView(SESSION, new SchemaTableName("schema", "view"), views)).isEmpty();

        assertThat(restSessionCatalog.referencedByOfViewLoads())
                .containsExactly(List.of(TableIdentifier.of("schema", "outer_view")));
    }

    private static class RecordingLoadContextCatalog
            extends RESTSessionCatalog
    {
        private final List<LoadContext> loadContexts = new CopyOnWriteArrayList<>();
        private final List<LoadContext> viewLoadContexts = new CopyOnWriteArrayList<>();

        List<List<TableIdentifier>> referencedByOfViewLoads()
        {
            return viewLoadContexts.stream()
                    .map(LoadContext::referencedBy)
                    .toList();
        }

        @Override
        public View loadView(SessionContext context, TableIdentifier identifier, LoadContext loadContext)
        {
            viewLoadContexts.add(loadContext);
            throw new NoSuchViewException("View does not exist: %s", identifier);
        }

        List<List<TableIdentifier>> referencedByOfLoads()
        {
            return loadContexts.stream()
                    .map(LoadContext::referencedBy)
                    .toList();
        }

        @Override
        public Table loadTable(SessionContext context, TableIdentifier identifier, LoadContext loadContext)
        {
            loadContexts.add(loadContext);
            TableOperations operations = (TableOperations) Proxy.newProxyInstance(
                    getClass().getClassLoader(),
                    new Class<?>[] {TableOperations.class},
                    (_, method, _) -> {
                        if (method.getName().equals("current")) {
                            return TableMetadata.newTableMetadata(new Schema(), PartitionSpec.unpartitioned(), "local:///table", ImmutableMap.of());
                        }
                        throw new UnsupportedOperationException(method.getName());
                    });
            return new BaseTable(operations, identifier.toString());
        }
    }

    private static class NamespaceDeletedDuringRecursiveListingCatalog
            extends RESTSessionCatalog
    {
        private static final Namespace EXISTING_NAMESPACE = Namespace.of("ExIsTiNg");
        private static final Namespace EXISTING_CHILD_NAMESPACE = Namespace.of("ExIsTiNg", "child");
        private static final Namespace DELETED_NAMESPACE = Namespace.of("deleted");

        @Override
        public List<Namespace> listNamespaces(SessionContext context, Namespace namespace)
        {
            if (namespace.isEmpty()) {
                return List.of(EXISTING_NAMESPACE, DELETED_NAMESPACE);
            }
            if (namespace.equals(EXISTING_NAMESPACE)) {
                return List.of(EXISTING_CHILD_NAMESPACE);
            }
            if (namespace.equals(EXISTING_CHILD_NAMESPACE)) {
                return List.of();
            }
            if (namespace.equals(DELETED_NAMESPACE)) {
                throw new NoSuchNamespaceException("Namespace does not exist: %s", namespace);
            }
            throw new AssertionError("Unexpected namespace: " + namespace);
        }

        @Override
        public boolean namespaceExists(SessionContext context, Namespace namespace)
        {
            return namespace.equals(EXISTING_NAMESPACE);
        }
    }

    private enum CachedListingType
    {
        TABLE,
        VIEW,
    }

    private record CachedRestCatalog(
            Catalog backend,
            TrinoRestCatalog catalog,
            Cache<NamespaceListingKey, List<TableIdentifier>> listingCache,
            AtomicInteger backendCallCount) {}

    private CachedRestCatalog createCachedRestCatalog(CachedListingType listingType, SessionType sessionType)
            throws IOException
    {
        Path warehouseLocation = Files.createTempDirectory(null);
        warehouseLocation.toFile().deleteOnExit();

        Catalog backend = backendCatalog(warehouseLocation);
        AtomicInteger callCount = new AtomicInteger();
        Cache<NamespaceListingKey, List<TableIdentifier>> listingCache = createNamespaceListingCache();

        String countedMethod = switch (listingType) {
            case TABLE -> "listTables";
            case VIEW -> "listViews";
        };
        Optional<Cache<NamespaceListingKey, List<TableIdentifier>>> tableListingCache = switch (listingType) {
            case TABLE -> Optional.of(listingCache);
            case VIEW -> Optional.empty();
        };
        Optional<Cache<NamespaceListingKey, List<TableIdentifier>>> viewListingCache = switch (listingType) {
            case TABLE -> Optional.empty();
            case VIEW -> Optional.of(listingCache);
        };

        RESTSessionCatalog restSessionCatalog = DelegatingRestSessionCatalog.builder()
                .delegate(countingBackend(backend, countedMethod, callCount))
                .build();
        restSessionCatalog.initialize("iceberg_rest", ImmutableMap.of());

        TrinoRestCatalog catalog = createTrinoRestCatalog(false, restSessionCatalog, false, true, sessionType, tableListingCache, viewListingCache);
        return new CachedRestCatalog(backend, catalog, listingCache, callCount);
    }

    @Test
    public void testCaseInsensitiveNamespaceListingCacheReusesListing()
            throws IOException
    {
        // Case-insensitive resolutions in one namespace share a single listTables call.
        CachedRestCatalog fixture = createCachedRestCatalog(CachedListingType.TABLE, NONE);
        Catalog backend = fixture.backend();
        AtomicInteger listTablesCount = fixture.backendCallCount();
        TrinoRestCatalog catalog = fixture.catalog();

        String schema = "ns_cache_test_" + randomNameSuffix();
        List<String> tableNames = List.of("table_a", "table_b", "table_c");
        catalog.createNamespace(SESSION, schema, ImmutableMap.of(), new TrinoPrincipal(PrincipalType.USER, SESSION.getUser()));
        try {
            // Create tables directly against the backend so setup doesn't warm Trino-side caches.
            Schema tableSchema = new Schema(Types.NestedField.required(1, "c", Types.IntegerType.get()));
            for (String name : tableNames) {
                backend.buildTable(TableIdentifier.of(schema, name), tableSchema).create();
            }
            listTablesCount.set(0);

            for (String name : tableNames) {
                catalog.loadTable(SESSION, new SchemaTableName(schema, name));
            }

            assertThat(listTablesCount.get())
                    .as("listTables invocations during case-insensitive resolution of %d tables", tableNames.size())
                    .isEqualTo(1);
        }
        finally {
            for (String name : tableNames) {
                try {
                    catalog.dropTable(SESSION, new SchemaTableName(schema, name));
                }
                catch (RuntimeException ignored) {
                }
            }
            catalog.dropNamespace(SESSION, schema);
        }
    }

    @Test
    public void testCaseInsensitiveNamespaceListingCacheRefreshesOnMiss()
            throws IOException
    {
        // A table created out-of-band, for example by Spark, must not stay hidden for the TTL.
        CachedRestCatalog fixture = createCachedRestCatalog(CachedListingType.TABLE, NONE);
        Catalog backend = fixture.backend();
        AtomicInteger listTablesCount = fixture.backendCallCount();
        TrinoRestCatalog catalog = fixture.catalog();

        String schema = "ns_cache_refresh_test_" + randomNameSuffix();
        catalog.createNamespace(SESSION, schema, ImmutableMap.of(), new TrinoPrincipal(PrincipalType.USER, SESSION.getUser()));
        try {
            Schema tableSchema = new Schema(Types.NestedField.required(1, "c", Types.IntegerType.get()));

            backend.buildTable(TableIdentifier.of(schema, "table_a"), tableSchema).create();
            listTablesCount.set(0);
            catalog.loadTable(SESSION, new SchemaTableName(schema, "table_a"));
            assertThat(listTablesCount.get())
                    .as("listTables calls on initial resolve (cold cache)")
                    .isEqualTo(1);

            // Created while the cache still holds the stale [table_a] listing.
            backend.buildTable(TableIdentifier.of(schema, "table_b"), tableSchema).create();

            catalog.loadTable(SESSION, new SchemaTableName(schema, "table_b"));
            assertThat(listTablesCount.get())
                    .as("listTables calls after miss-triggered refresh picks up the out-of-band table")
                    .isEqualTo(2);
        }
        finally {
            for (String name : List.of("table_a", "table_b")) {
                try {
                    catalog.dropTable(SESSION, new SchemaTableName(schema, name));
                }
                catch (RuntimeException ignored) {
                }
            }
            catalog.dropNamespace(SESSION, schema);
        }
    }

    @Test
    public void testNamespaceListingCacheInvalidationForMixedCaseNamespace()
            throws IOException
    {
        // Entries are keyed by the remote namespace, which keeps the REST server's casing, while DDL
        // arrives with the lowercased Trino name.
        CachedRestCatalog fixture = createCachedRestCatalog(CachedListingType.TABLE, NONE);
        Catalog backend = fixture.backend();
        Cache<NamespaceListingKey, List<TableIdentifier>> listingCache = fixture.listingCache();
        TrinoRestCatalog catalog = fixture.catalog();

        String remoteSchema = "MixedCaseNs" + randomNameSuffix();
        String trinoSchema = remoteSchema.toLowerCase(ENGLISH);
        catalog.createNamespace(SESSION, remoteSchema, ImmutableMap.of(), new TrinoPrincipal(PrincipalType.USER, SESSION.getUser()));
        try {
            Schema tableSchema = new Schema(Types.NestedField.required(1, "c", Types.IntegerType.get()));
            backend.buildTable(TableIdentifier.of(remoteSchema, "tbl"), tableSchema).create();

            catalog.loadTable(SESSION, new SchemaTableName(trinoSchema, "tbl"));
            assertThat(listingCache.size())
                    .as("listing cache size after resolving a table in a mixed-case remote namespace")
                    .isEqualTo(1);

            catalog.dropTable(SESSION, new SchemaTableName(trinoSchema, "tbl"));
            assertThat(listingCache.size())
                    .as("listing cache size after dropTable in a mixed-case remote namespace")
                    .isEqualTo(0);
        }
        finally {
            catalog.dropNamespace(SESSION, trinoSchema);
        }
    }

    @Test
    public void testCaseInsensitiveNamespaceViewListingCacheReusesListing()
            throws IOException
    {
        // Case-insensitive resolutions in one namespace share a single listViews call.
        CachedRestCatalog fixture = createCachedRestCatalog(CachedListingType.VIEW, NONE);
        AtomicInteger listViewsCount = fixture.backendCallCount();
        Cache<NamespaceListingKey, List<TableIdentifier>> viewListingCache = fixture.listingCache();
        TrinoRestCatalog catalog = fixture.catalog();

        String schema = "ns_view_cache_test_" + randomNameSuffix();
        List<String> viewNames = List.of("view_a", "view_b", "view_c");
        catalog.createNamespace(SESSION, schema, ImmutableMap.of(), new TrinoPrincipal(PrincipalType.USER, SESSION.getUser()));
        try {
            for (String name : viewNames) {
                catalog.createView(
                        SESSION,
                        new SchemaTableName(schema, name),
                        viewDefinition("SELECT 1 AS c", new ViewColumn("c", BIGINT.getTypeId(), Optional.empty())),
                        ImmutableMap.of(),
                        false);
            }
            // createView resolves the target name, which leaves a listing cached.
            viewListingCache.invalidateAll();
            listViewsCount.set(0);

            for (String name : viewNames) {
                assertThat(catalog.getView(SESSION, new SchemaTableName(schema, name))).isPresent();
            }

            assertThat(listViewsCount.get())
                    .as("listViews invocations during case-insensitive resolution of %d views", viewNames.size())
                    .isEqualTo(1);
        }
        finally {
            for (String name : viewNames) {
                try {
                    catalog.dropView(SESSION, new SchemaTableName(schema, name));
                }
                catch (RuntimeException ignored) {
                }
            }
            catalog.dropNamespace(SESSION, schema);
        }
    }

    @Test
    public void testNamespaceListingCacheIsPartitionedPerUser()
            throws IOException
    {
        // Uses the view path because loadTable caches BaseTable per SchemaTableName with no user in the key,
        // which would mask the difference.
        CachedRestCatalog fixture = createCachedRestCatalog(CachedListingType.VIEW, USER);
        AtomicInteger listViewsCount = fixture.backendCallCount();
        Cache<NamespaceListingKey, List<TableIdentifier>> viewListingCache = fixture.listingCache();
        TrinoRestCatalog catalog = fixture.catalog();

        ConnectorSession alice = sessionForUser("alice", ImmutableMap.of());
        ConnectorSession bob = sessionForUser("bob", ImmutableMap.of());
        ConnectorSession aliceOtherToken = sessionForUser("alice", ImmutableMap.of("token", "another"));
        // These two differ only in where the field boundaries fall, and NUL is valid US-ASCII.
        ConnectorSession aliceAmbiguousA = sessionForUser("alice", ImmutableMap.of("a", "b\0c\0d"));
        ConnectorSession aliceAmbiguousB = sessionForUser("alice", ImmutableMap.of("a", "b", "c", "d"));

        String schema = "ns_user_cache_test_" + randomNameSuffix();
        List<String> viewNames = List.of("view_a", "view_b");
        catalog.createNamespace(alice, schema, ImmutableMap.of(), new TrinoPrincipal(PrincipalType.USER, alice.getUser()));
        try {
            for (String name : viewNames) {
                catalog.createView(
                        alice,
                        new SchemaTableName(schema, name),
                        viewDefinition("SELECT 1 AS c", new ViewColumn("c", BIGINT.getTypeId(), Optional.empty())),
                        ImmutableMap.of(),
                        false);
            }
            // createView resolves the target name, which leaves alice's listing cached.
            viewListingCache.invalidateAll();
            listViewsCount.set(0);

            assertThat(catalog.getView(alice, new SchemaTableName(schema, "view_a"))).isPresent();
            assertThat(catalog.getView(bob, new SchemaTableName(schema, "view_a"))).isPresent();
            assertThat(listViewsCount.get())
                    .as("listViews invocations for one view resolved by two users")
                    .isEqualTo(2);

            assertThat(catalog.getView(alice, new SchemaTableName(schema, "view_b"))).isPresent();
            assertThat(listViewsCount.get())
                    .as("listViews invocations after the same user resolves a second view")
                    .isEqualTo(2);

            assertThat(catalog.getView(aliceOtherToken, new SchemaTableName(schema, "view_a"))).isPresent();
            assertThat(listViewsCount.get())
                    .as("listViews invocations for the same user with different extra credentials")
                    .isEqualTo(3);

            assertThat(viewListingCache.size())
                    .as("one listing cache entry per (namespace, user, credentials) tuple")
                    .isEqualTo(3);

            assertThat(catalog.getView(aliceAmbiguousA, new SchemaTableName(schema, "view_a"))).isPresent();
            assertThat(catalog.getView(aliceAmbiguousB, new SchemaTableName(schema, "view_a"))).isPresent();
            assertThat(listViewsCount.get())
                    .as("listViews invocations for credential sets differing only in field boundaries")
                    .isEqualTo(5);
        }
        finally {
            for (String name : viewNames) {
                try {
                    catalog.dropView(alice, new SchemaTableName(schema, name));
                }
                catch (RuntimeException ignored) {
                }
            }
            catalog.dropNamespace(alice, schema);
        }
    }

    private static ConnectorSession sessionForUser(String user, Map<String, String> extraCredentials)
    {
        return TestingConnectorSession.builder()
                .setIdentity(ConnectorIdentity.forUser(user)
                        .withExtraCredentials(extraCredentials)
                        .build())
                .setPropertyMetadata(new IcebergSessionProperties(
                        new IcebergConfig(),
                        new IcebergEncryptionConfig(),
                        new OrcReaderConfig(),
                        new OrcWriterConfig(),
                        new ParquetReaderConfig(),
                        new ParquetWriterConfig())
                        .getSessionProperties())
                .build();
    }

    @Override
    protected TableInfo.ExtendedRelationType getViewType()
    {
        return OTHER_VIEW;
    }

    @Test
    public void testReplaceViewReuseExistingLocation()
            throws IOException
    {
        TrinoRestCatalog catalog = createTrinoRestCatalog(true, ImmutableMap.of());

        String namespace = "test_create_replace_view_" + randomNameSuffix();
        SchemaTableName viewName = new SchemaTableName(namespace, "test_view");
        ConnectorViewDefinition viewDefinition = viewDefinition(
                "SELECT name FROM local.tiny.nation",
                new ViewColumn("name", VARCHAR.getTypeId(), Optional.empty()));

        catalog.createNamespace(SESSION, namespace, defaultNamespaceProperties(namespace), new TrinoPrincipal(PrincipalType.USER, SESSION.getUser()));

        catalog.createView(SESSION, viewName, viewDefinition, ImmutableMap.of(), false);
        assertViewDefinition(catalog.getView(SESSION, viewName).orElseThrow(), viewDefinition);

        View initialView = catalog.getIcebergView(SESSION, viewName, false).orElse(null);
        assertThat(initialView).isNotNull();
        assertThat(initialView.location()).isNotNull();

        ConnectorViewDefinition updatedViewDefinition = viewDefinition(
                "SELECT regionkey, name, comment FROM local.tiny.region",
                new ViewColumn("regionkey", BIGINT.getTypeId(), Optional.empty()),
                new ViewColumn("name", VARCHAR.getTypeId(), Optional.empty()),
                new ViewColumn("comment", VARCHAR.getTypeId(), Optional.empty()));

        catalog.createView(SESSION, viewName, updatedViewDefinition, ImmutableMap.of(), true);
        assertViewDefinition(catalog.getView(SESSION, viewName).orElseThrow(), updatedViewDefinition);

        View updatedView = catalog.getIcebergView(SESSION, viewName, false).orElse(null);
        assertThat(updatedView).isNotNull();
        assertThat(updatedView.location()).isEqualTo(initialView.location());
        assertThat(updatedView.currentVersion().versionId()).isEqualTo(initialView.currentVersion().versionId() + 1);

        catalog.dropView(SESSION, viewName);
        catalog.dropNamespace(SESSION, namespace);
    }

    private static ConnectorViewDefinition viewDefinition(@Language("SQL") String sql, ViewColumn... columns)
    {
        return new ConnectorViewDefinition(
                sql,
                Optional.empty(),
                Optional.empty(),
                ImmutableList.copyOf(columns),
                Optional.empty(),
                Optional.of(SESSION.getUser()),
                false,
                ImmutableList.of());
    }
}
