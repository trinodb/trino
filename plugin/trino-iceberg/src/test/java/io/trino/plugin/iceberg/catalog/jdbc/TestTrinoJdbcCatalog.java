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
package io.trino.plugin.iceberg.catalog.jdbc;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.metastore.TableInfo;
import io.trino.metastore.TableInfo.ExtendedRelationType;
import io.trino.plugin.base.util.AutoCloseableCloser;
import io.trino.plugin.iceberg.catalog.BaseTrinoCatalogTest;
import io.trino.plugin.iceberg.catalog.TrinoCatalog;
import io.trino.plugin.iceberg.catalog.jdbc.IcebergJdbcCatalogConfig.SchemaVersion;
import io.trino.spi.catalog.CatalogName;
import io.trino.spi.connector.ConnectorViewDefinition;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.security.PrincipalType;
import io.trino.spi.security.TrinoPrincipal;
import io.trino.spi.type.VarcharType;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.jdbc.JdbcCatalog;
import org.apache.iceberg.jdbc.JdbcClientPool;
import org.apache.iceberg.jdbc.TestingTrinoIcebergJdbcUtil;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.postgresql.Driver;

import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.trino.hdfs.HdfsTestUtils.HDFS_FILE_SYSTEM_FACTORY;
import static io.trino.metastore.TableInfo.ExtendedRelationType.OTHER_VIEW;
import static io.trino.metastore.TableInfo.ExtendedRelationType.TABLE;
import static io.trino.plugin.iceberg.IcebergSchemaProperties.LOCATION_PROPERTY;
import static io.trino.plugin.iceberg.IcebergTestUtils.ENCRYPTION_MANAGER_FACTORY;
import static io.trino.plugin.iceberg.IcebergTestUtils.FILE_IO_FACTORY;
import static io.trino.plugin.iceberg.catalog.jdbc.IcebergJdbcCatalogConfig.SchemaVersion.V0;
import static io.trino.plugin.iceberg.catalog.jdbc.IcebergJdbcCatalogConfig.SchemaVersion.V1;
import static io.trino.plugin.iceberg.catalog.jdbc.TestingIcebergJdbcServer.PASSWORD;
import static io.trino.plugin.iceberg.catalog.jdbc.TestingIcebergJdbcServer.USER;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static io.trino.testing.assertions.Assert.assertEqualsIgnoreOrder;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static java.util.Locale.ENGLISH;
import static org.apache.iceberg.CatalogProperties.URI;
import static org.apache.iceberg.CatalogProperties.WAREHOUSE_LOCATION;
import static org.apache.iceberg.jdbc.JdbcCatalog.PROPERTY_PREFIX;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

@TestInstance(PER_CLASS)
final class TestTrinoJdbcCatalog
        extends BaseTrinoCatalogTest
{
    private static final String CATALOG_NAME = "iceberg_jdbc";

    private final AutoCloseableCloser closer = AutoCloseableCloser.create();
    private TestingIcebergJdbcServer server;

    @BeforeAll
    void setUp()
    {
        server = closer.register(new TestingIcebergJdbcServer());
    }

    @AfterAll
    void tearDown()
            throws Exception
    {
        closer.close();
    }

    @Override
    protected TrinoCatalog createTrinoCatalog(boolean useUniqueTableLocations)
            throws IOException
    {
        Path warehouseLocation = Files.createTempDirectory(null);
        warehouseLocation.toFile().deleteOnExit();
        Map<String, String> properties = catalogProperties(server.getJdbcUrl(), warehouseLocation, V1);
        JdbcClientPool clientPool = new JdbcClientPool(server.getJdbcUrl(), properties);
        JdbcCatalog jdbcCatalog = createJdbcCatalog(CATALOG_NAME, properties, clientPool);
        closer.register(jdbcCatalog);
        return createTrinoJdbcCatalog(CATALOG_NAME, useUniqueTableLocations, warehouseLocation, server.getJdbcUrl(), jdbcCatalog, clientPool, V1);
    }

    private static TrinoJdbcCatalog createTrinoJdbcCatalog(
            String catalogName,
            boolean useUniqueTableLocations,
            Path warehouseLocation,
            String jdbcUrl,
            JdbcCatalog jdbcCatalog,
            JdbcClientPool clientPool,
            SchemaVersion schemaVersion)
    {
        IcebergJdbcClient jdbcClient = new IcebergJdbcClient(
                new IcebergJdbcConnectionFactory(new Driver(), jdbcUrl, Optional.of(USER), Optional.of(PASSWORD)),
                catalogName,
                schemaVersion);
        return new TrinoJdbcCatalog(
                new CatalogName(catalogName),
                TESTING_TYPE_MANAGER,
                new IcebergJdbcTableOperationsProvider(HDFS_FILE_SYSTEM_FACTORY, FILE_IO_FACTORY, jdbcClient, ENCRYPTION_MANAGER_FACTORY),
                jdbcCatalog,
                clientPool,
                jdbcClient,
                HDFS_FILE_SYSTEM_FACTORY,
                FILE_IO_FACTORY,
                useUniqueTableLocations,
                warehouseLocation.toAbsolutePath().toString(),
                schemaVersion,
                directExecutor());
    }

    private static Map<String, String> catalogProperties(String jdbcUrl, Path warehouseLocation, SchemaVersion schemaVersion)
    {
        return ImmutableMap.<String, String>builder()
                .put(URI, jdbcUrl)
                .put(PROPERTY_PREFIX + "user", USER)
                .put(PROPERTY_PREFIX + "password", PASSWORD)
                .put(PROPERTY_PREFIX + "schema-version", schemaVersion.toString())
                .put(WAREHOUSE_LOCATION, warehouseLocation.toAbsolutePath().toString())
                .buildOrThrow();
    }

    private static JdbcCatalog createJdbcCatalog(String catalogName, Map<String, String> properties, JdbcClientPool clientPool)
    {
        JdbcCatalog jdbcCatalog = new JdbcCatalog(
                _ -> FILE_IO_FACTORY.create(HDFS_FILE_SYSTEM_FACTORY.create(SESSION), false),
                _ -> clientPool,
                false);
        jdbcCatalog.initialize(catalogName, properties);
        return jdbcCatalog;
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

    @Override
    protected ExtendedRelationType getViewType()
    {
        return OTHER_VIEW;
    }

    @Test
    @Override
    public void testNonLowercaseNamespace()
            throws Exception
    {
        TrinoCatalog catalog = createTrinoCatalog(false);

        String namespace = "testNonLowercaseNamespace";
        String schema = namespace.toLowerCase(ENGLISH);

        catalog.createNamespace(SESSION, namespace, defaultNamespaceProperties(namespace), new TrinoPrincipal(PrincipalType.USER, SESSION.getUser()));
        try {
            assertThat(catalog.namespaceExists(SESSION, namespace)).as("catalog.namespaceExists(namespace)")
                    .isTrue();
            assertThat(catalog.namespaceExists(SESSION, schema)).as("catalog.namespaceExists(schema)")
                    .isFalse();
            assertThat(catalog.listNamespaces(SESSION)).as("catalog.listNamespaces")
                    // JDBC catalog lowercases namespaces returned from listNamespaces
                    .doesNotContain(namespace)
                    .contains(schema);
        }
        finally {
            catalog.dropNamespace(SESSION, namespace);
        }
    }

    @Test
    void testBatchedListingQueriesAndConnections()
            throws Exception
    {
        Path warehouseLocation = Files.createTempDirectory("iceberg_jdbc_batched_listing_");
        warehouseLocation.toFile().deleteOnExit();

        CountingCatalog countingCatalog = createCountingCatalog("batched_" + randomNameSuffix(), server.getJdbcUrl(), warehouseLocation, V1);
        TrinoJdbcCatalog catalog = countingCatalog.catalog();

        TrinoPrincipal principal = new TrinoPrincipal(PrincipalType.USER, SESSION.getUser());
        ConnectorViewDefinition viewDefinition = testViewDefinition();

        List<String> namespaces = new ArrayList<>();
        List<TableInfo> expectedAllTables = new ArrayList<>();
        List<SchemaTableName> expectedIcebergTables = new ArrayList<>();
        List<SchemaTableName> expectedViews = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            String ns = "ns_" + i;
            namespaces.add(ns);
            catalog.createNamespace(SESSION, ns, ImmutableMap.of(), principal);
            SchemaTableName tableName = new SchemaTableName(ns, "t_" + i);
            catalog.newCreateTableTransaction(
                            SESSION,
                            tableName,
                            new Schema(Types.NestedField.optional(1, "col1", Types.LongType.get())),
                            PartitionSpec.unpartitioned(),
                            SortOrder.unsorted(),
                            Optional.of(warehouseLocation.resolve(ns).resolve("t_" + i).toString()),
                            ImmutableMap.of())
                    .commitTransaction();
            SchemaTableName viewName = new SchemaTableName(ns, "v_" + i);
            catalog.createView(SESSION, viewName, viewDefinition, ImmutableMap.of(), false);

            expectedAllTables.add(new TableInfo(tableName, TABLE));
            expectedAllTables.add(new TableInfo(viewName, OTHER_VIEW));
            expectedIcebergTables.add(tableName);
            expectedViews.add(viewName);
        }

        String firstNamespace = namespaces.getFirst();

        countingCatalog.resetCounters();
        assertThat(catalog.listTables(SESSION, Optional.of(firstNamespace)))
                .containsExactlyInAnyOrder(
                        new TableInfo(new SchemaTableName(firstNamespace, "t_0"), TABLE),
                        new TableInfo(new SchemaTableName(firstNamespace, "v_0"), OTHER_VIEW));
        assertThat(countingCatalog.queryCount()).isEqualTo(1);
        assertThat(countingCatalog.pooledConnections()).isEqualTo(0);
        assertThat(countingCatalog.unpooledConnections()).isEqualTo(0);

        countingCatalog.resetCounters();
        assertEqualsIgnoreOrder(catalog.listTables(SESSION, Optional.empty()), expectedAllTables);
        assertThat(countingCatalog.queryCount()).isEqualTo(1);
        assertThat(countingCatalog.pooledConnections()).isEqualTo(0);
        assertThat(countingCatalog.unpooledConnections()).isEqualTo(0);

        countingCatalog.resetCounters();
        assertEqualsIgnoreOrder(catalog.listIcebergTables(SESSION, ImmutableList.of()), expectedIcebergTables);
        assertThat(countingCatalog.queryCount()).isEqualTo(1);
        assertThat(countingCatalog.pooledConnections()).isEqualTo(0);
        assertThat(countingCatalog.unpooledConnections()).isEqualTo(0);

        countingCatalog.resetCounters();
        assertEqualsIgnoreOrder(catalog.listIcebergTables(SESSION, namespaces), expectedIcebergTables);
        assertThat(countingCatalog.queryCount()).isEqualTo(1);
        assertThat(countingCatalog.pooledConnections()).isEqualTo(0);
        assertThat(countingCatalog.unpooledConnections()).isEqualTo(0);

        countingCatalog.resetCounters();
        assertThat(catalog.listViews(SESSION, Optional.of(firstNamespace)))
                .containsExactly(new SchemaTableName(firstNamespace, "v_0"));
        assertThat(countingCatalog.queryCount()).isEqualTo(1);
        assertThat(countingCatalog.pooledConnections()).isEqualTo(0);
        assertThat(countingCatalog.unpooledConnections()).isEqualTo(0);

        countingCatalog.resetCounters();
        assertEqualsIgnoreOrder(catalog.listViews(SESSION, Optional.empty()), expectedViews);
        assertThat(countingCatalog.queryCount()).isEqualTo(1);
        assertThat(countingCatalog.pooledConnections()).isEqualTo(0);
        assertThat(countingCatalog.unpooledConnections()).isEqualTo(0);

        countingCatalog.resetCounters();
        assertThat(catalog.getViews(SESSION, Optional.of(firstNamespace)))
                .containsOnlyKeys(new SchemaTableName(firstNamespace, "v_0"));
        assertThat(countingCatalog.queryCount()).isEqualTo(1);
        assertThat(countingCatalog.pooledConnections()).isEqualTo(0);
        assertThat(countingCatalog.unpooledConnections()).isEqualTo(0);

        countingCatalog.resetCounters();
        assertThat(catalog.getViews(SESSION, Optional.empty()))
                .containsOnlyKeys(expectedViews);
        assertThat(countingCatalog.queryCount()).isEqualTo(1);
        assertThat(countingCatalog.pooledConnections()).isEqualTo(0);
        assertThat(countingCatalog.unpooledConnections()).isEqualTo(0);

        // createView with explicit location skips defaultTableLocation (no iceberg_namespace_properties queries)
        SchemaTableName explicitView = new SchemaTableName(firstNamespace, "v_explicit");
        countingCatalog.resetCounters();
        catalog.createView(
                SESSION,
                explicitView,
                viewDefinition,
                ImmutableMap.of(LOCATION_PROPERTY, warehouseLocation.resolve("custom_v").toString()),
                false);
        assertThat(countingCatalog.queryCount()).isEqualTo(5);
        assertThat(countingCatalog.executedSqls())
                .noneMatch(sql -> sql.contains("iceberg_namespace_properties"));

        // createView with replace=true on an existing view skips defaultTableLocation
        countingCatalog.resetCounters();
        catalog.createView(SESSION, explicitView, viewDefinition, ImmutableMap.of(), true);
        assertThat(countingCatalog.queryCount()).isEqualTo(6);
        assertThat(countingCatalog.executedSqls())
                .noneMatch(sql -> sql.contains("iceberg_namespace_properties"));
    }

    @Test
    void testListIcebergTablesBatchedFilter()
            throws Exception
    {
        Path warehouseLocation = Files.createTempDirectory("iceberg_jdbc_chunked_filter_");
        warehouseLocation.toFile().deleteOnExit();

        CountingCatalog countingCatalog = createCountingCatalog("chunked_" + randomNameSuffix(), server.getJdbcUrl(), warehouseLocation, V1);
        TrinoJdbcCatalog catalog = countingCatalog.catalog();

        TrinoPrincipal principal = new TrinoPrincipal(PrincipalType.USER, SESSION.getUser());
        catalog.createNamespace(SESSION, "ns_first", ImmutableMap.of(), principal);
        catalog.createNamespace(SESSION, "ns_last", ImmutableMap.of(), principal);
        SchemaTableName firstTable = new SchemaTableName("ns_first", "t1");
        SchemaTableName lastTable = new SchemaTableName("ns_last", "t2");
        for (SchemaTableName tableName : ImmutableList.of(firstTable, lastTable)) {
            catalog.newCreateTableTransaction(
                            SESSION,
                            tableName,
                            new Schema(Types.NestedField.optional(1, "col1", Types.LongType.get())),
                            PartitionSpec.unpartitioned(),
                            SortOrder.unsorted(),
                            Optional.of(warehouseLocation.resolve(tableName.getSchemaName()).resolve(tableName.getTableName()).toString()),
                            ImmutableMap.of())
                    .commitTransaction();
        }

        List<String> largeFilter = new ArrayList<>();
        largeFilter.add("ns_first");
        for (int i = 0; i < 548; i++) {
            largeFilter.add("missing_ns_" + i);
        }
        largeFilter.add("ns_last");

        countingCatalog.resetCounters();
        assertThat(catalog.listIcebergTables(SESSION, largeFilter))
                .containsExactlyInAnyOrder(firstTable, lastTable);
        // 550 distinct namespaces split into 2 batches (500 + 50)
        assertThat(countingCatalog.queryCount()).isEqualTo(2);
    }

    @Test
    void testListingEdgeCases()
            throws Exception
    {
        Path warehouseLocation = Files.createTempDirectory("iceberg_jdbc_edge_cases_");
        warehouseLocation.toFile().deleteOnExit();

        String catalogName = "edge_" + randomNameSuffix();
        CountingCatalog countingCatalog = createCountingCatalog(catalogName, server.getJdbcUrl(), warehouseLocation, V1);
        TrinoJdbcCatalog catalog = countingCatalog.catalog();

        TrinoPrincipal principal = new TrinoPrincipal(PrincipalType.USER, SESSION.getUser());
        catalog.createNamespace(SESSION, "ns", ImmutableMap.of(), principal);

        SchemaTableName realView = new SchemaTableName("ns", "real_view");
        catalog.createView(SESSION, realView, testViewDefinition(), ImmutableMap.of(), false);
        String realViewLocation;
        try (Connection connection = DriverManager.getConnection(server.getJdbcUrl(), USER, PASSWORD);
                PreparedStatement statement = connection.prepareStatement(
                        "SELECT metadata_location FROM iceberg_tables WHERE catalog_name = ? AND table_namespace = 'ns' AND table_name = 'real_view'")) {
            statement.setString(1, catalogName);
            try (var resultSet = statement.executeQuery()) {
                assertThat(resultSet.next()).isTrue();
                realViewLocation = resultSet.getString(1);
            }
        }

        try (Connection connection = DriverManager.getConnection(server.getJdbcUrl(), USER, PASSWORD);
                PreparedStatement insert = connection.prepareStatement(
                        "INSERT INTO iceberg_tables (catalog_name, table_namespace, table_name, metadata_location, previous_metadata_location, iceberg_type) VALUES (?, ?, ?, ?, NULL, ?)")) {
            // Nested namespace should be excluded when listing all namespaces
            insertRow(insert, catalogName, "parent.child", "nested_table", "file:///nested", "TABLE");
            insertRow(insert, catalogName, "parent.child", "nested_view", realViewLocation, "VIEW");
            // Empty namespace should be excluded when listing all namespaces
            insertRow(insert, catalogName, "", "empty_ns_table", "file:///empty", "TABLE");
            // NULL iceberg_type should be treated as TABLE
            insertRow(insert, catalogName, "ns", "legacy_null_type_table", "file:///legacy", null);
            // Unknown non-null iceberg_type should be ignored
            insertRow(insert, catalogName, "ns", "unknown_type_entry", "file:///unknown", "OTHER");
            // Case-colliding TABLE and VIEW should deduplicate with OTHER_VIEW precedence
            insertRow(insert, catalogName, "ns", "CollideA", "file:///collide_a_table", "TABLE");
            insertRow(insert, catalogName, "ns", "collidea", realViewLocation, "VIEW");
            // Reverse insertion order to ensure precedence does not depend on row order
            insertRow(insert, catalogName, "ns", "CollideB", realViewLocation, "VIEW");
            insertRow(insert, catalogName, "ns", "collideb", "file:///collide_b_table", "TABLE");
            // Case-colliding views should deduplicate cleanly in listViews and getViews
            insertRow(insert, catalogName, "ns", "DupView", realViewLocation, "VIEW");
            insertRow(insert, catalogName, "ns", "dupview", realViewLocation, "VIEW");
        }

        assertThat(catalog.listTables(SESSION, Optional.empty()))
                .containsExactlyInAnyOrder(
                        new TableInfo(realView, OTHER_VIEW),
                        new TableInfo(new SchemaTableName("ns", "legacy_null_type_table"), TABLE),
                        new TableInfo(new SchemaTableName("ns", "collidea"), OTHER_VIEW),
                        new TableInfo(new SchemaTableName("ns", "collideb"), OTHER_VIEW),
                        new TableInfo(new SchemaTableName("ns", "dupview"), OTHER_VIEW));

        assertThat(catalog.listIcebergTables(SESSION, ImmutableList.of()))
                .containsExactlyInAnyOrder(
                        new SchemaTableName("ns", "legacy_null_type_table"),
                        new SchemaTableName("ns", "collidea"),
                        new SchemaTableName("ns", "collideb"));

        assertThat(catalog.listViews(SESSION, Optional.empty()))
                .containsExactlyInAnyOrder(
                        realView,
                        new SchemaTableName("ns", "collidea"),
                        new SchemaTableName("ns", "collideb"),
                        new SchemaTableName("ns", "dupview"));

        assertThat(catalog.getViews(SESSION, Optional.empty()))
                .containsOnlyKeys(
                        realView,
                        new SchemaTableName("ns", "collidea"),
                        new SchemaTableName("ns", "collideb"),
                        new SchemaTableName("ns", "dupview"));
    }

    @Test
    void testTrueV0SchemaListing()
            throws Exception
    {
        String v0Database = "v0_schema_" + randomNameSuffix();
        server.execute("CREATE DATABASE " + v0Database);
        String v0JdbcUrl = server.getJdbcUrl().replace("/tpch", "/" + v0Database);
        try (Connection connection = DriverManager.getConnection(v0JdbcUrl, USER, PASSWORD);
                Statement statement = connection.createStatement()) {
            statement.execute(TestingTrinoIcebergJdbcUtil.CREATE_CATALOG_TABLE);
            statement.execute(TestingTrinoIcebergJdbcUtil.CREATE_NAMESPACE_PROPERTIES_TABLE);
        }

        Path warehouseLocation = Files.createTempDirectory("iceberg_jdbc_true_v0_");
        warehouseLocation.toFile().deleteOnExit();

        String catalogName = "v0_cat_" + randomNameSuffix();
        CountingCatalog countingCatalog = createCountingCatalog(catalogName, v0JdbcUrl, warehouseLocation, V0);
        TrinoJdbcCatalog catalog = countingCatalog.catalog();

        TrinoPrincipal principal = new TrinoPrincipal(PrincipalType.USER, SESSION.getUser());
        catalog.createNamespace(SESSION, "ns1", ImmutableMap.of(), principal);
        SchemaTableName table1 = new SchemaTableName("ns1", "t1");
        catalog.newCreateTableTransaction(
                        SESSION,
                        table1,
                        new Schema(Types.NestedField.optional(1, "col1", Types.LongType.get())),
                        PartitionSpec.unpartitioned(),
                        SortOrder.unsorted(),
                        Optional.of(warehouseLocation.resolve("ns1").resolve("t1").toString()),
                        ImmutableMap.of())
                .commitTransaction();

        // Warm up effectiveSchemaVersion detection on first call, then verify cached single-query behavior
        assertThat(catalog.listTables(SESSION, Optional.empty()))
                .containsExactly(new TableInfo(table1, TABLE));

        countingCatalog.resetCounters();
        assertThat(catalog.listTables(SESSION, Optional.of("ns1")))
                .containsExactly(new TableInfo(table1, TABLE));
        assertThat(countingCatalog.queryCount()).isEqualTo(1);

        countingCatalog.resetCounters();
        assertThat(catalog.listIcebergTables(SESSION, ImmutableList.of()))
                .containsExactly(table1);
        assertThat(countingCatalog.queryCount()).isEqualTo(1);

        countingCatalog.resetCounters();
        assertThat(catalog.listIcebergTables(SESSION, ImmutableList.of("ns1")))
                .containsExactly(table1);
        assertThat(countingCatalog.queryCount()).isEqualTo(1);

        countingCatalog.resetCounters();
        assertThat(catalog.listViews(SESSION, Optional.empty())).isEmpty();
        assertThat(catalog.getViews(SESSION, Optional.empty())).isEmpty();
        assertThat(countingCatalog.queryCount()).isEqualTo(0);
    }

    @Test
    void testV0ConfigAgainstV1Database()
            throws Exception
    {
        Path warehouseLocation = Files.createTempDirectory("iceberg_jdbc_v0_on_v1_");
        warehouseLocation.toFile().deleteOnExit();

        String catalogName = "v0_on_v1_" + randomNameSuffix();
        CountingCatalog v1Catalog = createCountingCatalog(catalogName, server.getJdbcUrl(), warehouseLocation, V1);
        TrinoPrincipal principal = new TrinoPrincipal(PrincipalType.USER, SESSION.getUser());
        v1Catalog.catalog().createNamespace(SESSION, "ns1", ImmutableMap.of(), principal);
        SchemaTableName table1 = new SchemaTableName("ns1", "t1");
        v1Catalog.catalog().newCreateTableTransaction(
                        SESSION,
                        table1,
                        new Schema(Types.NestedField.optional(1, "col1", Types.LongType.get())),
                        PartitionSpec.unpartitioned(),
                        SortOrder.unsorted(),
                        Optional.of(warehouseLocation.resolve("ns1").resolve("t1").toString()),
                        ImmutableMap.of())
                .commitTransaction();
        SchemaTableName view1 = new SchemaTableName("ns1", "v1");
        v1Catalog.catalog().createView(SESSION, view1, testViewDefinition(), ImmutableMap.of(), false);

        CountingCatalog v0Catalog = createCountingCatalog(catalogName, server.getJdbcUrl(), warehouseLocation, V0);
        assertThat(v0Catalog.catalog().listTables(SESSION, Optional.of("ns1")))
                .containsExactlyInAnyOrder(
                        new TableInfo(table1, TABLE),
                        new TableInfo(view1, OTHER_VIEW));
        assertThat(v0Catalog.catalog().listIcebergTables(SESSION, ImmutableList.of("ns1")))
                .containsExactly(table1);
        assertThat(v0Catalog.catalog().listViews(SESSION, Optional.of("ns1")))
                .containsExactly(view1);
        assertThat(v0Catalog.catalog().getViews(SESSION, Optional.of("ns1"))).isEmpty();
    }

    private CountingCatalog createCountingCatalog(String catalogName, String jdbcUrl, Path warehouseLocation, SchemaVersion schemaVersion)
    {
        AtomicInteger queryCount = new AtomicInteger();
        AtomicInteger pooledConnections = new AtomicInteger();
        AtomicInteger unpooledConnections = new AtomicInteger();
        List<String> executedSqls = new ArrayList<>();

        Map<String, String> properties = catalogProperties(jdbcUrl, warehouseLocation, schemaVersion);
        JdbcClientPool clientPool = new JdbcClientPool(jdbcUrl, properties)
        {
            @Override
            protected Connection newClient()
            {
                pooledConnections.incrementAndGet();
                return wrapConnection(super.newClient(), queryCount, executedSqls);
            }
        };
        closer.register(clientPool);

        JdbcCatalog jdbcCatalog = createJdbcCatalog(catalogName, properties, clientPool);
        IcebergJdbcConnectionFactory connectionFactory = new IcebergJdbcConnectionFactory(new Driver(), jdbcUrl, Optional.of(USER), Optional.of(PASSWORD))
        {
            @Override
            public Connection openConnection()
                    throws SQLException
            {
                unpooledConnections.incrementAndGet();
                return wrapConnection(super.openConnection(), queryCount, executedSqls);
            }
        };
        IcebergJdbcClient jdbcClient = new IcebergJdbcClient(connectionFactory, catalogName, schemaVersion);
        TrinoJdbcCatalog catalog = new TrinoJdbcCatalog(
                new CatalogName(catalogName),
                TESTING_TYPE_MANAGER,
                new IcebergJdbcTableOperationsProvider(HDFS_FILE_SYSTEM_FACTORY, FILE_IO_FACTORY, jdbcClient, ENCRYPTION_MANAGER_FACTORY),
                jdbcCatalog,
                clientPool,
                jdbcClient,
                HDFS_FILE_SYSTEM_FACTORY,
                FILE_IO_FACTORY,
                false,
                warehouseLocation.toAbsolutePath().toString(),
                schemaVersion,
                directExecutor());
        return new CountingCatalog(catalog, queryCount, pooledConnections, unpooledConnections, executedSqls);
    }

    private static ConnectorViewDefinition testViewDefinition()
    {
        return new ConnectorViewDefinition(
                "SELECT 1 AS x",
                Optional.empty(),
                Optional.empty(),
                ImmutableList.of(new ConnectorViewDefinition.ViewColumn("x", VarcharType.createUnboundedVarcharType().getTypeId(), Optional.empty())),
                Optional.empty(),
                Optional.of(SESSION.getUser()),
                false,
                ImmutableList.of());
    }

    private static void insertRow(PreparedStatement insert, String catalogName, String namespace, String tableName, String metadataLocation, String icebergType)
            throws SQLException
    {
        insert.setString(1, catalogName);
        insert.setString(2, namespace);
        insert.setString(3, tableName);
        insert.setString(4, metadataLocation);
        insert.setString(5, icebergType);
        insert.executeUpdate();
    }

    private static Connection wrapConnection(Connection delegate, AtomicInteger queryCount, List<String> executedSqls)
    {
        return (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(),
                new Class<?>[] {Connection.class},
                (_, method, args) -> {
                    Object result = invokeUnwrapping(delegate, method, args);
                    if (result instanceof PreparedStatement statement) {
                        String sql = (args != null && args.length > 0 && args[0] instanceof String s) ? s : "";
                        return wrapStatement(statement, PreparedStatement.class, queryCount, executedSqls, sql);
                    }
                    if (result instanceof Statement statement) {
                        return wrapStatement(statement, Statement.class, queryCount, executedSqls, "");
                    }
                    return result;
                });
    }

    private static <T extends Statement> T wrapStatement(T delegate, Class<T> iface, AtomicInteger queryCount, List<String> executedSqls, String preparedSql)
    {
        return iface.cast(Proxy.newProxyInstance(
                iface.getClassLoader(),
                new Class<?>[] {iface},
                (_, method, args) -> {
                    if (method.getName().startsWith("execute")) {
                        queryCount.incrementAndGet();
                        String sql = !preparedSql.isEmpty()
                                ? preparedSql
                                : (args != null && args.length > 0 && args[0] instanceof String s ? s : "");
                        synchronized (executedSqls) {
                            executedSqls.add(sql);
                        }
                    }
                    return invokeUnwrapping(delegate, method, args);
                }));
    }

    private static Object invokeUnwrapping(Object delegate, Method method, Object[] args)
            throws Throwable
    {
        try {
            return method.invoke(delegate, args);
        }
        catch (InvocationTargetException e) {
            throw e.getCause();
        }
    }

    private record CountingCatalog(
            TrinoJdbcCatalog catalog,
            AtomicInteger queryCountCounter,
            AtomicInteger pooledConnectionsCounter,
            AtomicInteger unpooledConnectionsCounter,
            List<String> sqlLog)
    {
        void resetCounters()
        {
            queryCountCounter.set(0);
            pooledConnectionsCounter.set(0);
            unpooledConnectionsCounter.set(0);
            synchronized (sqlLog) {
                sqlLog.clear();
            }
        }

        int queryCount()
        {
            return queryCountCounter.get();
        }

        int pooledConnections()
        {
            return pooledConnectionsCounter.get();
        }

        int unpooledConnections()
        {
            return unpooledConnectionsCounter.get();
        }

        List<String> executedSqls()
        {
            synchronized (sqlLog) {
                return ImmutableList.copyOf(sqlLog);
            }
        }
    }
}
