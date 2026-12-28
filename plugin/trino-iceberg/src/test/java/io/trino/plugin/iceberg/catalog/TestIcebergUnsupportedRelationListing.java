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
package io.trino.plugin.iceberg.catalog;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.reflect.Reflection;
import io.trino.filesystem.TrinoFileSystemFactory;
import io.trino.metastore.TableInfo;
import io.trino.plugin.hive.orc.OrcReaderConfig;
import io.trino.plugin.hive.orc.OrcWriterConfig;
import io.trino.plugin.hive.parquet.ParquetReaderConfig;
import io.trino.plugin.hive.parquet.ParquetWriterConfig;
import io.trino.plugin.iceberg.CommitTaskData;
import io.trino.plugin.iceberg.DefaultIcebergFileSystemFactory;
import io.trino.plugin.iceberg.IcebergConfig;
import io.trino.plugin.iceberg.IcebergMetadata;
import io.trino.plugin.iceberg.IcebergSessionProperties;
import io.trino.plugin.iceberg.NdvSketchAlgorithm;
import io.trino.plugin.iceberg.TableStatisticsWriter;
import io.trino.plugin.iceberg.catalog.jdbc.IcebergJdbcCatalogConfig.SchemaVersion;
import io.trino.plugin.iceberg.catalog.jdbc.IcebergJdbcClient;
import io.trino.plugin.iceberg.catalog.jdbc.IcebergJdbcConnectionFactory;
import io.trino.plugin.iceberg.catalog.jdbc.TrinoJdbcCatalog;
import io.trino.plugin.iceberg.catalog.nessie.TrinoNessieCatalog;
import io.trino.plugin.iceberg.catalog.snowflake.TrinoSnowflakeCatalog;
import io.trino.plugin.iceberg.encryption.IcebergEncryptionConfig;
import io.trino.spi.NodeVersion;
import io.trino.spi.catalog.CatalogName;
import io.trino.spi.connector.ConnectorExpressionEvaluator;
import io.trino.spi.connector.ConnectorMetadata;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.SchemaTableName;
import io.trino.testing.TestingConnectorSession;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.jdbc.JdbcCatalog;
import org.apache.iceberg.nessie.NessieIcebergClient;
import org.apache.iceberg.snowflake.SnowflakeCatalog;
import org.junit.jupiter.api.Test;
import org.projectnessie.client.api.NessieApiV2;

import java.lang.reflect.InvocationHandler;
import java.sql.Driver;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static com.google.common.util.concurrent.MoreExecutors.newDirectExecutorService;
import static io.airlift.json.JsonCodec.jsonCodec;
import static io.airlift.units.Duration.ZERO;
import static io.trino.hdfs.HdfsTestUtils.HDFS_FILE_SYSTEM_FACTORY;
import static io.trino.metastore.TableInfo.ExtendedRelationType.OTHER_VIEW;
import static io.trino.metastore.TableInfo.ExtendedRelationType.TABLE;
import static io.trino.metastore.TableInfo.ExtendedRelationType.TRINO_MATERIALIZED_VIEW;
import static io.trino.metastore.TableInfo.ExtendedRelationType.TRINO_VIEW;
import static io.trino.plugin.iceberg.IcebergTestUtils.FILE_IO_FACTORY;
import static io.trino.plugin.iceberg.IcebergTestUtils.TABLE_STATISTICS_READER;
import static io.trino.plugin.iceberg.delete.DeletionVectorWriter.UNSUPPORTED_DELETION_VECTOR_WRITER;
import static io.trino.sql.planner.TestingPlannerContext.PLANNER_CONTEXT;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestIcebergUnsupportedRelationListing
{
    private static final ConnectorSession SESSION = TestingConnectorSession.builder()
            .setPropertyMetadata(new IcebergSessionProperties(
                    new IcebergConfig(),
                    new IcebergEncryptionConfig(),
                    new OrcReaderConfig(),
                    new OrcWriterConfig(),
                    new ParquetReaderConfig(),
                    new ParquetWriterConfig())
                    .getSessionProperties())
            .build();

    private static final IcebergTableOperationsProvider FAILING_TABLE_OPERATIONS_PROVIDER =
            (_, _, _, _, _, _) -> {
                throw new AssertionError("Unexpected createTableOperations call");
            };

    private static final TrinoFileSystemFactory FAILING_FILE_SYSTEM_FACTORY =
            _ -> {
                throw new AssertionError("Unexpected TrinoFileSystemFactory.create call");
            };

    @Test
    public void testJdbcCatalogListMaterializedViewsMakesNoRpc()
    {
        Driver failingDriver = Reflection.newProxy(Driver.class, (_, method, _) -> {
            throw new AssertionError("Unexpected JDBC driver call: " + method.getName());
        });

        JdbcCatalog failingJdbcCatalog = new JdbcCatalog()
        {
            @Override
            public List<Namespace> listNamespaces()
            {
                throw new AssertionError("Unexpected JdbcCatalog.listNamespaces() call");
            }

            @Override
            public List<Namespace> listNamespaces(Namespace namespace)
            {
                throw new AssertionError("Unexpected JdbcCatalog.listNamespaces(Namespace) call");
            }

            @Override
            public boolean namespaceExists(Namespace namespace)
            {
                throw new AssertionError("Unexpected JdbcCatalog.namespaceExists call");
            }

            @Override
            public List<TableIdentifier> listTables(Namespace namespace)
            {
                throw new AssertionError("Unexpected JdbcCatalog.listTables call");
            }

            @Override
            public List<TableIdentifier> listViews(Namespace namespace)
            {
                throw new AssertionError("Unexpected JdbcCatalog.listViews call");
            }
        };

        for (SchemaVersion schemaVersion : SchemaVersion.values()) {
            IcebergJdbcClient jdbcClient = new IcebergJdbcClient(
                    new IcebergJdbcConnectionFactory(failingDriver, "jdbc:unused", Optional.empty(), Optional.empty()),
                    "iceberg_jdbc",
                    schemaVersion);
            TrinoJdbcCatalog catalog = new TrinoJdbcCatalog(
                    new CatalogName("iceberg_jdbc"),
                    TESTING_TYPE_MANAGER,
                    FAILING_TABLE_OPERATIONS_PROVIDER,
                    failingJdbcCatalog,
                    jdbcClient,
                    FAILING_FILE_SYSTEM_FACTORY,
                    FILE_IO_FACTORY,
                    false,
                    "file:///unused",
                    schemaVersion,
                    directExecutor());
            ConnectorMetadata metadata = createIcebergMetadata(catalog);

            assertThat(catalog.listMaterializedViews(SESSION, Optional.empty())).isEmpty();
            assertThat(catalog.listMaterializedViews(SESSION, Optional.of("test_schema"))).isEmpty();
            assertThat(metadata.listMaterializedViews(SESSION, Optional.empty())).isEmpty();
            assertThat(metadata.listMaterializedViews(SESSION, Optional.of("test_schema"))).isEmpty();
            assertThat(metadata.getMaterializedViews(SESSION, Optional.empty())).isEmpty();
            assertThat(metadata.getMaterializedViews(SESSION, Optional.of("test_schema"))).isEmpty();

            assertThatThrownBy(() -> catalog.listTables(SESSION, Optional.empty()))
                    .isInstanceOf(AssertionError.class)
                    .hasMessageContaining("listNamespaces");
        }
    }

    @Test
    public void testNessieCatalogListViewsAndMaterializedViewsMakeNoRpc()
    {
        NessieApiV2 failingNessieApi = Reflection.newProxy(NessieApiV2.class, (_, method, _) -> {
            throw new AssertionError("Unexpected NessieApiV2 call: " + method.getName());
        });
        NessieIcebergClient failingNessieClient = new NessieIcebergClient(failingNessieApi, "main", null, ImmutableMap.of())
        {
            @Override
            public List<Namespace> listNamespaces(Namespace namespace)
            {
                throw new AssertionError("Unexpected NessieIcebergClient.listNamespaces call");
            }

            @Override
            public Map<String, String> loadNamespaceMetadata(Namespace namespace)
            {
                throw new AssertionError("Unexpected NessieIcebergClient.loadNamespaceMetadata call");
            }

            @Override
            public List<TableIdentifier> listTables(Namespace namespace)
            {
                throw new AssertionError("Unexpected NessieIcebergClient.listTables call");
            }

            @Override
            public List<TableIdentifier> listViews(Namespace namespace)
            {
                throw new AssertionError("Unexpected NessieIcebergClient.listViews call");
            }
        };

        TrinoNessieCatalog catalog = new TrinoNessieCatalog(
                new CatalogName("iceberg_nessie"),
                TESTING_TYPE_MANAGER,
                FAILING_FILE_SYSTEM_FACTORY,
                FILE_IO_FACTORY,
                FAILING_TABLE_OPERATIONS_PROVIDER,
                failingNessieClient,
                "file:///unused",
                false);
        ConnectorMetadata metadata = createIcebergMetadata(catalog);

        assertThat(catalog.listViews(SESSION, Optional.empty())).isEmpty();
        assertThat(catalog.listViews(SESSION, Optional.of("test_schema"))).isEmpty();
        assertThat(catalog.listMaterializedViews(SESSION, Optional.empty())).isEmpty();
        assertThat(catalog.listMaterializedViews(SESSION, Optional.of("test_schema"))).isEmpty();

        assertThat(metadata.listViews(SESSION, Optional.empty())).isEmpty();
        assertThat(metadata.listViews(SESSION, Optional.of("test_schema"))).isEmpty();
        assertThat(metadata.getViews(SESSION, Optional.empty())).isEmpty();
        assertThat(metadata.getViews(SESSION, Optional.of("test_schema"))).isEmpty();
        assertThat(metadata.listMaterializedViews(SESSION, Optional.empty())).isEmpty();
        assertThat(metadata.listMaterializedViews(SESSION, Optional.of("test_schema"))).isEmpty();
        assertThat(metadata.getMaterializedViews(SESSION, Optional.empty())).isEmpty();
        assertThat(metadata.getMaterializedViews(SESSION, Optional.of("test_schema"))).isEmpty();

        assertThatThrownBy(() -> catalog.listTables(SESSION, Optional.empty()))
                .isInstanceOf(AssertionError.class)
                .hasMessageContaining("listTables");
    }

    @Test
    public void testSnowflakeCatalogListViewsAndMaterializedViewsMakeNoRpc()
    {
        SnowflakeCatalog failingSnowflakeCatalog = new SnowflakeCatalog()
        {
            @Override
            public List<Namespace> listNamespaces(Namespace namespace)
            {
                throw new AssertionError("Unexpected SnowflakeCatalog.listNamespaces call");
            }

            @Override
            public boolean namespaceExists(Namespace namespace)
            {
                throw new AssertionError("Unexpected SnowflakeCatalog.namespaceExists call");
            }

            @Override
            public List<TableIdentifier> listTables(Namespace namespace)
            {
                throw new AssertionError("Unexpected SnowflakeCatalog.listTables call");
            }

            @Override
            public Map<String, String> loadNamespaceMetadata(Namespace namespace)
            {
                throw new AssertionError("Unexpected SnowflakeCatalog.loadNamespaceMetadata call");
            }
        };

        TrinoSnowflakeCatalog catalog = new TrinoSnowflakeCatalog(
                failingSnowflakeCatalog,
                new CatalogName("iceberg_snowflake"),
                TESTING_TYPE_MANAGER,
                FAILING_FILE_SYSTEM_FACTORY,
                FILE_IO_FACTORY,
                FAILING_TABLE_OPERATIONS_PROVIDER,
                "test_db");
        ConnectorMetadata metadata = createIcebergMetadata(catalog);

        assertThat(catalog.listViews(SESSION, Optional.empty())).isEmpty();
        assertThat(catalog.listViews(SESSION, Optional.of("test_schema"))).isEmpty();
        assertThat(catalog.listMaterializedViews(SESSION, Optional.empty())).isEmpty();
        assertThat(catalog.listMaterializedViews(SESSION, Optional.of("test_schema"))).isEmpty();

        assertThat(metadata.listViews(SESSION, Optional.empty())).isEmpty();
        assertThat(metadata.listViews(SESSION, Optional.of("test_schema"))).isEmpty();
        assertThat(metadata.getViews(SESSION, Optional.empty())).isEmpty();
        assertThat(metadata.getViews(SESSION, Optional.of("test_schema"))).isEmpty();
        assertThat(metadata.listMaterializedViews(SESSION, Optional.empty())).isEmpty();
        assertThat(metadata.listMaterializedViews(SESSION, Optional.of("test_schema"))).isEmpty();
        assertThat(metadata.getMaterializedViews(SESSION, Optional.empty())).isEmpty();
        assertThat(metadata.getMaterializedViews(SESSION, Optional.of("test_schema"))).isEmpty();

        assertThatThrownBy(() -> catalog.listTables(SESSION, Optional.empty()))
                .isInstanceOf(AssertionError.class)
                .hasMessageContaining("listNamespaces");
    }

    @Test
    public void testDefaultListMaterializedViewsFiltersListTables()
    {
        SchemaTableName table = new SchemaTableName("test_schema", "table1");
        SchemaTableName view = new SchemaTableName("test_schema", "view1");
        SchemaTableName otherView = new SchemaTableName("test_schema", "other_view1");
        SchemaTableName materializedView = new SchemaTableName("test_schema", "mv1");

        TrinoCatalog catalog = Reflection.newProxy(TrinoCatalog.class, (proxy, method, args) -> {
            if (method.getName().equals("listTables")) {
                return ImmutableList.of(
                        new TableInfo(table, TABLE),
                        new TableInfo(view, TRINO_VIEW),
                        new TableInfo(otherView, OTHER_VIEW),
                        new TableInfo(materializedView, TRINO_MATERIALIZED_VIEW));
            }
            if (method.isDefault()) {
                return InvocationHandler.invokeDefault(proxy, method, args);
            }
            throw new AssertionError("Unexpected TrinoCatalog call: " + method.getName());
        });
        ConnectorMetadata metadata = createIcebergMetadata(catalog);

        assertThat(catalog.listMaterializedViews(SESSION, Optional.of("test_schema")))
                .containsExactly(materializedView);
        assertThat(metadata.listMaterializedViews(SESSION, Optional.of("test_schema")))
                .containsExactly(materializedView);
    }

    private static ConnectorMetadata createIcebergMetadata(TrinoCatalog catalog)
    {
        return new IcebergMetadata(
                new CatalogName("iceberg"),
                PLANNER_CONTEXT.getTypeManager(),
                jsonCodec(CommitTaskData.class),
                catalog,
                new DefaultIcebergFileSystemFactory(HDFS_FILE_SYSTEM_FACTORY),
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
}
