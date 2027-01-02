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
import com.google.common.collect.ImmutableMultimap;
import com.google.common.collect.ImmutableSet;
import com.google.inject.AbstractModule;
import com.google.inject.Injector;
import com.google.inject.Provides;
import com.google.inject.Scopes;
import io.airlift.bootstrap.Bootstrap;
import io.airlift.json.JsonModule;
import io.trino.filesystem.TrinoFileSystemFactory;
import io.trino.filesystem.cache.NoopSplitAffinityProvider;
import io.trino.filesystem.cache.SplitAffinityProvider;
import io.trino.filesystem.hdfs.HdfsFileSystemFactory;
import io.trino.hdfs.HdfsEnvironment;
import io.trino.hdfs.TrinoHdfsFileSystemStats;
import io.trino.metastore.Column;
import io.trino.metastore.Database;
import io.trino.metastore.HiveMetastoreFactory;
import io.trino.metastore.PrincipalPrivileges;
import io.trino.metastore.RawHiveMetastoreFactory;
import io.trino.metastore.Table;
import io.trino.plugin.base.ConnectorContextModule;
import io.trino.plugin.deltalake.metastore.DeltaLakeMetastore;
import io.trino.plugin.deltalake.metastore.DeltaLakeMetastoreModule;
import io.trino.plugin.deltalake.metastore.HiveMetastoreBackedDeltaLakeMetastore;
import io.trino.plugin.deltalake.transactionlog.MetadataEntry;
import io.trino.plugin.deltalake.transactionlog.ProtocolEntry;
import io.trino.plugin.deltalake.transactionlog.TableSnapshot;
import io.trino.plugin.hive.parquet.ParquetReaderConfig;
import io.trino.plugin.hive.parquet.ParquetWriterConfig;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.Assignment;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.ConnectorTableLayout;
import io.trino.spi.connector.ConnectorTableMetadata;
import io.trino.spi.connector.ProjectionApplicationResult;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.expression.ConnectorExpression;
import io.trino.spi.expression.Constant;
import io.trino.spi.expression.FieldDereference;
import io.trino.spi.expression.Variable;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.type.BooleanType;
import io.trino.spi.type.DateType;
import io.trino.spi.type.DoubleType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarcharType;
import io.trino.testing.TestingConnectorContext;
import io.trino.testing.TestingConnectorSession;
import io.trino.tests.BogusType;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.io.File;
import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.UUID;

import static com.google.common.base.Verify.verify;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.io.MoreFiles.deleteRecursively;
import static com.google.common.io.RecursiveDeleteOption.ALLOW_INSECURE;
import static io.airlift.testing.Closeables.closeAll;
import static io.trino.hdfs.HdfsTestUtils.HDFS_ENVIRONMENT;
import static io.trino.hdfs.HdfsTestUtils.HDFS_FILE_SYSTEM_STATS;
import static io.trino.metastore.HiveType.HIVE_STRING;
import static io.trino.plugin.deltalake.DeltaLakeColumnType.REGULAR;
import static io.trino.plugin.deltalake.DeltaLakeMetadata.DELTA_STORAGE_FORMAT;
import static io.trino.plugin.deltalake.DeltaLakeMetadata.PATH_PROPERTY;
import static io.trino.plugin.deltalake.DeltaLakeTableProperties.COLUMN_MAPPING_MODE_PROPERTY;
import static io.trino.plugin.deltalake.DeltaLakeTableProperties.LOCATION_PROPERTY;
import static io.trino.plugin.deltalake.DeltaLakeTableProperties.PARTITIONED_BY_PROPERTY;
import static io.trino.plugin.deltalake.DeltaTestingConnectorSession.SESSION;
import static io.trino.plugin.deltalake.TestingDeltaLakeUtils.copyDirectoryContents;
import static io.trino.plugin.deltalake.metastore.DeltaTableType.MANAGED_TABLE;
import static io.trino.plugin.deltalake.metastore.HiveMetastoreBackedDeltaLakeMetastore.TABLE_PROVIDER_PROPERTY;
import static io.trino.plugin.deltalake.metastore.HiveMetastoreBackedDeltaLakeMetastore.TABLE_PROVIDER_VALUE;
import static io.trino.plugin.hive.TableType.EXTERNAL_TABLE;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.connector.RetryMode.NO_RETRIES;
import static io.trino.spi.connector.SaveMode.FAIL;
import static io.trino.spi.security.PrincipalType.USER;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.TimestampType.TIMESTAMP_MILLIS;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static java.nio.file.Files.createTempDirectory;
import static java.util.Locale.ENGLISH;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestDeltaLakeMetadata
{
    private static final String DATABASE_NAME = "mock_database";

    private static final ColumnMetadata BIGINT_COLUMN_1 = new ColumnMetadata("bigint_column1", BIGINT);
    private static final ColumnMetadata BIGINT_COLUMN_2 = new ColumnMetadata("bigint_column2", BIGINT);
    private static final ColumnMetadata TIMESTAMP_COLUMN = new ColumnMetadata("timestamp_column", TIMESTAMP_MILLIS);
    private static final ColumnMetadata MISSING_COLUMN = new ColumnMetadata("missing_column", BIGINT);

    private static final RowType BOGUS_ROW_FIELD = RowType.from(ImmutableList.of(
            new RowType.Field(Optional.of("test_field"), BogusType.BOGUS)));
    private static final RowType NESTED_ROW_FIELD = RowType.from(ImmutableList.of(
            new RowType.Field(Optional.of("child1"), INTEGER),
            new RowType.Field(Optional.of("child2"), INTEGER)));

    private static final DeltaLakeColumnHandle BOOLEAN_COLUMN_HANDLE =
            new DeltaLakeColumnHandle("boolean_column_name", BooleanType.BOOLEAN, OptionalInt.empty(), "boolean_column_name", BooleanType.BOOLEAN, REGULAR, Optional.empty());
    private static final DeltaLakeColumnHandle DOUBLE_COLUMN_HANDLE =
            new DeltaLakeColumnHandle("double_column_name", DoubleType.DOUBLE, OptionalInt.empty(), "double_column_name", DoubleType.DOUBLE, REGULAR, Optional.empty());
    private static final DeltaLakeColumnHandle BOGUS_COLUMN_HANDLE =
            new DeltaLakeColumnHandle("bogus_column_name", BogusType.BOGUS, OptionalInt.empty(), "bogus_column_name", BogusType.BOGUS, REGULAR, Optional.empty());
    private static final DeltaLakeColumnHandle VARCHAR_COLUMN_HANDLE =
            new DeltaLakeColumnHandle("varchar_column_name", VarcharType.VARCHAR, OptionalInt.empty(), "varchar_column_name", VarcharType.VARCHAR, REGULAR, Optional.empty());
    private static final DeltaLakeColumnHandle DATE_COLUMN_HANDLE =
            new DeltaLakeColumnHandle("date_column_name", DateType.DATE, OptionalInt.empty(), "date_column_name", DateType.DATE, REGULAR, Optional.empty());
    private static final DeltaLakeColumnHandle NESTED_COLUMN_HANDLE =
            new DeltaLakeColumnHandle("nested_column_name", NESTED_ROW_FIELD, OptionalInt.empty(), "nested_column_name", NESTED_ROW_FIELD, REGULAR, Optional.empty());
    private static final DeltaLakeColumnHandle EXPECTED_NESTED_COLUMN_HANDLE =
            new DeltaLakeColumnHandle(
                    "nested_column_name",
                    NESTED_ROW_FIELD,
                    OptionalInt.empty(),
                    "nested_column_name",
                    NESTED_ROW_FIELD,
                    REGULAR,
                    Optional.of(new DeltaLakeColumnProjectionInfo(INTEGER, ImmutableList.of(1), ImmutableList.of("child2"))));

    private static final Map<String, ColumnHandle> SYNTHETIC_COLUMN_ASSIGNMENTS = ImmutableMap.of(
            "test_synthetic_column_name_1", BOGUS_COLUMN_HANDLE,
            "test_synthetic_column_name_2", VARCHAR_COLUMN_HANDLE);
    private static final Map<String, ColumnHandle> NESTED_COLUMN_ASSIGNMENTS = ImmutableMap.of("nested_column_name", NESTED_COLUMN_HANDLE);
    private static final Map<String, ColumnHandle> EXPECTED_NESTED_COLUMN_ASSIGNMENTS = ImmutableMap.of("nested_column_name#child2", EXPECTED_NESTED_COLUMN_HANDLE);

    private static final ConnectorExpression DOUBLE_PROJECTION = new Variable("double_projection", DoubleType.DOUBLE);
    private static final ConnectorExpression BOOLEAN_PROJECTION = new Variable("boolean_projection", BooleanType.BOOLEAN);
    private static final ConnectorExpression DEREFERENCE_PROJECTION = new FieldDereference(
            BOGUS_ROW_FIELD,
            new Constant(1, BOGUS_ROW_FIELD),
            0);
    private static final ConnectorExpression NESTED_DEREFERENCE_PROJECTION = new FieldDereference(
            INTEGER,
            new Variable("nested_column_name", NESTED_ROW_FIELD),
            1);
    private static final ConnectorExpression EXPECTED_NESTED_DEREFERENCE_PROJECTION = new Variable(
            "nested_column_name#child2",
            INTEGER);

    private static final List<ConnectorExpression> SIMPLE_COLUMN_PROJECTIONS =
            ImmutableList.of(DOUBLE_PROJECTION, BOOLEAN_PROJECTION);
    private static final List<ConnectorExpression> DEREFERENCE_COLUMN_PROJECTIONS =
            ImmutableList.of(DOUBLE_PROJECTION, DEREFERENCE_PROJECTION, BOOLEAN_PROJECTION);
    private static final List<ConnectorExpression> NESTED_DEREFERENCE_COLUMN_PROJECTIONS =
            ImmutableList.of(NESTED_DEREFERENCE_PROJECTION);
    private static final List<ConnectorExpression> EXPECTED_NESTED_DEREFERENCE_COLUMN_PROJECTIONS =
            ImmutableList.of(EXPECTED_NESTED_DEREFERENCE_PROJECTION);

    private static final Set<DeltaLakeColumnHandle> PREDICATE_COLUMNS =
            ImmutableSet.of(BOOLEAN_COLUMN_HANDLE, DOUBLE_COLUMN_HANDLE);

    private File temporaryCatalogDirectory;
    private DeltaLakeMetadataFactory deltaLakeMetadataFactory;
    private DeltaLakeMetastore deltaLakeMetastore;

    @BeforeAll
    public void setUp()
            throws IOException
    {
        temporaryCatalogDirectory = createTempDirectory("HiveCatalog").toFile();
        Injector injector = createInjector();

        deltaLakeMetadataFactory = injector.getInstance(DeltaLakeMetadataFactory.class);

        deltaLakeMetastore = injector.getInstance(DeltaLakeMetastore.class);
        createDatabase(DATABASE_NAME);
    }

    private Injector createInjector()
    {
        Map<String, String> config = ImmutableMap.<String, String>builder()
                .put("hive.metastore", "file")
                .put("hive.metastore.catalog.dir", temporaryCatalogDirectory.getPath())
                .put("hive.metastore-cache-ttl", "1h")
                .buildOrThrow();

        TestingConnectorContext context = new TestingConnectorContext();
        Bootstrap app = new Bootstrap(
                // connector dependencies
                new JsonModule(),
                new ConnectorContextModule("test", context),
                // connector modules
                new DeltaLakeSecurityModule(),
                new DeltaLakeMetastoreModule(),
                new DeltaLakeModule(),
                new TestingDeltaLakeExtensionsModule(),
                // test setup
                binder -> {
                    binder.bind(HdfsEnvironment.class).toInstance(HDFS_ENVIRONMENT);
                    binder.bind(TrinoHdfsFileSystemStats.class).toInstance(HDFS_FILE_SYSTEM_STATS);
                    binder.bind(TrinoFileSystemFactory.class).to(HdfsFileSystemFactory.class).in(Scopes.SINGLETON);
                    binder.bind(SplitAffinityProvider.class).toInstance(new NoopSplitAffinityProvider());
                },
                new AbstractModule()
                {
                    @Provides
                    public DeltaLakeMetastore getDeltaLakeMetastore(@RawHiveMetastoreFactory HiveMetastoreFactory hiveMetastoreFactory)
                    {
                        return new HiveMetastoreBackedDeltaLakeMetastore(hiveMetastoreFactory.createMetastore(Optional.empty()));
                    }
                });

        return app
                .doNotInitializeLogging()
                .setRequiredConfigurationProperties(config)
                .initialize();
    }

    private void createDatabase(String databaseName)
    {
        deltaLakeMetastore.createDatabase(Database.builder()
                .setDatabaseName(databaseName)
                .setOwnerName(Optional.of("test"))
                .setOwnerType(Optional.of(USER))
                .setLocation(Optional.empty())
                .build());
    }

    @AfterAll
    public void tearDown()
            throws Exception
    {
        closeAll(() -> deleteRecursively(temporaryCatalogDirectory.toPath(), ALLOW_INSECURE));
        temporaryCatalogDirectory = null;
    }

    @Test
    public void testGetNewTableLayout()
    {
        DeltaLakeMetadata deltaLakeMetadata = deltaLakeMetadataFactory.create(SESSION.getIdentity());
        Optional<ConnectorTableLayout> newTableLayout = deltaLakeMetadata.getNewTableLayout(
                SESSION,
                newTableMetadata(
                        ImmutableList.of(BIGINT_COLUMN_1, BIGINT_COLUMN_2),
                        ImmutableList.of(BIGINT_COLUMN_2)));

        assertThat(newTableLayout).isPresent();

        // should not have ConnectorPartitioningHandle since DeltaLake does not support bucketing
        assertThat(newTableLayout.get().getPartitioning()).isNotPresent();

        assertThat(newTableLayout.get().getPartitionColumns())
                .isEqualTo(ImmutableList.of(BIGINT_COLUMN_2.getName()));

        deltaLakeMetadata.cleanupQuery(SESSION);
    }

    @Test
    public void testGetNewTableLayoutNoPartitionColumns()
    {
        DeltaLakeMetadata deltaLakeMetadata = deltaLakeMetadataFactory.create(SESSION.getIdentity());
        assertThat(deltaLakeMetadata.getNewTableLayout(
                SESSION,
                newTableMetadata(
                        ImmutableList.of(BIGINT_COLUMN_1, BIGINT_COLUMN_2),
                        ImmutableList.of())))
                .isNotPresent();

        deltaLakeMetadata.cleanupQuery(SESSION);
    }

    @Test
    public void testGetNewTableLayoutInvalidPartitionColumns()
    {
        DeltaLakeMetadata deltaLakeMetadata = deltaLakeMetadataFactory.create(SESSION.getIdentity());
        assertThatThrownBy(() -> deltaLakeMetadata.getNewTableLayout(
                SESSION,
                newTableMetadata(
                        ImmutableList.of(BIGINT_COLUMN_1, BIGINT_COLUMN_2),
                        ImmutableList.of(BIGINT_COLUMN_2, MISSING_COLUMN))))
                .isInstanceOf(TrinoException.class)
                .hasMessage("Table property 'partitioned_by' contained column names which do not exist: [missing_column]");

        assertThatThrownBy(() -> deltaLakeMetadata.getNewTableLayout(
                SESSION,
                newTableMetadata(
                        ImmutableList.of(TIMESTAMP_COLUMN, BIGINT_COLUMN_2),
                        ImmutableList.of(BIGINT_COLUMN_2))))
                .isInstanceOf(TrinoException.class)
                .hasMessage("Unsupported type: timestamp(3)");

        deltaLakeMetadata.cleanupQuery(SESSION);
    }

    @Test
    public void testGetInsertLayout()
    {
        DeltaLakeMetadata deltaLakeMetadata = deltaLakeMetadataFactory.create(SESSION.getIdentity());

        ConnectorTableMetadata tableMetadata = newTableMetadata(
                ImmutableList.of(BIGINT_COLUMN_1, BIGINT_COLUMN_2),
                ImmutableList.of(BIGINT_COLUMN_1));

        deltaLakeMetadata.createTable(SESSION, tableMetadata, FAIL);

        Optional<ConnectorTableLayout> insertLayout = deltaLakeMetadata
                .getInsertLayout(
                        SESSION,
                        deltaLakeMetadata.getTableHandle(SESSION, tableMetadata.getTable(), Optional.empty(), Optional.empty()));

        assertThat(insertLayout).isPresent();

        assertThat(insertLayout.get().getPartitioning()).isNotPresent();

        assertThat(insertLayout.get().getPartitionColumns())
                .isEqualTo(getPartitionColumnNames(ImmutableList.of(BIGINT_COLUMN_1)));

        deltaLakeMetadata.cleanupQuery(SESSION);
    }

    private ConnectorTableMetadata newTableMetadata(List<ColumnMetadata> tableColumns, List<ColumnMetadata> partitionTableColumns)
    {
        return new ConnectorTableMetadata(
                newMockSchemaTableName(),
                tableColumns,
                ImmutableMap.of(
                        PARTITIONED_BY_PROPERTY, getPartitionColumnNames(partitionTableColumns),
                        COLUMN_MAPPING_MODE_PROPERTY, "none"));
    }

    @Test
    public void testGetInsertLayoutTableUnpartitioned()
    {
        DeltaLakeMetadata deltaLakeMetadata = deltaLakeMetadataFactory.create(SESSION.getIdentity());

        ConnectorTableMetadata tableMetadata = newTableMetadata(
                ImmutableList.of(BIGINT_COLUMN_1),
                ImmutableList.of());

        deltaLakeMetadata.createTable(SESSION, tableMetadata, FAIL);

        // should return empty insert layout since table exists but is unpartitioned
        assertThat(deltaLakeMetadata.getInsertLayout(
                SESSION,
                deltaLakeMetadata.getTableHandle(SESSION, tableMetadata.getTable(), Optional.empty(), Optional.empty())))
                .isNotPresent();

        deltaLakeMetadata.cleanupQuery(SESSION);
    }

    @Test
    public void testApplyProjection()
    {
        testApplyProjection(
                ImmutableSet.of(),
                SYNTHETIC_COLUMN_ASSIGNMENTS,
                SIMPLE_COLUMN_PROJECTIONS,
                SIMPLE_COLUMN_PROJECTIONS,
                ImmutableSet.of(BOGUS_COLUMN_HANDLE, VARCHAR_COLUMN_HANDLE),
                SYNTHETIC_COLUMN_ASSIGNMENTS);
        testApplyProjection(
                // table handle already contains subset of expected projected columns
                ImmutableSet.of(BOGUS_COLUMN_HANDLE),
                SYNTHETIC_COLUMN_ASSIGNMENTS,
                SIMPLE_COLUMN_PROJECTIONS,
                SIMPLE_COLUMN_PROJECTIONS,
                ImmutableSet.of(BOGUS_COLUMN_HANDLE, VARCHAR_COLUMN_HANDLE),
                SYNTHETIC_COLUMN_ASSIGNMENTS);
        testApplyProjection(
                // table handle already contains superset of expected projected columns
                ImmutableSet.of(DOUBLE_COLUMN_HANDLE, BOOLEAN_COLUMN_HANDLE, DATE_COLUMN_HANDLE, BOGUS_COLUMN_HANDLE, VARCHAR_COLUMN_HANDLE),
                SYNTHETIC_COLUMN_ASSIGNMENTS,
                SIMPLE_COLUMN_PROJECTIONS,
                SIMPLE_COLUMN_PROJECTIONS,
                ImmutableSet.of(BOGUS_COLUMN_HANDLE, VARCHAR_COLUMN_HANDLE),
                SYNTHETIC_COLUMN_ASSIGNMENTS);
        testApplyProjection(
                // table handle has empty assignments
                ImmutableSet.of(DOUBLE_COLUMN_HANDLE, BOOLEAN_COLUMN_HANDLE, DATE_COLUMN_HANDLE, BOGUS_COLUMN_HANDLE, VARCHAR_COLUMN_HANDLE),
                ImmutableMap.of(),
                SIMPLE_COLUMN_PROJECTIONS,
                SIMPLE_COLUMN_PROJECTIONS,
                ImmutableSet.of(),
                ImmutableMap.of());
        testApplyProjection(
                ImmutableSet.of(DOUBLE_COLUMN_HANDLE, BOOLEAN_COLUMN_HANDLE, DATE_COLUMN_HANDLE, BOGUS_COLUMN_HANDLE, VARCHAR_COLUMN_HANDLE),
                ImmutableMap.of(),
                DEREFERENCE_COLUMN_PROJECTIONS,
                DEREFERENCE_COLUMN_PROJECTIONS,
                ImmutableSet.of(),
                ImmutableMap.of());
        testApplyProjection(
                ImmutableSet.of(NESTED_COLUMN_HANDLE),
                NESTED_COLUMN_ASSIGNMENTS,
                NESTED_DEREFERENCE_COLUMN_PROJECTIONS,
                EXPECTED_NESTED_DEREFERENCE_COLUMN_PROJECTIONS,
                ImmutableSet.of(EXPECTED_NESTED_COLUMN_HANDLE),
                EXPECTED_NESTED_COLUMN_ASSIGNMENTS);
    }

    private void testApplyProjection(
            Set<DeltaLakeColumnHandle> inputProjectedColumns,
            Map<String, ColumnHandle> inputAssignments,
            List<ConnectorExpression> inputProjections,
            List<ConnectorExpression> expectedProjections,
            Set<DeltaLakeColumnHandle> expectedProjectedColumns,
            Map<String, ColumnHandle> expectedAssignments)
    {
        DeltaLakeMetadata deltaLakeMetadata = deltaLakeMetadataFactory.create(SESSION.getIdentity());

        ProjectionApplicationResult<ConnectorTableHandle> projection = deltaLakeMetadata
                .applyProjection(
                        SESSION,
                        createDeltaLakeTableHandle(inputProjectedColumns, PREDICATE_COLUMNS),
                        inputProjections,
                        inputAssignments)
                .get();

        assertThat(((DeltaLakeTableHandle) projection.getHandle()).getProjectedColumns())
                .isEqualTo(Optional.of(expectedProjectedColumns));

        assertThat(projection.getProjections())
                .usingRecursiveComparison()
                .isEqualTo(expectedProjections);

        assertThat(projection.getAssignments())
                .usingRecursiveComparison()
                .isEqualTo(createNewColumnAssignments(expectedAssignments));

        assertThat(projection.isPrecalculateStatistics())
                .isFalse();

        deltaLakeMetadata.cleanupQuery(SESSION);
    }

    @Test
    public void testApplyProjectionWithEmptyResult()
    {
        DeltaLakeMetadata deltaLakeMetadata = deltaLakeMetadataFactory.create(SESSION.getIdentity());

        assertThat(deltaLakeMetadata
                .applyProjection(
                        SESSION,
                        createDeltaLakeTableHandle(
                                ImmutableSet.of(BOGUS_COLUMN_HANDLE, VARCHAR_COLUMN_HANDLE),
                                PREDICATE_COLUMNS),
                        SIMPLE_COLUMN_PROJECTIONS,
                        SYNTHETIC_COLUMN_ASSIGNMENTS))
                .isEmpty();

        assertThat(deltaLakeMetadata
                .applyProjection(
                        SESSION,
                        createDeltaLakeTableHandle(ImmutableSet.of(), ImmutableSet.of()),
                        ImmutableList.of(),
                        ImmutableMap.of()))
                .isEmpty();

        deltaLakeMetadata.cleanupQuery(SESSION);
    }

    @Test
    public void testInsertIntoFileSystemWithoutSynchronizer()
    {
        DeltaLakeMetadata deltaLakeMetadata = deltaLakeMetadataFactory.create(SESSION.getIdentity());

        // These file systems have no transaction log synchronizer, so enabling non-concurrent writes would not help
        for (String location : ImmutableList.of("wasb://container@account.blob.core.windows.net/table", "hdfs://namenode/table")) {
            String scheme = location.substring(0, location.indexOf(':'));
            assertTrinoExceptionThrownBy(() -> deltaLakeMetadata.beginInsert(SESSION, createDeltaLakeTableHandle(location), ImmutableList.of(), NO_RETRIES))
                    .hasErrorCode(NOT_SUPPORTED)
                    .hasMessage("Cannot write to table in %s; %s not supported".formatted(location, scheme));
        }
    }

    @Test
    public void testGetInputInfoForPartitionedTable()
    {
        DeltaLakeMetadata deltaLakeMetadata = deltaLakeMetadataFactory.create(SESSION.getIdentity());
        ConnectorTableMetadata tableMetadata = newTableMetadata(
                ImmutableList.of(BIGINT_COLUMN_1, BIGINT_COLUMN_2),
                ImmutableList.of(BIGINT_COLUMN_1));
        deltaLakeMetadata.createTable(SESSION, tableMetadata, FAIL);
        DeltaLakeTableHandle tableHandle = (DeltaLakeTableHandle) deltaLakeMetadata.getTableHandle(SESSION, tableMetadata.getTable(), Optional.empty(), Optional.empty());
        assertThat(deltaLakeMetadata.getInfo(SESSION, tableHandle)).isEqualTo(Optional.of(new DeltaLakeInputInfo(true, 0)));
        deltaLakeMetadata.cleanupQuery(SESSION);
    }

    @Test
    public void testGetInputInfoForUnPartitionedTable()
    {
        DeltaLakeMetadata deltaLakeMetadata = deltaLakeMetadataFactory.create(SESSION.getIdentity());
        ConnectorTableMetadata tableMetadata = newTableMetadata(
                ImmutableList.of(BIGINT_COLUMN_1, BIGINT_COLUMN_2),
                ImmutableList.of());
        deltaLakeMetadata.createTable(SESSION, tableMetadata, FAIL);
        DeltaLakeTableHandle tableHandle = (DeltaLakeTableHandle) deltaLakeMetadata.getTableHandle(SESSION, tableMetadata.getTable(), Optional.empty(), Optional.empty());
        assertThat(deltaLakeMetadata.getInfo(SESSION, tableHandle)).isEqualTo(Optional.of(new DeltaLakeInputInfo(false, 0)));
        deltaLakeMetadata.cleanupQuery(SESSION);
    }

    /**
     * @see deltalake.checksum
     * @see deltalake.checksum_missing_latest
     * @see deltalake.checksum_without_metadata
     * @see deltalake.checksum_without_protocol
     */
    @Test
    public void testGetTableHandleChecksum()
            throws Exception
    {
        ConnectorSession loadMetadataFromChecksumFileEnabledSession = loadMetadataFromChecksumFileSession(true);
        DeltaLakeMetadata checksumFileDeltaLakeMetadata = deltaLakeMetadataFactory.create(loadMetadataFromChecksumFileEnabledSession.getIdentity());

        ConnectorSession loadMetadataFromChecksumFileDisabledSession = loadMetadataFromChecksumFileSession(false);
        DeltaLakeMetadata transactionLogDeltaLakeMetadata = deltaLakeMetadataFactory.create(loadMetadataFromChecksumFileDisabledSession.getIdentity());

        // For a structurally-valid Delta table, we should see identical metadata and protocol information whether loaded from
        // the latest checksum file or from the Delta log. Additionally, if the checksum file for the latest commit is missing
        // or does not contain the requisite information, we should smoothly fall back to loading from the transaction log

        for (String fixture : ImmutableList.of(
                "deltalake/checksum",
                "deltalake/checksum_missing_latest",
                "deltalake/checksum_without_metadata",
                "deltalake/checksum_without_protocol")) {
            SchemaTableName tableName = registerFixtureTable(fixture);

            DeltaLakeTableHandle checksumTableHandle = (DeltaLakeTableHandle) checksumFileDeltaLakeMetadata.getTableHandle(
                    loadMetadataFromChecksumFileEnabledSession,
                    tableName,
                    Optional.empty(),
                    Optional.empty());
            DeltaLakeTableHandle transactionLogTableHandle = (DeltaLakeTableHandle) transactionLogDeltaLakeMetadata.getTableHandle(
                    loadMetadataFromChecksumFileDisabledSession,
                    tableName,
                    Optional.empty(),
                    Optional.empty());

            assertThat(checksumTableHandle.getMetadataEntry()).isEqualTo(transactionLogTableHandle.getMetadataEntry());
            assertThat(checksumTableHandle.getProtocolEntry()).isEqualTo(transactionLogTableHandle.getProtocolEntry());

            checksumFileDeltaLakeMetadata.cleanupQuery(loadMetadataFromChecksumFileEnabledSession);
            transactionLogDeltaLakeMetadata.cleanupQuery(loadMetadataFromChecksumFileDisabledSession);
        }
    }

    /**
     * @see deltalake.checksum
     */
    @Test
    public void testGetSnapshotAtReadVersionAfterNewCommit()
            throws Exception
    {
        ConnectorSession session = loadMetadataFromChecksumFileSession(true);
        DeltaLakeMetadata deltaLakeMetadata = deltaLakeMetadataFactory.create(session.getIdentity());
        SchemaTableName tableName = registerFixtureTable("deltalake/checksum");

        DeltaLakeTableHandle tableHandle = (DeltaLakeTableHandle) deltaLakeMetadata.getTableHandle(session, tableName, Optional.empty(), Optional.empty());
        assertThat(tableHandle.getReadVersion()).isEqualTo(1);

        // Commit a new version after the table handle was created
        Path transactionLogDirectory = Path.of(URI.create(tableHandle.getLocation())).resolve("_delta_log");
        Files.writeString(
                transactionLogDirectory.resolve("00000000000000000002.json"),
                """
                {"commitInfo":{"timestamp":1771884422000,"operation":"MANUAL UPDATE","operationParameters":{},"readVersion":1,"isolationLevel":"Serializable","isBlindAppend":false,"operationMetrics":{}}}
                """);

        // The snapshot stays at the read version of the table handle, not the newer latest version
        TableSnapshot snapshot = deltaLakeMetadata.getSnapshot(session, tableHandle);
        assertThat(snapshot.getVersion()).isEqualTo(1);

        deltaLakeMetadata.cleanupQuery(session);
    }

    /**
     * @see deltalake.checksum_invalid_json
     * @see deltalake.checksum_trailing_json_content
     * @see deltalake.checksum_invalid_json_mapping
     */
    @Test
    public void testGetTableHandleFallsBackForMalformedChecksumWhenEnabled()
            throws Exception
    {
        ConnectorSession loadMetadataFromChecksumFileEnabledSession = loadMetadataFromChecksumFileSession(true);
        DeltaLakeMetadata checksumFileDeltaLakeMetadata = deltaLakeMetadataFactory.create(loadMetadataFromChecksumFileEnabledSession.getIdentity());

        ConnectorSession loadMetadataFromChecksumFileDisabledSession = loadMetadataFromChecksumFileSession(false);
        DeltaLakeMetadata transactionLogDeltaLakeMetadata = deltaLakeMetadataFactory.create(loadMetadataFromChecksumFileDisabledSession.getIdentity());

        for (String fixture : ImmutableList.of(
                "deltalake/checksum_invalid_json",
                "deltalake/checksum_trailing_json_content",
                "deltalake/checksum_invalid_json_mapping")) {
            SchemaTableName tableName = registerFixtureTable(fixture);

            // Malformed checksum files should be treated like missing/insufficient checksum files and should trigger a
            // fallback to loading metadata from the Delta log
            DeltaLakeTableHandle checksumTableHandle = (DeltaLakeTableHandle) checksumFileDeltaLakeMetadata.getTableHandle(
                    loadMetadataFromChecksumFileEnabledSession,
                    tableName,
                    Optional.empty(),
                    Optional.empty());
            checksumFileDeltaLakeMetadata.cleanupQuery(loadMetadataFromChecksumFileEnabledSession);

            DeltaLakeTableHandle transactionLogTableHandle = (DeltaLakeTableHandle) transactionLogDeltaLakeMetadata.getTableHandle(
                    loadMetadataFromChecksumFileDisabledSession,
                    tableName,
                    Optional.empty(),
                    Optional.empty());
            transactionLogDeltaLakeMetadata.cleanupQuery(loadMetadataFromChecksumFileDisabledSession);

            assertThat(checksumTableHandle.getMetadataEntry()).isEqualTo(transactionLogTableHandle.getMetadataEntry());
            assertThat(checksumTableHandle.getProtocolEntry()).isEqualTo(transactionLogTableHandle.getProtocolEntry());
        }
    }

    @Test
    public void testDropTableReplacedConcurrently()
    {
        createDatabase("other_database");
        ConnectorTableMetadata tableMetadata = newTableMetadata(ImmutableList.of(BIGINT_COLUMN_1), ImmutableList.of());
        SchemaTableName tableName = tableMetadata.getTable();
        SchemaTableName renamedTableName = new SchemaTableName("other_database", tableName.getTableName());

        deltaLakeMetadataFactory.create(SESSION.getIdentity()).createTable(SESSION, tableMetadata, FAIL);
        DeltaLakeMetadata metadata = deltaLakeMetadataFactory.create(SESSION.getIdentity());
        LocatedTableHandle staleHandle = metadata.getTableHandle(SESSION, tableName, Optional.empty(), Optional.empty());
        assertThat(staleHandle.managed()).isTrue();

        // Another cluster does not invalidate the metastore caches of this one
        DeltaLakeMetadataFactory otherClusterMetadataFactory = createInjector().getInstance(DeltaLakeMetadataFactory.class);
        DeltaLakeMetadata otherClusterMetadata = otherClusterMetadataFactory.create(SESSION.getIdentity());
        otherClusterMetadata.renameTable(SESSION, otherClusterMetadata.getTableHandle(SESSION, tableName, Optional.empty(), Optional.empty()), renamedTableName);
        otherClusterMetadataFactory.create(SESSION.getIdentity()).createTable(SESSION, tableMetadata, FAIL);

        assertThatThrownBy(() -> metadata.dropTable(SESSION, staleHandle))
                .isInstanceOf(TrinoException.class)
                .hasMessage("Table %s was changed concurrently and was not dropped", tableName);

        String renamedTableLocation = deltaLakeMetastore.getTable("other_database", tableName.getTableName()).orElseThrow().location();
        String newTableLocation = deltaLakeMetastore.getTable(DATABASE_NAME, tableName.getTableName()).orElseThrow().location();
        assertThat(renamedTableLocation).isEqualTo(staleHandle.location()).isNotEqualTo(newTableLocation);
        for (String location : List.of(renamedTableLocation, newTableLocation)) {
            assertThat(Path.of(location).resolve("_delta_log/00000000000000000000.json")).exists();
        }
    }

    private static ConnectorSession loadMetadataFromChecksumFileSession(boolean enabled)
    {
        return TestingConnectorSession.builder()
                .setPropertyMetadata(new DeltaLakeSessionProperties(new DeltaLakeConfig(), new ParquetReaderConfig(), new ParquetWriterConfig()).getSessionProperties())
                .setPropertyValues(ImmutableMap.of("load_metadata_from_checksum_file", enabled))
                .build();
    }

    private static DeltaLakeTableHandle createDeltaLakeTableHandle(Set<DeltaLakeColumnHandle> projectedColumns, Set<DeltaLakeColumnHandle> constrainedColumns)
    {
        return createDeltaLakeTableHandle("test_location", Optional.of(projectedColumns), createConstrainedColumnsTuple(constrainedColumns));
    }

    private static DeltaLakeTableHandle createDeltaLakeTableHandle(String location)
    {
        return createDeltaLakeTableHandle(location, Optional.empty(), TupleDomain.all());
    }

    private static DeltaLakeTableHandle createDeltaLakeTableHandle(String location, Optional<Set<DeltaLakeColumnHandle>> projectedColumns, TupleDomain<DeltaLakeColumnHandle> enforcedPartitionConstraint)
    {
        return new DeltaLakeTableHandle(
                "test_schema_name",
                "test_table_name",
                MANAGED_TABLE,
                location,
                createMetadataEntry(),
                new ProtocolEntry(1, 2, Optional.empty(), Optional.empty()),
                enforcedPartitionConstraint,
                TupleDomain.all(),
                false,
                projectedColumns,
                Optional.empty(),
                0,
                false);
    }

    private static TupleDomain<DeltaLakeColumnHandle> createConstrainedColumnsTuple(
            Set<DeltaLakeColumnHandle> constrainedColumns)
    {
        ImmutableMap.Builder<DeltaLakeColumnHandle, Domain> tupleBuilder = ImmutableMap.builder();

        constrainedColumns.forEach(column -> {
            verify(column.isBaseColumn(), "Unexpected dereference: %s", column);
            tupleBuilder.put(column, Domain.notNull(column.baseType()));
        });

        return TupleDomain.withColumnDomains(tupleBuilder.buildOrThrow());
    }

    private static List<Assignment> createNewColumnAssignments(Map<String, ColumnHandle> assignments)
    {
        return assignments.entrySet().stream()
                .map(assignment -> {
                    DeltaLakeColumnHandle column = ((DeltaLakeColumnHandle) assignment.getValue());
                    Type type = column.projectionInfo().map(DeltaLakeColumnProjectionInfo::type).orElse(column.baseType());
                    return new Assignment(
                            assignment.getKey(),
                            assignment.getValue(),
                            type);
                })
                .collect(toImmutableList());
    }

    private static MetadataEntry createMetadataEntry()
    {
        return new MetadataEntry(
                "test_id",
                "test_name",
                "test_description",
                new MetadataEntry.Format("test_provider", ImmutableMap.of()),
                "test_schema",
                ImmutableList.of("test_partition_column"),
                ImmutableMap.of("test_configuration_key", "test_configuration_value"),
                1);
    }

    private static List<String> getPartitionColumnNames(List<ColumnMetadata> tableMetadataColumns)
    {
        return tableMetadataColumns.stream()
                .map(ColumnMetadata::getName)
                .collect(toImmutableList());
    }

    private static SchemaTableName newMockSchemaTableName()
    {
        String randomSuffix = UUID.randomUUID().toString().toLowerCase(ENGLISH).replace("-", "");
        return new SchemaTableName(DATABASE_NAME, "table_" + randomSuffix);
    }

    private SchemaTableName registerFixtureTable(String fixtureResource)
            throws Exception
    {
        SchemaTableName tableName = newMockSchemaTableName();
        Path tableLocation = Files.createTempDirectory(temporaryCatalogDirectory.toPath(), "delta-fixture-");
        Path source = Path.of(getClass().getClassLoader().getResource(fixtureResource).toURI());
        copyDirectoryContents(source, tableLocation);

        String location = tableLocation.toUri().toString();
        Table.Builder table = Table.builder()
                .setDatabaseName(tableName.getSchemaName())
                .setTableName(tableName.getTableName())
                .setOwner(Optional.of("test"))
                .setTableType(EXTERNAL_TABLE.name())
                .setDataColumns(ImmutableList.of(new Column("col", HIVE_STRING, Optional.empty(), Map.of())))
                .setParameters(ImmutableMap.of(
                        LOCATION_PROPERTY, location,
                        TABLE_PROVIDER_PROPERTY, TABLE_PROVIDER_VALUE,
                        "EXTERNAL", "TRUE"));

        table.getStorageBuilder()
                .setStorageFormat(DELTA_STORAGE_FORMAT)
                .setSerdeParameters(ImmutableMap.of(PATH_PROPERTY, location))
                .setLocation(location);

        deltaLakeMetastore.createTable(table.build(), new PrincipalPrivileges(ImmutableMultimap.of(), ImmutableMultimap.of()));
        return tableName;
    }
}
