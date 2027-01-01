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
import com.google.inject.Injector;
import io.airlift.bootstrap.Bootstrap;
import io.airlift.json.JsonModule;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystemFactory;
import io.trino.filesystem.cache.NoopSplitAffinityProvider;
import io.trino.filesystem.cache.SplitAffinityProvider;
import io.trino.filesystem.hdfs.HdfsFileSystemFactory;
import io.trino.filesystem.tracing.TracingFileSystemFactory;
import io.trino.hdfs.HdfsEnvironment;
import io.trino.hdfs.TrinoHdfsFileSystemStats;
import io.trino.metastore.Column;
import io.trino.metastore.Database;
import io.trino.metastore.HiveMetastore;
import io.trino.metastore.PrincipalPrivileges;
import io.trino.metastore.Table;
import io.trino.metastore.tracing.TracingHiveMetastore;
import io.trino.plugin.base.ConnectorContextModule;
import io.trino.plugin.deltalake.metastore.DeltaMetastoreTable;
import io.trino.plugin.deltalake.metastore.DeltaTableType;
import io.trino.plugin.deltalake.metastore.TestingDeltaLakeMetastoreModule;
import io.trino.plugin.deltalake.transactionlog.TransactionLogAccess;
import io.trino.plugin.hive.metastore.MetastoreMethod;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.ConnectorTransactionHandle;
import io.trino.spi.connector.ConnectorViewDefinition;
import io.trino.spi.connector.RelationColumnsMetadata;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.type.TypeId;
import io.trino.spi.type.TypeManager;
import io.trino.testing.TestingConnectorContext;
import io.trino.testing.TestingTelemetry;
import io.trino.testing.services.junit.SequentialMethods;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static com.google.common.io.MoreFiles.deleteRecursively;
import static com.google.common.io.RecursiveDeleteOption.ALLOW_INSECURE;
import static io.airlift.testing.Closeables.closeAll;
import static io.trino.filesystem.tracing.FileSystemAttributes.FILE_LOCATION;
import static io.trino.hdfs.HdfsTestUtils.HDFS_ENVIRONMENT;
import static io.trino.hdfs.HdfsTestUtils.HDFS_FILE_SYSTEM_STATS;
import static io.trino.metastore.HiveType.HIVE_STRING;
import static io.trino.plugin.deltalake.DeltaLakeMetadata.DELTA_STORAGE_FORMAT;
import static io.trino.plugin.deltalake.DeltaLakeMetadata.PATH_PROPERTY;
import static io.trino.plugin.deltalake.DeltaLakeTableProperties.LOCATION_PROPERTY;
import static io.trino.plugin.deltalake.DeltaTestingConnectorSession.SESSION;
import static io.trino.plugin.deltalake.metastore.HiveMetastoreBackedDeltaLakeMetastore.TABLE_PROVIDER_PROPERTY;
import static io.trino.plugin.deltalake.metastore.HiveMetastoreBackedDeltaLakeMetastore.TABLE_PROVIDER_VALUE;
import static io.trino.plugin.deltalake.transactionlog.TransactionLogParser.LAST_CHECKPOINT_FILENAME;
import static io.trino.plugin.deltalake.transactionlog.TransactionLogUtil.TRANSACTION_LOG_DIRECTORY;
import static io.trino.plugin.hive.TableType.EXTERNAL_TABLE;
import static io.trino.plugin.hive.metastore.MetastoreInvocations.filterInvocations;
import static io.trino.plugin.hive.metastore.MetastoreMethod.GET_TABLE;
import static io.trino.plugin.hive.metastore.file.TestingFileHiveMetastore.createTestingFileHiveMetastore;
import static io.trino.spi.security.PrincipalType.USER;
import static io.trino.spi.type.IntegerType.INTEGER;
import static java.nio.file.Files.createTempDirectory;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

@TestInstance(PER_CLASS)
@SequentialMethods
public class TestDeltaLakeMetadataListing
{
    private static final String CHECKPOINT_FILENAME = "00000000000000000010.checkpoint.parquet";

    private Path tempDir;
    private TestingTelemetry testingTelemetry;
    private HiveMetastore rawMetastore;
    private DeltaLakeMetadataFactory metadataFactory;
    private DeltaLakeFileSystemFactory fileSystemFactory;
    private TransactionLogAccess transactionLogAccess;
    private TypeManager typeManager;

    @BeforeAll
    public void setUp()
            throws Exception
    {
        tempDir = createTempDirectory("delta-metadata-listing");
        testingTelemetry = TestingTelemetry.create("delta-metadata-listing");
        HdfsFileSystemFactory hdfsFileSystemFactory = new HdfsFileSystemFactory(HDFS_ENVIRONMENT, HDFS_FILE_SYSTEM_STATS);
        rawMetastore = createTestingFileHiveMetastore(hdfsFileSystemFactory, Location.of(tempDir.resolve("metastore").toUri().toString()));
        HiveMetastore tracingMetastore = new TracingHiveMetastore(testingTelemetry.getTracer(), rawMetastore);

        TestingConnectorContext context = new TestingConnectorContext();
        typeManager = context.getTypeManager();
        Bootstrap app = new Bootstrap(
                new JsonModule(),
                new ConnectorContextModule("test", context),
                new DeltaLakeSecurityModule(),
                new TestingDeltaLakeMetastoreModule(tracingMetastore),
                new DeltaLakeModule(),
                new TestingDeltaLakeExtensionsModule(),
                binder -> {
                    binder.bind(HdfsEnvironment.class).toInstance(HDFS_ENVIRONMENT);
                    binder.bind(TrinoHdfsFileSystemStats.class).toInstance(HDFS_FILE_SYSTEM_STATS);
                    binder.bind(TrinoFileSystemFactory.class)
                            .toInstance(new TracingFileSystemFactory(testingTelemetry.getTracer(), hdfsFileSystemFactory));
                    binder.bind(SplitAffinityProvider.class).toInstance(new NoopSplitAffinityProvider());
                });

        Injector injector = app
                .doNotInitializeLogging()
                .setRequiredConfigurationProperties(ImmutableMap.of())
                .initialize();

        metadataFactory = injector.getInstance(DeltaLakeMetadataFactory.class);
        fileSystemFactory = injector.getInstance(DeltaLakeFileSystemFactory.class);
        transactionLogAccess = injector.getInstance(TransactionLogAccess.class);
    }

    @AfterAll
    public void tearDown()
            throws Exception
    {
        closeAll(() -> deleteRecursively(tempDir, ALLOW_INSECURE));
        tempDir = null;
    }

    @Test
    public void testStreamRelationColumnsPrefiltersDeltaTables()
            throws Exception
    {
        String schemaName = "prefilter_schema";
        createDatabase(schemaName);

        int tableCount = 20;
        ImmutableSet.Builder<SchemaTableName> expectedCandidates = ImmutableSet.builder();
        for (int i = 0; i < tableCount; i++) {
            SchemaTableName tableName = new SchemaTableName(schemaName, "delta_table_" + i);
            registerCheckpointedDeltaTable(tableName);
            expectedCandidates.add(tableName);
        }

        SchemaTableName allowedTable = new SchemaTableName(schemaName, "delta_table_0");
        transactionLogAccess.flushCache();
        DeltaLakeMetadata metadata = metadataFactory.create(SESSION.getIdentity());

        AtomicInteger filterInvocations = new AtomicInteger();
        AtomicReference<Set<SchemaTableName>> observedCandidates = new AtomicReference<>();
        AtomicReference<List<RelationColumnsMetadata>> result = new AtomicReference<>();

        List<SpanData> spans = testingTelemetry.captureSpans(() -> {
            result.set(ImmutableList.copyOf(metadata.streamRelationColumns(
                    SESSION,
                    Optional.of(schemaName),
                    candidates -> {
                        filterInvocations.incrementAndGet();
                        observedCandidates.set(ImmutableSet.copyOf(candidates));
                        return candidates.contains(allowedTable) ? ImmutableSet.of(allowedTable) : ImmutableSet.of();
                    })));
        });
        metadata.cleanupQuery(SESSION);

        assertThat(filterInvocations.get()).isEqualTo(1);
        assertThat(observedCandidates.get()).isEqualTo(expectedCandidates.build());
        assertThat(result.get()).hasSize(1);
        assertThat(result.get().getFirst().name()).isEqualTo(allowedTable);
        assertThat(result.get().getFirst().tableColumns()).isPresent();
        assertThat(result.get().getFirst().tableColumns().orElseThrow())
                .extracting(ColumnMetadata::getName)
                .contains("name", "age", "married", "phones", "address", "income");

        assertThat(countMetastoreCalls(spans, GET_TABLE)).isEqualTo(1);
        assertThat(countFileOperations(spans, LAST_CHECKPOINT_FILENAME, "InputFile.newStream")).isEqualTo(1);
        assertThat(countFileOperations(spans, CHECKPOINT_FILENAME, "InputFile.newInput")).isEqualTo(1);
    }

    @Test
    public void testStreamRelationColumnsViewsAndNonDeltaTables()
            throws Exception
    {
        String schemaName = "views_and_non_delta_schema";
        createDatabase(schemaName);

        SchemaTableName deltaTable = new SchemaTableName(schemaName, "delta_table");
        SchemaTableName viewName = new SchemaTableName(schemaName, "test_view");
        SchemaTableName nonDeltaTable = new SchemaTableName(schemaName, "non_delta_table");

        registerCheckpointedDeltaTable(deltaTable);
        registerNonDeltaTable(nonDeltaTable);

        DeltaLakeMetadata setupMetadata = metadataFactory.create(SESSION.getIdentity());
        setupMetadata.createView(
                SESSION,
                viewName,
                new ConnectorViewDefinition(
                        "SELECT 1 AS col",
                        Optional.empty(),
                        Optional.empty(),
                        ImmutableList.of(new ConnectorViewDefinition.ViewColumn("col", TypeId.of(INTEGER.getDisplayName()), Optional.empty())),
                        Optional.empty(),
                        Optional.of("test"),
                        false,
                        ImmutableList.of()),
                ImmutableMap.of(),
                false);
        setupMetadata.cleanupQuery(SESSION);

        // Selecting only the view must not fetch Delta table metadata or touch Delta transaction logs
        transactionLogAccess.flushCache();
        DeltaLakeMetadata viewOnlyMetadata = metadataFactory.create(SESSION.getIdentity());
        AtomicInteger viewFilterInvocations = new AtomicInteger();
        AtomicReference<List<RelationColumnsMetadata>> viewOnlyResult = new AtomicReference<>();
        List<SpanData> viewOnlySpans = testingTelemetry.captureSpans(() -> {
            viewOnlyResult.set(ImmutableList.copyOf(viewOnlyMetadata.streamRelationColumns(
                    SESSION,
                    Optional.of(schemaName),
                    candidates -> {
                        viewFilterInvocations.incrementAndGet();
                        assertThat(candidates).isEqualTo(ImmutableSet.of(deltaTable, viewName, nonDeltaTable));
                        return ImmutableSet.of(viewName);
                    })));
        });
        viewOnlyMetadata.cleanupQuery(SESSION);

        assertThat(viewFilterInvocations.get()).isEqualTo(1);
        assertThat(viewOnlyResult.get()).hasSize(1);
        assertThat(viewOnlyResult.get().getFirst().name()).isEqualTo(viewName);
        assertThat(viewOnlyResult.get().getFirst().viewColumns()).isPresent();
        assertThat(countFileOperations(viewOnlySpans, LAST_CHECKPOINT_FILENAME, "InputFile.newStream")).isEqualTo(0);
        assertThat(countFileOperations(viewOnlySpans, CHECKPOINT_FILENAME, "InputFile.newInput")).isEqualTo(0);

        // Allowing non-Delta table and Delta table skips the non-Delta table cleanly
        transactionLogAccess.flushCache();
        DeltaLakeMetadata mixedMetadata = metadataFactory.create(SESSION.getIdentity());
        AtomicReference<List<RelationColumnsMetadata>> mixedResult = new AtomicReference<>();
        List<SpanData> mixedSpans = testingTelemetry.captureSpans(() -> {
            mixedResult.set(ImmutableList.copyOf(mixedMetadata.streamRelationColumns(
                    SESSION,
                    Optional.of(schemaName),
                    _ -> ImmutableSet.of(deltaTable, nonDeltaTable))));
        });
        mixedMetadata.cleanupQuery(SESSION);

        assertThat(mixedResult.get()).hasSize(1);
        assertThat(mixedResult.get().getFirst().name()).isEqualTo(deltaTable);
        assertThat(countFileOperations(mixedSpans, LAST_CHECKPOINT_FILENAME, "InputFile.newStream")).isEqualTo(1);
        assertThat(countFileOperations(mixedSpans, CHECKPOINT_FILENAME, "InputFile.newInput")).isEqualTo(1);

        // Empty filter result touches no table snapshots
        transactionLogAccess.flushCache();
        DeltaLakeMetadata emptyMetadata = metadataFactory.create(SESSION.getIdentity());
        AtomicReference<List<RelationColumnsMetadata>> emptyResult = new AtomicReference<>();
        List<SpanData> emptySpans = testingTelemetry.captureSpans(() -> {
            emptyResult.set(ImmutableList.copyOf(emptyMetadata.streamRelationColumns(
                    SESSION,
                    Optional.of(schemaName),
                    _ -> ImmutableSet.of())));
        });
        emptyMetadata.cleanupQuery(SESSION);

        assertThat(emptyResult.get()).isEmpty();
        assertThat(countFileOperations(emptySpans, LAST_CHECKPOINT_FILENAME, "InputFile.newStream")).isEqualTo(0);
        assertThat(countFileOperations(emptySpans, CHECKPOINT_FILENAME, "InputFile.newInput")).isEqualTo(0);
    }

    @Test
    public void testPartitionsAndPropertiesTablesSingleCheckpointPass()
            throws Exception
    {
        String schemaName = "system_tables_schema";
        createDatabase(schemaName);

        SchemaTableName tableName = new SchemaTableName(schemaName, "checkpointed_person");
        String tableLocation = registerCheckpointedDeltaTable(tableName);
        DeltaMetastoreTable metastoreTable = new DeltaMetastoreTable(tableName, DeltaTableType.EXTERNAL_TABLE, tableLocation, false);

        // $properties on cold snapshot should open the checkpoint parquet file only once
        transactionLogAccess.flushCache();
        DeltaLakePropertiesTable propertiesTable = new DeltaLakePropertiesTable(
                fileSystemFactory,
                metastoreTable,
                transactionLogAccess,
                Optional.empty());
        List<SpanData> propertiesSpans = testingTelemetry.captureSpans(() -> {
            try (ConnectorPageSource pageSource = propertiesTable.pageSource(
                    new ConnectorTransactionHandle() {},
                    SESSION,
                    TupleDomain.all())) {
                while (!pageSource.isFinished()) {
                    pageSource.getNextSourcePage();
                }
            }
        });
        assertThat(countFileOperations(propertiesSpans, CHECKPOINT_FILENAME, "InputFile.newInput")).isEqualTo(1);

        // $partitions constructor (metadata + protocol load) on cold snapshot should open the checkpoint parquet file only once
        transactionLogAccess.flushCache();
        AtomicReference<DeltaLakePartitionsTable> partitionsTable = new AtomicReference<>();
        List<SpanData> partitionsInitSpans = testingTelemetry.captureSpans(() -> {
            partitionsTable.set(new DeltaLakePartitionsTable(
                    SESSION,
                    fileSystemFactory,
                    metastoreTable,
                    transactionLogAccess,
                    typeManager,
                    Optional.empty()));
        });
        assertThat(partitionsTable.get().getTableMetadata().getColumns()).isNotEmpty();
        assertThat(countFileOperations(partitionsInitSpans, CHECKPOINT_FILENAME, "InputFile.newInput")).isEqualTo(1);

        // Scanning $partitions pageSource reads active files in one additional pass
        List<SpanData> partitionsScanSpans = testingTelemetry.captureSpans(() -> {
            try (ConnectorPageSource pageSource = partitionsTable.get().pageSource(
                    new ConnectorTransactionHandle() {},
                    SESSION,
                    TupleDomain.all())) {
                while (!pageSource.isFinished()) {
                    pageSource.getNextSourcePage();
                }
            }
        });
        assertThat(countFileOperations(partitionsScanSpans, CHECKPOINT_FILENAME, "InputFile.newInput")).isEqualTo(1);
    }

    private void createDatabase(String schemaName)
    {
        rawMetastore.createDatabase(Database.builder()
                .setDatabaseName(schemaName)
                .setOwnerName(Optional.of("test"))
                .setOwnerType(Optional.of(USER))
                .setLocation(Optional.empty())
                .build());
    }

    private String registerCheckpointedDeltaTable(SchemaTableName tableName)
            throws Exception
    {
        Path tableLocation = tempDir.resolve("tables").resolve(tableName.getSchemaName()).resolve(tableName.getTableName());
        Path deltaLogDir = tableLocation.resolve(TRANSACTION_LOG_DIRECTORY);
        Files.createDirectories(deltaLogDir);

        Path fixtureLogDir = Path.of(getClass().getClassLoader().getResource("databricks73/person/_delta_log").toURI());
        Files.copy(fixtureLogDir.resolve(LAST_CHECKPOINT_FILENAME), deltaLogDir.resolve(LAST_CHECKPOINT_FILENAME));
        Files.copy(fixtureLogDir.resolve(CHECKPOINT_FILENAME), deltaLogDir.resolve(CHECKPOINT_FILENAME));
        Files.copy(fixtureLogDir.resolve("00000000000000000011.json"), deltaLogDir.resolve("00000000000000000011.json"));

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

        rawMetastore.createTable(table.build(), new PrincipalPrivileges(ImmutableMultimap.of(), ImmutableMultimap.of()));
        return location;
    }

    private void registerNonDeltaTable(SchemaTableName tableName)
            throws IOException
    {
        Path tableLocation = tempDir.resolve("tables").resolve(tableName.getSchemaName()).resolve(tableName.getTableName());
        Files.createDirectories(tableLocation);
        String location = tableLocation.toUri().toString();

        Table.Builder table = Table.builder()
                .setDatabaseName(tableName.getSchemaName())
                .setTableName(tableName.getTableName())
                .setOwner(Optional.of("test"))
                .setTableType(EXTERNAL_TABLE.name())
                .setDataColumns(ImmutableList.of(new Column("col", HIVE_STRING, Optional.empty(), Map.of())))
                .setParameters(ImmutableMap.of("EXTERNAL", "TRUE"));

        table.getStorageBuilder()
                .setStorageFormat(DELTA_STORAGE_FORMAT)
                .setLocation(location);

        rawMetastore.createTable(table.build(), new PrincipalPrivileges(ImmutableMultimap.of(), ImmutableMultimap.of()));
    }

    private static int countMetastoreCalls(List<SpanData> spans, MetastoreMethod method)
    {
        return filterInvocations(spans).count(method);
    }

    private static long countFileOperations(List<SpanData> spans, String fileName, String operationName)
    {
        return spans.stream()
                .filter(span -> span.getName().equals(operationName))
                .filter(span -> {
                    String location = span.getAttributes().get(FILE_LOCATION);
                    return location != null && location.endsWith("/" + fileName);
                })
                .count();
    }
}
