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
import io.trino.metastore.Storage;
import io.trino.metastore.StorageFormat;
import io.trino.metastore.Table;
import io.trino.metastore.TableInfo;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.Connector;
import io.trino.spi.connector.ConnectorMetadata;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorTransactionHandle;
import io.trino.spi.connector.ConnectorViewDefinition;
import io.trino.spi.connector.ConnectorViewDefinition.ViewColumn;
import io.trino.spi.connector.RelationColumnsMetadata;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.connector.SchemaTablePrefix;
import io.trino.spi.connector.TableNotFoundException;
import io.trino.spi.function.LanguageFunction;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.security.RoleGrant;
import io.trino.spi.type.IntegerType;
import io.trino.testing.TestingConnectorContext;
import org.junit.jupiter.api.Test;

import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.function.UnaryOperator;

import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.inject.util.Modules.EMPTY_MODULE;
import static io.trino.metastore.StorageFormat.VIEW_STORAGE_FORMAT;
import static io.trino.metastore.Table.TABLE_COMMENT;
import static io.trino.metastore.TableInfo.ExtendedRelationType.OTHER_MATERIALIZED_VIEW;
import static io.trino.metastore.TableInfo.ExtendedRelationType.OTHER_VIEW;
import static io.trino.metastore.TableInfo.ExtendedRelationType.TABLE;
import static io.trino.metastore.TableInfo.ExtendedRelationType.TRINO_MATERIALIZED_VIEW;
import static io.trino.metastore.TableInfo.ExtendedRelationType.TRINO_VIEW;
import static io.trino.metastore.TableInfo.ICEBERG_MATERIALIZED_VIEW_COMMENT;
import static io.trino.metastore.TableInfo.PRESTO_VIEW_COMMENT;
import static io.trino.plugin.hive.HiveConnectorFactory.createConnector;
import static io.trino.plugin.hive.HiveErrorCode.HIVE_INVALID_METADATA;
import static io.trino.plugin.hive.HiveErrorCode.HIVE_UNSUPPORTED_FORMAT;
import static io.trino.plugin.hive.HiveMetadata.PRESTO_VIEW_EXPANDED_TEXT_MARKER;
import static io.trino.plugin.hive.HiveStorageFormat.PARQUET;
import static io.trino.plugin.hive.HiveTestUtils.getHiveSession;
import static io.trino.plugin.hive.TableType.EXTERNAL_TABLE;
import static io.trino.plugin.hive.TableType.MANAGED_TABLE;
import static io.trino.plugin.hive.TableType.VIRTUAL_VIEW;
import static io.trino.plugin.hive.ViewReaderUtil.PRESTO_VIEW_FLAG;
import static io.trino.plugin.hive.ViewReaderUtil.encodeViewData;
import static io.trino.spi.transaction.IsolationLevel.READ_UNCOMMITTED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestHiveMetadataStreamRelationColumns
{
    private static final String DATABASE_NAME = "test_db";
    private static final Column INT_COLUMN = new Column("col_int", HiveType.HIVE_INT, Optional.empty(), ImmutableMap.of());
    private static final Storage PARQUET_STORAGE = Storage.builder()
            .setStorageFormat(PARQUET.toStorageFormat())
            .setLocation("memory:///warehouse/table")
            .build();
    private static final Storage VIEW_STORAGE = Storage.builder()
            .setStorageFormat(VIEW_STORAGE_FORMAT)
            .setLocation("")
            .build();

    @Test
    void testRelationFilterAppliedBeforeGetTable()
    {
        ImmutableList.Builder<TableInfo> tableInfos = ImmutableList.builder();
        Map<SchemaTableName, Function<SchemaTableName, Optional<Table>>> tableLoaders = new LinkedHashMap<>();

        for (int i = 0; i < 50; i++) {
            SchemaTableName name = new SchemaTableName(DATABASE_NAME, "table_" + i);
            tableInfos.add(new TableInfo(name, TABLE));
            Table table = regularTable(name);
            tableLoaders.put(name, _ -> Optional.of(table));
        }
        for (int i = 0; i < 10; i++) {
            SchemaTableName name = new SchemaTableName(DATABASE_NAME, "view_" + i);
            tableInfos.add(new TableInfo(name, TRINO_VIEW));
            Table view = trinoView(name, PRESTO_VIEW_COMMENT);
            tableLoaders.put(name, _ -> Optional.of(view));
        }

        CountingHiveMetastore metastore = new CountingHiveMetastore(tableInfos.build(), tableLoaders);
        SchemaTableName allowedTable = new SchemaTableName(DATABASE_NAME, "table_0");
        SchemaTableName allowedView = new SchemaTableName(DATABASE_NAME, "view_0");

        Map<SchemaTableName, RelationColumnsMetadata> result = runStreamRelationColumns(
                metastore,
                ImmutableMap.of(),
                new HiveConfig(),
                _ -> ImmutableSet.of(allowedTable, allowedView));

        assertThat(result).containsOnlyKeys(allowedTable, allowedView);
        assertThat(result.get(allowedTable).tableColumns()).isPresent();
        assertThat(result.get(allowedView).viewColumns()).isPresent();
        assertThat(metastore.getTableCalls()).isEqualTo(2);
        assertThat(metastore.getTablesCalls()).isEqualTo(1);
    }

    @Test
    void testSinglePassNoCacheThrashing()
    {
        ImmutableList.Builder<TableInfo> tableInfos = ImmutableList.builder();
        Map<SchemaTableName, Function<SchemaTableName, Optional<Table>>> tableLoaders = new LinkedHashMap<>();

        // Place views before tables so the 15 tables evict the 5 views from the 10-entry per-transaction cache
        // if a second pass re-reads views after scanning tables.
        for (int i = 0; i < 5; i++) {
            SchemaTableName name = new SchemaTableName(DATABASE_NAME, "view_" + i);
            tableInfos.add(new TableInfo(name, TRINO_VIEW));
            Table view = trinoView(name, PRESTO_VIEW_COMMENT);
            tableLoaders.put(name, _ -> Optional.of(view));
        }
        for (int i = 0; i < 15; i++) {
            SchemaTableName name = new SchemaTableName(DATABASE_NAME, "table_" + i);
            tableInfos.add(new TableInfo(name, TABLE));
            Table table = regularTable(name);
            tableLoaders.put(name, _ -> Optional.of(table));
        }

        CountingHiveMetastore metastore = new CountingHiveMetastore(tableInfos.build(), tableLoaders);

        Map<SchemaTableName, RelationColumnsMetadata> result = runStreamRelationColumns(
                metastore,
                ImmutableMap.of("hive.per-transaction-metastore-cache-maximum-size", "10"),
                new HiveConfig(),
                UnaryOperator.identity());

        assertThat(result).hasSize(20);
        assertThat(metastore.getTableCalls()).isEqualTo(20);
        assertThat(metastore.getTablesCalls()).isEqualTo(1);
        for (int i = 0; i < 5; i++) {
            SchemaTableName viewName = new SchemaTableName(DATABASE_NAME, "view_" + i);
            assertThat(result.get(viewName).viewColumns()).isPresent();
            assertThat(metastore.getTableCallsFor(viewName)).isEqualTo(1);
        }
    }

    @Test
    void testTrinoMaterializedViewsSkippedWithoutGetTable()
    {
        ImmutableList.Builder<TableInfo> tableInfos = ImmutableList.builder();
        Map<SchemaTableName, Function<SchemaTableName, Optional<Table>>> tableLoaders = new LinkedHashMap<>();

        for (int i = 0; i < 3; i++) {
            SchemaTableName name = new SchemaTableName(DATABASE_NAME, "table_" + i);
            tableInfos.add(new TableInfo(name, TABLE));
            Table table = regularTable(name);
            tableLoaders.put(name, _ -> Optional.of(table));
        }
        for (int i = 0; i < 5; i++) {
            SchemaTableName name = new SchemaTableName(DATABASE_NAME, "trino_mv_" + i);
            tableInfos.add(new TableInfo(name, TRINO_MATERIALIZED_VIEW));
            Table mv = trinoMaterializedView(name, ICEBERG_MATERIALIZED_VIEW_COMMENT);
            tableLoaders.put(name, _ -> Optional.of(mv));
        }
        // A Trino MV whose TableInfo was not classified as TRINO_MATERIALIZED_VIEW (e.g. lowercase comment)
        SchemaTableName lowercaseCommentMv = new SchemaTableName(DATABASE_NAME, "trino_mv_lowercase");
        tableInfos.add(new TableInfo(lowercaseCommentMv, OTHER_VIEW));
        Table lowercaseMvTable = trinoMaterializedView(lowercaseCommentMv, "presto materialized view");
        tableLoaders.put(lowercaseCommentMv, _ -> Optional.of(lowercaseMvTable));

        CountingHiveMetastore metastore = new CountingHiveMetastore(tableInfos.build(), tableLoaders);

        Map<SchemaTableName, RelationColumnsMetadata> result = runStreamRelationColumns(
                metastore,
                ImmutableMap.of(),
                new HiveConfig(),
                UnaryOperator.identity());

        assertThat(result).containsOnlyKeys(
                new SchemaTableName(DATABASE_NAME, "table_0"),
                new SchemaTableName(DATABASE_NAME, "table_1"),
                new SchemaTableName(DATABASE_NAME, "table_2"));
        for (int i = 0; i < 5; i++) {
            assertThat(metastore.getTableCallsFor(new SchemaTableName(DATABASE_NAME, "trino_mv_" + i))).isZero();
        }
        assertThat(metastore.getTableCalls()).isEqualTo(4);
    }

    @Test
    void testOtherViewAndOtherMaterializedViewNotSkippedUpfront()
    {
        SchemaTableName trinoViewAsOtherView = new SchemaTableName(DATABASE_NAME, "trino_view_other");
        SchemaTableName hiveNativeMv = new SchemaTableName(DATABASE_NAME, "hive_native_mv");
        SchemaTableName hiveViewDisabled = new SchemaTableName(DATABASE_NAME, "hive_view");

        List<TableInfo> tableInfos = ImmutableList.of(
                new TableInfo(trinoViewAsOtherView, OTHER_VIEW),
                new TableInfo(hiveNativeMv, OTHER_MATERIALIZED_VIEW),
                new TableInfo(hiveViewDisabled, OTHER_VIEW));

        Map<SchemaTableName, Function<SchemaTableName, Optional<Table>>> tableLoaders = ImmutableMap.of(
                trinoViewAsOtherView, _ -> Optional.of(trinoView(trinoViewAsOtherView, "presto view")),
                hiveNativeMv, _ -> Optional.of(hiveNativeMaterializedView(hiveNativeMv)),
                hiveViewDisabled, _ -> Optional.of(hiveView(hiveViewDisabled, "SELECT 1")));

        CountingHiveMetastore metastore = new CountingHiveMetastore(tableInfos, tableLoaders);

        Map<SchemaTableName, RelationColumnsMetadata> result = runStreamRelationColumns(
                metastore,
                ImmutableMap.of("hive.hive-views.enabled", "false"),
                new HiveConfig(),
                UnaryOperator.identity());

        assertThat(result).containsOnlyKeys(trinoViewAsOtherView, hiveNativeMv);
        assertThat(result.get(trinoViewAsOtherView).viewColumns()).isPresent();
        assertThat(result.get(hiveNativeMv).tableColumns()).isPresent();
        assertThat(result.get(hiveNativeMv).tableColumns().orElseThrow())
                .extracting(ColumnMetadata::getName)
                .contains("col_int");
    }

    @Test
    void testHiveViewTranslationAndFallback()
    {
        SchemaTableName translatableHiveView = new SchemaTableName(DATABASE_NAME, "translatable_hive_view");
        SchemaTableName untranslatableHiveView = new SchemaTableName(DATABASE_NAME, "untranslatable_hive_view");
        SchemaTableName corruptTrinoView = new SchemaTableName(DATABASE_NAME, "corrupt_trino_view");
        SchemaTableName invalidBase64TrinoView = new SchemaTableName(DATABASE_NAME, "invalid_base64_trino_view");

        List<TableInfo> tableInfos = ImmutableList.of(
                new TableInfo(translatableHiveView, OTHER_VIEW),
                new TableInfo(untranslatableHiveView, OTHER_VIEW),
                new TableInfo(corruptTrinoView, TRINO_VIEW),
                new TableInfo(invalidBase64TrinoView, TRINO_VIEW));

        Map<SchemaTableName, Function<SchemaTableName, Optional<Table>>> tableLoaders = ImmutableMap.of(
                translatableHiveView, _ -> Optional.of(hiveView(translatableHiveView, "SELECT 1")),
                untranslatableHiveView, _ -> Optional.of(hiveView(untranslatableHiveView, "SELECT nonexistent_udf(col) FROM missing_table")),
                corruptTrinoView, _ -> Optional.of(rawTrinoView(corruptTrinoView, "not valid presto view data")),
                invalidBase64TrinoView, _ -> Optional.of(rawTrinoView(invalidBase64TrinoView, "/* Presto View: !!!not-base64!!! */")));

        CountingHiveMetastore metastore = new CountingHiveMetastore(tableInfos, tableLoaders);

        Map<SchemaTableName, RelationColumnsMetadata> result = runStreamRelationColumns(
                metastore,
                ImmutableMap.of("hive.hive-views.enabled", "true"),
                new HiveConfig(),
                UnaryOperator.identity());

        assertThat(result).containsOnlyKeys(translatableHiveView, untranslatableHiveView);
        assertThat(result.get(translatableHiveView).viewColumns()).isPresent();
        // When Coral fails to translate a Hive view, fall back to table columns metadata from metastore
        assertThat(result.get(untranslatableHiveView).tableColumns()).isPresent();
        assertThat(result.get(untranslatableHiveView).tableColumns().orElseThrow())
                .extracting(ColumnMetadata::getName)
                .contains("col_int");
    }

    @Test
    void testRedirectedAndUnsupportedTables()
    {
        SchemaTableName regularTable = new SchemaTableName(DATABASE_NAME, "hive_table");
        SchemaTableName icebergTable = new SchemaTableName(DATABASE_NAME, "iceberg_table");
        SchemaTableName deltaTable = new SchemaTableName(DATABASE_NAME, "delta_table");
        SchemaTableName hudiTable = new SchemaTableName(DATABASE_NAME, "hudi_table");

        List<TableInfo> tableInfos = ImmutableList.of(
                new TableInfo(regularTable, TABLE),
                new TableInfo(icebergTable, TABLE),
                new TableInfo(deltaTable, TABLE),
                new TableInfo(hudiTable, TABLE));

        Map<SchemaTableName, Function<SchemaTableName, Optional<Table>>> tableLoaders = ImmutableMap.of(
                regularTable, _ -> Optional.of(regularTable(regularTable)),
                icebergTable, _ -> Optional.of(icebergTable(icebergTable)),
                deltaTable, _ -> Optional.of(deltaTable(deltaTable)),
                hudiTable, _ -> Optional.of(hudiTable(hudiTable)));

        // With redirection catalogs configured: redirected tables emitted with a single getTable() call each
        CountingHiveMetastore redirectMetastore = new CountingHiveMetastore(tableInfos, tableLoaders);
        HiveConfig redirectConfig = new HiveConfig()
                .setIcebergCatalogName("iceberg")
                .setDeltaLakeCatalogName("delta")
                .setHudiCatalogName("hudi");
        Map<SchemaTableName, RelationColumnsMetadata> redirectedResult = runStreamRelationColumns(
                redirectMetastore,
                ImmutableMap.of(
                        "hive.iceberg-catalog-name", "iceberg",
                        "hive.delta-lake-catalog-name", "delta",
                        "hive.hudi-catalog-name", "hudi"),
                redirectConfig,
                UnaryOperator.identity());

        assertThat(redirectedResult).containsOnlyKeys(regularTable, icebergTable, deltaTable, hudiTable);
        assertThat(redirectedResult.get(regularTable).tableColumns()).isPresent();
        assertThat(redirectedResult.get(icebergTable).redirected()).isTrue();
        assertThat(redirectedResult.get(deltaTable).redirected()).isTrue();
        assertThat(redirectedResult.get(hudiTable).redirected()).isTrue();
        assertThat(redirectMetastore.getTableCalls()).isEqualTo(4);
        assertThat(redirectMetastore.getTableCallsFor(icebergTable)).isEqualTo(1);
        assertThat(redirectMetastore.getTableCallsFor(deltaTable)).isEqualTo(1);
        assertThat(redirectMetastore.getTableCallsFor(hudiTable)).isEqualTo(1);

        // Without redirection catalogs: Iceberg and Delta tables are skipped without error
        CountingHiveMetastore noRedirectMetastore = new CountingHiveMetastore(tableInfos, tableLoaders);
        Map<SchemaTableName, RelationColumnsMetadata> nonRedirectedResult = runStreamRelationColumns(
                noRedirectMetastore,
                ImmutableMap.of(),
                new HiveConfig(),
                UnaryOperator.identity());

        assertThat(nonRedirectedResult).containsOnlyKeys(regularTable, hudiTable);
        assertThat(nonRedirectedResult.get(regularTable).tableColumns()).isPresent();
        assertThat(noRedirectMetastore.getTableCalls()).isEqualTo(4);
    }

    @Test
    void testExternalErrorsAndConcurrentDropSkipped()
    {
        SchemaTableName validTable = new SchemaTableName(DATABASE_NAME, "valid_table");
        SchemaTableName avroErrorTable = new SchemaTableName(DATABASE_NAME, "avro_error_table");
        SchemaTableName unsupportedFormatTable = new SchemaTableName(DATABASE_NAME, "unsupported_format_table");
        SchemaTableName notFoundExceptionTable = new SchemaTableName(DATABASE_NAME, "not_found_table");
        SchemaTableName concurrentlyDroppedTable = new SchemaTableName(DATABASE_NAME, "dropped_table");

        List<TableInfo> tableInfos = ImmutableList.of(
                new TableInfo(validTable, TABLE),
                new TableInfo(avroErrorTable, TABLE),
                new TableInfo(unsupportedFormatTable, TABLE),
                new TableInfo(notFoundExceptionTable, TABLE),
                new TableInfo(concurrentlyDroppedTable, TABLE));

        Map<SchemaTableName, Function<SchemaTableName, Optional<Table>>> tableLoaders = ImmutableMap.of(
                validTable, _ -> Optional.of(regularTable(validTable)),
                avroErrorTable, _ -> {
                    throw new TrinoException(HIVE_INVALID_METADATA, "Failed to resolve Avro schema");
                },
                unsupportedFormatTable, _ -> {
                    throw new TrinoException(HIVE_UNSUPPORTED_FORMAT, "Unsupported format");
                },
                notFoundExceptionTable, name -> {
                    throw new TableNotFoundException(name);
                },
                concurrentlyDroppedTable, _ -> Optional.empty());

        CountingHiveMetastore metastore = new CountingHiveMetastore(tableInfos, tableLoaders);

        Map<SchemaTableName, RelationColumnsMetadata> result = runStreamRelationColumns(
                metastore,
                ImmutableMap.of(),
                new HiveConfig(),
                UnaryOperator.identity());

        assertThat(result).containsOnlyKeys(validTable);
        assertThat(result.get(validTable).tableColumns()).isPresent();
    }

    @Test
    void testDuplicateTableInfoDeduplicated()
    {
        SchemaTableName mvThenTable = new SchemaTableName(DATABASE_NAME, "mv_then_table");
        SchemaTableName tableThenMv = new SchemaTableName(DATABASE_NAME, "table_then_mv");

        List<TableInfo> tableInfos = ImmutableList.of(
                new TableInfo(mvThenTable, TRINO_MATERIALIZED_VIEW),
                new TableInfo(mvThenTable, TABLE),
                new TableInfo(tableThenMv, TABLE),
                new TableInfo(tableThenMv, TRINO_MATERIALIZED_VIEW));

        Map<SchemaTableName, Function<SchemaTableName, Optional<Table>>> tableLoaders = ImmutableMap.of(
                mvThenTable, _ -> Optional.of(regularTable(mvThenTable)),
                tableThenMv, _ -> Optional.of(trinoMaterializedView(tableThenMv, ICEBERG_MATERIALIZED_VIEW_COMMENT)));

        CountingHiveMetastore metastore = new CountingHiveMetastore(tableInfos, tableLoaders);

        Map<SchemaTableName, RelationColumnsMetadata> result = runStreamRelationColumns(
                metastore,
                ImmutableMap.of(),
                new HiveConfig(),
                UnaryOperator.identity());

        assertThat(result).containsOnlyKeys(mvThenTable);
        assertThat(metastore.getTableCallsFor(mvThenTable)).isEqualTo(1);
        assertThat(metastore.getTableCallsFor(tableThenMv)).isZero();
    }

    @Test
    @SuppressWarnings("deprecation")
    void testStreamTableColumnsUnsupported()
    {
        CountingHiveMetastore metastore = new CountingHiveMetastore(ImmutableList.of(), ImmutableMap.of());
        Connector connector = createConnector(
                "hive",
                ImmutableMap.of("bootstrap.quiet", "true"),
                new TestingConnectorContext(),
                () -> EMPTY_MODULE,
                Optional.of(metastore),
                false,
                Optional.empty());
        try {
            ConnectorSession session = getHiveSession(new HiveConfig());
            ConnectorTransactionHandle transaction = connector.beginTransaction(READ_UNCOMMITTED, true, true);
            try {
                ConnectorMetadata metadata = connector.getMetadata(session, transaction);
                assertThatThrownBy(() -> metadata.streamTableColumns(session, new SchemaTablePrefix(DATABASE_NAME)))
                        .isInstanceOf(UnsupportedOperationException.class);
            }
            finally {
                connector.rollback(transaction);
            }
        }
        finally {
            connector.shutdown();
        }
    }

    private static Map<SchemaTableName, RelationColumnsMetadata> runStreamRelationColumns(
            CountingHiveMetastore metastore,
            Map<String, String> config,
            HiveConfig hiveConfig,
            UnaryOperator<Set<SchemaTableName>> relationFilter)
    {
        Connector connector = createConnector(
                "hive",
                ImmutableMap.<String, String>builder()
                        .put("bootstrap.quiet", "true")
                        .putAll(config)
                        .buildOrThrow(),
                new TestingConnectorContext(),
                () -> EMPTY_MODULE,
                Optional.of(metastore),
                false,
                Optional.empty());
        try {
            ConnectorSession session = getHiveSession(hiveConfig);
            ConnectorTransactionHandle transaction = connector.beginTransaction(READ_UNCOMMITTED, true, true);
            try {
                ConnectorMetadata metadata = connector.getMetadata(session, transaction);
                ImmutableList.Builder<RelationColumnsMetadata> results = ImmutableList.builder();
                metadata.streamRelationColumns(session, Optional.of(DATABASE_NAME), relationFilter)
                        .forEachRemaining(results::add);
                return results.build().stream()
                        .collect(toImmutableMap(RelationColumnsMetadata::name, Function.identity()));
            }
            finally {
                connector.rollback(transaction);
            }
        }
        finally {
            connector.shutdown();
        }
    }

    private static Table regularTable(SchemaTableName name)
    {
        return Table.builder()
                .setDatabaseName(name.getSchemaName())
                .setTableName(name.getTableName())
                .setOwner(Optional.of("owner"))
                .setTableType(MANAGED_TABLE.name())
                .setDataColumns(ImmutableList.of(INT_COLUMN))
                .withStorage(storage -> storage
                        .setStorageFormat(PARQUET_STORAGE.getStorageFormat())
                        .setLocation("memory:///warehouse/" + name.getTableName()))
                .build();
    }

    private static Table trinoView(SchemaTableName name, String comment)
    {
        ConnectorViewDefinition definition = new ConnectorViewDefinition(
                "SELECT 1 AS view_col",
                Optional.of("hive"),
                Optional.of(name.getSchemaName()),
                ImmutableList.of(ViewColumn.fromType("view_col", IntegerType.INTEGER, Optional.empty())),
                Optional.empty(),
                Optional.of("owner"),
                false,
                ImmutableList.of());
        return Table.builder()
                .setDatabaseName(name.getSchemaName())
                .setTableName(name.getTableName())
                .setOwner(Optional.of("owner"))
                .setTableType(VIRTUAL_VIEW.name())
                .setDataColumns(ImmutableList.of(INT_COLUMN))
                .setParameters(ImmutableMap.of(
                        PRESTO_VIEW_FLAG, "true",
                        TABLE_COMMENT, comment))
                .setViewOriginalText(Optional.of(encodeViewData(definition)))
                .setViewExpandedText(Optional.of(PRESTO_VIEW_EXPANDED_TEXT_MARKER))
                .withStorage(storage -> storage
                        .setStorageFormat(VIEW_STORAGE.getStorageFormat())
                        .setLocation(""))
                .build();
    }

    private static Table rawTrinoView(SchemaTableName name, String viewOriginalText)
    {
        return Table.builder()
                .setDatabaseName(name.getSchemaName())
                .setTableName(name.getTableName())
                .setOwner(Optional.of("owner"))
                .setTableType(VIRTUAL_VIEW.name())
                .setDataColumns(ImmutableList.of(INT_COLUMN))
                .setParameters(ImmutableMap.of(
                        PRESTO_VIEW_FLAG, "true",
                        TABLE_COMMENT, PRESTO_VIEW_COMMENT))
                .setViewOriginalText(Optional.of(viewOriginalText))
                .setViewExpandedText(Optional.of(PRESTO_VIEW_EXPANDED_TEXT_MARKER))
                .withStorage(storage -> storage
                        .setStorageFormat(VIEW_STORAGE.getStorageFormat())
                        .setLocation(""))
                .build();
    }

    private static Table trinoMaterializedView(SchemaTableName name, String comment)
    {
        return Table.builder()
                .setDatabaseName(name.getSchemaName())
                .setTableName(name.getTableName())
                .setOwner(Optional.of("owner"))
                .setTableType(VIRTUAL_VIEW.name())
                .setDataColumns(ImmutableList.of(INT_COLUMN))
                .setParameters(ImmutableMap.of(
                        PRESTO_VIEW_FLAG, "true",
                        TABLE_COMMENT, comment))
                .setViewOriginalText(Optional.of("/* Presto Materialized View: dummy */"))
                .setViewExpandedText(Optional.of("/* Presto Materialized View */"))
                .withStorage(storage -> storage
                        .setStorageFormat(VIEW_STORAGE.getStorageFormat())
                        .setLocation(""))
                .build();
    }

    private static Table hiveNativeMaterializedView(SchemaTableName name)
    {
        return Table.builder()
                .setDatabaseName(name.getSchemaName())
                .setTableName(name.getTableName())
                .setOwner(Optional.of("owner"))
                .setTableType("MATERIALIZED_VIEW")
                .setDataColumns(ImmutableList.of(INT_COLUMN))
                .withStorage(storage -> storage
                        .setStorageFormat(PARQUET_STORAGE.getStorageFormat())
                        .setLocation("memory:///warehouse/" + name.getTableName()))
                .build();
    }

    private static Table hiveView(SchemaTableName name, String sql)
    {
        return Table.builder()
                .setDatabaseName(name.getSchemaName())
                .setTableName(name.getTableName())
                .setOwner(Optional.of("owner"))
                .setTableType(VIRTUAL_VIEW.name())
                .setDataColumns(ImmutableList.of(INT_COLUMN))
                .setViewOriginalText(Optional.of(sql))
                .setViewExpandedText(Optional.of(sql))
                .withStorage(storage -> storage
                        .setStorageFormat(VIEW_STORAGE.getStorageFormat())
                        .setLocation(""))
                .build();
    }

    private static Table icebergTable(SchemaTableName name)
    {
        return Table.builder()
                .setDatabaseName(name.getSchemaName())
                .setTableName(name.getTableName())
                .setOwner(Optional.of("owner"))
                .setTableType(EXTERNAL_TABLE.name())
                .setDataColumns(ImmutableList.of(INT_COLUMN))
                .setParameters(ImmutableMap.of("table_type", "ICEBERG"))
                .withStorage(storage -> storage
                        .setStorageFormat(PARQUET_STORAGE.getStorageFormat())
                        .setLocation("memory:///warehouse/" + name.getTableName()))
                .build();
    }

    private static Table deltaTable(SchemaTableName name)
    {
        return Table.builder()
                .setDatabaseName(name.getSchemaName())
                .setTableName(name.getTableName())
                .setOwner(Optional.of("owner"))
                .setTableType(EXTERNAL_TABLE.name())
                .setDataColumns(ImmutableList.of(INT_COLUMN))
                .setParameters(ImmutableMap.of("spark.sql.sources.provider", "delta"))
                .withStorage(storage -> storage
                        .setStorageFormat(PARQUET_STORAGE.getStorageFormat())
                        .setLocation("memory:///warehouse/" + name.getTableName()))
                .build();
    }

    private static Table hudiTable(SchemaTableName name)
    {
        return Table.builder()
                .setDatabaseName(name.getSchemaName())
                .setTableName(name.getTableName())
                .setOwner(Optional.of("owner"))
                .setTableType(EXTERNAL_TABLE.name())
                .setDataColumns(ImmutableList.of(INT_COLUMN))
                .withStorage(storage -> storage
                        .setStorageFormat(StorageFormat.create(
                                PARQUET.getSerde(),
                                "org.apache.hudi.hadoop.HoodieParquetInputFormat",
                                PARQUET.getOutputFormat()))
                        .setLocation("memory:///warehouse/" + name.getTableName()))
                .build();
    }

    private static final class CountingHiveMetastore
            implements HiveMetastore
    {
        private final List<TableInfo> tableInfos;
        private final Map<SchemaTableName, Function<SchemaTableName, Optional<Table>>> tableLoaders;
        private final AtomicInteger getTablesCalls = new AtomicInteger();
        private final AtomicInteger getTableCalls = new AtomicInteger();
        private final Map<SchemaTableName, AtomicInteger> getTableCallsByName = new ConcurrentHashMap<>();

        private CountingHiveMetastore(
                List<TableInfo> tableInfos,
                Map<SchemaTableName, Function<SchemaTableName, Optional<Table>>> tableLoaders)
        {
            this.tableInfos = ImmutableList.copyOf(tableInfos);
            this.tableLoaders = new HashMap<>(tableLoaders);
        }

        public int getTablesCalls()
        {
            return getTablesCalls.get();
        }

        public int getTableCalls()
        {
            return getTableCalls.get();
        }

        public int getTableCallsFor(SchemaTableName name)
        {
            AtomicInteger count = getTableCallsByName.get(name);
            return count == null ? 0 : count.get();
        }

        @Override
        public List<String> getAllDatabases()
        {
            return ImmutableList.of(DATABASE_NAME);
        }

        @Override
        public List<TableInfo> getTables(String databaseName)
        {
            getTablesCalls.incrementAndGet();
            if (!DATABASE_NAME.equals(databaseName)) {
                return ImmutableList.of();
            }
            return tableInfos;
        }

        @Override
        public Optional<Table> getTable(String databaseName, String tableName)
        {
            SchemaTableName key = new SchemaTableName(databaseName, tableName);
            getTableCalls.incrementAndGet();
            getTableCallsByName.computeIfAbsent(key, _ -> new AtomicInteger()).incrementAndGet();
            Function<SchemaTableName, Optional<Table>> loader = tableLoaders.get(key);
            if (loader == null) {
                return Optional.empty();
            }
            return loader.apply(key);
        }

        @Override
        public List<String> getTableNamesWithParameters(String databaseName, String parameterKey, Set<String> parameterValues)
        {
            throw new UnsupportedOperationException();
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
