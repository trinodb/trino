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
package io.trino.plugin.bigquery;

import com.google.api.gax.retrying.RetrySettings;
import com.google.cloud.bigquery.BigQuery;
import com.google.cloud.bigquery.BigQueryException;
import com.google.cloud.bigquery.DatasetId;
import com.google.cloud.bigquery.Field;
import com.google.cloud.bigquery.Schema;
import com.google.cloud.bigquery.StandardSQLTypeName;
import com.google.cloud.bigquery.StandardTableDefinition;
import com.google.cloud.bigquery.TableId;
import com.google.cloud.bigquery.TableInfo;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.reflect.Reflection;
import com.google.common.util.concurrent.ListeningExecutorService;
import io.trino.plugin.base.cache.identity.SingletonIdentityCacheMapping;
import io.trino.plugin.base.logging.FormatInterpolator;
import io.trino.plugin.base.logging.SessionInterpolatedValues;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.RelationColumnsMetadata;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.connector.TableNotFoundException;
import io.trino.testing.TestingConnectorSession;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.UnaryOperator;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.util.concurrent.MoreExecutors.listeningDecorator;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.trino.plugin.bigquery.BigQueryErrorCode.BIGQUERY_LISTING_TABLE_ERROR;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static java.util.concurrent.Executors.newFixedThreadPool;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

@TestInstance(PER_CLASS)
public class TestBigQueryMetadataListing
{
    private static final String PROJECT_ID = "test-project";
    private static final String SCHEMA_NAME = "test_schema";
    private static final BigQueryTypeManager TYPE_MANAGER = new BigQueryTypeManager(TESTING_TYPE_MANAGER);
    private static final ConnectorSession SESSION = TestingConnectorSession.builder()
            .setPropertyMetadata(new BigQuerySessionProperties(new BigQueryConfig()).getSessionProperties())
            .build();

    private final ListeningExecutorService executorService = listeningDecorator(
            newFixedThreadPool(4, daemonThreadsNamed("test-bigquery-metadata-listing-%s")));

    @AfterAll
    public void tearDown()
    {
        executorService.shutdownNow();
    }

    @Test
    public void testRelationFilterSelectsSingleTable()
    {
        Map<TableId, TableInfo> tables = createTables(SCHEMA_NAME, 20);
        CountingBigQueryClient client = createClient(ImmutableMap.of(SCHEMA_NAME, ImmutableList.copyOf(tables.keySet())), tables);
        BigQueryMetadata metadata = createMetadata(client);

        SchemaTableName targetTable = new SchemaTableName(SCHEMA_NAME, "table_07");
        AtomicReference<Set<SchemaTableName>> observedInput = new AtomicReference<>();

        List<RelationColumnsMetadata> results = ImmutableList.copyOf(metadata.streamRelationColumns(
                SESSION,
                Optional.of(SCHEMA_NAME),
                relationNames -> {
                    observedInput.set(relationNames);
                    return relationNames.contains(targetTable) ? ImmutableSet.of(targetTable) : ImmutableSet.of();
                }));

        assertThat(observedInput.get()).hasSize(20);
        assertThat(client.getTableCallCount()).isEqualTo(1);
        assertThat(results).containsExactly(
                RelationColumnsMetadata.forTable(
                        targetTable,
                        ImmutableList.of(
                                new ColumnMetadata("id", BIGINT),
                                new ColumnMetadata("col_07", VARCHAR))));
    }

    @Test
    public void testRelationFilterReturnsEmpty()
    {
        Map<TableId, TableInfo> tables = createTables(SCHEMA_NAME, 20);
        CountingBigQueryClient client = createClient(ImmutableMap.of(SCHEMA_NAME, ImmutableList.copyOf(tables.keySet())), tables);
        BigQueryMetadata metadata = createMetadata(client);

        AtomicBoolean filterCalled = new AtomicBoolean();
        AtomicReference<Set<SchemaTableName>> observedInput = new AtomicReference<>();

        List<RelationColumnsMetadata> results = ImmutableList.copyOf(metadata.streamRelationColumns(
                SESSION,
                Optional.of(SCHEMA_NAME),
                relationNames -> {
                    filterCalled.set(true);
                    observedInput.set(relationNames);
                    return ImmutableSet.of();
                }));

        assertThat(filterCalled).isTrue();
        assertThat(observedInput.get()).hasSize(20);
        assertThat(results).isEmpty();
        assertThat(client.getTableCallCount()).isEqualTo(0);
    }

    @Test
    public void testRelationFilterUnfiltered()
    {
        Map<TableId, TableInfo> tables = createTables(SCHEMA_NAME, 20);
        CountingBigQueryClient client = createClient(ImmutableMap.of(SCHEMA_NAME, ImmutableList.copyOf(tables.keySet())), tables);
        BigQueryMetadata metadata = createMetadata(client);

        List<RelationColumnsMetadata> results = ImmutableList.copyOf(metadata.streamRelationColumns(
                SESSION,
                Optional.of(SCHEMA_NAME),
                UnaryOperator.identity()));

        assertThat(client.getTableCallCount()).isEqualTo(20);
        assertThat(results).hasSize(20);

        Map<SchemaTableName, List<ColumnMetadata>> expected = IntStream.range(0, 20)
                .boxed()
                .collect(toImmutableMap(
                        i -> new SchemaTableName(SCHEMA_NAME, tableName(i)),
                        i -> ImmutableList.of(
                                new ColumnMetadata("id", BIGINT),
                                new ColumnMetadata("col_%02d".formatted(i), VARCHAR))));
        Map<SchemaTableName, List<ColumnMetadata>> actual = results.stream()
                .collect(toImmutableMap(
                        RelationColumnsMetadata::name,
                        relation -> relation.tableColumns().orElseThrow()));
        assertThat(actual).isEqualTo(expected);
    }

    @Test
    public void testMissingTableSkippedCleanly()
    {
        TableId table0 = TableId.of(PROJECT_ID, SCHEMA_NAME, "table_00");
        TableId deletedTable = TableId.of(PROJECT_ID, SCHEMA_NAME, "table_01");
        TableId table2 = TableId.of(PROJECT_ID, SCHEMA_NAME, "table_02");

        Map<TableId, TableInfo> existingTables = ImmutableMap.of(
                table0, tableInfo(table0, "col_00"),
                table2, tableInfo(table2, "col_02"));
        CountingBigQueryClient client = createClient(
                ImmutableMap.of(SCHEMA_NAME, ImmutableList.of(table0, deletedTable, table2)),
                existingTables);
        BigQueryMetadata metadata = createMetadata(client);

        List<RelationColumnsMetadata> results = ImmutableList.copyOf(metadata.streamRelationColumns(
                SESSION,
                Optional.of(SCHEMA_NAME),
                UnaryOperator.identity()));

        assertThat(client.getTableCallCount()).isEqualTo(3);
        assertThat(results).containsExactlyInAnyOrder(
                RelationColumnsMetadata.forTable(
                        new SchemaTableName(SCHEMA_NAME, "table_00"),
                        ImmutableList.of(new ColumnMetadata("id", BIGINT), new ColumnMetadata("col_00", VARCHAR))),
                RelationColumnsMetadata.forTable(
                        new SchemaTableName(SCHEMA_NAME, "table_02"),
                        ImmutableList.of(new ColumnMetadata("id", BIGINT), new ColumnMetadata("col_02", VARCHAR))));
    }

    @Test
    public void testNonExistentSchemaInvokesRelationFilterWithEmptySet()
    {
        Map<TableId, TableInfo> tables = createTables(SCHEMA_NAME, 5);
        CountingBigQueryClient client = createClient(ImmutableMap.of(SCHEMA_NAME, ImmutableList.copyOf(tables.keySet())), tables);
        BigQueryMetadata metadata = createMetadata(client);

        AtomicBoolean filterCalled = new AtomicBoolean();
        AtomicReference<Set<SchemaTableName>> observedInput = new AtomicReference<>();

        List<RelationColumnsMetadata> results = ImmutableList.copyOf(metadata.streamRelationColumns(
                SESSION,
                Optional.of("non_existent_schema"),
                relationNames -> {
                    filterCalled.set(true);
                    observedInput.set(relationNames);
                    return relationNames;
                }));

        assertThat(filterCalled).isTrue();
        assertThat(observedInput.get()).isEmpty();
        assertThat(results).isEmpty();
        assertThat(client.getTableCallCount()).isEqualTo(0);
    }

    @Test
    public void testTableWithoutSchemaThrowsTableNotFoundExceptionDirectly()
    {
        TableId validTable = TableId.of(PROJECT_ID, SCHEMA_NAME, "table_00");
        TableId schemalessTable = TableId.of(PROJECT_ID, SCHEMA_NAME, "table_01");

        Map<TableId, TableInfo> tables = ImmutableMap.of(
                validTable, tableInfo(validTable, "col_00"),
                schemalessTable, TableInfo.of(schemalessTable, StandardTableDefinition.newBuilder().build()));
        CountingBigQueryClient client = createClient(
                ImmutableMap.of(SCHEMA_NAME, ImmutableList.of(validTable, schemalessTable)),
                tables);
        BigQueryMetadata metadata = createMetadata(client);

        assertThatThrownBy(() -> metadata.streamRelationColumns(
                SESSION,
                Optional.of(SCHEMA_NAME),
                UnaryOperator.identity()))
                .isInstanceOf(TableNotFoundException.class)
                .hasMessageContaining("has no schema");
    }

    private BigQueryMetadata createMetadata(CountingBigQueryClient client)
    {
        BigQueryConfig config = new BigQueryConfig().setProjectId(PROJECT_ID);
        BigQueryClientFactory clientFactory = new BigQueryClientFactory(
                new SingletonIdentityCacheMapping(),
                TYPE_MANAGER,
                config,
                new ViewMaterializationCache(config),
                new BigQueryLabelFactory(config.getQueryLabelName(), new FormatInterpolator<>(config.getQueryLabelFormat(), SessionInterpolatedValues.values())),
                ImmutableSet.of())
        {
            @Override
            protected BigQueryClient createBigQueryClient(ConnectorSession session)
            {
                return client;
            }
        };

        return new BigQueryMetadata(
                clientFactory,
                new BigQueryWriteClientFactory(ImmutableSet.of()),
                RetrySettings.newBuilder().build(),
                TYPE_MANAGER,
                executorService,
                false);
    }

    private static CountingBigQueryClient createClient(Map<String, List<TableId>> tablesByDataset, Map<TableId, TableInfo> tableInfos)
    {
        BigQueryConfig config = new BigQueryConfig().setProjectId(PROJECT_ID);
        return new CountingBigQueryClient(config, tablesByDataset, tableInfos);
    }

    private static Map<TableId, TableInfo> createTables(String dataset, int count)
    {
        return IntStream.range(0, count)
                .boxed()
                .collect(toImmutableMap(
                        i -> TableId.of(PROJECT_ID, dataset, tableName(i)),
                        i -> tableInfo(TableId.of(PROJECT_ID, dataset, tableName(i)), "col_%02d".formatted(i))));
    }

    private static String tableName(int index)
    {
        return "table_%02d".formatted(index);
    }

    private static TableInfo tableInfo(TableId tableId, String stringColumnName)
    {
        Schema schema = Schema.of(
                Field.of("id", StandardSQLTypeName.INT64),
                Field.of(stringColumnName, StandardSQLTypeName.STRING));
        return TableInfo.of(tableId, StandardTableDefinition.of(schema));
    }

    private static final class CountingBigQueryClient
            extends BigQueryClient
    {
        private final Map<String, List<TableId>> tablesByDataset;
        private final Map<TableId, TableInfo> tableInfos;
        private final AtomicInteger getTableCalls = new AtomicInteger();

        private CountingBigQueryClient(
                BigQueryConfig config,
                Map<String, List<TableId>> tablesByDataset,
                Map<TableId, TableInfo> tableInfos)
        {
            super(
                    Reflection.newProxy(BigQuery.class, (_, method, _) -> {
                        throw new AssertionError("Unexpected BigQuery method call: " + method.getName());
                    }),
                    new BigQueryLabelFactory(config.getQueryLabelName(), new FormatInterpolator<>(config.getQueryLabelFormat(), SessionInterpolatedValues.values())),
                    TYPE_MANAGER,
                    config.isCaseInsensitiveNameMatching(),
                    config.getCaseInsensitiveNameMatchingCacheTtl(),
                    new ViewMaterializationCache(config),
                    config.getMetadataCacheTtl(),
                    config.getMetadataPageSize(),
                    config.getProjectId());
            this.tablesByDataset = ImmutableMap.copyOf(tablesByDataset);
            this.tableInfos = ImmutableMap.copyOf(tableInfos);
        }

        @Override
        public List<DatasetId> listDatasetIds(String projectId)
        {
            return tablesByDataset.keySet().stream()
                    .map(dataset -> DatasetId.of(projectId, dataset))
                    .toList();
        }

        @Override
        public Iterable<TableId> listTableIds(DatasetId remoteDatasetId)
        {
            List<TableId> tableIds = tablesByDataset.get(remoteDatasetId.getDataset());
            if (tableIds == null) {
                throw new TrinoException(
                        BIGQUERY_LISTING_TABLE_ERROR,
                        "Failed to retrieve tables from BigQuery",
                        new BigQueryException(404, "Not found: Dataset " + remoteDatasetId.getProject() + ":" + remoteDatasetId.getDataset()));
            }
            return tableIds;
        }

        @Override
        public Optional<TableInfo> getTable(TableId remoteTableId)
        {
            getTableCalls.incrementAndGet();
            return Optional.ofNullable(tableInfos.get(remoteTableId));
        }

        int getTableCallCount()
        {
            return getTableCalls.get();
        }
    }
}
