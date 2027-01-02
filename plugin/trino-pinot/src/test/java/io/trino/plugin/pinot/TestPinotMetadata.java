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
package io.trino.plugin.pinot;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.RelationColumnsMetadata;
import io.trino.spi.connector.RelationCommentMetadata;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.connector.TableNotFoundException;
import org.apache.pinot.spi.data.FieldSpec.DataType;
import org.apache.pinot.spi.data.Schema;
import org.apache.pinot.spi.data.Schema.SchemaBuilder;
import org.junit.jupiter.api.Test;

import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.UnaryOperator;

import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.util.concurrent.MoreExecutors.newDirectExecutorService;
import static io.trino.plugin.pinot.MetadataUtil.TEST_TABLE;
import static io.trino.plugin.pinot.PinotErrorCode.PINOT_AMBIGUOUS_TABLE_NAME;
import static io.trino.spi.connector.RelationCommentMetadata.forRelation;
import static io.trino.testing.assertions.Assert.assertEqualsIgnoreOrder;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestPinotMetadata
{
    private final PinotConfig pinotConfig = new PinotConfig().setControllerUrls(ImmutableList.of("localhost:9000"));
    private final PinotMetadata metadata = new PinotMetadata(new MockPinotClient(pinotConfig), pinotConfig, Executors.newSingleThreadExecutor(), new PinotTypeConverter(TESTING_TYPE_MANAGER));

    @Test
    public void testTables()
    {
        ConnectorSession session = TestPinotSplitManager.createSessionWithNumSplits(1, false, pinotConfig);
        List<SchemaTableName> schemaTableNames = metadata.listTables(session, Optional.empty());
        assertThat(ImmutableSet.copyOf(schemaTableNames)).isEqualTo(ImmutableSet.builder()
                .add(new SchemaTableName("default", TestPinotSplitManager.realtimeOnlyTable.tableName()))
                .add(new SchemaTableName("default", TestPinotSplitManager.hybridTable.tableName()))
                .add(new SchemaTableName("default", TEST_TABLE))
                .build());
        List<String> schemas = metadata.listSchemaNames(session);
        assertThat(ImmutableList.copyOf(schemas)).isEqualTo(ImmutableList.of("default"));
        PinotTableHandle withWeirdSchema = metadata.getTableHandle(
                session,
                new SchemaTableName("foo", TestPinotSplitManager.realtimeOnlyTable.tableName()),
                Optional.empty(),
                Optional.empty());
        assertThat(withWeirdSchema.tableName()).isEqualTo(TestPinotSplitManager.realtimeOnlyTable.tableName());
        PinotTableHandle withAnotherSchema = metadata.getTableHandle(
                session,
                new SchemaTableName(TestPinotSplitManager.realtimeOnlyTable.tableName(), TestPinotSplitManager.realtimeOnlyTable.tableName()),
                Optional.empty(),
                Optional.empty());
        assertThat(withAnotherSchema.tableName()).isEqualTo(TestPinotSplitManager.realtimeOnlyTable.tableName());
        PinotTableHandle withUppercaseTable = metadata.getTableHandle(
                session,
                new SchemaTableName("default", TEST_TABLE),
                Optional.empty(),
                Optional.empty());
        assertThat(withUppercaseTable.tableName()).isEqualTo("airlineStats");
    }

    @Test
    public void testStreamRelationColumnsSelectiveFilter()
    {
        ConnectorSession session = TestPinotSplitManager.createSessionWithNumSplits(1, false, pinotConfig);
        CountingPinotClient client = new CountingPinotClient(pinotConfig, TestPinotQueryBase.getTestingMetadata());
        PinotMetadata pinotMetadata = createPinotMetadata(client);
        List<SchemaTableName> allTables = pinotMetadata.listTables(session, Optional.empty());
        assertThat(allTables).hasSize(9);

        SchemaTableName targetTable = new SchemaTableName("default", "test_table");
        AtomicReference<Set<SchemaTableName>> receivedByFilter = new AtomicReference<>();

        Iterator<RelationColumnsMetadata> iterator = pinotMetadata.streamRelationColumns(
                session,
                Optional.empty(),
                tables -> {
                    receivedByFilter.set(ImmutableSet.copyOf(tables));
                    return ImmutableSet.of(targetTable);
                });

        assertThat(receivedByFilter.get()).isEqualTo(ImmutableSet.copyOf(allTables));
        // Schemas are fetched lazily as the iterator is consumed
        assertThat(client.fetchedSchemas()).isEmpty();

        List<RelationColumnsMetadata> results = ImmutableList.copyOf(iterator);
        assertThat(results).hasSize(1);
        assertThat(results.getFirst().name()).isEqualTo(targetTable);
        assertThat(results.getFirst().tableColumns()).isPresent();
        assertThat(results.getFirst().tableColumns().orElseThrow().stream()
                .map(ColumnMetadata::getName)
                .collect(toImmutableSet()))
                .containsExactlyInAnyOrder("col_1", "col_2", "col_3");
        // Only the 1 surviving table had its schema fetched instead of all 9 tables
        assertThat(client.fetchedSchemas()).containsExactly("test_table");
    }

    @Test
    public void testStreamRelationColumnsEmptyFilter()
    {
        ConnectorSession session = TestPinotSplitManager.createSessionWithNumSplits(1, false, pinotConfig);
        CountingPinotClient client = new CountingPinotClient(pinotConfig, TestPinotQueryBase.getTestingMetadata());
        PinotMetadata pinotMetadata = createPinotMetadata(client);
        List<SchemaTableName> allTables = pinotMetadata.listTables(session, Optional.empty());
        assertThat(allTables).hasSize(9);

        AtomicReference<Set<SchemaTableName>> receivedByFilter = new AtomicReference<>();
        List<RelationColumnsMetadata> results = ImmutableList.copyOf(pinotMetadata.streamRelationColumns(
                session,
                Optional.empty(),
                tables -> {
                    receivedByFilter.set(ImmutableSet.copyOf(tables));
                    return ImmutableSet.of();
                }));

        assertThat(receivedByFilter.get()).isEqualTo(ImmutableSet.copyOf(allTables));
        assertThat(results).isEmpty();
        assertThat(client.fetchedSchemas()).isEmpty();
    }

    @Test
    public void testStreamRelationColumnsSkipsDisappearedTable()
    {
        ConnectorSession session = TestPinotSplitManager.createSessionWithNumSplits(1, false, pinotConfig);
        CountingPinotClient client = new CountingPinotClient(
                pinotConfig,
                TestPinotQueryBase.getTestingMetadata(),
                ImmutableSet.of("test_table"));
        PinotMetadata pinotMetadata = createPinotMetadata(client);

        SchemaTableName disappearedTable = new SchemaTableName("default", "test_table");
        SchemaTableName existingTable = new SchemaTableName("default", "primitive_types_table");

        List<RelationColumnsMetadata> results = ImmutableList.copyOf(pinotMetadata.streamRelationColumns(
                session,
                Optional.empty(),
                _ -> ImmutableSet.of(disappearedTable, existingTable)));

        assertThat(results)
                .extracting(RelationColumnsMetadata::name)
                .containsExactly(existingTable);
        assertThat(client.fetchedSchemas()).containsExactly("primitive_types_table");
    }

    @Test
    public void testStreamRelationCommentsAvoidsSchemaFetches()
    {
        ConnectorSession session = TestPinotSplitManager.createSessionWithNumSplits(1, false, pinotConfig);
        CountingPinotClient client = new CountingPinotClient(pinotConfig, TestPinotQueryBase.getTestingMetadata());
        PinotMetadata pinotMetadata = createPinotMetadata(client);
        List<SchemaTableName> allTables = pinotMetadata.listTables(session, Optional.empty());
        assertThat(allTables).hasSize(9);

        // Unfiltered: all tables returned with Optional.empty() comment and 0 getTableSchema calls
        List<RelationCommentMetadata> allComments = ImmutableList.copyOf(
                pinotMetadata.streamRelationComments(session, Optional.empty(), UnaryOperator.identity()));
        assertEqualsIgnoreOrder(
                allComments,
                allTables.stream()
                        .map(tableName -> forRelation(tableName, Optional.empty()))
                        .toList());
        assertThat(client.fetchedSchemas()).isEmpty();

        // Selective filter: only allowed table returned and 0 getTableSchema calls
        SchemaTableName targetTable = new SchemaTableName("default", "test_table");
        List<RelationCommentMetadata> filteredComments = ImmutableList.copyOf(
                pinotMetadata.streamRelationComments(session, Optional.empty(), _ -> ImmutableSet.of(targetTable)));
        assertThat(filteredComments)
                .containsExactly(forRelation(targetTable, Optional.empty()));
        assertThat(client.fetchedSchemas()).isEmpty();

        // Empty filter: filter still invoked, empty result, 0 getTableSchema calls
        AtomicReference<Set<SchemaTableName>> receivedByFilter = new AtomicReference<>();
        List<RelationCommentMetadata> emptyComments = ImmutableList.copyOf(
                pinotMetadata.streamRelationComments(session, Optional.empty(), tables -> {
                    receivedByFilter.set(ImmutableSet.copyOf(tables));
                    return ImmutableSet.of();
                }));
        assertThat(receivedByFilter.get()).isEqualTo(ImmutableSet.copyOf(allTables));
        assertThat(emptyComments).isEmpty();
        assertThat(client.fetchedSchemas()).isEmpty();
    }

    @Test
    public void testAmbiguousTablesInStreamRelationColumnsAndComments()
    {
        ConnectorSession session = TestPinotSplitManager.createSessionWithNumSplits(1, false, pinotConfig);
        Schema duplicateSchema = new SchemaBuilder()
                .setSchemaName("dup_table")
                .addSingleValueDimension("col", DataType.STRING)
                .build();
        Map<String, Schema> metadataWithAmbiguousTable = ImmutableMap.of(
                "dup_table", duplicateSchema,
                "dup_Table", duplicateSchema);

        CountingPinotClient client = new CountingPinotClient(pinotConfig, metadataWithAmbiguousTable);
        PinotMetadata pinotMetadata = createPinotMetadata(client);
        SchemaTableName ambiguousTable = new SchemaTableName("default", "dup_table");
        SchemaTableName hybridTable = new SchemaTableName("default", TestPinotSplitManager.hybridTable.tableName());

        // Allowed ambiguous table still fails streamRelationColumns with PINOT_AMBIGUOUS_TABLE_NAME
        assertThatThrownBy(() -> ImmutableList.copyOf(
                pinotMetadata.streamRelationColumns(session, Optional.empty(), _ -> ImmutableSet.of(ambiguousTable))))
                .isInstanceOf(PinotException.class)
                .extracting(e -> ((PinotException) e).getErrorCode())
                .isEqualTo(PINOT_AMBIGUOUS_TABLE_NAME.toErrorCode());

        // Denied ambiguous table does not fail streamRelationColumns
        List<RelationColumnsMetadata> allowedColumns = ImmutableList.copyOf(
                pinotMetadata.streamRelationColumns(session, Optional.empty(), _ -> ImmutableSet.of(hybridTable)));
        assertThat(allowedColumns)
                .extracting(RelationColumnsMetadata::name)
                .containsExactly(hybridTable);
        assertThat(client.fetchedSchemas()).containsExactly(TestPinotSplitManager.hybridTable.tableName());

        // Ambiguous table in streamRelationComments succeeds with Optional.empty() and 0 additional schema calls
        List<RelationCommentMetadata> comments = ImmutableList.copyOf(
                pinotMetadata.streamRelationComments(session, Optional.empty(), UnaryOperator.identity()));
        assertThat(comments)
                .contains(forRelation(ambiguousTable, Optional.empty()));
        assertThat(client.fetchedSchemas()).containsExactly(TestPinotSplitManager.hybridTable.tableName());
    }

    private PinotMetadata createPinotMetadata(CountingPinotClient client)
    {
        return new PinotMetadata(client, pinotConfig, newDirectExecutorService(), new PinotTypeConverter(TESTING_TYPE_MANAGER));
    }

    private static class CountingPinotClient
            extends MockPinotClient
    {
        private final List<String> fetchedSchemas = new CopyOnWriteArrayList<>();
        private final Set<String> disappearedTables;

        CountingPinotClient(PinotConfig pinotConfig, Map<String, Schema> metadata)
        {
            this(pinotConfig, metadata, ImmutableSet.of());
        }

        CountingPinotClient(PinotConfig pinotConfig, Map<String, Schema> metadata, Set<String> disappearedTables)
        {
            super(pinotConfig, metadata);
            this.disappearedTables = ImmutableSet.copyOf(disappearedTables);
        }

        @Override
        public String getPinotTableNameFromTrinoTableName(String trinoTableName)
        {
            if (disappearedTables.contains(trinoTableName)) {
                throw new TableNotFoundException(new SchemaTableName(PinotMetadata.SCHEMA_NAME, trinoTableName));
            }
            return super.getPinotTableNameFromTrinoTableName(trinoTableName);
        }

        @Override
        public Schema getTableSchema(String table)
                throws Exception
        {
            fetchedSchemas.add(table);
            return super.getTableSchema(table);
        }

        List<String> fetchedSchemas()
        {
            return ImmutableList.copyOf(fetchedSchemas);
        }
    }
}
