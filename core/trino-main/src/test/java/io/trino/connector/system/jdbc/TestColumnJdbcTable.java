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
package io.trino.connector.system.jdbc;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableMultiset;
import com.google.common.collect.Multiset;
import io.trino.connector.MockConnectorFactory;
import io.trino.connector.MockConnectorPlugin;
import io.trino.connector.MockConnectorTableHandle;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.connector.TableColumnsMetadata;
import io.trino.testing.QueryRunner;
import io.trino.testing.StandaloneQueryRunner;
import io.trino.testing.services.junit.SequentialMethods;
import io.trino.tracing.TrinoAttributes;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableMultiset.toImmutableMultiset;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.spi.type.BigintType.BIGINT;
import static java.util.stream.Collectors.joining;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

@TestInstance(PER_CLASS)
@SequentialMethods // metadata calls are read from the spans of the last query
final class TestColumnJdbcTable
{
    private static final List<ColumnMetadata> COLUMNS = ImmutableList.of(new ColumnMetadata("id", BIGINT));
    private static final Map<String, List<String>> TABLES = ImmutableMap.of(
            "s1", ImmutableList.of("orders", "t1", "t2"),
            "s2", ImmutableList.of("t1", "t2", "t3"),
            "sales_a", ImmutableList.of("t1", "t2"),
            "sales_b", ImmutableList.of("t1", "t2"),
            "other", ImmutableList.of("t1"));

    private final QueryRunner queryRunner = new StandaloneQueryRunner(TEST_SESSION);

    TestColumnJdbcTable()
    {
        queryRunner.installPlugin(new MockConnectorPlugin(connectorFactory("mock", TABLES).build()));
        queryRunner.createCatalog("c", "mock", ImmutableMap.of());

        queryRunner.installPlugin(new MockConnectorPlugin(connectorFactory("mock2", ImmutableMap.of("s2", ImmutableList.of("t1"))).build()));
        queryRunner.createCatalog("c2", "mock2", ImmutableMap.of());

        queryRunner.installPlugin(new MockConnectorPlugin(connectorFactory("ignores_schema", TABLES)
                .withStreamTableColumns((_, _) -> TABLES.entrySet().stream()
                        .flatMap(entry -> entry.getValue().stream().map(table -> new SchemaTableName(entry.getKey(), table)))
                        .map(table -> TableColumnsMetadata.forTable(table, COLUMNS))
                        .iterator())
                .build()));
        queryRunner.createCatalog("ignores_schema", "ignores_schema", ImmutableMap.of());
    }

    private static MockConnectorFactory.Builder connectorFactory(String name, Map<String, List<String>> tables)
    {
        return MockConnectorFactory.builder()
                .withName(name)
                .withListSchemaNames(_ -> ImmutableList.copyOf(tables.keySet()))
                .withListTables((_, schema) -> tables.getOrDefault(schema, ImmutableList.of()))
                .withGetTableHandle((_, table) -> tables.getOrDefault(table.getSchemaName(), ImmutableList.of()).contains(table.getTableName())
                        ? new MockConnectorTableHandle(table)
                        : null)
                .withGetColumns(_ -> COLUMNS);
    }

    @AfterAll
    void tearDown()
    {
        queryRunner.close();
    }

    @Test
    void testMultipleSchemasUseBulkListing()
    {
        assertThat(listColumns("table_cat = 'c' AND table_schem IN ('s1', 's2')"))
                .containsExactlyInAnyOrder("c.s1.orders.id", "c.s1.t1.id", "c.s1.t2.id", "c.s2.t1.id", "c.s2.t2.id", "c.s2.t3.id");
        assertThat(metadataCalls("c")).isEqualTo(ImmutableMultiset.of("streamRelationColumns", "streamRelationColumns"));
    }

    @Test
    void testBulkListingIgnoringRequestedSchema()
    {
        assertThat(listColumns("table_cat = 'ignores_schema' AND table_schem IN ('sales_a', 'sales_b')"))
                .containsExactlyInAnyOrder(
                        "ignores_schema.sales_a.t1.id",
                        "ignores_schema.sales_a.t2.id",
                        "ignores_schema.sales_b.t1.id",
                        "ignores_schema.sales_b.t2.id");
        assertThat(metadataCalls("ignores_schema")).isEqualTo(ImmutableMultiset.of("streamRelationColumns", "streamRelationColumns"));

        assertThat(queryRunner.execute(
                """
                SELECT table_schema || '.' || table_name || '.' || column_name
                FROM ignores_schema.information_schema.columns
                WHERE table_schema IN ('sales_a', 'sales_b')
                """).getOnlyColumn())
                .containsExactlyInAnyOrder("sales_a.t1.id", "sales_a.t2.id", "sales_b.t1.id", "sales_b.t2.id");
    }

    @Test
    void testTableNameIsNotNullUsesBulkListing()
    {
        assertThat(listColumns("table_cat = 'c' AND table_schem IN ('sales_a', 'sales_b') AND table_name IS NOT NULL"))
                .containsExactlyInAnyOrder("c.sales_a.t1.id", "c.sales_a.t2.id", "c.sales_b.t1.id", "c.sales_b.t2.id");
        assertThat(metadataCalls("c")).isEqualTo(ImmutableMultiset.of("streamRelationColumns", "streamRelationColumns"));
    }

    @Test
    void testSchemaLikeListsSchemasOnce()
    {
        assertThat(listColumns("table_cat = 'c' AND table_schem LIKE 'sales%'"))
                .containsExactlyInAnyOrder("c.sales_a.t1.id", "c.sales_a.t2.id", "c.sales_b.t1.id", "c.sales_b.t2.id");
        assertThat(metadataCalls("c")).isEqualTo(ImmutableMultiset.of("listSchemaNames", "streamRelationColumns", "streamRelationColumns"));
    }

    @Test
    void testSchemaInListIsPrunedWithoutListingSchemas()
    {
        // A suffix pattern does not narrow the domain, so both names reach applyFilter
        assertThat(listColumns("table_cat = 'c' AND table_schem IN ('s1', 's2') AND table_schem LIKE '%1'"))
                .containsExactlyInAnyOrder("c.s1.orders.id", "c.s1.t1.id", "c.s1.t2.id");
        assertThat(metadataCalls("c")).isEqualTo(ImmutableMultiset.of("streamRelationColumns"));
    }

    @Test
    void testSingleTableNameDoesNotListTables()
    {
        assertThat(listColumns("table_cat = 'c' AND table_name = 'orders'"))
                .containsExactly("c.s1.orders.id");
        // One lookup in each of the five schemas, only one of which has the table
        assertThat(metadataCalls("c")).isEqualTo(ImmutableMultiset.<String>builder()
                .add("listSchemaNames")
                .addCopies("getSystemTable", 20)
                .addCopies("getMaterializedView", 5)
                .addCopies("getView", 5)
                .addCopies("redirectTable", 5)
                .addCopies("getTableHandle", 5)
                .add("getTableMetadata")
                .build());
    }

    @Test
    void testImpossibleSchemaNamesAreSkipped()
    {
        assertThat(listColumns("table_cat = 'c' AND table_schem IN ('s1', 'UPPERCASE', '')"))
                .containsExactlyInAnyOrder("c.s1.orders.id", "c.s1.t1.id", "c.s1.t2.id");
        assertThat(metadataCalls("c")).isEqualTo(ImmutableMultiset.of("streamRelationColumns"));

        assertThat(listColumns("table_cat = 'c' AND table_schem IN ('s1', 'UPPERCASE', '') AND table_name LIKE 'ord%'"))
                .containsExactly("c.s1.orders.id");
        assertThat(metadataCalls("c")).isEqualTo(ImmutableMultiset.<String>builder()
                .add("listTables")
                .addCopies("getSystemTable", 4)
                .add("getMaterializedView")
                .add("getView")
                .add("redirectTable")
                .add("getTableHandle")
                .add("getTableMetadata")
                .build());
    }

    @Test
    void testSchemaInListAtLimitUsesRequestedSchemas()
    {
        assertThat(listColumns("table_cat = 'c' AND table_schem IN (%s)".formatted(schemaList(100))))
                .containsExactlyInAnyOrder("c.s1.orders.id", "c.s1.t1.id", "c.s1.t2.id");
        assertThat(metadataCalls("c")).isEqualTo(ImmutableMultiset.builder()
                .addCopies("streamRelationColumns", 100)
                .build());
    }

    @Test
    void testSchemaInListAboveLimitListsSchemas()
    {
        assertThat(listColumns("table_cat = 'c' AND table_schem IN (%s)".formatted(schemaList(101))))
                .containsExactlyInAnyOrder("c.s1.orders.id", "c.s1.t1.id", "c.s1.t2.id");
        assertThat(metadataCalls("c")).isEqualTo(ImmutableMultiset.of("listSchemaNames", "streamRelationColumns"));
    }

    @Test
    void testMultipleSchemasAndMultipleTables()
    {
        assertThat(listColumns("table_cat = 'c' AND table_schem IN ('s1', 's2') AND table_name IN ('t1', 't2')"))
                .containsExactlyInAnyOrder("c.s1.t1.id", "c.s1.t2.id", "c.s2.t1.id", "c.s2.t2.id");
        assertThat(metadataCalls("c")).isEqualTo(ImmutableMultiset.<String>builder()
                .addCopies("listTables", 2)
                .addCopies("getSystemTable", 16)
                .addCopies("getMaterializedView", 4)
                .addCopies("getView", 4)
                .addCopies("redirectTable", 4)
                .addCopies("getTableHandle", 4)
                .addCopies("getTableMetadata", 4)
                .build());
    }

    @Test
    void testMultipleCatalogsListSchemas()
    {
        assertThat(listColumns("table_cat IN ('c', 'c2') AND table_schem IN ('s1', 's2')"))
                .containsExactlyInAnyOrder("c.s1.orders.id", "c.s1.t1.id", "c.s1.t2.id", "c.s2.t1.id", "c.s2.t2.id", "c.s2.t3.id", "c2.s2.t1.id");
        assertThat(metadataCalls("c")).isEqualTo(ImmutableMultiset.of("listSchemaNames", "streamRelationColumns", "streamRelationColumns"));
        assertThat(metadataCalls("c2")).isEqualTo(ImmutableMultiset.of("listSchemaNames", "streamRelationColumns"));
    }

    private static String schemaList(int size)
    {
        return IntStream.range(1, size)
                .mapToObj("'missing_%03d'"::formatted)
                .collect(joining(", ", "'s1', ", ""));
    }

    private List<Object> listColumns(String predicate)
    {
        return queryRunner.execute("SELECT table_cat || '.' || table_schem || '.' || table_name || '.' || column_name FROM system.jdbc.columns WHERE " + predicate)
                .getOnlyColumn()
                .toList();
    }

    private Multiset<String> metadataCalls(String catalog)
    {
        return queryRunner.getSpans().stream()
                .filter(span -> catalog.equals(span.getAttributes().get(TrinoAttributes.CATALOG)))
                .filter(span -> span.getName().startsWith("ConnectorMetadata."))
                .map(span -> span.getName().substring("ConnectorMetadata.".length()))
                // Every query involves these
                .filter(method -> !method.equals("beginQuery") && !method.equals("cleanupQuery"))
                .collect(toImmutableMultiset());
    }
}
