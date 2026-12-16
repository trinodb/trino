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
package io.trino.execution;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.Session;
import io.trino.connector.MockConnectorFactory;
import io.trino.connector.MockConnectorPlugin;
import io.trino.connector.MockConnectorTableHandle;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.ConnectorViewDefinition;
import io.trino.spi.connector.ConnectorViewDefinition.ViewColumn;
import io.trino.spi.connector.SchemaTableName;
import io.trino.sql.query.QueryAssertions;
import io.trino.testing.QueryRunner;
import io.trino.testing.StandaloneQueryRunner;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.util.Optional;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.SAME_THREAD;

@TestInstance(PER_CLASS)
@Execution(SAME_THREAD)
public class TestEnforcedFilterColumnsViews
{
    private static final String ENFORCED_COLUMNS_MESSAGE = "Enforced columns [mock.mockschema.orders.orderkey] must be referenced in the WHERE clause";

    private final QueryAssertions assertions;

    public TestEnforcedFilterColumnsViews()
    {
        Session session = testSessionBuilder()
                .setCatalog("mock")
                .setSchema("mockschema")
                .build();
        QueryRunner runner = new StandaloneQueryRunner(
                session,
                builder -> builder.addProperty("query.enforced-filter-columns", "mock.mockschema.orders.orderkey"));
        runner.installPlugin(new MockConnectorPlugin(MockConnectorFactory.builder()
                .withListSchemaNames(_ -> ImmutableList.of("mockschema"))
                .withGetColumns(schemaTableName -> {
                    if (schemaTableName.getTableName().equals("orders")) {
                        return ImmutableList.of(
                                ColumnMetadata.builder().setName("orderkey").setType(BIGINT).build(),
                                ColumnMetadata.builder().setName("name").setType(VARCHAR).build());
                    }
                    return ImmutableList.of();
                })
                .withGetTableHandle((_, schemaTableName) -> {
                    if (schemaTableName.getTableName().startsWith("orders_view")) {
                        return null;
                    }
                    return new MockConnectorTableHandle(schemaTableName);
                })
                .withGetViews((_, _) -> ImmutableMap.of(
                        new SchemaTableName("mockschema", "orders_view_filtered"), viewDefinition(
                                "SELECT orderkey FROM mock.mockschema.orders WHERE orderkey = 1",
                                new ViewColumn("orderkey", BIGINT.getTypeId(), Optional.empty())),
                        new SchemaTableName("mockschema", "orders_view_all"), viewDefinition(
                                "SELECT orderkey FROM mock.mockschema.orders",
                                new ViewColumn("orderkey", BIGINT.getTypeId(), Optional.empty())),
                        new SchemaTableName("mockschema", "orders_view_other"), viewDefinition(
                                "SELECT orderkey FROM mock.mockschema.orders WHERE name = 'x'",
                                new ViewColumn("orderkey", BIGINT.getTypeId(), Optional.empty())),
                        new SchemaTableName("mockschema", "orders_view_aliased"), viewDefinition(
                                "SELECT orderkey AS k FROM mock.mockschema.orders",
                                new ViewColumn("k", BIGINT.getTypeId(), Optional.empty())),
                        new SchemaTableName("mockschema", "orders_view_renamed"), viewDefinition(
                                "SELECT name AS k FROM mock.mockschema.orders",
                                new ViewColumn("k", VARCHAR.getTypeId(), Optional.empty())),
                        new SchemaTableName("mockschema", "orders_view_nested"), viewDefinition(
                                "SELECT orderkey FROM mock.mockschema.orders_view_filtered",
                                new ViewColumn("orderkey", BIGINT.getTypeId(), Optional.empty()))))
                .build()));
        runner.createCatalog("mock", "mock", ImmutableMap.of());
        assertions = new QueryAssertions(runner);
    }

    private static ConnectorViewDefinition viewDefinition(String sql, ViewColumn... columns)
    {
        return new ConnectorViewDefinition(
                sql,
                Optional.empty(),
                Optional.empty(),
                ImmutableList.copyOf(columns),
                Optional.empty(),
                Optional.empty(),
                true,
                ImmutableList.of());
    }

    @AfterAll
    public void teardown()
    {
        assertions.close();
    }

    @Test
    public void testEnforcedColumnIsUsedInWhereClause()
    {
        assertThat(assertions.query("SELECT count(*) FROM orders WHERE orderkey = 1"))
                .matches("VALUES BIGINT '0'");
    }

    @Test
    public void testEnforcedColumnIsMissingFromWhereClause()
    {
        assertThat(assertions.query("SELECT count(*) FROM orders"))
                .failure()
                .hasMessageContaining(ENFORCED_COLUMNS_MESSAGE);
    }

    @Test
    public void testEnforcedColumnSatisfiedByViewWhereClause()
    {
        assertThat(assertions.query("SELECT count(*) FROM orders_view_filtered"))
                .matches("VALUES BIGINT '0'");
    }

    @Test
    public void testEnforcedColumnMissingFromViewWhereClause()
    {
        assertThat(assertions.query("SELECT count(*) FROM orders_view_all"))
                .failure()
                .hasMessageContaining(ENFORCED_COLUMNS_MESSAGE);
    }

    @Test
    public void testViewWhereOnOtherColumnDoesNotSatisfyEnforcedColumn()
    {
        assertThat(assertions.query("SELECT count(*) FROM orders_view_other"))
                .failure()
                .hasMessageContaining(ENFORCED_COLUMNS_MESSAGE);
    }

    @Test
    public void testEnforcedColumnSatisfiedByFilterOnViewColumn()
    {
        assertThat(assertions.query("SELECT count(*) FROM orders_view_all WHERE orderkey = 1"))
                .matches("VALUES BIGINT '0'");
    }

    @Test
    public void testEnforcedColumnSatisfiedByFilterOnAliasedViewColumn()
    {
        assertThat(assertions.query("SELECT count(*) FROM orders_view_aliased WHERE k = 1"))
                .matches("VALUES BIGINT '0'");
    }

    @Test
    public void testFilterOnViewColumnNotMappedToEnforcedColumn()
    {
        assertThat(assertions.query("SELECT count(*) FROM orders_view_renamed WHERE k = 'x'"))
                .failure()
                .hasMessageContaining(ENFORCED_COLUMNS_MESSAGE);
    }

    @Test
    public void testEnforcedColumnSatisfiedByNestedViewWhereClause()
    {
        assertThat(assertions.query("SELECT count(*) FROM orders_view_nested"))
                .matches("VALUES BIGINT '0'");
    }

    @Test
    public void testEnforcedColumnSatisfiedByFilterOnNestedViewColumn()
    {
        assertThat(assertions.query("SELECT count(*) FROM orders_view_nested WHERE orderkey = 1"))
                .matches("VALUES BIGINT '0'");
    }

    @Test
    public void testExplainViewWithEnforcedColumnInWhereClause()
    {
        String plan = (String) assertions.getQueryRunner().execute("EXPLAIN SELECT count(*) FROM orders_view_filtered").getOnlyValue();
        assertThat(plan).contains("mock:mockschema.orders");
    }

    @Test
    public void testExplainViewWithoutEnforcedColumnInWhereClause()
    {
        assertThat(assertions.query("EXPLAIN SELECT count(*) FROM orders_view_all"))
                .failure()
                .hasMessageContaining(ENFORCED_COLUMNS_MESSAGE);
    }
}
