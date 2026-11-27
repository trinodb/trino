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
package io.trino.sql.planner.iterative.rule;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.Session;
import io.trino.connector.MockConnectorColumnHandle;
import io.trino.connector.MockConnectorFactory;
import io.trino.connector.MockConnectorTableHandle;
import io.trino.metadata.TableHandle;
import io.trino.spi.connector.Assignment;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.ProjectionApplicationResult;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.expression.ConnectorExpression;
import io.trino.spi.expression.Variable;
import io.trino.spi.predicate.TupleDomain;
import io.trino.sql.ir.IsNull;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.iterative.rule.test.PlanBuilder;
import io.trino.sql.planner.iterative.rule.test.RuleTester;
import io.trino.sql.planner.plan.JoinType;
import io.trino.sql.planner.plan.PlanNode;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.SystemSessionProperties.MERGE_CROSS_JOINED_GLOBAL_AGGREGATIONS;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.planner.assertions.PlanMatchPattern.anyTree;
import static io.trino.sql.planner.assertions.PlanMatchPattern.tableScan;
import static io.trino.testing.TestingHandles.TEST_CATALOG_NAME;
import static io.trino.testing.TestingSession.testSessionBuilder;

public class TestMergeCrossJoinedGlobalAggregationsRule
{
    private static final String SCHEMA = "test_schema";
    private static final SchemaTableName TABLE = new SchemaTableName(SCHEMA, "test_table");
    private static final ColumnHandle COLUMN_A = new MockConnectorColumnHandle("a", BIGINT);
    private static final ColumnHandle COLUMN_B = new MockConnectorColumnHandle("b", BIGINT);

    @Test
    public void testMergeScansWithConnectorColumnSelection()
    {
        // the connector records the selected columns in the table handle, as Iceberg does
        MockConnectorFactory factory = MockConnectorFactory.builder()
                .withListSchemaNames(_ -> ImmutableList.of(SCHEMA))
                .withListTables((_, schema) -> SCHEMA.equals(schema) ? ImmutableList.of(TABLE.getTableName()) : ImmutableList.of())
                .withGetColumns(_ -> ImmutableList.of(new ColumnMetadata("a", BIGINT), new ColumnMetadata("b", BIGINT)))
                .withApplyProjection(TestMergeCrossJoinedGlobalAggregationsRule::applyProjection)
                .build();
        Session session = testSessionBuilder()
                .setCatalog(TEST_CATALOG_NAME)
                .setSchema(SCHEMA)
                .setSystemProperty(MERGE_CROSS_JOINED_GLOBAL_AGGREGATIONS, "true")
                .build();
        try (RuleTester tester = RuleTester.builder().withDefaultCatalogConnectorFactory(factory).build()) {
            TableHandle table = tester.getCurrentCatalogTableHandle(SCHEMA, TABLE.getTableName());
            TableHandle readsA = withColumns(table, ImmutableList.of(COLUMN_A));
            TableHandle readsAB = withColumns(table, ImmutableList.of(COLUMN_A, COLUMN_B));

            tester.assertThat(new MergeCrossJoinedGlobalAggregations(tester.getMetadata()))
                    .withSession(session)
                    .on(p -> p.join(
                            JoinType.INNER,
                            countWhereNull(p, readsA, p.symbol("a1", BIGINT), Optional.empty(), 1),
                            countWhereNull(p, readsAB, p.symbol("a2", BIGINT), Optional.of(p.symbol("b2", BIGINT)), 2)))
                    .matches(anyTree(tableScan(readsAB.connectorHandle()::equals, TupleDomain.all(), ImmutableMap.of())));
        }
    }

    private static PlanNode countWhereNull(PlanBuilder p, TableHandle table, Symbol a, Optional<Symbol> b, int id)
    {
        ImmutableList.Builder<Symbol> symbols = ImmutableList.<Symbol>builder().add(a);
        ImmutableMap.Builder<Symbol, ColumnHandle> assignments = ImmutableMap.<Symbol, ColumnHandle>builder().put(a, COLUMN_A);
        b.ifPresent(symbol -> {
            symbols.add(symbol);
            assignments.put(symbol, COLUMN_B);
        });
        return p.aggregation(aggregation -> aggregation
                .globalGrouping()
                .addAggregation(p.symbol("count_" + id, BIGINT), PlanBuilder.aggregation("count", ImmutableList.of()), ImmutableList.of())
                .source(p.filter(
                        new IsNull(b.orElse(a).toSymbolReference()),
                        p.tableScan(table, symbols.build(), assignments.buildOrThrow()))));
    }

    private static TableHandle withColumns(TableHandle table, List<ColumnHandle> columns)
    {
        MockConnectorTableHandle handle = (MockConnectorTableHandle) table.connectorHandle();
        return new TableHandle(
                table.catalogHandle(),
                new MockConnectorTableHandle(handle.getTableName(), handle.getConstraint(), Optional.of(columns)),
                table.transaction());
    }

    private static Optional<ProjectionApplicationResult<ConnectorTableHandle>> applyProjection(
            ConnectorSession session,
            ConnectorTableHandle tableHandle,
            List<ConnectorExpression> projections,
            Map<String, ColumnHandle> assignments)
    {
        MockConnectorTableHandle handle = (MockConnectorTableHandle) tableHandle;
        List<Variable> variables = projections.stream()
                .map(Variable.class::cast)
                .collect(toImmutableList());
        List<ColumnHandle> columns = variables.stream()
                .map(variable -> assignments.get(variable.getName()))
                .collect(toImmutableList());
        if (handle.getColumns().isPresent() && columns.equals(handle.getColumns().get())) {
            return Optional.empty();
        }
        return Optional.of(new ProjectionApplicationResult<>(
                new MockConnectorTableHandle(handle.getTableName(), handle.getConstraint(), Optional.of(columns)),
                projections,
                variables.stream()
                        .map(variable -> new Assignment(variable.getName(), assignments.get(variable.getName()), BIGINT))
                        .collect(toImmutableList()),
                false));
    }
}
