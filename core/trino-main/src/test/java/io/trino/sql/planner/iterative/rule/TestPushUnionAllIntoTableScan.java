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

import com.google.common.collect.ImmutableListMultimap;
import io.trino.Session;
import io.trino.connector.MockConnectorColumnHandle;
import io.trino.metadata.AbstractMockMetadata;
import io.trino.metadata.TableHandle;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.expression.ConnectorExpression;
import io.trino.spi.expression.Variable;
import io.trino.sql.ir.Constant;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.iterative.rule.test.BaseRuleTest;
import io.trino.sql.planner.iterative.rule.test.PlanBuilder;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.UnionNode;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.planner.assertions.PlanMatchPattern.tableScan;
import static org.assertj.core.api.Assertions.assertThat;

public class TestPushUnionAllIntoTableScan
        extends BaseRuleTest
{
    private static final ColumnHandle NATION_KEY = new MockConnectorColumnHandle("nationkey", BIGINT);
    private static final List<String> OUTPUT_NAMES = List.of("union_col_0", "union_col_1");

    @Test
    public void testPushesThreeBranchesWithDifferentProjections()
    {
        TableHandle output = tester().getCurrentCatalogTableHandle("tiny", "nation");
        var metadata = new AbstractMockMetadata()
        {
            @Override
            public Optional<TableHandle> applyUnionAll(Session session, List<TableHandle> tables, List<List<ConnectorExpression>> projections, List<Map<String, ColumnHandle>> assignments, List<String> outputNames)
            {
                assertThat(tables).containsExactly(output, output, output);
                assertThat(projections).containsExactly(
                        List.of(new Variable("a", BIGINT), new io.trino.spi.expression.Constant(1L, BIGINT)),
                        List.of(new Variable("b", BIGINT), new io.trino.spi.expression.Constant(2L, BIGINT)),
                        List.of(new Variable("c", BIGINT), new io.trino.spi.expression.Constant(3L, BIGINT)));
                assertThat(assignments).containsExactly(Map.of("a", NATION_KEY), Map.of("b", NATION_KEY), Map.of("c", NATION_KEY));
                assertThat(outputNames).isEqualTo(OUTPUT_NAMES);
                return Optional.of(output);
            }

            @Override
            public Map<String, ColumnHandle> getColumnHandles(Session session, TableHandle table)
            {
                assertThat(table).isEqualTo(output);
                return Map.of("union_col_0", NATION_KEY, "union_col_1", new MockConnectorColumnHandle("label", BIGINT));
            }
        };
        tester().assertThat(new PushUnionAllIntoTableScan(metadata))
                .on(p -> union(p, output))
                .matches(tableScan("nation"));
    }

    @Test
    public void testConnectorWithoutSupportKeepsUnion()
    {
        TableHandle input = tester().getCurrentCatalogTableHandle("tiny", "nation");
        tester().assertThat(new PushUnionAllIntoTableScan(tester().getMetadata()))
                .on(p -> union(p, input))
                .doesNotFire();
    }

    private static UnionNode union(PlanBuilder p, TableHandle input)
    {
        var value = p.symbol("value", BIGINT);
        var label = p.symbol("label", BIGINT);
        var a = p.symbol("a", BIGINT);
        var b = p.symbol("b", BIGINT);
        var c = p.symbol("c", BIGINT);
        var one = p.symbol("one", BIGINT);
        var two = p.symbol("two", BIGINT);
        var three = p.symbol("three", BIGINT);
        return p.union(
                ImmutableListMultimap.<Symbol, Symbol>builder()
                        .putAll(value, a, b, c)
                        .putAll(label, one, two, three)
                        .build(),
                List.of(
                        p.project(Assignments.of(a, a.toSymbolReference(), one, new Constant(BIGINT, 1L)), p.tableScan(input, List.of(a), Map.of(a, NATION_KEY))),
                        p.project(Assignments.of(b, b.toSymbolReference(), two, new Constant(BIGINT, 2L)), p.tableScan(input, List.of(b), Map.of(b, NATION_KEY))),
                        p.project(Assignments.of(c, c.toSymbolReference(), three, new Constant(BIGINT, 3L)), p.tableScan(input, List.of(c), Map.of(c, NATION_KEY)))));
    }
}
