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
import com.google.common.collect.ImmutableSet;
import io.airlift.slice.Slice;
import io.trino.Session;
import io.trino.connector.MockConnectorColumnHandle;
import io.trino.connector.MockConnectorFactory;
import io.trino.connector.MockConnectorFactory.ApplyAggregation;
import io.trino.connector.MockConnectorTableHandle;
import io.trino.metadata.InternalFunctionBundle;
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.TableHandle;
import io.trino.operator.aggregation.state.NullableLongState;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.connector.AggregationApplicationResult;
import io.trino.spi.connector.Assignment;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.expression.Variable;
import io.trino.spi.function.AggregationFunction;
import io.trino.spi.function.AggregationState;
import io.trino.spi.function.CombineFunction;
import io.trino.spi.function.FunctionId;
import io.trino.spi.function.InputFunction;
import io.trino.spi.function.OutputFunction;
import io.trino.spi.function.SqlType;
import io.trino.spi.type.StandardTypes;
import io.trino.spi.type.Type;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.iterative.rule.test.BaseRuleTest;
import io.trino.sql.planner.iterative.rule.test.PlanBuilder;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.AggregationNode.Aggregation;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.testing.PlanTester;
import io.trino.testing.TestingSession;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Execution;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.spi.connector.ConnectorCapabilities.COLLATED_COLUMNS;
import static io.trino.spi.connector.ConnectorCapabilities.COLLATED_OPERATIONS;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.planner.assertions.PlanMatchPattern.project;
import static io.trino.sql.planner.assertions.PlanMatchPattern.tableScan;
import static io.trino.sql.planner.iterative.rule.test.PlanBuilder.aggregation;
import static io.trino.testing.TestingHandles.TEST_CATALOG_NAME;
import static io.trino.type.collation.CollationRegistry.collationRegistry;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.parallel.ExecutionMode.SAME_THREAD;

/// A connector groups, deduplicates, and orders strings by its own rules, so an aggregation that
/// compares collated strings stays in Trino, while one that does not compare them is offered.
@Execution(SAME_THREAD) // applyAggregation is shared mutable state
public class TestPushAggregationIntoTableScan
        extends BaseRuleTest
{
    private static final Type COLLATED = VARCHAR.withCollation(collationRegistry().getCollation("unicode_ci"));
    private static final MockConnectorColumnHandle NAME = new MockConnectorColumnHandle("name", COLLATED);

    private static final String COLLATED_CATALOG = "mock_collated";

    private final AtomicInteger applyCalls = new AtomicInteger();
    private ApplyAggregation applyAggregation;
    private TableHandle tableHandle;
    private TableHandle collatedTableHandle;

    @Override
    protected Optional<PlanTester> createPlanTester()
    {
        Session session = TestingSession.testSessionBuilder()
                .setCatalog(TEST_CATALOG_NAME)
                .setSchema("tiny")
                .build();
        PlanTester planTester = PlanTester.create(session);
        planTester.createCatalog(
                TEST_CATALOG_NAME,
                MockConnectorFactory.builder()
                        .withApplyAggregation((connectorSession, handle, aggregates, assignments, groupingSets) -> {
                            applyCalls.incrementAndGet();
                            return applyAggregation.apply(connectorSession, handle, aggregates, assignments, groupingSets);
                        })
                        .build(),
                Map.of());
        planTester.createCatalog(
                COLLATED_CATALOG,
                MockConnectorFactory.builder()
                        .withName("mock_collated")
                        .withApplyAggregation((connectorSession, handle, aggregates, assignments, groupingSets) -> {
                            applyCalls.incrementAndGet();
                            return applyAggregation.apply(connectorSession, handle, aggregates, assignments, groupingSets);
                        })
                        .withCapabilities(() -> ImmutableSet.of(COLLATED_COLUMNS, COLLATED_OPERATIONS))
                        .build(),
                Map.of());
        planTester.addFunctions(InternalFunctionBundle.extractFunctions(PluginCount.class));
        return Optional.of(planTester);
    }

    @BeforeAll
    public void init()
    {
        tableHandle = tester().getCurrentCatalogTableHandle("mock_schema", "mock_nation");
        collatedTableHandle = tester().getPlanTester().getTableHandle(COLLATED_CATALOG, "mock_schema", "mock_nation");
        applyAggregation = (_, _, aggregates, _, _) -> Optional.of(new AggregationApplicationResult<>(
                new MockConnectorTableHandle(new SchemaTableName("mock_schema", "mock_nation_aggregated")),
                aggregates.stream().map(_ -> new Variable("result", BIGINT)).collect(toImmutableList()),
                List.of(new Assignment("result", new MockConnectorColumnHandle("result", BIGINT), BIGINT)),
                Map.of(),
                false));
    }

    @Test
    public void testComparingAggregationsAreNotOffered()
    {
        assertNotOffered(p -> {
            Symbol name = p.symbol("name", COLLATED);
            return p.aggregation(ab -> ab
                    .source(scan(p, name))
                    .addAggregation(p.symbol("c", BIGINT), aggregation("count", ImmutableList.of(name.toSymbolReference())), ImmutableList.of(COLLATED))
                    .singleGroupingSet(name));
        });
        assertNotOffered(p -> {
            Symbol name = p.symbol("name", COLLATED);
            return p.aggregation(ab -> ab
                    .source(scan(p, name))
                    .addAggregation(p.symbol("c", BIGINT), aggregation("count", true, ImmutableList.of(name.toSymbolReference())), ImmutableList.of(COLLATED))
                    .globalGrouping());
        });
        assertNotOffered(p -> {
            Symbol name = p.symbol("name", COLLATED);
            return p.aggregation(ab -> ab
                    .source(scan(p, name))
                    .addAggregation(p.symbol("m", COLLATED), aggregation("min", ImmutableList.of(name.toSymbolReference())), ImmutableList.of(COLLATED))
                    .globalGrouping());
        });
        // a plugin overload named count, which binds the more specific count(varchar), may compare
        // its argument
        assertNotOffered(p -> {
            Symbol name = p.symbol("name", COLLATED);
            return p.aggregation(ab -> ab
                    .source(scan(p, name))
                    .addAggregation(p.symbol("c", BIGINT), aggregation("count", ImmutableList.of(name.toSymbolReference())), ImmutableList.of(VARCHAR))
                    .globalGrouping());
        });
        // nor may one with the built-in's signature shape, such as a plugin's count over a type
        // variable of its own: only the built-in, by its id, only tests its argument for null
        assertNotOffered(p -> {
            Symbol name = p.symbol("name", COLLATED);
            Symbol c = p.symbol("c", BIGINT);
            AggregationNode builtin = p.aggregation(ab -> ab
                    .source(scan(p, name))
                    .addAggregation(c, aggregation("count", ImmutableList.of(name.toSymbolReference())), ImmutableList.of(COLLATED))
                    .globalGrouping());
            Aggregation count = builtin.getAggregations().get(c);
            ResolvedFunction function = count.getResolvedFunction();
            ResolvedFunction pluginCount = new ResolvedFunction(
                    function.signature(),
                    function.catalogHandle(),
                    new FunctionId("plugin_count"),
                    function.functionKind(),
                    function.deterministic(),
                    function.neverFails(),
                    function.functionNullability(),
                    function.typeDependencies(),
                    function.functionDependencies());
            return p.aggregation(ab -> ab
                    .source(scan(p, name))
                    .addAggregation(c, new Aggregation(pluginCount, count.getArguments(), count.isDistinct(), count.getFilter(), count.getOrderingScheme(), count.getMask()))
                    .globalGrouping());
        });
    }

    @Test
    public void testComparingAggregationsAreOfferedToCollatingConnectors()
    {
        // a connector that applies collations receives grouping and comparing aggregations
        assertOffered(p -> {
            Symbol name = p.symbol("name", COLLATED);
            return p.aggregation(ab -> ab
                    .source(scan(p, name, collatedTableHandle))
                    .addAggregation(p.symbol("c", BIGINT), aggregation("count", ImmutableList.of(name.toSymbolReference())), ImmutableList.of(COLLATED))
                    .singleGroupingSet(name));
        });
        assertOffered(p -> {
            Symbol name = p.symbol("name", COLLATED);
            return p.aggregation(ab -> ab
                    .source(scan(p, name, collatedTableHandle))
                    .addAggregation(p.symbol("m", COLLATED), aggregation("min", ImmutableList.of(name.toSymbolReference())), ImmutableList.of(COLLATED))
                    .globalGrouping());
        });
    }

    @Test
    public void testBuiltinCountIsOffered()
    {
        // the built-in count only tests its argument for null
        applyCalls.set(0);
        tester().assertThat(new PushAggregationIntoTableScan(tester().getPlannerContext()))
                .on(p -> {
                    Symbol name = p.symbol("name", COLLATED);
                    return p.aggregation(ab -> ab
                            .source(scan(p, name))
                            .addAggregation(p.symbol("c", BIGINT), aggregation("count", ImmutableList.of(name.toSymbolReference())), ImmutableList.of(COLLATED))
                            .globalGrouping());
                })
                .matches(project(tableScan("mock_nation_aggregated")));
        assertThat(applyCalls).hasValue(1);
    }

    private void assertNotOffered(Function<PlanBuilder, PlanNode> plan)
    {
        applyCalls.set(0);
        tester().assertThat(new PushAggregationIntoTableScan(tester().getPlannerContext()))
                .on(plan)
                .doesNotFire();
        assertThat(applyCalls).hasValue(0);
    }

    // offered to the catalog that applies collations, which the rule's transaction reaches as the
    // session's catalog; the connector declines, so only the offer is checked
    private void assertOffered(Function<PlanBuilder, PlanNode> plan)
    {
        applyCalls.set(0);
        ApplyAggregation accepting = applyAggregation;
        applyAggregation = (_, _, _, _, _) -> Optional.empty();
        try {
            tester().assertThat(new PushAggregationIntoTableScan(tester().getPlannerContext()))
                    .withSession(TestingSession.testSessionBuilder()
                            .setCatalog(COLLATED_CATALOG)
                            .setSchema("tiny")
                            .build())
                    .on(plan)
                    .doesNotFire();
        }
        finally {
            applyAggregation = accepting;
        }
        assertThat(applyCalls).hasValue(1);
    }

    private PlanNode scan(PlanBuilder p, Symbol name)
    {
        return scan(p, name, tableHandle);
    }

    private static PlanNode scan(PlanBuilder p, Symbol name, TableHandle table)
    {
        return p.tableScan(table, ImmutableList.of(name), ImmutableMap.of(name, NAME));
    }

    @AggregationFunction("count")
    public static final class PluginCount
    {
        private PluginCount() {}

        @InputFunction
        public static void input(@AggregationState NullableLongState state, @SqlType(StandardTypes.VARCHAR) Slice value)
        {
            state.setValue(state.getValue() + 1);
            state.setNull(false);
        }

        @CombineFunction
        public static void combine(@AggregationState NullableLongState state, @AggregationState NullableLongState other)
        {
            state.setValue(state.getValue() + other.getValue());
            state.setNull(state.isNull() && other.isNull());
        }

        @OutputFunction(StandardTypes.BIGINT)
        public static void output(@AggregationState NullableLongState state, BlockBuilder out)
        {
            NullableLongState.write(BIGINT, state, out);
        }
    }
}
