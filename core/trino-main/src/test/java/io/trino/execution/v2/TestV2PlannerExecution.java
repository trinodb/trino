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
package io.trino.execution.v2;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.trino.Session;
import io.trino.connector.MockConnectorFactory;
import io.trino.connector.MockConnectorPlugin;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.FixedSplitSource;
import io.trino.sql.planner.optimizations.PlanNodeSearcher;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.testing.QueryRunner.MaterializedResultWithPlan;
import io.trino.testing.StandaloneQueryRunner;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.util.List;
import java.util.Optional;

import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.SystemSessionProperties.DISTINCT_AGGREGATIONS_STRATEGY;
import static io.trino.SystemSessionProperties.PREFER_PARTIAL_AGGREGATION;
import static io.trino.SystemSessionProperties.TASK_CONCURRENCY;
import static io.trino.connector.MockConnector.MockConnectorSplit.MOCK_CONNECTOR_SPLIT;
import static io.trino.execution.TestingV2Tasks.assertCompleted;
import static io.trino.execution.TestingV2Tasks.spans;
import static io.trino.execution.v2.V2SessionProperties.V2_EXECUTION_ENABLED;
import static io.trino.spi.type.VarcharType.createVarcharType;
import static io.trino.testing.assertions.Assert.assertEqualsIgnoreOrder;
import static io.trino.testing.assertions.Assert.assertEventually;
import static io.trino.tracing.TrinoAttributes.EXECUTION_ENGINE;
import static io.trino.tracing.TrinoAttributes.V2_OPERATORS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.SAME_THREAD;

// Shared StandaloneQueryRunner spans and memory-pool checks require one query at a time.
@TestInstance(PER_CLASS)
@Execution(SAME_THREAD)
final class TestV2PlannerExecution
{
    @Test
    void testGroupingSetExpansionWithoutPartialAggregation()
    {
        // V2 is on for the cluster, so the stock control opts out
        Session stock = Session.builder(TEST_SESSION).setSystemProperty(V2_EXECUTION_ENABLED, "false").setSystemProperty(TASK_CONCURRENCY, "4").build();
        try (var runner = new StandaloneQueryRunner(stock, builder -> builder.addProperty("experimental.v2-execution-enabled", "true"))) {
            runner.installPlugin(new MockConnectorPlugin(MockConnectorFactory.builder()
                    .withGetColumns(_ -> ImmutableList.of(new ColumnMetadata("orderstatus", createVarcharType(1)), new ColumnMetadata("orderpriority", createVarcharType(15))))
                    .withSplitSources(_ -> Optional.of(new FixedSplitSource(ImmutableList.of(MOCK_CONNECTOR_SPLIT, MOCK_CONNECTOR_SPLIT, MOCK_CONNECTOR_SPLIT, MOCK_CONNECTOR_SPLIT))))
                    .withData(_ -> ImmutableList.of(ImmutableList.of("F", "A"), ImmutableList.of("F", "B"), ImmutableList.of("O", "B")))
                    .build()));
            runner.createCatalog("mock", "mock", ImmutableMap.of());
            // Without a grand total and with partial aggregation disabled, both expansion and SINGLE aggregation run on V2.
            Session noPartial = Session.builder(stock)
                    .setSystemProperty(V2_EXECUTION_ENABLED, "true")
                    .setSystemProperty(PREFER_PARTIAL_AGGREGATION, "false")
                    .build();
            var stockExpansion = runner.executeWithPlan(
                    Session.builder(stock).setSystemProperty(PREFER_PARTIAL_AGGREGATION, "false").build(),
                    "SELECT orderstatus, orderpriority, count(*) FROM mock.default.orders GROUP BY GROUPING SETS ((orderstatus), (orderpriority))");
            assertCompleted(runner, stockExpansion.queryId());
            var expansion = runner.executeWithPlan(noPartial, "SELECT orderstatus, orderpriority, count(*) FROM mock.default.orders GROUP BY GROUPING SETS ((orderstatus), (orderpriority))");
            assertCompleted(runner, expansion.queryId());
            var single = getOnlyElement(aggregations(expansion));
            assertThat(single.getStep()).isEqualTo(AggregationNode.Step.SINGLE);
            assertEqualsIgnoreOrder(expansion.result().getMaterializedRows(), stockExpansion.result().getMaterializedRows());
            assertEventually(() -> {
                assertThat(spans(runner, expansion, "task")).hasSize(2).allSatisfy(task ->
                        assertThat(task.getAttributes().get(EXECUTION_ENGINE)).isEqualTo("v2"));
                assertThat(spans(runner, expansion, "pipeline")).anySatisfy(pipeline ->
                        assertPipeline(pipeline, 4, "0:TableScanBatchSource", "1:GroupIdOperator", "2:PartitionedOutputSink"));
                assertThat(spans(runner, expansion, "pipeline")).anySatisfy(pipeline ->
                        assertPipeline(pipeline, 4, "0:LocalExchangeSource", "1:HashAggregationOperator", "2:ProjectOperator", "3:TaskOutputSink"));
            });
        }
    }

    @Test
    void testAggregationCallShapes()
    {
        Session stock = Session.builder(TEST_SESSION)
                .setSystemProperty(V2_EXECUTION_ENABLED, "false")
                .setSystemProperty(DISTINCT_AGGREGATIONS_STRATEGY, "single_step")
                .build();
        Session v2 = Session.builder(stock).setSystemProperty(V2_EXECUTION_ENABLED, "true").build();
        try (var runner = new StandaloneQueryRunner(stock, builder -> builder.addProperty("experimental.v2-execution-enabled", "true"))) {
            for (String calls : List.of(
                    "count(DISTINCT x), count(DISTINCT y)",
                    "array_agg(x ORDER BY y)",
                    "sum(x) FILTER (WHERE y > 1)",
                    "reduce_agg(x, 0, (a, b) -> a + b, (a, b) -> a + b)")) {
                String sql = "SELECT k, %s FROM (VALUES (1, 10, 3), (2, 30, 4), (1, 10, 1), (2, NULL, 5), (1, 20, 2)) t(k, x, y) GROUP BY k".formatted(calls);
                MaterializedResultWithPlan expected = runner.executeWithPlan(stock, sql);
                assertCompleted(runner, expected.queryId());
                MaterializedResultWithPlan actual = runner.executeWithPlan(v2, sql);
                assertCompleted(runner, actual.queryId());
                assertThat(expected.result().getMaterializedRows()).hasSize(2);
                assertEqualsIgnoreOrder(actual.result().getMaterializedRows(), expected.result().getMaterializedRows());
                assertEventually(() -> {
                    assertThat(spans(runner, actual, "task")).as(calls).isNotEmpty().allSatisfy(task ->
                            assertThat(task.getAttributes().get(EXECUTION_ENGINE)).isEqualTo("v2"));
                    assertThat(spans(runner, actual, "pipeline")).as(calls).anySatisfy(pipeline ->
                            assertThat(pipeline.getAttributes().get(V2_OPERATORS)).anyMatch(operator -> operator.endsWith(":HashAggregationOperator")));
                });
            }
        }
    }

    private static List<AggregationNode> aggregations(MaterializedResultWithPlan query)
    {
        return PlanNodeSearcher.searchFrom(query.queryPlan().orElseThrow().getRoot())
                .where(AggregationNode.class::isInstance)
                .findAll().stream()
                .map(AggregationNode.class::cast)
                .toList();
    }

    private static void assertPipeline(SpanData pipeline, int drivers, String... operators)
    {
        assertThat(pipeline.getAttributes().get(V2_OPERATORS)).containsExactly(operators);
        assertThat(pipeline.getEvents().stream().filter(event -> event.getName().equals("v2-driver-started"))).hasSize(drivers);
    }
}
