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
import io.opentelemetry.sdk.trace.data.SpanData;
import io.trino.Session;
import io.trino.connector.MockConnectorFactory;
import io.trino.connector.MockConnectorPlugin;
import io.trino.operator.PipelineStats;
import io.trino.plugin.tpch.TpchPlugin;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.testing.QueryRunner.MaterializedResultWithPlan;
import io.trino.testing.StandaloneQueryRunner;
import org.junit.jupiter.api.Test;

import java.util.List;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.SystemSessionProperties.RETRY_POLICY;
import static io.trino.execution.TaskState.CANCELED;
import static io.trino.execution.TaskState.FINISHED;
import static io.trino.execution.TestingV2Tasks.assertCompleted;
import static io.trino.execution.TestingV2Tasks.assertTerminated;
import static io.trino.execution.TestingV2Tasks.spans;
import static io.trino.execution.v2.V2SessionProperties.V2_EXECUTION_ENABLED;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.testing.assertions.Assert.assertEventually;
import static io.trino.tracing.TrinoAttributes.EXECUTION_ENGINE;
import static io.trino.tracing.TrinoAttributes.EXECUTION_FALLBACK;
import static io.trino.tracing.TrinoAttributes.PIPELINE_ID;
import static io.trino.tracing.TrinoAttributes.TASK_ID;
import static io.trino.tracing.TrinoAttributes.V2_OPERATORS;
import static java.util.stream.LongStream.range;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestV2TaskExecution
{
    private static final Session V2 = Session.builder(TEST_SESSION)
            .setSystemProperty(V2_EXECUTION_ENABLED, "true")
            .build();

    @Test
    void testDisabledCluster()
    {
        try (var runner = new StandaloneQueryRunner(TEST_SESSION)) {
            assertValues(runner, TEST_SESSION, "stock");
            assertThatThrownBy(() -> runner.execute("SET SESSION v2_execution_enabled = true"))
                    .hasMessageContaining("Session property 'v2_execution_enabled' does not exist");
        }
    }

    @Test
    void testSwitchEngines()
    {
        try (var runner = v2Runner()) {
            assertValues(runner, TEST_SESSION, "v2");
            assertValues(runner, V2, "v2");
            assertValues(runner, Session.builder(TEST_SESSION).setSystemProperty(V2_EXECUTION_ENABLED, "false").build(), "stock");
            assertValues(runner, Session.builder(V2).setSystemProperty(RETRY_POLICY, "QUERY").build(), "v2");
        }
    }

    @Test
    void testUnsupportedPlanFallsBackToStock()
    {
        try (var runner = v2Runner()) {
            runner.installPlugin(new TpchPlugin());
            runner.createCatalog("tpch", "tpch", ImmutableMap.of());
            MaterializedResultWithPlan query = runner.executeWithPlan(V2,
                    """
                    SELECT a.nationkey, b.nationkey
                    FROM tpch.tiny.nation a
                    LEFT JOIN tpch.tiny.nation b ON a.nationkey = b.nationkey AND a.name = b.name AND a.regionkey = b.regionkey AND a.comment = b.comment
                    WHERE a.nationkey < 2
                    """);
            assertThat(query.result().getMaterializedRows()).extracting(row -> row.getFields()).containsExactlyInAnyOrder(List.of(0L, 0L), List.of(1L, 1L));
            assertCompleted(runner, query.queryId());

            // V2 has no outer join on more than three keys, so only the task with the join runs on the stock engine
            assertEventually(() -> assertThat(spans(runner, query, "task"))
                    .hasSize(2)
                    .filteredOn(task -> !"v2".equals(task.getAttributes().get(EXECUTION_ENGINE)))
                    .singleElement()
                    .satisfies(task -> {
                        assertThat(task.getAttributes().get(EXECUTION_ENGINE)).isEqualTo("stock");
                        assertThat(task.getAttributes().get(EXECUTION_FALLBACK)).startsWith("Unsupported JoinNode at ");
                    }));
        }
    }

    @Test
    void testScanLimit()
    {
        try (var runner = v2Runner()) {
            // More than one 1 MiB page of BIGINT values from RecordPageSource.
            int rows = 200_000;
            runner.installPlugin(new MockConnectorPlugin(MockConnectorFactory.builder()
                    .withGetColumns(_ -> ImmutableList.of(new ColumnMetadata("value", BIGINT)))
                    .withData(_ -> range(0, rows).mapToObj(value -> ImmutableList.of(value)).collect(toImmutableList()))
                    .build()));
            runner.createCatalog("mock", "mock", ImmutableMap.of());
            String sql = "SELECT value FROM mock.default.test_table";
            MaterializedResultWithPlan unbounded = runner.executeWithPlan(V2, sql);
            assertThat(unbounded.result().getRowCount()).isEqualTo(rows);
            assertThat(scanPipeline(assertCompleted(runner, unbounded.queryId())).getProcessedInputPositions()).isEqualTo(rows);

            MaterializedResultWithPlan query = runner.executeWithPlan(V2, sql + " LIMIT 2");
            assertThat(query.result().getOnlyColumn()).containsExactly(0L, 1L);
            assertEventually(() -> assertThat(spans(runner, query, "pipeline"))
                    .anySatisfy(pipeline -> {
                        assertThat(pipeline.getAttributes().get(V2_OPERATORS)).containsExactly("0:TableScanBatchSource", "1:LimitOperator", "2:TaskOutputSink");
                        assertThat(pipeline.getEvents().stream().filter(event -> event.getName().equals("v2-driver-started"))).hasSize(1);
                    }));
            // Once the root task has both rows, the coordinator may cancel the scan task before it finishes
            List<TaskInfo> tasks = assertTerminated(runner, query.queryId());
            assertThat(tasks).extracting(task -> task.taskStatus().state()).isSubsetOf(FINISHED, CANCELED);
            PipelineStats pipeline = scanPipeline(tasks);
            assertThat(pipeline.getOperatorSummaries()).extracting(operator -> operator.getOperatorType())
                    .containsExactly("TableScanBatchSource", "LimitOperator", "TaskOutputSink");
            assertThat(pipeline.getProcessedInputPositions()).isGreaterThan(2).isLessThan(rows);
            assertThat(pipeline.getOutputPositions()).isEqualTo(2);
        }
    }

    private static StandaloneQueryRunner v2Runner()
    {
        return new StandaloneQueryRunner(TEST_SESSION, builder -> builder.addProperty("experimental.v2-execution-enabled", "true"));
    }

    private static PipelineStats scanPipeline(List<TaskInfo> tasks)
    {
        return getOnlyElement(tasks.stream()
                .flatMap(task -> task.stats().pipelines().stream())
                .filter(pipeline -> pipeline.getOperatorSummaries().getFirst().getOperatorType().equals("TableScanBatchSource"))
                .collect(toImmutableList()));
    }

    private static void assertValues(StandaloneQueryRunner runner, Session session, String engine)
    {
        MaterializedResultWithPlan query = runner.executeWithPlan(session, "VALUES (1), (2), (3)");
        assertThat(query.result().getOnlyColumn()).containsExactly(1, 2, 3);
        assertCompleted(runner, query.queryId());

        assertEventually(() -> {
            List<SpanData> tasks = spans(runner, query, "task");
            assertThat(tasks).hasSize(1);
            SpanData task = getOnlyElement(tasks);
            assertThat(task.getAttributes().get(EXECUTION_ENGINE)).isEqualTo(engine);
            assertThat(task.getAttributes().get(EXECUTION_FALLBACK)).isNull();
            List<SpanData> pipelines = spans(runner, query, "pipeline");
            assertThat(pipelines).hasSize(1);
            SpanData pipeline = getOnlyElement(pipelines);
            assertThat(pipeline.getParentSpanId()).isEqualTo(task.getSpanId());
            assertThat(pipeline.getAttributes().get(TASK_ID)).isEqualTo(task.getAttributes().get(TASK_ID));
            assertThat(pipeline.getAttributes().get(PIPELINE_ID)).isNotBlank();
            long entries = pipeline.getEvents().stream().filter(event -> event.getName().equals("v2-driver-started")).count();
            if (engine.equals("v2")) {
                assertThat(entries).isOne();
                assertThat(pipeline.getAttributes().get(V2_OPERATORS)).containsExactly("0:ValuesSource", "1:TaskOutputSink");
            }
            else {
                assertThat(entries).isZero();
                assertThat(pipeline.getAttributes().get(V2_OPERATORS)).isNull();
            }
        });
    }
}
