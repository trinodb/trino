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
package io.trino.tests.v2;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.inject.Scopes;
import io.trino.Session;
import io.trino.execution.FailureInjector;
import io.trino.execution.QueryInfo;
import io.trino.execution.StageInfo;
import io.trino.execution.TestingFailureInjectionConfig;
import io.trino.execution.TestingFailureInjector;
import io.trino.operator.OperatorStats;
import io.trino.operator.OutputSpoolingOperatorFactory.OutputSpoolingInfo;
import io.trino.plugin.blackhole.BlackHolePlugin;
import io.trino.plugin.exchange.filesystem.FileSystemExchangePlugin;
import io.trino.plugin.memory.MemoryPlugin;
import io.trino.plugin.tpch.TpchPlugin;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.MaterializedRow;
import io.trino.testing.QueryRunner.MaterializedResultWithPlan;
import io.trino.tests.v2.EngineParity.Comparison;
import io.trino.tests.v2.EngineParity.Outcome;
import io.trino.tests.v2.ExecutionRoute.OperatorStep;
import io.trino.tests.v2.ExecutionRoute.TaskRoute;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static com.google.common.collect.Iterables.getOnlyElement;
import static com.google.inject.multibindings.OptionalBinder.newOptionalBinder;
import static io.airlift.configuration.ConfigBinder.configBinder;
import static io.trino.SystemSessionProperties.CLOSE_IDLE_WRITERS_TRIGGER_DURATION;
import static io.trino.SystemSessionProperties.FAULT_TOLERANT_EXECUTION_TASK_MEMORY;
import static io.trino.SystemSessionProperties.RETRY_POLICY;
import static io.trino.SystemSessionProperties.SCALE_WRITERS;
import static io.trino.SystemSessionProperties.TASK_CONCURRENCY;
import static io.trino.SystemSessionProperties.TASK_SCALE_WRITERS_ENABLED;
import static io.trino.execution.FailureInjector.InjectedFailureType.TASK_FAILURE;
import static io.trino.execution.FailureInjector.InjectedFailureType.TASK_GET_RESULTS_REQUEST_TIMEOUT;
import static io.trino.execution.TaskState.FAILED;
import static io.trino.execution.TaskState.FINISHED;
import static io.trino.execution.v2.V2SessionProperties.V2_EXECUTION_ENABLED;
import static io.trino.plugin.tpch.TpchMetadata.TINY_SCHEMA_NAME;
import static io.trino.server.protocol.spooling.SpoolingSessionProperties.INLINING_ENABLED;
import static io.trino.spi.ErrorType.INTERNAL_ERROR;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_HASH_DISTRIBUTION;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static io.trino.sql.planner.plan.AggregationNode.Step.PARTIAL;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.tests.v2.EngineParity.assertExactRoute;
import static io.trino.tests.v2.ExecutionEvidence.declined;
import static io.trino.tests.v2.OperatorFamily.AGGREGATION;
import static io.trino.tests.v2.OperatorFamily.EXCHANGE;
import static io.trino.tests.v2.OperatorFamily.SCAN_AND_PROJECTION;
import static io.trino.tests.v2.QualificationCase.statement;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;

/**
 * Cluster configurations other than the default runner's. Where V2 does not support one, a request
 * for V2 must fall back before any task starts. Either way the answer must match stock.
 */
public class TestEngineParityControls
{
    // V2 is on for each cluster; statements outside a parity arm stay on stock
    private static final Session SESSION = testSessionBuilder()
            .setCatalog("tpch")
            .setSchema(TINY_SCHEMA_NAME)
            .setSystemProperty(V2_EXECUTION_ENABLED, "false")
            .build();

    private static final String GROUPED_COUNTS = "SELECT orderstatus, count(*) FROM orders GROUP BY orderstatus";

    /**
     * Spooled output needs a client that reads spooled segments, so these cases also witness the
     * spooling operator for {@link TestEngineParity}. The runner disables inlining, so each case
     * spools its rows unless it enables inlining itself.
     */
    static final List<QualificationCase> SPOOLED_CASES = ImmutableList.of(
            statement("spooled_values", EXCHANGE, "VALUES (1), (2), (3)")
                    .operators("OutputSpoolingOperator")
                    .runsOnV2("ValuesSource", "OutputSpoolingOperator", "TaskOutputSink")
                    .build(),
            // The scan gathers its partial count to the root, which spools the final count
            statement("spooled_global_count", AGGREGATION, "SELECT count(*) FROM orders")
                    .operators("OutputSpoolingOperator")
                    .runsOnV2("TableScanBatchSource", "GlobalAggregationOperator", "OutputSpoolingOperator", "TaskOutputSink")
                    .build(),
            statement("spooled_grouped", AGGREGATION, GROUPED_COUNTS)
                    .session(TASK_CONCURRENCY, "4")
                    .operators("OutputSpoolingOperator")
                    .runsOnV2("TableScanBatchSource", "HashAggregationOperator", "PartitionedOutputSink", "OutputSpoolingOperator")
                    .build(),
            statement("inlined_grouped", AGGREGATION, GROUPED_COUNTS)
                    .session(TASK_CONCURRENCY, "4")
                    .session(INLINING_ENABLED, "true")
                    .operators("OutputSpoolingOperator")
                    .runsOnV2("OutputSpoolingOperator")
                    .build());

    @Test
    public void testTimeSharingExecutor()
            throws Exception
    {
        try (DistributedQueryRunner queryRunner = DistributedQueryRunner.builder(SESSION)
                .setWorkerCount(1)
                .addExtraProperty("experimental.v2-execution-enabled", "true")
                .addExtraProperty("experimental.thread-per-driver-scheduler-enabled", "false")
                .build()) {
            queryRunner.installPlugin(new TpchPlugin());
            queryRunner.createCatalog("tpch", "tpch");
            EngineParity parity = new EngineParity(queryRunner, SESSION, Optional.empty());

            parity.assertParity(statement("time_sharing_values", SCAN_AND_PROJECTION, "VALUES (1), (2), (3)")
                    .operators("ValuesOperator")
                    .expect(declined("V2 requires the thread-per-driver executor"))
                    .build());
            parity.assertParity(statement("time_sharing_scan", SCAN_AND_PROJECTION, "SELECT * FROM nation")
                    .operators("TableScanOperator")
                    .expect(declined("V2 requires the thread-per-driver executor"))
                    .build());
        }
    }

    @Test
    public void testQueryRetryAfterOutput()
            throws Exception
    {
        try (DistributedQueryRunner queryRunner = DistributedQueryRunner.builder(SESSION)
                .setWorkerCount(1)
                .addExtraProperty("experimental.v2-execution-enabled", "true")
                // Cleanup checks read the final state of the first attempt's tasks, which the default purges after 10 seconds
                .addExtraProperty("task.info.max-age", "1m")
                // The hung request is injected at the results endpoint, which a consumer on the writer's node would bypass
                .addExtraProperty("exchange.local-bypass-enabled", "false")
                // A results request that never answers fails the attempt within seconds, and the retry starts at once
                .addExtraProperty("exchange.http-client.idle-timeout", "5s")
                .addExtraProperty("exchange.max-error-duration", "5s")
                .addExtraProperty("failure-injection.request-timeout", "10s")
                .addExtraProperty("retry-initial-delay", "0s")
                .setAdditionalModule(binder -> {
                    configBinder(binder).bindConfig(TestingFailureInjectionConfig.class);
                    newOptionalBinder(binder, FailureInjector.class).setBinding().to(TestingFailureInjector.class).in(Scopes.SINGLETON);
                })
                .build()) {
            queryRunner.installPlugin(new TpchPlugin());
            queryRunner.createCatalog("tpch", "tpch");
            queryRunner.installPlugin(new BlackHolePlugin());
            queryRunner.createCatalog("blackhole", "blackhole");
            queryRunner.execute("CREATE TABLE blackhole.default.sink (orderkey bigint)");

            // The first writer of the first attempt never answers the coordinator's finish. The finish task's exchange holds
            // the finished writers' output until every writer of the attempt succeeds, so the hung writer retries the query
            // instead of failing it, and no row of the failed attempt is counted.
            String token = "query_retry_after_output";
            queryRunner.injectTaskFailure(token, 1, 0, 0, TASK_GET_RESULTS_REQUEST_TIMEOUT, Optional.empty());
            Session session = Session.builder(SESSION)
                    .setTraceToken(Optional.of(token))
                    .setSystemProperty(V2_EXECUTION_ENABLED, "true")
                    .setSystemProperty(RETRY_POLICY, "QUERY")
                    .setSystemProperty(SCALE_WRITERS, "false")
                    .setSystemProperty(TASK_SCALE_WRITERS_ENABLED, "false")
                    .setSystemProperty(CLOSE_IDLE_WRITERS_TRIGGER_DURATION, "0s")
                    .build();
            MaterializedResultWithPlan insert = queryRunner.executeWithPlan(session, "INSERT INTO blackhole.default.sink SELECT orderkey FROM orders");
            assertThat(insert.result().getUpdateCount()).hasValue(15000);

            ExecutionRoute route = new EngineParity(queryRunner, SESSION, Optional.empty()).settle(insert.queryId());
            assertThat(route.tasks()).allSatisfy(task -> {
                assertThat(task.engine()).contains("v2");
                assertThat(task.fallback()).isEmpty();
            });
            // A writer finishes only once its consumer has taken all its output
            assertThat(route.stageTasks(1))
                    .anySatisfy(task -> assertThat(task.taskId().attemptId()).isEqualTo(1))
                    .filteredOn(task -> task.taskId().attemptId() == 0 && task.taskId().partitionId() != 0)
                    .isNotEmpty()
                    .allSatisfy(task -> {
                        assertThat(task.pipelineTypes()).anySatisfy(pipeline -> assertThat(pipeline).contains("TableWriterOperator"));
                        assertThat(task.state()).isEqualTo(FINISHED);
                        assertThat(task.end().orElseThrow().rowsSent()).isPositive();
                    });
        }
    }

    @Test
    public void testTaskRetryAfterFailure(@TempDir Path exchangeDirectory)
            throws Exception
    {
        try (DistributedQueryRunner queryRunner = DistributedQueryRunner.builder(SESSION)
                .setWorkerCount(1)
                .addExtraProperty("experimental.v2-execution-enabled", "true")
                // Checks read the final state of the failed attempt, which the default purges after 10 seconds
                .addExtraProperty("task.info.max-age", "1m")
                .addExtraProperty("retry-initial-delay", "0s")
                .setAdditionalModule(binder -> {
                    configBinder(binder).bindConfig(TestingFailureInjectionConfig.class);
                    newOptionalBinder(binder, FailureInjector.class).setBinding().to(TestingFailureInjector.class).in(Scopes.SINGLETON);
                })
                .build()) {
            queryRunner.installPlugin(new TpchPlugin());
            queryRunner.createCatalog("tpch", "tpch");
            queryRunner.installPlugin(new MemoryPlugin());
            queryRunner.createCatalog("memory", "memory");
            queryRunner.installPlugin(new FileSystemExchangePlugin());
            queryRunner.loadExchangeManager("filesystem", ImmutableMap.of("exchange.base-directories", exchangeDirectory.toString()));
            queryRunner.execute("CREATE TABLE memory.default.sink (orderkey bigint)");

            // The first scan task's first attempt fails, and the writers read only the output of the attempts that succeed
            String token = "task_retry_after_failure";
            queryRunner.injectTaskFailure(token, 2, 0, 0, TASK_FAILURE, Optional.of(INTERNAL_ERROR));
            Session session = Session.builder(SESSION)
                    .setTraceToken(Optional.of(token))
                    .setSystemProperty(V2_EXECUTION_ENABLED, "true")
                    .setSystemProperty(RETRY_POLICY, "TASK")
                    .setSystemProperty(FAULT_TOLERANT_EXECUTION_TASK_MEMORY, "1GB")
                    .setSystemProperty(SCALE_WRITERS, "false")
                    .setSystemProperty(TASK_SCALE_WRITERS_ENABLED, "false")
                    .build();
            MaterializedResultWithPlan insert = queryRunner.executeWithPlan(session, "INSERT INTO memory.default.sink SELECT orderkey FROM orders");
            assertThat(insert.result().getUpdateCount()).hasValue(15000);

            ExecutionRoute route = new EngineParity(queryRunner, SESSION, Optional.empty()).settle(insert.queryId());
            assertThat(route.stageTasks(2))
                    .filteredOn(task -> task.taskId().partitionId() == 0)
                    .extracting(task -> task.taskId().attemptId(), TaskRoute::state)
                    .contains(tuple(0, FAILED), tuple(1, FINISHED));
            // Every other task, the retry and the coordinator's finish included, runs on V2
            assertThat(route.tasks())
                    .filteredOn(task -> task.state() != FAILED)
                    .anySatisfy(task -> assertThat(task.pipelineTypes()).anySatisfy(pipeline -> assertThat(pipeline).contains("TableFinishOperator")))
                    .allSatisfy(task -> {
                        assertThat(task.engine()).contains("v2");
                        assertThat(task.fallback()).isEmpty();
                    });
            // Running another query resets the spans the route reads, so the table is read last
            assertThat(queryRunner.execute("SELECT count(*) FROM memory.default.sink").getOnlyValue()).isEqualTo(15000L);
        }
    }

    @Test
    public void testSpooledOutput()
            throws Exception
    {
        try (DistributedQueryRunner queryRunner = DistributedQueryRunner.builder(SESSION)
                .setWorkerCount(1)
                .addExtraProperty("experimental.v2-execution-enabled", "true")
                .withProtocolSpooling("json")
                .build()) {
            queryRunner.installPlugin(new TpchPlugin());
            queryRunner.createCatalog("tpch", "tpch", ImmutableMap.of("tpch.splits-per-node", "4"));
            EngineParity parity = new EngineParity(queryRunner, SESSION, Optional.empty());

            Map<String, Comparison> comparisons = new HashMap<>();
            for (QualificationCase testCase : SPOOLED_CASES) {
                Comparison comparison = parity.assertParity(testCase);
                // Every task runs on V2, including the root tasks that encode the rows for the client
                assertExactRoute(testCase.name(), comparison.v2(), ImmutableMap.of());
                comparisons.put(testCase.name(), comparison);
            }

            // The client decodes the same rows from spooled segments, or from inline data where the case enables it
            for (String name : List.of("spooled_grouped", "inlined_grouped")) {
                boolean inlined = name.equals("inlined_grouped");
                Comparison comparison = comparisons.get(name);
                for (Outcome outcome : ImmutableList.of(comparison.stock(), comparison.v2())) {
                    QueryInfo query = queryRunner.getCoordinator().getQueryManager().getFullQueryInfo(outcome.queryId());
                    assertThat(query.getSession().getQueryDataEncoding()).contains("json");
                    assertThat(outcome.result().orElseThrow().getMaterializedRows().stream().map(MaterializedRow::getFields)).containsExactlyInAnyOrder(
                            List.of("F", 7304L),
                            List.of("O", 7333L),
                            List.of("P", 363L));
                    OutputSpoolingInfo spooling = (OutputSpoolingInfo) getOnlyElement(query.getQueryStats().getOperatorSummaries().stream()
                            .filter(operator -> operator.getOperatorType().equals("OutputSpoolingOperator"))
                            .map(OperatorStats::getInfo)
                            .toList());
                    assertThat(inlined ? spooling.inlinedSegments() : spooling.spooledSegments()).isPositive();
                    assertThat(inlined ? spooling.spooledSegments() : spooling.inlinedSegments()).isZero();
                    assertThat(inlined ? spooling.inlinedPositions() : spooling.spooledPositions()).isEqualTo(3);
                }
            }

            // Each node scans its splits, aggregates them partially and hashes the counts to the roots on V2
            Comparison comparison = comparisons.get("spooled_grouped");
            StageInfo scan = getOnlyElement(queryRunner.getCoordinator().getQueryManager().getFullQueryInfo(comparison.v2().queryId()).getStages().orElseThrow().getStages().stream()
                    .filter(stage -> searchFrom(stage.plan().getRoot()).whereIsInstanceOfAny(TableScanNode.class).matches())
                    .toList());
            assertThat(scan.plan().getOutputPartitioningScheme().getPartitioning().getHandle()).isEqualTo(FIXED_HASH_DISTRIBUTION);
            assertThat(((AggregationNode) searchFrom(scan.plan().getRoot()).whereIsInstanceOfAny(AggregationNode.class).findOnlyElement()).getStep()).isEqualTo(PARTIAL);
            List<TaskRoute> producers = comparison.v2().route().tasks().stream().filter(task -> task.stage() == scan.stageId().id()).toList();
            assertThat(producers)
                    .hasSize(queryRunner.getNodeCount())
                    .allSatisfy(task -> {
                        assertThat(task.engine()).contains("v2");
                        assertThat(task.fallback()).isEmpty();
                        assertThat(task.pipelines()).singleElement().satisfies(pipeline -> {
                            assertThat(pipeline.operators()).extracting(OperatorStep::operatorType).containsExactly("TableScanBatchSource", "HashAggregationOperator", "PartitionedOutputSink");
                            assertThat(pipeline.totalDrivers()).isEqualTo(4);
                            assertThat(pipeline.driverStartedEvents()).isEqualTo(4);
                        });
                    });

            // Every root task aggregates and spools the counts on V2
            List<TaskRoute> roots = comparison.v2().route().tasks().stream().filter(task -> task.stage() == 0).toList();
            assertThat(roots)
                    .hasSize(queryRunner.getNodeCount())
                    .allSatisfy(task -> {
                        assertThat(task.engine()).contains("v2");
                        assertThat(task.fallback()).isEmpty();
                        assertThat(task.pipelines().stream().flatMap(pipeline -> pipeline.operators().stream()).map(OperatorStep::operatorType)).contains("OutputSpoolingOperator");
                    });
            assertThat(comparison.v2().route().tasks()).hasSize(producers.size() + roots.size());
        }
    }
}
