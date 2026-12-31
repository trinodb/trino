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
package io.trino.sql.planner.planprinter;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.trino.Session;
import io.trino.cost.StatsAndCosts;
import io.trino.execution.TableInfo;
import io.trino.metadata.QualifiedObjectName;
import io.trino.plugin.base.metrics.DurationTiming;
import io.trino.plugin.base.metrics.LongCount;
import io.trino.plugin.base.metrics.TDigestHistogram;
import io.trino.plugin.tpch.TpchColumnHandle;
import io.trino.plugin.tpch.TpchPlugin;
import io.trino.spi.metrics.Metrics;
import io.trino.spi.predicate.TupleDomain;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.iterative.rule.test.PlanBuilder;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.testing.QueryRunner.MaterializedResultWithPlan;
import io.trino.testing.StandaloneQueryRunner;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import static io.airlift.units.DataSize.succinctBytes;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.SystemSessionProperties.ENABLE_DYNAMIC_FILTERING;
import static io.trino.SystemSessionProperties.JOIN_DISTRIBUTION_TYPE;
import static io.trino.SystemSessionProperties.JOIN_PARTITIONED_BUILD_MIN_ROW_COUNT;
import static io.trino.SystemSessionProperties.TASK_CONCURRENCY;
import static io.trino.execution.TestingV2Tasks.spans;
import static io.trino.operator.OperatorContext.CPU_TIME_DISTRIBUTION_METRIC;
import static io.trino.operator.OperatorContext.SCHEDULED_TIME_DISTRIBUTION_METRIC;
import static io.trino.plugin.tpch.TpchMetadata.TINY_SCHEMA_NAME;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN;
import static io.trino.sql.ir.TestingIr.comparison;
import static io.trino.testing.assertions.Assert.assertEventually;
import static io.trino.tracing.TrinoAttributes.EXECUTION_ENGINE;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static org.assertj.core.api.Assertions.assertThat;

final class TestPlanPrinter
{
    private static final TableInfo TABLE_INFO = new TableInfo(
            Optional.of("tpch"),
            new QualifiedObjectName("tpch", TINY_SCHEMA_NAME, "part"),
            TupleDomain.all());

    @Test
    void testCollapsedScanFilterProjectStats()
    {
        try (StandaloneQueryRunner runner = new StandaloneQueryRunner(TEST_SESSION)) {
            runner.installPlugin(new TpchPlugin());
            runner.createCatalog("tpch", "tpch", ImmutableMap.of("tpch.splits-per-node", "1"));
            runner.inTransaction(session -> {
                PlanBuilder pb = new PlanBuilder(new PlanNodeIdAllocator(), runner.getPlannerContext(), session);
                Symbol partkey = pb.symbol("partkey", BIGINT);
                TableScanNode scan = pb.tableScan(
                        runner.getPlannerContext().getMetadata().getTableHandle(session, new QualifiedObjectName("tpch", TINY_SCHEMA_NAME, "part")).orElseThrow(),
                        ImmutableList.of(partkey),
                        ImmutableMap.of(partkey, new TpchColumnHandle("partkey", BIGINT)));
                FilterNode filter = pb.filter(comparison(GREATER_THAN, new Reference(BIGINT, "partkey"), new Constant(BIGINT, 0L)), scan);
                ProjectNode project = pb.project(Assignments.of(pb.symbol("out", BIGINT), new Reference(BIGINT, "partkey")), filter);
                List<PlanNodeId> allNodes = ImmutableList.of(scan.getId(), filter.getId(), project.getId());

                Metrics dist2k = new Metrics(ImmutableMap.of("Input rows distribution", TDigestHistogram.fromValue(1000, 2)));
                Metrics rows2k = new Metrics(ImmutableMap.of("rows", new LongCount(2000)));
                PlanNodeStats scanStats = stats(scan.getId(), "TableScanBatchSource", 10, 2000, 2000, 16_384, dist2k.mergeWith(timeDistributions(0.10, 0.20)), rows2k);
                PlanNodeStats filterStats = stats(filter.getId(), "FilterOperator", 5, 2000, 1500, 0, dist2k.mergeWith(timeDistributions(0.25, 0.30)).mergeWith(new Metrics(ImmutableMap.of("Filter CPU time", new DurationTiming(new Duration(14, MILLISECONDS))))), Metrics.EMPTY);
                PlanNodeStats projectStats = stats(project.getId(), "ProjectOperator", 3, 1500, 1500, 0, new Metrics(ImmutableMap.of("Input rows distribution", TDigestHistogram.fromValue(750, 2), "Project CPU time", new DurationTiming(new Duration(2, MILLISECONDS)))).mergeWith(timeDistributions(0.0, 0.40)), Metrics.EMPTY);

                // Stock single-entry fast path returns the existing object untouched and renders unchanged
                PlanNodeStats stockStats = stats(project.getId(), "ScanFilterAndProjectOperator", 18, 2000, 1500, 16_384, dist2k.mergeWith(timeDistributions(0.18, 0.24)), rows2k);
                assertThat(PlanPrinter.combineStats(allNodes, ImmutableMap.of(project.getId(), stockStats), project.getId())).isSameAs(stockStats);
                assertThat(render(runner, session, project, ImmutableMap.of(project.getId(), stockStats)))
                        .contains("CPU: 18.00ms", "Output: 1500 rows", "'rows' = LongCount{total=2000}", "'Input rows distribution' = {count=2,", "'CPU time distribution (s)' = {count=2,", "'Scheduled time distribution (s)' = {count=2,", "Input: 2000 rows", "Filtered: 25.00%", "Physical input: 16kB", "Splits: 2");
                // Elided identity project over scan keeps the scan stats object untouched
                assertThat(PlanPrinter.combineStats(ImmutableList.of(scan.getId(), project.getId()), ImmutableMap.of(scan.getId(), scanStats), project.getId())).isSameAs(scanStats);

                String text = render(runner, session, project, ImmutableMap.of(scan.getId(), scanStats, filter.getId(), filterStats, project.getId(), projectStats));
                assertThat(text)
                        .contains("CPU: 18.00ms", "Output: 1500 rows", "'rows' = LongCount{total=2000}", "'Filter CPU time' = {duration=14.00ms}", "'Project CPU time' = {duration=2.00ms}", "'Input rows distribution' = {count=2,", "min=1000.00, max=1000.00}", "Input: 2000 rows", "Filtered: 25.00%", "Physical input: 16kB", "Splits: 2")
                        .doesNotContain("CPU time distribution (s)", "Scheduled time distribution (s)");

                // A time distribution with a single non-zero contributor is preserved, while one with two is dropped
                PlanNodeStats zeroCpuScan = stats(scan.getId(), "TableScanBatchSource", 0, 2000, 2000, 16_384, dist2k.mergeWith(timeDistributions(0.0, 0.20)), rows2k);
                String singleCpuText = render(runner, session, filter, ImmutableMap.of(scan.getId(), zeroCpuScan, filter.getId(), filterStats));
                assertThat(singleCpuText)
                        .contains("'CPU time distribution (s)' = {count=2,", "min=0.25, max=0.25}")
                        .doesNotContain("Scheduled time distribution (s)");
                PlanNodeStats zeroTimeProject = stats(project.getId(), "ProjectOperator", 0, 2000, 2000, 0, dist2k.mergeWith(timeDistributions(0.0, 0.0)), Metrics.EMPTY);
                String scanOnlyTimeText = render(runner, session, project, ImmutableMap.of(scan.getId(), scanStats, project.getId(), zeroTimeProject));
                assertThat(scanOnlyTimeText)
                        .contains("'CPU time distribution (s)' = {count=2,", "min=0.10, max=0.10}", "'Scheduled time distribution (s)' = {count=2,", "min=0.20, max=0.20}");
                return null;
            });
        }
    }

    @Test
    void testExplainAnalyzeVerboseScanFilterProject()
    {
        String sql = "EXPLAIN ANALYZE VERBOSE SELECT nationkey + 1 FROM nation WHERE nationkey < 10";
        for (boolean v2 : new boolean[] {false, true}) {
            try (StandaloneQueryRunner runner = new StandaloneQueryRunner(TEST_SESSION, builder -> builder.addProperty("experimental.v2-execution-enabled", Boolean.toString(v2)))) {
                runner.installPlugin(new TpchPlugin());
                runner.createCatalog(TEST_SESSION.getCatalog().orElseThrow(), "tpch", ImmutableMap.of("tpch.splits-per-node", "1"));
                MaterializedResultWithPlan query = runner.executeWithPlan(runner.getDefaultSession(), sql);
                assertThat((String) query.result().getOnlyValue()).contains(
                        "ScanFilterProject[",
                        "Output: 10 rows",
                        "Input: 25 rows",
                        "Filtered: 60.00%",
                        "'Input rows distribution' = {count=1,",
                        "min=25.00, max=25.00}");
                assertEngine(runner, query, v2, 2);
            }
        }
    }

    @Test
    void testExplainAnalyzeJoinLabels()
    {
        Session session = Session.builder(TEST_SESSION)
                .setSystemProperty(ENABLE_DYNAMIC_FILTERING, "false")
                .setSystemProperty(JOIN_PARTITIONED_BUILD_MIN_ROW_COUNT, "0")
                .build();
        String sql = "EXPLAIN ANALYZE SELECT count(*) FROM orders o JOIN customer c ON o.custkey = c.custkey";
        for (boolean v2 : new boolean[] {false, true}) {
            try (StandaloneQueryRunner runner = new StandaloneQueryRunner(session, builder -> builder.addProperty("experimental.v2-execution-enabled", Boolean.toString(v2)))) {
                runner.installPlugin(new TpchPlugin());
                runner.createCatalog(session.getCatalog().orElseThrow(), "tpch", ImmutableMap.of("tpch.splits-per-node", "1"));
                // V2 stages a build that the task partitions locally, and builds one from a single driver directly
                for (String distribution : List.of("PARTITIONED", "BROADCAST")) {
                    Session distributed = Session.builder(session)
                            .setSystemProperty(JOIN_DISTRIBUTION_TYPE, distribution)
                            .setSystemProperty(TASK_CONCURRENCY, distribution.equals("PARTITIONED") ? "4" : "1")
                            .build();
                    MaterializedResultWithPlan query = runner.executeWithPlan(distributed, sql);
                    assertThat((String) query.result().getOnlyValue())
                            .containsOnlyOnce("Left (probe) Input avg.:")
                            .containsOnlyOnce("Right (build) Input avg.:");
                    // A broadcast join runs in the probe scan's task
                    assertEngine(runner, query, v2, distribution.equals("PARTITIONED") ? 5 : 4);
                }
            }
        }
    }

    private static void assertEngine(StandaloneQueryRunner runner, MaterializedResultWithPlan query, boolean v2, int taskCount)
    {
        String engine = v2 ? "v2" : "stock";
        assertEventually(() -> assertThat(spans(runner, query, "task"))
                .hasSize(taskCount)
                .allSatisfy(task -> assertThat(task.getAttributes().get(EXECUTION_ENGINE)).isEqualTo(engine)));
    }

    private static String render(StandaloneQueryRunner runner, Session session, PlanNode root, Map<PlanNodeId, PlanNodeStats> stats)
    {
        ValuePrinter valuePrinter = new ValuePrinter(runner.getPlannerContext().getMetadata(), runner.getPlannerContext().getFunctionManager(), session);
        return new PlanPrinter(root, _ -> TABLE_INFO, ImmutableMap.of(), valuePrinter, StatsAndCosts.empty(), Optional.of(stats), ImmutableMap.of(), ImmutableMap.of(), new NoOpAnonymizer())
                .toText(true, 0);
    }

    private static Metrics timeDistributions(double cpuSeconds, double scheduledSeconds)
    {
        return new Metrics(ImmutableMap.of(
                CPU_TIME_DISTRIBUTION_METRIC, TDigestHistogram.fromValue(cpuSeconds, 2),
                SCHEDULED_TIME_DISTRIBUTION_METRIC, TDigestHistogram.fromValue(scheduledSeconds, 2)));
    }

    private static PlanNodeStats stats(PlanNodeId id, String operator, long cpuMillis, long inputRows, long outputRows, long physicalBytes, Metrics metrics, Metrics connectorMetrics)
    {
        Duration cpu = new Duration(cpuMillis, MILLISECONDS);
        Duration zero = new Duration(0, MILLISECONDS);
        return new PlanNodeStats(
                id,
                cpu,
                cpu,
                zero,
                inputRows,
                DataSize.ofBytes(inputRows * 8),
                succinctBytes(physicalBytes),
                zero,
                outputRows,
                DataSize.ofBytes(outputRows * 8),
                DataSize.ofBytes(0),
                ImmutableMap.of(operator, new BasicOperatorStats(2, inputRows, (double) inputRows * inputRows / 2, metrics, connectorMetrics)),
                Metrics.EMPTY);
    }
}
