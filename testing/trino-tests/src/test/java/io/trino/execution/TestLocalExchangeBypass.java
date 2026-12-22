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
import io.trino.operator.DirectExchangeClientStatus;
import io.trino.operator.OperatorStats;
import io.trino.operator.PipelineStats;
import io.trino.plugin.memory.MemoryPlugin;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.MaterializedRow;
import io.trino.testing.QueryRunner.MaterializedResultWithPlan;
import io.trino.tests.tpch.TpchQueryRunner;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static com.google.common.collect.MoreCollectors.onlyElement;
import static com.google.inject.multibindings.OptionalBinder.newOptionalBinder;
import static io.airlift.testing.Closeables.closeAllSuppress;
import static io.trino.SystemSessionProperties.JOIN_DISTRIBUTION_TYPE;
import static io.trino.execution.FailureInjector.InjectedFailureType.TASK_MANAGEMENT_REQUEST_FAILURE;
import static io.trino.spi.StandardErrorCode.DIVISION_BY_ZERO;
import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

@TestInstance(PER_CLASS)
public class TestLocalExchangeBypass
{
    private Session baseSession;
    private DistributedQueryRunner singleNodeRunner;

    @BeforeAll
    public void setUp()
            throws Exception
    {
        baseSession = testSessionBuilder().setCatalog("tpch").setSchema("tiny").build();
        singleNodeRunner = createQueryRunner(ImmutableMap.of(
                "sink.max-buffer-size", "4kB",
                "query.min-schedule-split-batch-size", "1"));
    }

    @AfterAll
    public void tearDown()
    {
        if (singleNodeRunner != null) {
            singleNodeRunner.close();
            singleNodeRunner = null;
        }
    }

    @Test
    @Timeout(60)
    public void testSingleNodePartitionedAggregation()
    {
        MaterializedResultWithPlan aggregation = singleNodeRunner.executeWithPlan(baseSession, "SELECT orderstatus, count(*), cast(round(sum(totalprice)) AS bigint) FROM orders GROUP BY orderstatus ORDER BY orderstatus");
        assertThat(aggregation.result().getMaterializedRows())
                .containsExactly(
                        new MaterializedRow(1, List.of("F", 7304L, 1035681023L)),
                        new MaterializedRow(1, List.of("O", 7333L, 1028376331L)),
                        new MaterializedRow(1, List.of("P", 363L, 63339475L)));
        QueryInfo aggregationInfo = singleNodeRunner.getCoordinator().getFullQueryInfo(aggregation.queryId());
        assertOperatorExchangesBypassedHttp(aggregationInfo);
    }

    @Test
    @Timeout(60)
    public void testSingleNodePartitionedJoin()
    {
        Session partitionedJoin = Session.builder(baseSession).setSystemProperty(JOIN_DISTRIBUTION_TYPE, "PARTITIONED").build();
        MaterializedResultWithPlan joinResult = singleNodeRunner.executeWithPlan(partitionedJoin, "SELECT count(*) FROM orders o JOIN customer c ON o.custkey = c.custkey");
        assertThat(joinResult.result().getOnlyValue()).isEqualTo(15000L);
        assertOperatorExchangesBypassedHttp(singleNodeRunner.getCoordinator().getFullQueryInfo(joinResult.queryId()));
    }

    @Test
    @Timeout(60)
    public void testSingleNodeBroadcastJoin()
    {
        Session broadcastJoin = Session.builder(baseSession).setSystemProperty(JOIN_DISTRIBUTION_TYPE, "BROADCAST").build();
        MaterializedResultWithPlan broadcastResult = singleNodeRunner.executeWithPlan(broadcastJoin, "SELECT count(*) FROM orders o JOIN nation n ON o.custkey % 25 = n.nationkey");
        assertThat(broadcastResult.result().getOnlyValue()).isEqualTo(15000L);
        assertOperatorExchangesBypassedHttp(singleNodeRunner.getCoordinator().getFullQueryInfo(broadcastResult.queryId()));
    }

    @Test
    @Timeout(60)
    public void testSingleNodeDistributedSort()
    {
        MaterializedResultWithPlan ordered = singleNodeRunner.executeWithPlan(baseSession, "SELECT orderkey FROM orders ORDER BY orderkey");
        List<Long> orderKeys = ordered.result().getMaterializedRows().stream()
                .map(row -> (Long) row.getField(0))
                .toList();
        assertThat(orderKeys).hasSize(15000).isSorted();
        assertOperatorExchangesBypassedHttp(singleNodeRunner.getCoordinator().getFullQueryInfo(ordered.queryId()));
    }

    @Test
    @Timeout(60)
    public void testSingleNodeCtas()
    {
        String table = "memory.default.local_bypass_orders_" + randomNameSuffix();
        MaterializedResultWithPlan ctas = singleNodeRunner.executeWithPlan(baseSession, "CREATE TABLE " + table + " AS SELECT orderkey, custkey, totalprice FROM orders");
        assertOperatorExchangesBypassedHttp(singleNodeRunner.getCoordinator().getFullQueryInfo(ctas.queryId()));
        assertThat(singleNodeRunner.execute(baseSession, "SELECT count(*) FROM " + table).getOnlyValue()).isEqualTo(15000L);
    }

    @Test
    @Timeout(60)
    public void testSingleNodeEarlyLimitClose()
    {
        // slow.sf1.partsupp emits splits one by one with a delay, so with min-schedule-split-batch-size=1
        // LIMIT 5 closes the exchange before the second split is scheduled.
        MaterializedResultWithPlan result = singleNodeRunner.executeWithPlan(baseSession, "SELECT partkey FROM slow.sf1.partsupp LIMIT 5");
        assertThat(result.result().getRowCount()).isEqualTo(5);
        QueryInfo queryInfo = singleNodeRunner.getCoordinator().getFullQueryInfo(result.queryId());
        StageInfo sourceStage = StagesInfo.getAllStages(queryInfo.getStages()).stream()
                .filter(stage -> stage.stageId().id() != 0)
                .collect(onlyElement());
        assertThat(sourceStage.stageStats().getTotalDrivers()).isEqualTo(1);
    }

    @Test
    @Timeout(60)
    public void testSingleNodeUpstreamFailurePropagation()
    {
        assertTrinoExceptionThrownBy(() -> singleNodeRunner.execute(
                baseSession,
                "SELECT orderstatus, count(1 / (orderkey - orderkey)) FROM orders GROUP BY orderstatus"))
                .hasErrorCode(DIVISION_BY_ZERO);
    }

    @Test
    @Timeout(60)
    public void testSingleNodeQueryRetryCtasWithFailedAttempt()
            throws Exception
    {
        AtomicBoolean failedOnce = new AtomicBoolean();
        try (DistributedQueryRunner runner = createQueryRunner(
                ImmutableMap.of(
                        "retry-policy", "QUERY",
                        "retry-initial-delay", "0s",
                        "query-retry-attempts", "1"))) {
            runner.installPlugin(new MockConnectorPlugin(MockConnectorFactory.builder()
                    .withGetColumns(_ -> ImmutableList.of(new ColumnMetadata("col", BIGINT)))
                    .withData(_ -> {
                        if (failedOnce.compareAndSet(false, true)) {
                            throw new TrinoException(GENERIC_INTERNAL_ERROR, "Simulated attempt 0 failure");
                        }
                        return ImmutableList.of(ImmutableList.of(1L), ImmutableList.of(2L), ImmutableList.of(3L));
                    })
                    .build()));
            runner.createCatalog("flaky", "mock");

            String table = "memory.default.query_retry_orders_" + randomNameSuffix();
            MaterializedResultWithPlan ctas = runner.executeWithPlan(baseSession, "CREATE TABLE " + table + " AS SELECT col FROM flaky.default.source_table");
            QueryInfo retryCtasInfo = runner.getCoordinator().getFullQueryInfo(ctas.queryId());
            assertThat(failedOnce).isTrue();
            assertThat(StagesInfo.getAllStages(retryCtasInfo.getStages()))
                    .flatExtracting(StageInfo::tasks)
                    .anyMatch(task -> task.taskStatus().taskId().attemptId() == 1);
            assertOperatorExchangesBypassedHttp(retryCtasInfo);
            assertThat(runner.execute(baseSession, "SELECT count(*) FROM " + table).getOnlyValue()).isEqualTo(3L);
        }
    }

    @Test
    @Timeout(60)
    public void testSingleNodeQueryRetrySelectWithFailedStage1()
            throws Exception
    {
        TestingFailureInjector injector = new TestingFailureInjector(new TestingFailureInjectionConfig());
        try (DistributedQueryRunner runner = TpchQueryRunner.builder()
                .setWorkerCount(0)
                .withConnectorProperties(ImmutableMap.of("tpch.splits-per-node", "4"))
                .setExtraProperties(ImmutableMap.of(
                        "retry-policy", "QUERY",
                        "retry-initial-delay", "0s",
                        "query-retry-attempts", "1"))
                .setAdditionalModule(binder -> newOptionalBinder(binder, FailureInjector.class).setBinding().toInstance(injector))
                .build()) {
            String token = UUID.randomUUID().toString();
            injector.injectTaskFailure(token, 1, 0, 0, TASK_MANAGEMENT_REQUEST_FAILURE, Optional.empty());
            Session retrySession = Session.builder(baseSession)
                    .setTraceToken(Optional.of(token))
                    .build();

            MaterializedResultWithPlan aggregation = runner.executeWithPlan(retrySession, "SELECT orderstatus, count(*) FROM orders GROUP BY orderstatus ORDER BY orderstatus");
            assertThat(aggregation.result().getMaterializedRows())
                    .containsExactly(
                            new MaterializedRow(1, List.of("F", 7304L)),
                            new MaterializedRow(1, List.of("O", 7333L)),
                            new MaterializedRow(1, List.of("P", 363L)));
            QueryInfo queryInfo = runner.getCoordinator().getFullQueryInfo(aggregation.queryId());
            assertThat(StagesInfo.getAllStages(queryInfo.getStages()))
                    .flatExtracting(StageInfo::tasks)
                    .anyMatch(task -> task.taskStatus().taskId().attemptId() == 1);
            assertOperatorExchangesBypassedHttp(queryInfo);
        }
    }

    @Test
    @Timeout(60)
    public void testSingleNodeBypassDisabledUsesHttp()
            throws Exception
    {
        try (DistributedQueryRunner runner = createQueryRunner(ImmutableMap.of("exchange.local-bypass-enabled", "false"))) {
            MaterializedResultWithPlan aggregation = runner.executeWithPlan(baseSession, "SELECT orderstatus, count(*) FROM orders GROUP BY orderstatus ORDER BY orderstatus");
            QueryInfo aggregationInfo = runner.getCoordinator().getFullQueryInfo(aggregation.queryId());
            List<DirectExchangeClientStatus> statuses = collectOperatorExchangeStatuses(aggregationInfo);
            assertThat(statuses).isNotEmpty();
            assertThat(totalHttpRequests(statuses)).isGreaterThan(0);
        }
    }

    @Test
    @Timeout(60)
    public void testSingleNodeConcurrentMixedWorkload()
            throws Exception
    {
        int threads = 8;
        int rounds = 2;
        Session partitionedJoin = Session.builder(baseSession).setSystemProperty(JOIN_DISTRIBUTION_TYPE, "PARTITIONED").build();
        Session broadcastJoin = Session.builder(baseSession).setSystemProperty(JOIN_DISTRIBUTION_TYPE, "BROADCAST").build();
        ExecutorService executor = Executors.newFixedThreadPool(threads);
        CountDownLatch startGate = new CountDownLatch(1);
        try {
            List<Future<?>> futures = new ArrayList<>(threads);
            for (int t = 0; t < threads; t++) {
                int workerId = t;
                futures.add(executor.submit(() -> {
                    try {
                        startGate.await(10, TimeUnit.SECONDS);
                    }
                    catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new RuntimeException(e);
                    }
                    for (int round = 0; round < rounds; round++) {
                        switch ((workerId + round) % 6) {
                            case 0 -> assertThat(singleNodeRunner.execute(baseSession, "SELECT orderstatus, count(*) FROM orders GROUP BY orderstatus ORDER BY orderstatus").getMaterializedRows())
                                    .containsExactly(
                                            new MaterializedRow(1, List.of("F", 7304L)),
                                            new MaterializedRow(1, List.of("O", 7333L)),
                                            new MaterializedRow(1, List.of("P", 363L)));
                            case 1 -> assertThat(singleNodeRunner.execute(partitionedJoin, "SELECT count(*) FROM orders o JOIN customer c ON o.custkey = c.custkey").getOnlyValue())
                                    .isEqualTo(15000L);
                            case 2 -> assertThat(singleNodeRunner.execute(broadcastJoin, "SELECT count(*) FROM orders o JOIN nation n ON o.custkey % 25 = n.nationkey").getOnlyValue())
                                    .isEqualTo(15000L);
                            case 3 -> assertThat(singleNodeRunner.execute(baseSession, "SELECT orderkey FROM orders ORDER BY orderkey").getMaterializedRows())
                                    .hasSize(15000);
                            case 4 -> assertThat(singleNodeRunner.execute(baseSession, "SELECT partkey FROM slow.sf1.partsupp LIMIT 5").getRowCount())
                                    .isEqualTo(5);
                            case 5 -> assertTrinoExceptionThrownBy(() -> singleNodeRunner.execute(
                                    baseSession,
                                    "SELECT orderstatus, count(1 / (orderkey - orderkey)) FROM orders GROUP BY orderstatus"))
                                    .hasErrorCode(DIVISION_BY_ZERO);
                        }
                    }
                }));
            }
            startGate.countDown();
            for (Future<?> future : futures) {
                future.get(60, TimeUnit.SECONDS);
            }
        }
        finally {
            executor.shutdownNow();
        }
    }

    private static DistributedQueryRunner createQueryRunner(Map<String, String> extraProperties)
            throws Exception
    {
        DistributedQueryRunner queryRunner = TpchQueryRunner.builder()
                .setWorkerCount(0)
                .withConnectorProperties(ImmutableMap.of("tpch.splits-per-node", "4"))
                .setExtraProperties(extraProperties)
                .build();
        try {
            queryRunner.installPlugin(new MemoryPlugin());
            queryRunner.createCatalog("memory", "memory", ImmutableMap.of());
            SplitsOverridingTpchPlugin.createCatalogs(queryRunner);
        }
        catch (Throwable e) {
            closeAllSuppress(e, queryRunner);
            throw e;
        }
        return queryRunner;
    }

    private static void assertOperatorExchangesBypassedHttp(QueryInfo queryInfo)
    {
        List<DirectExchangeClientStatus> statuses = collectOperatorExchangeStatuses(queryInfo);
        assertThat(statuses).isNotEmpty();
        assertThat(totalHttpRequests(statuses)).isZero();
    }

    private static long totalHttpRequests(List<DirectExchangeClientStatus> statuses)
    {
        return statuses.stream()
                .mapToLong(DirectExchangeClientStatus::getSuccessfulRequestsCount)
                .sum();
    }

    private static List<DirectExchangeClientStatus> collectOperatorExchangeStatuses(QueryInfo queryInfo)
    {
        List<DirectExchangeClientStatus> statuses = new ArrayList<>();
        for (StageInfo stageInfo : StagesInfo.getAllStages(queryInfo.getStages())) {
            for (TaskInfo taskInfo : stageInfo.tasks()) {
                for (PipelineStats pipeline : taskInfo.stats().pipelines()) {
                    for (OperatorStats operator : pipeline.getOperatorSummaries()) {
                        if (operator.getInfo() instanceof DirectExchangeClientStatus exchangeStatus) {
                            statuses.add(exchangeStatus);
                        }
                    }
                }
            }
        }
        return statuses;
    }
}
