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

import io.trino.Session;
import io.trino.execution.QueryInfo;
import io.trino.execution.QueryState;
import io.trino.execution.TaskState;
import io.trino.spi.QueryId;
import io.trino.testing.AbstractTestOrderByQueries;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.MaterializedResult;
import io.trino.testing.QueryFailedException;
import io.trino.testing.QueryRunner;
import io.trino.testing.ResultWithQueryId;
import io.trino.testing.TestingTrinoClient;
import io.trino.tests.tpch.TpchQueryRunner;
import io.trino.tests.v2.ExecutionRoute.OperatorStep;
import io.trino.tests.v2.ExecutionRoute.PipelineRoute;
import io.trino.tests.v2.ExecutionRoute.TaskRoute;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;
import org.junit.jupiter.api.parallel.Execution;

import java.lang.reflect.Method;
import java.util.Arrays;
import java.util.HashSet;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.tests.v2.EngineParity.describe;
import static io.trino.tests.v2.ExecutionEvidence.fromInventory;
import static io.trino.tests.v2.ExecutionEvidence.violations;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.parallel.ExecutionMode.SAME_THREAD;

/**
 * Runs {@link AbstractTestOrderByQueries} on V2, asserting per-statement V2 routes and full
 * memory/task cleanup on every query. All in-scope ORDER BY, sort, local merge, and remote merge
 * statements run end to end on V2 with zero {@code SortNode} or {@code RemoteSourceNode} fallbacks.
 */
@Execution(SAME_THREAD)
public class TestV2OrderByQueries
        extends AbstractTestOrderByQueries
{
    private final Set<String> finishedMethods = new HashSet<>();
    private int scheduledQueries;
    private long v2Tasks;
    private long v2Drivers;
    private boolean sawBatchScan;
    private boolean sawOrderBy;
    private boolean sawLocalMerge;
    private boolean sawRemoteMerge;
    private boolean sawRemoteMergeWithOperator;

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        AtomicReference<DistributedQueryRunner> runnerRef = new AtomicReference<>();
        AtomicReference<EngineParity> parityRef = new AtomicReference<>();
        // DistributedQueryRunner.executeInternal resets spanExporter before every statement,
        // so settling in @AfterEach loses spans on multi-query test methods (e.g. 46 statements
        // in testOrderByWithOutputColumnReference). Hook TestingTrinoClient via the builder to
        // settle each statement before the next resets spans, while returning the plain runner.
        DistributedQueryRunner runner = TpchQueryRunner.builder()
                .setWorkerCount(2)
                .addExtraProperty("experimental.v2-execution-enabled", "true")
                .addExtraProperty("task.info.max-age", "1m")
                .setTestingTrinoClientFactory((server, session) -> new TestingTrinoClient(server, session)
                {
                    @Override
                    public ResultWithQueryId<MaterializedResult> execute(Session querySession, String sql)
                            throws QueryFailedException
                    {
                        try {
                            ResultWithQueryId<MaterializedResult> result = super.execute(querySession, sql);
                            verifyQuery(runnerRef.get(), parityRef.get(), result.getQueryId());
                            return result;
                        }
                        catch (QueryFailedException e) {
                            verifyFailedQuery(runnerRef.get(), parityRef.get(), e);
                            throw e;
                        }
                    }
                })
                .build();
        runnerRef.set(runner);
        parityRef.set(new EngineParity(runner, runner.getDefaultSession(), Optional.empty()));
        return runner;
    }

    private void verifyFailedQuery(DistributedQueryRunner runner, EngineParity parity, QueryFailedException failure)
    {
        try {
            try {
                verifyQuery(runner, parity, failure.getQueryId());
            }
            catch (NoSuchElementException _) {
                // Failed during dispatch/analysis before entering QueryManager (zero stages scheduled).
                assertThat(runner.getCoordinator().getDispatchManager().getQueryInfo(failure.getQueryId()).getState())
                        .describedAs("dispatch-failed query %s", failure.getQueryId())
                        .isEqualTo(QueryState.FAILED);
            }
        }
        catch (AssertionError verificationFailure) {
            verificationFailure.addSuppressed(failure);
            throw verificationFailure;
        }
    }

    private void verifyQuery(DistributedQueryRunner runner, EngineParity parity, QueryId queryId)
    {
        checkState(runner != null && parity != null, "runner not initialized");
        QueryInfo info = runner.getCoordinator().getQueryManager().getFullQueryInfo(queryId);
        if (info.getStages().isEmpty()) {
            assertThat(info.getState()).describedAs("unscheduled query %s: %s", queryId, info.getQuery()).isEqualTo(QueryState.FAILED);
            return;
        }
        scheduledQueries++;
        ExecutionRoute route = parity.settle(queryId);
        String sql = info.getQuery().replaceAll("\\s+", " ").trim();
        assertThat(violations(route, fromInventory()))
                .describedAs("query=%s sql=%s\n%s", queryId, sql, describe(route))
                .isEmpty();
        assertThat(route.tasks())
                .describedAs("expected full V2 for %s: %s\n%s", queryId, sql, describe(route))
                .isNotEmpty()
                .filteredOn(task -> !task.neverPlanned())
                .allSatisfy(task -> {
                    assertThat(task.engine()).contains("v2");
                    assertThat(task.fallback()).isEmpty();
                });
        for (TaskRoute task : route.tasks()) {
            if (task.engine().equals(Optional.of("v2"))) {
                v2Tasks++;
                for (PipelineRoute pipeline : task.pipelines()) {
                    v2Drivers += pipeline.driverStartedEvents();
                    Set<String> operators = pipeline.operators().stream()
                            .map(OperatorStep::operatorType)
                            .collect(toImmutableSet());
                    if (task.state() == TaskState.FINISHED) {
                        assertThat(pipeline.driverStartedEvents())
                                .describedAs("driver events for %s pipeline %s operators=%s", task.taskId(), pipeline.pipelineId(), operators)
                                .isEqualTo(pipeline.totalDrivers());
                    }
                    sawBatchScan |= operators.contains("TableScanBatchSource");
                    sawOrderBy |= operators.contains("OrderByOperator");
                    sawLocalMerge |= operators.contains("LocalMergeSource");
                    sawRemoteMerge |= operators.contains("RemoteMergeSource");
                    if (operators.contains("RemoteMergeSource") && pipeline.operators().size() > 2) {
                        sawRemoteMergeWithOperator = true;
                    }
                }
            }
        }
    }

    @AfterEach
    void recordFinishedMethod(TestInfo testInfo)
    {
        testInfo.getTestMethod().ifPresent(method -> finishedMethods.add(method.getName()));
    }

    @AfterAll
    void verifyCoverage()
    {
        Set<String> declared = Arrays.stream(AbstractTestOrderByQueries.class.getDeclaredMethods())
                .filter(method -> method.isAnnotationPresent(Test.class))
                .map(Method::getName)
                .collect(toImmutableSet());
        assertThat(declared).isNotEmpty();
        if (!finishedMethods.containsAll(declared)) {
            // Partial run (e.g. IDE or -Dtest=...#method): each executed query was already
            // route-checked inline, so skip only the whole-class coverage assertions.
            return;
        }
        assertThat(scheduledQueries).describedAs("scheduled queries").isGreaterThanOrEqualTo(83);
        assertThat(v2Tasks).describedAs("V2 tasks").isPositive();
        assertThat(sawOrderBy).describedAs("OrderByOperator observed").isTrue();
        assertThat(sawLocalMerge).describedAs("LocalMergeSource observed").isTrue();
        assertThat(sawRemoteMerge).describedAs("RemoteMergeSource observed").isTrue();
        assertThat(v2Drivers).describedAs("V2 driver starts").isPositive();
        assertThat(sawBatchScan).describedAs("TableScanBatchSource observed").isTrue();
        assertThat(sawRemoteMergeWithOperator).describedAs("RemoteMergeSource pipeline with downstream operator observed").isTrue();
    }
}
