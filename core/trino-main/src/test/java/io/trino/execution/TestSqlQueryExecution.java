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
import com.google.inject.Key;
import io.trino.Session;
import io.trino.exchange.ExchangeMetricsCollector;
import io.trino.execution.QueryPreparer.PreparedQuery;
import io.trino.execution.SqlQueryExecution.SqlQueryExecutionFactory;
import io.trino.execution.warnings.WarningCollector;
import io.trino.server.protocol.Slug;
import io.trino.spi.NodeVersion;
import io.trino.spi.resourcegroups.ResourceGroupId;
import io.trino.testing.QueryRunner;
import io.trino.testing.StandaloneQueryRunner;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.net.URI;
import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.execution.QueryState.FAILED;
import static io.trino.execution.QueryState.STARTING;
import static io.trino.execution.StageState.ABORTED;
import static io.trino.execution.querystats.PlanOptimizersStatsCollector.createPlanOptimizersStatsCollector;
import static io.trino.spi.StandardErrorCode.USER_CANCELED;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestSqlQueryExecution
{
    private ExecutorService executor = newCachedThreadPool(daemonThreadsNamed(getClass().getSimpleName() + "-%s"));
    private QueryRunner queryRunner;

    @BeforeAll
    public void setUp()
    {
        queryRunner = new StandaloneQueryRunner(TEST_SESSION);
    }

    @AfterAll
    public void tearDown()
    {
        executor.shutdownNow();
        executor = null;
        queryRunner.close();
        queryRunner = null;
    }

    @Test
    public void testQueryCanceledWhileStartingReachesFinalQueryInfo()
            throws Exception
    {
        // the state machine hands state change notifications to this executor on the thread that changes the state,
        // so canceling here lands inside transitionToStarting, before the scheduler starts
        Thread testThread = Thread.currentThread();
        AtomicReference<QueryStateMachine> stateMachineReference = new AtomicReference<>();
        AtomicBoolean canceled = new AtomicBoolean();
        Executor cancelWhenStarting = command -> {
            QueryStateMachine query = stateMachineReference.get();
            if (Thread.currentThread() == testThread && query != null && query.getQueryState() == STARTING && canceled.compareAndSet(false, true)) {
                query.transitionToCanceled();
            }
            executor.execute(command);
        };

        String sql = "SELECT 1";
        Session session = testSessionBuilder(queryRunner.getSessionPropertyManager()).build();
        PreparedQuery preparedQuery = queryRunner.getCoordinator().getInstance(Key.get(QueryPreparer.class)).prepareQuery(session, sql);
        QueryStateMachine stateMachine = QueryStateMachine.begin(
                Optional.empty(),
                sql,
                Optional.empty(),
                session,
                URI.create("fake://uri"),
                new ResourceGroupId("test"),
                false,
                queryRunner.getTransactionManager(),
                queryRunner.getAccessControl(),
                cancelWhenStarting,
                queryRunner.getPlannerContext().getMetadata(),
                WarningCollector.NOOP,
                createPlanOptimizersStatsCollector(),
                new ExchangeMetricsCollector(ImmutableList::of, Duration.ofMillis(1)),
                Optional.empty(),
                true,
                Optional.empty(),
                new NodeVersion("test"));
        stateMachineReference.set(stateMachine);

        QueryExecution queryExecution = queryRunner.getCoordinator().getInstance(Key.get(SqlQueryExecutionFactory.class)).createQueryExecution(
                preparedQuery,
                stateMachine,
                Slug.createNew(),
                WarningCollector.NOOP,
                createPlanOptimizersStatsCollector());
        CompletableFuture<QueryInfo> finalQueryInfo = new CompletableFuture<>();
        queryExecution.addFinalQueryInfoListener(finalQueryInfo::complete);

        queryExecution.start();
        assertThat(canceled).isTrue();

        QueryInfo queryInfo = finalQueryInfo.get(10, SECONDS);
        assertThat(queryInfo.getState()).isEqualTo(FAILED);
        assertThat(queryInfo.getErrorCode()).isEqualTo(USER_CANCELED.toErrorCode());
        assertThat(queryInfo.getStages().orElseThrow().getStages())
                .isNotEmpty()
                .extracting(StageInfo::state)
                .containsOnly(ABORTED);
    }
}
