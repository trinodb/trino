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
package io.trino.sql.planner;

import com.google.common.base.Joiner;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.execution.QueryInfo;
import io.trino.memory.MemoryPool;
import io.trino.operator.TaskContext;
import io.trino.plugin.tpch.TpchPlugin;
import io.trino.spi.connector.ConnectorPageSourceProvider;
import io.trino.sql.planner.iterative.rule.test.PlanBuilder;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.testing.QueryRunner;
import io.trino.testing.QueryRunner.MaterializedResultWithPlan;
import io.trino.testing.StandaloneQueryRunner;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicInteger;

import static io.airlift.testing.Closeables.closeAllRuntimeException;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.execution.TaskTestUtils.createTestingPlanner;
import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.spi.StandardErrorCode.QUERY_EXCEEDED_COMPILER_LIMIT;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.planner.SchedulingOrderVisitor.scheduleOrder;
import static io.trino.sql.planner.TestingPlannerContext.PLANNER_CONTEXT;
import static io.trino.sql.planner.plan.JoinNode.DistributionType.PARTITIONED;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.testing.TestingTaskContext.createTaskContext;
import static io.trino.testing.assertions.Assert.assertEventually;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static java.util.Collections.nCopies;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestLocalExecutionPlanner
{
    private QueryRunner runner;

    @BeforeAll
    public void setUp()
    {
        runner = new StandaloneQueryRunner(TEST_SESSION);
        runner.installPlugin(new TpchPlugin());
        runner.createCatalog("tpch", "tpch", ImmutableMap.of());
        runner.createCatalog("tpch_small_pages", "tpch", ImmutableMap.of(
                "tpch.splits-per-node", "1",
                "tpch.max-rows-per-page", "100"));
    }

    @AfterAll
    public void cleanup()
    {
        closeAllRuntimeException(runner);
        runner = null;
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testScanMemoryReleasedOnPlanningFailure(boolean failOnSecondProvider)
    {
        var builder = new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, TEST_SESSION);
        Symbol probeKey = builder.symbol("probe", BIGINT);
        Symbol buildKey = builder.symbol("build", BIGINT);
        TableScanNode probe = builder.tableScan(ImmutableList.of(probeKey), false);
        TableScanNode build = builder.tableScan(ImmutableList.of(buildKey), false);
        JoinNode join = builder.join(INNER, PARTITIONED, builder.filter(TRUE, probe), build, new JoinNode.EquiJoinClause(probeKey, buildKey));

        try (ScheduledExecutorService executor = newSingleThreadScheduledExecutor()) {
            TaskContext taskContext = createTaskContext(executor, executor, TEST_SESSION);
            MemoryPool memoryPool = taskContext.getQueryContext().getMemoryPool();
            var providerFailure = new IllegalStateException("provider creation failed");
            var outputFailure = new IllegalStateException("output planning failed");
            var providers = new AtomicInteger();
            LocalExecutionPlanner planner = createTestingPlanner(memoryContext -> {
                memoryContext.setBytes(1024);
                if (providers.incrementAndGet() == 2) {
                    assertThat(memoryPool.getReservedBytes()).isEqualTo(2048);
                    if (failOnSecondProvider) {
                        throw providerFailure;
                    }
                }
                return new ConnectorPageSourceProvider() {};
            });

            assertThatThrownBy(() -> planner.plan(taskContext, join, join.getOutputSymbols(), scheduleOrder(join), (_, _, _, _, _) -> {
                throw outputFailure;
            })).isSameAs(failOnSecondProvider ? providerFailure : outputFailure);
            assertThat(providers.get()).isEqualTo(2);
            assertThat(memoryPool.getReservedBytes()).isZero();
        }
    }

    @Test
    public void testLimitOverFilterStopsScan()
    {
        assertScansPartOfTable("SELECT partkey FROM tpch_small_pages.tiny.lineitem WHERE partkey % 500 = 7 LIMIT 2");
    }

    @Test
    public void testLimitOverProjectStopsScan()
    {
        assertScansPartOfTable("SELECT orderkey FROM tpch_small_pages.tiny.lineitem WHERE partkey % 500 = 7 LIMIT 2");
    }

    private void assertScansPartOfTable(String sql)
    {
        MaterializedResultWithPlan query = runner.executeWithPlan(TEST_SESSION, sql);
        assertThat(query.result().getRowCount()).isEqualTo(2);
        assertEventually(() -> assertThat(runner.getCoordinator().getFullQueryInfo(query.queryId()).isFinalQueryInfo()).isTrue());

        QueryInfo queryInfo = runner.getCoordinator().getFullQueryInfo(query.queryId());
        // tiny.lineitem has 60,175 rows in a single split.
        assertThat(queryInfo.getQueryStats().getPhysicalInputPositions()).isPositive().isLessThan(60_175);
    }

    @Test
    public void testProjectionCompilerFailure()
    {
        String inner = "(" + Joiner.on(" + ").join(nCopies(100, "rand()")) + ")";
        String outer = "x + x + " + Joiner.on(" + ").join(nCopies(100, inner));

        assertTrinoExceptionThrownBy(() -> runner.execute("SELECT " + outer + " FROM (VALUES rand()) t(x)"))
                .hasErrorCode(QUERY_EXCEEDED_COMPILER_LIMIT)
                .hasMessage("Failed to execute query; there may be too many columns used or expressions are too complex");
    }

    @Test
    public void testFilterCompilerFailure()
    {
        // Filter Query
        String filterQueryInner = "FROM (SELECT rand() as c1, rand() as c2, rand() as c3)";
        String filterQueryWhere = "WHERE c1 = rand() OR " + Joiner.on(" AND ").join(nCopies(1000, "c1 = rand()"))
                + " OR " + Joiner.on(" AND ").join(nCopies(1000, " c2 = rand()"))
                + " OR " + Joiner.on(" AND ").join(nCopies(1000, " c3 = rand()"));

        assertTrinoExceptionThrownBy(() -> runner.execute("SELECT * " + filterQueryInner + filterQueryWhere))
                .hasErrorCode(QUERY_EXCEEDED_COMPILER_LIMIT)
                .hasMessage("Query exceeded maximum filters. Please reduce the number of filters referenced and re-run the query.");
    }

    @Test
    public void testExpressionCompilerFailure()
    {
        assertTrinoExceptionThrownBy(() -> runner.execute("SELECT concat(name) FROM nation"))
                .hasErrorCode(INVALID_FUNCTION_ARGUMENT)
                .hasMessageStartingWith("There must be two or more concatenation arguments");
    }
}
