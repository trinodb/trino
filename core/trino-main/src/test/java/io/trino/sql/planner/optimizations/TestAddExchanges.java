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
package io.trino.sql.planner.optimizations;

import com.google.common.collect.ConcurrentHashMultiset;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Multiset;
import io.trino.Session;
import io.trino.connector.MockConnectorFactory;
import io.trino.connector.MockConnectorTableHandle;
import io.trino.execution.warnings.WarningCollector;
import io.trino.operator.RetryPolicy;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.sql.planner.Plan;
import io.trino.sql.planner.RuleStatsRecorder;
import io.trino.sql.planner.iterative.IterativeOptimizer;
import io.trino.sql.planner.iterative.rule.ImplementOffset;
import io.trino.sql.planner.iterative.rule.RemoveRedundantIdentityProjections;
import io.trino.sql.planner.plan.ExchangeNode;
import io.trino.sql.planner.plan.SortNode;
import io.trino.sql.planner.sanity.PlanSanityChecker;
import io.trino.testing.PlanTester;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;

import static io.trino.SystemSessionProperties.DISTRIBUTED_SORT;
import static io.trino.SystemSessionProperties.ENABLE_DYNAMIC_FILTERING;
import static io.trino.SystemSessionProperties.RETRY_POLICY;
import static io.trino.SystemSessionProperties.TASK_CONCURRENCY;
import static io.trino.execution.querystats.PlanOptimizersStatsCollector.createPlanOptimizersStatsCollector;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.planner.LogicalPlanner.Stage.OPTIMIZED;
import static io.trino.sql.planner.LogicalPlanner.Stage.OPTIMIZED_AND_VALIDATED;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static io.trino.sql.planner.plan.ExchangeNode.Scope.REMOTE;
import static io.trino.sql.planner.plan.ExchangeNode.Type.GATHER;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Counts connector calls made by AddExchanges in isolation. Use TestAddExchangesPlans
 * for plan assertions that only need the full optimizer pipeline.
 */
final class TestAddExchanges
{
    @Test
    void testSingleNodeSortPlansChildOnce()
    {
        ConnectorCalls calls = new ConnectorCalls();
        try (PlanTester planTester = createPlanTester(calls)) {
            @Language("SQL") String query = "SELECT k0, k1, v FROM mock.s.t0 WHERE v > 0 ORDER BY k0";

            Session nonDistributedSortSession = Session.builder(planTester.getDefaultSession())
                    .setSystemProperty(DISTRIBUTED_SORT, "false")
                    .build();
            Plan nonDistributedPlan = planThroughAddExchanges(planTester, nonDistributedSortSession, query, calls);
            assertThat(calls.applyFilter).containsExactly("t0");
            assertThat(searchFrom(nonDistributedPlan.getRoot())
                    .where(node -> node instanceof SortNode sort && !sort.isPartial())
                    .count()).isEqualTo(1);
            assertThat(searchFrom(nonDistributedPlan.getRoot())
                    .where(node -> node instanceof ExchangeNode exchange && exchange.getScope() == REMOTE && exchange.getType() == GATHER)
                    .count()).isEqualTo(1);

            Session taskRetrySession = Session.builder(planTester.getDefaultSession())
                    .setSystemProperty(RETRY_POLICY, RetryPolicy.TASK.name())
                    .build();
            Plan taskRetryPlan = planThroughAddExchanges(planTester, taskRetrySession, query, calls);
            assertThat(calls.applyFilter).containsExactly("t0");
            assertThat(searchFrom(taskRetryPlan.getRoot())
                    .where(node -> node instanceof SortNode sort && !sort.isPartial())
                    .count()).isEqualTo(1);
        }
    }

    @Test
    void testNestedDistributedSortTraversesChildLinearly()
    {
        ConnectorCalls calls = new ConnectorCalls();
        try (PlanTester planTester = createPlanTester(calls)) {
            String query = buildNestedSortQuery(12);
            Plan plan = planThroughAddExchanges(planTester, planTester.getDefaultSession(), query, calls);

            assertThat(calls.applyFilter).containsExactly("t0");
            assertThat(searchFrom(plan.getRoot())
                    .where(node -> node instanceof SortNode sort && sort.isPartial())
                    .count()).isEqualTo(12);

            assertValidDistributedPlan(planTester, planTester.getDefaultSession(), query);
        }
    }

    private static Plan planThroughAddExchanges(PlanTester planTester, Session session, @Language("SQL") String sql, ConnectorCalls calls)
    {
        return planTester.inTransaction(session, transactionSession -> {
            // Prepare the inputs required by AddExchanges. Leave predicate pushdown to
            // AddExchanges so that repeated visits to a scan are visible to the connector.
            List<PlanOptimizer> optimizers = ImmutableList.of(
                    new IterativeOptimizer(
                            "PreAddExchanges",
                            planTester.getPlannerContext(),
                            new RuleStatsRecorder(),
                            planTester.getStatsCalculator(),
                            planTester.getCostCalculator(),
                            ImmutableSet.of(
                                    new ImplementOffset(planTester.getPlannerContext().getMetadata()),
                                    new RemoveRedundantIdentityProjections())),
                    new UnaliasSymbolReferences(),
                    (plan, _) -> {
                        calls.reset();
                        return plan;
                    },
                    new AddExchanges(
                            planTester.getPlannerContext(),
                            planTester.getStatsCalculator(),
                            planTester.getTaskCountEstimator(),
                            planTester.getNodePartitioningManager()));

            Plan plan = planTester.createPlan(
                    transactionSession,
                    sql,
                    optimizers,
                    OPTIMIZED,
                    WarningCollector.NOOP,
                    createPlanOptimizersStatsCollector());
            PlanSanityChecker.DISTRIBUTED_PLAN_SANITY_CHECKER.validateIntermediatePlan(
                    plan.getRoot(),
                    transactionSession,
                    planTester.getPlannerContext(),
                    WarningCollector.NOOP);
            return plan;
        });
    }

    private static void assertValidDistributedPlan(PlanTester planTester, Session session, @Language("SQL") String sql)
    {
        planFullDistributed(planTester, session, sql);
    }

    private static Plan planFullDistributed(PlanTester planTester, Session session, @Language("SQL") String sql)
    {
        return planTester.inTransaction(session, transactionSession -> planTester.createPlan(
                transactionSession,
                sql,
                planTester.getPlanOptimizers(false),
                OPTIMIZED_AND_VALIDATED,
                WarningCollector.NOOP,
                createPlanOptimizersStatsCollector()));
    }

    private static PlanTester createPlanTester(ConnectorCalls calls)
    {
        Session session = testSessionBuilder()
                .setCatalog("mock")
                .setSchema("s")
                .setSystemProperty(TASK_CONCURRENCY, "2")
                .setSystemProperty(ENABLE_DYNAMIC_FILTERING, "false")
                .build();

        PlanTester planTester = PlanTester.create(session, 4);
        planTester.createCatalog("mock", createMockFactory(calls), ImmutableMap.of());
        return planTester;
    }

    private static MockConnectorFactory createMockFactory(ConnectorCalls calls)
    {
        return MockConnectorFactory.builder()
                .withGetColumns(_ -> ImmutableList.of(
                        new ColumnMetadata("k0", BIGINT),
                        new ColumnMetadata("k1", BIGINT),
                        new ColumnMetadata("v", BIGINT)))
                .withApplyFilter((_, handle, _) -> {
                    MockConnectorTableHandle mockHandle = (MockConnectorTableHandle) handle;
                    String tableName = mockHandle.getTableName().getTableName();
                    calls.applyFilter.add(tableName);
                    return Optional.empty();
                })
                .build();
    }

    private static String buildNestedSortQuery(int depth)
    {
        String query = "SELECT k0, k1, v FROM mock.s.t0 WHERE v > 0";
        for (int i = 0; i < depth; i++) {
            String orderColumn = (i % 2 == 0) ? "k0" : "k1";
            query = "SELECT k0, k1, v FROM (" + query + ") ORDER BY " + orderColumn + " OFFSET 1";
        }
        return query;
    }

    private static final class ConnectorCalls
    {
        private final Multiset<String> applyFilter = ConcurrentHashMultiset.create();

        public void reset()
        {
            applyFilter.clear();
        }
    }
}
