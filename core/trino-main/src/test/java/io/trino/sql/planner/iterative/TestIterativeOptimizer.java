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
package io.trino.sql.planner.iterative;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.Session;
import io.trino.execution.querystats.PlanOptimizersStatsCollector;
import io.trino.matching.Captures;
import io.trino.matching.Pattern;
import io.trino.plugin.tpch.TpchConnectorFactory;
import io.trino.spi.eventlistener.QueryPlanOptimizerStatistics;
import io.trino.sql.planner.RuleStatsRecorder;
import io.trino.sql.planner.iterative.rule.RemoveRedundantIdentityProjections;
import io.trino.sql.planner.optimizations.PlanOptimizer;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.Patterns;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.UnionNode;
import io.trino.sql.planner.plan.ValuesNode;
import io.trino.testing.PlanTester;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.parallel.Execution;

import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;

import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.execution.querystats.PlanOptimizersStatsCollector.createPlanOptimizersStatsCollector;
import static io.trino.execution.warnings.WarningCollector.NOOP;
import static io.trino.spi.StandardErrorCode.OPTIMIZER_TIMEOUT;
import static io.trino.sql.planner.LogicalPlanner.Stage.OPTIMIZED_AND_VALIDATED;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static io.trino.sql.planner.plan.Patterns.tableScan;
import static io.trino.sql.planner.plan.Patterns.union;
import static io.trino.testing.TestingHandles.TEST_CATALOG_NAME;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestIterativeOptimizer
{
    @Test
    @Timeout(10)
    public void optimizerQueryRulesStatsCollect()
    {
        Session.SessionBuilder sessionBuilder = testSessionBuilder()
                .setSystemProperty("iterative_optimizer_timeout", "5s");
        try (PlanTester planTester = PlanTester.create(sessionBuilder.build())) {
            PlanOptimizersStatsCollector planOptimizersStatsCollector = new PlanOptimizersStatsCollector(10);
            PlanOptimizer optimizer = new IterativeOptimizer(
                    "TestRuleStatsCollection",
                    planTester.getPlannerContext(),
                    new RuleStatsRecorder(),
                    planTester.getStatsCalculator(),
                    planTester.getCostCalculator(),
                    ImmutableSet.of(new AddIdentityOverTableScan(), new RemoveRedundantIdentityProjections()));

            Session session = sessionBuilder.build();
            planTester.inTransaction(session, transactionSession ->
                    planTester.createPlan(transactionSession, "SELECT 1", ImmutableList.of(optimizer), OPTIMIZED_AND_VALIDATED, NOOP, planOptimizersStatsCollector));
            Optional<QueryPlanOptimizerStatistics> queryRuleStats = planOptimizersStatsCollector.getTopRuleStats().stream().findFirst();

            assertThat(queryRuleStats).isPresent();
            QueryPlanOptimizerStatistics queryRuleStat = queryRuleStats.get();
            assertThat(queryRuleStat.rule()).isEqualTo(RemoveRedundantIdentityProjections.class.getCanonicalName());
            assertThat(queryRuleStat.invocations()).isEqualTo(4);
            assertThat(queryRuleStat.applied()).isEqualTo(3);
            assertThat(queryRuleStat.failures()).isEqualTo(0);
        }
    }

    @Test
    @Timeout(10)
    public void optimizerTimeoutsOnNonConvergingPlan()
    {
        Session.SessionBuilder sessionBuilder = testSessionBuilder()
                .setCatalog(TEST_CATALOG_NAME)
                .setSchema("tiny")
                .setSystemProperty("task_concurrency", "1")
                .setSystemProperty("iterative_optimizer_timeout", "1ms");

        try (PlanTester planTester = PlanTester.create(sessionBuilder.build())) {
            planTester.createCatalog(
                    planTester.getDefaultSession().getCatalog().get(),
                    new TpchConnectorFactory(1),
                    ImmutableMap.of());

            PlanOptimizer optimizer = new IterativeOptimizer(
                    "TestTimeoutOnNonConvergingPlan",
                    planTester.getPlannerContext(),
                    new RuleStatsRecorder(),
                    planTester.getStatsCalculator(),
                    planTester.getCostCalculator(),
                    ImmutableSet.of(new AddIdentityOverTableScan(), new RemoveRedundantIdentityProjections()));

            assertTrinoExceptionThrownBy(() -> planTester.inTransaction(planTester.getDefaultSession(), transactionSession ->
                    planTester.createPlan(
                            transactionSession,
                            "SELECT nationkey FROM nation",
                            ImmutableList.of(optimizer),
                            OPTIMIZED_AND_VALIDATED,
                            NOOP,
                            createPlanOptimizersStatsCollector())))
                    .hasErrorCode(OPTIMIZER_TIMEOUT)
                    .hasMessageMatching("The optimizer exhausted the time limit of 1 ms: (no rules invoked|(?s)Top rules:.*(RemoveRedundantIdentityProjections|AddIdentityOverTableScan).*)");
        }
    }

    @Test
    public void testDoesNotExploreConvergedChildrenAgain()
    {
        RewriteValuesOnce rewriteValues = new RewriteValuesOnce();
        RewriteUnionOnce rewriteUnion = new RewriteUnionOnce(rewriteValues, 3, false);

        PlanNode plan = optimize("SELECT * FROM (VALUES 1) UNION ALL SELECT * FROM (VALUES 2) UNION ALL SELECT * FROM (VALUES 3)", rewriteValues, rewriteUnion);

        assertThat(rewriteUnion.applied).isTrue();
        assertThat(rewriteValues.rewritten).hasSize(3);
        assertThat(searchFrom(plan).where(ValuesNode.class::isInstance).findAll().stream()
                .map(PlanNode::getId)
                .collect(toImmutableSet()))
                .isEqualTo(rewriteValues.rewritten);
        // each Values node is rewritten once and then checked once more without a match;
        // rewriting the union after its children converged must not explore them again
        assertThat(rewriteValues.invocations).isEqualTo(6);
    }

    @Test
    public void testExploresGroupsCreatedByRewriteOfParent()
    {
        RewriteValuesOnce rewriteValues = new RewriteValuesOnce();
        RewriteUnionOnce rewriteUnion = new RewriteUnionOnce(rewriteValues, 3, true);

        PlanNode plan = optimize(
                "SELECT * FROM (VALUES 1) UNION ALL SELECT * FROM (VALUES 2) UNION ALL SELECT * FROM (VALUES 3)",
                rewriteValues,
                rewriteUnion,
                new RemoveRedundantIdentityProjections());

        assertThat(rewriteUnion.applied).isTrue();
        // the identity projections the union rewrite adds over its children are new groups, so they are explored and removed
        assertThat(searchFrom(plan).where(node -> node instanceof ProjectNode project && project.isIdentity()).findAll()).isEmpty();
    }

    private static PlanNode optimize(@Language("SQL") String sql, Rule<?>... rules)
    {
        Session session = testSessionBuilder().build();
        try (PlanTester planTester = PlanTester.create(session)) {
            PlanOptimizer optimizer = new IterativeOptimizer(
                    "TestExploration",
                    planTester.getPlannerContext(),
                    new RuleStatsRecorder(),
                    planTester.getStatsCalculator(),
                    planTester.getCostCalculator(),
                    ImmutableSet.copyOf(rules));
            return planTester.inTransaction(session, transactionSession ->
                            planTester.createPlan(transactionSession, sql, ImmutableList.of(optimizer), OPTIMIZED_AND_VALIDATED, NOOP, createPlanOptimizersStatsCollector()))
                    .getRoot();
        }
    }

    private static class RewriteValuesOnce
            implements Rule<ValuesNode>
    {
        private final Set<PlanNodeId> rewritten = new HashSet<>();
        private int invocations;

        @Override
        public Pattern<ValuesNode> getPattern()
        {
            return Patterns.values();
        }

        @Override
        public Result apply(ValuesNode values, Captures captures, Context context)
        {
            invocations++;
            if (rewritten.contains(values.getId())) {
                return Result.empty();
            }
            ValuesNode copy = new ValuesNode(context.getIdAllocator().getNextId(), values.getOutputSymbols(), values.getRowCount(), values.getRows());
            rewritten.add(copy.getId());
            return Result.ofPlanNode(copy);
        }
    }

    private static class RewriteUnionOnce
            implements Rule<UnionNode>
    {
        private final RewriteValuesOnce rewriteValues;
        private final int valuesCount;
        private final boolean addIdentityProjections;
        private boolean applied;

        private RewriteUnionOnce(RewriteValuesOnce rewriteValues, int valuesCount, boolean addIdentityProjections)
        {
            this.rewriteValues = rewriteValues;
            this.valuesCount = valuesCount;
            this.addIdentityProjections = addIdentityProjections;
        }

        @Override
        public Pattern<UnionNode> getPattern()
        {
            return union();
        }

        @Override
        public Result apply(UnionNode union, Captures captures, Context context)
        {
            // fire once, after every Values node below the union has been rewritten
            if (applied || rewriteValues.rewritten.size() < valuesCount) {
                return Result.empty();
            }
            applied = true;
            List<PlanNode> sources = union.getSources();
            if (addIdentityProjections) {
                sources = sources.stream()
                        .map(source -> (PlanNode) new ProjectNode(context.getIdAllocator().getNextId(), source, Assignments.identity(source.getOutputSymbols())))
                        .toList();
            }
            return Result.ofPlanNode(new UnionNode(context.getIdAllocator().getNextId(), sources, union.getSymbolMapping(), union.getOutputSymbols()));
        }
    }

    private static class AddIdentityOverTableScan
            implements Rule<TableScanNode>
    {
        @Override
        public Pattern<TableScanNode> getPattern()
        {
            return tableScan();
        }

        @Override
        public Result apply(TableScanNode tableScan, Captures captures, Context context)
        {
            return Result.ofPlanNode(new ProjectNode(context.getIdAllocator().getNextId(), tableScan, Assignments.identity(tableScan.getOutputSymbols())));
        }
    }
}
