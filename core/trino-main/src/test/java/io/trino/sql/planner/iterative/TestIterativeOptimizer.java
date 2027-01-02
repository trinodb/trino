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
import com.google.common.collect.ImmutableListMultimap;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;
import io.trino.Session;
import io.trino.execution.querystats.PlanOptimizersStatsCollector;
import io.trino.matching.Capture;
import io.trino.matching.Captures;
import io.trino.matching.Pattern;
import io.trino.plugin.tpch.TpchConnectorFactory;
import io.trino.spi.eventlistener.QueryPlanOptimizerStatistics;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.planner.Plan;
import io.trino.sql.planner.RuleStatsRecorder;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.iterative.rule.RemoveRedundantIdentityProjections;
import io.trino.sql.planner.optimizations.PlanNodeSearcher;
import io.trino.sql.planner.optimizations.PlanOptimizer;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.UnionNode;
import io.trino.sql.planner.plan.ValuesNode;
import io.trino.testing.PlanTester;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.parallel.Execution;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;

import static io.trino.execution.querystats.PlanOptimizersStatsCollector.createPlanOptimizersStatsCollector;
import static io.trino.execution.warnings.WarningCollector.NOOP;
import static io.trino.matching.Capture.newCapture;
import static io.trino.spi.StandardErrorCode.OPTIMIZER_TIMEOUT;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.sql.ir.Booleans.FALSE;
import static io.trino.sql.ir.Booleans.NULL_BOOLEAN;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.planner.LogicalPlanner.Stage.OPTIMIZED_AND_VALIDATED;
import static io.trino.sql.planner.plan.Patterns.filter;
import static io.trino.sql.planner.plan.Patterns.project;
import static io.trino.sql.planner.plan.Patterns.source;
import static io.trino.sql.planner.plan.Patterns.tableScan;
import static io.trino.sql.planner.plan.Patterns.union;
import static io.trino.sql.planner.plan.Patterns.values;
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
    @Timeout(10)
    public void testUnchangedSiblingsNotReExplored()
    {
        int branchCount = 6;
        StringBuilder sql = new StringBuilder();
        for (int i = 1; i <= branchCount; i++) {
            if (i > 1) {
                sql.append(" UNION ALL ");
            }
            sql.append("SELECT a FROM (VALUES ").append(i).append(") t(a) WHERE a IS NOT NULL");
        }

        Session session = testSessionBuilder().build();
        try (PlanTester planTester = PlanTester.create(session)) {
            AtomicInteger valuesVisits = new AtomicInteger();
            PlanOptimizer optimizer = new IterativeOptimizer(
                    "TestUnchangedSiblingsNotReExplored",
                    planTester.getPlannerContext(),
                    new RuleStatsRecorder(),
                    planTester.getStatsCalculator(),
                    planTester.getCostCalculator(),
                    ImmutableSet.of(
                            new RemoveRedundantIdentityProjections(),
                            new RewriteFilterPredicate(predicate -> !predicate.equals(TRUE), TRUE),
                            new MergeUnionAfterFilterRewrite(),
                            new CountValues(valuesVisits)));

            Plan plan = planTester.inTransaction(session, transactionSession ->
                    planTester.createPlan(transactionSession, sql.toString(), ImmutableList.of(optimizer), OPTIMIZED_AND_VALIDATED, NOOP, createPlanOptimizersStatsCollector()));

            UnionNode mergedUnion = (UnionNode) PlanNodeSearcher.searchFrom(plan.getRoot())
                    .where(UnionNode.class::isInstance)
                    .findOnlyElement();
            assertThat(mergedUnion.getSources()).hasSize(branchCount);

            // Each branch leaf is explored exactly once and not re-explored when ancestor unions merge
            assertThat(valuesVisits.get()).isEqualTo(branchCount);
        }
    }

    @Test
    @Timeout(10)
    public void testParentReExploredWhenChildChanges()
    {
        Session session = testSessionBuilder().build();
        try (PlanTester planTester = PlanTester.create(session)) {
            Constant ten = new Constant(INTEGER, 10L);
            Constant twenty = new Constant(INTEGER, 20L);
            PlanOptimizer optimizer = new IterativeOptimizer(
                    "TestParentReExploredWhenChildChanges",
                    planTester.getPlannerContext(),
                    new RuleStatsRecorder(),
                    planTester.getStatsCalculator(),
                    planTester.getCostCalculator(),
                    ImmutableSet.of(
                            new RewriteFilterPredicate(predicate -> !predicate.equals(TRUE), TRUE),
                            new RewriteProjectConstantOverFilter(TRUE, ten, twenty, Optional.empty())));

            Plan plan = planTester.inTransaction(session, transactionSession ->
                    planTester.createPlan(
                            transactionSession,
                            "SELECT 10 FROM (VALUES 1) t(a) WHERE a IS NOT NULL",
                            ImmutableList.of(optimizer),
                            OPTIMIZED_AND_VALIDATED,
                            NOOP,
                            createPlanOptimizersStatsCollector()));

            FilterNode filterNode = (FilterNode) PlanNodeSearcher.searchFrom(plan.getRoot())
                    .where(FilterNode.class::isInstance)
                    .findOnlyElement();
            assertThat(filterNode.getPredicate()).isEqualTo(TRUE);

            List<ProjectNode> projects = PlanNodeSearcher.searchFrom(plan.getRoot())
                    .where(ProjectNode.class::isInstance)
                    .findAll()
                    .stream()
                    .map(ProjectNode.class::cast)
                    .toList();
            assertThat(projects)
                    .anyMatch(project -> project.getAssignments().expressions().contains(twenty));
        }
    }

    @Test
    @Timeout(10)
    public void testChainedMultiStepRewriteConvergesToFixpoint()
    {
        Session session = testSessionBuilder().build();
        try (PlanTester planTester = PlanTester.create(session)) {
            Constant ten = new Constant(INTEGER, 10L);
            Constant twenty = new Constant(INTEGER, 20L);
            Constant thirty = new Constant(INTEGER, 30L);
            Constant ninetyNine = new Constant(INTEGER, 99L);
            AtomicInteger untouchedSiblingVisits = new AtomicInteger();

            PlanOptimizer optimizer = new IterativeOptimizer(
                    "TestChainedMultiStepRewrite",
                    planTester.getPlannerContext(),
                    new RuleStatsRecorder(),
                    planTester.getStatsCalculator(),
                    planTester.getCostCalculator(),
                    ImmutableSet.of(
                            // Step 1: initial child filter -> TRUE
                            new RewriteFilterPredicate(
                                    predicate -> !predicate.equals(TRUE) && !predicate.equals(FALSE) && !predicate.equals(NULL_BOOLEAN),
                                    TRUE),
                            // Step 2: parent reacts to TRUE, rewrites constant 10 -> 20 and introduces new child Filter(NULL_BOOLEAN)
                            new RewriteProjectConstantOverFilter(TRUE, ten, twenty, Optional.of(NULL_BOOLEAN)),
                            // Step 3: newly introduced child Filter(NULL_BOOLEAN) -> TRUE
                            new RewriteFilterPredicate(predicate -> predicate.equals(NULL_BOOLEAN), TRUE),
                            // Step 4: parent reacts again to rewritten child, 20 -> 30
                            new RewriteProjectConstantOverFilter(TRUE, twenty, thirty, Optional.empty()),
                            // Untouched sibling branch filter should only be visited once
                            new CountMatchingFilter(FALSE, untouchedSiblingVisits)));

            String sql =
                    """
                    SELECT 10 AS x FROM (VALUES 1) t(a) WHERE a IS NOT NULL
                    UNION ALL
                    SELECT 99 AS x FROM (VALUES 2) t(a) WHERE false
                    """;
            Plan plan = planTester.inTransaction(session, transactionSession ->
                    planTester.createPlan(transactionSession, sql, ImmutableList.of(optimizer), OPTIMIZED_AND_VALIDATED, NOOP, createPlanOptimizersStatsCollector()));

            List<ProjectNode> projects = PlanNodeSearcher.searchFrom(plan.getRoot())
                    .where(ProjectNode.class::isInstance)
                    .findAll()
                    .stream()
                    .map(ProjectNode.class::cast)
                    .toList();
            assertThat(projects).anyMatch(project -> project.getAssignments().expressions().contains(thirty));
            assertThat(projects).anyMatch(project -> project.getAssignments().expressions().contains(ninetyNine));
            assertThat(projects).noneMatch(project -> project.getAssignments().expressions().contains(ten));
            assertThat(projects).noneMatch(project -> project.getAssignments().expressions().contains(twenty));
            assertThat(untouchedSiblingVisits.get()).isEqualTo(1);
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

    private static class RewriteFilterPredicate
            implements Rule<FilterNode>
    {
        private final Predicate<Expression> matcher;
        private final Expression replacement;

        private RewriteFilterPredicate(Predicate<Expression> matcher, Expression replacement)
        {
            this.matcher = matcher;
            this.replacement = replacement;
        }

        @Override
        public Pattern<FilterNode> getPattern()
        {
            return filter().matching(node -> matcher.test(node.getPredicate()));
        }

        @Override
        public Result apply(FilterNode node, Captures captures, Context context)
        {
            return Result.ofPlanNode(new FilterNode(context.getIdAllocator().getNextId(), node.getSource(), replacement));
        }
    }

    private static class CountValues
            implements Rule<ValuesNode>
    {
        private final AtomicInteger counter;

        private CountValues(AtomicInteger counter)
        {
            this.counter = counter;
        }

        @Override
        public Pattern<ValuesNode> getPattern()
        {
            return values();
        }

        @Override
        public Result apply(ValuesNode node, Captures captures, Context context)
        {
            counter.incrementAndGet();
            return Result.empty();
        }
    }

    private static class CountMatchingFilter
            implements Rule<FilterNode>
    {
        private final Expression expectedPredicate;
        private final AtomicInteger counter;

        private CountMatchingFilter(Expression expectedPredicate, AtomicInteger counter)
        {
            this.expectedPredicate = expectedPredicate;
            this.counter = counter;
        }

        @Override
        public Pattern<FilterNode> getPattern()
        {
            return filter().matching(node -> node.getPredicate().equals(expectedPredicate));
        }

        @Override
        public Result apply(FilterNode node, Captures captures, Context context)
        {
            counter.incrementAndGet();
            return Result.empty();
        }
    }

    private static class MergeUnionAfterFilterRewrite
            implements Rule<UnionNode>
    {
        @Override
        public Pattern<UnionNode> getPattern()
        {
            return union();
        }

        @Override
        public Result apply(UnionNode node, Captures captures, Context context)
        {
            Lookup lookup = context.getLookup();
            List<PlanNode> sources = node.getSources();
            boolean hasNestedUnion = false;
            for (PlanNode source : sources) {
                PlanNode resolved = lookup.resolve(source);
                if (resolved instanceof UnionNode) {
                    hasNestedUnion = true;
                }
                else if (!hasRewrittenFilter(resolved, lookup)) {
                    return Result.empty();
                }
            }
            if (!hasNestedUnion) {
                return Result.empty();
            }

            List<PlanNode> newSources = new ArrayList<>();
            ImmutableListMultimap.Builder<Symbol, Symbol> newMappings = ImmutableListMultimap.builder();
            for (int i = 0; i < sources.size(); i++) {
                PlanNode originalSource = sources.get(i);
                PlanNode resolved = lookup.resolve(originalSource);
                if (resolved instanceof UnionNode childUnion) {
                    newSources.addAll(childUnion.getSources());
                    for (Map.Entry<Symbol, Collection<Symbol>> entry : node.getSymbolMapping().asMap().entrySet()) {
                        Symbol input = Iterables.get(entry.getValue(), i);
                        newMappings.putAll(entry.getKey(), childUnion.getSymbolMapping().get(input));
                    }
                }
                else {
                    newSources.add(originalSource);
                    for (Map.Entry<Symbol, Collection<Symbol>> entry : node.getSymbolMapping().asMap().entrySet()) {
                        newMappings.put(entry.getKey(), Iterables.get(entry.getValue(), i));
                    }
                }
            }

            return Result.ofPlanNode(new UnionNode(node.getId(), newSources, newMappings.build(), node.getOutputSymbols()));
        }

        private static boolean hasRewrittenFilter(PlanNode node, Lookup lookup)
        {
            PlanNode current = node;
            while (current instanceof ProjectNode projectNode) {
                current = lookup.resolve(projectNode.getSource());
            }
            return current instanceof FilterNode filterNode && filterNode.getPredicate().equals(TRUE);
        }
    }

    private static class RewriteProjectConstantOverFilter
            implements Rule<ProjectNode>
    {
        private static final Capture<FilterNode> CHILD = newCapture();

        private final Expression requiredPredicate;
        private final Constant fromConstant;
        private final Constant toConstant;
        private final Optional<Expression> newChildPredicate;

        private RewriteProjectConstantOverFilter(
                Expression requiredPredicate,
                Constant fromConstant,
                Constant toConstant,
                Optional<Expression> newChildPredicate)
        {
            this.requiredPredicate = requiredPredicate;
            this.fromConstant = fromConstant;
            this.toConstant = toConstant;
            this.newChildPredicate = newChildPredicate;
        }

        @Override
        public Pattern<ProjectNode> getPattern()
        {
            return project()
                    .matching(node -> node.getAssignments().expressions().contains(fromConstant))
                    .with(source().matching(filter().matching(f -> f.getPredicate().equals(requiredPredicate)).capturedAs(CHILD)));
        }

        @Override
        public Result apply(ProjectNode node, Captures captures, Context context)
        {
            Assignments.Builder assignments = Assignments.builder();
            for (Map.Entry<Symbol, Expression> entry : node.getAssignments().entrySet()) {
                if (entry.getValue().equals(fromConstant)) {
                    assignments.put(entry.getKey(), toConstant);
                }
                else {
                    assignments.put(entry.getKey(), entry.getValue());
                }
            }
            PlanNode newSource = newChildPredicate
                    .<PlanNode>map(predicate -> new FilterNode(context.getIdAllocator().getNextId(), captures.get(CHILD).getSource(), predicate))
                    .orElse(node.getSource());
            return Result.ofPlanNode(new ProjectNode(context.getIdAllocator().getNextId(), newSource, assignments.build()));
        }
    }
}
