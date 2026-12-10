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

import io.trino.Session;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.planner.assertions.BasePlanTest;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.SemiJoinNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.TopNRankingNode;
import io.trino.sql.planner.plan.WindowNode;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.Test;

import java.util.List;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.SystemSessionProperties.FUNCTION_PREIMAGES_ENABLED;
import static io.trino.execution.querystats.PlanOptimizersStatsCollector.createPlanOptimizersStatsCollector;
import static io.trino.execution.warnings.WarningCollector.NOOP;
import static io.trino.sql.planner.LogicalPlanner.Stage.OPTIMIZED_AND_VALIDATED;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static java.lang.Math.toIntExact;
import static org.assertj.core.api.Assertions.assertThat;

/// Rewrites that treat equal values as the same value keep away from collated strings: a filter
/// stays above the grouping or partitioning it could tell apart, a join key gets no dynamic filter
/// and lends no predicate to the other side, and a cast is not unwrapped. Each case has a
/// default-collation control the rewrite still applies to.
public class TestCollationGuardPlans
        extends BasePlanTest
{
    private static final String COLLATED = "(SELECT name COLLATE unicode_ci k, nationkey FROM nation)";
    private static final String PLAIN = "(SELECT name k, nationkey FROM nation)";

    @Test
    public void testFiltersStayAboveCollatedGroups()
    {
        String window = "SELECT * FROM (SELECT k, count(*) OVER (PARTITION BY k) c FROM %s) WHERE CAST(k AS varchar) = 'ALGERIA'";
        assertThat(filterAbove(window.formatted(COLLATED), WindowNode.class)).isTrue();
        assertThat(filterAbove(window.formatted(PLAIN), WindowNode.class)).isFalse();

        String ranking = "SELECT * FROM (SELECT k, row_number() OVER (PARTITION BY k ORDER BY nationkey) rn FROM %s) WHERE rn <= 1 AND CAST(k AS varchar) = 'ALGERIA'";
        assertThat(filterAbove(ranking.formatted(COLLATED), TopNRankingNode.class)).isTrue();
        assertThat(filterAbove(ranking.formatted(PLAIN), TopNRankingNode.class)).isFalse();

        String having = "SELECT k, count(*) FROM %s GROUP BY k HAVING CAST(k AS varchar) = 'ALGERIA'";
        assertThat(filterAbove(having.formatted(COLLATED), AggregationNode.class)).isTrue();
        assertThat(filterAbove(having.formatted(PLAIN), AggregationNode.class)).isFalse();
    }

    @Test
    public void testDynamicFiltersSkipOnlyCollatedKeys()
    {
        String regions = "(SELECT name %s k, regionkey FROM region)";
        String join = "SELECT n.nationkey FROM %s n JOIN %s r ON n.k = r.k";
        assertThat(dynamicFilters(join.formatted(COLLATED, regions.formatted("COLLATE unicode_ci")))).isEqualTo(0);
        assertThat(dynamicFilters(join.formatted(PLAIN, regions.formatted("")))).isEqualTo(1);
        // in a mixed-key join the ordinary key still gets one
        assertThat(dynamicFilters(join.formatted(COLLATED, regions.formatted("COLLATE unicode_ci")) + " AND n.nationkey = r.regionkey")).isEqualTo(1);

        // and an IN subquery, however it is planned
        String semiJoin = "SELECT nationkey FROM %s WHERE k IN (SELECT name %s FROM region)";
        assertThat(dynamicFilters(semiJoin.formatted(COLLATED, "COLLATE unicode_ci"))).isEqualTo(0);
        assertThat(dynamicFilters(semiJoin.formatted(PLAIN, ""))).isEqualTo(1);
    }

    @Test
    public void testPredicatesAreNotCopiedAcrossCollatedJoinKeys()
    {
        // a predicate on one spelling does not hold for the equal strings of the other side
        String join = "SELECT n.nationkey FROM %1$s n JOIN %1$s r ON n.k = r.k WHERE CAST(n.k AS varchar) = 'ALGERIA'";
        assertThat(restrictedJoinSides(join.formatted(COLLATED))).isEqualTo(1);
        assertThat(restrictedJoinSides(join.formatted(PLAIN))).isEqualTo(2);
        // nor for a key that contains a collated string
        String rows = "(SELECT ROW(name COLLATE unicode_ci) k, nationkey FROM nation)";
        assertThat(restrictedJoinSides("SELECT n.nationkey FROM %1$s n JOIN %1$s r ON n.k = r.k WHERE CAST(n.k[1] AS varchar) = 'ALGERIA'".formatted(rows))).isEqualTo(1);
    }

    @Test
    public void testCastsOfCollatedStringsAreNotUnwrapped()
    {
        // under either preimage setting a cast that changes the collation stays in the comparison
        for (String enabled : List.of("true", "false")) {
            Session session = Session.builder(getPlanTester().getDefaultSession())
                    .setSystemProperty(FUNCTION_PREIMAGES_ENABLED, enabled)
                    .build();
            String sql = "SELECT nationkey FROM %s WHERE CAST(k AS varchar(30)) = 'ALGERIA'";
            assertThat(filtersWithCast(session, sql.formatted(COLLATED))).as(enabled).isTrue();
            assertThat(filtersWithCast(session, sql.formatted(PLAIN))).as(enabled).isFalse();
        }
    }

    // whether a filter that tests a value of k is above a node of the type, rather than below it
    private boolean filterAbove(@Language("SQL") String sql, Class<? extends PlanNode> nodeType)
    {
        return searchFrom(plan(sql).getRoot())
                .where(FilterNode.class::isInstance)
                .findAll().stream()
                .anyMatch(filter -> searchFrom(filter).where(nodeType::isInstance).matches());
    }

    // the dynamic filters of the joins and semi-joins of the plan
    private int dynamicFilters(@Language("SQL") String sql)
    {
        PlanNode root = plan(sql).getRoot();
        int joins = searchFrom(root).where(JoinNode.class::isInstance).findAll().stream()
                .mapToInt(join -> ((JoinNode) join).getDynamicFilters().size())
                .sum();
        long semiJoins = searchFrom(root).where(SemiJoinNode.class::isInstance).findAll().stream()
                .filter(semiJoin -> ((SemiJoinNode) semiJoin).getDynamicFilterId().isPresent())
                .count();
        return joins + toIntExact(semiJoins);
    }

    // the number of sides of the join restricted by the predicate's constant, in a filter or a
    // scan constraint; the optimizer may put the filtered side on either side
    private int restrictedJoinSides(@Language("SQL") String sql)
    {
        PlanNode root = plan(sql).getRoot();
        PlanNode join = searchFrom(root).where(JoinNode.class::isInstance).findOnlyElement();
        return toIntExact(join.getSources().stream().filter(TestCollationGuardPlans::restricted).count());
    }

    private static boolean restricted(PlanNode side)
    {
        return searchFrom(side).where(FilterNode.class::isInstance).findAll().stream()
                .anyMatch(filter -> containsConstant(((FilterNode) filter).getPredicate(), utf8Slice("ALGERIA")))
                || searchFrom(side).where(TableScanNode.class::isInstance).findAll().stream()
                .anyMatch(scan -> !((TableScanNode) scan).getEnforcedConstraint().isAll());
    }

    private static boolean containsConstant(Expression expression, Object value)
    {
        return (expression instanceof Constant constant && value.equals(constant.value()))
                || expression.children().stream().anyMatch(child -> containsConstant(child, value));
    }

    private boolean filtersWithCast(Session session, @Language("SQL") String sql)
    {
        Plan plan = getPlanTester().inTransaction(session, transactionSession ->
                getPlanTester().createPlan(transactionSession, sql, getPlanTester().getPlanOptimizers(true), OPTIMIZED_AND_VALIDATED, NOOP, createPlanOptimizersStatsCollector()));
        return searchFrom(plan.getRoot())
                .where(FilterNode.class::isInstance)
                .findAll().stream()
                .anyMatch(filter -> containsCast(((FilterNode) filter).getPredicate()));
    }

    private static boolean containsCast(Expression expression)
    {
        return expression instanceof Cast || expression.children().stream().anyMatch(TestCollationGuardPlans::containsCast);
    }
}
