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
import com.google.common.collect.ImmutableSet;
import com.google.common.graph.Traverser;
import io.airlift.units.DataSize;
import io.trino.Session;
import io.trino.sql.PlannerContext;
import io.trino.sql.planner.PlanFragment;
import io.trino.sql.planner.SubPlan;
import io.trino.sql.planner.assertions.BasePlanTest;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.JoinNode.DistributionType;
import io.trino.sql.planner.plan.PlanFragmentId;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.RemoteSourceNode;
import io.trino.sql.planner.plan.SemiJoinNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.sanity.ValidateDependenciesChecker;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.execution.TestingV2Tasks.v2SessionPropertyManager;
import static io.trino.spi.NodeVersion.UNKNOWN;
import static io.trino.sql.planner.LogicalPlanner.Stage.OPTIMIZED_AND_VALIDATED;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static io.trino.sql.planner.plan.JoinNode.DistributionType.PARTITIONED;
import static io.trino.sql.planner.plan.JoinNode.DistributionType.REPLICATED;
import static io.trino.sql.planner.planprinter.PlanPrinter.textDistributedPlan;
import static io.trino.testing.TestingHandles.TEST_CATALOG_NAME;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static java.util.function.Function.identity;
import static org.assertj.core.api.Assertions.assertThat;

final class TestAdaptiveJoinPlan
        extends BasePlanTest
{
    // Small enough that the estimates of all build sides except nation and region are above a quarter of it
    private static final String BROADCAST_LIMIT = "1kB";
    private static final Session ADAPTIVE = testSessionBuilder(v2SessionPropertyManager())
            .setCatalog(TEST_CATALOG_NAME)
            .setSchema("tiny")
            .setSystemProperty("task_concurrency", "4")
            .setSystemProperty("spill_enabled", "true")
            .setSystemProperty("join_partitioned_build_min_row_count", "0")
            .setSystemProperty("v2_adaptive_join_enabled", "true")
            .setSystemProperty("join_max_broadcast_table_size", BROADCAST_LIMIT)
            .build();

    @Test
    void testOtherDistributionMatchesOptimizer()
    {
        Map<String, String> queries = ImmutableMap.of(
                "inner", "SELECT c.name, s.name FROM customer c JOIN supplier s ON c.nationkey = s.nationkey",
                "left", "SELECT c.name, s.name FROM customer c LEFT JOIN supplier s ON c.nationkey = s.nationkey AND c.custkey = s.suppkey AND c.acctbal > s.acctbal",
                "semi", "SELECT name, nationkey IN (SELECT nationkey FROM supplier WHERE acctbal > 0) FROM customer",
                "partial aggregation above", "SELECT c.mktsegment, sum(s.acctbal) FROM customer c JOIN supplier s ON c.nationkey = s.nationkey GROUP BY c.mktsegment",
                "partial aggregation in the probe", "SELECT s.nationkey, sum(c.acctbal) FROM customer c JOIN supplier s ON c.nationkey = s.suppkey GROUP BY s.nationkey",
                "broadcast join in the probe", "SELECT c.name, c.comment, s.name FROM (SELECT * FROM customer CROSS JOIN (SELECT comment FROM region) r (region_comment)) c JOIN supplier s ON c.nationkey = s.nationkey",
                "broadcast join above", "SELECT c.name, s.name, r.name FROM customer c JOIN supplier s ON c.nationkey = s.nationkey CROSS JOIN region r");
        queries.forEach((name, sql) -> {
            SubPlan partitioned = plan(sql, PARTITIONED);
            SubPlan broadcast = plan(sql, REPLICATED);

            AdaptiveJoinPlan promotion = AdaptiveJoinPlan.create(ADAPTIVE, partitioned).orElseThrow();
            assertThat(promotion.plannedDistribution()).describedAs(name).isEqualTo(PARTITIONED);
            assertThat(promotion.partitionedPlan()).describedAs(name).isSameAs(partitioned);
            assertThat(describe(promotion.broadcastPlan())).describedAs(name).isEqualTo(describe(broadcast));
            assertConsistent(promotion);

            AdaptiveJoinPlan fallback = AdaptiveJoinPlan.create(ADAPTIVE, broadcast).orElseThrow();
            assertThat(fallback.plannedDistribution()).describedAs(name).isEqualTo(REPLICATED);
            assertThat(fallback.broadcastPlan()).describedAs(name).isSameAs(broadcast);
            assertThat(describe(fallback.partitionedPlan())).describedAs(name).isEqualTo(describe(partitioned));
            assertConsistent(fallback);
        });
    }

    @Test
    void testBroadcastLimit()
    {
        @Language("SQL") String sql = "SELECT c.name, s.name FROM customer c JOIN supplier s ON c.nationkey = s.nationkey";
        assertThat(AdaptiveJoinPlan.create(ADAPTIVE, plan(sql, PARTITIONED)).orElseThrow().broadcastLimit()).isEqualTo(DataSize.valueOf(BROADCAST_LIMIT));
        assertThat(AdaptiveJoinPlan.create(ADAPTIVE, plan(sql, REPLICATED)).orElseThrow().broadcastLimit()).isEqualTo(DataSize.valueOf(BROADCAST_LIMIT));

        Session largeBroadcasts = with("join_max_broadcast_table_size", "100MB");
        assertThat(AdaptiveJoinPlan.create(largeBroadcasts, plan(sql, PARTITIONED)).orElseThrow().broadcastLimit()).isEqualTo(DataSize.valueOf("32MB"));
        assertThat(AdaptiveJoinPlan.create(largeBroadcasts, plan(sql, REPLICATED))).describedAs("build is known to be small").isEmpty();
    }

    @Test
    void testLargestProbe()
    {
        for (DistributionType distribution : DistributionType.values()) {
            SubPlan plan = plan(
                    """
                    SELECT s.name, c.name FROM supplier s JOIN customer c ON s.nationkey = c.nationkey
                    UNION ALL
                    SELECT p.name, c.name FROM part p JOIN customer c ON p.size = c.nationkey
                    UNION ALL
                    SELECT s.name, c.name FROM supplier s JOIN customer c ON s.suppkey = c.custkey
                    """,
                    distribution);
            AdaptiveJoinPlan adaptive = AdaptiveJoinPlan.create(ADAPTIVE, plan).orElseThrow();
            assertThat(describe(new SubPlan(fragment(adaptive.partitionedPlan(), adaptive.probeFragmentId()), ImmutableList.of()))).contains("table = test_catalog:tiny:part,");
        }
    }

    @Test
    void testIneligible()
    {
        @Language("SQL") String join = "SELECT c.name, s.name FROM customer c JOIN supplier s ON c.nationkey = s.nationkey";
        Map<String, Session> sessions = ImmutableMap.of(
                "adaptive join is off", with("v2_adaptive_join_enabled", "false"),
                "V2 is off", with("v2_execution_enabled", "false"),
                "query retries", with("retry_policy", "QUERY"),
                "distribution is forced", with("join_distribution_type", "PARTITIONED"));
        sessions.forEach((name, session) -> assertThat(AdaptiveJoinPlan.create(session, plan(join, PARTITIONED))).describedAs(name).isEmpty());

        Session manyOutputTasks = Session.builder(planningSession(PARTITIONED))
                .setSystemProperty("force_single_node_output", "false")
                .build();
        assertThat(AdaptiveJoinPlan.create(ADAPTIVE, plan(join, manyOutputTasks))).describedAs("join stage returns the result").isEmpty();

        Map<String, String> partitioned = ImmutableMap.<String, String>builder()
                .put("right join", "SELECT c.name, s.name FROM customer c RIGHT JOIN supplier s ON c.nationkey = s.nationkey")
                .put("full join", "SELECT c.name, s.name FROM customer c FULL JOIN supplier s ON c.nationkey = s.nationkey")
                .put("grouping by the join key", "SELECT c.nationkey, count(*) FROM customer c JOIN supplier s ON c.nationkey = s.nationkey GROUP BY c.nationkey")
                .put("second join on the join key", "SELECT c.name, s.name, p.name FROM customer c JOIN supplier s ON c.nationkey = s.nationkey JOIN part p ON c.nationkey = p.size")
                .put("probe is not a scan", "SELECT c.custkey, s.name FROM (SELECT custkey, count(*) orders FROM orders GROUP BY custkey) c JOIN supplier s ON c.orders = s.suppkey")
                .put("two probe scans", "SELECT c.name, s.name FROM (SELECT name, nationkey FROM customer UNION ALL SELECT name, size FROM part) c (name, nationkey) JOIN supplier s ON c.nationkey = s.nationkey")
                .put("two build stages", "SELECT c.name, s.name FROM customer c JOIN (SELECT name, nationkey FROM supplier UNION ALL SELECT name, size FROM part) s (name, nationkey) ON c.nationkey = s.nationkey")
                .put("bucketed probe scan", "SELECT o.orderkey, s.name FROM orders o JOIN supplier s ON o.custkey = s.suppkey")
                .put("probe is on one node", "SELECT c.name, s.name FROM (SELECT * FROM customer LIMIT 10) c JOIN supplier s ON c.nationkey = s.nationkey")
                .buildOrThrow();
        partitioned.forEach((name, sql) -> assertThat(AdaptiveJoinPlan.create(ADAPTIVE, plan(sql, PARTITIONED))).describedAs(name).isEmpty());

        Map<String, String> broadcast = ImmutableMap.of(
                "no join key", "SELECT c.name, s.name FROM customer c LEFT JOIN supplier s ON c.nationkey > s.nationkey",
                "build waits for a filter of the join stage", "SELECT c.name, s.name FROM customer c JOIN supplier s ON c.nationkey = s.nationkey JOIN nation n ON c.nationkey = n.nationkey",
                "build needs the stock engine", "SELECT p.name, s.name FROM part p JOIN (SELECT s.suppkey, c.name FROM customer c RIGHT JOIN supplier s ON to_utf8(c.phone) = to_utf8(s.phone)) s ON p.partkey = s.suppkey",
                "bucketed probe scan", "SELECT o.orderkey, s.name FROM orders o JOIN supplier s ON o.custkey = s.suppkey");
        broadcast.forEach((name, sql) -> assertThat(AdaptiveJoinPlan.create(ADAPTIVE, plan(sql, REPLICATED))).describedAs(name).isEmpty());
    }

    @Test
    void testSharedFragments()
    {
        Session sharing = Session.builder(planningSession(PARTITIONED))
                .setSystemProperty("share_common_fragments", "true")
                .setSystemProperty("enable_dynamic_filtering", "false")
                .build();
        @Language("SQL") String build = "WITH s AS (SELECT name, nationkey FROM supplier) " +
                "SELECT p.name, s.name FROM part p JOIN s ON p.size = s.nationkey UNION ALL SELECT c.name, s.name FROM customer c JOIN s ON c.nationkey = s.nationkey";
        Map<String, String> ineligible = ImmutableMap.of(
                "build", build,
                "probe", "WITH c AS (SELECT name, nationkey FROM customer) " +
                        "SELECT c.name, s.name FROM c JOIN supplier s ON c.nationkey = s.nationkey UNION ALL SELECT c.name, p.name FROM c JOIN part p ON c.nationkey = p.size",
                "join", "WITH j AS (SELECT c.custkey, s.name FROM customer c JOIN supplier s ON c.nationkey = s.nationkey) SELECT a.name, b.name FROM j a JOIN j b ON a.custkey = b.custkey",
                "child of the probe", "SELECT c.name, s.name FROM (SELECT c.name, c.nationkey, r.comment FROM customer c CROSS JOIN region r) c JOIN supplier s ON c.nationkey = s.nationkey AND c.comment = s.comment " +
                        "UNION ALL SELECT p.name, r.comment FROM part p CROSS JOIN region r");
        ineligible.forEach((name, sql) -> {
            SubPlan plan = plan(sql, sharing);
            assertThat(hasSharedFragment(plan)).describedAs(name).isTrue();
            assertThat(AdaptiveJoinPlan.create(ADAPTIVE, plan)).describedAs(name).isEmpty();
        });

        // The join with the largest probe side has a shared build side
        AdaptiveJoinPlan next = AdaptiveJoinPlan.create(ADAPTIVE, plan(build + " UNION ALL SELECT s.name, c.name FROM supplier s JOIN customer c ON s.suppkey = c.custkey", sharing)).orElseThrow();
        assertThat(describe(new SubPlan(fragment(next.partitionedPlan(), next.probeFragmentId()), ImmutableList.of()))).contains("table = test_catalog:tiny:supplier]");
        assertConsistent(next);

        SubPlan belowBuild = plan(
                """
                WITH p AS (SELECT partkey, size, name FROM part)
                SELECT c.name, b.name
                FROM customer c
                JOIN (SELECT p1.size, p2.name FROM p p1 JOIN p p2 ON p1.partkey = p2.partkey) b ON c.nationkey = b.size
                UNION ALL
                SELECT s.name, p.name FROM supplier s RIGHT JOIN p ON s.suppkey = p.partkey
                """,
                sharing);
        assertThat(hasSharedFragment(belowBuild)).isTrue();
        assertConsistent(AdaptiveJoinPlan.create(ADAPTIVE, belowBuild).orElseThrow());
    }

    private static boolean hasSharedFragment(SubPlan plan)
    {
        List<PlanFragmentId> sources = plan.getAllFragments().stream()
                .flatMap(fragment -> fragment.getRemoteSourceNodes().stream())
                .flatMap(source -> source.getSourceFragmentIds().stream())
                .toList();
        return ImmutableSet.copyOf(sources).size() < sources.size();
    }

    private static void assertConsistent(AdaptiveJoinPlan plan)
    {
        List<PlanFragmentId> changed = ImmutableList.of(plan.buildFragmentId(), plan.joinFragmentId(), plan.probeFragmentId());
        Map<PlanFragmentId, PlanFragment> partitioned = fragments(plan.partitionedPlan());
        Map<PlanFragmentId, PlanFragment> broadcast = fragments(plan.broadcastPlan());
        assertThat(partitioned).containsKeys(plan.buildFragmentId(), plan.joinFragmentId(), plan.probeFragmentId());
        assertThat(broadcast).containsKeys(plan.buildFragmentId(), plan.joinFragmentId()).doesNotContainKey(plan.probeFragmentId()).hasSize(partitioned.size() - 1);
        broadcast.forEach((id, fragment) -> {
            if (!changed.contains(id)) {
                assertThat(partitioned.get(id)).isSameAs(fragment);
            }
        });
        for (SubPlan form : ImmutableList.of(plan.partitionedPlan(), plan.broadcastPlan())) {
            form.sanityCheck();
            assertThat(Traverser.forGraph(SubPlan::getChildren).depthFirstPreOrder(form)).describedAs("one stage for each fragment").hasSameSizeAs(form.getAllFragments());
            assertThat(form.getAllFragments().stream().flatMap(fragment -> nodeIds(fragment).stream())).doesNotHaveDuplicates();
            for (PlanFragment fragment : form.getAllFragments()) {
                ValidateDependenciesChecker.validate(fragment.getRoot());
                assertThat(fragment.getStatsAndCosts().getStats()).containsOnlyKeys(nodeIds(fragment));
                assertThat(fragment.getPartitionedSources()).isEqualTo(searchFrom(fragment.getRoot()).whereIsInstanceOfAny(TableScanNode.class).findAll().stream().map(PlanNode::getId).toList());
            }
            PlanNode join = getOnlyElement(searchFrom(fragment(form, plan.joinFragmentId()).getRoot()).where(node -> node.getId().equals(plan.joinId())).findAll());
            DistributionType distribution = form == plan.partitionedPlan() ? PARTITIONED : REPLICATED;
            assertThat(join instanceof JoinNode node ? node.getDistributionType().map(Enum::name) : ((SemiJoinNode) join).getDistributionType().map(Enum::name)).contains(distribution.name());
        }
    }

    private static List<PlanNodeId> nodeIds(PlanFragment fragment)
    {
        return searchFrom(fragment.getRoot()).findAll().stream()
                .map(PlanNode::getId)
                .collect(toImmutableList());
    }

    private static Map<PlanFragmentId, PlanFragment> fragments(SubPlan plan)
    {
        return plan.getAllFragments().stream().collect(toImmutableMap(PlanFragment::getId, identity()));
    }

    private static PlanFragment fragment(SubPlan plan, PlanFragmentId id)
    {
        return fragments(plan).get(id);
    }

    // Everything that decides how the plan runs, without the ids, which differ between two plans of a query
    private String describe(SubPlan plan)
    {
        List<String> ids = plan.getAllFragments().stream().map(fragment -> fragment.getId().toString()).collect(toImmutableList());
        String text = Pattern.compile("(Fragment |sourceFragmentIds = \\[)(\\d+)").matcher(textPlan(plan))
                .replaceAll(match -> match.group(1) + ids.indexOf(match.group(2)))
                .replaceAll("df_\\d+", "df")
                .replaceAll("(?m)^.*Estimates:.*\n", "");
        StringBuilder result = new StringBuilder(text);
        for (PlanFragment fragment : plan.getAllFragments()) {
            result.append(fragment.getPartitionCount()).append(fragment.getOutputPartitioningScheme().getPartitionCount());
            for (PlanNode node : searchFrom(fragment.getRoot()).findAll()) {
                if (node instanceof JoinNode join) {
                    result.append(" spillable ").append(join.isSpillable());
                }
                if (node instanceof RemoteSourceNode source) {
                    result.append(' ').append(source.getExchangeType());
                }
            }
            result.append('\n');
        }
        return result.toString();
    }

    private String textPlan(SubPlan plan)
    {
        PlannerContext context = getPlanTester().getPlannerContext();
        return getPlanTester().inTransaction(session -> {
            // Registers the catalog for the transaction
            context.getMetadata().getCatalogHandle(session, TEST_CATALOG_NAME);
            return textDistributedPlan(plan, context.getMetadata(), context.getFunctionManager(), session, false, UNKNOWN);
        });
    }

    private SubPlan plan(@Language("SQL") String sql, DistributionType distribution)
    {
        return plan(sql, planningSession(distribution));
    }

    private SubPlan plan(@Language("SQL") String sql, Session session)
    {
        return subplan(sql, OPTIMIZED_AND_VALIDATED, false, session);
    }

    // The tables are too small to make the optimizer choose, so the tests choose for it
    private static Session planningSession(DistributionType distribution)
    {
        return Session.builder(ADAPTIVE)
                .setSystemProperty("join_distribution_type", distribution == PARTITIONED ? "PARTITIONED" : "BROADCAST")
                .setSystemProperty("join_reordering_strategy", "NONE")
                .setSystemProperty("collect_plan_statistics_for_all_queries", "true")
                // Otherwise the stage of a join without further operations returns the result
                .setSystemProperty("force_single_node_output", "true")
                .build();
    }

    private static Session with(String property, String value)
    {
        return Session.builder(ADAPTIVE).setSystemProperty(property, value).build();
    }
}
