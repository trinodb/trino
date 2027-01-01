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
package io.trino.tests;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.Session;
import io.trino.execution.querystats.PlanOptimizersStatsCollector;
import io.trino.execution.warnings.WarningCollector;
import io.trino.plugin.tpch.TpchMetadata;
import io.trino.sql.planner.Plan;
import io.trino.sql.planner.assertions.BasePlanTest;
import io.trino.sql.planner.plan.IndexJoinNode;
import io.trino.testing.PlanTester;
import io.trino.testing.tpch.IndexedTpchConnectorFactory;
import io.trino.testing.tpch.TpchIndexSpec;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.execution.querystats.PlanOptimizersStatsCollector.createPlanOptimizersStatsCollector;
import static io.trino.plugin.tpch.TpchMetadata.TINY_SCHEMA_NAME;
import static io.trino.sql.planner.LogicalPlanner.Stage.OPTIMIZED_AND_VALIDATED;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static io.trino.sql.planner.v2.V2OptimizerSessionProperties.V2_OPTIMIZER_ENABLED;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static org.assertj.core.api.Assertions.assertThat;

public class TestIndexJoinPlans
        extends BasePlanTest
{
    private static final String CATALOG = "tpch_indexed";

    private static final TpchIndexSpec INDEX_SPEC = new TpchIndexSpec.Builder()
            .addIndex("orders", TpchMetadata.TINY_SCALE_FACTOR, ImmutableSet.of("orderkey"))
            .build();

    @Override
    protected PlanTester createPlanTester()
    {
        Session session = testSessionBuilder()
                .setCatalog(CATALOG)
                .setSchema(TINY_SCHEMA_NAME)
                .build();

        PlanTester planTester = PlanTester.create(session);
        planTester.createCatalog(CATALOG, new IndexedTpchConnectorFactory(INDEX_SPEC, 1), ImmutableMap.of());
        return planTester;
    }

    @Test
    public void testIndexJoinOverDeterministicFilter()
    {
        assertThat(hasIndexJoin(
                """
                SELECT *
                FROM (SELECT orderkey FROM lineitem WHERE partkey % 8 = 0) l
                JOIN (SELECT * FROM orders WHERE custkey % 2 = 0) o
                  ON l.orderkey = o.orderkey
                """))
                .isTrue();
    }

    @Test
    public void testIndexJoinOverDeterministicProjection()
    {
        assertThat(hasIndexJoin(
                """
                SELECT *
                FROM (SELECT orderkey FROM lineitem WHERE partkey % 8 = 0) l
                JOIN (SELECT orderkey, custkey % 2 AS parity FROM orders) o
                  ON l.orderkey = o.orderkey
                """))
                .isTrue();
    }

    @Test
    public void testNoIndexJoinOverNondeterministicFilter()
    {
        assertThat(hasIndexJoin(
                """
                SELECT *
                FROM (SELECT orderkey FROM lineitem WHERE partkey % 8 = 0) l
                JOIN (SELECT * FROM orders WHERE random() < 0.5) o
                  ON l.orderkey = o.orderkey
                """))
                .isFalse();
    }

    @Test
    public void testNoIndexJoinOverNondeterministicProjection()
    {
        assertThat(hasIndexJoin(
                """
                SELECT *
                FROM (SELECT orderkey FROM lineitem WHERE partkey % 8 = 0) l
                JOIN (SELECT orderkey, random() AS r FROM orders) o
                  ON l.orderkey = o.orderkey
                """))
                .isFalse();
    }

    @Test
    public void testIndexJoinWithSubquery()
    {
        assertThat(hasIndexJoin("SELECT * FROM lineitem WHERE EXISTS (SELECT 1 FROM orders WHERE orders.orderkey = lineitem.orderkey AND custkey <> partkey)")).isTrue();
        assertThat(hasIndexJoin("SELECT * FROM lineitem WHERE NOT EXISTS (SELECT 1 FROM orders WHERE orders.orderkey = lineitem.orderkey)")).isTrue();
        assertThat(hasIndexJoin("SELECT partkey, (SELECT orderdate FROM orders WHERE orders.orderkey = lineitem.orderkey) FROM lineitem")).isTrue();
        assertThat(hasIndexJoin("SELECT * FROM lineitem WHERE orderkey NOT IN (SELECT orderkey FROM orders)")).isFalse();
        // The limit numbers the rows like the check for a single row above does, but the default optimizer uses no index for it
        assertThat(hasIndexJoin("SELECT * FROM lineitem CROSS JOIN LATERAL (SELECT orderdate FROM orders WHERE orders.orderkey = lineitem.orderkey LIMIT 2)")).isFalse();
    }

    @Test
    public void testV2OptimizerFallback()
    {
        @Language("SQL") String query =
                """
                SELECT custkey
                FROM lineitem JOIN orders ON lineitem.orderkey = orders.orderkey
                WHERE partkey IN (SELECT partkey FROM part)
                INTERSECT SELECT custkey FROM customer
                """;
        PlanOptimizersStatsCollector statistics = createPlanOptimizersStatsCollector();
        assertThat(nodeTypes(planWithV2Optimizer(query, statistics)))
                .contains(IndexJoinNode.class)
                .isEqualTo(nodeTypes(plan(query, OPTIMIZED_AND_VALIDATED, false)));
        assertThat(statistics.getV2OptimizerFallbackReason()).hasValue("Index join");
        assertThat(statistics.getV2OptimizerStatistics()).isEmpty();
    }

    private static List<Class<?>> nodeTypes(Plan plan)
    {
        return searchFrom(plan.getRoot()).findAll().stream()
                .map(Object::getClass)
                .collect(toImmutableList());
    }

    private boolean hasIndexJoin(@Language("SQL") String sql)
    {
        boolean hasIndexJoin = searchFrom(plan(sql).getRoot())
                .whereIsInstanceOfAny(IndexJoinNode.class)
                .matches();
        // The V2 optimizer has no index joins, so it leaves exactly these queries to the default optimizer
        PlanOptimizersStatsCollector statistics = createPlanOptimizersStatsCollector();
        planWithV2Optimizer(sql, statistics);
        assertThat(statistics.getV2OptimizerFallbackReason()).isEqualTo(hasIndexJoin ? Optional.of("Index join") : Optional.empty());
        return hasIndexJoin;
    }

    private Plan planWithV2Optimizer(@Language("SQL") String sql, PlanOptimizersStatsCollector statistics)
    {
        PlanTester planTester = getPlanTester();
        Session session = Session.builder(planTester.getDefaultSession())
                .setSystemProperty(V2_OPTIMIZER_ENABLED, "true")
                .build();
        return planTester.inTransaction(session, transactionSession -> planTester.createPlan(
                transactionSession,
                sql,
                planTester.getPlanOptimizersFactory(false).getPlanOptimizers(transactionSession),
                OPTIMIZED_AND_VALIDATED,
                WarningCollector.NOOP,
                statistics));
    }
}
