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

import io.trino.Session;
import io.trino.sql.planner.Plan;
import io.trino.sql.planner.plan.IndexJoinNode;
import io.trino.testing.QueryRunner;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.Test;

import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static io.trino.sql.planner.v2.V2OptimizerSessionProperties.V2_OPTIMIZER_ENABLED;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests that the V2 optimizer leaves a query to the default optimizer if that one uses an index.
 */
final class TestOptimizerV2QueriesIndexed
        extends TestDistributedQueriesIndexed
{
    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        return createQueryRunner(true);
    }

    /**
     * The default optimizer must not replace the column that a subquery returns by the same column of the outer query, which
     * is not null for a row without a match.
     */
    @Test
    void testOuterColumnInSubquery()
    {
        assertQuery(
                getSession(),
                """
                SELECT t.k, (SELECT t.k FROM UNNEST(t.a)), orders.custkey IS NOT NULL
                FROM (VALUES (BIGINT '1', ARRAY['x']), (2, ARRAY[])) t (k, a) JOIN orders ON t.k = orders.orderkey
                """,
                "VALUES (1, 1, true), (2, NULL, true)",
                plan -> assertThat(hasIndexJoin(plan)).isTrue());
    }

    @Override
    protected void assertQuery(@Language("SQL") String sql)
    {
        assertQuery(sql, sql);
    }

    @Override
    protected void assertQuery(@Language("SQL") String actual, @Language("SQL") String expected)
    {
        Session defaultOptimizer = Session.builder(getSession())
                .setSystemProperty(V2_OPTIMIZER_ENABLED, "false")
                .build();
        Plan defaultPlan = getQueryRunner().inTransaction(defaultOptimizer, session -> getQueryRunner().createPlan(session, actual));
        // The V2 optimizer has no index joins of its own
        assertQuery(getSession(), actual, expected, plan -> assertThat(hasIndexJoin(plan)).isEqualTo(hasIndexJoin(defaultPlan)));
    }

    private static boolean hasIndexJoin(Plan plan)
    {
        return searchFrom(plan.getRoot())
                .whereIsInstanceOfAny(IndexJoinNode.class)
                .matches();
    }
}
