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
package io.trino.sql.query;

import com.google.common.collect.ImmutableMap;
import io.trino.Session;
import io.trino.plugin.tpch.TpchPlugin;
import io.trino.sql.planner.Plan;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.testing.QueryRunner;
import io.trino.testing.StandaloneQueryRunner;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import static io.trino.SystemSessionProperties.FUSE_GLOBAL_AGGREGATIONS_ENABLED;
import static io.trino.plugin.tpch.TpchMetadata.TINY_SCHEMA_NAME;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static io.trino.testing.TestingHandles.TEST_CATALOG_NAME;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestFuseGlobalAggregations
{
    private final QueryAssertions assertions;
    private final Session fuseSession;

    public TestFuseGlobalAggregations()
    {
        Session session = testSessionBuilder()
                .setCatalog(TEST_CATALOG_NAME)
                .setSchema(TINY_SCHEMA_NAME)
                .setSystemProperty(FUSE_GLOBAL_AGGREGATIONS_ENABLED, "false")
                .build();

        QueryRunner runner = new StandaloneQueryRunner(session);
        runner.installPlugin(new TpchPlugin());
        runner.createCatalog(TEST_CATALOG_NAME, "tpch", ImmutableMap.of("tpch.splits-per-node", "1"));

        assertions = new QueryAssertions(runner);
        fuseSession = Session.builder(session)
                .setSystemProperty(FUSE_GLOBAL_AGGREGATIONS_ENABLED, "true")
                .build();
    }

    @AfterAll
    public void teardown()
    {
        assertions.close();
    }

    @Test
    public void testEmptyBranch()
    {
        assertFused(
                """
                SELECT
                    (SELECT count(*) FROM orders WHERE orderkey < 0),
                    (SELECT sum(orderkey) FROM orders WHERE orderkey < 0),
                    (SELECT count(orderkey) FROM orders WHERE orderkey < 100)
                """);
    }

    @Test
    public void testOverlappingFiltersWithDistinct()
    {
        assertFused(
                """
                SELECT a.*, b.*
                FROM (
                    SELECT count(DISTINCT custkey), avg(custkey), count(custkey)
                    FROM orders
                    WHERE orderkey BETWEEN 1 AND 3000) a,
                (
                    SELECT count(DISTINCT custkey), avg(custkey), count(DISTINCT custkey) FILTER (WHERE custkey % 2 = 0)
                    FROM orders
                    WHERE orderkey BETWEEN 2000 AND 5000) b
                """);
    }

    @Test
    public void testExpressionFailingForOtherBranch()
    {
        // the division fails for a row that only the second branch reads
        assertFused(
                """
                SELECT
                    (SELECT sum(100 / (orderkey - 1)) FROM orders WHERE orderkey BETWEEN 2 AND 10),
                    (SELECT sum(orderkey) FROM orders WHERE orderkey <= 5)
                """);

        // the condition of the first branch is NULL for the row that its aggregation filter fails for
        assertFused(
                """
                SELECT
                    (SELECT sum(orderkey) FILTER (WHERE 10 / (orderkey - 3) > 0) + count(orderkey) FROM orders WHERE nullif(orderkey, 3) < 10),
                    (SELECT sum(orderkey) FROM orders WHERE nullif(orderkey, 5) < 20)
                """);

        // the cast fails for a value that the filter of the first branch removes
        assertFused(
                """
                SELECT
                    (SELECT max(CAST(CAST(orderkey AS decimal(38,0)) AS decimal(38,37))) FROM orders WHERE orderkey < 10),
                    (SELECT sum(orderkey) FROM orders WHERE orderkey < 100)
                """);
    }

    @Test
    public void testUnfilteredBranch()
    {
        assertFused(
                """
                SELECT
                    (SELECT max(orderkey) FROM orders),
                    (SELECT max(orderkey) FROM orders WHERE orderkey < 100),
                    (SELECT reduce_agg(orderkey, BIGINT '0', (a, b) -> a + b, (a, b) -> a + b) FROM orders WHERE orderkey < 50),
                    (SELECT count(*) + min(orderkey) FROM orders)
                """);
    }

    private void assertFused(@Language("SQL") String query)
    {
        Plan plan = assertions.getQueryRunner().executeWithPlan(fuseSession, query).queryPlan().orElseThrow();
        assertThat(searchFrom(plan.getRoot()).whereIsInstanceOfAny(TableScanNode.class).count()).isEqualTo(1);

        assertThat(assertions.query(fuseSession, query))
                .matches(assertions.getDefaultSession(), query);
    }
}
