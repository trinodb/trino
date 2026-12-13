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
package io.trino.tests.product.hive;

import io.trino.testing.containers.environment.ProductTest;
import io.trino.testing.containers.environment.QueryResultAssert;
import io.trino.testing.containers.environment.RequiresEnvironment;
import io.trino.testing.services.junit.Flaky;
import io.trino.tests.product.TestGroup;
import org.junit.jupiter.api.Test;

import java.util.function.Consumer;

import static io.trino.testing.containers.environment.QueryResultAssert.assertThat;
import static io.trino.testing.containers.environment.Row.row;
import static io.trino.tests.product.utils.HadoopTestUtils.RETRYABLE_FAILURES_ISSUES;
import static io.trino.tests.product.utils.HadoopTestUtils.RETRYABLE_FAILURES_MATCH;

/**
 * Smoke tests for Hive view translation interoperability with Hive 3.
 */
@ProductTest
@RequiresEnvironment(HiveBasicEnvironment.class)
@TestGroup.HdfsNoImpersonation
class TestHiveViews
{
    @Test
    @Flaky(issue = RETRYABLE_FAILURES_ISSUES, match = RETRYABLE_FAILURES_MATCH)
    void testSelectOnHiveView(HiveBasicEnvironment env)
    {
        env.executeHiveUpdate("DROP VIEW IF EXISTS hive_test_view");
        try {
            env.executeHiveUpdate("CREATE VIEW hive_test_view AS SELECT n_nationkey, n_name, n_regionkey FROM nation");

            assertViewQuery(env, "SELECT * FROM hive_test_view", result -> result.hasRowsCount(25));
            assertViewQuery(env, "SELECT n_nationkey, n_name FROM hive_test_view WHERE n_nationkey < 2", result ->
                    result.containsOnly(
                            row(0L, "ALGERIA"),
                            row(1L, "ARGENTINA")));
        }
        finally {
            env.executeHiveUpdate("DROP VIEW IF EXISTS hive_test_view");
        }
    }

    @Test
    @Flaky(issue = RETRYABLE_FAILURES_ISSUES, match = RETRYABLE_FAILURES_MATCH)
    void testLateralViewExplode(HiveBasicEnvironment env)
    {
        env.executeTrinoUpdate("DROP TABLE IF EXISTS pageAds");
        env.executeHiveUpdate("DROP VIEW IF EXISTS hive_lateral_view");
        try {
            env.executeTrinoUpdate("CREATE TABLE pageAds(pageid, adid_list) WITH (format='TEXTFILE') AS " +
                    "VALUES " +
                    "  (VARCHAR 'two', ARRAY[11, 22]), " +
                    "  ('nothing', NULL), " +
                    "  ('one', ARRAY[42])");

            env.executeHiveUpdate("CREATE VIEW hive_lateral_view AS SELECT pageid, adid FROM pageAds LATERAL VIEW OUTER explode(adid_list) adTable AS adid");

            assertViewQuery(env, "SELECT * FROM hive_lateral_view", result ->
                    result.containsOnly(
                            row("two", 11),
                            row("two", 22),
                            row("one", 42),
                            row("nothing", null)));
        }
        finally {
            env.executeHiveUpdate("DROP VIEW IF EXISTS hive_lateral_view");
            env.executeTrinoUpdate("DROP TABLE IF EXISTS pageAds");
        }
    }

    @Test
    @Flaky(issue = RETRYABLE_FAILURES_ISSUES, match = RETRYABLE_FAILURES_MATCH)
    void testNestedAndCrossSchemaHiveViews(HiveBasicEnvironment env)
    {
        env.executeHiveUpdate("CREATE SCHEMA IF NOT EXISTS test_views_schema");
        env.executeHiveUpdate("DROP VIEW IF EXISTS test_views_schema.nested_view");
        env.executeHiveUpdate("DROP VIEW IF EXISTS default.base_view");
        try {
            env.executeHiveUpdate("CREATE VIEW default.base_view AS SELECT n_nationkey, n_name FROM default.nation WHERE n_nationkey < 3");
            env.executeHiveUpdate("CREATE VIEW test_views_schema.nested_view AS SELECT n_nationkey, n_name FROM default.base_view WHERE n_nationkey > 0");

            assertViewQuery(env, "SELECT * FROM test_views_schema.nested_view", result ->
                    result.containsOnly(
                            row(1L, "ARGENTINA"),
                            row(2L, "BRAZIL")));
        }
        finally {
            env.executeHiveUpdate("DROP VIEW IF EXISTS test_views_schema.nested_view");
            env.executeHiveUpdate("DROP VIEW IF EXISTS default.base_view");
            env.executeHiveUpdate("DROP SCHEMA IF EXISTS test_views_schema");
        }
    }

    private static void assertViewQuery(HiveBasicEnvironment env, String query, Consumer<QueryResultAssert> assertion)
    {
        assertion.accept(assertThat(env.executeTrino(query)));
        assertion.accept(assertThat(env.executeHive(query)));
    }
}
