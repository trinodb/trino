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
import io.trino.testing.containers.environment.RequiresEnvironment;
import io.trino.testing.services.junit.Flaky;
import io.trino.tests.product.TestGroup;
import org.junit.jupiter.api.Test;

import static io.trino.testing.containers.environment.QueryResultAssert.assertThat;
import static io.trino.testing.containers.environment.Row.row;
import static io.trino.tests.product.utils.HadoopTestUtils.RETRYABLE_FAILURES_ISSUES;
import static io.trino.tests.product.utils.HadoopTestUtils.RETRYABLE_FAILURES_MATCH;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Smoke test for legacy Hive view translation with Hive 3.
 */
@ProductTest
@RequiresEnvironment(HiveBasicEnvironment.class)
@TestGroup.HdfsNoImpersonation
class TestHiveViewsLegacy
{
    @Test
    @Flaky(issue = RETRYABLE_FAILURES_ISSUES, match = RETRYABLE_FAILURES_MATCH)
    void testSelectOnView(HiveBasicEnvironment env)
    {
        env.executeHiveUpdate("DROP VIEW IF EXISTS hive_legacy_test_view");
        try {
            env.executeHiveUpdate("CREATE VIEW hive_legacy_test_view AS SELECT n_nationkey, n_name FROM nation");

            env.executeTrinoInSession(session -> {
                session.executeUpdate("SET SESSION hive.hive_views_legacy_translation = true");
                assertThat(session.executeQuery("SELECT * FROM hive_legacy_test_view")).hasRowsCount(25);
                assertThat(session.executeQuery("SELECT n_nationkey, n_name FROM hive_legacy_test_view WHERE n_nationkey < 2"))
                        .containsOnly(
                                row(0L, "ALGERIA"),
                                row(1L, "ARGENTINA"));
            });
        }
        finally {
            env.executeHiveUpdate("DROP VIEW IF EXISTS hive_legacy_test_view");
        }
    }

    @Test
    @Flaky(issue = RETRYABLE_FAILURES_ISSUES, match = RETRYABLE_FAILURES_MATCH)
    void testCurrentUserFailsInLegacyMode(HiveBasicEnvironment env)
    {
        env.executeHiveUpdate("DROP VIEW IF EXISTS current_user_hive_legacy_view");
        try {
            env.executeHiveUpdate("CREATE VIEW current_user_hive_legacy_view AS SELECT current_user() AS cu FROM nation LIMIT 1");
            assertThatThrownBy(() -> env.executeTrinoInSession(session -> {
                session.executeUpdate("SET SESSION hive.hive_views_legacy_translation = true");
                session.executeQuery("SELECT cu FROM current_user_hive_legacy_view");
            })).hasMessageContaining("Failed parsing stored view 'hive.default.current_user_hive_legacy_view'");
        }
        finally {
            env.executeHiveUpdate("DROP VIEW IF EXISTS current_user_hive_legacy_view");
        }
    }
}
