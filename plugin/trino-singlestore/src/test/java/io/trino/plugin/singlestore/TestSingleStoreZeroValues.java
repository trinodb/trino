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
package io.trino.plugin.singlestore;

import com.google.common.collect.ImmutableList;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.QueryRunner;
import io.trino.testing.sql.TestTable;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;

import static com.google.common.base.Verify.verify;
import static org.assertj.core.api.Assertions.assertThat;

final class TestSingleStoreZeroValues
        extends AbstractTestQueryFramework
{
    private TestingSingleStoreServer singleStoreServer;

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        singleStoreServer = closeAfterClass(new TestingSingleStoreServer());
        return SingleStoreQueryRunner.builder(singleStoreServer).build();
    }

    @Test
    void testZeroDateAndDatetime()
    {
        String originalLevel = queryDataConversionCompatibilityLevel();
        // Zero values can be written only when data_conversion_compatibility_level is below 7.0
        singleStoreServer.execute("SET GLOBAL data_conversion_compatibility_level = '6.0'");
        try (TestTable table = new TestTable(
                singleStoreServer::execute,
                "tpch.test_zero_value",
                "(id integer, d date, dt datetime, dt6 datetime(6))",
                ImmutableList.of(
                        "1, '0000-00-00', '0000-00-00 00:00:00', '0000-00-00 00:00:00.000000'",
                        "2, '2020-01-01', '2020-01-01 00:00:00', '2020-01-01 00:00:00.123456'",
                        "3, NULL, NULL, NULL",
                        "4, '2020-00-10', '2020-00-10 00:00:00', '2020-00-10 00:00:00.000000'",
                        "5, '2020-05-00', '2020-05-00 00:00:00', '2020-05-00 00:00:00.000000'"))) {
            // The zero values, including the ones with a zero month or day, are read as NULL
            assertThat(query("SELECT d, dt, dt6 FROM " + table.getName() + " WHERE id IN (1, 4, 5)"))
                    .matches("VALUES (CAST(NULL AS date), CAST(NULL AS timestamp(0)), CAST(NULL AS timestamp(6))), " +
                            "(CAST(NULL AS date), CAST(NULL AS timestamp(0)), CAST(NULL AS timestamp(6))), " +
                            "(CAST(NULL AS date), CAST(NULL AS timestamp(0)), CAST(NULL AS timestamp(6)))");
            assertThat(query("SELECT id, d IS NULL, dt IS NULL, dt6 IS NULL FROM " + table.getName()))
                    .matches("VALUES (1, true, true, true), (2, false, false, false), (3, true, true, true), (4, true, true, true), (5, true, true, true)");

            // The predicates are pushed down, and SingleStore does not treat the zero values as NULL
            assertPushedDownZeroValuePredicate(table, "d IS NULL", "VALUES 3");
            assertPushedDownZeroValuePredicate(table, "d IS NOT NULL", "VALUES 1, 2, 4, 5");
            assertPushedDownZeroValuePredicate(table, "d < DATE '2019-01-01'", "VALUES 1");
            assertPushedDownZeroValuePredicate(table, "d = DATE '2020-01-01'", "VALUES 2");
            assertPushedDownZeroValuePredicate(table, "dt IS NULL", "VALUES 3");
            assertPushedDownZeroValuePredicate(table, "dt IS NOT NULL", "VALUES 1, 2, 4, 5");
            assertPushedDownZeroValuePredicate(table, "dt < TIMESTAMP '2019-01-01 00:00:00'", "VALUES 1");
            assertPushedDownZeroValuePredicate(table, "dt = TIMESTAMP '2020-01-01 00:00:00'", "VALUES 2");
            assertPushedDownZeroValuePredicate(table, "dt6 IS NULL", "VALUES 3");
            assertPushedDownZeroValuePredicate(table, "dt6 IS NOT NULL", "VALUES 1, 2, 4, 5");
            assertPushedDownZeroValuePredicate(table, "dt6 < TIMESTAMP '2019-01-01 00:00:00.000000'", "VALUES 1");
            assertPushedDownZeroValuePredicate(table, "dt6 = TIMESTAMP '2020-01-01 00:00:00.123456'", "VALUES 2");

            // Top-N is pushed down, and SingleStore sorts the zero values as dates
            assertThat(query("SELECT id FROM " + table.getName() + " ORDER BY d LIMIT 1"))
                    .skipResultsCorrectnessCheckForPushdown()
                    .isFullyPushedDown()
                    .matches("VALUES 1");

            // Aggregates are computed by Trino, which reads the zero values as NULL
            assertThat(query("SELECT count(d), count(dt), count(dt6) FROM " + table.getName())).matches("VALUES (BIGINT '1', BIGINT '1', BIGINT '1')");
        }
        finally {
            singleStoreServer.execute("SET GLOBAL data_conversion_compatibility_level = '" + originalLevel + "'");
        }
    }

    private String queryDataConversionCompatibilityLevel()
    {
        try (Connection connection = DriverManager.getConnection(singleStoreServer.getJdbcUrl(), singleStoreServer.getUsername(), singleStoreServer.getPassword());
                Statement statement = connection.createStatement();
                ResultSet resultSet = statement.executeQuery("SELECT @@GLOBAL.data_conversion_compatibility_level")) {
            verify(resultSet.next());
            return resultSet.getString(1);
        }
        catch (SQLException e) {
            throw new RuntimeException(e);
        }
    }

    private void assertPushedDownZeroValuePredicate(TestTable table, String predicate, String expectedValues)
    {
        // The results differ from the ones without pushdown by design, so the correctness check is skipped
        assertThat(query("SELECT id FROM " + table.getName() + " WHERE " + predicate))
                .skipResultsCorrectnessCheckForPushdown()
                .isFullyPushedDown()
                .matches(expectedValues);
    }
}
