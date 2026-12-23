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
package io.trino.tests.product.deltalake;

import io.trino.testing.containers.environment.ProductTest;
import io.trino.testing.containers.environment.RequiresEnvironment;
import io.trino.testing.containers.environment.Row;
import io.trino.tests.product.TestGroup;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.sql.Date;
import java.time.LocalDate;
import java.util.List;

import static io.trino.testing.TestingNames.randomNameSuffix;
import static io.trino.testing.containers.environment.QueryResultAssert.assertThat;
import static io.trino.testing.containers.environment.Row.row;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Smoke test for Hive and Delta Lake table redirection and Spark view compatibility.
 */
@ProductTest
@RequiresEnvironment(DeltaLakeOssEnvironment.class)
@TestGroup.DeltaLakeOss
class TestHiveAndDeltaLakeRedirect
{
    @Test
    void testViewReferencingDeltaTablesAndTableRedirection(DeltaLakeOssEnvironment env)
    {
        String hiveTableName = "test_view_hive_table_" + randomNameSuffix();
        String deltaTableName = "test_view_delta_table_" + randomNameSuffix();
        String viewName = "test_view_view_" + randomNameSuffix();
        String deltaRegionTableName = "test_view_delta_region_table_" + randomNameSuffix();

        String deltaTableData = "SELECT " +
                "  true a_boolean, " +
                "  CAST(1 AS integer) an_integer, " +
                "  CAST(1 AS bigint) a_bigint," +
                "  CAST(1 AS real) a_real, " +
                "  CAST(1 AS double) a_double, " +
                "  CAST('13.1' AS decimal(3,1)) a_short_decimal, " +
                "  CAST('123456789123456.123456789' AS decimal(24,9)) a_long_decimal, " +
                "  CAST('abc' AS string) an_unbounded_varchar, " +
                "  X'abcd' a_varbinary, " +
                "  DATE '2005-09-10' a_date, " +
                "  0 a_last_column ";

        try {
            env.executeTrinoUpdate("CREATE TABLE hive.default." + hiveTableName + " " +
                    "WITH (external_location = '" + locationForTable(env, hiveTableName) + "') " +
                    "AS TABLE tpch.tiny.region");
            env.executeSparkUpdate("" +
                    "CREATE TABLE " + deltaTableName + " USING DELTA " +
                    "LOCATION '" + locationForTable(env, deltaTableName) + "' " +
                    " AS " + deltaTableData);
            env.executeSparkUpdate("" +
                    "CREATE TABLE " + deltaRegionTableName + " USING DELTA " +
                    "LOCATION '" + locationForTable(env, deltaRegionTableName) + "' " +
                    " AS VALUES " +
                    "    (CAST(0 AS bigint), 'AFRICA'), " +
                    "    (CAST(1 AS bigint), 'AMERICA'), " +
                    "    (CAST(2 AS bigint), 'ASIA'), " +
                    "    (CAST(3 AS bigint), 'EUROPE'), " +
                    "    (CAST(4 AS bigint), 'MIDDLE EAST') AS data(regionkey, name)");
            env.executeSparkUpdate("CREATE VIEW " + viewName + " AS " +
                    "SELECT dt.*, regionkey, name " +
                    "FROM " + deltaTableName + " dt JOIN " + deltaRegionTableName + " ON an_integer = regionkey");

            List<Row> expected = List.of(
                    row(
                            true,
                            1,
                            1L,
                            1.0d,
                            1d,
                            new BigDecimal("13.1"),
                            new BigDecimal("123456789123456.123456789"),
                            "abc",
                            new byte[] {(byte) 0xAB, (byte) 0xCD},
                            Date.valueOf(LocalDate.of(2005, 9, 10)),
                            0,
                            1L,
                            "AMERICA"));

            assertThat(env.executeSpark("SELECT * FROM " + viewName))
                    .containsOnly(expected);

            // Verify bidirectional table redirection
            assertThat(env.executeTrino("SELECT count(*) FROM delta.default." + hiveTableName))
                    .containsOnly(row(5L));
            assertThat(env.executeTrino("SELECT count(*) FROM hive.default." + deltaRegionTableName))
                    .containsOnly(row(5L));

            for (boolean legacyHiveViewTranslation : List.of(false, true)) {
                env.executeTrinoInSession(session -> {
                    session.executeUpdate("SET SESSION hive.hive_views_legacy_translation = " + legacyHiveViewTranslation);
                    assertThat(session.executeQuery("SELECT * FROM hive.default." + viewName))
                            .containsOnly(expected);
                });
            }

            // Hive views are currently not supported in Delta Lake connector
            assertThatThrownBy(() -> env.executeTrino("SELECT * FROM delta.default." + viewName))
                    .hasMessageMatching(".*default." + viewName + " is not a Delta Lake table.*");
        }
        finally {
            env.executeSparkUpdate("DROP VIEW IF EXISTS " + viewName);
            env.executeSparkUpdate("DROP TABLE IF EXISTS default." + deltaTableName);
            env.executeSparkUpdate("DROP TABLE IF EXISTS default." + deltaRegionTableName);
            env.executeTrinoUpdate("DROP TABLE IF EXISTS hive.default." + hiveTableName);
        }
    }

    private static String locationForTable(DeltaLakeOssEnvironment env, String tableName)
    {
        return "s3://%s/delta-redirect-test-%s".formatted(env.getBucketName(), tableName);
    }
}
