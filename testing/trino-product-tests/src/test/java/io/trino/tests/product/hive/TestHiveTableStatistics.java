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

import com.google.common.collect.ImmutableList;
import io.trino.testing.containers.environment.ProductTest;
import io.trino.testing.containers.environment.RequiresEnvironment;
import io.trino.testing.containers.environment.Row;
import io.trino.testing.services.junit.Flaky;
import io.trino.tests.product.TestGroup;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;

import static io.trino.testing.containers.environment.QueryResultAssert.assertThat;
import static io.trino.testing.containers.environment.Row.row;
import static io.trino.tests.product.utils.HadoopTestUtils.RETRYABLE_FAILURES_ISSUES;
import static io.trino.tests.product.utils.HadoopTestUtils.RETRYABLE_FAILURES_MATCH;
import static java.lang.String.format;

/**
 * Smoke tests for Hive 4 table and column statistics interoperability.
 */
@ProductTest
@RequiresEnvironment(MultinodeHive4Environment.class)
@TestGroup.Hive4
class TestHiveTableStatistics
{
    private static final String ALL_TYPES_TABLE_DDL =
            """
            c_tinyint            TINYINT,
            c_smallint           SMALLINT,
            c_int                INT,
            c_bigint             BIGINT,
            c_float              REAL,
            c_double             DOUBLE,
            c_decimal            DECIMAL(10,0),
            c_decimal_w_params   DECIMAL(10,5),
            c_timestamp          TIMESTAMP,
            c_date               DATE,
            c_string             VARCHAR,
            c_varchar            VARCHAR(10),
            c_char               CHAR(10),
            c_boolean            BOOLEAN,
            c_binary             VARBINARY
            """;

    private static final String ALL_TYPES_DATA_ROW_1 =
            """
            (TINYINT '121', SMALLINT '32761', INTEGER '2147483641', BIGINT '9223372036854775801',
             REAL '123.341', DOUBLE '234.561', CAST(344.671 AS DECIMAL(10,0)), CAST(345.671 AS DECIMAL(10,5)),
             TIMESTAMP '2015-05-10 12:15:31.123456', DATE '2015-05-09',
             'ela ma kota', CAST('ela ma kot' AS VARCHAR(10)), CAST('ela ma    ' AS CHAR(10)), false,
             FROM_BASE64('cGllcyBiaW5hcm55'))
            """;

    private static final String ALL_TYPES_DATA_ROW_2 =
            """
            (TINYINT '127', SMALLINT '32767', INTEGER '2147483647', BIGINT '9223372036854775807',
             REAL '123.345', DOUBLE '235.567', CAST(345.678 AS DECIMAL(10,0)), CAST(345.678 AS DECIMAL(10,5)),
             TIMESTAMP '2015-05-10 12:15:35.123456', DATE '2015-06-10',
             'ala ma kota', CAST('ala ma kot' AS VARCHAR(10)), CAST('ala ma    ' AS CHAR(10)), true,
             FROM_BASE64('a290IGJpbmFybnk='))
            """;

    @Test
    @Flaky(issue = RETRYABLE_FAILURES_ISSUES, match = RETRYABLE_FAILURES_MATCH)
    void testStatisticsForUnpartitionedTable(MultinodeHive4Environment env)
    {
        String tableName = "test_stats_unpartitioned_nation";
        ensureNationTable(env);
        env.executeTrinoUpdate("DROP TABLE IF EXISTS hive.default." + tableName);

        try {
            env.executeTrinoUpdate(format(
                    """
                    CREATE TABLE hive.default.%s AS
                    SELECT
                        CAST(n_nationkey AS BIGINT) AS n_nationkey,
                        CAST(n_name AS VARCHAR(25)) AS n_name,
                        CAST(n_regionkey AS BIGINT) AS n_regionkey,
                        CAST(n_comment AS VARCHAR(152)) AS n_comment
                    FROM hive.default.nation
                    """,
                    tableName));
            env.executeTrinoUpdate(format("CALL system.drop_stats('default', '%s')", tableName));

            String showStatsWholeTable = "SHOW STATS FOR hive.default." + tableName;

            env.executeHiveUpdate("ANALYZE TABLE default." + tableName + " COMPUTE STATISTICS");
            env.executeTrinoUpdate("CALL system.flush_metadata_cache()");
            assertThat(env.executeTrino(showStatsWholeTable)).containsOnly(
                    row("n_nationkey", null, null, null, null, null, null),
                    row("n_name", null, null, null, null, null, null),
                    row("n_regionkey", null, null, null, null, null, null),
                    row("n_comment", null, null, null, null, null, null),
                    row(null, null, null, null, 25.0, null, null));

            env.executeHiveUpdate("ANALYZE TABLE default." + tableName + " COMPUTE STATISTICS FOR COLUMNS");
            env.executeTrinoUpdate("CALL system.flush_metadata_cache()");
            assertStatsContainsOnly(env, showStatsWholeTable, ImmutableList.of(
                    new Object[] {"n_nationkey", null, AnyOf.anyOf(19., 25.), 0.0, null, "0", "24"},
                    new Object[] {"n_name", 177.0, AnyOf.anyOf(24., 25.), 0.0, null, null, null},
                    new Object[] {"n_regionkey", null, 5.0, 0.0, null, "0", "4"},
                    new Object[] {"n_comment", 1857.0, 25.0, 0.0, null, null, null},
                    new Object[] {null, null, null, null, 25.0, null, null}));
        }
        finally {
            env.executeTrinoUpdate("DROP TABLE IF EXISTS hive.default." + tableName);
        }
    }

    @Test
    @Flaky(issue = RETRYABLE_FAILURES_ISSUES, match = RETRYABLE_FAILURES_MATCH)
    void testStatisticsForTablePartitionedByBigint(MultinodeHive4Environment env)
    {
        String tableName = "test_stats_partitioned_bigint";
        ensureNationTable(env);
        env.executeTrinoUpdate("DROP TABLE IF EXISTS hive.default." + tableName);

        try {
            env.executeTrinoUpdate(format(
                    """
                    CREATE TABLE hive.default.%s
                    WITH (partitioned_by = ARRAY['p_regionkey'])
                    AS
                    SELECT
                        CAST(n_nationkey AS BIGINT) AS p_nationkey,
                        CAST(n_name AS VARCHAR(25)) AS p_name,
                        CAST(n_comment AS VARCHAR(152)) AS p_comment,
                        CAST(n_regionkey AS BIGINT) AS p_regionkey
                    FROM hive.default.nation
                    WHERE n_regionkey IN (1, 2, 3)
                    """,
                    tableName));
            env.executeTrinoUpdate(format("CALL system.drop_stats('default', '%s')", tableName));

            String showStatsWholeTable = "SHOW STATS FOR hive.default." + tableName;
            String showStatsPartitionOne = "SHOW STATS FOR (SELECT * FROM hive.default." + tableName + " WHERE p_regionkey = 1)";
            String showStatsPartitionTwo = "SHOW STATS FOR (SELECT * FROM hive.default." + tableName + " WHERE p_regionkey = 2)";

            env.executeHiveUpdate("ANALYZE TABLE default." + tableName + " PARTITION (p_regionkey) COMPUTE STATISTICS FOR COLUMNS");
            env.executeTrinoUpdate("CALL system.flush_metadata_cache()");

            assertStatsContainsOnly(env, showStatsPartitionTwo, ImmutableList.of(
                    new Object[] {"p_nationkey", null, AnyOf.anyOf(4., 5.), 0.0, null, "8", "21"},
                    new Object[] {"p_name", 31.0, 5.0, 0.0, null, null, null},
                    new Object[] {"p_regionkey", null, 1.0, 0.0, null, "2", "2"},
                    new Object[] {"p_comment", 352.0, 5.0, 0.0, null, null, null},
                    new Object[] {null, null, null, null, 5.0, null, null}));

            assertThat(env.executeTrino(showStatsPartitionOne)).containsOnly(
                    row("p_nationkey", null, 5.0, 0.0, null, "1", "24"),
                    row("p_name", 38.0, 5.0, 0.0, null, null, null),
                    row("p_regionkey", null, 1.0, 0.0, null, "1", "1"),
                    row("p_comment", 500.0, 5.0, 0.0, null, null, null),
                    row(null, null, null, null, 5.0, null, null));

            assertThat(env.executeTrino(showStatsWholeTable)).containsOnly(
                    row("p_nationkey", null, 5.0, 0.0, null, "1", "24"),
                    row("p_name", 109.0, 5.0, 0.0, null, null, null),
                    row("p_regionkey", null, 3.0, 0.0, null, "1", "3"),
                    row("p_comment", 1199.0, 5.0, 0.0, null, null, null),
                    row(null, null, null, null, 15.0, null, null));
        }
        finally {
            env.executeTrinoUpdate("DROP TABLE IF EXISTS hive.default." + tableName);
        }
    }

    @Test
    @Flaky(issue = RETRYABLE_FAILURES_ISSUES, match = RETRYABLE_FAILURES_MATCH)
    void testStatisticsForAllDataTypes(MultinodeHive4Environment env)
    {
        String tableName = "test_stats_all_types";
        env.executeTrinoUpdate("DROP TABLE IF EXISTS hive.default." + tableName);

        try {
            env.executeTrinoUpdate(format(
                    "CREATE TABLE hive.default.%s (%s) WITH (format = 'TEXTFILE')",
                    tableName,
                    ALL_TYPES_TABLE_DDL));
            env.executeTrinoInSession(session -> {
                session.executeUpdate("SET SESSION hive.collect_column_statistics_on_write = false");
                try {
                    session.executeUpdate(format("INSERT INTO hive.default.%s VALUES %s, %s", tableName, ALL_TYPES_DATA_ROW_1, ALL_TYPES_DATA_ROW_2));
                }
                finally {
                    session.executeUpdate("RESET SESSION hive.collect_column_statistics_on_write");
                }
            });
            env.executeTrinoUpdate(format("CALL system.drop_stats('default', '%s')", tableName));

            // Hive 4 omits timestamp bounds, producing statistics that Trino cannot consume.
            env.executeHiveUpdate("ANALYZE TABLE default." + tableName + " COMPUTE STATISTICS FOR COLUMNS " +
                    "c_tinyint, c_smallint, c_int, c_bigint, c_float, c_double, c_decimal, c_decimal_w_params, " +
                    "c_date, c_string, c_varchar, c_char, c_boolean, c_binary");
            env.executeTrinoUpdate("CALL system.flush_metadata_cache()");

            assertThat(env.executeTrino("SHOW STATS FOR hive.default." + tableName)).containsOnly(
                    row("c_tinyint", null, 2.0, 0.0, null, "121", "127"),
                    row("c_smallint", null, 2.0, 0.0, null, "32761", "32767"),
                    row("c_int", null, 2.0, 0.0, null, "2147483641", "2147483647"),
                    row("c_bigint", null, 1.0, 0.0, null, "9223372036854775807", "9223372036854775807"),
                    row("c_float", null, 2.0, 0.0, null, "123.341", "123.345"),
                    row("c_double", null, 2.0, 0.0, null, "234.561", "235.567"),
                    row("c_decimal", null, 2.0, 0.0, null, "345.0", "346.0"),
                    row("c_decimal_w_params", null, 2.0, 0.0, null, "345.671", "345.678"),
                    row("c_timestamp", null, null, null, null, null, null),
                    row("c_date", null, 2.0, 0.0, null, "2015-05-09", "2015-06-10"),
                    row("c_string", 22.0, 2.0, 0.0, null, null, null),
                    row("c_varchar", 20.0, 2.0, 0.0, null, null, null),
                    row("c_char", 12.0, 2.0, 0.0, null, null, null),
                    row("c_boolean", null, 2.0, 0.0, null, null, null),
                    row("c_binary", 23.0, null, 0.0, null, null, null),
                    row(null, null, null, null, 2.0, null, null));
        }
        finally {
            env.executeTrinoUpdate("DROP TABLE IF EXISTS hive.default." + tableName);
        }
    }

    @Test
    @Flaky(issue = RETRYABLE_FAILURES_ISSUES, match = RETRYABLE_FAILURES_MATCH)
    void testMixedHiveAndTrinoStatistics(MultinodeHive4Environment env)
    {
        String tableName = "test_mixed_stats";
        env.executeHiveUpdate("DROP TABLE IF EXISTS default." + tableName);
        env.executeHiveUpdate(format("CREATE TABLE default.%s (a INT) PARTITIONED BY (p INT) STORED AS ORC TBLPROPERTIES ('transactional' = 'false')", tableName));

        try {
            env.executeHiveUpdate(format("INSERT OVERWRITE TABLE default.%s PARTITION (p=1) VALUES (1),(2),(3),(4)", tableName));
            env.executeHiveUpdate(format("INSERT OVERWRITE TABLE default.%s PARTITION (p=2) VALUES (10),(11),(12)", tableName));

            String showStatsPartitionOne = format("SHOW STATS FOR (SELECT * FROM hive.default.%s WHERE p = 1)", tableName);
            String showStatsPartitionTwo = format("SHOW STATS FOR (SELECT * FROM hive.default.%s WHERE p = 2)", tableName);
            String showStatsWholeTable = format("SHOW STATS FOR hive.default.%s", tableName);

            env.executeTrinoUpdate(format("CALL system.drop_stats('default', '%s')", tableName));

            // analyze first partition with Trino and second with Hive
            env.executeTrinoUpdate(format("ANALYZE hive.default.%s WITH (partitions = ARRAY[ARRAY['1']])", tableName));
            env.executeHiveUpdate(format("ANALYZE TABLE default.%s PARTITION (p = 2) COMPUTE STATISTICS", tableName));
            env.executeHiveUpdate(format("ANALYZE TABLE default.%s PARTITION (p = 2) COMPUTE STATISTICS FOR COLUMNS", tableName));
            env.executeTrinoUpdate("CALL system.flush_metadata_cache()");

            assertThat(env.executeTrino(showStatsPartitionOne)).containsOnly(
                    row("p", null, 1.0, 0.0, null, "1", "1"),
                    row("a", null, 4.0, 0.0, null, "1", "4"),
                    row(null, null, null, null, 4.0, null, null));
            assertThat(env.executeTrino(showStatsPartitionTwo)).containsOnly(
                    row("p", null, 1.0, 0.0, null, "2", "2"),
                    row("a", null, 3.0, 0.0, null, "10", "12"),
                    row(null, null, null, null, 3.0, null, null));
            assertThat(env.executeTrino(showStatsWholeTable)).containsOnly(
                    row("p", null, 2.0, 0.0, null, "1", "2"),
                    row("a", null, 4.0, 0.0, null, "1", "12"),
                    row(null, null, null, null, 7.0, null, null));
        }
        finally {
            env.executeHiveUpdate("DROP TABLE IF EXISTS default." + tableName);
        }
    }

    private static void ensureNationTable(MultinodeHive4Environment env)
    {
        env.executeTrinoUpdate(
                """
                CREATE TABLE IF NOT EXISTS hive.default.nation AS
                SELECT
                    CAST(nationkey AS BIGINT) AS n_nationkey,
                    CAST(name AS VARCHAR(25)) AS n_name,
                    CAST(regionkey AS BIGINT) AS n_regionkey,
                    CAST(comment AS VARCHAR(152)) AS n_comment
                FROM tpch.tiny.nation
                """);
    }

    private static class AnyOf
    {
        private final List<Double> values;

        private AnyOf(Double... values)
        {
            this.values = Arrays.asList(values);
        }

        static AnyOf anyOf(Double... values)
        {
            return new AnyOf(values);
        }

        boolean matches(Object actual)
        {
            if (actual == null) {
                return values.stream().anyMatch(Objects::isNull);
            }
            if (actual instanceof Double) {
                return values.contains(actual);
            }
            if (actual instanceof Number number) {
                return values.contains(number.doubleValue());
            }
            return false;
        }

        @Override
        public String toString()
        {
            return "anyOf" + values;
        }
    }

    private static void assertStatsContainsOnly(MultinodeHive4Environment env, String showStatsQuery, List<Object[]> expectedRows)
    {
        var result = env.executeTrino(showStatsQuery);
        var actualRows = result.getRows().stream()
                .sorted(Comparator.comparing(row -> (String) row.getValue(0), Comparator.nullsLast(Comparator.naturalOrder())))
                .toList();
        expectedRows = expectedRows.stream()
                .sorted(Comparator.comparing(row -> (String) row[0], Comparator.nullsLast(Comparator.naturalOrder())))
                .toList();

        if (actualRows.size() != expectedRows.size()) {
            throw new AssertionError(format(
                    "Expected %d rows but got %d.\nExpected: %s\nActual: %s",
                    expectedRows.size(),
                    actualRows.size(),
                    expectedRows,
                    actualRows));
        }

        for (int i = 0; i < expectedRows.size(); i++) {
            Object[] expected = expectedRows.get(i);
            Row actual = actualRows.get(i);
            for (int j = 0; j < expected.length; j++) {
                Object expectedVal = expected[j];
                Object actualVal = actual.getValue(j);
                if (expectedVal instanceof AnyOf anyOf) {
                    if (!anyOf.matches(actualVal)) {
                        throw new AssertionError(format("Row %d, column %d: expected %s but got %s", i, j, anyOf, actualVal));
                    }
                }
                else if (!Objects.equals(expectedVal, actualVal)) {
                    if (expectedVal instanceof Double expectedDouble && actualVal instanceof Double actualDouble) {
                        if (Math.abs(expectedDouble - actualDouble) > 0.001) {
                            throw new AssertionError(format("Row %d, column %d: expected %s but got %s", i, j, expectedVal, actualVal));
                        }
                    }
                    else {
                        throw new AssertionError(format("Row %d, column %d: expected %s but got %s", i, j, expectedVal, actualVal));
                    }
                }
            }
        }
    }
}
