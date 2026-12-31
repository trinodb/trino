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
package io.trino.plugin.postgresql;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.plugin.jdbc.BaseJdbcTableStatisticsTest;
import io.trino.sql.query.QueryAssertions;
import io.trino.testing.QueryRunner;
import io.trino.testing.sql.TestTable;
import org.jdbi.v3.core.HandleConsumer;
import org.jdbi.v3.core.Jdbi;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Properties;

import static io.trino.plugin.postgresql.TestingPostgreSqlServer.LATEST_IMAGE_NAME;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static io.trino.testing.sql.TestTable.fromColumns;
import static io.trino.tpch.TpchTable.ORDERS;
import static java.lang.String.format;
import static java.util.stream.Collectors.joining;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.abort;

public class TestPostgreSqlTableStatistics
        extends BaseJdbcTableStatisticsTest
{
    private TestingPostgreSqlServer postgreSqlServer;

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        postgreSqlServer = closeAfterClass(new TestingPostgreSqlServer());
        return PostgreSqlQueryRunner.builder(postgreSqlServer)
                .addConnectorProperties(Map.of("case-insensitive-name-matching", "true"))
                .setInitialTables(List.of(ORDERS))
                .build();
    }

    @Test
    @Override
    public void testNotAnalyzed()
    {
        abort("PostgreSQL analyzes tables automatically");
    }

    @Override
    @Test
    public void testBasic()
    {
        String tableName = "test_stats_orders";
        assertUpdate("DROP TABLE IF EXISTS " + tableName);
        computeActual(format("CREATE TABLE %s AS SELECT * FROM tpch.tiny.orders", tableName));
        try {
            gatherStats(tableName);
            assertQuery(
                    "SHOW STATS FOR " + tableName,
                    "VALUES " +
                            "('orderkey', null, 15000, 0, null, null, null)," +
                            "('custkey', null, 1000, 0, null, null, null)," +
                            "('orderstatus', 30000, 3, 0, null, null, null)," +
                            "('totalprice', null, 14996, 0, null, null, null)," +
                            "('orderdate', null, 2401, 0, null, null, null)," +
                            "('orderpriority', 135000, 5, 0, null, null, null)," +
                            "('clerk', 240000, 1000, 0, null, null, null)," +
                            "('shippriority', null, 1, 0, null, null, null)," +
                            "('comment', 735000, 14995, 0, null, null, null)," +
                            "(null, null, null, null, 15000, null, null)");
        }
        finally {
            assertUpdate("DROP TABLE " + tableName);
        }
    }

    @Override
    @Test
    public void testAllNulls()
    {
        String tableName = "test_stats_table_all_nulls";
        assertUpdate("DROP TABLE IF EXISTS " + tableName);
        computeActual(format("CREATE TABLE %s AS SELECT orderkey, custkey, orderpriority, comment FROM tpch.tiny.orders WHERE false", tableName));
        try {
            computeActual(format("INSERT INTO %s (orderkey) VALUES NULL, NULL, NULL", tableName));
            gatherStats(tableName);
            assertQuery(
                    "SHOW STATS FOR " + tableName,
                    "VALUES " +
                            "('orderkey', 0, 0, 1, null, null, null)," +
                            "('custkey', 0, 0, 1, null, null, null)," +
                            "('orderpriority', 0, 0, 1, null, null, null)," +
                            "('comment', 0, 0, 1, null, null, null)," +
                            "(null, null, null, null, 3, null, null)");
        }
        finally {
            assertUpdate("DROP TABLE " + tableName);
        }
    }

    @Override
    @Test
    public void testNullsFraction()
    {
        String tableName = "test_stats_table_with_nulls";
        assertUpdate("DROP TABLE IF EXISTS " + tableName);
        assertUpdate(
                "" +
                        "CREATE TABLE " + tableName + " AS " +
                        "SELECT " +
                        "    orderkey, " +
                        "    if(orderkey % 3 = 0, NULL, custkey) custkey, " +
                        "    if(orderkey % 5 = 0, NULL, orderpriority) orderpriority " +
                        "FROM tpch.tiny.orders",
                15000);
        try {
            gatherStats(tableName);
            assertQuery(
                    "SHOW STATS FOR " + tableName,
                    "VALUES " +
                            "('orderkey', null, 15000, 0, null, null, null)," +
                            "('custkey', null, 1000, 0.3333333333333333, null, null, null)," +
                            "('orderpriority', 108000, 5, 0.2, null, null, null)," +
                            "(null, null, null, null, 15000, null, null)");
        }
        finally {
            assertUpdate("DROP TABLE " + tableName);
        }
    }

    @Override
    @Test
    public void testAverageColumnLength()
    {
        String tableName = "test_stats_table_avg_col_len";
        assertUpdate("DROP TABLE IF EXISTS " + tableName);
        computeActual("" +
                "CREATE TABLE " + tableName + " AS SELECT " +
                "  orderkey, " +
                "  'abc' v3_in_3, " +
                "  CAST('abc' AS varchar(42)) v3_in_42, " +
                "  if(orderkey = 1, '0123456789', NULL) single_10v_value, " +
                "  if(orderkey % 2 = 0, '0123456789', NULL) half_10v_value, " +
                "  if(orderkey % 2 = 0, CAST((1000000 - orderkey) * (1000000 - orderkey) AS varchar(20)), NULL) half_distinct_20v_value, " + // 12 chars each
                "  CAST(NULL AS varchar(10)) all_nulls " +
                "FROM tpch.tiny.orders " +
                "ORDER BY orderkey LIMIT 100");
        try {
            gatherStats(tableName);
            assertQuery(
                    "SHOW STATS FOR " + tableName,
                    "VALUES " +
                            "('orderkey', null, 100, 0, null, null, null)," +
                            "('v3_in_3', 400, 1, 0, null, null, null)," +
                            "('v3_in_42', 400, 1, 0, null, null, null)," +
                            "('single_10v_value', 11, 1, 0.99, null, null, null)," +
                            "('half_10v_value', 550, 1, 0.5, null, null, null)," +
                            "('half_distinct_20v_value', 650, 50, 0.5, null, null, null)," +
                            "('all_nulls', 0, 0, 1, null, null, null)," +
                            "(null, null, null, null, 100, null, null)");
        }
        finally {
            assertUpdate("DROP TABLE " + tableName);
        }
    }

    @Override
    @Test
    public void testPartitionedTable()
    {
        String tableName = "test_stats_orders_part";
        String firstPartitionedTable = "test_stats_orders_part_1990_1994";
        String secondPartitionedTable = "test_stats_orders_part_1995_1999";
        assertUpdate("DROP TABLE IF EXISTS " + tableName);
        assertUpdate("DROP TABLE IF EXISTS " + firstPartitionedTable);
        assertUpdate("DROP TABLE IF EXISTS " + secondPartitionedTable);

        executeInPostgres("CREATE TABLE " + tableName + " (LIKE orders) PARTITION BY RANGE(orderdate)");
        try {
            // Verify the behavior when a partitioned table doesn't have child tables
            assertQuery(
                    "SHOW STATS FOR " + tableName,
                    "VALUES " +
                            "('orderkey', null, null, null, null, null, null)," +
                            "('custkey', null, null, null, null, null, null)," +
                            "('orderstatus', null, null, null, null, null, null)," +
                            "('totalprice', null, null, null, null, null, null)," +
                            "('orderdate', null, null, null, null, null, null)," +
                            "('orderpriority', null, null, null, null, null, null)," +
                            "('clerk', null, null, null, null, null, null)," +
                            "('shippriority', null, null, null, null, null, null)," +
                            "('comment', null, null, null, null, null, null)," +
                            "(null, null, null, null, null, null, null)");
            gatherStats(tableName);
            assertQuery(
                    "SHOW STATS FOR " + tableName,
                    "VALUES " +
                            "('orderkey', null, null, null, null, null, null)," +
                            "('custkey', null, null, null, null, null, null)," +
                            "('orderstatus', null, null, null, null, null, null)," +
                            "('totalprice', null, null, null, null, null, null)," +
                            "('orderdate', null, null, null, null, null, null)," +
                            "('orderpriority', null, null, null, null, null, null)," +
                            "('clerk', null, null, null, null, null, null)," +
                            "('shippriority', null, null, null, null, null, null)," +
                            "('comment', null, null, null, null, null, null)," +
                            "(null, null, null, null, null, null, null)");

            // Create child tables
            executeInPostgres(format("CREATE TABLE %s PARTITION OF %s FOR VALUES FROM ('1990-01-01') TO ('1995-01-01')", firstPartitionedTable, tableName));
            executeInPostgres(format("CREATE TABLE %s PARTITION OF %s FOR VALUES FROM ('1995-01-01') TO ('1999-12-31')", secondPartitionedTable, tableName));
            executeInPostgres(format("INSERT INTO %s SELECT * FROM orders WHERE orderdate <= '1994-12-31'", firstPartitionedTable));
            executeInPostgres(format("INSERT INTO %s SELECT * FROM orders WHERE orderdate >= '1995-01-01'", secondPartitionedTable));

            // Analyzing child tables doesn't expose the statistics
            gatherStats(firstPartitionedTable);
            gatherStats(secondPartitionedTable);
            assertQuery(
                    "SHOW STATS FOR " + tableName,
                    "VALUES " +
                            "('orderkey', null, null, null, null, null, null)," +
                            "('custkey', null, null, null, null, null, null)," +
                            "('orderstatus', null, null, null, null, null, null)," +
                            "('totalprice', null, null, null, null, null, null)," +
                            "('orderdate', null, null, null, null, null, null)," +
                            "('orderpriority', null, null, null, null, null, null)," +
                            "('clerk', null, null, null, null, null, null)," +
                            "('shippriority', null, null, null, null, null, null)," +
                            "('comment', null, null, null, null, null, null)," +
                            "(null, null, null, null, 15000, null, null)");

            // Analyzing parent table exposes the statistics
            gatherStatsPartitionedTable(tableName, ImmutableList.of(firstPartitionedTable, secondPartitionedTable));
            assertQuery(
                    "SHOW STATS FOR " + tableName,
                    "VALUES " +
                            "('orderkey', null, 15000, 0, null, null, null)," +
                            "('custkey', null, 1000, 0, null, null, null)," +
                            "('orderstatus', 30000, 3, 0, null, null, null)," +
                            "('totalprice', null, 14996, 0, null, null, null)," +
                            "('orderdate', null, 2401, 0, null, null, null)," +
                            "('orderpriority', 135000, 5, 0, null, null, null)," +
                            "('clerk', 240000, 1000, 0, null, null, null)," +
                            "('shippriority', null, 1, 0, null, null, null)," +
                            "('comment', 735000, 14995, 0, null, null, null)," +
                            "(null, null, null, null, 15000, null, null)");
        }
        finally {
            assertUpdate("DROP TABLE " + tableName); // This removes child tables too
        }
    }

    @Test
    public void testPartitionedTableWithUnanalyzedPartitions()
            throws Exception
    {
        // PostgreSQL 14+ initializes reltuples to -1 for newly created partitions that have never been analyzed
        try (TestingPostgreSqlServer latestServer = new TestingPostgreSqlServer(LATEST_IMAGE_NAME);
                QueryAssertions assertions = new QueryAssertions(PostgreSqlQueryRunner.builder(latestServer).build())) {
            String parentTable = "test_stats_unanalyzed_part_" + randomNameSuffix();
            String firstPartition = parentTable + "_1";
            String secondPartition = parentTable + "_2";

            inPostgres(latestServer, handle -> {
                handle.execute("CREATE TABLE " + parentTable + " (id integer) PARTITION BY RANGE (id)");
                handle.execute("CREATE TABLE " + firstPartition + " PARTITION OF " + parentTable + " FOR VALUES FROM (0) TO (100) WITH (autovacuum_enabled = false)");
                handle.execute("CREATE TABLE " + secondPartition + " PARTITION OF " + parentTable + " FOR VALUES FROM (100) TO (200) WITH (autovacuum_enabled = false)");

                assertThat(handle.createQuery(format("SELECT reltuples FROM pg_class WHERE oid = '%s'::regclass::oid", firstPartition))
                        .mapTo(Long.class)
                        .one())
                        .isEqualTo(-1L);
                assertThat(handle.createQuery(format("SELECT reltuples FROM pg_class WHERE oid = '%s'::regclass::oid", secondPartition))
                        .mapTo(Long.class)
                        .one())
                        .isEqualTo(-1L);
            });

            try {
                // All partitions unanalyzed (reltuples = -1): falls back to pg_stat_all_tables
                assertThat(assertions.query("SHOW STATS FOR " + parentTable))
                        .matches("VALUES " +
                                "(CAST('id' AS varchar), CAST(0 AS double), CAST(0 AS double), CAST(1 AS double), CAST(NULL AS double), CAST(NULL AS varchar), CAST(NULL AS varchar))," +
                                "(CAST(NULL AS varchar), CAST(NULL AS double), CAST(NULL AS double), CAST(NULL AS double), CAST(0 AS double), CAST(NULL AS varchar), CAST(NULL AS varchar))");

                // Insert rows into both unanalyzed partitions: falls back to pg_stat_all_tables.n_live_tup
                inPostgres(latestServer, handle -> {
                    handle.execute("INSERT INTO " + firstPartition + " SELECT generate_series(1, 10)");
                    handle.execute("INSERT INTO " + secondPartition + " SELECT generate_series(101, 105)");
                    handle.execute("SELECT pg_stat_force_next_flush()");
                });

                assertThat(assertions.query("SHOW STATS FOR " + parentTable))
                        .matches("VALUES " +
                                "(CAST('id' AS varchar), CAST(NULL AS double), CAST(NULL AS double), CAST(NULL AS double), CAST(NULL AS double), CAST(NULL AS varchar), CAST(NULL AS varchar))," +
                                "(CAST(NULL AS varchar), CAST(NULL AS double), CAST(NULL AS double), CAST(NULL AS double), CAST(15 AS double), CAST(NULL AS varchar), CAST(NULL AS varchar))");

                // Analyze only the first partition: the second partition's reltuples = -1 must not be subtracted from the sum
                inPostgres(latestServer, handle -> {
                    handle.execute("ANALYZE " + firstPartition);
                    assertThat(handle.createQuery(format("SELECT reltuples FROM pg_class WHERE oid = '%s'::regclass::oid", firstPartition))
                            .mapTo(Long.class)
                            .one())
                            .isEqualTo(10L);
                    assertThat(handle.createQuery(format("SELECT reltuples FROM pg_class WHERE oid = '%s'::regclass::oid", secondPartition))
                            .mapTo(Long.class)
                            .one())
                            .isEqualTo(-1L);
                });

                assertThat(assertions.query("SHOW STATS FOR " + parentTable))
                        .matches("VALUES " +
                                "(CAST('id' AS varchar), CAST(NULL AS double), CAST(NULL AS double), CAST(NULL AS double), CAST(NULL AS double), CAST(NULL AS varchar), CAST(NULL AS varchar))," +
                                "(CAST(NULL AS varchar), CAST(NULL AS double), CAST(NULL AS double), CAST(NULL AS double), CAST(10 AS double), CAST(NULL AS varchar), CAST(NULL AS varchar))");
            }
            finally {
                inPostgres(latestServer, handle -> handle.execute("DROP TABLE " + parentTable));
            }
        }
    }

    @Override
    @Test
    public void testView()
    {
        String tableName = "test_stats_view";
        executeInPostgres("CREATE OR REPLACE VIEW " + tableName + " AS SELECT orderkey, custkey, orderpriority, comment FROM orders");
        try {
            assertQuery(
                    "SHOW STATS FOR " + tableName,
                    "VALUES " +
                            "('orderkey', null, null, null, null, null, null)," +
                            "('custkey', null, null, null, null, null, null)," +
                            "('orderpriority', null, null, null, null, null, null)," +
                            "('comment', null, null, null, null, null, null)," +
                            "(null, null, null, null, null, null, null)");
            // It's not possible to ANALYZE a VIEW in PostgreSQL
        }
        finally {
            executeInPostgres("DROP VIEW " + tableName);
        }
    }

    @Override
    @Test
    public void testMaterializedView()
    {
        String tableName = "test_stats_materialized_view";
        executeInPostgres("DROP MATERIALIZED VIEW IF EXISTS " + tableName);
        executeInPostgres("" +
                "CREATE MATERIALIZED VIEW " + tableName + " " +
                "AS SELECT orderkey, custkey, orderpriority, comment FROM orders");
        try {
            gatherStats(tableName);
            assertQuery(
                    "SHOW STATS FOR " + tableName,
                    "VALUES " +
                            "('orderkey', null, 15000, 0, null, null, null)," +
                            "('custkey', null, 1000, 0, null, null, null)," +
                            "('orderpriority', 135000, 5, 0, null, null, null)," +
                            "('comment', 735000, 14995, 0, null, null, null)," +
                            "(null, null, null, null, 15000, null, null)");
        }
        finally {
            executeInPostgres("DROP MATERIALIZED VIEW " + tableName);
        }
    }

    @Override
    protected void testCaseColumnNames(String tableName)
    {
        executeInPostgres("" +
                "CREATE TABLE " + tableName + " " +
                "AS SELECT " +
                "  orderkey AS CASE_UNQUOTED_UPPER, " +
                "  custkey AS case_unquoted_lower, " +
                "  orderstatus AS cASe_uNQuoTeD_miXED, " +
                "  totalprice AS \"CASE_QUOTED_UPPER\", " +
                "  orderdate AS \"case_quoted_lower\"," +
                "  orderpriority AS \"CasE_QuoTeD_miXED\" " +
                "FROM orders");
        try {
            gatherStats(tableName);
            assertQuery(
                    "SHOW STATS FOR " + tableName,
                    "VALUES " +
                            "('case_unquoted_upper', null, 15000, 0, null, null, null)," +
                            "('case_unquoted_lower', null, 1000, 0, null, null, null)," +
                            "('case_unquoted_mixed', 30000, 3, 0, null, null, null)," +
                            "('case_quoted_upper', null, 14996, 0, null, null, null)," +
                            "('case_quoted_lower', null, 2401, 0, null, null, null)," +
                            "('case_quoted_mixed', 135000, 5, 0, null, null, null)," +
                            "(null, null, null, null, 15000, null, null)");
        }
        finally {
            executeInPostgres("DROP TABLE " + tableName);
        }
    }

    @Override
    @Test
    public void testNumericCornerCases()
    {
        try (TestTable table = fromColumns(
                getQueryRunner()::execute,
                "test_numeric_corner_cases_",
                ImmutableMap.<String, List<String>>builder()
                        .put("only_negative_infinity double", List.of("-infinity()", "-infinity()", "-infinity()", "-infinity()"))
                        .put("only_positive_infinity double", List.of("infinity()", "infinity()", "infinity()", "infinity()"))
                        .put("mixed_infinities double", List.of("-infinity()", "infinity()", "-infinity()", "infinity()"))
                        .put("mixed_infinities_and_numbers double", List.of("-infinity()", "infinity()", "-5.0", "7.0"))
                        .put("nans_only double", List.of("nan()", "nan()"))
                        .put("nans_and_numbers double", List.of("nan()", "nan()", "-5.0", "7.0"))
                        .put("large_doubles double", List.of("CAST(-50371909150609548946090.0 AS DOUBLE)", "CAST(50371909150609548946090.0 AS DOUBLE)")) // 2^77 DIV 3
                        .put("short_decimals_big_fraction decimal(16,15)", List.of("-1.234567890123456", "1.234567890123456"))
                        .put("short_decimals_big_integral decimal(16,1)", List.of("-123456789012345.6", "123456789012345.6"))
                        .put("long_decimals_big_fraction decimal(38,37)", List.of("-1.2345678901234567890123456789012345678", "1.2345678901234567890123456789012345678"))
                        .put("long_decimals_middle decimal(38,16)", List.of("-1234567890123456.7890123456789012345678", "1234567890123456.7890123456789012345678"))
                        .put("long_decimals_big_integral decimal(38,1)", List.of("-1234567890123456789012345678901234567.8", "1234567890123456789012345678901234567.8"))
                        .buildOrThrow(),
                "null")) {
            gatherStats(table.getName());
            assertQuery(
                    "SHOW STATS FOR " + table.getName(),
                    "VALUES " +
                            "('only_negative_infinity', null, 1, 0, null, null, null)," +
                            "('only_positive_infinity', null, 1, 0, null, null, null)," +
                            "('mixed_infinities', null, 2, 0, null, null, null)," +
                            "('mixed_infinities_and_numbers', null, 4.0, 0.0, null, null, null)," +
                            "('nans_only', null, 1.0, 0.5, null, null, null)," +
                            "('nans_and_numbers', null, 3.0, 0.0, null, null, null)," +
                            "('large_doubles', null, 2.0, 0.5, null, null, null)," +
                            "('short_decimals_big_fraction', null, 2.0, 0.5, null, null, null)," +
                            "('short_decimals_big_integral', null, 2.0, 0.5, null, null, null)," +
                            "('long_decimals_big_fraction', null, 2.0, 0.5, null, null, null)," +
                            "('long_decimals_middle', null, 2.0, 0.5, null, null, null)," +
                            "('long_decimals_big_integral', null, 2.0, 0.5, null, null, null)," +
                            "(null, null, null, null, 4, null, null)");
        }
    }

    private void executeInPostgres(String sql)
    {
        inPostgres(handle -> handle.execute(sql));
    }

    @Override
    protected void gatherStats(String tableName)
    {
        inPostgres(handle -> {
            handle.execute("ANALYZE " + tableName);
            for (int i = 0; i < 5; i++) {
                long actualCount = handle.createQuery("SELECT count(*) FROM " + tableName)
                        .mapTo(Long.class)
                        .one();
                long estimatedCount = handle.createQuery(format("SELECT reltuples FROM pg_class WHERE oid = '%s'::regclass::oid", tableName))
                        .mapTo(Long.class)
                        .one();
                if (actualCount == estimatedCount) {
                    return;
                }
                handle.execute("ANALYZE " + tableName);
            }
            throw new IllegalStateException("Stats not gathered"); // for small test tables reltuples should be exact
        });
    }

    private void gatherStatsPartitionedTable(String parentTableName, List<String> childTableNames)
    {
        String parameter = childTableNames.stream()
                .map(tableName -> format("'%s'::regclass::oid", tableName))
                .collect(joining(", "));
        inPostgres(handle -> {
            handle.execute("ANALYZE " + parentTableName);
            for (int i = 0; i < 5; i++) {
                long actualCount = handle.createQuery("SELECT count(*) FROM " + parentTableName)
                        .mapTo(Long.class)
                        .one();
                long estimatedCount = handle.createQuery(format("SELECT SUM(reltuples) FROM pg_class WHERE oid IN (%s)", parameter))
                        .mapTo(Long.class)
                        .one();
                if (actualCount == estimatedCount) {
                    return;
                }
                handle.execute("ANALYZE " + parentTableName);
            }
            throw new IllegalStateException("Stats not gathered"); // for small test tables reltuples should be exact
        });
    }

    private <E extends Exception> void inPostgres(HandleConsumer<E> callback)
            throws E
    {
        inPostgres(postgreSqlServer, callback);
    }

    private static <E extends Exception> void inPostgres(TestingPostgreSqlServer server, HandleConsumer<E> callback)
            throws E
    {
        Properties properties = new Properties();
        properties.setProperty("currentSchema", "tpch");
        properties.setProperty("user", server.getUser());
        properties.setProperty("password", server.getPassword());
        Jdbi.create(server.getJdbcUrl(), properties)
                .useHandle(callback);
    }
}
