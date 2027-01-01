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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.io.Resources;
import io.trino.Session;
import io.trino.plugin.iceberg.IcebergPlugin;
import io.trino.sql.planner.OptimizerConfig.JoinDistributionType;
import io.trino.sql.planner.OptimizerConfig.JoinReorderingStrategy;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.QueryRunner;
import io.trino.tests.tpch.TpchQueryRunner;
import io.trino.tpch.Customer;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.SystemSessionProperties.JOIN_DISTRIBUTION_TYPE;
import static io.trino.SystemSessionProperties.JOIN_REORDERING_STRATEGY;
import static io.trino.execution.v2.V2SessionProperties.V2_EXECUTION_ENABLED;
import static io.trino.sql.planner.v2.V2OptimizerSessionProperties.V2_OPTIMIZER_ENABLED;
import static io.trino.sql.planner.v2.V2OptimizerSessionProperties.V2_OPTIMIZER_TIMEOUT;
import static io.trino.testing.QueryAssertions.assertEqualsIgnoreOrder;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.nio.file.Files.createTempDirectory;
import static java.util.stream.Collectors.joining;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Checks that queries return the same rows with the V2 optimizer as with the default optimizer.
 */
final class TestOptimizerV2
        extends AbstractTestQueryFramework
{
    // The TPC-H specification creates a view, which cannot be part of a single statement
    private static final String TPCH_QUERY_15 =
            """
            WITH revenue AS (
                SELECT l_suppkey AS supplier_no, sum(l_extendedprice * (1 - l_discount)) AS total_revenue
                FROM lineitem
                WHERE l_shipdate >= DATE '1996-01-01' AND l_shipdate < DATE '1996-01-01' + INTERVAL '3' MONTH
                GROUP BY l_suppkey)
            SELECT s_suppkey, s_name, s_address, s_phone, total_revenue
            FROM supplier, revenue
            WHERE s_suppkey = supplier_no AND total_revenue = (SELECT max(total_revenue) FROM revenue)
            ORDER BY s_suppkey
            """;

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        QueryRunner queryRunner = TpchQueryRunner.builder()
                .addExtraProperty("experimental.v2-execution-enabled", "true")
                // The small tables have too few groups for the default
                .addExtraProperty("task.max-partial-aggregation-memory", "100kB")
                .build();
        // Sums of decimals do not depend on the order of the rows
        queryRunner.createCatalog("tpch_standard", "tpch", ImmutableMap.of(
                "tpch.column-naming", "STANDARD",
                "tpch.double-type-mapping", "DECIMAL"));
        // Has statistics, and allows a plan to read a table twice
        queryRunner.installPlugin(new IcebergPlugin());
        queryRunner.createCatalog("iceberg", "iceberg", ImmutableMap.of(
                "iceberg.catalog.type", "TESTING_FILE_METASTORE",
                "hive.metastore.catalog.dir", "local:///",
                "fs.local.enabled", "true",
                "local.location", createTempDirectory(queryRunner.getCoordinator().getBaseDataDir(), "iceberg").toString()));
        queryRunner.execute("CREATE SCHEMA iceberg.tiny");
        queryRunner.execute("CREATE TABLE iceberg.tiny.lineitem AS SELECT * FROM tpch.tiny.lineitem");
        queryRunner.execute("CREATE TABLE iceberg.tiny.lineitem_with_nulls AS SELECT returnflag, if(orderkey % 2 = 0, orderkey) AS orderkey, linenumber, quantity FROM tpch.tiny.lineitem");
        queryRunner.execute("CREATE TABLE iceberg.tiny.orders AS SELECT * FROM tpch.tiny.orders");
        // Values that could stand for a null are also there as values
        queryRunner.execute(
                """
                CREATE TABLE iceberg.tiny.nulls AS
                SELECT *
                FROM (VALUES
                    (1, BIGINT '0', '', nan(), ARRAY[1, NULL]),
                    (1, NULL, NULL, NULL, NULL),
                    (1, 7, 'a', 0e0, ARRAY[NULL, NULL]),
                    (1, 7, 'a', -0e0, ARRAY[2]),
                    (2, NULL, '', nan(), ARRAY[1, NULL]),
                    (NULL, NULL, 'b', 1e0, ARRAY[])) t(id, number, text, ratio, items)
                """);
        return queryRunner;
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22})
    void testTpch(int query)
            throws IOException
    {
        assertSameResults(tpchSession(), tpchQuery(query));
    }

    @Test
    void testTimeoutStillReturnsPlan()
            throws IOException
    {
        Session session = Session.builder(tpchSession())
                .setSystemProperty(V2_OPTIMIZER_TIMEOUT, "0s")
                .build();
        assertSameResults(session, tpchQuery(5));
        assertSameResults(session, tpchQuery(21));
    }

    @ParameterizedTest
    @EnumSource(JoinDistributionType.class)
    void testJoinReorderingStrategies(JoinDistributionType distributionType)
            throws IOException
    {
        for (JoinReorderingStrategy strategy : ImmutableList.of(JoinReorderingStrategy.NONE, JoinReorderingStrategy.ELIMINATE_CROSS_JOINS)) {
            Session session = Session.builder(tpchSession())
                    .setSystemProperty(JOIN_REORDERING_STRATEGY, strategy.name())
                    .setSystemProperty(JOIN_DISTRIBUTION_TYPE, distributionType.name())
                    .build();
            assertSameResults(session, tpchQuery(5));
            assertSameResults(session, tpchQuery(13));
            assertSameResults(session, tpchQuery(21));
        }
    }

    @Test
    void testManyTables()
    {
        // The tables are more than the search can reorder, and the first 35 have no condition in common. The outer join keeps its place.
        String tables = IntStream.range(0, 70)
                .mapToObj("region t%s"::formatted)
                .collect(joining(", "));
        String conditions = IntStream.range(0, 69)
                .mapToObj(table -> "t%s.regionkey = t%s.regionkey".formatted(table, table < 35 ? table + 35 : table + 1))
                .collect(joining(" AND "));
        assertSameResults(
                getSession(),
                """
                SELECT t0.name, t69.regionkey, nation.name
                FROM %s LEFT JOIN nation ON t69.regionkey = nation.regionkey AND nation.nationkey > 10, customer
                WHERE %s AND customer.custkey = t0.regionkey
                """.formatted(tables, conditions));
    }

    /**
     * Each step of a recursion is a copy of the query, which must keep the column that the subquery returns apart from the
     * same column of the outer query.
     */
    @Test
    void testOuterColumnInRecursion()
    {
        assertThat(query(
                withV2Optimizer(getSession()),
                """
                WITH RECURSIVE numbers (n, x) AS (
                    SELECT 1, 1
                    UNION ALL
                    SELECT n + 1, (SELECT n FROM region WHERE regionkey = 99) FROM numbers WHERE n < 3)
                SELECT * FROM numbers
                """))
                .matches("VALUES (1, 1), (2, NULL), (3, NULL)");
    }

    @Test
    void testTableFunction()
    {
        // The rows of the function can only be combined with those of a table after an exchange
        assertSameResults(
                getSession(),
                """
                SELECT sequential_number, count(*)
                FROM (SELECT sequential_number FROM TABLE(sequence(0, 100)) UNION ALL SELECT nationkey FROM nation)
                JOIN customer ON sequential_number = nationkey
                GROUP BY sequential_number
                """);
    }

    @Test
    void testJoinConditionThatFailsForRowsWithoutMatch()
    {
        // The nation with key 3 is not in Africa
        assertThat(computeScalar(
                withV2Optimizer(getSession()),
                """
                SELECT count(*)
                FROM customer
                JOIN nation ON customer.nationkey = nation.nationkey
                JOIN region ON nation.regionkey = region.regionkey AND 10 / (customer.nationkey - 3) = nation.regionkey + region.regionkey
                WHERE region.name = 'AFRICA'
                """))
                .isEqualTo(184L);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testNullSafeJoins(boolean v2Execution)
    {
        Session session = Session.builder(getSession())
                .setSystemProperty(V2_EXECUTION_ENABLED, String.valueOf(v2Execution))
                .build();
        // The build side filters the scan of the probe side, which must keep the nulls that match
        for (String column : ImmutableList.of("number", "text", "ratio", "items")) {
            for (String condition : ImmutableList.of("a.%1$s IS NOT DISTINCT FROM b.%1$s", "(a.%1$s = b.%1$s OR (a.%1$s IS NULL AND b.%1$s IS NULL))")) {
                assertSameJoinResults(session, "iceberg.tiny.nulls", condition.formatted(column));
                assertSameResults(session, "SELECT a.*, %1$s FROM iceberg.tiny.nulls a JOIN iceberg.tiny.nulls b ON %1$s".formatted(condition.formatted(column)));
            }
        }
        assertSameJoinResults(session, "iceberg.tiny.nulls", "COALESCE(a.number, 7) = b.number AND b.number IS NOT NULL");
        // Too many keys to list, so a Bloom filter has them
        String keys = "(SELECT DISTINCT orderkey FROM iceberg.tiny.lineitem_with_nulls)";
        assertSameResults(session, "SELECT count(*), sum(a.quantity), count(b.orderkey) FROM iceberg.tiny.lineitem_with_nulls a JOIN %s b ON a.orderkey IS NOT DISTINCT FROM b.orderkey".formatted(keys));
        assertSameResults(session, "SELECT count(*), sum(a.quantity), count(b.orderkey) FROM iceberg.tiny.lineitem_with_nulls a JOIN iceberg.tiny.orders b ON COALESCE(a.orderkey, 7) = b.orderkey");
    }

    private void assertSameJoinResults(Session session, String table, String condition)
    {
        for (String join : ImmutableList.of("JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN")) {
            assertSameResults(session, "SELECT a.*, b.* FROM %1$s a %2$s %1$s b ON a.id = b.id AND %3$s".formatted(table, join, condition));
        }
        for (String exists : ImmutableList.of("EXISTS", "NOT EXISTS")) {
            assertSameResults(session, "SELECT * FROM %1$s a WHERE %2$s (SELECT 1 FROM %1$s b WHERE %3$s)".formatted(table, exists, condition));
        }
    }

    @Test
    void testNotIn()
    {
        assertNotIn("custkey IS NOT NULL AND custkey NOT IN (SELECT custkey FROM orders WHERE custkey IS NOT NULL)");
        assertNotIn("nationkey > 0 AND nationkey NOT IN (SELECT orderkey FROM iceberg.tiny.lineitem_with_nulls WHERE quantity > 49 AND orderkey < 20)");
        assertNotIn("COALESCE(nationkey, 0) NOT IN (SELECT COALESCE(orderkey, 7) FROM iceberg.tiny.lineitem_with_nulls WHERE quantity > 49)");
        assertNotIn("nationkey BETWEEN 0 AND 20 AND nationkey NOT IN (SELECT count(*) FROM orders GROUP BY custkey)");
        assertNotIn("nationkey BETWEEN 0 AND 20 AND nationkey NOT IN (SELECT * FROM (VALUES BIGINT '1', 2, 3) WHERE rand() < 2)");

        // Either side can have a null
        assertNotIn("nationkey > 0 AND nationkey NOT IN (SELECT orderkey FROM iceberg.tiny.lineitem_with_nulls WHERE quantity > 49)");
        assertNotIn("if(nationkey > 5, nationkey) NOT IN (SELECT orderkey FROM iceberg.tiny.lineitem_with_nulls WHERE quantity > 49 AND orderkey < 20)");
        assertNotIn("nationkey > 0 AND nationkey NOT IN (SELECT region.regionkey FROM nation LEFT JOIN (SELECT * FROM region WHERE regionkey IS NOT NULL) region ON nation.regionkey = region.regionkey AND region.name > 'B')");
        assertNotIn("nationkey > 0 AND nationkey NOT IN (SELECT (SELECT regionkey FROM region WHERE name = 'ATLANTIS' AND regionkey IS NOT NULL))");
        // The connector only declares that the column has no nulls
        assertNotIn("custkey NOT IN (SELECT custkey FROM orders)");
    }

    private void assertNotIn(String predicate)
    {
        assertSameResults(getSession(), "SELECT count(*), sum(acctbal) FROM customer WHERE " + predicate);
    }

    @Test
    void testPartialAggregationBelowOuterJoin()
    {
        // Some nations have no matching customers. The join has a null for each of their partial results.
        @Language("SQL") String query =
                """
                SELECT nation.name, count(custkey), sum(custkey), sum(acctbal), avg(custkey), avg(acctbal), min(custkey), max(customer.name), max(custkey, 2), stddev(acctbal), approx_distinct(mktsegment)
                FROM nation
                LEFT JOIN customer ON nation.nationkey = customer.nationkey AND customer.nationkey < 20
                GROUP BY nation.name
                """;
        for (boolean v2Execution : ImmutableList.of(true, false)) {
            Session session = Session.builder(getSession())
                    .setSystemProperty(V2_EXECUTION_ENABLED, String.valueOf(v2Execution))
                    .build();
            assertThat((String) computeActual(withV2Optimizer(session), "EXPLAIN " + query).getOnlyValue())
                    .containsPattern("(?s)(Left|Right)Join.*Aggregate\\[type = PARTIAL");
            assertSameResults(session, query);
        }
    }

    @Test
    void testDistinctAggregationsWithGroupId()
    {
        // Stock rules turn these into an aggregation over the copies of the rows for several grouping sets
        assertSameResults(getSession(), "SELECT orderstatus, count(DISTINCT custkey) FROM orders GROUP BY ROLLUP (orderstatus)");
        // Without input, the set without keys still has one row
        assertSameResults(getSession(), "SELECT custkey, orderstatus, sum(DISTINCT orderkey), sum(DISTINCT shippriority), max(clerk) FROM orders WHERE custkey < 0 GROUP BY CUBE (custkey, orderstatus)");
        assertSameResults(getSession(), "SELECT returnflag, count(DISTINCT shipmode), sum(quantity) FROM lineitem GROUP BY returnflag");
        // The copies of the rows for the count are not partitioned by the key of the union anymore
        assertSameResults(getSession(), "SELECT count(*), count(DISTINCT orderkey) FROM (SELECT orderkey FROM lineitem UNION SELECT custkey FROM orders)");
    }

    @Test
    void testDistinctRowsAggregatedFirst()
    {
        assertSameResults(getSession(), "SELECT orderstatus, sum(totalprice), count(*), avg(shippriority), min(clerk), bool_or(custkey > 1000), count(DISTINCT custkey) FROM orders GROUP BY orderstatus");
        // The distinct argument is also a grouping key and an argument of the other aggregations
        assertSameResults(getSession(), "SELECT custkey, count(*), sum(custkey), count(DISTINCT custkey) FROM orders GROUP BY custkey");
        // The largest values of the parts are not the largest values of the group
        assertSameResults(getSession(), "SELECT orderstatus, max(totalprice, 3), min(totalprice, 2), count(DISTINCT custkey) FROM orders GROUP BY orderstatus");
        // Without values the average is null, and without input the counts are zero
        assertSameResults(getSession(), "SELECT returnflag, avg(orderkey), count(orderkey), count(DISTINCT linenumber) FROM iceberg.tiny.lineitem_with_nulls WHERE orderkey IS NULL GROUP BY returnflag");
        assertSameResults(getSession(), "SELECT count(*), count_if(orderkey > 5), avg(orderkey), max(linenumber), count(DISTINCT orderkey) FROM iceberg.tiny.lineitem_with_nulls WHERE quantity < 0");
    }

    @Test
    void testGroupingSetsWithManyGroups()
    {
        // The estimate is the same for both flags, but all lines with the second one were shipped later
        for (String returnFlag : ImmutableList.of("R", "N")) {
            @Language("SQL") String query =
                    """
                    SELECT returnflag, orderkey, linenumber, sum(quantity), count(*)
                    FROM iceberg.tiny.lineitem
                    WHERE returnflag = '%s' AND shipdate < DATE '1995-01-01'
                    GROUP BY ROLLUP (returnflag, orderkey, linenumber)
                    """.formatted(returnFlag);
            // The sets with the order key are complete after the first exchange, and the others are computed apart from them
            assertThat((String) computeActual(withV2Optimizer(getSession()), "EXPLAIN " + query).getOnlyValue())
                    .containsPattern("(?s)GroupId.*GroupId");
            assertSameResults(getSession(), query);
        }

        // One task would have to compute the groups of half of the lines
        @Language("SQL") String queryWithNulls = "SELECT returnflag, orderkey, linenumber, sum(quantity) FROM iceberg.tiny.lineitem_with_nulls GROUP BY ROLLUP (returnflag, orderkey, linenumber)";
        assertThat((String) computeActual(withV2Optimizer(getSession()), "EXPLAIN " + queryWithNulls).getOnlyValue())
                .doesNotContainPattern("(?s)GroupId.*GroupId");
    }

    @Test
    void testRandomQueries()
    {
        for (int seed = 0; seed < 100; seed++) {
            String query = new RandomQuery(seed).generate();
            // Both engines can run the plans
            Session session = Session.builder(getSession())
                    .setSystemProperty(V2_EXECUTION_ENABLED, "" + (seed % 4 != 0))
                    .build();
            try {
                assertSameResults(session, query);
            }
            catch (Throwable e) {
                throw new AssertionError("Failed for seed %s: %s".formatted(seed, query), e);
            }
        }
    }

    private void assertSameResults(Session session, @Language("SQL") String query)
    {
        assertEqualsIgnoreOrder(
                computeActual(withV2Optimizer(session), query),
                computeActual(session, query));
    }

    private static Session withV2Optimizer(Session session)
    {
        return Session.builder(session)
                .setSystemProperty(V2_OPTIMIZER_ENABLED, "true")
                .build();
    }

    private Session tpchSession()
    {
        return Session.builder(getSession())
                .setCatalog("tpch_standard")
                .build();
    }

    private static String tpchQuery(int query)
            throws IOException
    {
        if (query == 15) {
            return TPCH_QUERY_15;
        }
        return Resources.toString(Customer.class.getResource("/io/trino/tpch/queries/q%s.sql".formatted(query)), UTF_8);
    }

    /**
     * Joins random tables along their foreign keys, and puts filters, subqueries, aggregations, window
     * functions, unions, sorts and limits around them.
     */
    static final class RandomQuery
    {
        private record ForeignKey(String table, String referencedTable, List<String> columns) {}

        private static final List<ForeignKey> FOREIGN_KEYS = ImmutableList.of(
                new ForeignKey("nation", "region", ImmutableList.of("regionkey")),
                new ForeignKey("supplier", "nation", ImmutableList.of("nationkey")),
                new ForeignKey("customer", "nation", ImmutableList.of("nationkey")),
                new ForeignKey("orders", "customer", ImmutableList.of("custkey")),
                new ForeignKey("lineitem", "orders", ImmutableList.of("orderkey")),
                new ForeignKey("lineitem", "partsupp", ImmutableList.of("partkey", "suppkey")),
                new ForeignKey("lineitem", "supplier", ImmutableList.of("suppkey")),
                new ForeignKey("partsupp", "part", ImmutableList.of("partkey")));
        private static final List<String> JOIN_TYPES = ImmutableList.of("JOIN", "JOIN", "JOIN", "JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN");

        private final Random random;
        private final List<String> tables = new ArrayList<>();
        // The foreign key columns of all tables. These are the columns that the rest of the query uses.
        private final List<String> columns = new ArrayList<>();

        RandomQuery(int seed)
        {
            random = new Random(seed);
        }

        public String generate()
        {
            String from = "FROM " + joins() + where();
            String key = any(columns);
            String otherKey = any(columns);
            String value = any(columns);
            return switch (random.nextInt(10)) {
                case 0 -> "SELECT count(*), sum(%s), min(%s), count(DISTINCT %s) %s".formatted(value, key, otherKey, from);
                case 1 -> "SELECT %s AS k, count(*), sum(%s) AS s %s GROUP BY %s HAVING count(*) > 1".formatted(key, value, from, key);
                case 2 -> "SELECT %s AS a, %s AS b, count(*), max(%s) %s GROUP BY ROLLUP (%s, %s)".formatted(key, otherKey, value, from, key, otherKey);
                case 3 -> "SELECT %s AS k, count(DISTINCT %s), count(DISTINCT %s) %s GROUP BY %s ORDER BY k LIMIT %s".formatted(key, otherKey, value, from, key, random.nextInt(1, 50));
                case 4 -> "SELECT %s %s ORDER BY %s LIMIT %s".formatted(
                        selectColumns(),
                        from,
                        IntStream.rangeClosed(1, columns.size()).mapToObj(Integer::toString).collect(joining(", ")),
                        random.nextInt(1, 200));
                case 5 -> "SELECT r, count(*), sum(v) FROM (SELECT rank() OVER (PARTITION BY %s ORDER BY %s) AS r, %s AS v %s) WHERE r <= 3 GROUP BY r".formatted(key, otherKey, value, from);
                case 6 -> "SELECT k, count(*) FROM (SELECT %s AS k %s UNION ALL SELECT %s %s) GROUP BY k".formatted(key, from, otherKey, from);
                case 7 -> "SELECT count(*), sum(k) FROM (SELECT DISTINCT %s AS k, %s AS v %s)".formatted(key, value, from);
                case 8 -> "SELECT coalesce(%s, 0), %s, count(%s), sum(%s + 1) %s GROUP BY 1, 2".formatted(key, otherKey, key, value, from);
                case 9 -> "WITH t AS (SELECT %s AS a, %s AS b, count(*) AS c, sum(%s) AS s %s GROUP BY 1, 2) ".formatted(key, otherKey, value, from) +
                        "SELECT x.b, count(*), sum(y.s) FROM t x JOIN t y ON x.a = y.%s WHERE y.c > %s AND x.b IN (SELECT %s FROM t) GROUP BY x.b".formatted(
                                any(ImmutableList.of("a", "b")),
                                random.nextInt(3),
                                any(ImmutableList.of("a", "b")));
                default -> throw new IllegalStateException();
            };
        }

        private String joins()
        {
            StringBuilder joins = new StringBuilder(addTable(any(FOREIGN_KEYS).table()));
            int joinCount = random.nextInt(4);
            for (int i = 0; i < joinCount; i++) {
                // Every table is used once, because joining a table to itself on a foreign key returns too many rows
                List<ForeignKey> candidates = FOREIGN_KEYS.stream()
                        .filter(key -> tables.contains(key.table()) != tables.contains(key.referencedTable()))
                        .collect(toImmutableList());
                if (candidates.isEmpty()) {
                    break;
                }
                ForeignKey foreignKey = any(candidates);
                String newTable = tables.contains(foreignKey.table()) ? foreignKey.referencedTable() : foreignKey.table();
                // An expression that is a join key is computed between two joins
                String key = random.nextInt(4) == 0 ? "coalesce(%s.%s, 0)" : "%s.%s";
                String condition = foreignKey.columns().stream()
                        .map(column -> (key + " = %s.%s").formatted(foreignKey.table(), column, foreignKey.referencedTable(), column))
                        .collect(joining(" AND "));
                joins.append(" %s %s ON %s".formatted(any(JOIN_TYPES), addTable(newTable), condition));
                if (random.nextInt(4) == 0) {
                    joins.append(" AND " + simplePredicate());
                }
            }
            return joins.toString();
        }

        private String addTable(String table)
        {
            tables.add(table);
            FOREIGN_KEYS.stream()
                    .filter(key -> key.table().equals(table) || key.referencedTable().equals(table))
                    .flatMap(key -> key.columns().stream())
                    .distinct()
                    .map(column -> table + "." + column)
                    .forEach(columns::add);
            return table;
        }

        private String where()
        {
            return switch (random.nextInt(3)) {
                case 0 -> "";
                case 1 -> " WHERE " + predicate();
                case 2 -> " WHERE %s AND %s".formatted(predicate(), predicate());
                default -> throw new IllegalStateException();
            };
        }

        private String predicate()
        {
            String column = any(columns);
            return switch (random.nextInt(10)) {
                case 0 -> "%s IN (SELECT nationkey FROM nation WHERE name LIKE '%%A%%')".formatted(column);
                case 1 -> "%s NOT IN (SELECT regionkey FROM region WHERE regionkey > 1)".formatted(column);
                case 2 -> "EXISTS (SELECT 1 FROM supplier s WHERE s.suppkey = %s)".formatted(column);
                case 3 -> "%s > (SELECT avg(nationkey) FROM nation)".formatted(column);
                case 4 -> "NOT EXISTS (SELECT 1 FROM supplier s WHERE s.suppkey = %s)".formatted(column);
                case 5 -> "%s EXISTS (SELECT 1 FROM partsupp ps WHERE ps.suppkey = %s AND ps.partkey <> %s)".formatted(random.nextBoolean() ? "NOT" : "", column, any(columns));
                default -> simplePredicate();
            };
        }

        /**
         * Returns a predicate without a subquery, which can also be part of a join condition.
         */
        private String simplePredicate()
        {
            String column = any(columns);
            return switch (random.nextInt(7)) {
                case 0 -> "%s < %s".formatted(column, random.nextInt(1, 200));
                case 1 -> "%s %% %s = 0".formatted(column, random.nextInt(2, 5));
                case 2 -> "%s <> %s".formatted(column, any(columns));
                case 3 -> "(%s < %s OR %s > 10)".formatted(column, random.nextInt(1, 50), any(columns));
                case 4 -> "%s IS NULL".formatted(column);
                case 5 -> "%s IS NOT DISTINCT FROM %s".formatted(column, any(columns));
                case 6 -> "coalesce(%s, 0) < %s".formatted(column, random.nextInt(1, 200));
                default -> throw new IllegalStateException();
            };
        }

        private String selectColumns()
        {
            return String.join(", ", columns);
        }

        private <T> T any(List<T> values)
        {
            return values.get(random.nextInt(values.size()));
        }
    }
}
