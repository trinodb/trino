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
package io.trino.plugin.memory;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.primitives.Ints;
import io.trino.Session;
import io.trino.execution.QueryStats;
import io.trino.operator.OperatorStats;
import io.trino.plugin.base.metrics.LongCount;
import io.trino.spi.QueryId;
import io.trino.spi.metrics.Count;
import io.trino.spi.metrics.Metrics;
import io.trino.sql.planner.OptimizerConfig.JoinDistributionType;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.testing.BaseConnectorTest;
import io.trino.testing.QueryRunner;
import io.trino.testing.QueryRunner.MaterializedResultWithPlan;
import io.trino.testing.TestingConnectorBehavior;
import io.trino.testing.sql.TestTable;
import io.trino.tpch.TpchTable;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.Comparator;
import java.util.List;
import java.util.Optional;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.SystemSessionProperties.ENABLE_DYNAMIC_FILTERING;
import static io.trino.SystemSessionProperties.JOIN_DISTRIBUTION_TYPE;
import static io.trino.SystemSessionProperties.JOIN_SHORT_CIRCUIT_ENABLED;
import static io.trino.SystemSessionProperties.LEGACY_VARCHAR_TO_CHAR_COERCION;
import static io.trino.sql.planner.OptimizerConfig.JoinDistributionType.BROADCAST;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static io.trino.type.collation.CollationRegistry.collationRegistry;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestMemoryConnectorTest
        extends BaseConnectorTest
{
    private static final int LINEITEM_COUNT = 60175;
    private static final int PART_COUNT = 2000;

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        return MemoryQueryRunner.builder()
                .addExtraProperties(ImmutableMap.<String, String>builder()
                        // Adjust DF limits to test edge cases
                        .put("dynamic-filtering.max-distinct-values-per-driver", "100")
                        .put("dynamic-filtering.range-row-limit-per-driver", "100000")
                        .put("dynamic-filtering.max-size-per-driver", "100kB")
                        .put("dynamic-filtering.partitioned.max-distinct-values-per-driver", "100")
                        .put("dynamic-filtering.partitioned.range-row-limit-per-driver", "100000")
                        .put("dynamic-filtering.partitioned.max-size-per-driver", "50kB")
                        // apply dynamic row filters regardless of selectivity to keep the probe row counts
                        // in the dynamic filtering tests exact
                        .put("dynamic-row-filtering.selectivity-threshold", "1.0")
                        // disable semi join to inner join rewrite to test semi join operators explicitly
                        .put("optimizer.rewrite-filtering-semi-join-to-inner-join", "false")
                        // enable CREATE FUNCTION
                        .put("sql.path", "memory.functions")
                        .put("sql.default-function-catalog", "memory")
                        .put("sql.default-function-schema", "functions")
                        .buildOrThrow())
                .setInitialTables(
                        ImmutableSet.<TpchTable<?>>builder()
                                .addAll(REQUIRED_TPCH_TABLES)
                                .add(TpchTable.PART)
                                .add(TpchTable.LINE_ITEM)
                                .build())
                .build();
    }

    @Override
    protected boolean hasBehavior(TestingConnectorBehavior connectorBehavior)
    {
        return switch (connectorBehavior) {
            case SUPPORTS_CREATE_FUNCTION,
                 SUPPORTS_TRUNCATE -> true;
            case SUPPORTS_ADD_COLUMN_WITH_POSITION,
                 SUPPORTS_ADD_FIELD,
                 SUPPORTS_AGGREGATION_PUSHDOWN,
                 SUPPORTS_CREATE_MATERIALIZED_VIEW,
                 SUPPORTS_DELETE,
                 SUPPORTS_DEREFERENCE_PUSHDOWN,
                 SUPPORTS_DROP_COLUMN,
                 SUPPORTS_MERGE,
                 SUPPORTS_PREDICATE_PUSHDOWN,
                 SUPPORTS_RENAME_FIELD,
                 SUPPORTS_SET_COLUMN_TYPE,
                 SUPPORTS_TOPN_PUSHDOWN,
                 SUPPORTS_UPDATE -> false;
            default -> super.hasBehavior(connectorBehavior);
        };
    }

    @Override
    protected TestTable createTableWithDefaultColumns()
    {
        return newTrinoTable(
                "test_default_columns",
                """
                (col_required BIGINT NOT NULL,
                col_nullable BIGINT,
                col_default BIGINT DEFAULT 43,
                col_nonnull_default BIGINT DEFAULT 42 NOT NULL,
                col_required2 BIGINT NOT NULL)
                """);
    }

    @Test
    public void testCreateTableWhenTableIsAlreadyCreated()
    {
        @Language("SQL") String createTableSql = "CREATE TABLE nation AS SELECT * FROM tpch.tiny.nation";

        // it has to be RuntimeException as FailureInfo$FailureException is private
        assertThatThrownBy(() -> assertUpdate(createTableSql))
                .isInstanceOf(RuntimeException.class)
                .hasMessage("line 1:1: Destination table 'memory.default.nation' already exists");
    }

    @Test
    public void testSelect()
    {
        assertUpdate("CREATE TABLE test_select AS SELECT * FROM tpch.tiny.nation", "SELECT count(*) FROM nation");

        assertQuery("SELECT * FROM test_select ORDER BY nationkey", "SELECT * FROM nation ORDER BY nationkey");

        assertUpdate("INSERT INTO test_select SELECT * FROM tpch.tiny.nation", 25L);

        assertUpdate("INSERT INTO test_select SELECT * FROM tpch.tiny.nation", 25L);

        assertThat(computeScalar("SELECT count(*) FROM test_select")).isEqualTo(75L);
    }

    @Test
    public void testCustomMetricsScanFilter()
    {
        Metrics metrics = collectCustomMetrics("SELECT partkey FROM part WHERE partkey % 1000 > 0");
        assertThat(metrics.getMetrics()).containsEntry("rows", new LongCount(PART_COUNT));
        assertThat(metrics.getMetrics()).containsEntry("started", metrics.getMetrics().get("finished"));
        assertThat(((Count<?>) metrics.getMetrics().get("finished")).getTotal()).isGreaterThan(0);
    }

    @Test
    public void testCustomMetricsScanOnly()
    {
        Metrics metrics = collectCustomMetrics("SELECT partkey FROM part");
        assertThat(metrics.getMetrics()).containsEntry("rows", new LongCount(PART_COUNT));
        assertThat(metrics.getMetrics()).containsEntry("started", metrics.getMetrics().get("finished"));
        assertThat(((Count<?>) metrics.getMetrics().get("finished")).getTotal()).isGreaterThan(0);
    }

    @Test
    public void testExplainCustomMetricsScanOnly()
    {
        assertExplainAnalyze(
                "EXPLAIN ANALYZE VERBOSE SELECT partkey FROM part",
                "'rows' = LongCount\\{total=2000}");
    }

    @Test
    public void testExplainCustomMetricsScanFilter()
    {
        assertExplainAnalyze(
                "EXPLAIN ANALYZE VERBOSE SELECT partkey FROM part WHERE partkey % 1000 > 0",
                "'rows' = LongCount\\{total=2000}");
    }

    private Metrics collectCustomMetrics(String sql)
    {
        QueryRunner runner = getQueryRunner();
        MaterializedResultWithPlan result = runner.executeWithPlan(getSession(), sql);
        return runner
                .getCoordinator()
                .getQueryManager()
                .getFullQueryInfo(result.queryId())
                .getQueryStats()
                .getOperatorSummaries()
                .stream()
                .map(OperatorStats::getConnectorMetrics)
                .reduce(Metrics.EMPTY, Metrics::mergeWith);
    }

    @Test
    @Timeout(30)
    public void testPhysicalInputPositions()
    {
        MaterializedResultWithPlan result = getDistributedQueryRunner().executeWithPlan(
                getSession(),
                "SELECT * FROM lineitem JOIN tpch.tiny.supplier ON lineitem.suppkey = supplier.suppkey " +
                        "AND supplier.name = 'Supplier#000000001'");
        assertThat(result.result().getRowCount()).isEqualTo(615);

        OperatorStats probeStats = getScanOperatorStats(getDistributedQueryRunner(), result.queryId()).stream()
                .findFirst().orElseThrow(); // there should be two: one for lineitem and one for supplier
        assertThat(probeStats.getOutputPositions()).isEqualTo(615);
        assertThat(probeStats.getInputPositions()).isEqualTo(LINEITEM_COUNT);
        assertThat(probeStats.getPhysicalInputPositions()).isEqualTo(LINEITEM_COUNT);
    }

    @Test
    public void testJoinOnCollatedKeys()
    {
        // Probe rows that differ from a build value only in case match it under the collation, for
        // every join distribution and for a semi join
        try (TestTable probe = newTrinoTable("test_collated_probe", "(name varchar)", ImmutableList.of("'Alice'", "'ALICE'", "'bob'"));
                TestTable build = newTrinoTable("test_collated_build", "(name varchar)", ImmutableList.of("'alice'"))) {
            for (JoinDistributionType joinDistributionType : JoinDistributionType.values()) {
                assertQuery(
                        noJoinReordering(joinDistributionType),
                        """
                        SELECT p.name FROM %s p JOIN %s b
                        ON p.name COLLATE unicode_ci = b.name COLLATE unicode_ci
                        """.formatted(probe.getName(), build.getName()),
                        "VALUES 'Alice', 'ALICE'");
                assertQuery(
                        noJoinReordering(joinDistributionType),
                        """
                        SELECT p.name FROM %s p
                        WHERE p.name COLLATE unicode_ci IN (SELECT b.name COLLATE unicode_ci FROM %s b)
                        """.formatted(probe.getName(), build.getName()),
                        "VALUES 'Alice', 'ALICE'");
            }
        }
    }

    @Test
    public void testCollatedColumns()
    {
        try (TestTable table = newTrinoTable("test_collated_column", "(name varchar(10) COLLATE unicode_ci, id bigint)", ImmutableList.of("'Alice', 1", "'ALICE', 2", "'bob', 3", "'Bob', 4"))) {
            assertThat(query("SELECT COLLATION FOR (name) FROM %s LIMIT 1".formatted(table.getName())))
                    .matches("VALUES varchar 'unicode_ci'");
            // a literal compares under the column's collation, and the predicate is not a domain
            assertQuery("SELECT id FROM %s WHERE name = 'alice'".formatted(table.getName()), "VALUES 1, 2");
            assertQuery("SELECT id FROM %s WHERE name IN ('BOB')".formatted(table.getName()), "VALUES 3, 4");
            assertQuery("SELECT id FROM %s WHERE name BETWEEN 'a' AND 'az'".formatted(table.getName()), "VALUES 1, 2");
            assertQuery("SELECT count(DISTINCT name) FROM %s".formatted(table.getName()), "VALUES 2");
            assertThat(query("SELECT name FROM %s WHERE name = 'alice'".formatted(table.getName())))
                    .isNotFullyPushedDown(FilterNode.class);
            assertThat((String) computeScalar("SHOW CREATE TABLE " + table.getName()))
                    .contains("name varchar(10) COLLATE unicode_ci");
            assertThat(query("SELECT data_type, collation_name FROM information_schema.columns WHERE table_name = '%s'".formatted(table.getName())))
                    .matches("VALUES (varchar 'varchar(10) COLLATE \"unicode_ci\"', varchar 'unicode_ci'), (varchar 'bigint', NULL)");
            assertThat(query("DESCRIBE " + table.getName()))
                    .result()
                    .projected("Column", "Type")
                    .matches("VALUES (varchar 'name', varchar 'varchar(10) COLLATE \"unicode_ci\"'), (varchar 'id', varchar 'bigint')");
        }
    }

    @Test
    public void testJoinOnCollatedColumns()
    {
        // A dynamic filter collects build values and is evaluated on the probe side with code point
        // comparisons, which would drop probe rows that differ from a build value only in case
        try (TestTable probe = newTrinoTable("test_collated_probe_column", "(name varchar COLLATE unicode_ci)", ImmutableList.of("'Alice'", "'ALICE'", "'bob'"));
                TestTable build = newTrinoTable("test_collated_build_column", "(name varchar COLLATE unicode_ci)", ImmutableList.of("'alice'"))) {
            for (JoinDistributionType joinDistributionType : JoinDistributionType.values()) {
                assertQuery(
                        noJoinReordering(joinDistributionType),
                        "SELECT CAST(p.name AS varchar) FROM %s p JOIN %s b ON p.name = b.name".formatted(probe.getName(), build.getName()),
                        "VALUES 'Alice', 'ALICE'");
                assertQuery(
                        noJoinReordering(joinDistributionType),
                        "SELECT CAST(p.name AS varchar) FROM %s p WHERE p.name IN (SELECT name FROM %s)".formatted(probe.getName(), build.getName()),
                        "VALUES 'Alice', 'ALICE'");
                // a subquery column of the value's collation, built from a literal
                assertQuery(
                        noJoinReordering(joinDistributionType),
                        "SELECT CAST(p.name AS varchar) FROM %s p WHERE p.name IN (SELECT 'aLiCe' COLLATE unicode_ci)".formatted(probe.getName()),
                        "VALUES 'Alice', 'ALICE'");
            }
            // a reference to a literal subquery column is implicit, so it does not yield
            assertQueryFails("SELECT p.name FROM %s p WHERE p.name IN (SELECT 'aLiCe')".formatted(probe.getName()), ".*Collations \\[ucs_basic, unicode_ci\\] conflict.*");
            // grouping, sorting, and partitioning compare collation keys rather than strings
            assertThat((String) computeScalar("EXPLAIN SELECT name, count(*) FROM %s GROUP BY name".formatted(probe.getName())))
                    .contains("$collation_key")
                    .contains("any_value");
            // a TopN compares the strings, since it compares most rows only with its current bound
            assertThat((String) computeScalar("EXPLAIN SELECT name FROM %s ORDER BY name LIMIT 2".formatted(probe.getName())))
                    .doesNotContain("$collation_key");
            for (String query : new String[] {
                    "SELECT name FROM %s ORDER BY name",
                    "SELECT name, row_number() OVER (PARTITION BY name) FROM %s",
                    "SELECT name FROM (SELECT name, row_number() OVER (PARTITION BY name ORDER BY name) r FROM %s) WHERE r <= 1",
            }) {
                assertThat((String) computeScalar("EXPLAIN " + query.formatted(probe.getName())))
                        .as(query)
                        .contains("$collation_key");
            }
            // no dynamic filter is planned on a collated key, while one is on an uncollated key
            assertThat((String) computeScalar("EXPLAIN SELECT p.name FROM %s p JOIN %s b ON p.name = b.name".formatted(probe.getName(), build.getName())))
                    .doesNotContain("dynamicFilters");
            assertThat((String) computeScalar("EXPLAIN SELECT p.name FROM %s p WHERE p.name IN (SELECT name FROM %s)".formatted(probe.getName(), build.getName())))
                    .doesNotContain("dynamicFilters");
        }
        try (TestTable probe = newTrinoTable("test_uncollated_probe_column", "(name varchar)", ImmutableList.of("'Alice'"));
                TestTable build = newTrinoTable("test_uncollated_build_column", "(name varchar)", ImmutableList.of("'alice'"))) {
            assertThat((String) computeScalar("EXPLAIN SELECT p.name FROM %s p JOIN %s b ON p.name = b.name".formatted(probe.getName(), build.getName())))
                    .contains("dynamicFilters");
        }
    }

    @Test
    public void testDescribeCollatedTypes()
    {
        // clients see a collated string as its type without the collation, as in result columns
        Session session = Session.builder(getSession())
                .addPreparedStatement("collated", "SELECT CAST('a' AS varchar(10)) COLLATE unicode_ci x, ARRAY[CAST('a' AS varchar) COLLATE unicode] y, ? z")
                .build();
        assertThat(query(session, "DESCRIBE OUTPUT collated"))
                .result()
                .projected("Column Name", "Type")
                .skippingTypesCheck()
                .matches("VALUES ('x', 'varchar(10)'), ('y', 'array(varchar)'), ('z', 'unknown')");
        Session input = Session.builder(getSession())
                .addPreparedStatement("collated_input", "SELECT 1 FROM (VALUES CAST('a' AS varchar(10)) COLLATE unicode_ci) t(x) WHERE x = ?")
                .build();
        assertThat(query(input, "DESCRIBE INPUT collated_input"))
                .skippingTypesCheck()
                .matches("VALUES (0, 'varchar(10)')");
    }

    @Test
    public void testNestedCollatedColumns()
    {
        // a value is stored in a nested collated column as in a top-level one, taking the column's collation
        try (TestTable table = newTrinoTable("test_nested_collated", "(id bigint, names array(varchar COLLATE unicode_ci), person row(name varchar COLLATE unicode_ci), tags map(varchar, varchar COLLATE unicode_ci))")) {
            assertUpdate("INSERT INTO %s VALUES (1, ARRAY['Alice'], ROW('Alice'), MAP(ARRAY['k'], ARRAY['Alice']))".formatted(table.getName()), 1);
            assertUpdate("INSERT INTO %s SELECT 2, ARRAY[x], ROW(x), MAP(ARRAY['k'], ARRAY[x]) FROM (VALUES 'ALICE' COLLATE unicode) t(x)".formatted(table.getName()), 1);
            assertQuery("SELECT count(*) FROM %s WHERE names[1] = 'alice'".formatted(table.getName()), "VALUES 2");
            assertQuery("SELECT count(*) FROM %s WHERE person.name = 'alice'".formatted(table.getName()), "VALUES 2");
            assertQuery("SELECT count(*) FROM %s WHERE tags['k'] = 'alice'".formatted(table.getName()), "VALUES 2");
            assertQuery("SELECT count(DISTINCT person.name) FROM %s".formatted(table.getName()), "VALUES 1");
        }
    }

    @Test
    public void testCollationCatalog()
    {
        assertQuery("SELECT collation_name, pad_attribute FROM information_schema.collations", "VALUES ('ucs_basic', 'NO PAD'), ('ucs_basic_pad', 'PAD SPACE'), ('unicode', 'NO PAD'), ('unicode_ci', 'NO PAD'), ('unicode_ci_pad', 'PAD SPACE'), ('unicode_pad', 'PAD SPACE')");
        // the name of an expression's collation is listed
        assertQuery("SELECT count(*) FROM information_schema.collations WHERE collation_name = COLLATION FOR ('a' COLLATE unicode_ci)", "VALUES 1");
        // collations and the one character set are not schema objects
        assertQuery("SELECT count(*) FROM information_schema.collations WHERE collation_catalog IS NULL AND collation_schema IS NULL", "VALUES 6");
        assertQuery(
                "SELECT * FROM information_schema.character_sets",
                "VALUES (NULL, NULL, 'UTF8', 'UCS', 'UTF8', NULL, NULL, 'ucs_basic')");
        assertQuery(
                "SELECT * FROM information_schema.collation_character_set_applicability",
                "VALUES (NULL, NULL, 'ucs_basic', NULL, NULL, 'UTF8'), (NULL, NULL, 'ucs_basic_pad', NULL, NULL, 'UTF8'), (NULL, NULL, 'unicode', NULL, NULL, 'UTF8'), (NULL, NULL, 'unicode_ci', NULL, NULL, 'UTF8'), (NULL, NULL, 'unicode_ci_pad', NULL, NULL, 'UTF8'), (NULL, NULL, 'unicode_pad', NULL, NULL, 'UTF8')");
        // every character string column has a collation, including the default one
        assertQuery("SELECT collation_catalog, collation_schema, collation_name FROM information_schema.columns WHERE table_schema = 'information_schema' AND table_name = 'collations' AND column_name = 'collation_name'", "VALUES (NULL, NULL, 'ucs_basic')");
    }

    @Test
    public void testCollatedColumnDdl()
    {
        try (TestTable table = newTrinoTable("test_collated_ddl", "(id bigint)")) {
            assertUpdate("ALTER TABLE %s ADD COLUMN name varchar COLLATE unicode".formatted(table.getName()));
            assertThat(query("SELECT data_type FROM information_schema.columns WHERE table_name = '%s' AND column_name = 'name'".formatted(table.getName())))
                    .matches("VALUES varchar 'varchar COLLATE \"unicode\"'");
        }
        // only character strings have a collation
        assertQueryFails("CREATE TABLE test_collated_bigint (x bigint COLLATE unicode)", "COLLATE is not supported for type bigint");
        assertQueryFails("CREATE TABLE test_collated_bigint (x array(bigint COLLATE unicode))", "COLLATE is not supported for type bigint");
        assertUpdate("CREATE TABLE test_collated_ctas AS SELECT 'Alice' COLLATE unicode_ci name", 1);
        try {
            assertQuery("SELECT count(*) FROM test_collated_ctas WHERE name = 'ALICE'", "VALUES 1");
        }
        finally {
            assertUpdate("DROP TABLE test_collated_ctas");
        }
    }

    @Test
    public void testPadSpaceColumns()
    {
        try (TestTable table = newTrinoTable(
                "test_pad_space_column",
                "(code varchar(10) COLLATE ucs_basic_pad, name varchar COLLATE unicode_ci_pad, id bigint)",
                ImmutableList.of("'A1', 'Alice', 1", "'A1  ', 'ALICE ', 2", "'a1', 'bob', 3", "' A1', 'Bob   ', 4"))) {
            // trailing spaces are disregarded by comparisons, grouping, and joins
            assertQuery("SELECT id FROM %s WHERE code = 'A1'".formatted(table.getName()), "VALUES 1, 2");
            assertQuery("SELECT id FROM %s WHERE code = 'A1   '".formatted(table.getName()), "VALUES 1, 2");
            assertQuery("SELECT id FROM %s WHERE name = 'alice'".formatted(table.getName()), "VALUES 1, 2");
            assertQuery("SELECT count(DISTINCT code), count(DISTINCT name) FROM %s".formatted(table.getName()), "VALUES (3, 2)");
            assertQuery("SELECT count(*) FROM %1$s a JOIN %1$s b ON a.code = b.code".formatted(table.getName()), "VALUES 6");
            assertQuery("SELECT id FROM %s ORDER BY code DESC, id".formatted(table.getName()), "VALUES 3, 1, 2, 4");
            // the predicate is not a domain, since equal values need not be identical
            assertThat(query("SELECT id FROM %s WHERE code = 'A1'".formatted(table.getName())))
                    .isNotFullyPushedDown(FilterNode.class);

            assertThat(query("SELECT COLLATION FOR (code) FROM %s LIMIT 1".formatted(table.getName())))
                    .matches("VALUES varchar 'ucs_basic_pad'");
            assertThat((String) computeScalar("SHOW CREATE TABLE " + table.getName()))
                    .contains("code varchar(10) COLLATE ucs_basic_pad")
                    .contains("name varchar COLLATE unicode_ci_pad");
            assertThat(query("SELECT column_name, data_type, collation_name FROM information_schema.columns WHERE table_name = '%s'".formatted(table.getName())))
                    .matches(
                            """
                            VALUES
                                (varchar 'code', varchar 'varchar(10) COLLATE "ucs_basic_pad"', varchar 'ucs_basic_pad'),
                                (varchar 'name', varchar 'varchar COLLATE "unicode_ci_pad"', varchar 'unicode_ci_pad'),
                                (varchar 'id', varchar 'bigint', NULL)
                            """);
            // every column's collation is a row of information_schema.collations, with its pad attribute
            assertQuery(
                    "SELECT c.column_name, l.pad_attribute FROM information_schema.columns c JOIN information_schema.collations l USING (collation_name) WHERE c.table_name = '%s'".formatted(table.getName()),
                    "VALUES ('code', 'PAD SPACE'), ('name', 'PAD SPACE')");

            // a view keeps the collations of its columns
            String view = "test_pad_space_view_" + randomNameSuffix();
            assertUpdate("CREATE VIEW %s AS SELECT code, CAST(code AS varchar) plain_code, name COLLATE unicode_ci no_pad_name FROM %s".formatted(view, table.getName()));
            try {
                assertThat(query("SELECT column_name, data_type FROM information_schema.columns WHERE table_name = '%s'".formatted(view)))
                        .matches("VALUES (varchar 'code', varchar 'varchar(10) COLLATE \"ucs_basic_pad\"'), (varchar 'plain_code', varchar 'varchar'), (varchar 'no_pad_name', varchar 'varchar COLLATE \"unicode_ci\"')");
                assertQuery("SELECT count(*) FROM %s WHERE code = 'A1'".formatted(view), "VALUES 2");
                assertQuery("SELECT count(*) FROM %s WHERE plain_code = 'A1'".formatted(view), "VALUES 1");
                assertQuery("SELECT count(*) FROM %s WHERE no_pad_name = 'alice'".formatted(view), "VALUES 1");
            }
            finally {
                assertUpdate("DROP VIEW " + view);
            }
        }
    }

    @Test
    public void testPadSpaceColumnOrder()
    {
        // the shorter string compares as though padded with spaces: 'a' followed by a tab sorts
        // below 'a', because a tab sorts below a space; across workers, with and without collation
        // keys, in joins with dynamic filters, and in filters on the scan
        String rows = "(id bigint, code varchar(10) COLLATE ucs_basic_pad, name varchar COLLATE unicode_ci_pad)";
        try (TestTable table = newTrinoTable(
                "test_pad_space_order",
                rows,
                ImmutableList.of(
                        "1, '', ''",
                        "2, ' ', ' '",
                        "3, 'A', 'A'",
                        "4, U&'a\\0009', U&'a\\0009'",
                        "5, U&'a \\0009', U&'a \\0009'",
                        "6, 'a', 'a'",
                        "7, 'a ', 'a '",
                        "8, 'b', 'b'",
                        "9, 'a!', 'a!'"));
                TestTable probe = newTrinoTable(
                        "test_pad_space_probe",
                        rows,
                        ImmutableList.of("1, 'a', 'a'", "2, U&'a\\0009', U&'a\\0009'"))) {
            assertQueryOrdered("SELECT id FROM %s ORDER BY code, id".formatted(table.getName()), "VALUES 1, 2, 3, 4, 5, 6, 7, 9, 8");
            // unicode_ci places 'A' with 'a', above 'a' followed by white space below a space
            assertQueryOrdered("SELECT id FROM %s ORDER BY name, id".formatted(table.getName()), "VALUES 1, 2, 4, 5, 3, 6, 7, 9, 8");
            assertQueryOrdered("SELECT id FROM %s ORDER BY code DESC, id LIMIT 3".formatted(table.getName()), "VALUES 8, 9, 6");
            assertQueryOrdered("SELECT id, rank() OVER (ORDER BY name) FROM %s ORDER BY id".formatted(table.getName()), "VALUES (1, 1), (2, 1), (3, 5), (4, 3), (5, 4), (6, 5), (7, 5), (8, 9), (9, 8)");
            assertQuery("SELECT count(*) FROM (SELECT code FROM %s GROUP BY code)".formatted(table.getName()), "VALUES 7");
            assertQuery("SELECT count(*) FROM (SELECT name FROM %s GROUP BY name)".formatted(table.getName()), "VALUES 6");

            // filters on the scan compare under the collation, not as domains of the stored strings
            assertQuery("SELECT count(*) FROM %s WHERE code < 'a'".formatted(table.getName()), "VALUES 5");
            assertQuery("SELECT count(*) FROM %s WHERE name < 'a'".formatted(table.getName()), "VALUES 4");
            assertQuery("SELECT count(*) FROM %s WHERE code BETWEEN U&'a\\0009' AND 'a'".formatted(table.getName()), "VALUES 4");
            assertQuery("SELECT max(code), max(name) FROM %s".formatted(table.getName()), "VALUES ('b', 'b')");

            for (JoinDistributionType distribution : JoinDistributionType.values()) {
                Session session = Session.builder(getSession())
                        .setSystemProperty(JOIN_DISTRIBUTION_TYPE, distribution.name())
                        .setSystemProperty(ENABLE_DYNAMIC_FILTERING, "true")
                        .build();
                assertQuery(session, "SELECT count(*) FROM %s t JOIN %s p ON t.code = p.code".formatted(table.getName(), probe.getName()), "VALUES 3");
                assertQuery(session, "SELECT count(*) FROM %s t JOIN %s p ON t.name = p.name".formatted(table.getName(), probe.getName()), "VALUES 4");
                assertQuery(session, "SELECT count(*) FROM %s t WHERE t.name IN (SELECT name FROM %s)".formatted(table.getName(), probe.getName()), "VALUES 4");
            }
        }
    }

    @Test
    public void testViewsOverCollations()
    {
        try (TestTable table = newTrinoTable("test_collated_view_source", "(name varchar COLLATE unicode_ci, plain varchar)", ImmutableList.of("'Alice', 'Alice'", "'ALICE', 'ALICE'"))) {
            String view = "test_collated_view_" + randomNameSuffix();
            assertUpdate("CREATE VIEW %s AS SELECT name, plain COLLATE unicode_ci AS plain_ci FROM %s".formatted(view, table.getName()));
            try {
                // the view's columns keep their collations, from a column and from COLLATE
                assertThat(query("SELECT column_name, data_type FROM information_schema.columns WHERE table_name = '%s'".formatted(view)))
                        .matches("VALUES (varchar 'name', varchar 'varchar COLLATE \"unicode_ci\"'), (varchar 'plain_ci', varchar 'varchar COLLATE \"unicode_ci\"')");
                assertQuery("SELECT count(*) FROM %s WHERE name = 'alice' AND plain_ci = 'alice'".formatted(view), "VALUES 2");
                assertThat((String) computeScalar("SHOW CREATE VIEW " + view)).contains("COLLATE unicode_ci");
            }
            finally {
                assertUpdate("DROP VIEW " + view);
            }
            // a function result keeps its collation as a view column
            assertUpdate("CREATE VIEW %s AS SELECT upper(name) u FROM %s".formatted(view, table.getName()));
            try {
                assertQuery("SELECT data_type FROM information_schema.columns WHERE table_name = '%s'".formatted(view), "VALUES 'varchar COLLATE \"unicode_ci\"'");
                assertQuery("SELECT count(*) FROM %s WHERE u = 'alice'".formatted(view), "VALUES 2");
            }
            finally {
                assertUpdate("DROP VIEW " + view);
            }
            // a view column must have a collation: it stores its type, which has none for a column
            // combining different implicit collations, so a reference would compare under the
            // default collation instead of failing
            assertQueryFails(
                    "CREATE VIEW %s AS SELECT CASE WHEN name = 'x' THEN name ELSE plain END c FROM %s".formatted(view, table.getName()),
                    ".*Collations \\[ucs_basic, unicode_ci\\] of view column c conflict.*");
            // a COLLATE on the column gives it one
            assertUpdate("CREATE VIEW %s AS SELECT CASE WHEN name = 'x' THEN name ELSE plain END COLLATE unicode_ci c FROM %s".formatted(view, table.getName()));
            try {
                assertQuery("SELECT count(*) FROM %s WHERE c = 'alice'".formatted(view), "VALUES 2");
            }
            finally {
                assertUpdate("DROP VIEW " + view);
            }
        }
    }

    @Test
    public void testViewStaleAfterSourceCollationChange()
    {
        // a view whose stored output collation no longer matches its query is stale, not silently
        // read under the stored type's collation
        String source = "test_view_source_" + randomNameSuffix();
        String view = "test_view_stale_" + randomNameSuffix();
        assertUpdate("CREATE TABLE %s (name varchar COLLATE unicode_ci)".formatted(source));
        assertUpdate("CREATE VIEW %s AS SELECT name FROM %s".formatted(view, source));
        try {
            assertUpdate("DROP TABLE " + source);
            assertUpdate("CREATE TABLE %s (name varchar)".formatted(source));
            assertQueryFails("SELECT * FROM " + view, ".*View '.*' is stale or in invalid state: column \\[name\\] of type varchar projected from query view at position 0 has different collations.*");
        }
        finally {
            assertUpdate("DROP VIEW " + view);
            assertUpdate("DROP TABLE " + source);
        }
    }

    @Test
    public void testViewsDoNotUseSessionCollation()
    {
        Session sessionCollation = Session.builder(getSession())
                .setCollation(Optional.of(collationRegistry().parseCollation("unicode_ci")))
                .build();
        String source = "test_session_collation_" + randomNameSuffix();
        String view = "test_session_collation_view_" + randomNameSuffix();
        assertUpdate("CREATE TABLE %s (u varchar COLLATE unicode, ci varchar COLLATE unicode_ci)".formatted(source));
        assertUpdate("INSERT INTO %s VALUES ('a', 'A')".formatted(source), 1);
        try {
            // a query compares different implicit collations under the SQL-session collation
            assertQuery(sessionCollation, "SELECT u = ci FROM " + source, "VALUES true");
            // a view's definition does not depend on it, so it does not where reading the view would not
            assertQueryFails(sessionCollation, "CREATE VIEW %s AS SELECT u = ci x FROM %s".formatted(view, source), ".*conflict.*");
            assertUpdate("CREATE VIEW %s AS SELECT u, ci FROM %s".formatted(view, source));
            assertQuery(sessionCollation, "SELECT u = ci FROM " + view, "VALUES true");
        }
        finally {
            assertUpdate("DROP VIEW IF EXISTS " + view);
            assertUpdate("DROP TABLE " + source);
        }
    }

    @Test
    public void testCreateTableAsSelectDoesNotStoreSessionCollation()
    {
        String source = "test_session_collation_ctas_" + randomNameSuffix();
        assertUpdate("CREATE TABLE %s (u varchar COLLATE unicode, ci varchar COLLATE unicode_ci)".formatted(source));
        assertUpdate("INSERT INTO %s VALUES ('a', 'A')".formatted(source), 1);
        try {
            for (String collation : ImmutableList.of("unicode_ci", "ucs_basic_pad")) {
                Session sessionCollation = Session.builder(getSession())
                        .setCollation(Optional.of(collationRegistry().parseCollation(collation)))
                        .build();
                String target = "test_session_collation_ctas_target_" + randomNameSuffix();
                // the session collation applies to the comparisons, and the stored columns keep the
                // compared values' collations; one of derivation none has the default collation
                assertUpdate(
                        sessionCollation,
                        "CREATE TABLE %1$s AS SELECT k, greatest(u, u) g, array_intersect(ARRAY[u], ARRAY[u]) a, greatest(u, ci) n FROM (SELECT u k, u, ci FROM %2$s) JOIN (SELECT u k FROM %2$s) USING (k)".formatted(target, source),
                        1);
                try {
                    assertQuery(
                            "SELECT COLLATION FOR (k), COLLATION FOR (g), COLLATION FOR (a[1]), COLLATION FOR (n) FROM " + target,
                            "VALUES ('unicode', 'unicode', 'unicode', 'ucs_basic')");
                }
                finally {
                    assertUpdate("DROP TABLE " + target);
                }
            }
        }
        finally {
            assertUpdate("DROP TABLE " + source);
        }
    }

    @Test
    public void testViewStaleWhenOutputLosesCollation()
    {
        // a CASE whose arms come to have different implicit collations has derivation none, so
        // the view's stored column no longer has the collation its query produces
        String source = "test_view_case_source_" + randomNameSuffix();
        String view = "test_view_case_" + randomNameSuffix();
        assertUpdate("CREATE TABLE %s (a varchar, b varchar)".formatted(source));
        assertUpdate("CREATE VIEW %s AS SELECT CASE WHEN a IS NULL THEN b ELSE a END x FROM %s".formatted(view, source));
        try {
            assertUpdate("DROP TABLE " + source);
            assertUpdate("CREATE TABLE %s (a varchar COLLATE unicode_ci, b varchar)".formatted(source));
            assertQueryFails("SELECT * FROM " + view, ".*View '.*' is stale or in invalid state: column \\[x\\] of type varchar projected from query view at position 0 has different collations.*");
        }
        finally {
            assertUpdate("DROP VIEW " + view);
            assertUpdate("DROP TABLE " + source);
        }
    }

    @Test
    public void testViewComparesUnderCurrentSourceCollation()
    {
        // with unchanged output columns, a view's query is analyzed with its sources' current
        // collations, so a source that becomes case-insensitive changes the count without the
        // view becoming stale
        String source = "test_view_reanalysis_source_" + randomNameSuffix();
        String view = "test_view_reanalysis_" + randomNameSuffix();
        assertUpdate("CREATE TABLE %s (name varchar)".formatted(source));
        assertUpdate("INSERT INTO %s VALUES 'alice', 'ALICE'".formatted(source), 2);
        assertUpdate("CREATE VIEW %s AS SELECT count(DISTINCT name) c FROM %s".formatted(view, source));
        try {
            assertQuery("SELECT * FROM " + view, "VALUES 2");
            assertUpdate("DROP TABLE " + source);
            assertUpdate("CREATE TABLE %s (name varchar COLLATE unicode_ci)".formatted(source));
            assertUpdate("INSERT INTO %s VALUES 'alice', 'ALICE'".formatted(source), 2);
            assertQuery("SELECT * FROM " + view, "VALUES 1");
        }
        finally {
            assertUpdate("DROP VIEW " + view);
            assertUpdate("DROP TABLE " + source);
        }
    }

    @Test
    public void testUnionAllOfEqualCollatedConstants()
    {
        // constants equal under a collation are not the same value, so a union of scan-backed
        // branches projecting 'A' and 'a' plans and returns both spellings
        String table = "test_union_constants_" + randomNameSuffix();
        assertUpdate("CREATE TABLE %s (id bigint)".formatted(table));
        assertUpdate("INSERT INTO %s VALUES 1".formatted(table), 1);
        try {
            assertQuery(
                    "SELECT CAST(n AS varchar) FROM (SELECT 'A' COLLATE unicode_ci n FROM %1$s UNION ALL SELECT 'a' COLLATE unicode_ci FROM %1$s)".formatted(table),
                    "VALUES 'A', 'a'");
            assertQuery(
                    "SELECT count(*), count(DISTINCT n) FROM (SELECT 'A' COLLATE unicode_ci n FROM %1$s UNION ALL SELECT 'a' COLLATE unicode_ci FROM %1$s)".formatted(table),
                    "VALUES (2, 1)");
        }
        finally {
            assertUpdate("DROP TABLE " + table);
        }
    }

    @Test
    public void testViewOverCharIsNotStale()
    {
        // a char column has no collation, so a view that stores it as char and reads back a
        // varchar is not stale for collations
        String view = "test_view_char_" + randomNameSuffix();
        assertUpdate("CREATE VIEW %s AS SELECT CAST('abc' AS char(3)) c".formatted(view));
        try {
            assertQuery("SELECT c FROM " + view, "VALUES 'abc'");
        }
        finally {
            assertUpdate("DROP VIEW " + view);
        }
    }

    @Test
    public void testJdbcTypeNameOmitsCollation()
    {
        // JDBC metadata reports a collated column's type as clients see it in results
        try (TestTable table = newTrinoTable("test_jdbc_collated", "(name varchar(10) COLLATE unicode_ci)")) {
            assertQuery("SELECT type_name FROM system.jdbc.columns WHERE table_cat = 'memory' AND table_name = '%s'".formatted(table.getName()), "VALUES 'varchar(10)'");
        }
    }

    @Test
    public void testPreimagesOnCollatedColumns()
    {
        try (TestTable table = newTrinoTable("test_collated_widening", "(name varchar(1) COLLATE unicode_ci)", ImmutableList.of("'\uFB01'", "'f'", "'x'"))) {
            // comparing with a longer constant widens the column, which under the collation is
            // not bounded by the constant's truncation: the ligature 'ﬁ' equals 'fi', though 'f' sorts first
            assertQuery("SELECT name FROM %s WHERE name = 'fi'".formatted(table.getName()), "VALUES '\uFB01'");
            assertQuery("SELECT count(*) FROM %s WHERE name >= 'fi'".formatted(table.getName()), "VALUES 2");
            assertQuery("SELECT count(*) FROM %s WHERE name IN ('fi', 'y')".formatted(table.getName()), "VALUES 1");
        }
        try (TestTable table = newTrinoTable("test_collated_preimage", "(s varchar COLLATE unicode_ci)", ImmutableList.of("'2024-01-01'", "'2024-1-1'", "'2024-01-02'"))) {
            assertQuery("SELECT count(*) FROM %s WHERE CAST(s AS date) = DATE '2024-01-01'".formatted(table.getName()), "VALUES 2");
            assertQuery("SELECT count(*) FROM %s WHERE CAST(s AS date) BETWEEN DATE '2024-01-01' AND DATE '2024-01-02'".formatted(table.getName()), "VALUES 3");
        }
        try (TestTable table = newTrinoTable("test_collated_preimage2", "(s varchar COLLATE unicode_ci)", ImmutableList.of("'xyz'", "'XYZ'", "'abc'"))) {
            // a cast to an uncollated type compares under the default collation
            assertQuery("SELECT count(*) FROM %s WHERE CAST(s AS varchar(1)) = 'X'".formatted(table.getName()), "VALUES 1");
            // COLLATE after the cast restores the collation
            assertQuery("SELECT count(*) FROM %s WHERE CAST(s AS varchar(1)) COLLATE unicode_ci = 'X'".formatted(table.getName()), "VALUES 2");
            // a string function keeps it
            assertQuery("SELECT count(*) FROM %s WHERE substr(s, 1, 1) = 'x'".formatted(table.getName()), "VALUES 2");
            assertQuery("SELECT count(*) FROM %s WHERE upper(s) = 'xyz'".formatted(table.getName()), "VALUES 2");
        }
    }

    @Test
    public void testFilterOnCollateExpression()
    {
        // A comparison over COLLATE must not be unwrapped into a code point comparison or a
        // domain on the stored column
        try (TestTable table = newTrinoTable("test_collated_filter", "(name varchar)", ImmutableList.of("'Alice'", "'ALICE'", "'bob'", "'Bob'"))) {
            assertQuery(
                    "SELECT name FROM %s WHERE name COLLATE unicode_ci = 'alice' COLLATE unicode_ci".formatted(table.getName()),
                    "VALUES 'Alice', 'ALICE'");
            assertQuery(
                    "SELECT name FROM %s WHERE name COLLATE unicode_ci IN ('alice' COLLATE unicode_ci, 'BOB' COLLATE unicode_ci)".formatted(table.getName()),
                    "VALUES 'Alice', 'ALICE', 'bob', 'Bob'");
            assertQuery(
                    "SELECT name FROM %s WHERE name COLLATE unicode_ci BETWEEN 'a' COLLATE unicode_ci AND 'az' COLLATE unicode_ci".formatted(table.getName()),
                    "VALUES 'Alice', 'ALICE'");
            assertQuery(
                    "SELECT name FROM %s WHERE CAST(name AS varchar(5)) COLLATE unicode_ci = CAST('ALICE' AS varchar(5)) COLLATE unicode_ci".formatted(table.getName()),
                    "VALUES 'Alice', 'ALICE'");
        }
    }

    @Test
    @Timeout(30)
    public void testJoinDynamicFilteringNone()
    {
        for (JoinDistributionType joinDistributionType : JoinDistributionType.values()) {
            // Probe-side is not scanned at all, due to dynamic filtering:
            assertDynamicFiltering(
                    "SELECT * FROM lineitem JOIN orders ON lineitem.orderkey = orders.orderkey AND orders.totalprice < 0",
                    withJoinShortCircuit(noJoinReordering(joinDistributionType), false),
                    0,
                    0,
                    0);
        }
    }

    @Test
    @Timeout(30)
    public void testJoinDynamicFilteringNoneWithJoinShortCircuit()
    {
        for (JoinDistributionType joinDistributionType : JoinDistributionType.values()) {
            MaterializedResultWithPlan result = getDistributedQueryRunner().executeWithPlan(
                    withJoinShortCircuit(noJoinReordering(joinDistributionType), true),
                    "SELECT * FROM lineitem JOIN orders ON lineitem.orderkey = orders.orderkey AND orders.totalprice < 0");
            assertThat(result.result().getRowCount()).isEqualTo(0);
            assertThat(getScanOutputPositions(getDistributedQueryRunner(), result.queryId())).containsOnly(0);
        }
    }

    @Test
    @Timeout(30)
    public void testJoinLargeBuildSideDynamicFiltering()
    {
        for (JoinDistributionType joinDistributionType : JoinDistributionType.values()) {
            @Language("SQL") String sql = "SELECT * FROM lineitem JOIN orders ON lineitem.orderkey = orders.orderkey and orders.custkey BETWEEN 300 AND 700";
            int expectedRowCount = 15793;
            // Probe-side is filtered by the min/max range extracted from the large build-side for dynamic filtering
            assertDynamicFiltering(
                    sql,
                    noJoinReordering(joinDistributionType),
                    expectedRowCount,
                    60139,
                    3977);
        }
    }

    @Test
    @Timeout(30)
    public void testJoinDynamicFilteringSingleValue()
    {
        for (JoinDistributionType joinDistributionType : JoinDistributionType.values()) {
            assertThat(computeScalar("SELECT orderkey FROM orders WHERE comment = 'nstructions sleep furiously among '")).isEqualTo(1L);
            assertThat(computeScalar("SELECT COUNT() FROM lineitem WHERE orderkey = 1")).isEqualTo(6L);

            assertThat(computeScalar("SELECT partkey FROM part WHERE comment = 'onic deposits'")).isEqualTo(1552L);
            assertThat(computeScalar("SELECT COUNT() FROM lineitem WHERE partkey = 1552")).isEqualTo(39L);

            // Join lineitem with a single row of orders
            assertDynamicFiltering(
                    "SELECT * FROM lineitem JOIN orders ON lineitem.orderkey = orders.orderkey AND orders.comment = 'nstructions sleep furiously among '",
                    noJoinReordering(joinDistributionType),
                    6,
                    6,
                    1);

            // Join lineitem with a single row of part
            assertDynamicFiltering(
                    "SELECT l.comment FROM  lineitem l, part p WHERE p.partkey = l.partkey AND p.comment = 'onic deposits'",
                    noJoinReordering(joinDistributionType),
                    39,
                    39,
                    1);
        }
    }

    @Test
    public void testJoinDynamicFilteringImplicitCoercion()
    {
        assertUpdate("CREATE TABLE coerce_test AS SELECT CAST(orderkey as INT) orderkey_int FROM tpch.tiny.lineitem", "SELECT count(*) FROM lineitem");
        // Probe-side is partially scanned, dynamic filters from build side are coerced to the probe column type
        assertDynamicFiltering(
                "SELECT * FROM coerce_test l JOIN orders o ON l.orderkey_int = o.orderkey AND o.comment = 'nstructions sleep furiously among '",
                noJoinReordering(BROADCAST),
                6,
                6,
                1);
    }

    @Test
    public void testJoinDynamicFilteringLegacyVarcharToCharCoercion()
    {
        try (TestTable probe = newTrinoTable("legacy_coercion_probe", "AS SELECT CAST(v AS varchar(5)) v FROM (VALUES 'ab', 'ab ', 'ab  ', U&'ab \\0001', 'ab !', 'abc', 'x', 'x ', 'y', 'b', NULL) t(v)");
                TestTable build = newTrinoTable("legacy_coercion_build", "AS SELECT CAST(c AS char(5)) c FROM (VALUES 'ab', 'x') t(c)")) {
            Session legacyCoercion = Session.builder(noJoinReordering(BROADCAST))
                    .setSystemProperty(LEGACY_VARCHAR_TO_CHAR_COERCION, "true")
                    .build();
            // Probe rows within the bounds of a build value pass the filter, and the join keeps those that cast to it
            // U&'ab \0001' is within the bounds of 'ab', so it passes the filter but does not join, while 'ab !' is above them
            assertDynamicFiltering(
                    "SELECT * FROM %s p JOIN %s b ON p.v = b.c".formatted(probe.getName(), build.getName()),
                    legacyCoercion,
                    5,
                    6,
                    2);
        }
    }

    @Test
    public void testJoinDynamicFilteringLegacyVarcharToCharCoercionManyRanges()
    {
        try (TestTable probe = newTrinoTable("legacy_ranges_probe", "AS SELECT CAST(lpad(CAST(orderkey AS varchar), 7, '0') AS varchar(10)) v FROM lineitem");
                TestTable build = newTrinoTable("legacy_ranges_build", "AS SELECT CAST(lpad(CAST(orderkey AS varchar), 7, '0') AS char(7)) c FROM orders WHERE orderkey BETWEEN 1000 AND 2000 AND orderkey % 10 = 0")) {
            Session legacyCoercion = Session.builder(noJoinReordering(BROADCAST))
                    .setSystemProperty(LEGACY_VARCHAR_TO_CHAR_COERCION, "true")
                    .build();
            // Probe rows within the span of the build values pass the filter
            assertDynamicFiltering(
                    "SELECT * FROM %s p JOIN %s b ON p.v = b.c".formatted(probe.getName(), build.getName()),
                    legacyCoercion,
                    91,
                    970,
                    25);
        }
    }

    @Test
    @Timeout(60)
    public void testJoinLargeBuildSideDynamicFilteringCharVarcharCoercion()
    {
        try (TestTable probe = newTrinoTable(
                "lineitem_text_key",
                "AS SELECT CAST(lpad(CAST(orderkey AS varchar), 7, '0') AS char(7)) char_key, CAST(lpad(CAST(orderkey AS varchar), 7, '0') AS varchar(7)) varchar_key FROM lineitem");
                TestTable build = newTrinoTable(
                        "orders_text_key",
                        "AS SELECT CAST(lpad(CAST(orderkey AS varchar), 7, '0') AS char(7)) char_key, CAST(lpad(CAST(orderkey AS varchar), 7, '0') AS varchar(7)) varchar_key, custkey FROM orders")) {
            for (JoinDistributionType joinDistributionType : JoinDistributionType.values()) {
                Session session = noJoinReordering(joinDistributionType);
                Session legacyCoercion = Session.builder(session)
                        .setSystemProperty(LEGACY_VARCHAR_TO_CHAR_COERCION, "true")
                        .build();
                // Probe-side is filtered by the min/max range extracted from the large build-side, through the implicit cast on the probe column
                assertDynamicFiltering(
                        "SELECT * FROM %s l JOIN %s o ON l.char_key = o.varchar_key AND o.custkey BETWEEN 300 AND 700".formatted(probe.getName(), build.getName()),
                        session,
                        15793,
                        60139,
                        3977);
                assertDynamicFiltering(
                        "SELECT * FROM %s l JOIN %s o ON l.varchar_key = o.char_key AND o.custkey BETWEEN 300 AND 700".formatted(probe.getName(), build.getName()),
                        legacyCoercion,
                        15793,
                        60139,
                        3977);
            }
        }
    }

    @Test
    @Timeout(30)
    public void testJoinDynamicFilteringBlockProbeSide()
    {
        for (JoinDistributionType joinDistributionType : JoinDistributionType.values()) {
            // Wait for both build side to finish before starting the scan of 'lineitem' table (should be very selective given the dynamic filters).
            assertDynamicFiltering(
                    "SELECT l.comment" +
                            " FROM  lineitem l, orders o" +
                            " WHERE l.orderkey = o.orderkey AND o.comment = 'nstructions sleep furiously among '",
                    noJoinReordering(joinDistributionType),
                    6,
                    6,
                    1);
        }
    }

    @Test
    @Timeout(30)
    public void testSemiJoinDynamicFilteringNone()
    {
        for (JoinDistributionType joinDistributionType : JoinDistributionType.values()) {
            // Probe-side is not scanned at all, due to dynamic filtering:
            assertDynamicFiltering(
                    "SELECT * FROM lineitem WHERE lineitem.orderkey IN (SELECT orders.orderkey FROM orders WHERE orders.totalprice < 0)",
                    noJoinReordering(joinDistributionType),
                    0,
                    0,
                    0);
        }
    }

    @Test
    @Timeout(30)
    public void testSemiJoinLargeBuildSideDynamicFiltering()
    {
        for (JoinDistributionType joinDistributionType : JoinDistributionType.values()) {
            @Language("SQL") String sql = "SELECT * FROM lineitem WHERE lineitem.orderkey IN " +
                    "(SELECT orders.orderkey FROM orders WHERE orders.custkey BETWEEN 300 AND 700)";
            int expectedRowCount = 15793;
            // Probe-side is filtered by the min/max range extracted from the large build-side for dynamic filtering
            assertDynamicFiltering(
                    sql,
                    noJoinReordering(joinDistributionType),
                    expectedRowCount,
                    60139,
                    3977);
        }
    }

    @Test
    @Timeout(30)
    public void testSemiJoinDynamicFilteringSingleValue()
    {
        for (JoinDistributionType joinDistributionType : JoinDistributionType.values()) {
            // Join lineitem with a single row of orders
            assertDynamicFiltering(
                    "SELECT * FROM lineitem WHERE lineitem.orderkey IN (SELECT orders.orderkey FROM orders WHERE orders.comment = 'nstructions sleep furiously among ')",
                    noJoinReordering(joinDistributionType),
                    6,
                    6,
                    1);

            // Join lineitem with a single row of part
            assertDynamicFiltering(
                    "SELECT l.comment FROM lineitem l WHERE l.partkey IN (SELECT p.partkey FROM part p WHERE p.comment = 'onic deposits')",
                    noJoinReordering(joinDistributionType),
                    39,
                    39,
                    1);
        }
    }

    @Test
    @Timeout(30)
    public void testSemiJoinDynamicFilteringBlockProbeSide()
    {
        for (JoinDistributionType joinDistributionType : JoinDistributionType.values()) {
            // Wait for both build sides to finish before starting the scan of 'lineitem' table (should be very selective given the dynamic filters).
            assertDynamicFiltering(
                    "SELECT t.comment FROM " +
                            "(SELECT * FROM lineitem l WHERE l.orderkey IN (SELECT o.orderkey FROM orders o WHERE o.comment = 'nstructions sleep furiously among ')) t " +
                            "WHERE t.partkey IN (SELECT p.partkey FROM part p WHERE p.comment = 'onic deposits')",
                    noJoinReordering(joinDistributionType),
                    1,
                    1,
                    1,
                    1);
        }
    }

    @Test
    public void testCrossJoinDynamicFiltering()
    {
        assertUpdate("DROP TABLE IF EXISTS probe");
        assertUpdate("CREATE TABLE probe (k VARCHAR, v INTEGER)");
        assertUpdate("INSERT INTO probe VALUES ('a', 0), ('b', 1), ('c', 2), ('d', 3), ('e', NULL)", 5);

        assertUpdate("DROP TABLE IF EXISTS build");
        assertUpdate("CREATE TABLE build (vmin INTEGER, vmax INTEGER)");
        assertUpdate("INSERT INTO build VALUES (1, 2), (NULL, NULL)", 2);

        Session session = noJoinReordering(BROADCAST);
        assertDynamicFiltering("SELECT * FROM probe JOIN build ON v >= vmin", session, 3, 3, 2);
        assertDynamicFiltering("SELECT * FROM probe JOIN build ON v > vmin", session, 2, 2, 2);
        assertDynamicFiltering("SELECT * FROM probe JOIN build ON v <= vmax", session, 3, 3, 2);
        assertDynamicFiltering("SELECT * FROM probe JOIN build ON v < vmax", session, 2, 2, 2);

        assertDynamicFiltering("SELECT * FROM probe JOIN build ON v >= vmin AND v < vmax", session, 1, 1, 2);
        assertDynamicFiltering("SELECT * FROM probe JOIN build ON v > vmin AND v <= vmax", session, 1, 1, 2);
        assertDynamicFiltering("SELECT * FROM probe JOIN build ON v > vmin AND v < vmax", session, 0, 0, 2);
        assertDynamicFiltering("SELECT * FROM probe JOIN build ON v > vmin AND vmax < 0", session, 0, 0, 0);

        assertDynamicFiltering("SELECT * FROM probe JOIN build ON v BETWEEN vmin AND vmax", session, 2, 2, 2);
        assertDynamicFiltering("SELECT * FROM probe JOIN build ON v >= vmin AND v <= vmax", session, 2, 2, 2);
        assertDynamicFiltering("SELECT * FROM probe, build WHERE v BETWEEN vmin AND vmax", session, 2, 2, 2);
        assertDynamicFiltering("SELECT * FROM probe, build WHERE v >= vmin AND v <= vmax", session, 2, 2, 2);

        // TODO: support complex inequality join clauses: https://github.com/trinodb/trino/issues/5755
        assertDynamicFiltering("SELECT * FROM probe JOIN build ON v BETWEEN vmin AND vmax - 1", session, 1, 1, 2);
        assertDynamicFiltering("SELECT * FROM probe JOIN build ON v BETWEEN vmin + 1 AND vmax", session, 1, 1, 2);
        assertDynamicFiltering("SELECT * FROM probe JOIN build ON v BETWEEN vmin + 1 AND vmax - 1", session, 0, 0, 2);
        assertDynamicFiltering("SELECT * FROM probe, build WHERE v BETWEEN vmin AND vmax - 1", session, 1, 1, 2);
        assertDynamicFiltering("SELECT * FROM probe, build WHERE v BETWEEN vmin + 1 AND vmax", session, 1, 1, 2);
        assertDynamicFiltering("SELECT * FROM probe, build WHERE v BETWEEN vmin + 1 AND vmax - 1", session, 0, 0, 2);

        // TODO: make sure it works after https://github.com/trinodb/trino/issues/5777 is fixed
        assertDynamicFiltering("SELECT * FROM probe JOIN build ON v >= vmin AND v <= vmax - 1", session, 1, 1, 2);
        assertDynamicFiltering("SELECT * FROM probe JOIN build ON v >= vmin + 1 AND v <= vmax", session, 1, 1, 2);
        assertDynamicFiltering("SELECT * FROM probe JOIN build ON v >= vmin + 1 AND v <= vmax - 1", session, 0, 0, 2);

        // complex inequality join clauses
        assertDynamicFiltering("SELECT * FROM probe, build WHERE v >= vmin AND v <= vmax - 1", session, 1, 1, 2);
        assertDynamicFiltering("SELECT * FROM probe, build WHERE v >= vmin + 1 AND v <= vmax", session, 1, 1, 2);
        assertDynamicFiltering("SELECT * FROM probe, build WHERE v >= vmin + 1 AND v <= vmax - 1", session, 0, 0, 2);

        assertDynamicFiltering("SELECT * FROM probe WHERE v <= (SELECT max(vmax) FROM build)", session, 3, 3, 2);

        assertDynamicFiltering("SELECT * FROM probe JOIN build ON v IS NOT DISTINCT FROM vmin", session, 2, 2, 2);
    }

    @Test
    public void testIsNotDistinctFromNaN()
    {
        assertUpdate("DROP TABLE IF EXISTS probe_nan");
        assertUpdate("CREATE TABLE probe_nan (v DOUBLE)");
        assertUpdate("INSERT INTO probe_nan VALUES 0, 1, 2, NULL, nan()", 5);

        assertUpdate("DROP TABLE IF EXISTS build_nan");
        assertUpdate("CREATE TABLE build_nan (v DOUBLE)");
        assertUpdate("INSERT INTO build_nan VALUES 1, NULL, nan()", 3);

        Session session = noJoinReordering(BROADCAST);
        assertDynamicFiltering("SELECT * FROM probe_nan p JOIN build_nan b ON p.v IS NOT DISTINCT FROM b.v", session, 3, 5, 3);
        assertDynamicFiltering("SELECT * FROM probe_nan p JOIN build_nan b ON p.v = b.v", session, 1, 1, 3);
    }

    @Test
    public void testIsNotDistinctFromMultipleKeysWithOnlyNulls()
    {
        assertUpdate("DROP TABLE IF EXISTS probe_only_nulls");
        assertUpdate("CREATE TABLE probe_only_nulls (h BIGINT, k1 VARCHAR, k2 VARCHAR)");
        assertUpdate("INSERT INTO probe_only_nulls VALUES (1, 'a', NULL), (1, 'a', 'x'), (2, 'b', NULL), (0, NULL, NULL)", 4);

        assertUpdate("DROP TABLE IF EXISTS build_only_nulls");
        assertUpdate("CREATE TABLE build_only_nulls (h BIGINT, k1 VARCHAR, k2 VARCHAR)");
        assertUpdate("INSERT INTO build_only_nulls VALUES (1, 'a', NULL)", 1);

        // k2 has only nulls on the build side, which must not empty the dynamic filters of the other join keys
        Session session = noJoinReordering(BROADCAST);
        assertDynamicFiltering("SELECT * FROM probe_only_nulls p JOIN build_only_nulls b ON p.k1 IS NOT DISTINCT FROM b.k1 AND p.k2 IS NOT DISTINCT FROM b.k2", session, 1, 1, 1);
        assertDynamicFiltering("SELECT * FROM probe_only_nulls p JOIN build_only_nulls b ON p.h = b.h AND p.k2 IS NOT DISTINCT FROM b.k2", session, 1, 1, 1);
    }

    @Test
    public void testCrossJoinLargeBuildSideDynamicFiltering()
    {
        // Every probe-side row is filtered out by the min/max range extracted from the large build-side combined with the o.custkey > 1000 filter
        assertDynamicFiltering(
                "SELECT * FROM orders o, customer c WHERE o.custkey < c.custkey AND c.name < 'Customer#000001000' AND o.custkey > 1000",
                noJoinReordering(BROADCAST),
                0,
                0,
                999);
    }

    @Test
    @Timeout(30)
    public void testJoinDynamicFilteringMultiJoin()
    {
        for (JoinDistributionType joinDistributionType : JoinDistributionType.values()) {
            assertUpdate("DROP TABLE IF EXISTS t0");
            assertUpdate("DROP TABLE IF EXISTS t1");
            assertUpdate("DROP TABLE IF EXISTS t2");
            assertUpdate("CREATE TABLE t0 (k0 integer, v0 real)");
            assertUpdate("CREATE TABLE t1 (k1 integer, v1 real)");
            assertUpdate("CREATE TABLE t2 (k2 integer, v2 real)");
            assertUpdate("INSERT INTO t0 VALUES (1, 1.0)", 1);
            assertUpdate("INSERT INTO t1 VALUES (1, 2.0)", 1);
            assertUpdate("INSERT INTO t2 VALUES (1, 3.0)", 1);

            assertQuery(
                    noJoinReordering(joinDistributionType),
                    "SELECT k0, k1, k2 FROM t0, t1, t2 WHERE (k0 = k1) AND (k0 = k2) AND (v0 + v1 = v2)",
                    "SELECT 1, 1, 1");
        }
    }

    private void assertDynamicFiltering(@Language("SQL") String selectQuery, Session session, int expectedRowCount, int... expectedScanOutputPositions)
    {
        MaterializedResultWithPlan result = getDistributedQueryRunner().executeWithPlan(session, selectQuery);

        assertThat(result.result().getRowCount()).isEqualTo(expectedRowCount);
        assertThat(getScanOutputPositions(getDistributedQueryRunner(), result.queryId())).isEqualTo(Ints.asList(expectedScanOutputPositions));
    }

    private static Session withJoinShortCircuit(Session session, boolean enabled)
    {
        return Session.builder(session)
                .setSystemProperty(JOIN_SHORT_CIRCUIT_ENABLED, Boolean.toString(enabled))
                .build();
    }

    private static List<Integer> getScanOutputPositions(QueryRunner runner, QueryId queryId)
    {
        return getScanOperatorStats(runner, queryId).stream()
                .map(OperatorStats::getOutputPositions)
                .map(Math::toIntExact)
                .collect(toImmutableList());
    }

    private static List<OperatorStats> getScanOperatorStats(QueryRunner runner, QueryId queryId)
    {
        QueryStats stats = runner.getCoordinator().getQueryManager().getFullQueryInfo(queryId).getQueryStats();
        return stats.getOperatorSummaries()
                .stream()
                .sorted(getOperatorStatsComparator())
                .filter(summary -> summary.getOperatorType().contains("Scan"))
                .collect(toImmutableList());
    }

    private static Comparator<OperatorStats> getOperatorStatsComparator()
    {
        return Comparator.comparing(s -> s.getStageId() + "/" + s.getPipelineId() + "/" + s.getOperatorId());
    }

    @Test
    public void testCreateTableWithNoData()
    {
        assertUpdate("CREATE TABLE test_empty (a BIGINT)");
        assertThat(computeScalar("SELECT count(*) FROM test_empty")).isEqualTo(0L);
        assertUpdate("INSERT INTO test_empty SELECT nationkey FROM tpch.tiny.nation", 25L);
        assertThat(computeScalar("SELECT count(*) FROM test_empty")).isEqualTo(25L);
    }

    @Test
    public void testCreateFilteredOutTable()
    {
        assertUpdate("CREATE TABLE filtered_out AS SELECT nationkey FROM tpch.tiny.nation WHERE nationkey < 0", "SELECT count(nationkey) FROM nation WHERE nationkey < 0");
        assertThat(computeScalar("SELECT count(*) FROM filtered_out")).isEqualTo(0L);
        assertUpdate("INSERT INTO filtered_out SELECT nationkey FROM tpch.tiny.nation", 25L);
        assertThat(computeScalar("SELECT count(*) FROM filtered_out")).isEqualTo(25L);
    }

    @Test
    public void testSelectFromEmptyTable()
    {
        assertUpdate("CREATE TABLE test_select_empty AS SELECT * FROM tpch.tiny.nation WHERE nationkey > 1000", "SELECT count(*) FROM nation WHERE nationkey > 1000");

        assertThat(computeScalar("SELECT count(*) FROM test_select_empty")).isEqualTo(0L);
    }

    @Test
    public void testSelectSingleRow()
    {
        assertQuery("SELECT * FROM tpch.tiny.nation WHERE nationkey = 1", "SELECT * FROM nation WHERE nationkey = 1");
    }

    @Test
    public void testSelectColumnsSubset()
    {
        assertQuery("SELECT nationkey, regionkey FROM tpch.tiny.nation ORDER BY nationkey", "SELECT nationkey, regionkey FROM nation ORDER BY nationkey");
    }

    @Test
    public void testCreateTableInNonDefaultSchema()
    {
        assertUpdate("CREATE SCHEMA schema1");
        assertUpdate("CREATE SCHEMA schema2");

        assertThat(query("SHOW SCHEMAS"))
                .skippingTypesCheck()
                .containsAll("VALUES 'default', 'information_schema', 'schema1', 'schema2'");
        assertUpdate("CREATE TABLE schema1.nation AS SELECT * FROM tpch.tiny.nation WHERE nationkey % 2 = 0", "SELECT count(*) FROM nation WHERE MOD(nationkey, 2) = 0");
        assertUpdate("CREATE TABLE schema2.nation AS SELECT * FROM tpch.tiny.nation WHERE nationkey % 2 = 1", "SELECT count(*) FROM nation WHERE MOD(nationkey, 2) = 1");

        assertThat(computeScalar("SELECT count(*) FROM schema1.nation")).isEqualTo(13L);
        assertThat(computeScalar("SELECT count(*) FROM schema2.nation")).isEqualTo(12L);

        assertUpdate("DROP SCHEMA schema2 CASCADE");
        assertUpdate("DROP SCHEMA schema1 CASCADE");
    }

    @Test
    public void testCreateTableAndViewInNotExistSchema()
    {
        assertQueryFails("CREATE TABLE schema3.test_table3 (x date)", "Schema schema3 not found");
        assertThat(getQueryRunner().tableExists(getSession(), "schema3.test_table3")).isFalse();
        assertQueryFails("CREATE VIEW schema4.test_view4 AS SELECT 123 x", "Schema schema4 not found");
        assertThat(getQueryRunner().tableExists(getSession(), "schema4.test_view4")).isFalse();
        assertQueryFails("CREATE OR REPLACE VIEW schema5.test_view5 AS SELECT 123 x", "Schema schema5 not found");
        assertThat(getQueryRunner().tableExists(getSession(), "schema5.test_view5")).isFalse();
    }

    @Test
    public void testViews()
    {
        @Language("SQL") String query = "SELECT orderkey, orderstatus, totalprice / 2 half FROM orders";

        assertUpdate("CREATE VIEW test_view AS SELECT 123 x");
        assertUpdate("CREATE OR REPLACE VIEW test_view AS " + query);

        assertQueryFails("CREATE TABLE test_view (x date)", ".*Table 'memory.default.test_view' already exists");
        assertQueryFails("CREATE VIEW test_view AS SELECT 123 x", ".*View already exists: 'memory.default.test_view'");

        assertQuery("SELECT * FROM test_view", query);

        assertThat(computeActual("SHOW TABLES").getOnlyColumnAsSet()).contains("test_view");

        assertUpdate("DROP VIEW test_view");
        assertQueryFails("DROP VIEW test_view", "line 1:1: View 'memory.default.test_view' does not exist");
    }

    @Test
    public void testRenameView()
    {
        @Language("SQL") String query = "SELECT orderkey, orderstatus, totalprice / 2 half FROM orders";

        assertUpdate("CREATE VIEW test_view_to_be_renamed AS " + query);
        assertQueryFails("ALTER VIEW test_view_to_be_renamed RENAME TO memory.test_schema_not_exist.test_view_renamed", "Schema test_schema_not_exist not found");
        assertUpdate("ALTER VIEW test_view_to_be_renamed RENAME TO test_view_renamed");
        assertQuery("SELECT * FROM test_view_renamed", query);

        assertUpdate("CREATE SCHEMA test_different_schema");
        assertUpdate("ALTER VIEW test_view_renamed RENAME TO test_different_schema.test_view_renamed");
        assertQuery("SELECT * FROM test_different_schema.test_view_renamed", query);

        assertUpdate("DROP VIEW test_different_schema.test_view_renamed");
        assertUpdate("DROP SCHEMA test_different_schema");
    }

    @Test
    void testDistinctAggregationsOverBetweenOnExpression()
    {
        // Splitting distinct aggregations over a BETWEEN expression must remap the Let binder with its body.
        Session session = Session.builder(getSession())
                .setSystemProperty("distinct_aggregations_strategy", "split_to_subqueries")
                .build();

        try (TestTable table = newTrinoTable(
                "test_distinct_over_between",
                "AS SELECT * FROM (VALUES (1, 10, 'abc'), (2, 20, 'abd'), (3, 30, 'zzz')) x(orderkey, partkey, comment)")) {
            assertThat(query(
                    session,
                    "SELECT count(DISTINCT orderkey), count(DISTINCT partkey) FROM " + table.getName() +
                            " WHERE substring(comment, 1, 3) BETWEEN 'a' AND 'b'"))
                    .matches("VALUES (BIGINT '2', BIGINT '2')");
        }
    }

    @Test
    void testDistinctAggregationsOverNondeterministicSource()
    {
        Session session = Session.builder(getSession())
                .setSystemProperty("distinct_aggregations_strategy", "split_to_subqueries")
                .build();

        try (TestTable table = newTrinoTable(
                "test_distinct_over_nondeterministic",
                "AS SELECT x % 10 k, x a, x b FROM UNNEST(sequence(1, 10000)) t(x)")) {
            assertThat(query(
                    session,
                    "SELECT count(*), count_if(ca <> cb) FROM (" +
                            "SELECT k, count(DISTINCT a) ca, count(DISTINCT b) cb FROM " + table.getName() +
                            " WHERE random() < 0.5 GROUP BY k)"))
                    .matches("VALUES (BIGINT '10', BIGINT '0')");

            assertThat(query(
                    session,
                    "SELECT count_if(ca <> cb) FROM (" +
                            "SELECT g, count(DISTINCT a) ca, count(DISTINCT b) cb FROM (" +
                            "SELECT k + CAST(floor(random() * 2) AS bigint) g, a, b FROM " + table.getName() + ") GROUP BY g)"))
                    .matches("VALUES BIGINT '0'");
        }
    }

    @Test
    void testDistinctAggregationsOverSampledTable()
    {
        Session session = Session.builder(getSession())
                .setSystemProperty("distinct_aggregations_strategy", "split_to_subqueries")
                .build();

        try (TestTable table = newTrinoTable("test_distinct_over_sample", "(a bigint, b bigint)")) {
            for (int i = 0; i < 20; i++) {
                assertUpdate("INSERT INTO " + table.getName() + " SELECT " + (1L << i) + ", " + (1L << i) + " FROM UNNEST(sequence(1, 10))", 10);
            }

            assertThat(query(
                    session,
                    "SELECT count_if(sa IS DISTINCT FROM sb) FROM (" +
                            "SELECT sum(DISTINCT a) sa, sum(DISTINCT b) sb FROM " + table.getName() + " TABLESAMPLE SYSTEM (50))"))
                    .matches("VALUES BIGINT '0'");

            assertExplain(
                    session,
                    "EXPLAIN SELECT sum(DISTINCT a), sum(DISTINCT b) FROM " + table.getName(),
                    "(?s)TableScan.*TableScan");
        }
    }

    @Test
    void testInsertAfterTruncate()
    {
        try (TestTable table = newTrinoTable("test_truncate", "AS SELECT 1 x")) {
            assertUpdate("TRUNCATE TABLE " + table.getName());
            assertQueryReturnsEmptyResult("SELECT * FROM " + table.getName());

            assertUpdate("INSERT INTO " + table.getName() + " VALUES 2", 1);
            assertThat(query("SELECT * FROM " + table.getName()))
                    .matches("VALUES 2");
        }
    }

    @Override
    protected String errorMessageForInsertIntoNotNullColumn(String columnName)
    {
        return "NULL value not allowed for NOT NULL column: " + columnName;
    }

    @Override
    protected void verifyAddNotNullColumnToNonEmptyTableFailurePermissible(Throwable e)
    {
        assertThat(e).hasMessageMatching("Unable to add NOT NULL column '.*' for non-empty table: .*");
    }
}
