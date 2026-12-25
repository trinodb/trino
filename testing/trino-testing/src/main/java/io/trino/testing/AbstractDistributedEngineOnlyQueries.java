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
package io.trino.testing;

import com.google.common.collect.ImmutableSet;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import io.trino.Session;
import io.trino.execution.QueryManager;
import io.trino.execution.StagesInfo;
import io.trino.server.BasicQueryInfo;
import io.trino.spi.metrics.Count;
import io.trino.testing.QueryRunner.MaterializedResultWithPlan;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.parallel.Execution;

import java.time.ZonedDateTime;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.regex.Pattern;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.SystemSessionProperties.ENABLE_DYNAMIC_FILTERING;
import static io.trino.SystemSessionProperties.JOIN_DISTRIBUTION_TYPE;
import static io.trino.execution.QueryState.RUNNING;
import static io.trino.sql.planner.OptimizerConfig.JoinDistributionType.BROADCAST;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.testing.assertions.Assert.assertEventually;
import static java.lang.Long.parseLong;
import static java.lang.String.format;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public abstract class AbstractDistributedEngineOnlyQueries
        extends AbstractTestEngineOnlyQueries
{
    private ExecutorService executorService;

    @BeforeAll
    public void setUp()
    {
        executorService = newCachedThreadPool();
    }

    @AfterAll
    public void shutdown()
    {
        if (executorService != null) {
            executorService.shutdownNow();
            executorService = null;
        }
    }

    /**
     * Ensure the tests are run with {@link io.trino.testing.DistributedQueryRunner} with multiple workers.
     */
    @Test
    public void ensureDistributedQueryRunner()
    {
        assertThat(getQueryRunner().getNodeCount()).as("query runner node count")
                .isGreaterThanOrEqualTo(3);
    }

    @Test
    public void testTimestampWithTimeZoneLiteralsWithDifferentZone()
    {
        assertThat(getQueryRunner().execute("SELECT TIMESTAMP '2017-01-02 09:12:34.123 Europe/Warsaw'").getOnlyValue()).isEqualTo(ZonedDateTime.parse("2017-01-02T09:12:34.123+01:00[Europe/Warsaw]"));
        assertThat(getQueryRunner().execute("SELECT TIMESTAMP '2017-01-02 09:12:34.123 Europe/Paris'").getOnlyValue()).isEqualTo(ZonedDateTime.parse("2017-01-02T09:12:34.123+01:00[Europe/Paris]"));

        assertThat(getQueryRunner().execute("SELECT TIMESTAMP '2017-01-02 09:12:34.123456 Europe/Warsaw'").getOnlyValue()).isEqualTo(ZonedDateTime.parse("2017-01-02T09:12:34.123456+01:00[Europe/Warsaw]"));
        assertThat(getQueryRunner().execute("SELECT TIMESTAMP '2017-01-02 09:12:34.123456 Europe/Paris'").getOnlyValue()).isEqualTo(ZonedDateTime.parse("2017-01-02T09:12:34.123456+01:00[Europe/Paris]"));

        assertThat(getQueryRunner().execute("SELECT TIMESTAMP '2017-01-02 09:12:34.123456789 Europe/Warsaw'").getOnlyValue()).isEqualTo(ZonedDateTime.parse("2017-01-02T09:12:34.123456789+01:00[Europe/Warsaw]"));
        assertThat(getQueryRunner().execute("SELECT TIMESTAMP '2017-01-02 09:12:34.123456789 Europe/Paris'").getOnlyValue()).isEqualTo(ZonedDateTime.parse("2017-01-02T09:12:34.123456789+01:00[Europe/Paris]"));

        assertThat(getQueryRunner().execute("SELECT TIMESTAMP '2017-01-02 09:12:34.123456789012 Europe/Warsaw'").getOnlyValue()).isEqualTo("2017-01-02 09:12:34.123456789012 Europe/Warsaw");
        assertThat(getQueryRunner().execute("SELECT TIMESTAMP '2017-01-02 09:12:34.123456789012 Europe/Paris'").getOnlyValue()).isEqualTo("2017-01-02 09:12:34.123456789012 Europe/Paris");
    }

    @Test
    public void testUse()
    {
        assertQueryFails("USE invalid.xyz", "Catalog 'invalid' not found");
        assertQueryFails("USE tpch.invalid", "Schema does not exist: tpch.invalid");
    }

    @Test
    public void testRoles()
    {
        Session invalid = Session.builder(getSession()).setCatalog("invalid").build();
        assertQueryFails(invalid, "CREATE ROLE test", "System roles are not enabled");
        assertQueryFails(invalid, "CREATE ROLE test", "System roles are not enabled");
        assertQueryFails(invalid, "DROP ROLE test", "line 1:1: Role 'test' does not exist");
        assertQueryFails(invalid, "GRANT test TO USER foo", "line 1:1: Role 'test' does not exist");
        assertQueryFails(invalid, "REVOKE test FROM USER foo", "line 1:1: Role 'test' does not exist");
        assertQueryFails(invalid, "SET ROLE test", "line 1:1: Role 'test' does not exist");

        assertQueryFails(invalid, "CREATE ROLE test IN invalid", "line 1:1: Catalog 'invalid' not found");
        assertQueryFails(invalid, "DROP ROLE test IN invalid", "line 1:1: Catalog 'invalid' not found");
        assertQueryFails(invalid, "GRANT test TO USER foo IN invalid", "line 1:1: Catalog 'invalid' not found");
        assertQueryFails(invalid, "REVOKE test FROM USER foo IN invalid", "line 1:1: Catalog 'invalid' not found");
        assertQueryFails(invalid, "SET ROLE test IN invalid", "line 1:1: Catalog 'invalid' not found");
    }

    @Test
    public void testDuplicatedRowCreateTable()
    {
        assertQueryFails(
                "CREATE TABLE test (a integer, a integer)",
                "line 1:31: Column name 'a' specified more than once");
        assertQueryFails(
                "CREATE TABLE test (a integer, orderkey integer, LIKE orders INCLUDING PROPERTIES)",
                "line 1:49: Column name 'orderkey' specified more than once");

        assertQueryFails(
                "CREATE TABLE test (a integer, A integer)",
                "line 1:31: Column name 'A' specified more than once");
        assertQueryFails(
                "CREATE TABLE test (a integer, OrderKey integer, LIKE orders INCLUDING PROPERTIES)",
                "line 1:49: Column name 'orderkey' specified more than once");
    }

    @Test
    public void testTooLongQuery()
    {
        //  Generate a super-long query: SELECT x,x,x,x,x,... FROM (VALUES 1,2,3,4,5) t(x)
        @Language("SQL") String longQuery = "SELECT x" + ",x".repeat(500_000) + " FROM (VALUES 1,2,3,4,5) t(x)";
        assertQueryFails(longQuery, "Query text length \\(1000037\\) exceeds the maximum length \\(1000000\\)");
    }

    @Test
    public void testTooManyStages()
    {
        @Language("SQL") String query =
                """
                WITH
                  t1 AS (SELECT nationkey AS x FROM nation where name='UNITED STATES'),
                  t2 AS (SELECT a.x+b.x+c.x+d.x AS x FROM t1 a, t1 b, t1 c, t1 d),
                  t3 AS (SELECT a.x+b.x+c.x+d.x AS x FROM t2 a, t2 b, t2 c, t2 d),
                  t4 AS (SELECT a.x+b.x+c.x+d.x AS x FROM t3 a, t3 b, t3 c, t3 d),
                  t5 AS (SELECT a.x+b.x+c.x+d.x AS x FROM t4 a, t4 b, t4 c, t4 d)
                SELECT x FROM t5
                """;
        assertQueryFails(query, "Number of stages in the query \\([0-9]+\\) exceeds the allowed maximum \\([0-9]+\\).*");
    }

    @Test
    public void testRowSubscriptWithReservedKeyword()
    {
        // Subscript over field named after reserved keyword. This test needs to run in distributed
        // mode, as it uncovers a problem during deserialization plan expressions
        assertQuery(
                "SELECT cast(row(1) AS row(\"cross\" bigint))[1]",
                "VALUES 1");
    }

    @Test
    public void testRowTypeWithReservedKeyword()
    {
        // This test is here because it only reproduces the issue (https://github.com/trinodb/trino/issues/1962)
        // when running in distributed mode
        assertQuery(
                "SELECT cast(row(1) AS row(\"cross\" bigint)).\"cross\"",
                "VALUES 1");
    }

    @Test
    public void testExplain()
    {
        assertExplain(
                "explain select name from nation where abs(nationkey) = 22",
                Pattern.quote("abs(nationkey)"),
                "Estimates: \\{rows: .* \\(.*\\), cpu: .*, memory: .*, network: .*}",
                "Trino version: .*");
    }

    @Test
    public void testExplainDistributed()
    {
        assertExplain(
                "explain (type distributed) select name from nation where abs(nationkey) = 22",
                Pattern.quote("abs(nationkey)"),
                "Estimates: \\{rows: .* \\(.*\\), cpu: .*, memory: .*, network: .*}",
                "Trino version: .*");
    }

    // explain analyze can only run on coordinator
    @Test
    public void testExplainAnalyze()
    {
        assertExplainAnalyze(
                noJoinReordering(BROADCAST),
                "EXPLAIN ANALYZE SELECT * FROM (SELECT nationkey, regionkey FROM nation GROUP BY nationkey, regionkey) a, nation b WHERE a.regionkey = b.regionkey",
                "Trino version: .*");
        assertExplainAnalyze(
                "EXPLAIN ANALYZE SELECT * FROM nation a, nation b WHERE a.nationkey = b.nationkey",
                "Left \\(probe\\) Input avg\\.: .* rows, Input std\\.dev\\.: .*",
                "Right \\(build\\) Input avg\\.: .* rows, Input std\\.dev\\.: .*");
        assertExplainAnalyze(
                Session.builder(getSession())
                        .setSystemProperty(ENABLE_DYNAMIC_FILTERING, "false")
                        .build(),
                "EXPLAIN ANALYZE SELECT * FROM nation a, nation b WHERE a.nationkey = b.nationkey",
                "Left \\(probe\\) Input avg\\.: .* rows, Input std\\.dev\\.: .*",
                "Right \\(build\\) Input avg\\.: .* rows, Input std\\.dev\\.: .*");

        assertExplainAnalyze(
                "EXPLAIN ANALYZE SELECT * FROM nation a, nation b WHERE a.nationkey = b.nationkey",
                "Estimates: \\{rows: .* \\(.*\\), cpu: .*, memory: .*, network: .*}");
    }

    @Test
    public void testExplainAnalyzeDynamicFilterInfo()
    {
        // ExplainAnalyzeOperator may finish before dynamic filter stats are reported to QueryInfo
        assertEventually(() -> assertExplainAnalyze(
                "EXPLAIN ANALYZE SELECT * FROM nation a, nation b WHERE a.nationkey = b.nationkey",
                "Dynamic filters: \n.*ranges=1, \\{\\[0,24]}.* collection time=\\d+.*"));
    }

    @Test
    public void testExplainAnalyzeVerbose()
    {
        assertExplainAnalyze(
                "EXPLAIN ANALYZE VERBOSE SELECT * FROM nation a",
                "'Input rows distribution' = \\{count=.*, p01=.*, p05=.*, p10=.*, p25=.*, p50=.*, p75=.*, p90=.*, p95=.*, p99=.*, min=.*, max=.*}",
                "'CPU time distribution \\(s\\)' = \\{count=.*, p01=.*, p05=.*, p10=.*, p25=.*, p50=.*, p75=.*, p90=.*, p95=.*, p99=.*, min=.*, max=.*}",
                "'Scheduled time distribution \\(s\\)' = \\{count=.*, p01=.*, p05=.*, p10=.*, p25=.*, p50=.*, p75=.*, p90=.*, p95=.*, p99=.*, min=.*, max=.*}",
                "Output buffer active time: .*, buffer full time: .*, memory blocked time: .*, buffer utilization distribution \\(%\\): \\{p01=.*, p05=.*, p10=.*, p25=.*, p50=.*, p75=.*, p90=.*, p95=.*, p99=.*, max=.*}",
                "Task output distribution: \\{count=.*, p01=.*, p05=.*, p10=.*, p25=.*, p50=.*, p75=.*, p90=.*, p95=.*, p99=.*, max=.*}",
                "Task input distribution: \\{count=.*, p01=.*, p05=.*, p10=.*, p25=.*, p50=.*, p75=.*, p90=.*, p95=.*, p99=.*, max=.*}",
                "Trino version: .*");
    }

    @Test
    public void testExplainAnalyzeVerboseWindow()
    {
        // One partition for each of the 1000 customers with orders, whatever the number of drivers and tasks
        assertExplainAnalyze(
                "EXPLAIN ANALYZE VERBOSE SELECT orderkey, rank() OVER (PARTITION BY custkey ORDER BY orderdate) FROM orders",
                "'Index rows distribution' = \\{count=[1-9]\\d*, .*",
                "'Index size distribution \\(bytes\\)' = \\{count=[1-9]\\d*, .*",
                "'Indexes per driver distribution' = \\{count=[1-9]\\d*, .*",
                "'Partition rows distribution' = \\{count=1000, .*");
    }

    @Test
    public void testExplainAnalyzeVerboseOutputOperatorMetrics()
    {
        // the fragment root has an operator of its own, which used to hide the output operator
        assertExplainAnalyzeVerboseOutputOperatorMetrics("SELECT orderstatus, count(*) FROM orders GROUP BY orderstatus");
        // the leaf fragment root, a partial limit over a local merge, has no operator of its own, so the output operator used to print as the root
        assertExplainAnalyzeVerboseOutputOperatorMetrics("SELECT custkey, orderkey FROM orders ORDER BY custkey LIMIT 1");
    }

    private void assertExplainAnalyzeVerboseOutputOperatorMetrics(@Language("SQL") String query)
    {
        QueryRunner queryRunner = getDistributedQueryRunner();
        MaterializedResultWithPlan result = queryRunner.executeWithPlan(getSession(), "EXPLAIN ANALYZE VERBOSE " + query);
        String explain = (String) result.result().getOnlyValue();

        // an "Output metrics:" label is followed by one indented "'name' = value" line per metric
        String metricLine = "[^'\n]*'[^']+' = .*\n";
        String serializerInputBytes = "'exchangeSerializerInputBytes' = LongCount\\{total=(\\d+)}";
        long outputMetricsBytes = sumMatches(Pattern.compile("Output metrics:\n(?:" + metricLine + ")*?[^'\n]*" + serializerInputBytes), explain);
        long allBytes = sumMatches(Pattern.compile(serializerInputBytes), explain);

        // EXPLAIN ANALYZE covers every stage below the one running it
        StagesInfo stages = queryRunner.getCoordinator().getQueryManager().getFullQueryInfo(result.queryId()).getStages().orElseThrow();
        Set<String> outputOperatorTypes = ImmutableSet.of("PartitionedOutputOperator", "TaskOutputOperator");
        long serializedBytes = stages.getSubStagesDeep(stages.getOutputStageId()).stream()
                .flatMap(stage -> stage.stageStats().getOperatorSummaries().stream())
                .filter(operator -> outputOperatorTypes.contains(operator.getOperatorType()))
                .map(operator -> operator.getMetrics().mergeWith(operator.getPipelineMetrics()).getMetrics().get("exchangeSerializerInputBytes"))
                .filter(Objects::nonNull)
                .mapToLong(metric -> ((Count<?>) metric).getTotal())
                .sum();

        assertThat(outputMetricsBytes)
                .as(explain)
                .isPositive()
                .isEqualTo(allBytes)
                .isEqualTo(serializedBytes);
    }

    private static long sumMatches(Pattern pattern, String text)
    {
        return pattern.matcher(text)
                .results()
                .mapToLong(match -> parseLong(match.group(1)))
                .sum();
    }

    @Test
    public void testExplainAnalyzeTopLevelTimes()
    {
        assertExplainAnalyze(
                "EXPLAIN ANALYZE SELECT * FROM nation a",
                "Queued: .*s, Analysis: .*s, Planning: .*s, Execution: .*s\n");
    }

    @Test
    public void testInsertWithCoercion()
    {
        String tableName = "test_insert_with_coercion_" + randomNameSuffix();

        assertUpdate("CREATE TABLE " + tableName + " (" +
                "tinyint_column tinyint, " +
                "integer_column integer, " +
                "decimal_column decimal(5, 3), " +
                "real_column real, " +
                "char_column char(3), " +
                "bounded_varchar_column varchar(3), " +
                "unbounded_varchar_column varchar, " +
                "date_column date)");

        assertUpdate("INSERT INTO " + tableName + " (tinyint_column, integer_column, decimal_column, real_column) VALUES (1e0, 2e0, 3e0, 4e0)", 1);
        assertUpdate("INSERT INTO " + tableName + " (char_column, bounded_varchar_column, unbounded_varchar_column) VALUES (VARCHAR 'aa     ', VARCHAR 'aa     ', VARCHAR 'aa     ')", 1);
        assertUpdate("INSERT INTO " + tableName + " (char_column, bounded_varchar_column, unbounded_varchar_column) VALUES (NULL, NULL, NULL)", 1);
        assertUpdate("INSERT INTO " + tableName + " (char_column, bounded_varchar_column, unbounded_varchar_column) VALUES (CAST(NULL AS varchar), CAST(NULL AS varchar), CAST(NULL AS varchar))", 1);
        assertUpdate("INSERT INTO " + tableName + " (date_column) VALUES (TIMESTAMP '2019-11-18 22:13:40')", 1);

        assertQuery(
                "SELECT * FROM " + tableName,
                "VALUES " +
                        "(1, 2, 3, 4, NULL, NULL, NULL, NULL), " +
                        "(NULL, NULL, NULL, NULL, 'aa ', 'aa ', 'aa     ', NULL), " +
                        "(NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL), " +
                        "(NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL), " +
                        "(NULL, NULL, NULL, NULL, NULL, NULL, NULL, DATE '2019-11-18')");

        assertQueryFails("INSERT INTO " + tableName + " (integer_column) VALUES (3e9)", "Out of range for integer: 3.0E9");
        assertQueryFails("INSERT INTO " + tableName + " (char_column) VALUES ('abcd')", "\\QCannot truncate non-space characters when casting from varchar(4) to char(3) on INSERT");
        assertQueryFails("INSERT INTO " + tableName + " (bounded_varchar_column) VALUES ('abcd')", "\\QCannot truncate non-space characters when casting from varchar(4) to varchar(3) on INSERT");

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testInsertWithCoercionIntoNestedCharacterType()
    {
        String tableName = "test_insert_nested_char_coercion_" + randomNameSuffix();

        assertUpdate("CREATE TABLE " + tableName + " (" +
                "array_column array(char(3)), " +
                "map_column map(char(3), char(3)), " +
                "row_column row(field char(3)))");

        // varchar values are assignable to character types nested in array, map and row, trimming/padding to the target length
        assertUpdate("INSERT INTO " + tableName + " VALUES (" +
                "ARRAY[VARCHAR 'aa     ', NULL], " +
                "MAP(ARRAY[VARCHAR 'k'], ARRAY[VARCHAR 'v     ']), " +
                "CAST(ROW(VARCHAR 'r') AS row(field varchar)))", 1);
        // a null structural value stays null rather than becoming a structure of null fields
        assertUpdate("INSERT INTO " + tableName + " VALUES (NULL, NULL, NULL)", 1);

        assertThat(query("SELECT * FROM " + tableName))
                .skippingTypesCheck()
                .matches("VALUES " +
                        "(ARRAY[CAST('aa' AS char(3)), NULL], MAP(ARRAY[CAST('k' AS char(3))], ARRAY[CAST('v' AS char(3))]), CAST(ROW('r') AS row(field char(3)))), " +
                        "(NULL, NULL, NULL)");

        // the no-truncation guard recurses into character types nested in array, map and row, covering every branch:
        // the array element, the map value (transform_values), the map key (transform_keys) and the row field
        assertQueryFails("INSERT INTO " + tableName + " (array_column) VALUES (ARRAY['abcd'])",
                "\\QCannot truncate non-space characters when casting from varchar(4) to char(3) on INSERT");
        assertQueryFails("INSERT INTO " + tableName + " (map_column) VALUES (MAP(ARRAY['k'], ARRAY['abcd']))",
                "\\QCannot truncate non-space characters when casting from varchar(4) to char(3) on INSERT");
        assertQueryFails("INSERT INTO " + tableName + " (map_column) VALUES (MAP(ARRAY['abcd'], ARRAY['k']))",
                "\\QCannot truncate non-space characters when casting from varchar(4) to char(3) on INSERT");
        // the row field is exercised via a full-table INSERT: a single-column VALUES of a one-field row would flatten to
        // the field type, so the other (non-truncating) columns are supplied to keep the row value a row
        assertQueryFails("INSERT INTO " + tableName + " VALUES (ARRAY[VARCHAR 'a'], MAP(ARRAY[VARCHAR 'k'], ARRAY[VARCHAR 'v']), CAST(ROW('abcd') AS row(field varchar(4))))",
                "\\QCannot truncate non-space characters when casting from varchar(4) to char(3) on INSERT");

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testCreateTableAsTable()
    {
        // Ensure CTA works when the table exposes hidden fields
        // First, verify that the table 'nation' contains the expected hidden column 'row_number'
        assertThat(query("SELECT count(*) FROM information_schema.columns " +
                "WHERE table_catalog = 'tpch' and table_schema = 'tiny' and table_name = 'nation' and column_name = 'row_number'"))
                .matches("VALUES BIGINT '0'");
        assertThat(query("SELECT min(row_number) FROM tpch.tiny.nation"))
                .matches("VALUES BIGINT '0'");

        assertUpdate(getSession(), "CREATE TABLE create_table_as_table AS TABLE tpch.tiny.nation", 25);
        assertThat(query("SELECT * FROM create_table_as_table"))
                .matches("SELECT * FROM tpch.tiny.nation");

        // Verify that hidden column is not present in the created table
        assertThat(query("SELECT min(row_number) FROM create_table_as_table"))
                .failure().hasMessage("line 1:12: Column 'row_number' cannot be resolved");
        assertUpdate(getSession(), "DROP TABLE create_table_as_table");
    }

    @Test
    public void testInsertTableIntoTable()
    {
        // Ensure INSERT works when the source table exposes hidden fields
        // First, verify that the table 'nation' contains the expected hidden column 'row_number'
        assertThat(query("SELECT count(*) FROM information_schema.columns " +
                "WHERE table_catalog = 'tpch' and table_schema = 'tiny' and table_name = 'nation' and column_name = 'row_number'"))
                .matches("VALUES BIGINT '0'");
        assertThat(query("SELECT min(row_number) FROM tpch.tiny.nation"))
                .matches("VALUES BIGINT '0'");

        // Create empty target table for INSERT
        assertUpdate(getSession(), "CREATE TABLE test_insert_table_into_table AS TABLE tpch.tiny.nation WITH NO DATA", 0);
        assertThat(query("SELECT * FROM test_insert_table_into_table"))
                .matches("SELECT * FROM tpch.tiny.nation LIMIT 0");

        // Verify that the hidden column is not present in the created table
        assertThat(query("SELECT row_number FROM test_insert_table_into_table"))
                .failure().hasMessage("line 1:8: Column 'row_number' cannot be resolved");

        // Insert values from the original table into the created table
        assertUpdate(getSession(), "INSERT INTO test_insert_table_into_table TABLE tpch.tiny.nation", 25);
        assertThat(query("SELECT * FROM test_insert_table_into_table"))
                .matches("SELECT * FROM tpch.tiny.nation");

        assertUpdate(getSession(), "DROP TABLE test_insert_table_into_table");
    }

    @Test
    public void testImplicitCastToRowWithFieldsRequiringDelimitation()
    {
        // source table uses char(4) as ROW fields
        assertUpdate("CREATE TABLE source_table(r ROW(a char(4), b char(4)))");

        // target table uses varchar as ROW fields which will enforce implicit CAST on INSERT
        // field names in target table require delimitation
        //  - "a b" has whitespace
        //  - "from" is a reserved key word
        assertUpdate("CREATE TABLE target_table(r ROW(\"a b\" varchar, \"from\" varchar))");

        // run INSERT to verify that field names in generated CAST expressions are properly delimited
        assertUpdate("INSERT INTO target_table SELECT * from source_table", 0);
    }

    @Test
    @Timeout(10)
    public void testQueryTransitionsToRunningState()
    {
        String query = format(
                // use random marker in query for unique matching below
                "SELECT count(*) c_%s FROM lineitem CROSS JOIN lineitem CROSS JOIN lineitem",
                randomNameSuffix());
        QueryRunner queryRunner = getDistributedQueryRunner();
        ListenableFuture<?> queryFuture = Futures.submit(
                () -> queryRunner.execute(getSession(), query), executorService);

        QueryManager queryManager = queryRunner.getCoordinator().getQueryManager();
        assertEventually(() -> {
            List<BasicQueryInfo> queryInfos = queryManager.getQueries().stream()
                    .filter(q -> q.getQuery().equals(query))
                    .collect(toImmutableList());

            assertThat(queryInfos).hasSize(1);
            assertThat(queryInfos.get(0).getState()).isEqualTo(RUNNING);
            // we are good. Let's kill the query
            queryManager.cancelQuery(queryInfos.get(0).getQueryId());
        });

        assertThatThrownBy(queryFuture::get).hasMessageContaining("Query was canceled");
    }

    @Test
    @Timeout(30)
    public void testSelectiveLimit()
    {
        assertQuery(
                "" +
                        "SELECT * FROM (" +
                        "   (SELECT orderkey AS a FROM tpch.sf10000.orders WHERE orderkey=-1)" +
                        " UNION ALL SELECT * FROM (values -1) AS t(a))" +
                        "WHERE a=-1 " +
                        "LIMIT 1",
                "VALUES -1");
    }

    @Test
    public void testRowConstructorColumnLimit()
    {
        // Generate a query with 859 columns: SELECT row(col1, col2, ....col859) from t
        String colNames = "orderkey, custkey, orderstatus, totalprice, orderpriority, clerk, shippriority, comment, orderdate";
        String rowFields = colNames + (", " + colNames).repeat(94) + ", orderkey, custkey,  orderstatus, totalprice";
        @Language("SQL") String query = "SELECT row(" + rowFields + ") FROM (select * from tpch.tiny.orders limit 1) t(" + colNames + ")";
        assertThat(getQueryRunner().execute(query).getOnlyValue()).isNotNull();
    }

    @Test
    public void testFragmentPartitioningWithValues()
    {
        // Test fragment with empty VALUES and a table scan
        Session broadcastJonSession = testSessionBuilder(getSession())
                .setSystemProperty(JOIN_DISTRIBUTION_TYPE, "BROADCAST")
                .build();
        assertUpdate("CREATE TABLE t1 (a bigint)");
        assertUpdate("INSERT INTO t1 VALUES (1), (2), (3)", 3);
        assertUpdate("CREATE TABLE t2 (a bigint, b varchar)");
        assertThat(query(
                broadcastJonSession,
                """
                WITH t3 AS (
                            SELECT a, CAST(null AS varchar) b FROM t1
                            UNION ALL
                            SELECT a, b FROM t2)
                SELECT * FROM t3 WHERE b IN (SELECT b FROM t2)
                """))
                .returnsEmptyResult();
        assertUpdate("DROP TABLE t1");
        assertUpdate("DROP TABLE t2");

        // Test fragment with empty VALUES and no table scans
        assertQuery("SELECT * FROM (SELECT 2 WHERE FALSE)");
    }
}
