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
package io.trino.plugin.oracle;

import com.google.common.collect.ImmutableList;
import io.trino.Session;
import io.trino.plugin.jdbc.BaseJdbcConnectorTest;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.testing.MaterializedResult;
import io.trino.testing.TestingConnectorBehavior;
import io.trino.testing.sql.TestTable;
import io.trino.testing.sql.TestView;
import org.junit.jupiter.api.Test;

import java.time.LocalDate;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;

import static io.trino.plugin.oracle.TestingOracleServer.TEST_USER;
import static io.trino.spi.connector.ConnectorMetadata.MODIFYING_ROWS_MESSAGE;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.testing.MaterializedResult.resultBuilder;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static java.lang.String.format;
import static java.util.Locale.ENGLISH;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assumptions.abort;

public abstract class BaseOracleConnectorTest
        extends BaseJdbcConnectorTest
{
    @Override
    protected boolean hasBehavior(TestingConnectorBehavior connectorBehavior)
    {
        return switch (connectorBehavior) {
            case SUPPORTS_JOIN_PUSHDOWN -> true;
            case SUPPORTS_ADD_COLUMN_WITH_COMMENT,
                 SUPPORTS_ADD_COLUMN_WITH_POSITION,
                 SUPPORTS_AGGREGATION_PUSHDOWN_CORRELATION,
                 SUPPORTS_AGGREGATION_PUSHDOWN_REGRESSION,
                 SUPPORTS_PREDICATE_ARITHMETIC_EXPRESSION_PUSHDOWN,
                 SUPPORTS_PREDICATE_EXPRESSION_PUSHDOWN_WITH_LIKE,
                 SUPPORTS_ARRAY,
                 SUPPORTS_CREATE_SCHEMA,
                 SUPPORTS_CREATE_TABLE_WITH_COLUMN_COMMENT,
                 SUPPORTS_DROP_NOT_NULL_CONSTRAINT,
                 SUPPORTS_JOIN_PUSHDOWN_WITH_DISTINCT_FROM,
                 SUPPORTS_MAP_TYPE,
                 SUPPORTS_RENAME_TABLE_ACROSS_SCHEMAS,
                 SUPPORTS_ROW_TYPE,
                 SUPPORTS_SET_COLUMN_TYPE,
                 SUPPORTS_TOPN_PUSHDOWN,
                 SUPPORTS_MERGE,
                 SUPPORTS_ROW_LEVEL_UPDATE -> false;
            default -> super.hasBehavior(connectorBehavior);
        };
    }

    @Override
    protected String dataMappingTableName(String trinoTypeName)
    {
        return "tmp_trino_" + System.nanoTime();
    }

    @Override
    protected Optional<DataMappingTestSetup> filterDataMappingSmokeTestData(DataMappingTestSetup dataMappingTestSetup)
    {
        String typeName = dataMappingTestSetup.getTrinoTypeName();
        if (typeName.equals("date")) {
            // Oracle TO_DATE function returns +10 days during julian and gregorian calendar switch
            if (dataMappingTestSetup.getSampleValueLiteral().equals("DATE '1582-10-05'")) {
                return Optional.empty();
            }
        }
        if (typeName.equals("time") ||
                typeName.equals("time(6)") ||
                typeName.equals("timestamp(6) with time zone")) {
            return Optional.of(dataMappingTestSetup.asUnsupported());
        }
        if (typeName.equals("boolean")) {
            // Oracle does not have native support for boolean however usually it is represented as number(1)
            return Optional.empty();
        }

        return Optional.of(dataMappingTestSetup);
    }

    @Override
    protected TestTable createTableWithDefaultColumns()
    {
        return new TestTable(
                onRemoteDatabase(),
                "test_default_cols",
                "(col_required decimal(20,0) NOT NULL," +
                        "col_nullable decimal(20,0)," +
                        "col_default decimal(20,0) DEFAULT 43," +
                        "col_nonnull_default decimal(20,0) DEFAULT 42 NOT NULL ," +
                        "col_required2 decimal(20,0) NOT NULL)");
    }

    @Override
    protected TestTable createTableWithUnsupportedColumn()
    {
        return new TestTable(
                onRemoteDatabase(),
                "test_unsupported_col",
                "(one NUMBER(19), two BFILE, three VARCHAR2(10 CHAR))");
    }

    @Test
    void testReadingFloatWithQueryTableFunction()
    {
        testReadingFloatWithQueryTableFunction("FLOAT");
        testReadingFloatWithQueryTableFunction("FLOAT(23)");
        testReadingFloatWithQueryTableFunction("FLOAT(24)");
        testReadingFloatWithQueryTableFunction("FLOAT(53)");
        testReadingFloatWithQueryTableFunction("FLOAT(126)");
    }

    private void testReadingFloatWithQueryTableFunction(String floatType)
    {
        try (TestTable table = new TestTable(onRemoteDatabase(), "test_float_" + randomNameSuffix(), "(x int, y %s)".formatted(floatType))) {
            String tableName = table.getName();
            assertUpdate("INSERT INTO " + tableName + " VALUES (1, 0.123), (2, 456.789), (3, NULL)", 3);

            // test both query with and without through query table function, make sure the type and values are the same
            // for the oracle FLOAT type
            String expectedValues = "VALUES CAST(0.123 AS DOUBLE), CAST(456.789 AS DOUBLE), CAST(NULL as DOUBLE)";
            assertThat(query("SELECT y FROM " + tableName))
                    .matches(expectedValues);
            assertThat(query("SELECT y FROM TABLE(system.query('SELECT * FROM " + tableName + "'))"))
                    .matches(expectedValues);
        }
    }

    @Test
    @Override
    public void testShowColumns()
    {
        assertThat(query("SHOW COLUMNS FROM orders")).result().matches(getDescribeOrdersResult());
    }

    @Override
    protected boolean isColumnNameRejected(Exception exception, String columnName, boolean delimited)
    {
        if (columnName.equals("a\"quote") && exception.getMessage().contains("ORA-25716: The identifier contains a double quotation mark (\") character")) {
            return true;
        }

        return false;
    }

    @Override
    protected MaterializedResult getDescribeOrdersResult()
    {
        return resultBuilder(VARCHAR, VARCHAR, VARCHAR, VARCHAR)
                .row("orderkey", "decimal(19,0)", "", "")
                .row("custkey", "decimal(19,0)", "", "")
                .row("orderstatus", "varchar(1)", "", "")
                .row("totalprice", "double", "", "")
                .row("orderdate", "timestamp(0)", "", "")
                .row("orderpriority", "varchar(15)", "", "")
                .row("clerk", "varchar(15)", "", "")
                .row("shippriority", "decimal(10,0)", "", "")
                .row("comment", "varchar(79)", "", "")
                .build();
    }

    @Test
    @Override
    public void testShowCreateTable()
    {
        assertThat((String) computeActual("SHOW CREATE TABLE orders").getOnlyValue())
                // If the connector reports additional column properties, the expected value needs to be adjusted in the test subclass
                .matches(
                        """
                        CREATE TABLE \\w+\\.\\w+\\.orders \\Q(
                           orderkey decimal(19, 0),
                           custkey decimal(19, 0),
                           orderstatus varchar(1),
                           totalprice double,
                           orderdate timestamp(0),
                           orderpriority varchar(15),
                           clerk varchar(15),
                           shippriority decimal(10, 0),
                           comment varchar(79)
                        )\
                        """);
    }

    @Test
    public void testTimestampOutOfPrecisionRounded()
    {
        String tableName = "test_timestamp_" + randomNameSuffix();

        assertUpdate("CREATE TABLE " + tableName + " (t timestamp(12))");

        assertThat(getColumnType(tableName, "t"))
                .isEqualTo("timestamp(9)");

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    @Override
    public void testCharVarcharComparison()
    {
        // test overridden because super uses an all-space char value ('   ') that is nulled-out by Oracle

        try (TestTable table = newTrinoTable(
                "test_char_varchar",
                "(k, v) AS VALUES" +
                        "   (-1, CAST(NULL AS char(3))), " +
                        "   (6, CAST('x  ' AS char(3)))")) {
            assertQuery(
                    "SELECT k, v FROM " + table.getName() + " WHERE v = CAST('x' AS varchar(2))",
                    "VALUES (6, 'x  ')");

            assertQueryReturnsEmptyResult(
                    "SELECT k, v FROM " + table.getName() + " WHERE v = CAST('x ' AS varchar(2))");
        }
    }

    @Test
    @Override
    public void testVarcharCharComparison()
    {
        // test overridden because Oracle nulls-out '' varchar value, impacting results

        try (TestTable table = newTrinoTable(
                "test_varchar_char",
                "(k, v) AS VALUES" +
                        "   (-1, CAST(NULL AS varchar(3))), " +
                        "   (0, CAST('' AS varchar(3)))," + // '' gets replaced with null in Oracle
                        "   (1, CAST(' ' AS varchar(3))), " +
                        "   (2, CAST('  ' AS varchar(3))), " +
                        "   (3, CAST('   ' AS varchar(3)))," +
                        "   (4, CAST('x' AS varchar(3)))," +
                        "   (5, CAST('x ' AS varchar(3)))," +
                        "   (6, CAST('x  ' AS varchar(3)))")) {
            // The char value is coerced to varchar by trimming trailing spaces, then compared as varchar
            // (no blank padding): char '  ' becomes '', which would match only the empty varchar - but
            // Oracle stores '' as NULL, so nothing matches.
            assertQueryReturnsEmptyResult(
                    "SELECT k, v FROM " + table.getName() + " WHERE v = CAST('  ' AS char(2))");

            // char 'x ' becomes 'x', matching only the exact 'x'.
            assertQuery(
                    "SELECT k, v FROM " + table.getName() + " WHERE v = CAST('x ' AS char(2))",
                    "VALUES (4, 'x')");
        }
    }

    @Test
    @Override
    public void testAggregationWithUnsupportedResultType()
    {
        // Overridden because for approx_set(bigint) a ProjectNode is present above table scan because Oracle doesn't support bigint
        // array_agg returns array, which is not supported
        assertThat(query("SELECT array_agg(nationkey) FROM nation"))
                .skipResultsCorrectnessCheckForPushdown() // array_agg doesn't have a deterministic order of elements in result array
                .isNotFullyPushedDown(AggregationNode.class);
        // histogram returns map, which is not supported
        assertThat(query("SELECT histogram(regionkey) FROM nation")).isNotFullyPushedDown(AggregationNode.class);
        // multimap_agg returns multimap, which is not supported
        assertThat(query("SELECT multimap_agg(regionkey, nationkey) FROM nation")).isNotFullyPushedDown(AggregationNode.class);
        // approx_set returns HyperLogLog, which is not supported
        assertThat(query("SELECT approx_set(nationkey) FROM nation")).isNotFullyPushedDown(AggregationNode.class, ProjectNode.class);
    }

    @Override
    protected TestTable createAggregationTestTable(String name, List<String> rows)
    {
        return new TestTable(onRemoteDatabase(), name, "(short_decimal number(9, 3), long_decimal number(30, 10), a_bigint number(19), t_double binary_double)", rows);
    }

    @Test
    @Override
    public void testDeleteWithLike()
    {
        assertThatThrownBy(super::testDeleteWithLike)
                .hasStackTraceContaining("TrinoException: " + MODIFYING_ROWS_MESSAGE);
    }

    @Test
    public void testViews()
    {
        try (TestView view = new TestView(onRemoteDatabase(), getUser() + ".test_view", "SELECT 'O' as status FROM dual")) {
            assertQuery("SELECT status FROM " + view.getName(), "SELECT 'O'");
        }
    }

    @Test
    public void testSynonyms()
    {
        try (TestSynonym synonym = new TestSynonym(onRemoteDatabase(), getUser() + ".test_synonym", "FOR ORDERS")) {
            assertQueryFails("SELECT orderkey FROM " + synonym.getName(), "line 1:22: Table 'oracle.*' does not exist");
        }
    }

    @Test
    public void testPredicatePushdown()
    {
        // varchar equality
        assertThat(query("SELECT regionkey, nationkey, name FROM nation WHERE name = 'ROMANIA'"))
                .matches("VALUES (CAST(3 AS DECIMAL(19,0)), CAST(19 AS DECIMAL(19,0)), CAST('ROMANIA' AS varchar(25)))")
                .isFullyPushedDown();

        // varchar range
        assertThat(query("SELECT regionkey, nationkey, name FROM nation WHERE name BETWEEN 'POLAND' AND 'RPA'"))
                .matches("VALUES (CAST(3 AS DECIMAL(19,0)), CAST(19 AS DECIMAL(19,0)), CAST('ROMANIA' AS varchar(25)))")
                .isFullyPushedDown();

        // varchar different case
        assertThat(query("SELECT regionkey, nationkey, name FROM nation WHERE name = 'romania'"))
                .returnsEmptyResult()
                .isFullyPushedDown();

        // date equality
        assertThat(query("SELECT orderkey FROM orders WHERE orderdate = DATE '1992-09-29'"))
                .matches("VALUES CAST(1250 AS DECIMAL(19,0)), 34406, 38436, 57570")
                .isFullyPushedDown();

        // predicate over aggregation key (likely to be optimized before being pushed down into the connector)
        assertThat(query("SELECT * FROM (SELECT regionkey, sum(nationkey) FROM nation GROUP BY regionkey) WHERE regionkey = 3"))
                .matches("VALUES (CAST(3 AS decimal(19,0)), CAST(77 AS decimal(38,0)))")
                .isFullyPushedDown();

        // predicate over aggregation result
        assertThat(query("SELECT regionkey, sum(nationkey) FROM nation GROUP BY regionkey HAVING sum(nationkey) = 77"))
                .matches("VALUES (CAST(3 AS decimal(19,0)), CAST(77 AS decimal(38,0)))")
                .isFullyPushedDown();
    }

    @Test
    public void testPredicatePushdownForNumerics()
    {
        predicatePushdownTest("DECIMAL(9, 3)", "123.321", "<=", "124");
        predicatePushdownTest("DECIMAL(9, 3)", "123.321", "<=", "123.321");
        predicatePushdownTest("DECIMAL(9, 3)", "123.321", "=", "123.321");
        predicatePushdownTest("DECIMAL(30, 10)", "123456789.987654321", "<=", "123456790");
        predicatePushdownTest("DECIMAL(30, 10)", "123456789.987654321", "<=", "123456789.987654321");
        predicatePushdownTest("DECIMAL(30, 10)", "123456789.987654321", "=", "123456789.987654321");
        predicatePushdownTest("FLOAT(63)", "123456789.987654321", "<=", "CAST(123456789.99 AS REAL)");
        predicatePushdownTest("FLOAT(63)", "123456789.987654321", "<=", "CAST(123456789.99 AS DOUBLE)");
        predicatePushdownTest("FLOAT(126)", "123456789.987654321", "<=", "CAST(123456789.99 AS REAL)");
        predicatePushdownTest("FLOAT(126)", "123456789.987654321", "<=", "CAST(123456789.99 AS DOUBLE)");
        predicatePushdownTest("BINARY_FLOAT", "5.0f", "=", "CAST(5.0 AS REAL)");
        predicatePushdownTest("BINARY_DOUBLE", "20.233", "=", "CAST(20.233 AS DOUBLE)");
        predicatePushdownTest("NUMBER(5,3)", "5.0", "=", "CAST(5.0 AS DECIMAL(5,3))");
    }

    @Test
    public void testPredicatePushdownForChars()
    {
        predicatePushdownTest("CHAR(1)", "'0'", "=", "'0'");
        // An ordering comparison of a char column against a varchar value is not unwrapped (char is PAD SPACE,
        // varchar is NO PAD), so it no longer pushes down; the comparison must stay char-to-char to push down.
        predicatePushdownTest("CHAR(1)", "'0'", "<=", "CHAR'0'");
        predicatePushdownTest("CHAR(5)", "'0'", "=", "CHAR'0'");
        predicatePushdownTest("CHAR(7)", "'my_char'", "=", "CAST('my_char' AS CHAR(7))");
        predicatePushdownTest("NCHAR(7)", "'my_char'", "=", "CAST('my_char' AS CHAR(7))");
        predicatePushdownTest("VARCHAR2(7)", "'my_char'", "=", "CAST('my_char' AS VARCHAR(7))");
        predicatePushdownTest("NVARCHAR2(7)", "'my_char'", "=", "CAST('my_char' AS VARCHAR(7))");

        try (TestTable table = new TestTable(
                onRemoteDatabase(),
                getUser() + ".test_pdown_",
                "(c_clob CLOB, c_nclob NCLOB)",
                ImmutableList.of("'my_clob', 'my_nclob'"))) {
            assertThat(query(format("SELECT c_clob FROM %s WHERE c_clob = VARCHAR 'my_clob'", table.getName()))).isNotFullyPushedDown(FilterNode.class);
            assertThat(query(format("SELECT c_nclob FROM %s WHERE c_nclob = VARCHAR 'my_nclob'", table.getName()))).isNotFullyPushedDown(FilterNode.class);
        }
    }

    @Test
    public void testPredicatePushdownWithEmptyString()
    {
        try (TestTable table = newTrinoTable(
                "test_empty_string_pushdown",
                "(id varchar(1), a_varchar varchar(1), a_char char(1))",
                List.of(
                        "'1', 'a', 'a'",
                        "'2', 'b', 'b'",
                        "'3', NULL, NULL"))) {
            assertThat(query("SELECT id FROM " + table.getName() + " WHERE a_varchar <> ''"))
                    .matches("VALUES '1', '2'")
                    .isNotFullyPushedDown(FilterNode.class);
            assertThat(query("SELECT id FROM " + table.getName() + " WHERE a_varchar > ''"))
                    .matches("VALUES '1', '2'")
                    .isNotFullyPushedDown(FilterNode.class);
            assertThat(query("SELECT id FROM " + table.getName() + " WHERE a_varchar NOT IN ('a', '')"))
                    .matches("VALUES '2'")
                    .isNotFullyPushedDown(FilterNode.class);
            assertThat(query("SELECT id FROM " + table.getName() + " WHERE a_char NOT IN (CHAR 'a', CHAR '')"))
                    .matches("VALUES '2'")
                    .isNotFullyPushedDown(FilterNode.class);
            assertQueryFails("DELETE FROM " + table.getName() + " WHERE a_varchar <> ''", MODIFYING_ROWS_MESSAGE);
        }
    }

    @Test
    public void testTooLargeDomainCompactionThreshold()
    {
        assertQueryFails(
                Session.builder(getSession())
                        .setCatalogSessionProperty("oracle", "domain_compaction_threshold", "10000")
                        .build(),
                "SELECT * from nation",
                "Domain compaction threshold \\(10000\\) cannot exceed 1000");
    }

    @Test
    @Override // Override because Oracle allows SELECT query in execute procedure
    public void testExecuteProcedureWithInvalidQuery()
    {
        assertUpdate("CALL system.execute('SELECT 1')");
        assertQueryFails("CALL system.execute('invalid')", "(?s)Failed to execute query.*");
    }

    @Test
    @Override
    public void testNativeQuerySimple()
    {
        // override because Oracle requires the FROM clause, and it needs explicit type
        assertQuery("SELECT * FROM TABLE(system.query(query => 'SELECT CAST(1 AS number(2, 1)) FROM DUAL'))", "VALUES 1");
    }

    @Test
    @Override
    public void testNativeQueryParameters()
    {
        // override because Oracle requires the FROM clause, and it needs explicit type
        Session session = Session.builder(getSession())
                .addPreparedStatement("my_query_simple", "SELECT * FROM TABLE(system.query(query => ?))")
                .addPreparedStatement("my_query", "SELECT * FROM TABLE(system.query(query => format('SELECT %s FROM %s', ?, ?)))")
                .build();
        assertQuery(session, "EXECUTE my_query_simple USING 'SELECT CAST(1 AS number(2, 1)) a FROM DUAL'", "VALUES 1");
        assertQuery(session, "EXECUTE my_query USING 'a', '(SELECT CAST(2 AS number(2, 1)) a FROM DUAL) t'", "VALUES 2");
    }

    @Test
    @Override
    public void testNativeQueryInsertStatementTableDoesNotExist()
    {
        // override because Oracle succeeds in preparing query, and then fails because of no metadata available
        assertThat(getQueryRunner().tableExists(getSession(), "non_existent_table")).isFalse();
        assertThat(query("SELECT * FROM TABLE(system.query(query => 'INSERT INTO non_existent_table VALUES (1)'))"))
                .failure().hasMessageContaining("Query not supported: ResultSetMetaData not available for query: INSERT INTO non_existent_table VALUES (1)");
    }

    @Test
    @Override
    public void testNativeQueryIncorrectSyntax()
    {
        // override because Oracle succeeds in preparing query, and then fails because of no metadata available
        assertThat(query("SELECT * FROM TABLE(system.query(query => 'some wrong syntax'))"))
                .failure().hasMessageContaining("Query not supported: ResultSetMetaData not available for query: some wrong syntax");
    }

    @Test
    public void testNativeQueryMaterializedViewNumberZeroPrecision()
    {
        // Oracle JDBC reports precision=0 for COUNT(*) result columns in passthrough queries,
        // unlike regular NUMBER columns in table metadata which use 127 as the "unspecified" sentinel.
        // Without the fix this would throw "DECIMAL precision must be in range [1, 38]: 0".
        String viewName = getUser() + ".test_mv_num_" + randomNameSuffix();
        onRemoteDatabase().execute("CREATE MATERIALIZED VIEW " + viewName + " BUILD IMMEDIATE AS SELECT COUNT(*) AS col FROM dual");
        try {
            assertThat(query("SELECT * FROM TABLE(system.query(query => 'SELECT count(*) FROM " + viewName + "'))"))
                    .matches("VALUES NUMBER '1'");
        }
        finally {
            onRemoteDatabase().execute("DROP MATERIALIZED VIEW " + viewName);
        }
    }

    @Test
    public void testNativeQueryStoredViewExtractYearNumberZeroPrecision()
    {
        // EXTRACT(YEAR FROM date) returns NUMBER with columnSize=0, decimalDigits=0 via Oracle JDBC.
        // Without the fix this would throw "DECIMAL precision must be in range [1, 38]: 0".
        try (TestView view = new TestView(onRemoteDatabase(), getUser() + ".test_view_yr", "SELECT EXTRACT(YEAR FROM SYSDATE) AS yr FROM dual")) {
            assertThat(query("SELECT yr FROM TABLE(system.query(query => 'SELECT yr FROM " + view.getName() + "'))"))
                    .matches("VALUES NUMBER '" + LocalDate.now().getYear() + "'");
        }
    }

    @Test
    public void testNativeQueryStoredViewCountNumberZeroPrecision()
    {
        // COUNT(*) in a stored Oracle view returns NUMBER with columnSize=0, decimalDigits=0 via Oracle JDBC.
        // Without the fix this would throw "DECIMAL precision must be in range [1, 38]: 0".
        try (TestView view = new TestView(onRemoteDatabase(), getUser() + ".test_view_cnt", "SELECT COUNT(*) AS cnt FROM dual")) {
            assertThat(query("SELECT cnt FROM TABLE(system.query(query => 'SELECT cnt FROM " + view.getName() + "'))"))
                    .matches("VALUES NUMBER '1'");
        }
    }

    @Test
    public void testNativeQueryStoredViewSumNumberZeroPrecision()
    {
        // SUM() in a stored Oracle view returns NUMBER with columnSize=0, decimalDigits=0 via Oracle JDBC.
        // Without the fix this would throw "DECIMAL precision must be in range [1, 38]: 0".
        try (TestView view = new TestView(onRemoteDatabase(), getUser() + ".test_view_sum", "SELECT SUM(1) AS total FROM dual")) {
            assertThat(query("SELECT total FROM TABLE(system.query(query => 'SELECT total FROM " + view.getName() + "'))"))
                    .matches("VALUES NUMBER '1'");
        }
    }

    @Override
    protected TestTable simpleTable()
    {
        // override because Oracle does not support type bigint
        return new TestTable(onRemoteDatabase(), format("%s.simple_table", getSession().getSchema().orElseThrow()), "(col decimal(2, 1))", ImmutableList.of("1", "2"));
    }

    @Override
    protected String errorMessageForInsertIntoNotNullColumn(String columnName)
    {
        return format("ORA-01400: cannot insert NULL into \\(.*\"%s\"\\)\n\nhttps://docs.oracle.com/error-help/db/ora-01400/", columnName.toUpperCase(ENGLISH));
    }

    @Override
    protected void verifyAddNotNullColumnToNonEmptyTableFailurePermissible(Throwable e)
    {
        assertThat(e).hasMessageContaining("ORA-01758: table must be empty to add mandatory (NOT NULL) column");
    }

    @Override
    protected void verifyConcurrentAddColumnFailurePermissible(Exception e)
    {
        assertThat(e)
                .hasMessageContaining("ORA-14411: The DDL cannot be run concurrently with other DDLs");
    }

    @Override
    protected OptionalInt maxSchemaNameLength()
    {
        return OptionalInt.of(128);
    }

    @Override
    protected void verifySchemaNameLengthFailurePermissible(Throwable e)
    {
        assertThat(e).hasMessageContaining("ORA-00972");
    }

    @Override
    protected OptionalInt maxTableNameLength()
    {
        return OptionalInt.of(128);
    }

    @Override
    protected void verifyTableNameLengthFailurePermissible(Throwable e)
    {
        assertThat(e).hasMessageContaining("ORA-00972");
    }

    @Override
    protected OptionalInt maxColumnNameLength()
    {
        return OptionalInt.of(128);
    }

    @Override
    protected void verifyColumnNameLengthFailurePermissible(Throwable e)
    {
        assertThat(e).hasMessageContaining("ORA-00972");
    }

    @Override
    protected String sumDistinctAggregationPushdownExpectedResult()
    {
        return "VALUES (BIGINT '4', DECIMAL '8')";
    }

    private void predicatePushdownTest(String oracleType, String oracleLiteral, String operator, String filterLiteral)
    {
        String tableName = ("test_pdown_" + oracleType.replaceAll("[^a-zA-Z0-9]", ""))
                .replaceFirst("^(.{18}).*", "$1__");
        try (TestTable table = new TestTable(onRemoteDatabase(), getUser() + "." + tableName, format("(c %s)", oracleType))) {
            onRemoteDatabase().execute(format("INSERT INTO %s VALUES (%s)", table.getName(), oracleLiteral));

            assertThat(query(format("SELECT * FROM %s WHERE c %s %s", table.getName(), operator, filterLiteral)))
                    .isFullyPushedDown();
        }
    }

    @Test
    public void testJoinPushdownWithImplicitCast()
    {
        try (TestTable leftTable = newTrinoTable("left_table", "(id int, varchar_50 varchar(50))", ImmutableList.of("(1, 'India')", "(2, 'Poland')"));
                TestTable rightTable = newTrinoTable("right_table_", "(varchar_100 varchar(100), varchar_unbounded varchar)", ImmutableList.of("('India', 'Japan')", "('France', 'Poland')"))) {
            String leftTableName = leftTable.getName();
            String rightTableName = rightTable.getName();
            Session session = joinPushdownEnabled(getSession());

            // Implicit cast between bounded varchar
            String joinWithBoundedVarchar = "SELECT id FROM %s l %s %s r ON l.varchar_50 = r.varchar_100".formatted(leftTableName, "%s", rightTableName);
            assertThat(query(session, joinWithBoundedVarchar.formatted("LEFT JOIN")))
                    .isFullyPushedDown();
            assertThat(query(session, joinWithBoundedVarchar.formatted("RIGHT JOIN")))
                    .isFullyPushedDown();
            assertThat(query(session, joinWithBoundedVarchar.formatted("INNER JOIN")))
                    .isFullyPushedDown();
            assertThat(query(session, joinWithBoundedVarchar.formatted("FULL JOIN")))
                    .isFullyPushedDown();

            // Implicit cast between bounded and unbounded varchar
            String joinWithUnboundedVarchar = "SELECT id FROM %s l %s %s r ON l.varchar_50 = r.varchar_unbounded".formatted(leftTableName, "%s", rightTableName);
            assertThat(query(session, joinWithUnboundedVarchar.formatted("LEFT JOIN")))
                    .joinIsNotFullyPushedDown();
            assertThat(query(session, joinWithUnboundedVarchar.formatted("RIGHT JOIN")))
                    .joinIsNotFullyPushedDown();
            assertThat(query(session, joinWithUnboundedVarchar.formatted("INNER JOIN")))
                    .joinIsNotFullyPushedDown();
            assertThat(query(session, joinWithUnboundedVarchar.formatted("FULL JOIN")))
                    .joinIsNotFullyPushedDown();
        }
    }

    @Test
    public void testJoinWithCaseInsensitiveCollation()
    {
        // Use expression collation since the test database does not support column-level collations.
        String sql =
                """
                SELECT l.x
                FROM TABLE(system.query('SELECT CAST(''ABC'' AS VARCHAR2(10)) COLLATE BINARY_CI AS x FROM dual')) l
                JOIN TABLE(system.query('SELECT CAST(''abc'' AS VARCHAR2(10)) COLLATE BINARY_CI AS y FROM dual')) r ON l.x = r.y
                """;
        for (Session session : joinPushdownSessions(getSession())) {
            assertThat(query(session, sql))
                    .returnsEmptyResult()
                    .isFullyPushedDown();
        }
    }

    @Test
    public void testNumberWithDefaultScaleOnly()
    {
        Session session = Session.builder(getSession())
                .setCatalogSessionProperty("oracle", "number_default_scale", "0")
                .build();
        try (TestTable left = new TestTable(onRemoteDatabase(), "test_number_left_", "(id varchar2(1), x number, y number)", List.of("'1', 1, 1", "'2', 2, 1"));
                TestTable right = new TestTable(onRemoteDatabase(), "test_number_right_", "(y number)", List.of("1"))) {
            assertThat(query(session, "SELECT id FROM " + left.getName() + " WHERE x = 1"))
                    .matches("VALUES '1'")
                    .isFullyPushedDown();
            assertThat(query(session, "SELECT id FROM " + left.getName() + " WHERE x = y"))
                    .matches("VALUES '1'")
                    .isFullyPushedDown();

            String sql = "SELECT l.id FROM " + left.getName() + " l JOIN " + right.getName() + " r ON l.x = r.y";
            for (Session joinSession : joinPushdownSessions(session)) {
                assertThat(query(joinSession, sql))
                        .matches("VALUES '1'")
                        .isFullyPushedDown();
            }
        }
    }

    private Session roundedNumberSession()
    {
        return Session.builder(getSession())
                .setCatalogSessionProperty("oracle", "number_default_scale", "2")
                .setCatalogSessionProperty("oracle", "number_rounding_mode", "HALF_UP")
                .build();
    }

    @Test
    public void testRoundedNumberExpressions()
    {
        Session session = roundedNumberSession();
        try (TestTable table = new TestTable(onRemoteDatabase(), "test_rounded_number_", "(x number, y number)", List.of("1.234, 1.231", "1.234, 1.235"))) {
            // Trino rounds the inputs before evaluating the expression.
            assertThat(query(session, "SELECT sum(x) FROM " + table.getName()))
                    .matches("VALUES CAST(2.46 AS decimal(38, 2))");
            assertThat(query(session, "SELECT avg(y) FROM " + table.getName()))
                    .matches("VALUES CAST(1.24 AS decimal(38, 2))");
            assertThat(query(session, "SELECT CAST(x AS varchar(20)) FROM " + table.getName()))
                    .matches("VALUES CAST('1.23' AS varchar(20)), CAST('1.23' AS varchar(20))");
            assertThat(query(session, "SELECT count(x) FROM " + table.getName()))
                    .matches("VALUES BIGINT '2'")
                    .isFullyPushedDown();
        }
    }

    @Test
    public void testAggregationWithLob()
    {
        try (TestTable table = new TestTable(onRemoteDatabase(), "test_lob_aggregation_", "(x clob, y nclob, z blob)", List.of(
                "'abc', N'abc', HEXTORAW('AB')",
                "'abc', N'abc', HEXTORAW('AB')",
                "NULL, NULL, NULL"))) {
            for (String column : List.of("x", "y", "z")) {
                assertThat(query("SELECT count(*) FROM " + table.getName() + " GROUP BY " + column))
                        .matches("VALUES BIGINT '2', BIGINT '1'");
                assertThat(query("SELECT count(" + column + ") FROM " + table.getName()))
                        .matches("VALUES BIGINT '2'");
                assertThat(query("SELECT count(DISTINCT " + column + ") FROM " + table.getName()))
                        .matches("VALUES BIGINT '1'");
            }
            assertThat(query("SELECT min(x), max(y) FROM " + table.getName()))
                    .matches("VALUES (CAST('abc' AS varchar), CAST('abc' AS varchar))");
            assertThat(query("SELECT count(*) FROM " + table.getName()))
                    .matches("VALUES BIGINT '3'")
                    .isFullyPushedDown();
        }
    }

    @Test
    public void testFilterWithCaseInsensitiveCollation()
    {
        String source = "TABLE(system.query('SELECT CAST(''ABC'' AS VARCHAR2(10)) COLLATE BINARY_CI AS x FROM dual'))";
        String sql = "SELECT x FROM " + source + " WHERE x ";
        assertThat(query(sql + "= 'abc'")).returnsEmptyResult().isFullyPushedDown();
        assertThat(query(sql + "IN ('abc', 'def')")).returnsEmptyResult().isFullyPushedDown();
        assertThat(query(sql + "NOT IN ('abc', 'def')")).matches("VALUES CAST('ABC' AS varchar(10))").isFullyPushedDown();
        assertThat(query(sql + "< 'abc'")).matches("VALUES CAST('ABC' AS varchar(10))").isFullyPushedDown();
    }

    @Test
    public void testAggregationWithCaseInsensitiveCollation()
    {
        String source = "TABLE(system.query('SELECT CAST(column_value AS VARCHAR2(10)) COLLATE BINARY_CI AS x FROM TABLE(sys.odcivarchar2list(''a'', ''A'', ''B''))'))";
        assertThat(query("SELECT x, count(*) FROM " + source + " GROUP BY x"))
                .matches("VALUES (CAST('a' AS varchar(10)), BIGINT '1'), ('A', BIGINT '1'), ('B', BIGINT '1')")
                .isFullyPushedDown();
        assertThat(query("SELECT count(DISTINCT x) FROM " + source))
                .matches("VALUES BIGINT '3'")
                .isFullyPushedDown();
        assertThat(query("SELECT min(x), max(x) FROM " + source))
                .matches("VALUES (CAST('A' AS varchar(10)), CAST('a' AS varchar(10)))")
                .isFullyPushedDown();
    }

    @Test
    public void testJoinWithRoundedNumber()
    {
        assertJoinWithLossyMapping(roundedNumberSession(), "NUMBER", "1.231", "1.234", "DECIMAL '1.23'");
    }

    @Test
    public void testRoundedNumberNullPredicates()
    {
        Session session = roundedNumberSession();
        try (TestTable table = new TestTable(onRemoteDatabase(), "test_number_null_", "(x number)", List.of("1.231", "NULL"))) {
            assertThat(query(session, "SELECT count(*) FROM " + table.getName() + " WHERE x IS NOT NULL"))
                    .matches("VALUES BIGINT '1'")
                    .isFullyPushedDown();
            assertUpdate(session, "DELETE FROM " + table.getName() + " WHERE x IS NULL", 1);
        }
    }

    @Test
    public void testJoinWithTruncatedTimestampWithTimeZone()
    {
        assertJoinWithLossyMapping(
                getSession(),
                "TIMESTAMP(6) WITH TIME ZONE",
                "TIMESTAMP '2021-01-01 00:00:00.123100 +00:00'",
                "TIMESTAMP '2021-01-01 00:00:00.123900 +00:00'",
                "TIMESTAMP '2021-01-01 00:00:00.123 UTC'");
    }

    @Test
    public void testTruncatedTimestampWithTimeZoneRangeFilter()
    {
        try (TestTable table = new TestTable(onRemoteDatabase(), "test_tstz_filter_", "(id number(5), ts timestamp(6) with time zone)", List.of(
                "1, TIMESTAMP '2021-01-01 00:00:00.122900 +00:00'",
                "2, TIMESTAMP '2021-01-01 00:00:00.123100 +00:00'",
                "3, TIMESTAMP '2021-01-01 00:00:00.124500 +00:00'",
                "4, NULL"))) {
            String sql = "SELECT CAST(id AS integer) FROM " + table.getName() + " WHERE ts ";
            String timestamp = "TIMESTAMP '2021-01-01 00:00:00.123 UTC'";
            assertQueryStats(
                    getSession(),
                    sql + ">= " + timestamp,
                    stats -> assertThat(stats.getPhysicalInputPositions()).isEqualTo(2),
                    results -> assertThat(results.getOnlyColumnAsSet()).containsOnly(2, 3));
            assertQueryStats(
                    getSession(),
                    sql + "= " + timestamp,
                    stats -> assertThat(stats.getPhysicalInputPositions()).isEqualTo(1),
                    results -> assertThat(results.getOnlyColumnAsSet()).containsOnly(2));
            assertThat(query(sql + "> " + timestamp)).matches("VALUES 3");
            assertThat(query(sql + "<= " + timestamp)).matches("VALUES 1, 2");
            assertThat(query(sql + "<> " + timestamp)).matches("VALUES 1, 3");
            assertThat(query(sql + "IN (" + timestamp + ", TIMESTAMP '2021-01-01 00:00:00.124 UTC')")).matches("VALUES 2, 3");
            assertThat(query("SELECT count(*) FROM " + table.getName() + " WHERE ts >= " + timestamp))
                    .matches("VALUES BIGINT '2'")
                    .isFullyPushedDown();
            Session compacted = Session.builder(getSession())
                    .setCatalogSessionProperty("oracle", "domain_compaction_threshold", "1")
                    .build();
            assertThat(query(compacted, sql + "IN (TIMESTAMP '2021-01-01 00:00:00.122 UTC', TIMESTAMP '2021-01-01 00:00:00.124 UTC')"))
                    .matches("VALUES 1, 3");
            assertUpdate("DELETE FROM " + table.getName() + " WHERE ts > " + timestamp, 1);
            assertUpdate("DELETE FROM " + table.getName() + " WHERE ts IS NULL", 1);
        }
    }

    private void assertJoinWithLossyMapping(Session session, String type, String first, String second, String mappedValue)
    {
        // The two values compare equal only after the connector reads them.
        try (TestTable left = new TestTable(onRemoteDatabase(), "test_join_left_", "(id varchar2(1), x " + type + ")", List.of("'1', " + first));
                TestTable right = new TestTable(onRemoteDatabase(), "test_join_right_", "(y " + type + ")", List.of(second))) {
            assertThat(query(session, "SELECT id FROM " + left.getName() + " WHERE x = " + mappedValue))
                    .matches("VALUES '1'");

            String sql = "SELECT l.id FROM " + left.getName() + " l JOIN " + right.getName() + " r ON l.x = r.y";
            for (Session joinSession : joinPushdownSessions(session)) {
                assertThat(query(joinSession, sql))
                        .matches("VALUES '1'")
                        .joinIsNotFullyPushedDown();
            }
        }
    }

    @Test
    public void testAggregationWithLossyMapping()
    {
        Session session = roundedNumberSession();
        try (TestTable table = new TestTable(onRemoteDatabase(), "test_lossy_aggregation_", "(x number, ts timestamp(6) with time zone)", List.of(
                "1.231, TIMESTAMP '2021-01-01 00:00:00.123100 +00:00'",
                "1.234, TIMESTAMP '2021-01-01 00:00:00.123900 +00:00'"))) {
            for (String column : List.of("x", "ts")) {
                assertThat(query(session, "SELECT count(*) FROM " + table.getName() + " GROUP BY " + column))
                        .matches("VALUES BIGINT '2'");
                assertThat(query(session, "SELECT count(DISTINCT " + column + ") FROM " + table.getName()))
                        .matches("VALUES BIGINT '1'");
            }
        }
    }

    private List<Session> joinPushdownSessions(Session session)
    {
        Session enabled = joinPushdownEnabled(session);
        return List.of(
                enabled,
                Session.builder(enabled)
                        .setCatalogSessionProperty(session.getCatalog().orElseThrow(), "complex_join_pushdown_enabled", "false")
                        .build());
    }

    @Test
    public void testJoinPushdownWithNaN()
    {
        for (String type : List.of("real", "double")) {
            try (TestTable left = newTrinoTable("test_nan_join_left", "(id varchar(1), x " + type + ")", List.of("'1', nan()", "'2', 1"));
                    TestTable right = newTrinoTable("test_nan_join_right", "(id varchar(1), y " + type + ")", List.of("'1', nan()", "'2', 1"));
                    TestTable filterTable = newTrinoTable("test_nan_filter", "(id varchar(1), x " + type + ", y " + type + ")", List.of("'1', nan(), nan()", "'2', 1, 1", "'3', nan(), 1"))) {
                String joinQuery = "SELECT l.id FROM " + left.getName() + " l JOIN " + right.getName() + " r ON l.x = r.y";
                for (Session session : joinPushdownSessions(getSession())) {
                    assertThat(query(session, joinQuery)).matches("VALUES '2'");
                }

                assertThat(query("SELECT id FROM " + filterTable.getName() + " WHERE x = y"))
                        .matches("VALUES '2'")
                        .isNotFullyPushedDown(FilterNode.class);
                assertThat(query("SELECT id FROM " + filterTable.getName() + " WHERE x <> y"))
                        .matches("VALUES '1', '3'")
                        .isNotFullyPushedDown(FilterNode.class);
                assertThat(query("SELECT id FROM " + filterTable.getName() + " WHERE x > y"))
                        .returnsEmptyResult()
                        .isNotFullyPushedDown(FilterNode.class);
            }
        }
    }

    @Test
    public void testLegacyJoinPushdownWithLob()
    {
        Session legacySession = Session.builder(joinPushdownEnabled(getSession()))
                .setCatalogSessionProperty(getSession().getCatalog().orElseThrow(), "complex_join_pushdown_enabled", "false")
                .build();
        for (String type : ImmutableList.of("varchar", "varbinary")) {
            try (TestTable left = newTrinoTable("test_lob_join_left", "(id varchar(1), x " + type + ")", ImmutableList.of("'1', CAST('a' AS " + type + ")"));
                    TestTable right = newTrinoTable("test_lob_join_right", "(id varchar(1), y " + type + ")", ImmutableList.of("'1', CAST('a' AS " + type + ")"))) {
                assertThat(query(legacySession, "SELECT l.id FROM " + left.getName() + " l JOIN " + right.getName() + " r ON l.x = r.y"))
                        .matches("VALUES '1'")
                        .joinIsNotFullyPushedDown();
            }
        }
    }

    protected String getUser()
    {
        return TEST_USER;
    }

    @Override
    protected TestTable createCollatedVarcharTable(String namePrefix)
    {
        return abort("Oracle column collations need MAX_STRING_SIZE=EXTENDED");
    }

    @Override
    protected Session joinPushdownEnabled(Session session)
    {
        return Session.builder(super.joinPushdownEnabled(session))
                // strategy is AUTOMATIC by default and would not work for certain test cases (even if statistics are collected)
                .setCatalogSessionProperty(session.getCatalog().orElseThrow(), "join_pushdown_strategy", "EAGER")
                .build();
    }
}
