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
package io.trino.plugin.mysql;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.mysql.cj.jdbc.exceptions.MysqlDataTruncation;
import io.trino.Session;
import io.trino.plugin.jdbc.BaseJdbcConnectorTest;
import io.trino.plugin.jdbc.JdbcTableHandle;
import io.trino.spi.predicate.TupleDomain;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.testing.MaterializedResult;
import io.trino.testing.TestingConnectorBehavior;
import io.trino.testing.sql.SqlExecutor;
import io.trino.testing.sql.TestTable;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.time.LocalDate;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static com.google.common.base.Strings.nullToEmpty;
import static io.trino.plugin.jdbc.JdbcWriteSessionProperties.NON_TRANSACTIONAL_MERGE;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.planner.assertions.PlanMatchPattern.anyTree;
import static io.trino.sql.planner.assertions.PlanMatchPattern.node;
import static io.trino.sql.planner.assertions.PlanMatchPattern.tableScan;
import static io.trino.testing.MaterializedResult.resultBuilder;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static java.lang.String.format;
import static java.util.stream.Collectors.joining;
import static java.util.stream.IntStream.range;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public abstract class BaseMySqlConnectorTest
        extends BaseJdbcConnectorTest
{
    protected TestingMySqlServer mySqlServer;

    @Override
    protected boolean hasBehavior(TestingConnectorBehavior connectorBehavior)
    {
        return switch (connectorBehavior) {
            case SUPPORTS_JOIN_PUSHDOWN -> true;
            case SUPPORTS_ADD_COLUMN_WITH_COMMENT,
                 SUPPORTS_AGGREGATION_PUSHDOWN_CORRELATION,
                 SUPPORTS_AGGREGATION_PUSHDOWN_COUNT_DISTINCT,
                 SUPPORTS_AGGREGATION_PUSHDOWN_COVARIANCE,
                 SUPPORTS_AGGREGATION_PUSHDOWN_REGRESSION,
                 SUPPORTS_ARRAY,
                 SUPPORTS_COMMENT_ON_COLUMN,
                 SUPPORTS_CREATE_TABLE_WITH_COLUMN_COMMENT,
                 SUPPORTS_DROP_NOT_NULL_CONSTRAINT,
                 SUPPORTS_JOIN_PUSHDOWN_WITH_DISTINCT_FROM,
                 SUPPORTS_JOIN_PUSHDOWN_WITH_FULL_JOIN,
                 SUPPORTS_MAP_TYPE,
                 SUPPORTS_NEGATIVE_DATE,
                 SUPPORTS_PREDICATE_PUSHDOWN_WITH_VARCHAR_EQUALITY,
                 SUPPORTS_PREDICATE_PUSHDOWN_WITH_VARCHAR_INEQUALITY,
                 SUPPORTS_PREDICATE_EXPRESSION_PUSHDOWN_WITH_LIKE,
                 SUPPORTS_PREDICATE_ARITHMETIC_EXPRESSION_PUSHDOWN,
                 SUPPORTS_RENAME_SCHEMA,
                 SUPPORTS_ROW_TYPE,
                 SUPPORTS_SET_COLUMN_TYPE -> false;
            default -> super.hasBehavior(connectorBehavior);
        };
    }

    @Override
    protected Session getSession()
    {
        Session session = super.getSession();
        return Session.builder(session)
                .setCatalogSessionProperty(session.getCatalog().orElseThrow(), NON_TRANSACTIONAL_MERGE, "true")
                .build();
    }

    @Override
    protected TestTable createTableWithDefaultColumns()
    {
        return new TestTable(
                onRemoteDatabase(),
                "tpch.table",
                "(col_required BIGINT NOT NULL," +
                        "col_nullable BIGINT," +
                        "col_default BIGINT DEFAULT 43," +
                        "col_nonnull_default BIGINT NOT NULL DEFAULT 42," +
                        "col_required2 BIGINT NOT NULL)");
    }

    @Override
    protected TestTable createTableWithUnsupportedColumn()
    {
        return new TestTable(
                onRemoteDatabase(),
                "tpch.test_unsupported_column_present",
                "(one bigint, two bit(10), three varchar(10))");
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
        return nullToEmpty(exception.getMessage()).matches(".*(Incorrect column name).*");
    }

    @Override
    protected Optional<DataMappingTestSetup> filterDataMappingSmokeTestData(DataMappingTestSetup dataMappingTestSetup)
    {
        String typeName = dataMappingTestSetup.getTrinoTypeName();

        // MySQL TIMESTAMP has a range of '1970-01-01 00:00:01' UTC to '2038-01-19 03:14:07' UTC.
        if (typeName.equals("timestamp(3) with time zone")) {
            if (dataMappingTestSetup.getSampleValueLiteral().contains("1969")) {
                return Optional.of(new DataMappingTestSetup("timestamp(3) with time zone", "TIMESTAMP '1970-01-01 15:03:00.123 +01:00'", "TIMESTAMP '1970-01-31 17:03:00.456 +01:00'"));
            }
            return Optional.of(new DataMappingTestSetup("timestamp(3) with time zone", "TIMESTAMP '2020-02-12 15:03:00 +01:00'", "TIMESTAMP '2038-01-19 03:14:07.000 UTC'"));
        }
        else if (typeName.equals("timestamp(6) with time zone")) {
            if (dataMappingTestSetup.getSampleValueLiteral().contains("1969")) {
                return Optional.of(new DataMappingTestSetup("timestamp(6) with time zone", "TIMESTAMP '1970-01-01 15:03:00.123456 +01:00'", "TIMESTAMP '1970-01-31 17:03:00.123456 +01:00'"));
            }
            return Optional.of(new DataMappingTestSetup("timestamp(6) with time zone", "TIMESTAMP '2020-02-12 15:03:00 +01:00'", "TIMESTAMP '2038-01-19 03:14:07.000 UTC'"));
        }

        if (typeName.equals("timestamp")) {
            // TODO this should either work or fail cleanly
            return Optional.empty();
        }

        if (typeName.equals("boolean")) {
            // MySQL does not have built-in support for boolean type. MySQL provides BOOLEAN as the synonym of TINYINT(1)
            // Querying the column with a boolean predicate subsequently fails with "Cannot apply operator: tinyint = boolean"
            return Optional.empty();
        }

        return Optional.of(dataMappingTestSetup);
    }

    @Override
    protected MaterializedResult getDescribeOrdersResult()
    {
        return resultBuilder(VARCHAR, VARCHAR, VARCHAR, VARCHAR)
                .row("orderkey", "bigint", "", "")
                .row("custkey", "bigint", "", "")
                .row("orderstatus", "varchar(255)", "", "")
                .row("totalprice", "double", "", "")
                .row("orderdate", "date", "", "")
                .row("orderpriority", "varchar(255)", "", "")
                .row("clerk", "varchar(255)", "", "")
                .row("shippriority", "integer", "", "")
                .row("comment", "varchar(255)", "", "")
                .build();
    }

    @Test
    @Override
    public void testShowCreateTable()
    {
        assertThat(computeActual("SHOW CREATE TABLE orders").getOnlyValue())
                .isEqualTo(
                        """
                        CREATE TABLE mysql.tpch.orders (
                           orderkey bigint,
                           custkey bigint,
                           orderstatus varchar(255),
                           totalprice double,
                           orderdate date,
                           orderpriority varchar(255),
                           clerk varchar(255),
                           shippriority integer,
                           comment varchar(255)
                        )\
                        """);
    }

    @Test
    public void testCreateTableWithPrimaryKey()
    {
        verifyCreateTableDefinition(
                "(a bigint NOT NULL, b bigint, c bigint) WITH (primary_key = ARRAY['a'])",
                """
                CREATE TABLE %s.%s.%s (
                   a bigint NOT NULL,
                   b bigint,
                   c bigint
                )
                WITH (
                   primary_key = ARRAY['a']
                )\
                """);

        verifyCreateTableDefinition(
                "(a bigint NOT NULL, b bigint NOT NULL, c bigint) WITH (primary_key = ARRAY['a', 'b'])",
                """
                CREATE TABLE %s.%s.%s (
                   a bigint NOT NULL,
                   b bigint NOT NULL,
                   c bigint
                )
                WITH (
                   primary_key = ARRAY['a','b']
                )\
                """);

        verifyCreateTableDefinition(
                "(a bigint NOT NULL, b bigint NOT NULL, c bigint) WITH (primary_key = ARRAY['b', 'a'])",
                """
                CREATE TABLE %s.%s.%s (
                   a bigint NOT NULL,
                   b bigint NOT NULL,
                   c bigint
                )
                WITH (
                   primary_key = ARRAY['b','a']
                )\
                """);

        verifyCreateTableDefinition(
                "(a bigint NOT NULL, b bigint NOT NULL, c bigint NOT NULL, d bigint) WITH (primary_key = ARRAY['b', 'c', 'a'])",
                """
                CREATE TABLE %s.%s.%s (
                   a bigint NOT NULL,
                   b bigint NOT NULL,
                   c bigint NOT NULL,
                   d bigint
                )
                WITH (
                   primary_key = ARRAY['b','c','a']
                )\
                """);
    }

    private void verifyCreateTableDefinition(String tableDefinition, String showCreateTableFormat)
    {
        try (TestTable table = newTrinoTable("test_create_with_primary_key_", tableDefinition)) {
            assertThat(computeScalar("SHOW CREATE TABLE " + table.getName()))
                    .isEqualTo(format(showCreateTableFormat, getSession().getCatalog().orElseThrow(), getSession().getSchema().orElseThrow(), table.getName()));
        }
    }

    @Test
    public void testCreateTableWithInvalidPrimaryKey()
    {
        String tableName = "test_create_with_invalid_primary_key";
        // primary key must be not null
        assertQueryFails("CREATE TABLE " + tableName + " (a bigint, b bigint, c bigint) WITH (primary_key = ARRAY['a'])",
                "Primary key must be NOT NULL in MySQL");
        // primary key must exist in column list
        assertQueryFails("CREATE TABLE " + tableName + " (a bigint, b bigint, c bigint) WITH (primary_key = ARRAY['d'])",
                "Column 'd' specified in property 'primary_key' doesn't exist in table");
        assertQueryFails("CREATE TABLE " + tableName + " (a bigint, b bigint, c bigint) WITH (primary_key = ARRAY['A'])",
                "Column 'A' specified in property 'primary_key' doesn't exist in table");
    }

    @Test
    public void testCreateTableWithUnsupportedKey()
    {
        verifyTableDefinitionWithUnsupportedKey(
                "(a bit(10), b bigint, c bigint, PRIMARY KEY(a))",
                """
                CREATE TABLE %s.%s.%s (
                   b bigint,
                   c bigint
                )\
                """);

        verifyTableDefinitionWithUnsupportedKey(
                "(a bit(10), b bigint, c bigint, PRIMARY KEY(a, b))",
                """
                CREATE TABLE %s.%s.%s (
                   b bigint NOT NULL,
                   c bigint
                )
                WITH (
                   primary_key = ARRAY['b']
                )\
                """);

        verifyTableDefinitionWithUnsupportedKey(
                "(a bit(10), b bigint, c bigint, d bigint, PRIMARY KEY(a, b, c))",
                """
                CREATE TABLE %s.%s.%s (
                   b bigint NOT NULL,
                   c bigint NOT NULL,
                   d bigint
                )
                WITH (
                   primary_key = ARRAY['b','c']
                )\
                """);

        verifyTableDefinitionWithUnsupportedKey(
                "(a bit(10), b bigint, c bigint, d bigint, PRIMARY KEY(a, c, b))",
                """
                CREATE TABLE %s.%s.%s (
                   b bigint NOT NULL,
                   c bigint NOT NULL,
                   d bigint
                )
                WITH (
                   primary_key = ARRAY['c','b']
                )\
                """);

        verifyTableDefinitionWithUnsupportedKey(
                "(a bit(10), b bigint, c bit(10), d bigint, PRIMARY KEY(a, b, c))",
                """
                CREATE TABLE %s.%s.%s (
                   b bigint NOT NULL,
                   d bigint
                )
                WITH (
                   primary_key = ARRAY['b']
                )\
                """);
    }

    private void verifyTableDefinitionWithUnsupportedKey(String tableDefinition, String showCreateTableFormat)
    {
        try (TestTable table = new TestTable(onRemoteDatabase(), "test_create_with_unsupported_key_", tableDefinition)) {
            assertThat(computeScalar("SHOW CREATE TABLE " + table.getName()))
                    .isEqualTo(format(showCreateTableFormat, getSession().getCatalog().orElseThrow(), getSession().getSchema().orElseThrow(), table.getName()));
        }
    }

    @Test
    public void testViews()
    {
        onRemoteDatabase().execute("CREATE OR REPLACE VIEW tpch.test_view AS SELECT * FROM tpch.orders");
        assertQuery("SELECT orderkey FROM test_view", "SELECT orderkey FROM orders");
        onRemoteDatabase().execute("DROP VIEW IF EXISTS tpch.test_view");
    }

    @Test
    public void testNameEscaping()
    {
        Session session = testSessionBuilder()
                .setCatalog("mysql")
                .setSchema(getSession().getSchema())
                .build();

        assertThat(getQueryRunner().tableExists(session, "test_table")).isFalse();

        assertUpdate(session, "CREATE TABLE test_table AS SELECT 123 x", 1);
        assertThat(getQueryRunner().tableExists(session, "test_table")).isTrue();

        assertQuery(session, "SELECT * FROM test_table", "SELECT 123");

        assertUpdate(session, "DROP TABLE test_table");
        assertThat(getQueryRunner().tableExists(session, "test_table")).isFalse();
    }

    @Test
    public void testMySqlTinyint()
    {
        onRemoteDatabase().execute("CREATE TABLE tpch.mysql_test_tinyint1 (c_tinyint tinyint(1))");

        assertQuery("SHOW COLUMNS FROM mysql_test_tinyint1", "VALUES ('c_tinyint', 'tinyint', '', '')");

        onRemoteDatabase().execute("INSERT INTO tpch.mysql_test_tinyint1 VALUES (127), (-128)");
        MaterializedResult materializedRows = computeActual("SELECT * FROM tpch.mysql_test_tinyint1 WHERE c_tinyint = 127");
        assertThat(materializedRows.getOnlyValue())
                .isEqualTo((byte) 127);

        assertUpdate("DROP TABLE mysql_test_tinyint1");
    }

    @Override
    protected String errorMessageForCreateTableAsSelectNegativeDate(String date)
    {
        return format("Failed to insert data: Data truncation: Incorrect datetime value: '%s'", date);
    }

    @Override
    protected String errorMessageForInsertNegativeDate(String date)
    {
        return format("Failed to insert data: Data truncation: Incorrect datetime value: '%s'", date);
    }

    @Override
    protected String errorMessageForInsertIntoNotNullColumn(String columnName)
    {
        return format("Failed to insert data: Field '%s' doesn't have a default value", columnName);
    }

    @Test
    public void testColumnComment()
    {
        // TODO add support for setting comments on existing column and replace the test with io.trino.testing.BaseConnectorTest#testCommentColumn

        onRemoteDatabase().execute("CREATE TABLE tpch.test_column_comment (col1 bigint COMMENT 'test comment', col2 bigint COMMENT '', col3 bigint)");

        assertQuery(
                "SELECT column_name, comment FROM information_schema.columns WHERE table_schema = 'tpch' AND table_name = 'test_column_comment'",
                "VALUES ('col1', 'test comment'), ('col2', null), ('col3', null)");

        assertUpdate("DROP TABLE test_column_comment");
    }

    @Test
    @Override
    public void testAddNotNullColumn()
    {
        assertThatThrownBy(super::testAddNotNullColumn)
                .isInstanceOf(AssertionError.class)
                .hasMessage("Should fail to add not null column without a default value to a non-empty table");

        try (TestTable table = newTrinoTable("test_add_nn_col", "(a_varchar varchar)")) {
            String tableName = table.getName();

            assertUpdate("INSERT INTO " + tableName + " VALUES ('a')", 1);
            assertUpdate("ALTER TABLE " + tableName + " ADD COLUMN b_varchar varchar NOT NULL");
            assertThat(query("TABLE " + tableName))
                    .skippingTypesCheck()
                    // MySQL adds implicit default value of '' for b_varchar
                    .matches("VALUES ('a', '')");
        }
    }

    @Test
    public void testLikePredicatePushdownWithCollation()
    {
        try (TestTable table = new TestTable(
                onRemoteDatabase(),
                "tpch.test_like_predicate_pushdown",
                "(id integer, a_varchar varchar(1) CHARACTER SET utf8 COLLATE utf8_bin)",
                List.of(
                        "1, 'A'",
                        "2, 'a'",
                        "3, 'B'",
                        "4, 'ą'",
                        "5, 'Ą'"))) {
            assertThat(query("SELECT id FROM " + table.getName() + " WHERE a_varchar LIKE '%A%'"))
                    .isFullyPushedDown();
            assertThat(query("SELECT id FROM " + table.getName() + " WHERE a_varchar LIKE '%ą%'"))
                    .isFullyPushedDown();
        }
    }

    @Test
    public void testLikeWithEscapePredicatePushdownWithCollation()
    {
        try (TestTable table = new TestTable(
                onRemoteDatabase(),
                "tpch.test_like_with_escape_predicate_pushdown",
                "(id integer, a_varchar varchar(4) CHARACTER SET utf8 COLLATE utf8_bin)",
                List.of(
                        "1, 'A%b'",
                        "2, 'Asth'",
                        "3, 'ą%b'",
                        "4, 'ąsth'"))) {
            assertThat(query("SELECT id FROM " + table.getName() + " WHERE a_varchar LIKE '%A\\%%' ESCAPE '\\'"))
                    .isFullyPushedDown();
            assertThat(query("SELECT id FROM " + table.getName() + " WHERE a_varchar LIKE '%ą\\%%' ESCAPE '\\'"))
                    .isFullyPushedDown();
        }
    }

    @Test
    public void testLikeWithBackslashPredicatePushdownWithCollation()
    {
        String noBackslashEscapesCatalog = "mysql_no_backslash_escapes";
        getQueryRunner().createCatalog(noBackslashEscapesCatalog, "mysql", ImmutableMap.of(
                "connection-url", mySqlServer.getJdbcUrl() + "&sessionVariables=sql_mode=NO_BACKSLASH_ESCAPES",
                "connection-user", mySqlServer.getUsername(),
                "connection-password", mySqlServer.getPassword()));

        // no underscore in the table name, since metadata lookups escape it with a backslash, which NO_BACKSLASH_ESCAPES makes a literal character
        try (TestTable table = new TestTable(
                onRemoteDatabase(),
                "tpch.testlikebackslash",
                "(id integer, v varchar(5) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin)")) {
            // Inserted through Trino, where backslash in a string literal has no special meaning
            assertUpdate("INSERT INTO mysql." + table.getName() + " VALUES (1, 'a\\_b'), (2, 'a_b'), (3, 'a\\xb'), (4, 'xy_'), (5, 'x\\z')", 5);

            // the same table, read with the backslash escape character of MySQL LIKE on and off
            for (String catalog : List.of("mysql", noBackslashEscapesCatalog)) {
                String sqlMode = (String) computeScalar("SELECT * FROM TABLE(" + catalog + ".system.query(query => 'SELECT @@SESSION.sql_mode AS session_mode'))");
                assertThat(sqlMode.contains("NO_BACKSLASH_ESCAPES")).as("SQL mode for %s", catalog).isEqualTo(catalog.equals(noBackslashEscapesCatalog));
                String tableName = catalog + "." + table.getName();
                // Trino LIKE without ESCAPE has no escape character
                assertThat(query("SELECT id FROM " + tableName + " WHERE v LIKE '%a\\_b'"))
                        .matches("VALUES 1, 3")
                        .isFullyPushedDown();
                assertThat(query("SELECT id FROM " + tableName + " WHERE v LIKE '%\\_'"))
                        .matches("VALUES 5")
                        .isFullyPushedDown();
            }
        }
    }

    @Test
    public void testLikeWithDynamicPatternWithoutEscape()
    {
        try (TestTable table = new TestTable(
                onRemoteDatabase(),
                "tpch.test_like_with_dynamic_pattern",
                "(id integer PRIMARY KEY, n integer, v varchar(5) CHARACTER SET latin1 COLLATE latin1_bin, pattern longtext CHARACTER SET latin1 COLLATE latin1_bin)")) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (1, 0, 'a\\_b', '%a\\_b'), (2, 0, 'a_b', '%a\\_b'), (3, 0, 'a\\xb', '%a\\_b'), (4, 0, 'axb', 'a_b')", 4);

            // a non-constant pattern cannot be escaped during planning, so it is evaluated by Trino
            assertThat(query("SELECT id FROM " + table.getName() + " WHERE v LIKE pattern"))
                    .matches("VALUES 1, 3, 4")
                    .isNotFullyPushedDown(FilterNode.class);

            // the write falls back to a merge, which needs non-transactional merge and a primary key
            Session transactionalMerge = Session.builder(getSession())
                    .setCatalogSessionProperty(getSession().getCatalog().orElseThrow(), NON_TRANSACTIONAL_MERGE, "false")
                    .build();
            assertQueryFails(transactionalMerge, "UPDATE " + table.getName() + " SET n = 1 WHERE v LIKE pattern", "This connector does not support MERGE with transactional execution");
            assertQueryFails(transactionalMerge, "DELETE FROM " + table.getName() + " WHERE v LIKE pattern", "This connector does not support MERGE with transactional execution");

            assertUpdate("UPDATE " + table.getName() + " SET n = 1 WHERE v LIKE pattern", 3);
            assertQuery("SELECT id, n FROM " + table.getName(), "VALUES (1, 1), (2, 0), (3, 1), (4, 1)");
            assertUpdate("DELETE FROM " + table.getName() + " WHERE v LIKE pattern", 3);
            assertQuery("SELECT id FROM " + table.getName(), "VALUES 2");
        }
    }

    @Test
    @Override
    public void testVarcharEqualityPushdownIgnoresTrailingSpaces()
    {
        // Uses a case-sensitive legacy collation (latin1_general_cs): it is PAD SPACE and uses full predicate pushdown,
        // so it exercises the re-check path. The default utf8mb4_0900_ai_ci collation is NO PAD and would not.
        try (TestTable table = new TestTable(
                onRemoteDatabase(),
                "tpch.test_varchar_pad_space",
                "(v varchar(5) CHARACTER SET latin1 COLLATE latin1_general_cs)",
                List.of("'a'", "'a '"))) {
            assertThat(query("SELECT v FROM " + table.getName() + " WHERE v = 'a'"))
                    .skippingTypesCheck()
                    .matches("VALUES 'a'");
            assertThat(query("SELECT v FROM " + table.getName() + " WHERE v = 'a '"))
                    .skippingTypesCheck()
                    .matches("VALUES 'a '");
        }
    }

    @Test
    public void testPredicatePushdown()
    {
        // varchar like
        assertThat(query("SELECT regionkey, nationkey, name FROM nation WHERE name LIKE '%ROM%'"))
                .matches("VALUES (BIGINT '3', BIGINT '19', CAST('ROMANIA' AS varchar(255)))")
                .isNotFullyPushedDown(FilterNode.class);

        // varchar equality
        assertThat(query("SELECT regionkey, nationkey, name FROM nation WHERE name = 'ROMANIA'"))
                .matches("VALUES (BIGINT '3', BIGINT '19', CAST('ROMANIA' AS varchar(255)))")
                .isNotFullyPushedDown(FilterNode.class);

        // varchar range
        assertThat(query("SELECT regionkey, nationkey, name FROM nation WHERE name BETWEEN 'POLAND' AND 'RPA'"))
                .matches("VALUES (BIGINT '3', BIGINT '19', CAST('ROMANIA' AS varchar(255)))")
                .isNotFullyPushedDown(FilterNode.class);

        // varchar different case
        assertThat(query("SELECT regionkey, nationkey, name FROM nation WHERE name = 'romania'"))
                .returnsEmptyResult()
                .isNotFullyPushedDown(FilterNode.class);

        // bigint equality
        assertThat(query("SELECT regionkey, nationkey, name FROM nation WHERE nationkey = 19"))
                .matches("VALUES (BIGINT '3', BIGINT '19', CAST('ROMANIA' AS varchar(255)))")
                .isFullyPushedDown();

        // bigint range, with decimal to bigint simplification
        assertThat(query("SELECT regionkey, nationkey, name FROM nation WHERE nationkey BETWEEN 18.5 AND 19.5"))
                .matches("VALUES (BIGINT '3', BIGINT '19', CAST('ROMANIA' AS varchar(255)))")
                .isFullyPushedDown();

        // date equality
        assertThat(query("SELECT orderkey FROM orders WHERE orderdate = DATE '1992-09-29'"))
                .matches("VALUES BIGINT '1250', 34406, 38436, 57570")
                .isFullyPushedDown();

        onRemoteDatabase().execute("CREATE TABLE tpch.binary_test (x int, y varbinary(100))");
        onRemoteDatabase().execute("INSERT INTO tpch.binary_test VALUES (3, from_base64('AFCBhLrkidtNTZcA9Ru3hw=='))");

        // varbinary equality
        assertThat(query("SELECT x, y FROM tpch.binary_test WHERE y = from_base64('AFCBhLrkidtNTZcA9Ru3hw==')"))
                .matches("VALUES (3, from_base64('AFCBhLrkidtNTZcA9Ru3hw=='))")
                .isFullyPushedDown();

        onRemoteDatabase().execute("DROP TABLE tpch.binary_test");

        // predicate over aggregation key (likely to be optimized before being pushed down into the connector)
        assertThat(query("SELECT * FROM (SELECT regionkey, sum(nationkey) FROM nation GROUP BY regionkey) WHERE regionkey = 3"))
                .matches("VALUES (BIGINT '3', BIGINT '77')")
                .isFullyPushedDown();

        // predicate over aggregation result
        assertThat(query("SELECT regionkey, sum(nationkey) FROM nation GROUP BY regionkey HAVING sum(nationkey) = 77"))
                .matches("VALUES (BIGINT '3', BIGINT '77')")
                .isFullyPushedDown();
    }

    @Test
    public void testIsNotNullPredicatePushdown()
    {
        // IS NOT NULL is pushed down even for case insensitive columns
        try (TestTable table = newTrinoTable(
                "test_is_not_null_pushdown",
                "(id bigint, name varchar(50))",
                ImmutableList.of("1, 'ROMANIA'", "2, 'romania'", "3, NULL"))) {
            // sanity check: name is a case insensitive column, so equality is not fully pushed down
            assertThat(query("SELECT id FROM " + table.getName() + " WHERE name = 'ROMANIA'"))
                    .isNotFullyPushedDown(FilterNode.class);

            assertThat(query("SELECT id, name FROM " + table.getName() + " WHERE name IS NOT NULL"))
                    .isFullyPushedDown();
        }
    }

    @Test
    public void testPredicatePushdownWithCollationView()
    {
        testPredicatePushdownWithCollationView("latin1", "latin1_general_cs");
        testPredicatePushdownWithCollationView("utf8", "utf8_bin");
    }

    private void testPredicatePushdownWithCollationView(String charset, String collation)
    {
        onRemoteDatabase().execute(format("CREATE OR REPLACE VIEW tpch.test_view_pushdown AS SELECT regionkey, nationkey, CONVERT(name USING %s) COLLATE %s AS name FROM tpch.nation;", charset, collation));
        testNationCollationQueries("test_view_pushdown");
        onRemoteDatabase().execute("DROP VIEW tpch.test_view_pushdown");
    }

    @Test
    public void testPredicatePushdownWithCollation()
    {
        testPredicatePushdownWithCollation("latin1", "latin1_general_cs");
        testPredicatePushdownWithCollation("utf8", "utf8_bin");
    }

    private void testPredicatePushdownWithCollation(String charset, String collation)
    {
        try (TestTable testTable = new TestTable(
                onRemoteDatabase(),
                "tpch.nation_collate",
                format("AS SELECT regionkey, nationkey, CONVERT(name USING %s) COLLATE %s AS name FROM tpch.nation", charset, collation))) {
            testNationCollationQueries(testTable.getName());
        }
    }

    private void testNationCollationQueries(String objectName)
    {
        // varchar like
        assertThat(query(format("SELECT regionkey, nationkey, name FROM %s WHERE name LIKE '%%ROM%%'", objectName)))
                .isFullyPushedDown();

        // varchar inequality
        assertThat(query(format("SELECT regionkey, nationkey, name FROM %s WHERE name != 'ROMANIA' AND name != 'ALGERIA'", objectName)))
                .isNotFullyPushedDown(FilterNode.class);

        // varchar equality
        assertThat(query(format("SELECT regionkey, nationkey, name FROM %s WHERE name = 'ROMANIA'", objectName)))
                .isNotFullyPushedDown(FilterNode.class);

        // varchar range
        assertThat(query(format("SELECT regionkey, nationkey, name FROM %s WHERE name BETWEEN 'POLAND' AND 'RPA'", objectName)))
                .matches("VALUES (BIGINT '3', BIGINT '19', CAST('ROMANIA' AS varchar(255)))")
                // We are not supporting range predicate pushdown for varchars
                .isNotFullyPushedDown(FilterNode.class);

        // varchar NOT IN
        assertThat(query(format("SELECT regionkey, nationkey, name FROM %s WHERE name NOT IN ('POLAND', 'ROMANIA', 'VIETNAM')", objectName)))
                .isNotFullyPushedDown(FilterNode.class);

        // varchar NOT IN with small compaction threshold
        assertThat(query(
                Session.builder(getSession())
                        .setCatalogSessionProperty("mysql", "domain_compaction_threshold", "1")
                        .build(),
                format("SELECT regionkey, nationkey, name FROM %s WHERE name NOT IN ('POLAND', 'ROMANIA', 'VIETNAM')", objectName)))
                // no pushdown because it was converted to range predicate
                .isNotFullyPushedDown(
                        node(
                                FilterNode.class,
                                // verify that no constraint is applied by the connector
                                tableScan(
                                        tableHandle -> ((JdbcTableHandle) tableHandle).getConstraint().isAll(),
                                        TupleDomain.all(),
                                        ImmutableMap.of())));

        // varchar IN without domain compaction
        assertThat(query(format("SELECT regionkey, nationkey, name FROM %s WHERE name IN ('POLAND', 'ROMANIA', 'VIETNAM')", objectName)))
                .matches("VALUES " +
                        "(BIGINT '3', BIGINT '19', CAST('ROMANIA' AS varchar(255))), " +
                        "(BIGINT '2', BIGINT '21', CAST('VIETNAM' AS varchar(255)))")
                .isNotFullyPushedDown(FilterNode.class);

        // varchar IN with small compaction threshold
        assertThat(query(
                Session.builder(getSession())
                        .setCatalogSessionProperty("mysql", "domain_compaction_threshold", "1")
                        .build(),
                format("SELECT regionkey, nationkey, name FROM %s WHERE name IN ('POLAND', 'ROMANIA', 'VIETNAM')", objectName)))
                .matches("VALUES " +
                        "(BIGINT '3', BIGINT '19', CAST('ROMANIA' AS varchar(255))), " +
                        "(BIGINT '2', BIGINT '21', CAST('VIETNAM' AS varchar(255)))")
                // no pushdown because it was converted to range predicate
                .isNotFullyPushedDown(
                        node(
                                FilterNode.class,
                                // verify that no constraint is applied by the connector
                                tableScan(
                                        tableHandle -> ((JdbcTableHandle) tableHandle).getConstraint().isAll(),
                                        TupleDomain.all(),
                                        ImmutableMap.of())));
        // varchar different case
        assertThat(query(format("SELECT regionkey, nationkey, name FROM %s WHERE name = 'romania'", objectName)))
                .returnsEmptyResult()
                .isNotFullyPushedDown(FilterNode.class);

        Session joinPushdownEnabled = joinPushdownEnabled(getSession());
        // join on varchar columns
        assertThat(query(joinPushdownEnabled, format("SELECT n.name, n2.regionkey FROM %1$s n JOIN %1$s n2 ON n.name = n2.name", objectName)))
                .joinIsNotFullyPushedDown();
    }

    /**
     * This test helps to tune TupleDomain simplification threshold.
     */
    @Test
    public void testNativeLargeIn()
    {
        // Using IN list of size 140_000 as bigger list causes error:
        // "com.mysql.jdbc.PacketTooBigException: Packet for query is too large (XXX > 1048576).
        //  You can change this value on the server by setting the max_allowed_packet' variable."
        onRemoteDatabase().execute("SELECT count(*) FROM tpch.orders WHERE " + getLongInClause(0, 140_000));
    }

    /**
     * This test helps to tune TupleDomain simplification threshold.
     */
    @Test
    public void testNativeMultipleInClauses()
    {
        String longInClauses = range(0, 14)
                .mapToObj(value -> getLongInClause(value * 10_000, 10_000))
                .collect(joining(" OR "));
        onRemoteDatabase().execute("SELECT count(*) FROM tpch.orders WHERE " + longInClauses);
    }

    @Test
    @Override
    public void testNativeQueryInsertStatementTableDoesNotExist()
    {
        // override because MySQL succeeds in preparing query, and then fails because of no metadata available
        assertThat(getQueryRunner().tableExists(getSession(), "non_existent_table")).isFalse();
        assertThat(query("SELECT * FROM TABLE(system.query(query => 'INSERT INTO non_existent_table VALUES (1)'))"))
                .failure().hasMessageContaining("Query not supported: ResultSetMetaData not available for query: INSERT INTO non_existent_table VALUES (1)");
    }

    @Test
    @Override
    public void testNativeQueryIncorrectSyntax()
    {
        // override because MySQL succeeds in preparing query, and then fails because of no metadata available
        assertThat(query("SELECT * FROM TABLE(system.query(query => 'some wrong syntax'))"))
                .failure().hasMessageContaining("Query not supported: ResultSetMetaData not available for query: some wrong syntax");
    }

    @Test
    public void testNativeQueryWithClause()
    {
        // MySQL JDBC driver < 8.0.29 didn't return metadata when the query contained a WITH clause
        assertQuery(
                """
                SELECT * FROM TABLE(mysql.system.query(query => '
                WITH t AS (SELECT DISTINCT custkey FROM tpch.orders)
                SELECT custkey, name FROM tpch.customer
                WHERE custkey = 1
                '))
                """,
                "VALUES (1, 'Customer#000000001')");
    }

    private String getLongInClause(int start, int length)
    {
        String longValues = range(start, start + length)
                .mapToObj(Integer::toString)
                .collect(joining(", "));
        return "orderkey IN (" + longValues + ")";
    }

    @Override
    protected OptionalInt maxSchemaNameLength()
    {
        return OptionalInt.of(64);
    }

    @Override
    protected void verifySchemaNameLengthFailurePermissible(Throwable e)
    {
        assertThat(e).hasMessageMatching("Identifier name .* is too long");
    }

    @Override
    protected OptionalInt maxTableNameLength()
    {
        return OptionalInt.of(64);
    }

    @Override
    protected void verifyTableNameLengthFailurePermissible(Throwable e)
    {
        assertThat(e).hasMessageMatching("Identifier name .* is too long");
    }

    @Override
    protected OptionalInt maxColumnNameLength()
    {
        return OptionalInt.of(64);
    }

    @Override
    protected SqlExecutor onRemoteDatabase()
    {
        return mySqlServer::execute;
    }

    @Override
    protected Session joinPushdownEnabled(Session session)
    {
        return Session.builder(super.joinPushdownEnabled(session))
                // strategy is AUTOMATIC by default and would not work for certain test cases (even if statistics are collected)
                .setCatalogSessionProperty(session.getCatalog().orElseThrow(), "join_pushdown_strategy", "EAGER")
                .build();
    }

    @Test
    public void testTopNPushdownAfterJoinAndAggregation()
    {
        try (TestTable events = new TestTable(onRemoteDatabase(), "tpch.topn_events", "(id bigint, amount bigint)", ImmutableList.of("1, 10", "1, 50", "2, 100", "3, 30", "3, 20"));
                TestTable profiles = new TestTable(onRemoteDatabase(), "tpch.topn_profiles", "(id bigint)", ImmutableList.of("1", "2", "3"))) {
            assertThat(query(joinPushdownEnabled(getSession()),
                    """
                    SELECT e.id, sum(e.amount) AS total
                    FROM %s e JOIN %s p ON e.id = p.id
                    GROUP BY e.id
                    HAVING count(*) > 1
                    ORDER BY total DESC
                    LIMIT 1
                    """.formatted(events.getName(), profiles.getName())))
                    .hasPlan(anyTree(tableScan(
                            handle -> handle instanceof JdbcTableHandle table && table.getSortOrder().isPresent() && table.getLimit().equals(OptionalLong.of(1)),
                            TupleDomain.all(),
                            ImmutableMap.of())))
                    .matches("VALUES (BIGINT '1', BIGINT '60')");
        }
    }

    @Test
    public void verifyMySqlJdbcDriverNegativeDateHandling()
    {
        LocalDate negativeDate = LocalDate.of(-1, 1, 1);
        try (TestTable table = new TestTable(onRemoteDatabase(), "tpch.verify_negative_date", "(dt DATE)")) {
            // Direct insert to database fails due to validation on database side
            assertThatThrownBy(() -> onRemoteDatabase().execute("INSERT INTO " + table.getName() + " VALUES (DATE '" + negativeDate + "')"))
                    .isInstanceOf(RuntimeException.class)
                    .hasMessageMatching(".*\\QIncorrect DATE value: '" + negativeDate + "'\\E");

            assertThatThrownBy(() -> {
                // Insert via prepared statement fails too
                try (Connection connection = mySqlServer.createConnection();
                        PreparedStatement insert = connection.prepareStatement("INSERT INTO " + table.getName() + " VALUES (?)")) {
                    insert.setObject(1, negativeDate);
                    int affectedRows = insert.executeUpdate();
                    assertThat(affectedRows).isEqualTo(1);
                }
            })
                    .isInstanceOf(MysqlDataTruncation.class)
                    .hasMessageContaining("Incorrect date value: '-0001-01-01'");
        }
    }

    @Override
    protected void createTableForWrites(@Language("SQL") String createTable, String tableName, Optional<String> primaryKey, OptionalInt updateCount)
    {
        super.createTableForWrites(createTable, tableName, primaryKey, updateCount);
        primaryKey.ifPresent(key -> addPrimaryKey(createTable, tableName, key));
    }

    private void addPrimaryKey(String createTable, String tableName, String primaryKey)
    {
        Matcher matcher = Pattern.compile("CREATE TABLE .* \\(.*\\b" + primaryKey + "\\b\\s+([a-zA-Z0-9()]+).*", Pattern.CASE_INSENSITIVE).matcher(createTable);
        if (matcher.matches()) {
            String type = matcher.group(1).toLowerCase(Locale.ENGLISH);
            if (type.contains("varchar") || type.contains("char")) {
                // Mysql requires the primary keys must hava a fixed length, here use the 255 length that is just long enough for the test
                onRemoteDatabase().execute(format("ALTER TABLE %s ADD PRIMARY KEY (%s(255))", tableName, primaryKey));
                return;
            }
        }

        // ctas or the type is not varchar/char
        onRemoteDatabase().execute(format("ALTER TABLE %s ADD PRIMARY KEY (%s)", tableName, primaryKey));
    }

    @Override
    protected TestTable createTestTableForWrites(String namePrefix, String tableDefinition, String primaryKey)
    {
        TestTable testTable = super.createTestTableForWrites(namePrefix, tableDefinition, primaryKey);
        onRemoteDatabase().execute(format("ALTER TABLE %s ADD PRIMARY KEY (%s)", testTable.getName(), primaryKey));
        return testTable;
    }

    @Override
    protected TestTable createTestTableForWrites(String namePrefix, String tableDefinition, List<String> rowsToInsert, String primaryKey)
    {
        TestTable testTable = super.createTestTableForWrites(namePrefix, tableDefinition, rowsToInsert, primaryKey);
        onRemoteDatabase().execute(format("ALTER TABLE %s ADD PRIMARY KEY (%s)", testTable.getName(), primaryKey));
        return testTable;
    }

    @Override
    protected TestTable createCollatedVarcharTable(String namePrefix)
    {
        return new TestTable(onRemoteDatabase(), "tpch." + namePrefix, "(k integer, v varchar(10) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin, PRIMARY KEY (k))");
    }
}
