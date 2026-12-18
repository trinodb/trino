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
package io.trino.plugin.snowflake;

import io.trino.sql.planner.plan.AggregationNode;
import io.trino.testing.MaterializedResult;
import io.trino.testing.QueryRunner;
import io.trino.testing.sql.SqlExecutor;
import io.trino.testing.sql.TestTable;
import org.junit.jupiter.api.Test;

import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.testing.MaterializedResult.resultBuilder;
import static java.lang.String.format;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.abort;

public class TestSnowflakeFakesnowConnectorTest
        extends BaseSnowflakeConnectorTest
{
    private TestingFakesnowServer fakesnowServer;

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        fakesnowServer = closeAfterClass(new TestingFakesnowServer());
        return SnowflakeQueryRunner.builder(fakesnowServer)
                .setInitialTables(REQUIRED_TPCH_TABLES)
                .build();
    }

    @Override
    protected SqlExecutor onRemoteDatabase()
    {
        return fakesnowServer::execute;
    }

    @Override
    protected MaterializedResult getDescribeOrdersResult()
    {
        // TODO: remove once fakesnow echoes JDBC_TREAT_DECIMAL_AS_INT=FALSE
        return resultBuilder(VARCHAR, VARCHAR, VARCHAR, VARCHAR)
                .row("orderkey", "bigint", "", "")
                .row("custkey", "bigint", "", "")
                .row("orderstatus", "varchar(1)", "", "")
                .row("totalprice", "double", "", "")
                .row("orderdate", "date", "", "")
                .row("orderpriority", "varchar(15)", "", "")
                .row("clerk", "varchar(15)", "", "")
                .row("shippriority", "bigint", "", "")
                .row("comment", "varchar(79)", "", "")
                .build();
    }

    @Test
    @Override
    public void testShowCreateTable()
    {
        // TODO: remove once fakesnow echoes JDBC_TREAT_DECIMAL_AS_INT=FALSE
        assertThat(computeActual("SHOW CREATE TABLE orders").getOnlyValue())
                .isEqualTo(
                        """
                        CREATE TABLE snowflake.tpch.orders (
                           orderkey bigint,
                           custkey bigint,
                           orderstatus varchar(1),
                           totalprice double,
                           orderdate date,
                           orderpriority varchar(15),
                           clerk varchar(15),
                           shippriority bigint,
                           comment varchar(79)
                        )\
                        """);
    }

    @Test
    @Override
    public void testAggregationWithUnsupportedResultType()
    {
        // TODO: remove once fakesnow echoes JDBC_TREAT_DECIMAL_AS_INT=FALSE (nationkey becomes decimal and adds ProjectNode)
        assertThat(query("SELECT array_agg(nationkey) FROM nation"))
                .skipResultsCorrectnessCheckForPushdown()
                .isNotFullyPushedDown(AggregationNode.class);
        assertThat(query("SELECT histogram(regionkey) FROM nation")).isNotFullyPushedDown(AggregationNode.class);
        assertThat(query("SELECT multimap_agg(regionkey, nationkey) FROM nation"))
                .skipResultsCorrectnessCheckForPushdown()
                .isNotFullyPushedDown(AggregationNode.class);
        assertThat(query("SELECT approx_set(nationkey) FROM nation")).isNotFullyPushedDown(AggregationNode.class);
    }

    @Override
    protected void verifyAddNotNullColumnToNonEmptyTableFailurePermissible(Throwable e)
    {
        assertThat(e).hasMessageMatching("Constraint Error: NOT NULL constraint failed: .*");
    }

    @Test
    @Override
    public void testInsertIntoNotNullColumn()
    {
        // TODO: remove once fakesnow reports actual is_nullable in SHOW COLUMNS
        abort("TODO: fakesnow SHOW COLUMNS hardcodes nullable=true");
    }

    @Test
    @Override
    public void testUpdateNotNullColumn()
    {
        // TODO: remove once fakesnow reports actual is_nullable in SHOW COLUMNS
        abort("TODO: fakesnow SHOW COLUMNS hardcodes nullable=true");
    }

    @Test
    @Override
    public void testDropNotNullConstraint()
    {
        // TODO: remove once fakesnow reports actual is_nullable in SHOW COLUMNS
        abort("TODO: fakesnow SHOW COLUMNS hardcodes nullable=true");
    }

    @Test
    @Override
    public void testAddNotNullColumnToEmptyTable()
    {
        // TODO: remove once fakesnow reports actual is_nullable in SHOW COLUMNS
        abort("TODO: fakesnow SHOW COLUMNS hardcodes nullable=true");
    }

    @Test
    @Override
    public void testNativeQueryCreateStatement()
    {
        assertThat(getQueryRunner().tableExists(getSession(), "numbers")).isFalse();
        assertThat(query("SELECT * FROM TABLE(system.query(query => 'CREATE TABLE tpch.numbers(n INTEGER)'))"))
                .failure().hasMessageContaining("Expected table name");
        assertThat(getQueryRunner().tableExists(getSession(), "numbers")).isFalse();
    }

    @Test
    @Override
    public void testNativeQueryInsertStatementTableExists()
    {
        try (TestTable testTable = simpleTable()) {
            assertThat(query(format("SELECT * FROM TABLE(system.query(query => 'INSERT INTO %s VALUES (3)'))", testTable.getName())))
                    .failure().hasMessageContaining("Expected table name");
            assertQuery("SELECT * FROM " + testTable.getName(), "VALUES 1, 2");
        }
    }

    @Test
    @Override
    public void testNativeQueryInsertStatementTableDoesNotExist()
    {
        assertThat(getQueryRunner().tableExists(getSession(), "non_existent_table")).isFalse();
        assertThat(query("SELECT * FROM TABLE(system.query(query => 'INSERT INTO non_existent_table VALUES (1)'))"))
                .failure().hasMessageContaining("Expected table name");
    }

    @Test
    @Override
    public void testCommentTable()
    {
        // TODO: remove once fakesnow returns table comments in SHOW TABLES
        abort("TODO: fakesnow does not return table comments in SHOW TABLES");
    }

    @Test
    @Override
    public void testCommentTableSpecialCharacter()
    {
        // TODO: remove once fakesnow returns table comments in SHOW TABLES
        abort("TODO: fakesnow does not return table comments in SHOW TABLES");
    }

    @Test
    @Override
    public void testCreateTableWithTableComment()
    {
        // TODO: remove once fakesnow returns table comments in SHOW TABLES
        abort("TODO: fakesnow does not return table comments in SHOW TABLES");
    }

    @Test
    @Override
    public void testCreateTableWithTableCommentSpecialCharacter()
    {
        // TODO: remove once fakesnow returns table comments in SHOW TABLES
        abort("TODO: fakesnow does not return table comments in SHOW TABLES");
    }

    @Test
    @Override
    public void testCreateTableAsSelectWithTableComment()
    {
        // TODO: remove once fakesnow returns table comments in SHOW TABLES
        abort("TODO: fakesnow does not return table comments in SHOW TABLES");
    }

    @Test
    @Override
    public void testCreateTableAsSelectWithTableCommentSpecialCharacter()
    {
        // TODO: remove once fakesnow returns table comments in SHOW TABLES
        abort("TODO: fakesnow does not return table comments in SHOW TABLES");
    }

    @Test
    @Override
    public void testDistinctAggregationPushdown()
    {
        // TODO: remove once fakesnow fixes SUM(DISTINCT ...) TRY_CAST rewrite
        abort("TODO: fakesnow rewrites SUM(DISTINCT x) to invalid SUM(TRY_CAST(DISTINCT x AS DOUBLE))");
    }

    @Test
    @Override
    public void testNumericAggregationPushdown()
    {
        // TODO: remove once fakesnow stops casting DECIMAL arguments in SUM to DOUBLE
        abort("TODO: fakesnow casts DECIMAL arguments in SUM to DOUBLE, losing precision");
    }

    @Test
    @Override
    public void testCaseSensitiveAggregationPushdown()
    {
        // TODO: remove once fakesnow echoes JDBC_TREAT_DECIMAL_AS_INT=FALSE
        abort("TODO: fakesnow does not echo JDBC_TREAT_DECIMAL_AS_INT=FALSE");
    }

    @Test
    @Override
    public void testTimestampWithTimeZoneCastToDatePredicate()
    {
        // TODO: remove once fakesnow echoes TIMESTAMP_OUTPUT_FORMAT session parameter
        abort("TODO: fakesnow does not echo TIMESTAMP_OUTPUT_FORMAT");
    }

    @Test
    @Override
    public void testTimestampWithTimeZoneCastToTimestampPredicate()
    {
        // TODO: remove once fakesnow echoes TIMESTAMP_OUTPUT_FORMAT session parameter
        abort("TODO: fakesnow does not echo TIMESTAMP_OUTPUT_FORMAT");
    }

    @Test
    @Override
    public void testRenameSchema()
    {
        abort("TODO: fakesnow does not support ALTER SCHEMA RENAME");
    }

    @Test
    @Override
    public void testRenameSchemaToLongName()
    {
        abort("TODO: fakesnow does not support ALTER SCHEMA RENAME");
    }

    @Test
    @Override
    public void testRenameTableAcrossSchema()
    {
        abort("TODO: fakesnow does not support renaming tables across schemas");
    }

    @Test
    @Override
    public void testCreateSchemaWithLongName()
    {
        abort("TODO: fakesnow does not enforce Snowflake 255-character identifier limits");
    }

    @Test
    @Override
    public void testCreateTableWithLongTableName()
    {
        abort("TODO: fakesnow does not enforce Snowflake 255-character identifier limits");
    }

    @Test
    @Override
    public void testRenameTableToLongTableName()
    {
        abort("TODO: fakesnow does not enforce Snowflake 255-character identifier limits");
    }

    @Test
    @Override
    public void testCollatedVarcharPushdownCorrectness()
    {
        abort("TODO: fakesnow does not support Snowflake COLLATE syntax");
    }

    @Test
    @Override
    public void testDeleteWithCollatedVarcharPushdownCorrectness()
    {
        abort("TODO: fakesnow does not support Snowflake COLLATE syntax");
    }

    @Test
    @Override
    public void testInsertInPresenceOfNotSupportedColumn()
    {
        abort("TODO: fakesnow does not support GEOGRAPHY column type");
    }

    @Test
    @Override
    public void testNativeQuerySelectUnsupportedType()
    {
        abort("TODO: fakesnow does not support GEOGRAPHY column type");
    }
}
