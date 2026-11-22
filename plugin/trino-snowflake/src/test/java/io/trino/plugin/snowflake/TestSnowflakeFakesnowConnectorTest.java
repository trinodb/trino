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

import io.trino.testing.QueryRunner;
import io.trino.testing.sql.SqlExecutor;
import io.trino.testing.sql.TestTable;
import org.junit.jupiter.api.Test;

import static java.lang.String.format;
import static java.util.Locale.ENGLISH;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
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
    protected void verifyAddNotNullColumnToNonEmptyTableFailurePermissible(Throwable e)
    {
        assertThat(e).hasMessageMatching("Constraint Error: NOT NULL constraint failed: .*");
    }

    @Override
    protected String errorMessageForInsertIntoNotNullColumn(String columnName)
    {
        return "Constraint Error: NOT NULL constraint failed: .*\\." + columnName.toUpperCase(ENGLISH);
    }

    @Test
    @Override
    public void testNumericAggregationPushdown()
    {
        abort("TODO: fakesnow AVG() uses DuckDB DOUBLE precision instead of Snowflake exact DECIMAL");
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
        assertThatThrownBy(super::testCollatedVarcharPushdownCorrectness)
                .hasMessageContaining("Parser Error: syntax error at or near \"'en-ci'\"");
    }

    @Test
    @Override
    public void testDeleteWithCollatedVarcharPushdownCorrectness()
    {
        assertThatThrownBy(super::testDeleteWithCollatedVarcharPushdownCorrectness)
                .hasMessageContaining("Parser Error: syntax error at or near \"'en-ci'\"");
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
