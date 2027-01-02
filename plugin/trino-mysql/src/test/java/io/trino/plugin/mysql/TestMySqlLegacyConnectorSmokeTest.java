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

import io.trino.Session;
import io.trino.plugin.jdbc.BaseJdbcConnectorSmokeTest;
import io.trino.testing.QueryRunner;
import io.trino.testing.TestingConnectorBehavior;
import io.trino.testing.sql.TestTable;
import org.junit.jupiter.api.Test;

import static io.trino.plugin.jdbc.JdbcWriteSessionProperties.NON_TRANSACTIONAL_MERGE;
import static io.trino.plugin.mysql.TestingMySqlServer.LEGACY_IMAGE;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestMySqlLegacyConnectorSmokeTest
        extends BaseJdbcConnectorSmokeTest
{
    private TestingMySqlServer mySqlServer;

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        mySqlServer = closeAfterClass(new TestingMySqlServer(LEGACY_IMAGE, false));
        return MySqlQueryRunner.builder(mySqlServer)
                .setInitialTables(REQUIRED_TPCH_TABLES)
                .build();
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
    @SuppressWarnings("SwitchStatementWithTooFewBranches")
    protected boolean hasBehavior(TestingConnectorBehavior connectorBehavior)
    {
        return switch (connectorBehavior) {
            case SUPPORTS_RENAME_SCHEMA -> false;
            default -> super.hasBehavior(connectorBehavior);
        };
    }

    @Override
    protected String getCreateTableDefaultDefinition()
    {
        return "(a bigint NOT NULL, b double) WITH (primary_key = ARRAY['a'])";
    }

    @Test
    public void testCreateTableAsSelectWithUnicode()
    {
        String tableName = "test_ctas_unicode_" + randomNameSuffix();
        assertThatThrownBy(() -> assertUpdate("CREATE TABLE " + tableName + " AS SELECT U&'\\2603' AS c"))
                .hasStackTraceContaining("Failed to insert data: Incorrect string value: '\\xE2\\x98\\x83'");
        assertUpdate("DROP TABLE IF EXISTS " + tableName);
    }

    @Test
    public void testInsertUnicode()
    {
        // Create table with CHARACTER SET utf8mb4 option in MySQL side to allow inserting unicode values
        try (TestTable table = new TestTable(mySqlServer::execute, "tpch.test_insert_unicode_", "(test varchar(50) CHARACTER SET utf8mb4)")) {
            assertUpdate("INSERT INTO " + table.getName() + "(test) VALUES 'Hello', U&'hello\\6d4B\\8Bd5world\\7F16\\7801'", 2);
            assertThat(computeActual("SELECT test FROM " + table.getName()).getOnlyColumnAsSet())
                    .containsExactlyInAnyOrder("Hello", "hello测试world编码");
        }
    }

    @Test
    public void testRenameColumnUnsupported()
    {
        try (TestTable table = newTrinoTable("test_rename_column_", "(x integer)")) {
            assertThatThrownBy(() -> assertUpdate("ALTER TABLE " + table.getName() + " RENAME COLUMN x TO y"))
                    .hasMessageContaining("You have an error in your SQL syntax")
                    .hasStackTraceContaining("RENAME COLUMN x TO y");
        }
    }

    @Test
    public void testNativeQueryWithClauseUnsupported()
    {
        // MySQL 5.x does not support WITH clause
        assertThatThrownBy(() -> computeActual("SELECT * FROM TABLE(system.query(query => 'WITH t AS (SELECT 1 AS a) SELECT * FROM t'))"))
                .hasStackTraceContaining("Failed to get table handle for prepared query. You have an error in your SQL syntax; check the manual that corresponds to your MySQL server version");
    }
}
