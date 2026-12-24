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

import static io.trino.plugin.snowflake.TestingSnowflakeServer.TEST_SCHEMA;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static org.assertj.core.api.Assertions.assertThat;

public class TestSnowflakeConnectorTest
        extends BaseSnowflakeConnectorTest
{
    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        return SnowflakeQueryRunner.builder()
                .setInitialTables(REQUIRED_TPCH_TABLES)
                .build();
    }

    @Override
    protected SqlExecutor onRemoteDatabase()
    {
        return TestingSnowflakeServer::execute;
    }

    @Test
    void testRowCountStatistics()
    {
        // the second table shares the prefix of the first one, and both names contain a LIKE wildcard
        String prefix = "test_row_count_" + randomNameSuffix();
        try (TestTable nation = new TestTable(getQueryRunner()::execute, prefix, "AS SELECT * FROM tpch.tiny.nation");
                TestTable region = new TestTable(getQueryRunner()::execute, nation.getName() + "_longer", "AS SELECT * FROM tpch.tiny.region")) {
            assertThat(computeActual("SHOW STATS FOR " + nation.getName()).getMaterializedRows())
                    .filteredOn(row -> row.getField(0) == null)
                    .extracting(row -> row.getField(4))
                    .containsExactly(25.0);
            assertThat(computeActual("SHOW STATS FOR " + region.getName()).getMaterializedRows())
                    .filteredOn(row -> row.getField(0) == null)
                    .extracting(row -> row.getField(4))
                    .containsExactly(5.0);
            // the row count of the table is not the row count of a relation built from it
            assertThat(query("SELECT count(*) FROM " + nation.getName() + " WHERE regionkey = 1")).matches("VALUES BIGINT '5'");
        }
    }

    @Test
    void testRowCountStatisticsOfView()
    {
        String viewName = "test_row_count_view_" + randomNameSuffix();
        onRemoteDatabase().execute("CREATE VIEW " + TEST_SCHEMA + "." + viewName + " AS SELECT * FROM " + TEST_SCHEMA + ".nation");
        try {
            assertThat(computeActual("SHOW STATS FOR " + viewName).getMaterializedRows())
                    .filteredOn(row -> row.getField(0) == null)
                    .extracting(row -> row.getField(4))
                    .containsOnlyNulls();
        }
        finally {
            onRemoteDatabase().execute("DROP VIEW " + TEST_SCHEMA + "." + viewName);
        }
    }
}
