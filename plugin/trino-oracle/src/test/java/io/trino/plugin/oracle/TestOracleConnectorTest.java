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

import com.google.common.collect.ImmutableMap;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.QueryRunner;
import io.trino.testing.sql.SqlExecutor;
import io.trino.testing.sql.TestTable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.util.List;

import static io.trino.testing.TestingNames.randomNameSuffix;
import static java.lang.String.format;
import static java.util.stream.Collectors.joining;
import static java.util.stream.IntStream.range;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

@TestInstance(PER_CLASS)
public class TestOracleConnectorTest
        extends BaseOracleConnectorTest
{
    private TestingOracleServer oracleServer;

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        oracleServer = closeAfterClass(TestingOracleServer.createShared());
        DistributedQueryRunner queryRunner = OracleQueryRunner.builder(oracleServer)
                .addConnectorProperties(ImmutableMap.<String, String>builder()
                        .put("oracle.remarks-reporting.enabled", "true")
                        .buildOrThrow())
                .setInitialTables(REQUIRED_TPCH_TABLES)
                .build();
        queryRunner.createCatalog(
                "oracle_unpooled",
                "oracle",
                ImmutableMap.<String, String>builder()
                        .put("connection-url", oracleServer.getJdbcUrl())
                        .put("connection-user", oracleServer.getUser())
                        .put("connection-password", oracleServer.getPassword())
                        .put("oracle.connection-pool.enabled", "false")
                        .buildOrThrow());
        return queryRunner;
    }

    @Override
    protected String getUser()
    {
        return oracleServer.getUser();
    }

    @Test
    public void testUnpooledConnection()
    {
        assertThat(query("SELECT count(*) FROM oracle_unpooled." + oracleServer.getSchema() + ".nation"))
                .matches("VALUES BIGINT '25'");
    }

    @Test
    public void testCommentColumnWithoutRemarksReporting()
    {
        String tableName = "oracle_unpooled." + oracleServer.getSchema() + ".test_comment_column_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + "(a integer)");
        try {
            assertUpdate("COMMENT ON COLUMN " + tableName + ".a IS 'new comment'");
            // without remarksReporting (default) Oracle does not return comments set
            assertThat((String) computeActual("SHOW CREATE TABLE " + tableName).getOnlyValue())
                    .doesNotContain("COMMENT 'new comment'");
        }
        finally {
            assertUpdate("DROP TABLE " + tableName);
        }
    }

    @Test
    public void testFloatingPointRangePushdownWithNaN()
    {
        for (String type : List.of("real", "double")) {
            try (TestTable table = newTrinoTable(
                    "test_nan_range_pushdown",
                    "(id varchar(1), x " + type + ")",
                    List.of("'1', -infinity()", "'2', -1", "'3', 0", "'4', 1", "'5', infinity()", "'6', nan()", "'7', NULL"))) {
                assertThat(query("SELECT id FROM " + table.getName() + " WHERE x < 0"))
                        .matches("VALUES '1', '2'")
                        .isFullyPushedDown();
                assertThat(query("SELECT id FROM " + table.getName() + " WHERE x > 0"))
                        .matches("VALUES '4', '5'")
                        .isFullyPushedDown();
                assertThat(query("SELECT id FROM " + table.getName() + " WHERE x < 0 OR x > 0 OR x IS NULL"))
                        .matches("VALUES '1', '2', '4', '5', '7'")
                        .isFullyPushedDown();
            }
        }
    }

    /**
     * This test helps to tune TupleDomain simplification threshold.
     */
    @Test
    public void testNativeMultipleInClauses()
    {
        String longInClauses = range(0, 10)
                .mapToObj(value -> getLongInClause(value * 1_000, 1_000))
                .collect(joining(" OR "));
        onRemoteDatabase().execute(format("SELECT count(*) FROM %s.orders WHERE %s", oracleServer.getSchema(), longInClauses));
    }

    private String getLongInClause(int start, int length)
    {
        String longValues = range(start, start + length)
                .mapToObj(Integer::toString)
                .collect(joining(", "));
        return "orderkey IN (" + longValues + ")";
    }

    @Override
    protected SqlExecutor onRemoteDatabase()
    {
        return new SqlExecutor()
        {
            @Override
            public boolean supportsMultiRowInsert()
            {
                return false;
            }

            @Override
            public void execute(String sql)
            {
                oracleServer.execute(sql);
            }
        };
    }
}
