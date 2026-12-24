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
package io.trino.plugin.databricks;

import com.google.common.collect.ImmutableMap;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.MaterializedRow;
import io.trino.testing.QueryRunner;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

import java.util.List;

import static java.lang.String.format;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Read-only test on a real SQL warehouse. It runs when DATABRICKS_JDBC_URL and DATABRICKS_TOKEN are set,
 * creates nothing, and discovers the table it reads. DATABRICKS_TEST_TABLE (schema.table) selects a table.
 */
@EnabledIfEnvironmentVariable(named = "DATABRICKS_JDBC_URL", matches = "jdbc:databricks://.+")
@EnabledIfEnvironmentVariable(named = "DATABRICKS_TOKEN", matches = ".+")
final class TestDatabricksConnectorTest
        extends AbstractTestQueryFramework
{
    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        ImmutableMap.Builder<String, String> properties = ImmutableMap.<String, String>builder()
                .put("connection-url", requireNonNull(System.getenv("DATABRICKS_JDBC_URL")))
                .put("connection-user", "token")
                .put("connection-password", requireNonNull(System.getenv("DATABRICKS_TOKEN")));
        if (System.getenv("DATABRICKS_CATALOG") != null) {
            properties.put("databricks.catalog", System.getenv("DATABRICKS_CATALOG"));
        }
        return DatabricksQueryRunner.createQueryRunner(new DatabricksPlugin(), "information_schema", properties.buildOrThrow());
    }

    @Test
    void testMetadata()
    {
        assertThat(computeActual("SHOW SCHEMAS FROM databricks").getRowCount()).isGreaterThan(1);
        assertThat(computeActual("DESCRIBE " + table()).getRowCount()).isPositive();
    }

    @Test
    void testSelectAndPushdown()
    {
        String table = table();
        assertThat(computeActual(format("SELECT * FROM %s LIMIT 5", table)).getRowCount()).isLessThanOrEqualTo(5);
        assertThat(query(format("SELECT * FROM %s LIMIT 5", table))).skipResultsCorrectnessCheckForPushdown().isFullyPushedDown();
        // the pushed down count must equal the count Trino computes from the rows
        assertThat(query("SELECT count(*) FROM " + table)).isFullyPushedDown();
    }

    @Test
    void testTypesAreMapped()
    {
        // every column type the warehouse reports for this catalog is either mapped or hidden, never an error
        assertThat(computeActual("SELECT DISTINCT data_type FROM information_schema.columns").getRowCount()).isPositive();
    }

    @Test
    void testCrossCatalogJoin()
    {
        assertThat(computeActual(format("SELECT count(*) FROM tpch.tiny.region CROSS JOIN (SELECT * FROM %s LIMIT 2)", table())).getOnlyValue())
                .isIn(0L, 5L, 10L);
    }

    @Test
    void testWritesAreDenied()
    {
        assertQueryFails("CREATE SCHEMA databricks.trino_must_not_create_this", "Access Denied: Cannot create schema .*");
    }

    private String table()
    {
        String configured = System.getenv("DATABRICKS_TEST_TABLE");
        if (configured != null) {
            return "databricks." + configured;
        }
        List<MaterializedRow> tables = computeActual(
                "SELECT table_schema, table_name FROM information_schema.tables WHERE table_schema <> 'information_schema' AND table_type = 'BASE TABLE' LIMIT 1")
                .getMaterializedRows();
        assertThat(tables).as("tables readable with the token").isNotEmpty();
        return format("databricks.\"%s\".\"%s\"", tables.getFirst().getField(0), tables.getFirst().getField(1));
    }
}
