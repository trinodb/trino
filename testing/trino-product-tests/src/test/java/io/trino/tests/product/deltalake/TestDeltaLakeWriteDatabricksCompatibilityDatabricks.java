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
package io.trino.tests.product.deltalake;

import io.trino.testing.containers.environment.ProductTest;
import io.trino.testing.containers.environment.RequiresEnvironment;
import io.trino.testing.containers.environment.Row;
import io.trino.testing.services.junit.Flaky;
import io.trino.tests.product.TestGroup;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;

import static io.trino.testing.TestingNames.randomNameSuffix;
import static io.trino.testing.containers.environment.QueryResultAssert.assertThat;
import static io.trino.testing.containers.environment.Row.row;
import static io.trino.tests.product.deltalake.DeltaLakeDatabricksUtilsJunit.DATABRICKS_COMMUNICATION_FAILURE_ISSUE;
import static io.trino.tests.product.deltalake.DeltaLakeDatabricksUtilsJunit.DATABRICKS_COMMUNICATION_FAILURE_MATCH;
import static io.trino.tests.product.deltalake.DeltaLakeDatabricksUtilsJunit.GLUE_METASTORE_RESOURCE;
import static io.trino.tests.product.deltalake.DeltaLakeDatabricksUtilsJunit.dropDeltaTableWithRetry;
import static io.trino.tests.product.utils.ParquetPageIndexTestUtils.assertPageIndexReads;
import static java.lang.String.format;
import static org.junit.jupiter.api.parallel.ResourceAccessMode.READ;

@ProductTest
@RequiresEnvironment(DeltaLakeDatabricksEnvironment.class)
@TestGroup.ConfiguredFeatures
@TestGroup.DeltaLakeDatabricks
@TestGroup.ProfileSpecificTests
@ResourceLock(value = GLUE_METASTORE_RESOURCE, mode = READ)
class TestDeltaLakeWriteDatabricksCompatibilityDatabricks
{
    @Test
    @Flaky(issue = DATABRICKS_COMMUNICATION_FAILURE_ISSUE, match = DATABRICKS_COMMUNICATION_FAILURE_MATCH)
    void testUpdateAndDeleteCompatibility(DeltaLakeDatabricksEnvironment env)
    {
        String tableName = "test_update_delete_compatibility_" + randomNameSuffix();

        env.executeDatabricksSql(format(
                "CREATE TABLE default.%1$s (a int, b int, c int) USING DELTA PARTITIONED BY (c) LOCATION '%2$s%1$s'",
                tableName,
                getBaseLocation(env)));

        try {
            env.executeDatabricksSql("INSERT INTO default." + tableName + " VALUES (1, 2, 3), (2, 3, 4), (3, 4, 5), (4, 5, 6), (5, 6, 7)");
            env.executeTrinoSql("UPDATE delta.default." + tableName + " SET b = b * 2 WHERE a % 2 = 1");

            List<Row> expectedAfterUpdate = List.of(
                    row(1, 4, 3),
                    row(2, 3, 4),
                    row(3, 8, 5),
                    row(4, 5, 6),
                    row(5, 12, 7));

            assertThat(env.executeDatabricksSql("SELECT * FROM default." + tableName)).containsOnly(expectedAfterUpdate);
            assertThat(env.executeTrinoSql("SELECT * FROM delta.default." + tableName)).containsOnly(expectedAfterUpdate);

            env.executeTrinoSql("DELETE FROM delta.default." + tableName + " WHERE a % 2 = 0");

            List<Row> expectedAfterDelete = List.of(
                    row(1, 4, 3),
                    row(3, 8, 5),
                    row(5, 12, 7));

            assertThat(env.executeDatabricksSql("SELECT * FROM default." + tableName)).containsOnly(expectedAfterDelete);
            assertThat(env.executeTrinoSql("SELECT * FROM delta.default." + tableName)).containsOnly(expectedAfterDelete);
        }
        finally {
            dropDeltaTableWithRetry(env, "default." + tableName);
        }
    }

    @Test
    @Flaky(issue = DATABRICKS_COMMUNICATION_FAILURE_ISSUE, match = DATABRICKS_COMMUNICATION_FAILURE_MATCH)
    void testReadTrinoParquetPageIndexes(DeltaLakeDatabricksEnvironment env)
            throws SQLException
    {
        String tableName = "test_page_indexes_" + randomNameSuffix();
        try (Connection connection = env.createDatabricksConnection();
                Statement reader = connection.createStatement()) {
            assertPageIndexReads(env, reader, "delta", tableName, "location = '" + getBaseLocation(env) + tableName + "'");
        }
    }

    private static String getBaseLocation(DeltaLakeDatabricksEnvironment env)
    {
        return "s3://" + env.getBucketName() + "/databricks-compatibility-test-";
    }
}
