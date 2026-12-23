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
import io.trino.testing.services.junit.Flaky;
import io.trino.tests.product.TestGroup;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;

import static io.trino.testing.TestingNames.randomNameSuffix;
import static io.trino.testing.containers.environment.QueryResultAssert.assertThat;
import static io.trino.testing.containers.environment.Row.row;
import static io.trino.tests.product.deltalake.DeltaLakeDatabricksUtilsJunit.DATABRICKS_COMMUNICATION_FAILURE_ISSUE;
import static io.trino.tests.product.deltalake.DeltaLakeDatabricksUtilsJunit.DATABRICKS_COMMUNICATION_FAILURE_MATCH;
import static io.trino.tests.product.deltalake.DeltaLakeDatabricksUtilsJunit.GLUE_METASTORE_RESOURCE;
import static io.trino.tests.product.deltalake.DeltaLakeDatabricksUtilsJunit.dropDeltaTableWithRetry;
import static org.junit.jupiter.api.parallel.ResourceAccessMode.READ;

@ProductTest
@RequiresEnvironment(DeltaLakeDatabricksEnvironment.class)
@TestGroup.ConfiguredFeatures
@TestGroup.DeltaLakeDatabricks
@TestGroup.ProfileSpecificTests
@ResourceLock(value = GLUE_METASTORE_RESOURCE, mode = READ)
class TestDeltaLakeDeleteCompatibilityDatabricks
{
    @Test
    @Flaky(issue = DATABRICKS_COMMUNICATION_FAILURE_ISSUE, match = DATABRICKS_COMMUNICATION_FAILURE_MATCH)
    void testDeletionVectorsCompatibility(DeltaLakeDatabricksEnvironment env)
    {
        String tableName = "test_deletion_vectors_" + randomNameSuffix();
        env.executeDatabricksSql(
                "CREATE TABLE default." + tableName +
                        " (a INT)" +
                        " USING delta" +
                        " LOCATION 's3://" + env.getBucketName() + "/databricks-compatibility-test-" + tableName + "'" +
                        " TBLPROPERTIES ('delta.enableDeletionVectors' = true)");
        try {
            env.executeDatabricksSql("INSERT INTO default." + tableName + " SELECT explode(sequence(1, 1000))");
            assertThat(env.executeTrinoSql("SELECT count(*), min(a), max(a), sum(a) FROM delta.default." + tableName))
                    .containsOnly(row(1000L, 1, 1000, 500500L));

            env.executeDatabricksSql("DELETE FROM default." + tableName + " WHERE a % 10 = 0");
            assertThat(env.executeTrinoSql("SELECT count(*), min(a), max(a), sum(a) FROM delta.default." + tableName))
                    .containsOnly(row(900L, 1, 999, 450000L));

            env.executeTrinoSql("DELETE FROM delta.default." + tableName + " WHERE a % 10 = 1");
            assertThat(env.executeDatabricksSql("SELECT count(*), min(a), max(a), sum(a) FROM default." + tableName))
                    .containsOnly(row(800L, 2, 999, 400400L));

            env.executeDatabricksSql("TRUNCATE TABLE default." + tableName);
            assertThat(env.executeTrinoSql("SELECT * FROM delta.default." + tableName)).hasNoRows();
        }
        finally {
            dropDeltaTableWithRetry(env, "default." + tableName);
        }
    }
}
