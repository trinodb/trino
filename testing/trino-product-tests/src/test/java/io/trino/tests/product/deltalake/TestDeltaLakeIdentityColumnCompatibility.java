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
import static io.trino.tests.product.deltalake.DeltaLakeDatabricksUtilsJunit.getColumnCommentOnDatabricks;
import static io.trino.tests.product.deltalake.DeltaLakeDatabricksUtilsJunit.getColumnNamesOnDatabricks;
import static io.trino.tests.product.deltalake.DeltaLakeDatabricksUtilsJunit.getTableCommentOnDatabricks;
import static java.lang.String.format;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.parallel.ResourceAccessMode.READ;

@ProductTest
@RequiresEnvironment(DeltaLakeDatabricksEnvironment.class)
@TestGroup.ConfiguredFeatures
@TestGroup.DeltaLakeDatabricks
@TestGroup.ProfileSpecificTests
@ResourceLock(value = GLUE_METASTORE_RESOURCE, mode = READ)
class TestDeltaLakeIdentityColumnCompatibility
{
    @Test
    @Flaky(issue = DATABRICKS_COMMUNICATION_FAILURE_ISSUE, match = DATABRICKS_COMMUNICATION_FAILURE_MATCH)
    void testIdentityColumn(DeltaLakeDatabricksEnvironment env)
    {
        String tableName = "test_identity_column_" + randomNameSuffix();
        String tableDirectory = "databricks-compatibility-test-" + tableName;

        // Force Delta Writer v6 and disable Deletion Vectors so Databricks 14.3+ does not
        // write Table Features (writerFeatures: [identityColumns]), allowing Trino to alter the table.
        env.executeDatabricksSql(format(
                """
                CREATE TABLE default.%s (a INT, b BIGINT GENERATED ALWAYS AS IDENTITY)
                USING DELTA LOCATION 's3://%s/%s'
                TBLPROPERTIES (
                  'delta.minWriterVersion' = '6',
                  'delta.minReaderVersion' = '1',
                  'delta.enableDeletionVectors' = false
                )
                """,
                tableName,
                env.getBucketName(),
                tableDirectory));
        try {
            env.executeTrinoSql("COMMENT ON COLUMN delta.default." + tableName + ".b IS 'test column comment'");
            assertThat(getColumnCommentOnDatabricks(env, "default", tableName, "b")).isEqualTo("test column comment");

            env.executeTrinoSql("COMMENT ON TABLE delta.default." + tableName + " IS 'test table comment'");
            assertThat(getTableCommentOnDatabricks(env, "default", tableName)).isEqualTo("test table comment");

            env.executeTrinoSql("ALTER TABLE delta.default." + tableName + " ADD COLUMN c INT");
            assertThat(getColumnNamesOnDatabricks(env, "default", tableName)).containsExactly("a", "b", "c");

            assertThat((String) env.executeDatabricksSql("SHOW CREATE TABLE default." + tableName).getOnlyValue())
                    .contains("b BIGINT GENERATED ALWAYS AS IDENTITY");
            env.executeDatabricksSql("INSERT INTO default." + tableName + " (a, c) VALUES (0, 2)");

            assertThat(env.executeTrinoSql("SELECT * FROM delta.default." + tableName)).containsOnly(row(0, 1, 2));
            assertThat(env.executeDatabricksSql("SELECT * FROM default." + tableName)).containsOnly(row(0, 1, 2));
        }
        finally {
            dropDeltaTableWithRetry(env, "default." + tableName);
        }
    }
}
