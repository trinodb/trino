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

import java.util.List;

import static com.google.common.collect.MoreCollectors.onlyElement;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static io.trino.testing.containers.environment.QueryResultAssert.assertThat;
import static io.trino.testing.containers.environment.Row.row;
import static io.trino.tests.product.deltalake.DeltaLakeDatabricksUtilsJunit.DATABRICKS_COMMUNICATION_FAILURE_ISSUE;
import static io.trino.tests.product.deltalake.DeltaLakeDatabricksUtilsJunit.DATABRICKS_COMMUNICATION_FAILURE_MATCH;
import static io.trino.tests.product.deltalake.DeltaLakeDatabricksUtilsJunit.GLUE_METASTORE_RESOURCE;
import static io.trino.tests.product.deltalake.DeltaLakeDatabricksUtilsJunit.dropDeltaTableWithRetry;
import static java.lang.String.format;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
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
                CREATE TABLE default.%s (
                    a INT,
                    UPPERCASE_IDENTITY BIGINT GENERATED ALWAYS AS IDENTITY,
                    second_identity BIGINT GENERATED ALWAYS AS IDENTITY)
                USING DELTA LOCATION 's3://%s/%s'
                TBLPROPERTIES (
                  'delta.minWriterVersion' = '6',
                  'delta.minReaderVersion' = '1',
                  'delta.enableDeletionVectors' = false,
                  'delta.columnMapping.mode' = 'name',
                  'delta.checkpointInterval' = 1
                )
                """,
                tableName,
                env.getBucketName(),
                tableDirectory));
        try {
            env.executeTrinoSql("COMMENT ON COLUMN delta.default." + tableName + ".uppercase_identity IS 'test column comment'");
            env.executeTrinoSql("COMMENT ON TABLE delta.default." + tableName + " IS 'test table comment'");
            env.executeTrinoSql("ALTER TABLE delta.default." + tableName + " ADD COLUMN c INT");

            List<List<Object>> describeRows = env.executeDatabricksSql("DESCRIBE EXTENDED default." + tableName).rows();
            assertThat(describeRows.stream()
                    .filter(row -> "UPPERCASE_IDENTITY".equals(row.get(0)))
                    .map(row -> row.get(2))
                    .collect(onlyElement()))
                    .isEqualTo("test column comment");
            assertThat(describeRows.stream()
                    .filter(row -> "Comment".equals(row.get(0)))
                    .map(row -> row.get(1))
                    .collect(onlyElement()))
                    .isEqualTo("test table comment");

            assertThat((String) env.executeDatabricksSql("SHOW CREATE TABLE default." + tableName).getOnlyValue())
                    .contains("UPPERCASE_IDENTITY BIGINT GENERATED ALWAYS AS IDENTITY")
                    .contains("second_identity BIGINT GENERATED ALWAYS AS IDENTITY")
                    .contains("c INT");

            env.executeDatabricksSql("INSERT INTO default." + tableName + " (a, c) VALUES (10, 100)");
            assertThat(env.executeTrinoSql("SELECT * FROM delta.default." + tableName))
                    .containsOnly(row(10, 1, 1, 100));

            assertThatThrownBy(() -> env.executeTrinoSql("INSERT INTO delta.default." + tableName + " (a, c) VALUES (0, 2)"))
                    .hasMessageContaining("Writing to tables with identity columns is not supported");
            assertThatThrownBy(() -> env.executeTrinoSql("UPDATE delta.default." + tableName + " SET a = 1"))
                    .hasMessageContaining("Writing to tables with identity columns is not supported");
            assertThatThrownBy(() -> env.executeTrinoSql("DELETE FROM delta.default." + tableName))
                    .hasMessageContaining("Writing to tables with identity columns is not supported");
            assertThatThrownBy(() -> env.executeTrinoSql("MERGE INTO delta.default." + tableName + " t USING delta.default." + tableName + " s " +
                    "ON (t.a = s.a) WHEN MATCHED THEN UPDATE SET a = 1"))
                    .hasMessageContaining("Writing to tables with identity columns is not supported");

            env.executeTrinoSql("ALTER TABLE delta.default." + tableName + " RENAME COLUMN uppercase_identity TO renamed_identity");
            assertThat((String) env.executeDatabricksSql("SHOW CREATE TABLE default." + tableName).getOnlyValue())
                    .contains("renamed_identity BIGINT GENERATED ALWAYS AS IDENTITY");
            assertThatThrownBy(() -> env.executeTrinoSql("INSERT INTO delta.default." + tableName + " (a, c) VALUES (0, 2)"))
                    .hasMessageContaining("Writing to tables with identity columns is not supported");

            env.executeDatabricksSql("INSERT INTO default." + tableName + " (a, c) VALUES (20, 200)");
            assertThat(env.executeTrinoSql("SELECT * FROM delta.default." + tableName))
                    .containsOnly(row(10, 1, 1, 100), row(20, 2, 2, 200));

            env.executeTrinoSql("ALTER TABLE delta.default." + tableName + " DROP COLUMN renamed_identity");
            assertThatThrownBy(() -> env.executeTrinoSql("INSERT INTO delta.default." + tableName + " (a, c) VALUES (0, 2)"))
                    .hasMessageContaining("Writing to tables with identity columns is not supported");

            env.executeTrinoSql("ALTER TABLE delta.default." + tableName + " DROP COLUMN second_identity");
            env.executeDatabricksSql("INSERT INTO default." + tableName + " VALUES (30, 300)");
            env.executeTrinoSql("INSERT INTO delta.default." + tableName + " VALUES (40, 400)");

            assertThat(env.executeTrinoSql("SELECT * FROM delta.default." + tableName))
                    .containsOnly(row(10, 100), row(20, 200), row(30, 300), row(40, 400));
            assertThat(env.executeDatabricksSql("SELECT * FROM default." + tableName))
                    .containsOnly(row(10, 100), row(20, 200), row(30, 300), row(40, 400));
        }
        finally {
            dropDeltaTableWithRetry(env, "default." + tableName);
        }
    }
}
