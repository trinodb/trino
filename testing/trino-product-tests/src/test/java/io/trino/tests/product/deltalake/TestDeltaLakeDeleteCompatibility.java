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

import com.google.common.collect.ImmutableList;
import io.trino.testing.containers.environment.ProductTest;
import io.trino.testing.containers.environment.RequiresEnvironment;
import io.trino.testing.containers.environment.Row;
import io.trino.tests.product.TestGroup;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;

import static io.trino.testing.TestingNames.randomNameSuffix;
import static io.trino.testing.containers.environment.QueryResultAssert.assertThat;
import static io.trino.testing.containers.environment.Row.row;

@ProductTest
@RequiresEnvironment(DeltaLakeOssEnvironment.class)
@TestGroup.DeltaLakeOss
class TestDeltaLakeDeleteCompatibility
{
    @Test
    void testDeleteCompatibility(DeltaLakeOssEnvironment env)
    {
        String tableName = "test_delete_compatibility_" + randomNameSuffix();

        env.executeSparkUpdate("CREATE TABLE default." + tableName + " (a int, b int)" +
                " USING DELTA LOCATION 's3://" + env.getBucketName() + "/databricks-compatibility-test-" + tableName + "'");

        try {
            env.executeSparkUpdate("INSERT INTO default." + tableName + " VALUES (1, 2), (2, 3), (3, 4), (4, 5), (5, 6)");
            env.executeTrinoUpdate("DELETE FROM delta.default." + tableName + " WHERE a % 2 = 0");

            List<Row> expectedRows = ImmutableList.of(
                    row(1, 2),
                    row(3, 4),
                    row(5, 6));

            assertThat(env.executeSpark("SELECT * FROM default." + tableName))
                    .containsOnly(expectedRows);
            assertThat(env.executeTrino("SELECT * FROM delta.default." + tableName))
                    .containsOnly(expectedRows);
        }
        finally {
            env.executeSparkUpdate("DROP TABLE IF EXISTS default." + tableName);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"name", "id"})
    void testDeletionVectors(String columnMappingMode, DeltaLakeOssEnvironment env)
    {
        String tableName = "test_deletion_vectors_" + columnMappingMode + "_" + randomNameSuffix();
        env.executeSparkUpdate("" +
                "CREATE TABLE default." + tableName +
                "         (a INT, b INT)" +
                "         USING delta " +
                "         LOCATION 's3://" + env.getBucketName() + "/databricks-compatibility-test-" + tableName + "' " +
                "         TBLPROPERTIES ('delta.enableDeletionVectors' = true, 'delta.columnMapping.mode' = '" + columnMappingMode + "')");
        try {
            env.executeSparkUpdate("INSERT INTO default." + tableName + " VALUES (1, 11), (2, 22)");
            env.executeSparkUpdate("DELETE FROM default." + tableName + " WHERE a = 2");

            assertThat(env.executeSpark("SELECT * FROM default." + tableName))
                    .containsOnly(row(1, 11));
            assertThat(env.executeTrino("SELECT * FROM delta.default." + tableName))
                    .containsOnly(row(1, 11));

            env.executeTrinoUpdate("INSERT INTO delta.default." + tableName + " VALUES (2, 22), (3, 33)");
            env.executeTrinoUpdate("DELETE FROM delta.default." + tableName + " WHERE a = 1");
            env.executeTrinoUpdate("UPDATE delta.default." + tableName + " SET a = 30 WHERE b = 33");
            env.executeTrinoUpdate("MERGE INTO delta.default." + tableName + " t USING delta.default." + tableName + " s " +
                    "ON (t.a = s.a) WHEN MATCHED THEN UPDATE SET b = -1");

            assertThat(env.executeSpark("SELECT * FROM default." + tableName))
                    .containsOnly(row(2, -1), row(30, -1));
            assertThat(env.executeTrino("SELECT * FROM delta.default." + tableName))
                    .containsOnly(row(2, -1), row(30, -1));
        }
        finally {
            env.executeSparkUpdate("DROP TABLE IF EXISTS default." + tableName);
        }
    }

    @Test
    void testTrinoCreatedPartitionedDeletionVectorsReadAndModifiedBySpark(DeltaLakeOssEnvironment env)
    {
        String tableName = "test_trino_partitioned_dv_" + randomNameSuffix();
        try {
            env.executeTrinoUpdate(
                    "CREATE TABLE delta.default." + tableName + " (a INT, part VARCHAR) " +
                            "WITH (location = 's3://" + env.getBucketName() + "/databricks-compatibility-test-" + tableName + "', " +
                            "partitioned_by = ARRAY['part'], deletion_vectors_enabled = true)");
            env.executeTrinoUpdate("INSERT INTO delta.default." + tableName + " VALUES (1, 'p1'), (2, 'p1'), (3, 'p2'), (4, 'p2')");
            assertThat(env.executeSpark("SHOW TBLPROPERTIES default." + tableName + " ('delta.enableDeletionVectors')"))
                    .containsOnly(row("delta.enableDeletionVectors", "true"));
            env.executeTrinoUpdate("DELETE FROM delta.default." + tableName + " WHERE a = 2");
            env.executeTrinoUpdate("UPDATE delta.default." + tableName + " SET a = 30 WHERE a = 3");

            assertThat(env.executeSpark("SELECT * FROM default." + tableName))
                    .containsOnly(row(1, "p1"), row(30, "p2"), row(4, "p2"));

            env.executeSparkUpdate("DELETE FROM default." + tableName + " WHERE a = 4");
            env.executeSparkUpdate("INSERT INTO default." + tableName + " VALUES (5, 'p1')");

            assertThat(env.executeTrino("SELECT * FROM delta.default." + tableName))
                    .containsOnly(row(1, "p1"), row(5, "p1"), row(30, "p2"));
        }
        finally {
            env.executeSparkUpdate("DROP TABLE IF EXISTS default." + tableName);
        }
    }
}
