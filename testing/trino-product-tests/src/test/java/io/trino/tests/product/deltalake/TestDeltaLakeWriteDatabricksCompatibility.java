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
import io.trino.tests.product.TestGroup;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;

import static io.trino.testing.TestingNames.randomNameSuffix;
import static io.trino.testing.containers.environment.QueryResultAssert.assertThat;
import static io.trino.testing.containers.environment.Row.row;
import static io.trino.tests.product.utils.ParquetPageIndexTestUtils.assertPageIndexReads;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Covers only the tests marked with the Delta Lake OSS group.
 * Tests marked only with DELTA_LAKE_DATABRICKS are not included.
 */
@ProductTest
@RequiresEnvironment(DeltaLakeOssEnvironment.class)
@TestGroup.DeltaLakeOss
class TestDeltaLakeWriteDatabricksCompatibility
{
    @Test
    void testVacuumProtocolCheck(DeltaLakeOssEnvironment env)
    {
        String tableName = "test_vacuum_protocol_check_" + randomNameSuffix();
        String directoryName = "databricks-compatibility-test-" + tableName;

        env.executeSparkUpdate("CREATE TABLE default." + tableName +
                "(a INT, b INT)" +
                "USING DELTA " +
                "LOCATION 's3://" + env.getBucketName() + "/" + directoryName + "'" +
                "TBLPROPERTIES('delta.feature.vacuumProtocolCheck'='supported')");
        try {
            env.executeSparkUpdate("INSERT INTO " + tableName + " VALUES (1, 10)");
            env.executeSparkUpdate("UPDATE " + tableName + " SET a = 2");

            env.executeTrinoInSession(session -> {
                session.executeUpdate("SET SESSION delta.vacuum_min_retention = '0s'");
                session.executeUpdate("CALL delta.system.vacuum('default', '" + tableName + "', '0s')");
            });

            assertThat(env.executeSpark("SELECT * FROM default." + tableName))
                    .containsOnly(row(2, 10));
            assertThat(env.executeTrino("SELECT * FROM delta.default." + tableName))
                    .containsOnly(row(2, 10));
        }
        finally {
            env.executeSparkUpdate("DROP TABLE default." + tableName);
        }
    }

    @Test
    void testReadTrinoParquetPageIndexes(DeltaLakeOssEnvironment env)
            throws SQLException
    {
        String tableName = "test_page_indexes_" + randomNameSuffix();
        try (Connection connection = env.createSparkConnection();
                Statement reader = connection.createStatement()) {
            assertPageIndexReads(env, reader, "delta", tableName, "location = 's3://" + env.getBucketName() + "/" + tableName + "'");
        }
    }

    @Test
    void testCheckConstraintCompatibility(DeltaLakeOssEnvironment env)
    {
        String tableName = "test_check_constraint_compat_" + randomNameSuffix();
        try {
            env.executeSparkUpdate("CREATE TABLE default." + tableName +
                    " (a INT, b INT)" +
                    " USING DELTA" +
                    " LOCATION 's3://" + env.getBucketName() + "/databricks-compatibility-test-" + tableName + "'");
            env.executeSparkUpdate("ALTER TABLE default." + tableName + " ADD CONSTRAINT a_positive CHECK (a > 0)");
            env.executeSparkUpdate("INSERT INTO default." + tableName + " VALUES (1, 10)");
            env.executeTrinoUpdate("INSERT INTO delta.default." + tableName + " VALUES (2, 20)");
            assertThat(env.executeTrino("SELECT * FROM delta.default." + tableName))
                    .containsOnly(row(1, 10), row(2, 20));

            assertThatThrownBy(() -> env.executeSparkUpdate("INSERT INTO default." + tableName + " VALUES (0, 30)"))
                    .hasStackTraceContaining("CHECK constraint")
                    .hasStackTraceContaining("violated by row with values");
            assertThatThrownBy(() -> env.executeTrinoUpdate("INSERT INTO delta.default." + tableName + " VALUES (0, 30)"))
                    .hasMessageContaining("Check constraint violation");
            assertThatThrownBy(() -> env.executeTrinoUpdate("UPDATE delta.default." + tableName + " SET a = -1 WHERE a = 1"))
                    .hasMessageContaining("Check constraint violation");
            assertThatThrownBy(() -> env.executeTrinoUpdate(
                    "MERGE INTO delta.default." + tableName + " t USING (VALUES (1, -5)) s(a, b) " +
                            "ON (t.a = s.a) WHEN MATCHED THEN UPDATE SET a = s.b"))
                    .hasMessageContaining("Check constraint violation");

            env.executeTrinoUpdate("UPDATE delta.default." + tableName + " SET a = 3 WHERE a = 1");
            env.executeTrinoUpdate(
                    "MERGE INTO delta.default." + tableName + " t USING (VALUES (2, 25)) s(a, b) " +
                            "ON (t.a = s.a) WHEN MATCHED THEN UPDATE SET b = s.b");
            List<Row> expected = List.of(row(3, 10), row(2, 25));
            assertThat(env.executeSpark("SELECT * FROM default." + tableName)).containsOnly(expected);
            assertThat(env.executeTrino("SELECT * FROM delta.default." + tableName)).containsOnly(expected);

            // Unsupported CHECK constraint blocks writes but preserves reads
            env.executeSparkUpdate("ALTER TABLE default." + tableName + " ADD CONSTRAINT unsupported_expr CHECK (a = abs(a))");
            assertThatThrownBy(() -> env.executeTrinoUpdate("INSERT INTO delta.default." + tableName + " VALUES (4, 40)"))
                    .hasMessageContaining("Failed to convert Delta check constraints to Trino expression");
            assertThat(env.executeTrino("SELECT * FROM delta.default." + tableName)).containsOnly(expected);
        }
        finally {
            env.executeSparkUpdate("DROP TABLE IF EXISTS default." + tableName);
        }
    }

    @Test
    void testNotNullConstraintCompatibility(DeltaLakeOssEnvironment env)
    {
        String trinoCreatedTable = "test_not_null_trino_" + randomNameSuffix();
        String sparkCreatedTable = "test_not_null_spark_" + randomNameSuffix();

        try {
            env.executeTrinoUpdate(
                    "CREATE TABLE delta.default." + trinoCreatedTable +
                            " (a INT NOT NULL, b INT)" +
                            " WITH (location = 's3://" + env.getBucketName() + "/databricks-compatibility-test-" + trinoCreatedTable + "')");
            env.executeSparkUpdate(
                    "CREATE TABLE default." + sparkCreatedTable +
                            " (a INT NOT NULL, b INT)" +
                            " USING DELTA" +
                            " LOCATION 's3://" + env.getBucketName() + "/databricks-compatibility-test-" + sparkCreatedTable + "'");
            // Trino-defined NOT NULL is enforced by Spark and relaxed via Trino DROP NOT NULL
            env.executeTrinoUpdate("INSERT INTO delta.default." + trinoCreatedTable + " VALUES (1, 10)");
            assertThatThrownBy(() -> env.executeSparkUpdate("INSERT INTO default." + trinoCreatedTable + " VALUES (NULL, 20)"))
                    .hasStackTraceContaining("NOT NULL constraint violated for column: a");
            env.executeTrinoUpdate("ALTER TABLE delta.default." + trinoCreatedTable + " ALTER COLUMN a DROP NOT NULL");
            env.executeSparkUpdate("INSERT INTO default." + trinoCreatedTable + " VALUES (NULL, 20)");
            assertThat(env.executeTrino("SELECT * FROM delta.default." + trinoCreatedTable))
                    .containsOnly(row(1, 10), row(null, 20));

            // Spark-defined NOT NULL is enforced by Trino and relaxed via Spark DROP NOT NULL
            env.executeSparkUpdate("INSERT INTO default." + sparkCreatedTable + " VALUES (1, 10)");
            assertThatThrownBy(() -> env.executeTrinoUpdate("INSERT INTO delta.default." + sparkCreatedTable + " VALUES (NULL, 20)"))
                    .hasMessageContaining("NULL value not allowed for NOT NULL column: a");
            env.executeSparkUpdate("ALTER TABLE default." + sparkCreatedTable + " ALTER COLUMN a DROP NOT NULL");
            env.executeTrinoUpdate("INSERT INTO delta.default." + sparkCreatedTable + " VALUES (NULL, 20)");
            assertThat(env.executeSpark("SELECT * FROM default." + sparkCreatedTable))
                    .containsOnly(row(1, 10), row(null, 20));
        }
        finally {
            env.executeSparkUpdate("DROP TABLE IF EXISTS default." + trinoCreatedTable);
            env.executeSparkUpdate("DROP TABLE IF EXISTS default." + sparkCreatedTable);
        }
    }
}
