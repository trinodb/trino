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

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.Date;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static io.trino.testing.containers.environment.QueryResultAssert.assertThat;
import static io.trino.testing.containers.environment.Row.row;
import static java.lang.String.format;
import static org.assertj.core.api.Assertions.assertThat;

@ProductTest
@RequiresEnvironment(DeltaLakeOssEnvironment.class)
@TestGroup.DeltaLakeOss
class TestDeltaLakeCheckpointsCompatibility
{
    @Test
    void testSparkCanReadTrinoCheckpoint(DeltaLakeOssEnvironment env)
    {
        String tableName = "test_dl_checkpoints_compat_" + randomNameSuffix();
        String tableDirectory = "delta-compatibility-test-" + tableName;

        env.executeSparkUpdate(format(
                "CREATE TABLE default.%s" +
                        "      (a_NuMbEr INT, a_StRiNg STRING, a_tinyint TINYINT, a_smallint SMALLINT, a_bigint BIGINT, a_real FLOAT, a_double DOUBLE, a_decimal DECIMAL(10, 2), a_date DATE, a_boolean BOOLEAN)" +
                        "      USING delta" +
                        "      PARTITIONED BY (a_NuMbEr, a_tinyint, a_smallint, a_bigint, a_real, a_double, a_decimal, a_date, a_boolean)" +
                        "      LOCATION 's3://%s/%s'" +
                        "      TBLPROPERTIES ('delta.checkpointInterval' = '4')",
                tableName,
                env.getBucketName(),
                tableDirectory));
        try {
            env.executeSparkUpdate("INSERT INTO default." + tableName + " VALUES " +
                    "(1, 'ala', CAST(1 AS TINYINT), CAST(10 AS SMALLINT), CAST(100 AS BIGINT), CAST(1.5 AS FLOAT), CAST(2.5 AS DOUBLE), CAST('12.34' AS DECIMAL(10, 2)), DATE '2023-01-02', true), " +
                    "(2, 'kota', CAST(2 AS TINYINT), CAST(20 AS SMALLINT), CAST(200 AS BIGINT), CAST(3.5 AS FLOAT), CAST(4.5 AS DOUBLE), CAST('56.78' AS DECIMAL(10, 2)), DATE '2023-03-04', false)");
            env.executeTrinoUpdate("INSERT INTO delta.default." + tableName + " VALUES " +
                    "(3, 'psa', TINYINT '3', SMALLINT '30', BIGINT '300', REAL '5.5', DOUBLE '6.5', DECIMAL '90.12', DATE '2024-05-06', true), " +
                    "(4, 'bobra', TINYINT '4', SMALLINT '40', BIGINT '400', REAL '7.5', DOUBLE '8.5', DECIMAL '34.56', DATE '2024-07-08', false)");
            env.executeSparkUpdate("DELETE FROM default." + tableName + " WHERE a_string = 'kota'");
            env.executeTrinoUpdate("DELETE FROM delta.default." + tableName + " WHERE a_string = 'bobra'");

            List<Row> expectedRows = ImmutableList.of(
                    row(1, "ala", (byte) 1, (short) 10, 100L, 1.5f, 2.5d, new BigDecimal("12.34"), Date.valueOf("2023-01-02"), true),
                    row(3, "psa", (byte) 3, (short) 30, 300L, 5.5f, 6.5d, new BigDecimal("90.12"), Date.valueOf("2024-05-06"), true));

            assertThat(listCheckpointFiles(env, tableDirectory)).hasSize(1);
            // Delete earlier JSON commits (including commit 0 protocol/metadata) so both engines must read the checkpoint
            deleteJsonCommitsBefore(env, tableDirectory, 4);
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
    @ValueSource(strings = {"json", "parquet"})
    void testV2CheckpointMultipleSidecars(String topLevelFileFormat, DeltaLakeOssEnvironment env)
            throws SQLException
    {
        String tableName = "test_dl_v2_checkpoint_multiple_sidecars_" + topLevelFileFormat + "_" + randomNameSuffix();
        String tableDirectory = "delta-compatibility-test-" + tableName;

        try {
            // Spark session properties are connection-scoped; apply SET and write statements on the same connection.
            try (Connection connection = env.createSparkConnection();
                    Statement statement = connection.createStatement()) {
                statement.execute("SET spark.databricks.delta.checkpointV2.topLevelFileFormat = " + topLevelFileFormat);
                statement.execute("SET spark.databricks.delta.checkpoint.partSize = 1");
                statement.execute("CREATE TABLE default." + tableName +
                        " (id INT, part STRING)" +
                        " USING delta" +
                        " PARTITIONED BY (part)" +
                        " LOCATION 's3://" + env.getBucketName() + "/" + tableDirectory + "'" +
                        " TBLPROPERTIES ('delta.checkpointPolicy' = 'v2', 'delta.checkpointInterval' = '1')");
                statement.execute("INSERT INTO default." + tableName + " VALUES (1, 'part1'), (2, 'part2')");
            }

            assertThat(env.listObjects(tableDirectory + "/_delta_log/_sidecars")).hasSizeGreaterThan(1);
            assertThat(env.listObjects(tableDirectory + "/_delta_log"))
                    .anyMatch(path -> path.contains(".checkpoint.") && path.endsWith("." + topLevelFileFormat));

            // Delete commit 0 JSON (protocol/metadata) so both engines must read the v2 checkpoint and sidecars
            deleteJsonCommitsBefore(env, tableDirectory, 1);

            List<Row> expectedRows = ImmutableList.of(row(1, "part1"), row(2, "part2"));
            assertThat(env.executeSpark("SELECT * FROM default." + tableName))
                    .containsOnly(expectedRows);
            assertThat(env.executeTrino("SELECT * FROM delta.default." + tableName))
                    .containsOnly(expectedRows);
        }
        finally {
            env.executeSparkUpdate("DROP TABLE IF EXISTS default." + tableName);
        }
    }

    private void deleteJsonCommitsBefore(DeltaLakeOssEnvironment env, String tableDirectory, int checkpointVersion)
    {
        for (int version = 0; version < checkpointVersion; version++) {
            String key = format("%s/_delta_log/%020d.json", tableDirectory, version);
            env.deleteObject(key);
        }
    }

    private List<String> listCheckpointFiles(DeltaLakeOssEnvironment env, String tableDirectory)
    {
        return env.listObjects(tableDirectory + "/_delta_log").stream()
                .filter(path -> path.contains("checkpoint.parquet"))
                .collect(toImmutableList());
    }
}
