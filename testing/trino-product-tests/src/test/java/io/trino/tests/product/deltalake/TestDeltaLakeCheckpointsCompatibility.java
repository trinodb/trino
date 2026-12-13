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
                        "      (a_NuMbEr INT, a_StRiNg STRING)" +
                        "      USING delta" +
                        "      PARTITIONED BY (a_NuMbEr)" +
                        "      LOCATION 's3://%s/%s'" +
                        "      TBLPROPERTIES ('delta.checkpointInterval' = '4')",
                tableName,
                env.getBucketName(),
                tableDirectory));
        try {
            env.executeSparkUpdate("INSERT INTO default." + tableName + " VALUES (1, 'ala'), (2, 'kota')");
            env.executeTrinoUpdate("INSERT INTO delta.default." + tableName + " VALUES (3, 'psa'), (4, 'bobra')");
            env.executeSparkUpdate("DELETE FROM default." + tableName + " WHERE a_string = 'kota'");
            env.executeTrinoUpdate("DELETE FROM delta.default." + tableName + " WHERE a_string = 'bobra'");

            List<Row> expectedRows = ImmutableList.of(
                    row(1, "ala"),
                    row(3, "psa"));

            assertThat(listCheckpointFiles(env, tableDirectory)).hasSize(1);
            assertThat(env.executeSpark("SELECT * FROM default." + tableName))
                    .containsOnly(expectedRows);
            assertThat(env.executeTrino("SELECT * FROM delta.default." + tableName))
                    .containsOnly(expectedRows);
        }
        finally {
            env.executeSparkUpdate("DROP TABLE IF EXISTS default." + tableName);
        }
    }

    @Test
    void testV2CheckpointMultipleSidecars(DeltaLakeOssEnvironment env)
    {
        String tableName = "test_dl_v2_checkpoint_multiple_sidecars_" + randomNameSuffix();
        String tableDirectory = "delta-compatibility-test-" + tableName;

        env.executeSparkUpdate("SET spark.databricks.delta.checkpointV2.topLevelFileFormat = json");
        env.executeSparkUpdate("SET spark.databricks.delta.checkpoint.partSize = 1");

        env.executeSparkUpdate("CREATE TABLE default." + tableName +
                "(id INT, part STRING)" +
                "USING delta " +
                "PARTITIONED BY (part)" +
                "LOCATION 's3://" + env.getBucketName() + "/" + tableDirectory + "'" +
                "TBLPROPERTIES ('delta.checkpointPolicy' = 'v2', 'delta.checkpointInterval' = '1')");
        try {
            env.executeSparkUpdate("INSERT INTO default." + tableName + " VALUES (1, 'part1'), (2, 'part2')");

            List<Row> expectedRows = ImmutableList.of(row(1, "part1"), row(2, "part2"));
            assertThat(env.executeSpark("SELECT * FROM default." + tableName))
                    .containsOnly(expectedRows);
            assertThat(env.executeTrino("SELECT * FROM delta.default." + tableName))
                    .containsOnly(expectedRows);

            assertThat(env.listObjects(tableDirectory + "/_delta_log/_sidecars")).isNotEmpty();
        }
        finally {
            env.executeSparkUpdate("DROP TABLE IF EXISTS default." + tableName);
        }
    }

    private List<String> listCheckpointFiles(DeltaLakeOssEnvironment env, String tableDirectory)
    {
        return env.listObjects(tableDirectory + "/_delta_log").stream()
                .filter(path -> path.contains("checkpoint.parquet"))
                .collect(toImmutableList());
    }
}
