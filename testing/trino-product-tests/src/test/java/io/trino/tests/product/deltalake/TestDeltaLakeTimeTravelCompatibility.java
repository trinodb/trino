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

import java.util.List;

import static io.trino.testing.TestingNames.randomNameSuffix;
import static io.trino.testing.containers.environment.QueryResultAssert.assertThat;
import static io.trino.testing.containers.environment.Row.row;

@ProductTest
@RequiresEnvironment(DeltaLakeOssEnvironment.class)
@TestGroup.DeltaLakeOss
class TestDeltaLakeTimeTravelCompatibility
{
    @Test
    void testSelectForVersionAsOf(DeltaLakeOssEnvironment env)
    {
        String tableName = "test_dl_select_version_" + randomNameSuffix();

        env.executeSparkUpdate("" +
                "CREATE TABLE default." + tableName +
                " (id INT, part STRING)" +
                "USING delta " +
                "PARTITIONED BY (part)" +
                "LOCATION 's3://" + env.getBucketName() + "/databricks-compatibility-test-" + tableName + "'");
        try {
            env.executeSparkUpdate("INSERT INTO default." + tableName + " VALUES (1, 'spark')");
            env.executeSparkUpdate("ALTER TABLE default." + tableName + " ADD COLUMN new_column INT");
            env.executeSparkUpdate("INSERT INTO default." + tableName + " VALUES (2, 'spark2', 20)");

            List<Row> expectedV1 = List.of(row(1, "spark"));
            assertThat(env.executeSpark("SELECT * FROM default." + tableName + " VERSION AS OF 1"))
                    .containsOnly(expectedV1);
            assertThat(env.executeTrino("SELECT * FROM delta.default." + tableName + " FOR VERSION AS OF 1"))
                    .containsOnly(expectedV1);

            env.executeSparkUpdate("RESTORE TABLE default." + tableName + " TO VERSION AS OF 1");
            assertThat(env.executeSpark("SELECT * FROM default." + tableName))
                    .containsOnly(expectedV1);
            assertThat(env.executeTrino("SELECT * FROM delta.default." + tableName))
                    .containsOnly(expectedV1);
        }
        finally {
            env.executeSparkUpdate("DROP TABLE IF EXISTS default." + tableName);
        }
    }
}
