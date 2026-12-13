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
import static org.assertj.core.api.Assertions.assertThat;

@ProductTest
@RequiresEnvironment(DeltaLakeOssEnvironment.class)
@TestGroup.DeltaLakeOss
class TestDeltaLakeCloneTableCompatibility
{
    @Test
    void testReadShallowCloneTableWithSourceDeletionVector(DeltaLakeOssEnvironment env)
    {
        String bucketName = env.getBucketName();
        String baseTable = "test_dv_base_table_" + randomNameSuffix();
        String clonedTable = "test_dv_clone_table_" + randomNameSuffix();
        String directoryName = "clone-deletion-vector-compatibility-test-";
        try {
            env.executeSparkUpdate("CREATE TABLE default." + baseTable +
                    " (a_int INT, b_string STRING) USING delta PARTITIONED BY (b_string) " +
                    "LOCATION 's3://" + bucketName + "/" + directoryName + baseTable + "' " +
                    "TBLPROPERTIES ('delta.enableDeletionVectors'='true')");

            env.executeSparkUpdate("INSERT INTO " + baseTable + " VALUES (1, 'aaa'), (2, 'aaa'), (3, 'bbb'), (4, 'bbb')");
            env.executeSparkUpdate("OPTIMIZE " + baseTable);
            env.executeSparkUpdate("DELETE FROM default." + baseTable + " WHERE a_int IN (2, 3)");

            env.executeSparkUpdate("CREATE TABLE default." + clonedTable +
                    " SHALLOW CLONE default." + baseTable +
                    " LOCATION 's3://" + bucketName + "/" + directoryName + clonedTable + "'");

            List<Row> expectedRows = List.of(row(1, "aaa"), row(4, "bbb"));
            assertThat(env.executeSpark("SELECT * FROM default." + clonedTable)).containsOnly(expectedRows);
            assertThat(env.executeTrino("SELECT * FROM delta.default." + clonedTable)).containsOnly(expectedRows);

            assertThat(getDeletionVectorType(env, clonedTable)).isEqualTo("p");
        }
        finally {
            env.executeSparkUpdate("DROP TABLE IF EXISTS default." + baseTable);
            env.executeSparkUpdate("DROP TABLE IF EXISTS default." + clonedTable);
        }
    }

    private String getDeletionVectorType(DeltaLakeOssEnvironment env, String tableName)
    {
        return (String) env.executeTrino(
                        """
                        SELECT json_extract_scalar(elem, '$.add.deletionVector.storageType') AS storage_type
                        FROM (
                            SELECT CAST(transaction AS JSON) AS json_arr
                            FROM delta.default."%s$transactions"
                            ORDER BY version
                        ) t, UNNEST(CAST(t.json_arr AS ARRAY(JSON))) AS u(elem)
                        WHERE json_extract_scalar(elem, '$.add.deletionVector.storageType') IS NOT NULL
                        LIMIT 1
                        """.formatted(tableName))
                .getOnlyValue();
    }
}
