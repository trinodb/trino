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
class TestDeltaLakeChangeDataFeedCompatibility
{
    @ParameterizedTest
    @ValueSource(strings = {"none", "id"})
    void testChangeDataFeedBidirectionalCompatibility(String columnMappingMode, DeltaLakeOssEnvironment env)
    {
        String targetTableName = "test_cdf_compat_target_" + columnMappingMode + "_" + randomNameSuffix();
        String sourceTableName = "test_cdf_compat_source_" + columnMappingMode + "_" + randomNameSuffix();
        try {
            env.executeSparkUpdate("CREATE TABLE default." + targetTableName + " (page_id INT, page_url STRING, views INT) " +
                    "USING DELTA " +
                    "LOCATION 's3://" + env.getBucketName() + "/databricks-compatibility-test-" + targetTableName + "' " +
                    "TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true', 'delta.columnMapping.mode' = '" + columnMappingMode + "')");
            env.executeSparkUpdate("CREATE TABLE default." + sourceTableName + " (page_id INT, page_url STRING, views INT) " +
                    "USING DELTA " +
                    "LOCATION 's3://" + env.getBucketName() + "/databricks-compatibility-test-" + sourceTableName + "'");

            env.executeSparkUpdate("INSERT INTO default." + targetTableName + " VALUES (1, 'pageUrl1', 100), (2, 'pageUrl2', 200), (3, 'pageUrl3', 300)");
            env.executeSparkUpdate("INSERT INTO default." + sourceTableName + " VALUES (1000, 'pageUrl1000', 1000), (2, 'pageUrl2', 20000)");
            env.executeSparkUpdate("MERGE INTO default." + targetTableName + " targetTable USING default." + sourceTableName + " sourceTable " +
                    "ON (targetTable.page_id = sourceTable.page_id) " +
                    "WHEN MATCHED AND targetTable.page_id = 2 THEN DELETE " +
                    "WHEN NOT MATCHED THEN INSERT (page_id, page_url, views) VALUES (sourceTable.page_id, sourceTable.page_url, sourceTable.views)");

            env.executeTrinoUpdate("UPDATE delta.default." + targetTableName + " SET page_url = 'pageUrl30' WHERE page_id = 3");
            env.executeTrinoUpdate("DELETE FROM delta.default." + targetTableName + " WHERE page_url = 'pageUrl1'");

            List<Row> expectedChanges = ImmutableList.of(
                    row(1, "pageUrl1", 100, "insert", 1),
                    row(2, "pageUrl2", 200, "insert", 1),
                    row(3, "pageUrl3", 300, "insert", 1),
                    row(1000, "pageUrl1000", 1000, "insert", 2),
                    row(2, "pageUrl2", 200, "delete", 2),
                    row(3, "pageUrl3", 300, "update_preimage", 3),
                    row(3, "pageUrl30", 300, "update_postimage", 3),
                    row(1, "pageUrl1", 100, "delete", 4));

            assertThat(env.executeTrino(
                    "SELECT page_id, page_url, views, _change_type, _commit_version " +
                            "FROM TABLE(delta.system.table_changes('default', '" + targetTableName + "'))"))
                    .containsOnly(expectedChanges);
            assertThat(env.executeSpark(
                    "SELECT page_id, page_url, views, _change_type, _commit_version " +
                            "FROM table_changes('default." + targetTableName + "', 0)"))
                    .containsOnly(expectedChanges);
        }
        finally {
            env.executeSparkUpdate("DROP TABLE IF EXISTS default." + targetTableName);
            env.executeSparkUpdate("DROP TABLE IF EXISTS default." + sourceTableName);
        }
    }

    @Test
    void testSparkReadsCdfFromTrinoPartitionedUpdateMergeAndDeletionVectors(DeltaLakeOssEnvironment env)
    {
        String partitionedTable = "test_cdf_trino_partitioned_" + randomNameSuffix();
        String dvTable = "test_cdf_trino_dv_" + randomNameSuffix();
        try {
            // Partitioned table: Trino UPDATE and Trino MERGE (insert, update, delete)
            env.executeSparkUpdate("CREATE TABLE default." + partitionedTable + " (id INT, val STRING, part STRING) " +
                    "USING DELTA PARTITIONED BY (part) " +
                    "LOCATION 's3://" + env.getBucketName() + "/databricks-compatibility-test-" + partitionedTable + "' " +
                    "TBLPROPERTIES (delta.enableChangeDataFeed = true)");
            env.executeTrinoUpdate("INSERT INTO delta.default." + partitionedTable + " VALUES (1, 'v1', 'p1'), (2, 'v2', 'p2'), (3, 'v3', 'p2')");
            env.executeTrinoUpdate("UPDATE delta.default." + partitionedTable + " SET val = 'v1_updated' WHERE part = 'p1'");
            env.executeTrinoUpdate("MERGE INTO delta.default." + partitionedTable + " t " +
                    "USING (VALUES (2, 'v2_del', 'p2'), (3, 'v3_merged', 'p2'), (4, 'v4_new', 'p3')) s(id, val, part) " +
                    "ON t.id = s.id " +
                    "WHEN MATCHED AND s.id = 2 THEN DELETE " +
                    "WHEN MATCHED THEN UPDATE SET val = s.val " +
                    "WHEN NOT MATCHED THEN INSERT VALUES (s.id, s.val, s.part)");

            List<Row> expectedPartitionedChanges = ImmutableList.of(
                    row(1, "v1", "p1", "insert", 1),
                    row(2, "v2", "p2", "insert", 1),
                    row(3, "v3", "p2", "insert", 1),
                    row(1, "v1", "p1", "update_preimage", 2),
                    row(1, "v1_updated", "p1", "update_postimage", 2),
                    row(2, "v2", "p2", "delete", 3),
                    row(3, "v3", "p2", "update_preimage", 3),
                    row(3, "v3_merged", "p2", "update_postimage", 3),
                    row(4, "v4_new", "p3", "insert", 3));
            assertThat(env.executeSpark("SELECT id, val, part, _change_type, _commit_version FROM table_changes('default." + partitionedTable + "', 0)"))
                    .containsOnly(expectedPartitionedChanges);
            assertThat(env.executeTrino("SELECT id, val, part, _change_type, _commit_version FROM TABLE(delta.system.table_changes('default', '" + partitionedTable + "'))"))
                    .containsOnly(expectedPartitionedChanges);

            // Deletion-vector table with CDF: Trino UPDATE read by Spark
            env.executeSparkUpdate("CREATE TABLE default." + dvTable + " (col1 STRING, updated_column INT) " +
                    "USING DELTA " +
                    "LOCATION 's3://" + env.getBucketName() + "/databricks-compatibility-test-" + dvTable + "' " +
                    "TBLPROPERTIES ('delta.enableChangeDataFeed' = true, 'delta.enableDeletionVectors' = true)");
            env.executeTrinoUpdate("INSERT INTO delta.default." + dvTable + " VALUES ('testValue1', 1), ('testValue2', 2), ('testValue3', 3)");
            env.executeTrinoUpdate("UPDATE delta.default." + dvTable + " SET updated_column = 30 WHERE col1 = 'testValue3'");

            assertThat(env.executeSpark("SELECT col1, updated_column, _change_type FROM table_changes('default." + dvTable + "', 0)"))
                    .containsOnly(
                            row("testValue1", 1, "insert"),
                            row("testValue2", 2, "insert"),
                            row("testValue3", 3, "insert"),
                            row("testValue3", 3, "update_preimage"),
                            row("testValue3", 30, "update_postimage"));
        }
        finally {
            env.executeSparkUpdate("DROP TABLE IF EXISTS default." + partitionedTable);
            env.executeSparkUpdate("DROP TABLE IF EXISTS default." + dvTable);
        }
    }
}
