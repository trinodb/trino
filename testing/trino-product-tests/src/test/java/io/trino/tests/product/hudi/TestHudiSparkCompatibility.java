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
package io.trino.tests.product.hudi;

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

/**
 * Tests for Hudi and Spark compatibility.
 * Uses HDFS for table storage instead of S3.
 */
@ProductTest
@RequiresEnvironment(HudiEnvironment.class)
@TestGroup.Hudi
class TestHudiSparkCompatibility
{
    private static final String COW_TABLE_TYPE = "cow";
    private static final String MOR_TABLE_TYPE = "mor";

    @Test
    void testCopyOnWritePartitionedTableCompatibility(HudiEnvironment env)
    {
        String tableName = "test_hudi_cow_compat_" + randomNameSuffix();
        String warehouseDir = env.getWarehouseDirectory();

        createPartitionedTable(env, tableName, COW_TABLE_TYPE);

        List<Row> expectedRows = List.of(
                row(1L, "a1", 1000L, "2021-12-09", "10"),
                row(2L, "a2", 1000L, "2021-12-09", "11"));

        try {
            String trinoShowCreate = (String) env.executeTrino("SHOW CREATE TABLE hudi.default." + tableName).getOnlyValue();
            assertThat(trinoShowCreate)
                    .contains("CREATE TABLE hudi.default." + tableName)
                    .contains("_hoodie_commit_time varchar")
                    .contains("id bigint")
                    .contains("location = 'hdfs://hadoop-master:9000" + warehouseDir + "/" + tableName + "'");

            assertThat(env.executeSpark("SELECT id, name, ts, dt, hh FROM default." + tableName))
                    .containsOnly(expectedRows);
            assertThat(env.executeTrino("SELECT id, name, ts, dt, hh FROM hudi.default." + tableName))
                    .containsOnly(expectedRows);
            assertThat(env.executeTrino("SELECT id, name, ts, dt, hh FROM hive.default." + tableName))
                    .containsOnly(expectedRows);
            assertThat(env.executeTrino("SELECT id, name, ts FROM hudi.default." + tableName + " WHERE dt = '2021-12-09' AND hh = '11'"))
                    .containsOnly(row(2L, "a2", 1000L));
            assertThat(env.executeTrino("SELECT DISTINCT action, state FROM hudi.default.\"" + tableName + "$timeline\""))
                    .containsOnly(row("commit", "COMPLETED"));
            assertThat(env.executeTrino("SELECT DISTINCT action, state FROM hive.default.\"" + tableName + "$timeline\""))
                    .containsOnly(row("commit", "COMPLETED"));

            env.executeSparkUpdate("UPDATE default." + tableName + " SET name = 'a1_1', ts = 1001 WHERE id = 1");
            List<Row> expectedRowsAfterUpdate = List.of(
                    row(1L, "a1_1", 1001L),
                    row(2L, "a2", 1000L));
            assertThat(env.executeSpark("SELECT id, name, ts FROM default." + tableName))
                    .containsOnly(expectedRowsAfterUpdate);
            assertThat(env.executeTrino("SELECT id, name, ts FROM hudi.default." + tableName))
                    .containsOnly(expectedRowsAfterUpdate);
        }
        finally {
            env.executeSparkUpdate("DROP TABLE default." + tableName);
        }
    }

    @Test
    void testMergeOnReadPartitionedTableCompatibility(HudiEnvironment env)
    {
        String tableName = "test_hudi_mor_compat_" + randomNameSuffix();

        createPartitionedTable(env, tableName, MOR_TABLE_TYPE);

        List<Row> expectedRows = List.of(
                row(1L, "a1", 1000L, "2021-12-09", "10"),
                row(2L, "a2", 1000L, "2021-12-09", "11"));

        try {
            assertThat(env.executeSpark("SELECT id, name, ts, dt, hh FROM default." + tableName))
                    .containsOnly(expectedRows);
            assertThat(env.executeTrino("SELECT id, name, ts, dt, hh FROM hudi.default." + tableName + "_ro"))
                    .containsOnly(expectedRows);
            assertThat(env.executeTrino("SELECT id, name, ts, dt, hh FROM hive.default." + tableName + "_ro"))
                    .containsOnly(expectedRows);
            assertThat(env.executeTrino("SELECT id, name, ts, dt, hh FROM hive.default." + tableName + "_rt"))
                    .containsOnly(expectedRows);
            assertThat(env.executeTrino("SELECT id, name, ts FROM hudi.default." + tableName + "_ro WHERE dt = '2021-12-09' AND hh = '11'"))
                    .containsOnly(row(2L, "a2", 1000L));

            env.executeSparkUpdate("UPDATE default." + tableName + " SET ts = 2020 WHERE id = 2");
            assertThat(env.executeSpark("SELECT id, name, ts FROM default." + tableName))
                    .containsOnly(
                            row(1L, "a1", 1000L),
                            row(2L, "a2", 2020L));
            // NOTE: MOR Snapshot queries are not supported yet.
            // "_ro" suffix to the table indicates read-optimized query.
            assertThat(env.executeTrino("SELECT id, name, ts, dt, hh FROM hudi.default." + tableName + "_ro"))
                    .containsOnly(expectedRows);
        }
        finally {
            env.executeSparkUpdate("DROP TABLE IF EXISTS default." + tableName);
            env.executeSparkUpdate("DROP TABLE IF EXISTS default." + tableName + "_ro");
            env.executeSparkUpdate("DROP TABLE IF EXISTS default." + tableName + "_rt");
        }
    }

    @Test
    void testMergeOnReadNonPartitionedTableCompatibility(HudiEnvironment env)
    {
        String tableName = "test_hudi_mor_non_part_compat_" + randomNameSuffix();
        String warehouseDir = env.getWarehouseDirectory();

        env.executeSparkUpdate(
                "CREATE TABLE default." + tableName + " (" +
                        "  id bigint," +
                        "  name string," +
                        "  ts bigint)" +
                        "USING hudi " +
                        "TBLPROPERTIES (" +
                        "  type = 'mor'," +
                        "  primaryKey = 'id'," +
                        "  preCombineField = 'ts')" +
                        "LOCATION 'hdfs://hadoop-master:9000" + warehouseDir + "/" + tableName + "'");
        try {
            env.executeSparkUpdate("INSERT INTO default." + tableName + " VALUES (1, 'a1', 1000), (2, 'a2', 2000)");
            List<Row> expectedRows = List.of(row(1L, "a1", 1000L), row(2L, "a2", 2000L));
            assertThat(env.executeSpark("SELECT id, name, ts FROM default." + tableName))
                    .containsOnly(expectedRows);
            assertThat(env.executeTrino("SELECT id, name, ts FROM hudi.default." + tableName + "_ro"))
                    .containsOnly(expectedRows);
            assertThat(env.executeTrino("SELECT id, name, ts FROM hive.default." + tableName + "_ro"))
                    .containsOnly(expectedRows);
        }
        finally {
            env.executeSparkUpdate("DROP TABLE IF EXISTS default." + tableName);
            env.executeSparkUpdate("DROP TABLE IF EXISTS default." + tableName + "_ro");
            env.executeSparkUpdate("DROP TABLE IF EXISTS default." + tableName + "_rt");
        }
    }

    @Test
    void testReadCopyOnWriteTableWithReplaceCommits(HudiEnvironment env)
    {
        String tableName = "test_hudi_cow_replace_commits_select_" + randomNameSuffix();
        String warehouseDir = env.getWarehouseDirectory();

        env.executeSparkUpdate("CREATE TABLE default." + tableName +
                "(id bigint, name string, ts bigint)" +
                "USING hudi " +
                "TBLPROPERTIES (" +
                " type = 'cow'," +
                " primaryKey = 'id'," +
                " preCombineField = 'ts'," +
                " hoodie.clustering.inline = 'true'," +
                " hoodie.clustering.inline.max.commits = '1')" +
                "LOCATION 'hdfs://hadoop-master:9000" + warehouseDir + "/" + tableName + "'");

        try {
            env.executeSparkUpdate("INSERT INTO default." + tableName + " VALUES (1, 'a1', 1000), (2, 'a2', 2000)");
            assertThat(env.executeTrino("SELECT id, name FROM hudi.default." + tableName))
                    .containsOnly(row(1L, "a1"), row(2L, "a2"));
        }
        finally {
            env.executeSparkUpdate("DROP TABLE default." + tableName);
        }
    }

    @Test
    void testReadCopyOnWriteTableWithPendingClustering(HudiEnvironment env)
    {
        String tableName = "test_hudi_cow_pending_clustering_" + randomNameSuffix();
        String warehouseDir = env.getWarehouseDirectory();

        env.executeSparkUpdate("CREATE TABLE default." + tableName +
                "(id bigint, name string, ts bigint)" +
                "USING hudi " +
                "TBLPROPERTIES (" +
                " type = 'cow'," +
                " primaryKey = 'id'," +
                " preCombineField = 'ts'," +
                " hoodie.clustering.schedule.inline = 'true'," +
                " hoodie.clustering.inline = 'false'," +
                " hoodie.clustering.inline.max.commits = '1')" +
                "LOCATION 'hdfs://hadoop-master:9000" + warehouseDir + "/" + tableName + "'");

        try {
            env.executeSparkUpdate("INSERT INTO default." + tableName + " VALUES (1, 'a1', 1000), (2, 'a2', 2000)");
            assertThat(env.executeTrino("SELECT action, state FROM hudi.default.\"" + tableName + "$timeline\""))
                    .contains(row("replacecommit", "REQUESTED"));
            assertThat(env.executeTrino("SELECT id, name FROM hudi.default." + tableName))
                    .containsOnly(row(1L, "a1"), row(2L, "a2"));
        }
        finally {
            env.executeSparkUpdate("DROP TABLE default." + tableName);
        }
    }

    private void createPartitionedTable(HudiEnvironment env, String tableName, String tableType)
    {
        String warehouseDir = env.getWarehouseDirectory();

        env.executeSparkUpdate(
                "CREATE TABLE default." + tableName + " (" +
                        "  id bigint," +
                        "  name string," +
                        "  ts bigint," +
                        "  dt string," +
                        "  hh string)" +
                        "USING hudi " +
                        "TBLPROPERTIES (" +
                        "  type = '" + tableType + "'," +
                        "  primaryKey = 'id'," +
                        "  preCombineField = 'ts')" +
                        "PARTITIONED BY (dt, hh) " +
                        "LOCATION 'hdfs://hadoop-master:9000" + warehouseDir + "/" + tableName + "'");

        env.executeSparkUpdate("INSERT INTO default." + tableName + " PARTITION (dt, hh) SELECT 1 AS id, 'a1' AS name, 1000 AS ts, '2021-12-09' AS dt, '10' AS hh");
        env.executeSparkUpdate("INSERT INTO default." + tableName + " PARTITION (dt = '2021-12-09', hh='11') SELECT 2, 'a2', 1000");
    }
}
