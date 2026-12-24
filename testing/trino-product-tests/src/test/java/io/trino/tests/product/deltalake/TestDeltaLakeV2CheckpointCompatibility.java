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
import org.junit.jupiter.params.provider.CsvSource;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import java.util.regex.Pattern;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static io.trino.testing.containers.environment.QueryResultAssert.assertThat;
import static io.trino.testing.containers.environment.Row.row;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Cross compatibility of V2 checkpoints written by Trino and by Delta Lake for Spark.
 * <p>
 * The Trino catalog of the environment writes at most 2 file actions per sidecar file, so checkpoints written by Trino here
 * have several sidecars. A check that an engine reads a checkpoint written by the other deletes the commit files before the
 * checkpoint, leaving the checkpoint as the only way to rebuild the table state.
 */
@ProductTest
@RequiresEnvironment(DeltaLakeOssEnvironment.class)
@TestGroup.DeltaLakeOss
class TestDeltaLakeV2CheckpointCompatibility
{
    private static final Pattern UUID = Pattern.compile("[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}");

    @ParameterizedTest
    @CsvSource({
            // top-level file format, maximum number of file actions per sidecar
            "json,",
            "json, 2",
            "parquet,",
            "parquet, 2",
    })
    void testTrinoReadsAndWritesSparkV2Checkpoint(String topLevelFileFormat, Integer sidecarPartSize, DeltaLakeOssEnvironment env)
            throws SQLException
    {
        String tableName = "test_dl_v2_cp_spark_writes_" + randomNameSuffix();
        String tableDirectory = "delta-compatibility-test-" + tableName;

        // Spark session properties are scoped to the connection, so Spark writes on a single one
        try (Connection connection = env.createSparkConnection();
                Statement spark = connection.createStatement()) {
            spark.execute("SET spark.databricks.delta.checkpointV2.topLevelFileFormat = " + topLevelFileFormat);
            if (sidecarPartSize != null) {
                spark.execute("SET spark.databricks.delta.checkpoint.partSize = " + sidecarPartSize);
            }
            spark.execute(createSparkTableSql(env, tableName, tableDirectory, 3));

            // Versions 1 to 5, with add and remove file actions
            spark.execute("INSERT INTO default." + tableName + " VALUES (1, 'a', 'p1'), (2, 'b', 'p2')");
            spark.execute("INSERT INTO default." + tableName + " VALUES (3, 'c', 'p1'), (4, 'd', 'p3')");
            spark.execute("UPDATE default." + tableName + " SET v = 'bb' WHERE id = 2");
            spark.execute("DELETE FROM default." + tableName + " WHERE id = 3");
            spark.execute("INSERT INTO default." + tableName + " VALUES (5, 'e', 'p2')");
            assertTableVersion(env, tableName, 5);
            // Spark checkpoints at version 3, the last multiple of the interval
            assertV2Checkpoint(env, tableDirectory, 3, topLevelFileFormat);
            if (sidecarPartSize != null) {
                assertThat(listSidecars(env, tableDirectory, 3)).hasSizeGreaterThan(1);
            }
            deleteCommitsBefore(env, tableDirectory, 3);

            List<Row> expected = ImmutableList.of(row(1, "a", "p1"), row(2, "bb", "p2"), row(4, "d", "p3"), row(5, "e", "p2"));
            assertBothEnginesRead(env, tableName, expected);
            assertThat(env.executeTrino("SELECT id FROM delta.default." + tableName + " WHERE part = 'p2'"))
                    .containsOnly(row(2), row(5));
            assertThat(env.executeTrino("SELECT * FROM delta.default." + tableName + " FOR VERSION AS OF 3"))
                    .containsOnly(row(1, "a", "p1"), row(2, "bb", "p2"), row(3, "c", "p1"), row(4, "d", "p3"));

            // Trino writes the next checkpoint, on top of the one written by Spark, and Spark reads it
            env.executeTrinoUpdate("UPDATE delta.default." + tableName + " SET v = 'aa' WHERE id = 1");
            assertTableVersion(env, tableName, 6);
            assertV2Checkpoint(env, tableDirectory, 6, "json");
            assertThat(listSidecars(env, tableDirectory, 6)).hasSizeGreaterThan(1);
            deleteCommitsBefore(env, tableDirectory, 6);

            List<Row> expectedAfterUpdate = ImmutableList.of(row(1, "aa", "p1"), row(2, "bb", "p2"), row(4, "d", "p3"), row(5, "e", "p2"));
            assertBothEnginesRead(env, tableName, expectedAfterUpdate);
            assertThat(env.executeSpark("SELECT * FROM default." + tableName + " VERSION AS OF 6"))
                    .containsOnly(expectedAfterUpdate);

            // Spark writes the next checkpoint, on top of the one written by Trino
            spark.execute("INSERT INTO default." + tableName + " VALUES (6, 'f', 'p3')");
            spark.execute("DELETE FROM default." + tableName + " WHERE id = 4");
            spark.execute("INSERT INTO default." + tableName + " VALUES (7, 'g', 'p1')");
            assertV2Checkpoint(env, tableDirectory, 9, topLevelFileFormat);
            deleteCommitsBefore(env, tableDirectory, 9);
            assertBothEnginesRead(env, tableName, ImmutableList.of(row(1, "aa", "p1"), row(2, "bb", "p2"), row(5, "e", "p2"), row(6, "f", "p3"), row(7, "g", "p1")));
        }
        finally {
            env.executeSparkUpdate("DROP TABLE IF EXISTS default." + tableName);
        }
    }

    @Test
    void testSparkReadsAndWritesTrinoV2Checkpoint(DeltaLakeOssEnvironment env)
    {
        String tableName = "test_dl_v2_cp_trino_writes_" + randomNameSuffix();
        String tableDirectory = "delta-compatibility-test-" + tableName;

        env.executeTrinoUpdate("CREATE TABLE delta.default." + tableName + " (id INT, v VARCHAR, part VARCHAR) " +
                "WITH (location = 's3://" + env.getBucketName() + "/" + tableDirectory + "', partitioned_by = ARRAY['part'], checkpoint_policy = 'V2', checkpoint_interval = 6)");
        try {
            assertThat(env.executeSpark("SHOW TBLPROPERTIES default." + tableName + " ('delta.checkpointPolicy')"))
                    .containsOnly(row("delta.checkpointPolicy", "v2"));
            assertThat(env.executeSpark("SHOW TBLPROPERTIES default." + tableName + " ('delta.feature.v2Checkpoint')"))
                    .containsOnly(row("delta.feature.v2Checkpoint", "supported"));

            // Versions 1 to 6, all of the DML Trino supports
            env.executeTrinoUpdate("INSERT INTO delta.default." + tableName + " VALUES (1, 'a', 'p1'), (2, 'b', 'p2'), (3, 'c', 'p3')");
            env.executeTrinoUpdate("INSERT INTO delta.default." + tableName + " VALUES (4, 'd', 'p1'), (5, 'e', 'p2')");
            env.executeTrinoUpdate("UPDATE delta.default." + tableName + " SET v = 'bb' WHERE id = 2");
            env.executeTrinoUpdate("DELETE FROM delta.default." + tableName + " WHERE id = 3");
            env.executeTrinoUpdate("MERGE INTO delta.default." + tableName + " t USING (VALUES (4, 'dd', 'p1'), (6, 'f', 'p3')) s(id, v, part) ON t.id = s.id " +
                    "WHEN MATCHED THEN UPDATE SET v = s.v WHEN NOT MATCHED THEN INSERT VALUES (s.id, s.v, s.part)");
            env.executeTrinoUpdate("ALTER TABLE delta.default." + tableName + " EXECUTE optimize");
            assertTableVersion(env, tableName, 6);
            assertV2Checkpoint(env, tableDirectory, 6, "json");
            // More file actions than fit in one sidecar
            assertThat(listSidecars(env, tableDirectory, 6)).hasSizeGreaterThan(1);
            deleteCommitsBefore(env, tableDirectory, 6);

            List<Row> expected = ImmutableList.of(row(1, "a", "p1"), row(2, "bb", "p2"), row(4, "dd", "p1"), row(5, "e", "p2"), row(6, "f", "p3"));
            assertBothEnginesRead(env, tableName, expected);
            assertThat(env.executeSpark("SELECT id FROM default." + tableName + " WHERE part = 'p1'"))
                    .containsOnly(row(1), row(4));
            assertThat(env.executeSpark("SELECT * FROM default." + tableName + " VERSION AS OF 6"))
                    .containsOnly(expected);

            // Spark writes DML and checkpoints on top of the checkpoint written by Trino
            env.executeSparkUpdate("ALTER TABLE default." + tableName + " SET TBLPROPERTIES ('delta.checkpointInterval' = '3')");
            env.executeSparkUpdate("UPDATE default." + tableName + " SET v = 'ee' WHERE id = 5");
            env.executeSparkUpdate("MERGE INTO default." + tableName + " t USING (SELECT 7 id, 'g' v, 'p2' part) s ON t.id = s.id " +
                    "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *");
            assertTableVersion(env, tableName, 9);
            assertV2Checkpoint(env, tableDirectory, 9, "json");
            deleteCommitsBefore(env, tableDirectory, 9);
            assertBothEnginesRead(env, tableName, ImmutableList.of(row(1, "a", "p1"), row(2, "bb", "p2"), row(4, "dd", "p1"), row(5, "ee", "p2"), row(6, "f", "p3"), row(7, "g", "p2")));
        }
        finally {
            env.executeSparkUpdate("DROP TABLE IF EXISTS default." + tableName);
        }
    }

    @Test
    void testAlternatingWriters(DeltaLakeOssEnvironment env)
    {
        String tableName = "test_dl_v2_cp_alternating_" + randomNameSuffix();
        String tableDirectory = "delta-compatibility-test-" + tableName;

        // Every commit is checkpointed, by the engine that wrote it
        env.executeSparkUpdate(createSparkTableSql(env, tableName, tableDirectory, 1));
        try {
            // Each OPTIMIZE follows a write by the other engine that leaves two files in partition p1, so that it commits
            List<String> trinoWrites = ImmutableList.of(
                    "INSERT INTO delta.default.%s VALUES (1, 'a', 'p1'), (2, 'b', 'p2')",
                    "ALTER TABLE delta.default.%s EXECUTE optimize",
                    "MERGE INTO delta.default.%s t USING (VALUES (1, 'aa', 'p1'), (5, 'e', 'p2')) s(id, v, part) ON t.id = s.id " +
                            "WHEN MATCHED THEN UPDATE SET v = s.v WHEN NOT MATCHED THEN INSERT VALUES (s.id, s.v, s.part)",
                    "INSERT INTO delta.default.%s VALUES (7, 'g', 'p1')",
                    "DELETE FROM delta.default.%s WHERE id = 2");
            List<String> sparkWrites = ImmutableList.of(
                    "INSERT INTO default.%s VALUES (3, 'c', 'p1'), (4, 'd', 'p3')",
                    "DELETE FROM default.%s WHERE id = 4",
                    "UPDATE default.%s SET v = 'ee' WHERE id = 5",
                    "OPTIMIZE default.%s",
                    "MERGE INTO default.%s t USING (SELECT 6 id, 'f' v, 'p3' part) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *");

            long version = 0;
            for (int step = 0; step < trinoWrites.size(); step++) {
                env.executeTrinoUpdate(trinoWrites.get(step).formatted(tableName));
                version = assertNewVersion(env, tableName, version);
                assertV2Checkpoint(env, tableDirectory, version, "json");
                assertEnginesAgree(env, tableName, version);

                env.executeSparkUpdate(sparkWrites.get(step).formatted(tableName));
                version = assertNewVersion(env, tableName, version);
                assertV2Checkpoint(env, tableDirectory, version, "json");
                assertEnginesAgree(env, tableName, version);
            }

            List<Row> expected = ImmutableList.of(row(1, "aa", "p1"), row(3, "c", "p1"), row(5, "ee", "p2"), row(6, "f", "p3"), row(7, "g", "p1"));
            assertBothEnginesRead(env, tableName, expected);

            // Each engine time travels to versions checkpointed by either
            for (long oldVersion = 1; oldVersion <= version; oldVersion++) {
                assertEnginesAgree(env, tableName, oldVersion);
            }

            deleteCommitsBefore(env, tableDirectory, version);
            assertBothEnginesRead(env, tableName, expected);
        }
        finally {
            env.executeSparkUpdate("DROP TABLE IF EXISTS default." + tableName);
        }
    }

    @Test
    void testTrinoWritesV2CheckpointAfterSparkEnablesV2(DeltaLakeOssEnvironment env)
    {
        String tableName = "test_dl_v2_cp_upgrade_" + randomNameSuffix();
        String tableDirectory = "delta-compatibility-test-" + tableName;

        // A classic table, created and checkpointed by Trino
        env.executeTrinoUpdate("CREATE TABLE delta.default." + tableName + " (id INT, v VARCHAR, part VARCHAR) " +
                "WITH (location = 's3://" + env.getBucketName() + "/" + tableDirectory + "', partitioned_by = ARRAY['part'], checkpoint_interval = 1)");
        try {
            env.executeTrinoUpdate("INSERT INTO delta.default." + tableName + " VALUES (1, 'a', 'p1'), (2, 'b', 'p2')");
            assertThat(listTransactionLog(env, tableDirectory)).contains(transactionLogPath(tableDirectory) + "00000000000000000001.checkpoint.parquet");

            // Spark enables V2 checkpoints, at version 2
            env.executeSparkUpdate("ALTER TABLE default." + tableName + " SET TBLPROPERTIES ('delta.checkpointPolicy' = 'v2')");
            assertThat(env.executeTrino("SHOW CREATE TABLE delta.default." + tableName).getOnlyValue().toString())
                    .contains("checkpoint_policy = 'V2'");

            env.executeTrinoUpdate("INSERT INTO delta.default." + tableName + " VALUES (3, 'c', 'p1')");
            assertV2Checkpoint(env, tableDirectory, 3, "json");
            deleteCommitsBefore(env, tableDirectory, 3);
            assertBothEnginesRead(env, tableName, ImmutableList.of(row(1, "a", "p1"), row(2, "b", "p2"), row(3, "c", "p1")));

            env.executeSparkUpdate("INSERT INTO default." + tableName + " VALUES (4, 'd', 'p3')");
            assertV2Checkpoint(env, tableDirectory, 4, "json");
            deleteCommitsBefore(env, tableDirectory, 4);
            assertBothEnginesRead(env, tableName, ImmutableList.of(row(1, "a", "p1"), row(2, "b", "p2"), row(3, "c", "p1"), row(4, "d", "p3")));
        }
        finally {
            env.executeSparkUpdate("DROP TABLE IF EXISTS default." + tableName);
        }
    }

    private static String createSparkTableSql(DeltaLakeOssEnvironment env, String tableName, String tableDirectory, int checkpointInterval)
    {
        return "CREATE TABLE default." + tableName + " (id INT, v STRING, part STRING) " +
                "USING delta " +
                "PARTITIONED BY (part) " +
                "LOCATION 's3://" + env.getBucketName() + "/" + tableDirectory + "' " +
                "TBLPROPERTIES ('delta.checkpointPolicy' = 'v2', 'delta.checkpointInterval' = '" + checkpointInterval + "')";
    }

    private static void assertBothEnginesRead(DeltaLakeOssEnvironment env, String tableName, List<Row> expected)
    {
        // Drop any snapshot Trino cached before the commit files were deleted
        env.executeTrinoUpdate("CALL delta.system.flush_metadata_cache(schema_name => 'default', table_name => '" + tableName + "')");
        assertThat(env.executeTrino("SELECT * FROM delta.default." + tableName)).containsOnly(expected);
        assertThat(env.executeSpark("SELECT * FROM default." + tableName)).containsOnly(expected);
    }

    private static void assertEnginesAgree(DeltaLakeOssEnvironment env, String tableName, long version)
    {
        List<Row> trinoRows = env.executeTrino("SELECT * FROM delta.default." + tableName + " FOR VERSION AS OF " + version).getRows();
        assertThat(env.executeSpark("SELECT * FROM default." + tableName + " VERSION AS OF " + version))
                .as("version %s", version)
                .containsOnly(trinoRows);
    }

    private static void assertTableVersion(DeltaLakeOssEnvironment env, String tableName, long version)
    {
        assertThat(currentVersion(env, tableName)).isEqualTo(version);
    }

    private static long assertNewVersion(DeltaLakeOssEnvironment env, String tableName, long previousVersion)
    {
        long version = currentVersion(env, tableName);
        assertThat(version).isGreaterThan(previousVersion);
        return version;
    }

    private static long currentVersion(DeltaLakeOssEnvironment env, String tableName)
    {
        env.executeTrinoUpdate("CALL delta.system.flush_metadata_cache(schema_name => 'default', table_name => '" + tableName + "')");
        return (long) env.executeTrino("SELECT max(version) FROM delta.default.\"" + tableName + "$history\"").getOnlyValue();
    }

    private static void assertV2Checkpoint(DeltaLakeOssEnvironment env, String tableDirectory, long version, String format)
    {
        String prefix = transactionLogPath(tableDirectory) + "%020d.checkpoint.".formatted(version);
        List<String> checkpoints = listTransactionLog(env, tableDirectory).stream()
                .filter(file -> file.startsWith(prefix))
                .collect(toImmutableList());
        assertThat(checkpoints)
                .as("checkpoints of version %s", version)
                .singleElement()
                .satisfies(file -> assertThat(file.substring(prefix.length())).matches(UUID.pattern() + "\\." + format));
    }

    private static void deleteCommitsBefore(DeltaLakeOssEnvironment env, String tableDirectory, long version)
    {
        for (long commit = 0; commit < version; commit++) {
            String key = transactionLogPath(tableDirectory) + "%020d.json".formatted(commit);
            env.deleteObject(key);
        }
    }

    private static List<String> listSidecars(DeltaLakeOssEnvironment env, String tableDirectory, long version)
    {
        String prefix = transactionLogPath(tableDirectory) + "_sidecars/%020d.checkpoint.".formatted(version);
        return env.listObjects(prefix);
    }

    private static List<String> listTransactionLog(DeltaLakeOssEnvironment env, String tableDirectory)
    {
        return env.listObjects(transactionLogPath(tableDirectory));
    }

    private static String transactionLogPath(String tableDirectory)
    {
        return tableDirectory + "/_delta_log/";
    }
}
