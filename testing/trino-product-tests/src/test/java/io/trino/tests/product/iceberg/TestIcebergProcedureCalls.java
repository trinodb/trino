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
package io.trino.tests.product.iceberg;

import io.trino.testing.containers.HdfsClient;
import io.trino.testing.containers.environment.ProductTest;
import io.trino.testing.containers.environment.RequiresEnvironment;
import io.trino.tests.product.TestGroup;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.util.List;

import static io.trino.testing.TestingNames.randomNameSuffix;
import static io.trino.testing.containers.environment.QueryResultAssert.assertThat;
import static io.trino.testing.containers.environment.Row.row;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Smoke test for Iceberg stored procedures with Spark interoperability.
 */
@ProductTest
@RequiresEnvironment(SparkIcebergEnvironment.class)
@TestGroup.Iceberg
class TestIcebergProcedureCalls
{
    @Test
    void testMigrateHiveTable(SparkIcebergEnvironment env)
    {
        String tableName = "test_migrate_" + randomNameSuffix();
        String hiveTableName = "hive.default." + tableName;
        String icebergTableName = "iceberg.default." + tableName;
        String sparkTableName = "iceberg_test.default." + tableName;

        env.executeTrinoInSession(session -> {
            session.executeUpdate("SET SESSION hive.timestamp_precision = 'MICROSECONDS'");
            try {
                session.executeUpdate(
                        "CREATE TABLE " + hiveTableName + " WITH (format = 'ORC', partitioned_by = ARRAY['part']) AS " +
                                "SELECT SMALLINT '7' s, TIMESTAMP '2021-01-01 10:11:12.123456' ts, ARRAY[1, 2] arr, CAST(ROW(42, 'v') AS ROW(a INT, b VARCHAR)) r, 'p1' part");
            }
            finally {
                session.executeUpdate("RESET SESSION hive.timestamp_precision");
            }
        });
        boolean migrated = false;
        try {
            env.executeTrinoUpdate("CALL iceberg.system.migrate('default', '" + tableName + "')");
            migrated = true;

            assertThat(env.executeTrino("SELECT s, CAST(ts AS VARCHAR), arr[2], r.a, r.b, part FROM " + icebergTableName))
                    .containsOnly(row(7, "2021-01-01 10:11:12.123456", 2, 42, "v", "p1"));
            assertThat(env.executeSpark("SELECT s, CAST(ts AS STRING), arr[1], r.a, r.b, part FROM " + sparkTableName))
                    .containsOnly(row(7, "2021-01-01 10:11:12.123456", 2, 42, "v", "p1"));
            assertThat((String) env.executeTrino("SHOW CREATE TABLE " + icebergTableName).getOnlyValue())
                    .contains("partitioning = ARRAY['part']");
        }
        finally {
            env.executeTrinoUpdate("DROP TABLE IF EXISTS " + (migrated ? icebergTableName : hiveTableName));
        }

        // Also verify Parquet timestamp migration (UTC TIMESTAMP WITH TIME ZONE) between Trino and Spark
        String parquetTableName = "test_migrate_parquet_ts_" + randomNameSuffix();
        String hiveParquetTable = "hive.default." + parquetTableName;
        String icebergParquetTable = "iceberg.default." + parquetTableName;
        String sparkParquetTable = "iceberg_test.default." + parquetTableName;
        env.executeTrinoUpdate("CREATE TABLE " + hiveParquetTable + " WITH (format = 'PARQUET') AS SELECT TIMESTAMP '2021-01-01 10:11:12.123' ts");
        boolean parquetMigrated = false;
        try {
            env.executeTrinoUpdate("CALL iceberg.system.migrate('default', '" + parquetTableName + "')");
            parquetMigrated = true;
            assertThat(env.executeTrino("SELECT CAST(ts AS VARCHAR) FROM " + icebergParquetTable))
                    .containsOnly(row("2021-01-01 10:11:12.123000 UTC"));
            assertThat(env.executeSpark("SELECT CAST(ts AS STRING) FROM " + sparkParquetTable))
                    .containsOnly(row("2021-01-01 10:11:12.123"));
        }
        finally {
            env.executeTrinoUpdate("DROP TABLE IF EXISTS " + (parquetMigrated ? icebergParquetTable : hiveParquetTable));
        }
    }

    @Test
    void testMigrateUnsupportedTransactionalTable(SparkIcebergEnvironment env)
    {
        String tableName = "test_migrate_unsupported_transactional_" + randomNameSuffix();
        String hiveTableName = "hive.default." + tableName;
        String icebergTableName = "iceberg.default." + tableName;

        // Transactional (ACID) tables require ORC; pin it here rather than at the catalog level
        env.executeTrinoUpdate("CREATE TABLE " + hiveTableName + " WITH (transactional = true, format = 'ORC') AS SELECT 1 x");
        try {
            assertThatThrownBy(() -> env.executeTrinoUpdate("CALL iceberg.system.migrate('default', '" + tableName + "')"))
                    .hasMessageContaining("Migrating transactional tables is unsupported");

            assertThat(env.executeTrino("SELECT * FROM " + hiveTableName)).containsOnly(row(1));
            assertThatThrownBy(() -> env.executeTrino("SELECT * FROM " + icebergTableName))
                    .hasMessageContaining("Not an Iceberg table");
        }
        finally {
            env.executeTrinoUpdate("DROP TABLE IF EXISTS " + hiveTableName);
        }
    }

    @Test
    void testSparkMigrateExternalTableAndDropCleanup(SparkIcebergEnvironment env)
    {
        String managedTableName = "test_migrate_managed_" + randomNameSuffix();
        String externalTableName = "test_migrate_external_" + randomNameSuffix();
        String icebergTableName = "iceberg.default." + externalTableName;
        String sparkTableName = "iceberg_test.default." + externalTableName;

        env.createHdfsClient().createDirectory(env.getWarehouseDirectory());
        env.executeHiveUpdate("CREATE TABLE default." + managedTableName + " (x int) STORED AS ORC");
        env.executeHiveUpdate("INSERT INTO default." + managedTableName + " VALUES (1)");
        String tableLocation = env.getWarehouseDirectory() + "/" + managedTableName;
        env.executeHiveUpdate("CREATE EXTERNAL TABLE default." + externalTableName + " (x int) STORED AS ORC LOCATION '" + tableLocation + "'");

        boolean migrated = false;
        try {
            env.executeSparkUpdate("CALL iceberg_test.system.migrate('default." + externalTableName + "', map('recursive_directory', 'true'))");
            migrated = true;

            assertThat(env.executeTrino("SELECT * FROM " + icebergTableName)).containsOnly(row(1));
            assertThat(env.executeSpark("SELECT * FROM " + sparkTableName)).containsOnly(row(1));

            // Migrated Iceberg table owns its files; Trino DROP removes physical files on HDFS
            env.executeTrinoUpdate("DROP TABLE " + icebergTableName);
            assertThatThrownBy(() -> env.executeTrino("SELECT * FROM hive.default." + managedTableName))
                    .hasMessageContaining("Partition location does not exist");
            assertThat(env.executeHive("SELECT * FROM default." + managedTableName)).hasNoRows();
        }
        finally {
            env.executeTrinoUpdate("DROP TABLE IF EXISTS " + (migrated ? icebergTableName : "hive.default." + externalTableName));
            env.executeHiveUpdate("DROP TABLE IF EXISTS default." + externalTableName + "_BACKUP_");
            env.executeTrinoUpdate("DROP TABLE IF EXISTS hive.default." + managedTableName);
        }
    }

    @Test
    void testSparkDropTableCleanupCompatibility(SparkIcebergEnvironment env)
    {
        HdfsClient hdfsClient = env.createHdfsClient();

        // Spark creates, Trino inserts, Trino drops -> HDFS directory and data files are deleted
        String trinoDropped = "test_spark_create_trino_drop_" + randomNameSuffix();
        env.executeSparkUpdate("CREATE TABLE iceberg_test.default." + trinoDropped + " (col0 INT, col1 INT) USING ICEBERG");
        try {
            env.executeTrinoUpdate("INSERT INTO iceberg.default." + trinoDropped + " VALUES (1, 2)");
            String trinoDroppedDir = URI.create(
                            (String) env.executeTrino("SELECT DISTINCT regexp_replace(\"$path\", '/[^/]*/[^/]*$', '') FROM iceberg.default." + trinoDropped).getOnlyValue())
                    .getPath();
            List<String> trinoDroppedFiles = env.executeTrino("SELECT file_path FROM iceberg.default.\"" + trinoDropped + "$files\"").column(1).stream()
                    .map(path -> URI.create((String) path).getPath())
                    .toList();
            assertThat(trinoDroppedFiles).isNotEmpty();
            assertThat(hdfsClient.exist(trinoDroppedDir)).isTrue();
            env.executeTrinoUpdate("DROP TABLE iceberg.default." + trinoDropped);
            assertThat(hdfsClient.exist(trinoDroppedDir)).isFalse();
            for (String dataFile : trinoDroppedFiles) {
                assertThat(hdfsClient.exist(dataFile)).isFalse();
            }
        }
        finally {
            env.executeTrinoUpdate("DROP TABLE IF EXISTS iceberg.default." + trinoDropped);
        }

        // Trino creates, Trino inserts, Spark drops (without PURGE) -> files remain on HDFS
        String sparkDropped = "test_trino_create_spark_drop_" + randomNameSuffix();
        String sparkDroppedDir = null;
        env.executeTrinoUpdate("CREATE TABLE iceberg.default." + sparkDropped + " (col0 INT, col1 INT)");
        try {
            env.executeTrinoUpdate("INSERT INTO iceberg.default." + sparkDropped + " VALUES (1, 2)");
            sparkDroppedDir = URI.create(
                            (String) env.executeTrino("SELECT DISTINCT regexp_replace(\"$path\", '/[^/]*/[^/]*$', '') FROM iceberg.default." + sparkDropped).getOnlyValue())
                    .getPath();
            List<String> sparkDroppedFiles = env.executeTrino("SELECT file_path FROM iceberg.default.\"" + sparkDropped + "$files\"").column(1).stream()
                    .map(path -> URI.create((String) path).getPath())
                    .toList();
            assertThat(sparkDroppedFiles).isNotEmpty();
            env.executeSparkUpdate("DROP TABLE iceberg_test.default." + sparkDropped);
            assertThat(hdfsClient.exist(sparkDroppedDir)).isTrue();
            for (String dataFile : sparkDroppedFiles) {
                assertThat(hdfsClient.exist(dataFile)).isTrue();
            }
        }
        finally {
            env.executeSparkUpdate("DROP TABLE IF EXISTS iceberg_test.default." + sparkDropped);
            if (sparkDroppedDir != null) {
                hdfsClient.delete(sparkDroppedDir);
            }
        }
    }
}
