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
package io.trino.tests.product.hive;

import io.trino.testing.containers.environment.ProductTest;
import io.trino.testing.containers.environment.RequiresEnvironment;
import io.trino.tests.product.TestGroup;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;

import static io.trino.testing.TestingNames.randomNameSuffix;
import static io.trino.testing.containers.environment.QueryResultAssert.assertThat;
import static io.trino.testing.containers.environment.Row.row;
import static io.trino.tests.product.hive.HiveViewFsEnvironment.BUCKET_PREFIX;
import static io.trino.tests.product.hive.HiveViewFsEnvironment.CATALOG_WITHOUT_NATIVE_S3;
import static io.trino.tests.product.hive.HiveViewFsEnvironment.CATALOG_WITH_STAGING_ON_S3;
import static io.trino.tests.product.hive.HiveViewFsEnvironment.CATALOG_WITH_UNREACHABLE_S3;
import static io.trino.tests.product.hive.HiveViewFsEnvironment.S3_MOUNT_PATH;
import static io.trino.tests.product.hive.HiveViewFsEnvironment.STAGING_DIRECTORY;
import static io.trino.tests.product.hive.HiveViewFsEnvironment.VIEWFS_S3_MOUNT_PATH;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests Hive tables whose {@code hdfs://} location is resolved by the Hadoop ViewFS overload
 * scheme ({@code ViewDistributedFileSystem}), either to the HDFS fallback or to an {@code s3a://}
 * mount link.
 * <p>
 * Tables behind a plain {@code viewfs://} mount table are covered as well.
 * <p>
 * Without the legacy S3 file system, nothing provides a Hadoop {@code FileSystem} for {@code s3a}
 * unless native S3 is enabled in the catalog. Otherwise ViewFS falls back to
 * {@code org.apache.hadoop.fs.s3a.S3AFileSystem}, which Trino does not ship, and reading tables
 * behind an {@code s3a://} mount link fails with {@code ClassNotFoundException}.
 */
@ProductTest
@RequiresEnvironment(HiveViewFsEnvironment.class)
@TestGroup.HiveViewFs
@TestGroup.ProfileSpecificTests
class TestHiveViewFsMountLinks
{
    @Test
    void testReadTableOnViewFsHdfsFallback(HiveViewFsEnvironment env)
    {
        String tableName = "test_viewfs_hdfs_fallback_" + randomNameSuffix();
        env.executeTrinoUpdate("DROP TABLE IF EXISTS hive.default." + tableName);
        try {
            env.executeTrinoUpdate("CREATE TABLE hive.default." + tableName + " AS SELECT * FROM (VALUES (1, 'a'), (2, 'b'), (3, 'c')) t(id, name)");
            assertThat(env.executeTrino("SELECT id, name FROM hive.default." + tableName))
                    .containsOnly(row(1, "a"), row(2, "b"), row(3, "c"));
        }
        finally {
            env.executeTrinoUpdate("DROP TABLE IF EXISTS hive.default." + tableName);
        }
    }

    @Test
    void testReadTableOnViewFsMountLinkToS3(HiveViewFsEnvironment env)
    {
        String tableName = "test_viewfs_s3_mount_link_" + randomNameSuffix();
        String objectPrefix = BUCKET_PREFIX + "/" + tableName + "/";
        env.executeHiveUpdate("DROP TABLE IF EXISTS default." + tableName);
        env.deleteS3Objects(objectPrefix);
        try {
            // hdfs:// alias that ViewFS resolves to s3a://viewfs-bucket/s3_data/<table>
            env.executeHiveUpdate(
                    """
                    CREATE EXTERNAL TABLE default.%s (id INT, name STRING)
                    ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
                    STORED AS TEXTFILE
                    LOCATION '%s'
                    """.formatted(tableName, env.hdfsLocation(S3_MOUNT_PATH + "/" + tableName)));
            env.putS3Object(objectPrefix + "data.csv", "1,a\n2,b\n3,c\n");

            assertThat(env.executeTrino("SELECT id, name FROM hive.default." + tableName))
                    .containsOnly(row(1, "a"), row(2, "b"), row(3, "c"));
        }
        finally {
            env.executeHiveUpdate("DROP TABLE IF EXISTS default." + tableName);
            env.deleteS3Objects(objectPrefix);
        }
    }

    @Test
    void testReadPartitionedTableOnViewFsMountLinkToS3(HiveViewFsEnvironment env)
    {
        String tableName = "test_viewfs_s3_mount_link_partitioned_" + randomNameSuffix();
        String objectPrefix = BUCKET_PREFIX + "/" + tableName + "/";
        env.executeHiveUpdate("DROP TABLE IF EXISTS default." + tableName);
        env.deleteS3Objects(objectPrefix);
        try {
            env.executeHiveUpdate(
                    """
                    CREATE EXTERNAL TABLE default.%s (id INT, name STRING)
                    PARTITIONED BY (event_date STRING)
                    ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
                    STORED AS TEXTFILE
                    LOCATION '%s'
                    """.formatted(tableName, env.hdfsLocation(S3_MOUNT_PATH + "/" + tableName)));
            env.putS3Object(objectPrefix + "event_date=2026-11-01/data.csv", "1,a\n2,b\n");
            env.putS3Object(objectPrefix + "event_date=2026-11-02/data.csv", "3,c\n");

            env.executeTrinoUpdate("CALL hive.system.sync_partition_metadata('default', '" + tableName + "', 'FULL')");

            assertThat(env.executeTrino("SELECT id, name, event_date FROM hive.default." + tableName))
                    .containsOnly(
                            row(1, "a", "2026-11-01"),
                            row(2, "b", "2026-11-01"),
                            row(3, "c", "2026-11-02"));
        }
        finally {
            env.executeHiveUpdate("DROP TABLE IF EXISTS default." + tableName);
            env.deleteS3Objects(objectPrefix);
        }
    }

    @Test
    void testReadTableOnViewFsSchemeMountLinkToS3(HiveViewFsEnvironment env)
    {
        String tableName = "test_viewfs_scheme_s3_mount_link_" + randomNameSuffix();
        String objectPrefix = BUCKET_PREFIX + "/" + tableName + "/";
        env.executeHiveUpdate("DROP TABLE IF EXISTS default." + tableName);
        env.deleteS3Objects(objectPrefix);
        try {
            // viewfs://cluster/s3_data/<table> resolves to s3a://viewfs-bucket/s3_data/<table>
            env.executeHiveUpdate(
                    """
                    CREATE EXTERNAL TABLE default.%s (id INT, name STRING)
                    ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
                    STORED AS TEXTFILE
                    LOCATION '%s'
                    """.formatted(tableName, env.viewFsLocation(VIEWFS_S3_MOUNT_PATH + "/" + tableName)));
            env.putS3Object(objectPrefix + "data.csv", "1,a\n2,b\n");

            assertThat(env.executeTrino("SELECT id, name FROM hive.default." + tableName))
                    .containsOnly(row(1, "a"), row(2, "b"));
        }
        finally {
            env.executeHiveUpdate("DROP TABLE IF EXISTS default." + tableName);
            env.deleteS3Objects(objectPrefix);
        }
    }

    @Test
    void testReadTableOnViewFsMountLinkToS3WithoutNativeS3(HiveViewFsEnvironment env)
    {
        String tableName = "test_viewfs_s3_mount_link_without_native_s3_" + randomNameSuffix();
        String objectPrefix = BUCKET_PREFIX + "/" + tableName + "/";
        env.executeHiveUpdate("DROP TABLE IF EXISTS default." + tableName);
        env.deleteS3Objects(objectPrefix);
        try {
            env.executeHiveUpdate(
                    """
                    CREATE EXTERNAL TABLE default.%s (id INT, name STRING)
                    ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
                    STORED AS TEXTFILE
                    LOCATION '%s'
                    """.formatted(tableName, env.hdfsLocation(S3_MOUNT_PATH + "/" + tableName)));
            env.putS3Object(objectPrefix + "data.csv", "1,a\n");

            // Without native S3 in the catalog, nothing provides a Hadoop file system for s3a://
            assertThatThrownBy(() -> env.executeTrino("SELECT id, name FROM %s.default.%s".formatted(CATALOG_WITHOUT_NATIVE_S3, tableName)))
                    .hasMessageContaining("Class org.apache.hadoop.fs.s3a.S3AFileSystem not found");
        }
        finally {
            env.executeHiveUpdate("DROP TABLE IF EXISTS default." + tableName);
            env.deleteS3Objects(objectPrefix);
        }
    }

    @Test
    void testCatalogsDoNotShareViewFsMountLinkFileSystems(HiveViewFsEnvironment env)
    {
        String tableName = "test_viewfs_s3_mount_link_two_catalogs_" + randomNameSuffix();
        String objectPrefix = BUCKET_PREFIX + "/" + tableName + "/";
        env.executeHiveUpdate("DROP TABLE IF EXISTS default." + tableName);
        env.deleteS3Objects(objectPrefix);
        try {
            env.executeHiveUpdate(
                    """
                    CREATE EXTERNAL TABLE default.%s (id INT, name STRING)
                    ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
                    STORED AS TEXTFILE
                    LOCATION '%s'
                    """.formatted(tableName, env.hdfsLocation(S3_MOUNT_PATH + "/" + tableName)));
            env.putS3Object(objectPrefix + "data.csv", "1,a\n");

            // Both catalogs read the same mount link as the same user. Each must use its own native S3
            // settings: a file system shared with the first catalog would make the second read succeed.
            assertThat(env.executeTrino("SELECT id, name FROM hive.default." + tableName))
                    .containsOnly(row(1, "a"));
            // The S3 connection error is not part of the query error message, only the listing that failed
            assertThatThrownBy(() -> env.executeTrino("SELECT id, name FROM %s.default.%s".formatted(CATALOG_WITH_UNREACHABLE_S3, tableName)))
                    .hasMessageContaining("Failed to list directory: " + env.hdfsLocation(S3_MOUNT_PATH + "/" + tableName));
            assertThat(env.executeTrino("SELECT id, name FROM hive.default." + tableName))
                    .containsOnly(row(1, "a"));
        }
        finally {
            env.executeHiveUpdate("DROP TABLE IF EXISTS default." + tableName);
            env.deleteS3Objects(objectPrefix);
        }
    }

    @Test
    void testInsertWithStagingIntoTableOnViewFsMountLinkToS3(HiveViewFsEnvironment env)
    {
        String tableName = "test_viewfs_s3_mount_link_insert_with_staging_" + randomNameSuffix();
        String objectPrefix = BUCKET_PREFIX + "/" + tableName + "/";
        env.executeHiveUpdate("DROP TABLE IF EXISTS default." + tableName);
        env.deleteS3Objects(objectPrefix);
        try {
            env.executeHiveUpdate(
                    """
                    CREATE EXTERNAL TABLE default.%s (id INT, name STRING)
                    ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
                    STORED AS TEXTFILE
                    LOCATION '%s'
                    """.formatted(tableName, env.hdfsLocation(S3_MOUNT_PATH + "/" + tableName)));
            env.putS3Object(objectPrefix + "data.csv", "1,a\n");

            // Native ViewFS resolves the target to S3, so temporary staging is skipped automatically
            // and the write goes directly to the table directory without disabling staging for HDFS tables.
            env.executeTrinoUpdate("INSERT INTO hive.default.%s VALUES (2, 'b')".formatted(tableName));

            assertThat(env.executeTrino("SELECT id, name FROM hive.default." + tableName))
                    .containsOnly(row(1, "a"), row(2, "b"));
            Assertions.assertThat(env.listS3Objects(objectPrefix))
                    .hasSizeGreaterThan(1)
                    .noneMatch(key -> key.contains(".hive-staging"));
        }
        finally {
            env.executeHiveUpdate("DROP TABLE IF EXISTS default." + tableName);
            env.deleteS3Objects(objectPrefix);
        }
    }

    @Test
    void testInsertWithStagingDirectoryOnViewFsMountLinkToS3(HiveViewFsEnvironment env)
    {
        String tableName = "test_viewfs_staging_directory_on_s3_" + randomNameSuffix();
        String stagingPrefix = BUCKET_PREFIX + "/" + STAGING_DIRECTORY + "/";
        env.executeTrinoUpdate("DROP TABLE IF EXISTS hive.default." + tableName);
        try {
            // The table is on the HDFS fallback, but the staging directory of this catalog is on the s3a:// mount link
            env.executeTrinoUpdate("CREATE TABLE hive.default.%s (id integer, name varchar)".formatted(tableName));

            // Because the configured staging directory resolves to a different mount point (S3),
            // HDFS falls back to a relative staging directory on the target's HDFS mount point.
            env.executeTrinoUpdate("INSERT INTO %s.default.%s VALUES (1, 'a')".formatted(CATALOG_WITH_STAGING_ON_S3, tableName));

            Assertions.assertThat(env.listS3Objects(stagingPrefix)).isEmpty();
            Assertions.assertThat(env.listHdfsDirectory(env.hdfsWarehouseDirectory() + "/" + tableName + "/.hive-staging")).isEmpty();
            assertThat(env.executeTrino("SELECT id, name FROM hive.default." + tableName))
                    .containsOnly(row(1, "a"));
        }
        finally {
            env.executeTrinoUpdate("DROP TABLE IF EXISTS hive.default." + tableName);
            env.deleteS3Objects(stagingPrefix);
        }
    }

    @Test
    void testCreateTableAsSelectOnViewFsMountLinkToS3(HiveViewFsEnvironment env)
    {
        String tableName = "test_viewfs_s3_mount_link_ctas_" + randomNameSuffix();
        String objectPrefix = BUCKET_PREFIX + "/" + tableName + "/";
        env.executeTrinoUpdate("DROP TABLE IF EXISTS hive.default." + tableName);
        env.deleteS3Objects(objectPrefix);
        try {
            // CREATE TABLE AS SELECT with an external location writes directly to the target directory
            env.executeTrinoUpdate(
                    """
                    CREATE TABLE hive.default.%s
                    WITH (format = 'TEXTFILE', external_location = '%s')
                    AS SELECT * FROM (VALUES (1, 'a'), (2, 'b')) t(id, name)
                    """.formatted(tableName, env.hdfsLocation(S3_MOUNT_PATH + "/" + tableName)));

            assertThat(env.executeTrino("SELECT id, name FROM hive.default." + tableName))
                    .containsOnly(row(1, "a"), row(2, "b"));
            Assertions.assertThat(env.listS3Objects(objectPrefix)).isNotEmpty();
        }
        finally {
            env.executeTrinoUpdate("DROP TABLE IF EXISTS hive.default." + tableName);
            env.deleteS3Objects(objectPrefix);
        }
    }
}
