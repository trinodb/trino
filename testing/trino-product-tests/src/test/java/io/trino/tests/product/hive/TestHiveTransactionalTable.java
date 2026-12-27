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

import com.google.common.collect.ImmutableList;
import io.trino.testing.containers.HdfsClient;
import io.trino.testing.containers.environment.ProductTest;
import io.trino.testing.containers.environment.RequiresEnvironment;
import io.trino.testing.containers.environment.Row;
import io.trino.testing.services.junit.Flaky;
import io.trino.tests.product.TestGroup;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.net.URI;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.regex.Pattern;

import static io.trino.testing.TestingNames.randomNameSuffix;
import static io.trino.testing.containers.environment.QueryResultAssert.assertThat;
import static io.trino.testing.containers.environment.Row.row;
import static io.trino.tests.product.hive.BucketingType.BUCKETED_DEFAULT;
import static io.trino.tests.product.hive.BucketingType.BUCKETED_V1;
import static io.trino.tests.product.hive.BucketingType.NONE;
import static io.trino.tests.product.hive.TransactionalTableType.ACID;
import static io.trino.tests.product.hive.TransactionalTableType.INSERT_ONLY;
import static io.trino.tests.product.utils.HadoopTestUtils.RETRYABLE_FAILURES_ISSUES;
import static io.trino.tests.product.utils.HadoopTestUtils.RETRYABLE_FAILURES_MATCH;
import static java.lang.String.format;
import static java.util.Locale.ENGLISH;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.stream.Collectors.joining;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Smoke tests for Hive ACID and insert-only transactional table interoperability.
 */
@ProductTest
@RequiresEnvironment(HiveTransactionalEnvironment.class)
@TestGroup.HiveTransactional
class TestHiveTransactionalTable
{
    private static final int TEST_TIMEOUT = 15 * 60 * 1000;
    private static final Pattern ORIGINAL_FILE_MATCHER = Pattern.compile(".*/\\d+_\\d+(_[^/]+)?$");

    @Test
    @Timeout(value = TEST_TIMEOUT, unit = MILLISECONDS)
    void testReadFullAcidPartitionedBucketed(HiveTransactionalEnvironment env)
    {
        String tableName = "test_read_full_acid_part_bucketed_" + randomNameSuffix();
        try {
            env.executeHiveUpdate("CREATE TABLE " + tableName + " (col INT, fcol INT) " +
                    "PARTITIONED BY (part_col INT) " +
                    BUCKETED_DEFAULT.getHiveClustering("fcol", 4) + " " +
                    "STORED AS ORC " +
                    hiveTableProperties(ACID, BUCKETED_DEFAULT));

            env.executeHiveUpdate("INSERT OVERWRITE TABLE " + tableName + " PARTITION (part_col=2) VALUES (21, 1), (22, 2), (24, 4)");
            env.executeHiveUpdate("DELETE FROM " + tableName + " WHERE fcol = 4");
            env.executeHiveUpdate("INSERT INTO TABLE " + tableName + " PARTITION (part_col=2) VALUES (20, 3)");

            String selectSql = "SELECT col, fcol FROM " + tableName + " ORDER BY col";
            assertThat(env.executeTrino(selectSql)).containsExactlyInOrder(row(20, 3), row(21, 1), row(22, 2));

            env.compactTableAndWait("minor", tableName, Duration.ofMinutes(6));
            assertThat(env.executeTrino(selectSql)).containsExactlyInOrder(row(20, 3), row(21, 1), row(22, 2));

            env.executeHiveUpdate("DELETE FROM " + tableName + " WHERE fcol = 2");
            env.executeHiveUpdate("UPDATE " + tableName + " SET col = 23 WHERE fcol = 1 AND part_col = 2");
            assertThat(env.executeTrino(selectSql)).containsExactlyInOrder(row(20, 3), row(23, 1));

            env.compactTableAndWait("major", tableName, Duration.ofMinutes(6));
            assertThat(env.executeTrino(selectSql)).containsExactlyInOrder(row(20, 3), row(23, 1));
        }
        finally {
            env.executeHiveUpdate("DROP TABLE IF EXISTS " + tableName);
        }
    }

    @Test
    @Timeout(value = TEST_TIMEOUT, unit = MILLISECONDS)
    void testReadFullAcidBucketedV1(HiveTransactionalEnvironment env)
    {
        String tableName = "test_read_full_acid_bucketed_v1_" + randomNameSuffix();
        try {
            env.executeHiveUpdate("CREATE TABLE " + tableName + " (col INT, fcol INT) " +
                    BUCKETED_V1.getHiveClustering("fcol", 4) + " " +
                    "STORED AS ORC " +
                    hiveTableProperties(ACID, BUCKETED_V1));
            env.executeHiveUpdate("INSERT OVERWRITE TABLE " + tableName + " VALUES (21, 1), (22, 2), (24, 4)");
            assertThatThrownBy(() -> env.executeTrino("SELECT col, fcol FROM " + tableName))
                    .hasStackTraceContaining("Hive table is corrupt");
        }
        finally {
            env.executeHiveUpdate("DROP TABLE IF EXISTS " + tableName);
        }
    }

    @Test
    @Timeout(value = TEST_TIMEOUT, unit = MILLISECONDS)
    void testReadInsertOnlyTextfile(HiveTransactionalEnvironment env)
    {
        String tableName = "test_insert_only_textfile_" + randomNameSuffix();
        try {
            env.executeHiveUpdate("CREATE TABLE " + tableName + " (col INT) " +
                    "ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe' " +
                    "WITH SERDEPROPERTIES ('field.delim'=',', 'line.delim'='\\n', 'serialization.format'=',') " +
                    "STORED AS INPUTFORMAT 'org.apache.hadoop.mapred.TextInputFormat' " +
                    "OUTPUTFORMAT 'org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat' " +
                    hiveTableProperties(INSERT_ONLY, NONE));

            env.executeHiveUpdate("INSERT OVERWRITE TABLE " + tableName + " SELECT 1");
            assertThat(env.executeTrino("SELECT col FROM " + tableName)).containsOnly(row(1));

            env.executeHiveUpdate("INSERT INTO TABLE " + tableName + " SELECT 2");
            assertThat(env.executeTrino("SELECT col FROM " + tableName + " ORDER BY col"))
                    .containsExactlyInOrder(row(1), row(2));
            assertThat(env.executeTrino("SELECT col FROM " + tableName + " WHERE col = 2"))
                    .containsOnly(row(2));

            String tableLocation = URI.create((String) env.executeTrino("SELECT DISTINCT regexp_replace(\"$path\", '/(base|delta)_[^/]*/[^/]*$', '') FROM " + tableName).getOnlyValue()).getPath();
            HdfsClient hdfsClient = env.createHdfsClient();
            assertThat(hdfsClient.listDirectory(tableLocation))
                    .as("Expected base and delta directories in " + tableLocation)
                    .anyMatch(entry -> entry.startsWith("base_"))
                    .anyMatch(entry -> entry.startsWith("delta_"));

            env.executeHiveUpdate("INSERT OVERWRITE TABLE " + tableName + " SELECT 3");
            assertThat(env.executeTrino("SELECT col FROM " + tableName)).containsOnly(row(3));
        }
        finally {
            env.executeHiveUpdate("DROP TABLE IF EXISTS " + tableName);
        }
    }

    @Test
    @Timeout(value = TEST_TIMEOUT, unit = MILLISECONDS)
    void testCorrectSelectCountStarAfterMixedEngineDelete(HiveTransactionalEnvironment env)
    {
        String hiveInsertedTable = "test_count_star_hive_trino_" + randomNameSuffix();
        String trinoInsertedTable = "test_count_star_trino_hive_" + randomNameSuffix();
        try {
            env.executeHiveUpdate("CREATE TABLE %s (col1 INT, col2 BIGINT) PARTITIONED BY (col3 STRING) STORED AS ORC TBLPROPERTIES ('transactional'='true')".formatted(hiveInsertedTable));
            env.executeHiveUpdate("INSERT INTO %s VALUES (1, 100, 'a'), (2, 200, 'b'), (3, 300, 'c')".formatted(hiveInsertedTable));
            env.executeTrinoUpdate("DELETE FROM %s WHERE col2 = 200".formatted(hiveInsertedTable));
            verifySelectForTrinoAndHive(env, "SELECT COUNT(*) FROM " + hiveInsertedTable, row(2L));

            env.executeHiveUpdate("CREATE TABLE %s (col1 INT, col2 BIGINT) PARTITIONED BY (col3 STRING) STORED AS ORC TBLPROPERTIES ('transactional'='true')".formatted(trinoInsertedTable));
            env.executeTrinoUpdate("INSERT INTO %s VALUES (1, 100, 'a'), (2, 200, 'b'), (3, 300, 'c')".formatted(trinoInsertedTable));
            env.executeHiveUpdate("DELETE FROM %s WHERE col2 = 200".formatted(trinoInsertedTable));
            verifySelectForTrinoAndHive(env, "SELECT COUNT(*) FROM " + trinoInsertedTable, row(2L));
        }
        finally {
            env.executeHiveUpdate("DROP TABLE IF EXISTS " + hiveInsertedTable);
            env.executeHiveUpdate("DROP TABLE IF EXISTS " + trinoInsertedTable);
        }
    }

    @Test
    @Timeout(value = TEST_TIMEOUT, unit = MILLISECONDS)
    void testReadAndWriteInsertOnly(HiveTransactionalEnvironment env)
    {
        String tableName = "test_insert_only_" + randomNameSuffix();
        try {
            env.executeHiveUpdate("CREATE TABLE " + tableName + " (col INT) " +
                    "PARTITIONED BY (part_col INT) " +
                    "STORED AS ORC " +
                    hiveTableProperties(INSERT_ONLY, NONE));

            env.executeHiveUpdate("INSERT INTO TABLE " + tableName + " PARTITION (part_col=2) VALUES (1)");
            env.executeTrinoUpdate("INSERT INTO hive.default." + tableName + " (col, part_col) VALUES (2, 2)");
            verifySelectForTrinoAndHive(env, "SELECT col FROM " + tableName + " WHERE part_col = 2", row(1), row(2));

            // Insert-only transactional tables reject UPDATE and row-level DELETE
            assertThatThrownBy(() -> env.executeTrinoUpdate("UPDATE hive.default." + tableName + " SET col = 99 WHERE col = 1"))
                    .hasMessageContaining("Modifying Hive table rows is only supported for transactional tables");
            assertThatThrownBy(() -> env.executeTrinoUpdate("DELETE FROM hive.default." + tableName + " WHERE col = 1"))
                    .hasMessageContaining("Modifying Hive table rows is only supported for transactional tables");
            verifySelectForTrinoAndHive(env, "SELECT col FROM " + tableName + " WHERE part_col = 2", row(1), row(2));

            env.executeHiveUpdate("INSERT OVERWRITE TABLE " + tableName + " PARTITION (part_col=2) VALUES (3)");
            assertThat(env.executeTrino("SELECT col FROM " + tableName + " WHERE part_col = 2"))
                    .containsOnly(row(3));

            String bucketedTable = "test_insert_only_bucketed_" + randomNameSuffix();
            env.executeHiveUpdate("CREATE TABLE " + bucketedTable + " (col INT, fcol INT) " +
                    BUCKETED_DEFAULT.getHiveClustering("fcol", 4) + " " +
                    "STORED AS ORC " +
                    hiveTableProperties(INSERT_ONLY, BUCKETED_DEFAULT));
            try {
                env.executeTrinoUpdate("INSERT INTO hive.default." + bucketedTable + " VALUES (10, 1), (20, 2)");
                verifySelectForTrinoAndHive(env, "SELECT col, fcol FROM " + bucketedTable, row(10, 1), row(20, 2));
            }
            finally {
                env.executeHiveUpdate("DROP TABLE IF EXISTS " + bucketedTable);
            }

            // Parquet insert-only table converted from a non-transactional table with original files
            String parquetInsertOnlyTable = "test_insert_only_parquet_" + randomNameSuffix();
            env.executeHiveUpdate("CREATE TABLE " + parquetInsertOnlyTable + " (col INT, val STRING) STORED AS PARQUET TBLPROPERTIES ('transactional'='false')");
            try {
                env.executeHiveUpdate("INSERT INTO TABLE " + parquetInsertOnlyTable + " VALUES (1, 'orig')");
                env.executeHiveUpdate("ALTER TABLE " + parquetInsertOnlyTable + " SET " + hiveTableProperties(INSERT_ONLY, NONE));
                env.executeTrinoUpdate("INSERT INTO hive.default." + parquetInsertOnlyTable + " VALUES (2, 'trino')");
                verifySelectForTrinoAndHive(env, "SELECT col, val FROM " + parquetInsertOnlyTable, row(1, "orig"), row(2, "trino"));
            }
            finally {
                env.executeHiveUpdate("DROP TABLE IF EXISTS " + parquetInsertOnlyTable);
            }
        }
        finally {
            env.executeHiveUpdate("DROP TABLE IF EXISTS " + tableName);
        }
    }

    @Test
    @Timeout(value = TEST_TIMEOUT, unit = MILLISECONDS)
    void testReadFullAcidWithOriginalFiles(HiveTransactionalEnvironment env)
    {
        String tableName = "test_full_acid_original_files_" + randomNameSuffix();
        try {
            env.executeHiveUpdate("CREATE TABLE " + tableName + " (col INT, fcol INT) " +
                    "PARTITIONED BY (part_col INT) " +
                    BUCKETED_DEFAULT.getHiveClustering("fcol", 4) + " " +
                    "STORED AS ORC " +
                    "TBLPROPERTIES ('transactional'='false')");

            env.executeHiveUpdate("INSERT INTO TABLE " + tableName + " PARTITION (part_col=2) VALUES (21, 1), (22, 2)");
            assertThat(env.executeTrino("SELECT \"$path\" FROM " + tableName + " WHERE col = 21").column(1))
                    .isNotEmpty()
                    .allSatisfy(path -> assertThat((String) path).matches(ORIGINAL_FILE_MATCHER));

            env.executeHiveUpdate("ALTER TABLE " + tableName + " SET " + hiveTableProperties(ACID, BUCKETED_DEFAULT));
            assertThat(env.executeTrino("SELECT col, fcol FROM " + tableName)).containsOnly(row(21, 1), row(22, 2));

            env.executeHiveUpdate("INSERT INTO TABLE " + tableName + " PARTITION (part_col=2) VALUES (20, 3)");
            env.executeTrinoUpdate("DELETE FROM " + tableName + " WHERE fcol = 2");
            env.executeHiveUpdate("UPDATE " + tableName + " SET col = 23 WHERE fcol = 1 AND part_col = 2");
            verifySelectForTrinoAndHive(env, "SELECT col, fcol FROM " + tableName, row(20, 3), row(23, 1));
        }
        finally {
            env.executeHiveUpdate("DROP TABLE IF EXISTS " + tableName);
        }
    }

    @Test
    @Timeout(value = TEST_TIMEOUT, unit = MILLISECONDS)
    @Flaky(issue = RETRYABLE_FAILURES_ISSUES, match = RETRYABLE_FAILURES_MATCH)
    void testInsertDeleteUpdateWithTrinoAndHive(HiveTransactionalEnvironment env)
    {
        String tableName = "test_update_insert_delete_trino_hive_" + randomNameSuffix();
        try {
            env.executeTrinoUpdate(format("CREATE TABLE %s (col1 TINYINT, col2 INT, col3 BIGINT, col4 INT, col5 TINYINT) WITH (transactional = true)", tableName));

            env.executeTrinoUpdate(format("INSERT INTO %s (col1, col2, col3, col4, col5) VALUES (1, 2, 3, 4, 5), (21, 22, 23, 24, 25)", tableName));
            verifySelectForTrinoAndHive(env, "SELECT * FROM " + tableName, row((byte) 1, 2, 3L, 4, (byte) 5), row((byte) 21, 22, 23L, 24, (byte) 25));

            env.executeTrinoUpdate(format("UPDATE %s SET col5 = col4, col1 = col3, col3 = col2, col4 = col5, col2 = col1 WHERE col1 = 21", tableName));
            verifySelectForTrinoAndHive(env, "SELECT * FROM " + tableName, row((byte) 1, 2, 3L, 4, (byte) 5), row((byte) 23, 21, 22L, 25, (byte) 24));

            env.executeHiveUpdate(format("INSERT INTO %s (col1, col2, col3, col4, col5) VALUES (31, 32, 33, 34, 35)", tableName));
            env.executeTrinoUpdate(format("DELETE FROM %s WHERE col1 = 23", tableName));
            env.executeHiveUpdate(format("UPDATE %s SET col5 = col4, col1 = col3, col3 = col2, col4 = col5, col2 = col1 WHERE col1 = 31", tableName));
            env.executeHiveUpdate(format("DELETE FROM %s WHERE col5 = 5", tableName));
            verifySelectForTrinoAndHive(env, "SELECT * FROM " + tableName, row((byte) 33, 31, 32L, 35, (byte) 34));

            env.compactTableAndWait("major", tableName, Duration.ofMinutes(6));
            env.executeTrinoUpdate(format("UPDATE %s SET col2 = 99 WHERE col1 = 33", tableName));
            verifySelectForTrinoAndHive(env, "SELECT * FROM " + tableName, row((byte) 33, 99, 32L, 35, (byte) 34));

            // Partitioned and bucketed ACID table created and updated by Trino, including moving a row across partition and bucket
            String partBucketedTable = "test_acid_part_bucketed_trino_" + randomNameSuffix();
            env.executeTrinoUpdate(format(
                    "CREATE TABLE %s (col1 INT, col2 INT, part_col INT) " +
                            "WITH (transactional = true, partitioned_by = ARRAY['part_col'], bucketed_by = ARRAY['col1'], bucket_count = 4)",
                    partBucketedTable));
            try {
                env.executeTrinoUpdate(format("INSERT INTO %s VALUES (1, 10, 100), (2, 20, 100), (3, 30, 200)", partBucketedTable));
                env.executeTrinoUpdate(format("UPDATE %s SET col2 = 25 WHERE col1 = 2", partBucketedTable));
                env.executeTrinoUpdate(format("UPDATE %s SET col1 = 5, part_col = 200 WHERE col1 = 2", partBucketedTable));
                env.executeTrinoUpdate(format("DELETE FROM %s WHERE col1 = 1", partBucketedTable));
                verifySelectForTrinoAndHive(env, "SELECT col1, col2, part_col FROM " + partBucketedTable, row(5, 25, 200), row(3, 30, 200));
            }
            finally {
                env.executeHiveUpdate("DROP TABLE IF EXISTS " + partBucketedTable);
            }
        }
        finally {
            env.executeHiveUpdate("DROP TABLE IF EXISTS " + tableName);
        }
    }

    @Test
    @Timeout(value = TEST_TIMEOUT, unit = MILLISECONDS)
    void testDoubleUpdateAndThenReadFromHive(HiveTransactionalEnvironment env)
    {
        String tableName = "test_double_update_" + randomNameSuffix();
        try {
            env.executeTrinoUpdate("CREATE TABLE %s (column1 INT, column2 VARCHAR) WITH (transactional = true)".formatted(tableName));
            env.executeTrinoUpdate("INSERT INTO %s VALUES (1, 'x')".formatted(tableName));
            env.executeTrinoUpdate("INSERT INTO %s VALUES (2, 'y')".formatted(tableName));
            env.executeTrinoUpdate("UPDATE %s SET column2 = 'xy1'".formatted(tableName));
            env.executeTrinoUpdate("UPDATE %s SET column2 = 'xy2'".formatted(tableName));
            verifySelectForTrinoAndHive(env, "SELECT * FROM " + tableName, row(1, "xy2"), row(2, "xy2"));
        }
        finally {
            env.executeHiveUpdate("DROP TABLE IF EXISTS " + tableName);
        }
    }

    @Test
    @Timeout(value = TEST_TIMEOUT, unit = MILLISECONDS)
    void testFailedInsertIsNotCommitted(HiveTransactionalEnvironment env)
    {
        String tableName = "failed_insert_" + randomNameSuffix();
        try {
            env.executeTrinoUpdate("CREATE TABLE %s (column1 INT, column2 BIGINT) WITH (transactional = true)".formatted(tableName));
            env.executeTrinoUpdate("INSERT INTO %s VALUES (11, 100)".formatted(tableName));

            String tableLocation = URI.create((String) env.executeTrino("SELECT DISTINCT regexp_replace(\"$path\", '/delta_[^/]*/[^/]*$', '') FROM " + tableName).getOnlyValue()).getPath();
            String blockedVersionFile = tableLocation + "/delta_0000002_0000002_0000/_orc_acid_version";
            HdfsClient hdfsClient = env.createHdfsClient();
            hdfsClient.createDirectory(blockedVersionFile);
            try {
                assertThatThrownBy(() -> env.executeTrinoUpdate("INSERT INTO %s VALUES (22, 200)".formatted(tableName)))
                        .hasMessageContaining("Exception writing _orc_acid_version file for delta directory");
            }
            finally {
                hdfsClient.delete(blockedVersionFile);
            }

            verifySelectForTrinoAndHive(env, "SELECT * FROM " + tableName, row(11, 100L));
        }
        finally {
            env.executeHiveUpdate("DROP TABLE IF EXISTS " + tableName);
        }
    }

    @Test
    @Timeout(value = TEST_TIMEOUT, unit = MILLISECONDS)
    void testDeleteWithMultipleOriginalFiles(HiveTransactionalEnvironment env)
    {
        String tableName = "test_delete_with_original_files_" + randomNameSuffix();
        try {
            env.executeTrinoInSession(session -> {
                // These properties force CTAS to write more than one original file directly under the table location
                session.executeUpdate("SET SESSION scale_writers = true");
                session.executeUpdate("SET SESSION writer_scaling_min_data_processed = '4kB'");
                session.executeUpdate("SET SESSION task_scale_writers_enabled = false");
                session.executeUpdate("SET SESSION task_min_writer_count = 2");
                session.executeUpdate("CREATE TABLE %s WITH (transactional = true) AS SELECT * FROM tpch.sf1.orders LIMIT 100000".formatted(tableName));
            });

            assertThat(env.executeTrino("SELECT DISTINCT \"$path\" FROM " + tableName).rows()).hasSizeGreaterThanOrEqualTo(2);
            assertThat(env.executeTrino("SELECT DISTINCT regexp_replace(\"$path\", '/[^/]*$', '') FROM " + tableName).column(1))
                    .allSatisfy(path -> assertThat(path.toString()).endsWith(tableName.toLowerCase(ENGLISH)));

            env.executeTrinoUpdate("DELETE FROM " + tableName);
            verifySelectForTrinoAndHive(env, "SELECT COUNT(*) FROM " + tableName, row(0L));
        }
        finally {
            env.executeHiveUpdate("DROP TABLE IF EXISTS " + tableName);
        }
    }

    @Test
    @Timeout(value = TEST_TIMEOUT, unit = MILLISECONDS)
    void testInsertWithMultipleWritersPerPartition(HiveTransactionalEnvironment env)
    {
        String tableName = "test_multi_writer_part_acid_" + randomNameSuffix();
        try {
            env.executeTrinoUpdate(
                    """
                    CREATE TABLE %s
                    WITH (format = 'ORC', transactional = true, partitioned_by = ARRAY['orderpriority'])
                    AS SELECT orderkey, orderstatus, totalprice, orderdate, clerk, shippriority, "comment", custkey, orderpriority
                    FROM tpch.sf1.orders LIMIT 0
                    """.formatted(tableName));

            env.executeTrinoInSession(session -> {
                session.executeUpdate("SET SESSION scale_writers = true");
                session.executeUpdate("SET SESSION writer_scaling_min_data_processed = '4kB'");
                session.executeUpdate("SET SESSION task_scale_writers_enabled = false");
                session.executeUpdate("SET SESSION task_min_writer_count = 4");
                session.executeUpdate("SET SESSION task_max_writer_count = 4");
                session.executeUpdate("SET SESSION hive.target_max_file_size = '1MB'");
                session.executeUpdate(
                        """
                        INSERT INTO %s
                        SELECT orderkey, orderstatus, totalprice, orderdate, clerk, shippriority, "comment", custkey, orderpriority
                        FROM tpch.sf1.orders LIMIT 100000
                        """.formatted(tableName));
            });

            assertThat(env.executeTrino("SELECT count(*) FROM " + tableName)).containsOnly(row(100000L));
            assertThat(env.executeTrino("SELECT DISTINCT \"$path\" FROM " + tableName).rows()).hasSize(5);

            long expectedRemaining = (long) env.executeTrino("SELECT count(*) FROM %s WHERE (orderkey %% 2) <> 0".formatted(tableName)).getOnlyValue();
            assertThat(expectedRemaining).isGreaterThan(0L).isLessThan(100000L);
            env.executeTrinoUpdate("DELETE FROM %s WHERE (orderkey %% 2) = 0".formatted(tableName));
            assertThat(env.executeTrino("SELECT count(*) FROM %s WHERE (orderkey %% 2) = 0".formatted(tableName))).containsOnly(row(0L));

            verifySelectForTrinoAndHive(env, "SELECT count(*) FROM " + tableName, row(expectedRemaining));
        }
        finally {
            env.executeHiveUpdate("DROP TABLE IF EXISTS " + tableName);
        }
    }

    @Test
    @Timeout(value = TEST_TIMEOUT, unit = MILLISECONDS)
    void testDeleteAfterMajorCompaction(HiveTransactionalEnvironment env)
    {
        String tableName = "test_delete_after_major_compaction_" + randomNameSuffix();
        try {
            env.executeTrinoUpdate("CREATE TABLE %s WITH (transactional = true) AS SELECT * FROM tpch.tiny.nation".formatted(tableName));
            env.compactTableAndWait("major", tableName, Duration.ofMinutes(3));
            List<String> compactedPaths = env.executeTrino("SELECT DISTINCT \"$path\" FROM " + tableName).rows().stream()
                    .map(row -> (String) row.get(0))
                    .toList();
            assertThat(compactedPaths)
                    .isNotEmpty()
                    .allMatch(path -> path.contains("/base_"));
            env.executeTrinoUpdate("DELETE FROM " + tableName);
            verifySelectForTrinoAndHive(env, "SELECT COUNT(*) FROM " + tableName, row(0L));
        }
        finally {
            env.executeHiveUpdate("DROP TABLE IF EXISTS " + tableName);
        }
    }

    @Test
    @Timeout(value = TEST_TIMEOUT, unit = MILLISECONDS)
    void testDeleteOverManySplits(HiveTransactionalEnvironment env)
    {
        String tableName = "test_delete_many_splits_" + randomNameSuffix();
        try {
            env.executeTrinoInSession(session -> {
                // Force multiple ORC stripes during CTAS so DELETE processes rows across many splits
                session.executeUpdate("SET SESSION hive.orc_optimized_writer_min_stripe_size = '1kB'");
                session.executeUpdate("SET SESSION hive.orc_optimized_writer_max_stripe_size = '64kB'");
                session.executeUpdate("SET SESSION hive.orc_optimized_writer_max_stripe_rows = 1000");
                session.executeUpdate("CREATE TABLE %s WITH (transactional = true) AS SELECT * FROM tpch.tiny.orders".formatted(tableName));
            });
            env.executeTrinoInSession(session -> {
                session.executeUpdate("SET SESSION hive.max_split_size = '1kB'");
                session.executeUpdate("DELETE FROM %s WHERE clerk = 'Clerk#000000951'".formatted(tableName));
            });

            long expectedRemaining = (long) env.executeTrino("SELECT COUNT(*) FROM tpch.tiny.orders WHERE clerk <> 'Clerk#000000951'").getOnlyValue();
            assertThat(expectedRemaining).isGreaterThan(0L).isLessThan(15000L);
            verifySelectForTrinoAndHive(env, "SELECT COUNT(*) FROM %s WHERE clerk = 'Clerk#000000951'".formatted(tableName), row(0L));
            verifySelectForTrinoAndHive(env, "SELECT COUNT(*) FROM " + tableName, row(expectedRemaining));
        }
        finally {
            env.executeHiveUpdate("DROP TABLE IF EXISTS " + tableName);
        }
    }

    @Test
    @Timeout(value = TEST_TIMEOUT, unit = MILLISECONDS)
    void testReadAfterMultiInsertAndDelete(HiveTransactionalEnvironment env)
    {
        // Regression test for HIVE-16832: multi-insert encodes non-zero statementId inside ORC bucketId
        // while originalTransactionId and rowId can match across rows.
        String tableName = "partitioned_multi_insert_" + randomNameSuffix();
        String dataTableName = "tmp_data_table_" + randomNameSuffix();
        try {
            env.executeTrinoUpdate(format(
                    "CREATE TABLE %s (a int, b int, c varchar(5)) WITH " +
                            "(transactional = true, partitioned_by = ARRAY['c'], bucketed_by = ARRAY['a'], bucket_count = 2)",
                    tableName));
            env.executeTrinoUpdate(format("CREATE TABLE %s (x int)", dataTableName));
            env.executeTrinoUpdate(format("INSERT INTO %s VALUES 1", dataTableName));

            env.executeHiveUpdate(format(
                    "FROM %s INSERT INTO %s partition(c) SELECT 0, 0, 'c' || x INSERT INTO %2$s partition(c='c1') SELECT 0, 1",
                    dataTableName,
                    tableName));
            env.executeHiveUpdate(format("DELETE FROM %s WHERE b = 1", tableName));
            verifySelectForTrinoAndHive(env, "SELECT * FROM " + tableName, row(0, 0, "c1"));
        }
        finally {
            env.executeHiveUpdate("DROP TABLE IF EXISTS " + tableName);
            env.executeHiveUpdate("DROP TABLE IF EXISTS " + dataTableName);
        }
    }

    @Test
    @Timeout(value = TEST_TIMEOUT, unit = MILLISECONDS)
    void testDeleteRowsWrittenByHiveMerge(HiveTransactionalEnvironment env)
            throws SQLException
    {
        String tableName = "test_delete_rows_written_by_hive_merge_" + randomNameSuffix();
        try {
            // TODO: also test an unbucketed table and several buckets. The table has one bucket because Trino can lose deletes in
            //  the others until https://github.com/trinodb/trino/pull/33134 and https://github.com/trinodb/trino/pull/33135
            env.executeHiveUpdate("CREATE TABLE " + tableName + " (id INT, writer STRING) " +
                    BUCKETED_DEFAULT.getHiveClustering("id", 1) + " " +
                    "STORED AS ORC " +
                    hiveTableProperties(ACID, BUCKETED_DEFAULT));
            env.executeHiveUpdate("INSERT INTO " + tableName + " VALUES (1, 'insert'), (2, 'insert'), (3, 'insert')");

            // Hive writes the updated and the inserted rows as two statements of one transaction, and each statement
            // numbers its rows from zero. Hive returns deleted rows again if the delete file mixes the statements.
            try (Connection connection = env.createHiveConnection();
                    Statement statement = connection.createStatement()) {
                // Hive 3.1 fails with a NullPointerException when it runs this MERGE as a map join
                statement.execute("SET hive.auto.convert.join=false");
                statement.executeUpdate(
                        """
                        MERGE INTO %s t
                        USING (SELECT explode(array(1, 2, 4, 5)) AS id) s
                        ON t.id = s.id
                        WHEN MATCHED THEN UPDATE SET writer = 'merge'
                        WHEN NOT MATCHED THEN INSERT VALUES (s.id, 'merge')
                        """.formatted(tableName));
            }
            // each statement wrote two rows to the same bucket of its own directory
            assertThat(env.executeTrino("SELECT regexp_extract(\"$path\", '[^/]+/[^/]+$'), count(*) FROM %s WHERE writer = 'merge' GROUP BY 1".formatted(tableName))).containsOnly(
                    row("delta_0000002_0000002_0000/bucket_00000", 2L),
                    row("delta_0000002_0000002_0001/bucket_00000", 2L));

            env.executeTrinoUpdate("DELETE FROM %s WHERE writer = 'merge'".formatted(tableName));
            verifySelectForTrinoAndHive(env, "SELECT * FROM " + tableName, row(3, "insert"));

            env.compactTableAndWait("major", tableName, Duration.ofMinutes(6));
            verifySelectForTrinoAndHive(env, "SELECT * FROM " + tableName, row(3, "insert"));
            assertThat((String) env.executeTrino("SELECT \"$path\" FROM " + tableName).getOnlyValue()).contains("/base_");
        }
        finally {
            env.executeHiveUpdate("DROP TABLE IF EXISTS " + tableName);
        }
    }

    @Test
    @Timeout(value = TEST_TIMEOUT, unit = MILLISECONDS)
    void testInsertRowIdCorrectness(HiveTransactionalEnvironment env)
    {
        String tableName = "test_insert_row_id_correctness_" + randomNameSuffix();
        try {
            // We use tpch.tiny.supplier because it is the smallest table that
            // is written as multiple pages by the ORC writer. If it stops
            // being split into pages, this test won't detect issues arising
            // from row numbering across pages, which is its original purpose.
            env.executeTrinoUpdate(format(
                    "CREATE TABLE %s (" +
                            "  suppkey bigint," +
                            "  name varchar(25)," +
                            "  address varchar(40)," +
                            "  nationkey bigint," +
                            "  phone varchar(15)," +
                            "  acctbal double," +
                            "  comment varchar(101))" +
                            " WITH (transactional = true)",
                    tableName));
            env.executeTrinoUpdate(format("INSERT INTO %s SELECT * FROM tpch.tiny.supplier", tableName));

            int supplierRows = 100;
            verifySelectForTrinoAndHive(env, "SELECT count(*) FROM " + tableName, row((long) supplierRows));

            String queryTarget = format(" FROM %s WHERE suppkey = 10", tableName);
            assertThat(env.executeTrino("SELECT count(*)" + queryTarget)).containsOnly(row(1L));
            assertThat(env.executeTrino("DELETE" + queryTarget)).containsOnly(row(1L));
            verifySelectForTrinoAndHive(env, "SELECT count(*) FROM " + tableName, row((long) (supplierRows - 1)));
        }
        finally {
            env.executeHiveUpdate("DROP TABLE IF EXISTS " + tableName);
        }
    }

    @Test
    @Timeout(value = TEST_TIMEOUT, unit = MILLISECONDS)
    void testVerifyEnvironmentHiveTransactionalByDefault(HiveTransactionalEnvironment env)
            throws SQLException
    {
        String tableName = "test_hive_transactional_by_default_" + randomNameSuffix();
        env.executeHiveUpdate("CREATE TABLE default." + tableName + "(a bigint) STORED AS ORC");
        try {
            assertThat(getTableProperty(env, "default." + tableName, "transactional"))
                    .contains("true");
        }
        finally {
            env.executeHiveUpdate("DROP TABLE IF EXISTS default." + tableName);
        }
    }

    private static Optional<String> getTableProperty(HiveTransactionalEnvironment env, String tableName, String propertyName)
            throws SQLException
    {
        try (Connection connection = env.createHiveConnection();
                Statement statement = connection.createStatement();
                ResultSet resultSet = statement.executeQuery("SHOW TBLPROPERTIES " + tableName)) {
            while (resultSet.next()) {
                if (propertyName.equals(resultSet.getString("prpt_name"))) {
                    return Optional.of(resultSet.getString("prpt_value"));
                }
            }
        }
        return Optional.empty();
    }

    private static void verifySelectForTrinoAndHive(HiveTransactionalEnvironment env, String query, Row... expectedRows)
    {
        assertThat(env.executeTrino(query)).containsOnly(expectedRows);
        assertThat(env.executeHive(query)).containsOnly(expectedRows);
    }

    private static String hiveTableProperties(TransactionalTableType transactionalTableType, BucketingType bucketingType)
    {
        ImmutableList.Builder<String> tableProperties = ImmutableList.builder();
        tableProperties.addAll(transactionalTableType.getHiveTableProperties());
        tableProperties.addAll(bucketingType.getHiveTableProperties());
        tableProperties.add("'NO_AUTO_COMPACTION'='true'");
        return tableProperties.build().stream().collect(joining(",", "TBLPROPERTIES (", ")"));
    }
}
