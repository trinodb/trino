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
import io.trino.testing.containers.environment.Row;
import io.trino.testing.services.junit.Flaky;
import io.trino.tests.product.TestGroup;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static io.trino.testing.TestingNames.randomNameSuffix;
import static io.trino.testing.containers.environment.QueryResultAssert.assertThat;
import static io.trino.testing.containers.environment.Row.row;
import static io.trino.tests.product.hive.BucketingType.BUCKETED_DEFAULT;
import static io.trino.tests.product.hive.BucketingType.NONE;
import static io.trino.tests.product.hive.TransactionalTableType.ACID;
import static io.trino.tests.product.hive.TransactionalTableType.INSERT_ONLY;
import static io.trino.tests.product.utils.HadoopTestUtils.RETRYABLE_FAILURES_ISSUES;
import static io.trino.tests.product.utils.HadoopTestUtils.RETRYABLE_FAILURES_MATCH;
import static java.lang.String.format;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.stream.Collectors.joining;
import static org.assertj.core.api.Assertions.assertThat;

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
            assertThat(env.executeTrino("SELECT col FROM " + tableName + " WHERE part_col = 2 ORDER BY col"))
                    .containsExactlyInOrder(row(1), row(2));
            assertThat(env.executeHive("SELECT col FROM " + tableName + " WHERE part_col = 2 ORDER BY col"))
                    .containsExactlyInOrder(row(1), row(2));

            env.executeHiveUpdate("INSERT OVERWRITE TABLE " + tableName + " PARTITION (part_col=2) VALUES (3)");
            assertThat(env.executeTrino("SELECT col FROM " + tableName + " WHERE part_col = 2"))
                    .containsOnly(row(3));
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
            env.executeHiveUpdate("DELETE FROM " + tableName + " WHERE fcol = 2");
            env.executeHiveUpdate("UPDATE " + tableName + " SET col = 23 WHERE fcol = 1 AND part_col = 2");
            assertThat(env.executeTrino("SELECT col, fcol FROM " + tableName)).containsOnly(row(20, 3), row(23, 1));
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
        }
        finally {
            env.executeHiveUpdate("DROP TABLE IF EXISTS " + tableName);
        }
    }

    private static void verifySelectForTrinoAndHive(HiveTransactionalEnvironment env, String query, Row... expectedRows)
    {
        assertThat(env.executeTrino(query)).containsOnly(expectedRows);
        assertThat(env.executeHive(query)).containsOnly(expectedRows);
    }

    private static String hiveTableProperties(TransactionalTableType transactionalTableType, BucketingType bucketingType)
    {
        return Stream.concat(
                        transactionalTableType.getHiveTableProperties().stream(),
                        bucketingType.getHiveTableProperties().stream())
                .collect(joining(",", "TBLPROPERTIES (", ")"));
    }
}
