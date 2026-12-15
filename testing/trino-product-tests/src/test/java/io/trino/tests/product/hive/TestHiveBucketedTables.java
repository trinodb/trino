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
import io.trino.testing.containers.environment.ProductTest;
import io.trino.testing.containers.environment.QueryResult;
import io.trino.testing.containers.environment.RequiresEnvironment;
import io.trino.testing.services.junit.Flaky;
import io.trino.tests.product.TestGroup;
import org.junit.jupiter.api.Test;

import java.util.List;

import static io.trino.testing.TestingNames.randomNameSuffix;
import static io.trino.testing.containers.environment.QueryResultAssert.assertThat;
import static io.trino.testing.containers.environment.Row.row;
import static io.trino.tests.product.hive.BucketingType.BUCKETED_DEFAULT;
import static io.trino.tests.product.hive.BucketingType.BUCKETED_V1;
import static io.trino.tests.product.hive.BucketingType.BUCKETED_V2;
import static io.trino.tests.product.utils.HadoopTestUtils.RETRYABLE_FAILURES_ISSUES;
import static io.trino.tests.product.utils.HadoopTestUtils.RETRYABLE_FAILURES_MATCH;
import static java.lang.String.format;
import static java.lang.String.join;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Smoke tests for Hive bucketed table interoperability between Trino and Hive.
 */
@ProductTest
@RequiresEnvironment(HiveBasicEnvironment.class)
@TestGroup.HdfsNoImpersonation
class TestHiveBucketedTables
{
    private static final String NATION_TABLE = "nation";

    @Test
    @Flaky(issue = RETRYABLE_FAILURES_ISSUES, match = RETRYABLE_FAILURES_MATCH)
    void testSelectFromHiveWrittenBucketedTable(HiveBasicEnvironment env)
    {
        String tableName = "bucket_nation_" + randomNameSuffix();
        try {
            env.executeHiveUpdate("CREATE TABLE " + tableName + "(" +
                    "n_nationkey     BIGINT," +
                    "n_name          STRING," +
                    "n_regionkey     BIGINT," +
                    "n_comment       STRING) " +
                    "CLUSTERED BY (n_regionkey) " +
                    "INTO 2 BUCKETS " +
                    "ROW FORMAT DELIMITED FIELDS TERMINATED BY '|' " +
                    "TBLPROPERTIES ('bucketing_version'='1')");
            env.executeHiveUpdate("set hive.enforce.bucketing = true");
            env.executeHiveUpdate("set hive.enforce.sorting = true");
            env.executeHiveUpdate(format("INSERT INTO TABLE %s SELECT * FROM %s", tableName, NATION_TABLE));

            assertThat(env.executeTrino("SELECT * FROM hive.default." + tableName)).hasRowsCount(25);
            assertThat(env.executeTrino("SELECT * FROM hive.default." + tableName + " WHERE n_regionkey = 1")).hasRowsCount(5);
            assertThat(env.executeTrino(format("SELECT n_regionkey, count(*) FROM hive.default.%s GROUP BY n_regionkey", tableName)))
                    .containsOnly(row(0L, 5L), row(1L, 5L), row(2L, 5L), row(3L, 5L), row(4L, 5L));
        }
        finally {
            env.executeHiveUpdate("DROP TABLE IF EXISTS " + tableName);
        }
    }

    @Test
    @Flaky(issue = RETRYABLE_FAILURES_ISSUES, match = RETRYABLE_FAILURES_MATCH)
    void testBucketingVersion(HiveBasicEnvironment env)
    {
        String defaultValue = "Trino rocks";
        String hiveSelectValue = "ALGERIA";
        List<String> bucketV1HiveSelectNameOptions = ImmutableList.of("000001_0");
        List<String> bucketV1TrinoInsertNameOptions = ImmutableList.of("000002_0");
        List<String> bucketV2NameOptions = ImmutableList.of("000001_0", "bucket_00001");

        testBucketingVersionInternal(env, BUCKETED_DEFAULT, defaultValue, true, bucketV2NameOptions);
        testBucketingVersionInternal(env, BUCKETED_V1, hiveSelectValue, false, bucketV1HiveSelectNameOptions);
        testBucketingVersionInternal(env, BUCKETED_V1, defaultValue, true, bucketV1TrinoInsertNameOptions);
        testBucketingVersionInternal(env, BUCKETED_V2, defaultValue, true, bucketV2NameOptions);
    }

    private void testBucketingVersionInternal(HiveBasicEnvironment env, BucketingType bucketingType, String value, boolean insertWithTrino, List<String> expectedFileNameOptions)
    {
        env.executeHiveUpdate("DROP TABLE IF EXISTS test_bucketing_version");
        try {
            ImmutableList.Builder<String> tableProperties = ImmutableList.builder();
            tableProperties.add("'transactional'='false'");
            tableProperties.addAll(bucketingType.getHiveTableProperties());
            env.executeHiveUpdate(
                    """
                    CREATE TABLE test_bucketing_version(a string)
                    %s
                    STORED AS ORC
                    TBLPROPERTIES(%s)
                    """.formatted(
                            bucketingType.getHiveClustering("a", 4),
                            join(",", tableProperties.build())));

            if (insertWithTrino) {
                env.executeTrinoUpdate("INSERT INTO hive.default.test_bucketing_version(a) VALUES ('" + value + "')");
            }
            else {
                env.executeHiveUpdate("SET hive.enforce.bucketing = true");
                env.executeHiveUpdate("INSERT INTO test_bucketing_version(a) SELECT n_name FROM " + NATION_TABLE + " WHERE n_nationkey = 0");
            }

            QueryResult result = env.executeTrino("SELECT a, regexp_extract(\"$path\", '^.*/([^_/]+_[^_/]+)(_[^/]+)?$', 1) FROM hive.default.test_bucketing_version WHERE a = '" + value + "'");
            assertThat(result).hasRowsCount(1);
            List<Object> row = result.rows().get(0);
            assertThat(row.get(0)).isEqualTo(value);
            assertThat(expectedFileNameOptions).contains((String) row.get(1));
        }
        finally {
            env.executeHiveUpdate("DROP TABLE IF EXISTS test_bucketing_version");
        }
    }
}
