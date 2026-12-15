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
import io.trino.testing.containers.environment.QueryResult;
import io.trino.testing.containers.environment.RequiresEnvironment;
import io.trino.testing.containers.environment.Row;
import io.trino.testing.services.junit.Flaky;
import io.trino.tests.product.TestGroup;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsSessionCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;

import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static io.trino.testing.SystemEnvironmentUtils.requireEnv;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static io.trino.testing.containers.environment.QueryResultAssert.assertThat;
import static io.trino.testing.containers.environment.Row.row;
import static io.trino.tests.product.deltalake.DeltaLakeDatabricksUtilsJunit.DATABRICKS_COMMUNICATION_FAILURE_ISSUE;
import static io.trino.tests.product.deltalake.DeltaLakeDatabricksUtilsJunit.DATABRICKS_COMMUNICATION_FAILURE_MATCH;
import static io.trino.tests.product.deltalake.DeltaLakeDatabricksUtilsJunit.GLUE_METASTORE_RESOURCE;
import static io.trino.tests.product.deltalake.DeltaLakeDatabricksUtilsJunit.dropDeltaTableWithRetry;
import static java.lang.String.format;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.parallel.ResourceAccessMode.READ;

@ProductTest
@RequiresEnvironment(DeltaLakeDatabricksEnvironment.class)
@TestGroup.ConfiguredFeatures
@TestGroup.DeltaLakeDatabricks
@TestGroup.ProfileSpecificTests
@ResourceLock(value = GLUE_METASTORE_RESOURCE, mode = READ)
class TestDeltaLakeCheckpointsDatabricksCompatibility
{
    private static final Pattern LOG_JSON_PATTERN = Pattern.compile("([0-9]{20})\\.json$");

    @Test
    @Flaky(issue = DATABRICKS_COMMUNICATION_FAILURE_ISSUE, match = DATABRICKS_COMMUNICATION_FAILURE_MATCH)
    void testTrinoCheckpointMinMaxStatisticsForRowType(DeltaLakeDatabricksEnvironment env)
    {
        String tableName = "test_dl_checkpoints_row_compat_min_max_trino_" + randomNameSuffix();
        List<Row> expectedRows = ImmutableList.of(
                row(1, "ala"),
                row(2, "kota"),
                row(3, "osla"),
                row(4, "zulu"));

        env.executeDatabricksSql(format(
                "CREATE TABLE default.%s" +
                        "      (id INT, root STRUCT<entry_one : INT, entry_two : STRING>)" +
                        "      USING DELTA " +
                        "      LOCATION 's3://%s/databricks-compatibility-test-%1$s' " +
                        "      TBLPROPERTIES (delta.checkpointInterval = 1)",
                tableName,
                env.getBucketName()));

        try {
            env.executeDatabricksSql("INSERT INTO default." + tableName + " VALUES (1, STRUCT(1, 'ala')), (2, STRUCT(2, 'kota'))");
            env.executeDatabricksSql("INSERT INTO default." + tableName + " VALUES (3, STRUCT(3, 'osla'))");
            env.executeDatabricksSql("INSERT INTO default." + tableName + " VALUES (4, STRUCT(4, 'zulu'))");

            assertThat(listCheckpointFiles(env.getBucketName(), "databricks-compatibility-test-" + tableName)).hasSize(3);
            assertTransactionLogVersion(env.getBucketName(), tableName, 3);
            assertThat(env.executeDatabricksSql("SELECT DISTINCT root.entry_one, root.entry_two FROM default." + tableName)).containsOnly(expectedRows);
            assertThat(env.executeTrinoSql("SELECT DISTINCT root.entry_one, root.entry_two FROM delta.default." + tableName)).containsOnly(expectedRows);

            env.executeTrinoSql("DELETE FROM delta.default." + tableName + " WHERE id = 4");
            assertLastEntryIsCheckpointed(env.getBucketName(), tableName);

            String explainSelectMax = getExplainPlanText(env.executeDatabricksSql("EXPLAIN SELECT max(root.entry_one) FROM default." + tableName));
            assertThat(explainSelectMax).matches("== Physical Plan ==\\s*LocalTableScan \\[max\\(root.entry_one\\).*]\\s*");

            List<Row> maxMin = ImmutableList.of(row(3, "ala"));
            assertThat(env.executeDatabricksSql("SELECT max(root.entry_one), min(root.entry_two) FROM default." + tableName)).containsOnly(maxMin);
            assertThat(env.executeTrinoSql("SELECT max(root.entry_one), min(root.entry_two) FROM delta.default." + tableName)).containsOnly(maxMin);
        }
        finally {
            dropDeltaTableWithRetry(env, "default." + tableName);
        }
    }

    @Test
    @Flaky(issue = DATABRICKS_COMMUNICATION_FAILURE_ISSUE, match = DATABRICKS_COMMUNICATION_FAILURE_MATCH)
    void testTrinoCheckpointNullStatisticsForRowType(DeltaLakeDatabricksEnvironment env)
    {
        String tableName = "test_dl_checkpoints_row_compat_trino_" + randomNameSuffix();
        List<Row> expectedRows = ImmutableList.of(
                row(1, "ala"),
                row(2, "kota"),
                row(null, null),
                row(4, "zulu"));

        env.executeDatabricksSql(format(
                "CREATE TABLE default.%s" +
                        "      (id INT, root STRUCT<entry_one : INT, entry_two : STRING>)" +
                        "      USING DELTA " +
                        "      LOCATION 's3://%s/databricks-compatibility-test-%1$s' " +
                        "      TBLPROPERTIES (delta.checkpointInterval = 1)",
                tableName,
                env.getBucketName()));

        try {
            env.executeDatabricksSql("INSERT INTO default." + tableName + " VALUES (1, STRUCT(1, 'ala')), (2, STRUCT(2, 'kota'))");
            env.executeDatabricksSql("INSERT INTO default." + tableName + " VALUES (3, STRUCT(null, null))");
            env.executeDatabricksSql("INSERT INTO default." + tableName + " VALUES (4, STRUCT(4, 'zulu'))");

            assertThat(listCheckpointFiles(env.getBucketName(), "databricks-compatibility-test-" + tableName)).hasSize(3);
            assertTransactionLogVersion(env.getBucketName(), tableName, 3);
            assertThat(env.executeDatabricksSql("SELECT DISTINCT root.entry_one, root.entry_two FROM default." + tableName)).containsOnly(expectedRows);
            assertThat(env.executeTrinoSql("SELECT DISTINCT root.entry_one, root.entry_two FROM delta.default." + tableName)).containsOnly(expectedRows);

            env.executeTrinoSql("DELETE FROM delta.default." + tableName + " WHERE id = 4");
            assertLastEntryIsCheckpointed(env.getBucketName(), tableName);

            String explainCountNotNull = getExplainPlanText(env.executeDatabricksSql("EXPLAIN SELECT count(root.entry_two) FROM default." + tableName));
            assertThat(explainCountNotNull).matches("== Physical Plan ==\\s*LocalTableScan \\[count\\(root.entry_two\\).*]\\s*");

            assertThat(env.executeDatabricksSql("SELECT count(root.entry_two) FROM default." + tableName)).containsOnly(row(2));
            assertThat(env.executeTrinoSql("SELECT count(root.entry_two) FROM delta.default." + tableName)).containsOnly(row(2));
        }
        finally {
            dropDeltaTableWithRetry(env, "default." + tableName);
        }
    }

    @Test
    @Flaky(issue = DATABRICKS_COMMUNICATION_FAILURE_ISSUE, match = DATABRICKS_COMMUNICATION_FAILURE_MATCH)
    void testDatabricksWriteStatsAsJsonEnabled(DeltaLakeDatabricksEnvironment env)
    {
        String tableName = "test_dl_checkpoints_write_stats_as_json_enabled_databricks_" + randomNameSuffix();
        env.executeDatabricksSql(format(
                """
                CREATE TABLE default.%1$s (
                    col_boolean boolean,
                    col_integer integer,
                    col_tinyint tinyint,
                    col_smallint smallint,
                    col_bigint bigint,
                    col_real real,
                    col_double double,
                    col_decimal_short decimal(3,2),
                    col_decimal_long decimal(30,1),
                    col_string string,
                    col_binary binary,
                    col_date date,
                    col_timestamp timestamp,
                    col_array array<int>,
                    col_map map<string,int>,
                    col_struct struct<x bigint>)
                USING DELTA
                LOCATION 's3://%2$s/databricks-compatibility-test-%1$s'
                TBLPROPERTIES (
                    delta.checkpointInterval = 2,
                    delta.checkpoint.writeStatsAsJson = false,
                    delta.checkpoint.writeStatsAsStruct = true)
                """,
                tableName,
                env.getBucketName()));

        try {
            String insertSql =
                    """
                    INSERT INTO default.%s SELECT
                        true,
                        1,
                        2,
                        3,
                        1000,
                        0.1,
                        1.0,
                        3.14,
                        12345,
                        'test',
                        X'65683F',
                        date '2021-02-03',
                        timestamp '2001-08-22 11:04:05.321 UTC',
                        array(1),
                        map('key1', 1, 'key2', 2),
                        named_struct('x', 1)
                    """.formatted(tableName);

            env.executeDatabricksSql(insertSql);
            env.executeDatabricksSql(insertSql);

            env.executeDatabricksSql(
                    "ALTER TABLE default." + tableName + " SET TBLPROPERTIES (" +
                            "'delta.checkpoint.writeStatsAsJson' = true, " +
                            "'delta.checkpoint.writeStatsAsStruct' = false)");

            env.executeDatabricksSql(insertSql);

            assertThat(env.executeTrinoSql("SHOW STATS FOR delta.default." + tableName))
                    .containsOnly(ImmutableList.of(
                            row("col_boolean", null, null, 0.0, null, null, null),
                            row("col_integer", null, null, 0.0, null, "1", "1"),
                            row("col_tinyint", null, null, 0.0, null, "2", "2"),
                            row("col_smallint", null, null, 0.0, null, "3", "3"),
                            row("col_bigint", null, null, 0.0, null, "1000", "1000"),
                            row("col_real", null, null, 0.0, null, "0.1", "0.1"),
                            row("col_double", null, null, 0.0, null, "1.0", "1.0"),
                            row("col_decimal_short", null, null, 0.0, null, "3.14", "3.14"),
                            row("col_decimal_long", null, null, 0.0, null, "12345.0", "12345.0"),
                            row("col_string", null, null, 0.0, null, null, null),
                            row("col_binary", null, null, 0.0, null, null, null),
                            row("col_date", null, null, 0.0, null, "2021-02-03", "2021-02-03"),
                            row("col_timestamp", null, null, 0.0, null, "2001-08-22 11:04:05.321 UTC", "2001-08-22 11:04:05.321 UTC"),
                            row("col_array", null, null, 0.0, null, null, null),
                            row("col_map", null, null, 0.0, null, null, null),
                            row("col_struct", null, null, null, null, null, null),
                            row(null, null, null, null, 3.0, null, null)));
        }
        finally {
            dropDeltaTableWithRetry(env, "default." + tableName);
        }
    }

    private String getExplainPlanText(QueryResult explainResult)
    {
        Row explainRow = explainResult.getRows().getFirst();
        return (String) explainRow.getValue(explainRow.getValues().size() - 1);
    }

    private void assertTransactionLogVersion(String bucketName, String tableName, int expectedVersion)
    {
        String logDir = "databricks-compatibility-test-" + tableName + "/_delta_log";
        Optional<Integer> maxVersion = listS3Objects(bucketName, logDir).stream()
                .map(LOG_JSON_PATTERN::matcher)
                .filter(Matcher::matches)
                .map(matcher -> Integer.parseInt(matcher.group(1)))
                .max(Comparator.naturalOrder());
        assertThat(maxVersion).contains(expectedVersion);
    }

    private void assertLastEntryIsCheckpointed(String bucketName, String tableName)
    {
        String logDir = "databricks-compatibility-test-" + tableName + "/_delta_log";
        List<String> jsonEntries = listS3Objects(bucketName, logDir).stream()
                .filter(path -> path.endsWith(".json"))
                .toList();
        assertThat(jsonEntries).isNotEmpty();
        String lastJsonEntry = jsonEntries.stream().max(String::compareTo).orElseThrow();

        List<String> checkpointEntries = listCheckpointFiles(bucketName, "databricks-compatibility-test-" + tableName);
        assertThat(checkpointEntries).isNotEmpty();
        String lastCheckpointEntry = checkpointEntries.stream()
                .map(path -> path.substring(path.lastIndexOf('/') + 1))
                .max(String::compareTo)
                .orElseThrow();

        assertThat(lastJsonEntry.replace(".json", ""))
                .isEqualTo(lastCheckpointEntry.replace(".checkpoint.parquet", ""));
    }

    private List<String> listCheckpointFiles(String bucketName, String tableDirectory)
    {
        return listS3Objects(bucketName, tableDirectory + "/_delta_log").stream()
                .filter(path -> path.contains("checkpoint.parquet"))
                .toList();
    }

    private List<String> listS3Objects(String bucketName, String prefix)
    {
        try (S3Client s3 = createS3Client()) {
            return s3.listObjectsV2Paginator(ListObjectsV2Request.builder()
                            .bucket(bucketName)
                            .prefix(prefix)
                            .build())
                    .contents().stream()
                    .map(item -> item.key().substring(prefix.endsWith("/") ? prefix.length() : prefix.length() + 1))
                    .toList();
        }
    }

    private static S3Client createS3Client()
    {
        String accessKey = requireEnv("TRINO_AWS_ACCESS_KEY_ID");
        String secretKey = requireEnv("TRINO_AWS_SECRET_ACCESS_KEY");
        Optional<String> sessionToken = Optional.ofNullable(System.getenv("TRINO_AWS_SESSION_TOKEN"))
                .filter(token -> !token.isBlank());

        StaticCredentialsProvider credentialsProvider;
        if (sessionToken.isPresent()) {
            credentialsProvider = StaticCredentialsProvider.create(AwsSessionCredentials.create(accessKey, secretKey, sessionToken.orElseThrow()));
        }
        else {
            credentialsProvider = StaticCredentialsProvider.create(AwsBasicCredentials.create(accessKey, secretKey));
        }

        return S3Client.builder()
                .region(Region.of(requireEnv("AWS_REGION")))
                .credentialsProvider(credentialsProvider)
                .build();
    }
}
