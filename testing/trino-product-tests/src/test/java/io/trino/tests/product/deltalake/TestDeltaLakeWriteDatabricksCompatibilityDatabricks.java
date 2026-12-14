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

import io.airlift.units.Duration;
import io.trino.testing.containers.environment.ProductTest;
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
import software.amazon.awssdk.services.s3.model.S3Object;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;

import static io.trino.testing.SystemEnvironmentUtils.requireEnv;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static io.trino.testing.assertions.Assert.assertEventually;
import static io.trino.testing.containers.environment.QueryResultAssert.assertThat;
import static io.trino.testing.containers.environment.Row.row;
import static io.trino.tests.product.deltalake.DeltaLakeDatabricksUtilsJunit.DATABRICKS_COMMUNICATION_FAILURE_ISSUE;
import static io.trino.tests.product.deltalake.DeltaLakeDatabricksUtilsJunit.DATABRICKS_COMMUNICATION_FAILURE_MATCH;
import static io.trino.tests.product.deltalake.DeltaLakeDatabricksUtilsJunit.GLUE_METASTORE_RESOURCE;
import static io.trino.tests.product.deltalake.DeltaLakeDatabricksUtilsJunit.dropDeltaTableWithRetry;
import static io.trino.tests.product.utils.ParquetPageIndexTestUtils.assertPageIndexReads;
import static java.lang.String.format;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.parallel.ResourceAccessMode.READ;

@ProductTest
@RequiresEnvironment(DeltaLakeDatabricksEnvironment.class)
@TestGroup.ConfiguredFeatures
@TestGroup.DeltaLakeDatabricks
@TestGroup.ProfileSpecificTests
@ResourceLock(value = GLUE_METASTORE_RESOURCE, mode = READ)
class TestDeltaLakeWriteDatabricksCompatibilityDatabricks
{
    @Test
    @Flaky(issue = DATABRICKS_COMMUNICATION_FAILURE_ISSUE, match = DATABRICKS_COMMUNICATION_FAILURE_MATCH)
    void testUpdateAndDeleteCompatibility(DeltaLakeDatabricksEnvironment env)
    {
        String tableName = "test_update_delete_compatibility_" + randomNameSuffix();

        env.executeDatabricksSql(format(
                "CREATE TABLE default.%1$s (lower int, UPPER int, UPPART int) USING DELTA PARTITIONED BY (UPPART) LOCATION '%2$s%1$s'",
                tableName,
                getBaseLocation(env)));

        try {
            env.executeDatabricksSql("INSERT INTO default." + tableName + " VALUES (1, 10, 0), (2, 20, 0), (3, 30, 1), (4, 40, 1), (5, 50, 2)");

            // Partial-partition update of uppercase data column and cross-partition update of uppercase partition column
            env.executeTrinoSql("UPDATE delta.default." + tableName + " SET upper = upper * 2 WHERE lower = 1");
            env.executeTrinoSql("UPDATE delta.default." + tableName + " SET uppart = 2 WHERE lower = 3");

            List<Row> expectedAfterTrinoUpdate = List.of(
                    row(1, 20, 0),
                    row(2, 20, 0),
                    row(3, 30, 2),
                    row(4, 40, 1),
                    row(5, 50, 2));

            assertThat(env.executeDatabricksSql("SHOW COLUMNS IN default." + tableName))
                    .containsOnly(row("lower"), row("UPPER"), row("UPPART"));
            assertThat(env.executeDatabricksSql("SELECT * FROM default." + tableName)).containsOnly(expectedAfterTrinoUpdate);
            assertThat(env.executeTrinoSql("SELECT * FROM delta.default." + tableName)).containsOnly(expectedAfterTrinoUpdate);

            env.executeDatabricksSql("UPDATE default." + tableName + " SET UPPER = UPPER + 5 WHERE lower = 2");

            List<Row> expectedAfterDatabricksUpdate = List.of(
                    row(1, 20, 0),
                    row(2, 25, 0),
                    row(3, 30, 2),
                    row(4, 40, 1),
                    row(5, 50, 2));

            assertThat(env.executeTrinoSql("SELECT * FROM delta.default." + tableName)).containsOnly(expectedAfterDatabricksUpdate);

            // Partial-partition delete followed by metadata-only full partition delete on uppercase partition column
            env.executeTrinoSql("DELETE FROM delta.default." + tableName + " WHERE lower = 1");
            env.executeTrinoSql("DELETE FROM delta.default." + tableName + " WHERE uppart = 2");

            List<Row> expectedAfterDelete = List.of(
                    row(2, 25, 0),
                    row(4, 40, 1));

            assertThat(env.executeDatabricksSql("SHOW COLUMNS IN default." + tableName))
                    .containsOnly(row("lower"), row("UPPER"), row("UPPART"));
            assertThat(env.executeDatabricksSql("SELECT * FROM default." + tableName)).containsOnly(expectedAfterDelete);
            assertThat(env.executeTrinoSql("SELECT * FROM delta.default." + tableName)).containsOnly(expectedAfterDelete);

            env.executeTrinoSql("TRUNCATE TABLE delta.default." + tableName);
            assertThat(env.executeDatabricksSql("SELECT * FROM default." + tableName)).hasNoRows();
        }
        finally {
            dropDeltaTableWithRetry(env, "default." + tableName);
        }
    }

    @Test
    @Flaky(issue = DATABRICKS_COMMUNICATION_FAILURE_ISSUE, match = DATABRICKS_COMMUNICATION_FAILURE_MATCH)
    void testTrinoVacuumRemoveChangeDataFeedFiles(DeltaLakeDatabricksEnvironment env)
    {
        String tableName = "test_vacuum_ignore_cdf_" + randomNameSuffix();
        String directoryName = "databricks-compatibility-test-" + tableName;
        String changeDataPrefix = directoryName + "/_change_data";

        // Force Delta Writer v6 and disable Deletion Vectors so Databricks 14.3+ does not
        // write Table Features, allowing Trino to vacuum the table.
        env.executeDatabricksSql("CREATE TABLE default." + tableName + " (a INT) " +
                "USING DELTA " +
                "LOCATION 's3://" + env.getBucketName() + "/" + directoryName + "' " +
                "TBLPROPERTIES (" +
                "'delta.minWriterVersion' = '6'," +
                "'delta.minReaderVersion' = '1'," +
                "'delta.enableDeletionVectors' = false," +
                "'delta.enableChangeDataFeed' = true" +
                ")");

        try {
            env.executeDatabricksSql("INSERT INTO default." + tableName + " VALUES (1)");
            env.executeDatabricksSql("UPDATE default." + tableName + " SET a = 2");

            List<S3Object> initial = listObjects(env.getBucketName(), changeDataPrefix);
            assertThat(initial).hasSize(1);

            // Vacuum compares S3 modification time with the engine's local clock, so a freshly written
            // _change_data file can be retained under clock skew. Retry until it ages past the threshold.
            assertEventually(new Duration(30, SECONDS), new Duration(1, SECONDS), () -> {
                env.executeTrinoInSession(session -> {
                    session.executeUpdate("SET SESSION delta.vacuum_min_retention = '0s'");
                    session.executeUpdate("CALL delta.system.vacuum('default', '" + tableName + "', '0s')");
                });

                List<S3Object> summaries = listObjects(env.getBucketName(), changeDataPrefix);
                assertThat(summaries).hasSizeBetween(0, 1);
                if (!summaries.isEmpty()) {
                    S3Object object = summaries.getFirst();
                    assertThat(object.key()).endsWith(changeDataPrefix + "/");
                    assertThat(object.size()).isEqualTo(0L);
                }
            });
        }
        finally {
            dropDeltaTableWithRetry(env, "default." + tableName);
        }
    }

    @Test
    @Flaky(issue = DATABRICKS_COMMUNICATION_FAILURE_ISSUE, match = DATABRICKS_COMMUNICATION_FAILURE_MATCH)
    void testReadTrinoParquetPageIndexes(DeltaLakeDatabricksEnvironment env)
            throws SQLException
    {
        String tableName = "test_page_indexes_" + randomNameSuffix();
        try (Connection connection = env.createDatabricksConnection();
                Statement reader = connection.createStatement()) {
            assertPageIndexReads(env, reader, "delta", tableName, "location = '" + getBaseLocation(env) + tableName + "'");
        }
    }

    private static List<S3Object> listObjects(String bucketName, String prefix)
    {
        try (S3Client s3 = createS3Client()) {
            return s3.listObjectsV2Paginator(ListObjectsV2Request.builder()
                            .bucket(bucketName)
                            .prefix(prefix)
                            .build())
                    .contents().stream()
                    .sorted(Comparator.comparing(S3Object::key))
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

    private static String getBaseLocation(DeltaLakeDatabricksEnvironment env)
    {
        return "s3://" + env.getBucketName() + "/databricks-compatibility-test-";
    }
}
