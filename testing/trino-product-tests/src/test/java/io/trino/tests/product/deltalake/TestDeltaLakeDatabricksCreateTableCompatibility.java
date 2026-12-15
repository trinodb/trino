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
import io.trino.testing.services.junit.Flaky;
import io.trino.tests.product.TestGroup;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;

import java.util.List;

import static io.trino.testing.TestingNames.randomNameSuffix;
import static io.trino.testing.containers.environment.QueryResultAssert.assertThat;
import static io.trino.testing.containers.environment.Row.row;
import static io.trino.tests.product.ConfiguredFeatures.assertDefaultConnectors;
import static io.trino.tests.product.deltalake.DeltaLakeDatabricksUtilsJunit.DATABRICKS_COMMUNICATION_FAILURE_ISSUE;
import static io.trino.tests.product.deltalake.DeltaLakeDatabricksUtilsJunit.DATABRICKS_COMMUNICATION_FAILURE_MATCH;
import static io.trino.tests.product.deltalake.DeltaLakeDatabricksUtilsJunit.GLUE_METASTORE_RESOURCE;
import static io.trino.tests.product.deltalake.DeltaLakeDatabricksUtilsJunit.dropDeltaTableWithRetry;
import static io.trino.tests.product.deltalake.DeltaLakeDatabricksUtilsJunit.getDatabricksRuntimeVersion;
import static io.trino.tests.product.deltalake.util.DatabricksVersion.DATABRICKS_183_RUNTIME_VERSION;
import static java.lang.String.format;
import static org.junit.jupiter.api.parallel.ResourceAccessMode.READ;

@ProductTest
@RequiresEnvironment(DeltaLakeDatabricksEnvironment.class)
@TestGroup.ConfiguredFeatures
@TestGroup.DeltaLakeDatabricks
@TestGroup.ProfileSpecificTests
@ResourceLock(value = GLUE_METASTORE_RESOURCE, mode = READ)
class TestDeltaLakeDatabricksCreateTableCompatibility
{
    @Test
    void testConfiguredConnectors(DeltaLakeDatabricksEnvironment env)
    {
        assertDefaultConnectors(env, "hive", "delta_lake");
    }

    @Test
    @Flaky(issue = DATABRICKS_COMMUNICATION_FAILURE_ISSUE, match = DATABRICKS_COMMUNICATION_FAILURE_MATCH)
    void testDatabricksCanReadInitialCreatePartitionedTable(DeltaLakeDatabricksEnvironment env)
    {
        String tableName = "test_dl_create_table_compat_" + randomNameSuffix();
        String tableDirectory = "databricks-compatibility-test-" + tableName;

        env.executeTrinoSql(format(
                """
                CREATE TABLE delta.default.%s (integer int, string varchar, timetz timestamp with time zone)
                WITH (location = 's3://%s/%s', partitioned_by = ARRAY['string'])
                """,
                tableName,
                env.getBucketName(),
                tableDirectory));

        try {
            assertThat(env.executeDatabricksSql("SHOW TABLES LIKE '" + tableName + "'")).contains(row("default", tableName, false));
            assertThat(env.executeDatabricksSql("SELECT count(*) FROM " + tableName)).contains(row(0));
            String showCreateTable = format(
                    """
                    CREATE TABLE spark_catalog.default.%s (
                      integer INT,
                      string %s,
                      timetz TIMESTAMP)
                    USING delta
                    PARTITIONED BY (string)
                    LOCATION 's3://%s/%s'
                    %s\
                    """,
                    tableName,
                    getDatabricksStringColumnType(env),
                    env.getBucketName(),
                    tableDirectory,
                    getDatabricksDefaultTableProperties());
            assertThat(env.executeDatabricksSql("SHOW CREATE TABLE " + tableName)).containsExactlyInOrder(row(showCreateTable));
            testInsert(tableName, ImmutableList.of(), env);
        }
        finally {
            dropDeltaTableWithRetry(env, "default." + tableName);
        }
    }

    @Test
    @Flaky(issue = DATABRICKS_COMMUNICATION_FAILURE_ISSUE, match = DATABRICKS_COMMUNICATION_FAILURE_MATCH)
    void testDatabricksCanReadInitialCreatePartitionedTableAs(DeltaLakeDatabricksEnvironment env)
    {
        String tableName = "test_dl_create_table_compat_" + randomNameSuffix();
        String tableDirectory = "databricks-compatibility-test-" + tableName;

        env.executeTrinoSql(format(
                """
                CREATE TABLE delta.default.%s (integer, string, timetz) WITH (location = 's3://%s/%s', partitioned_by = ARRAY['string']) AS
                VALUES (4, 'four', TIMESTAMP '2020-01-01 01:00:00.000 UTC'), (5, 'five', TIMESTAMP '2025-01-01 01:00:00.000 UTC'), (null, null, null)
                """,
                tableName,
                env.getBucketName(),
                tableDirectory));

        try {
            assertThat(env.executeDatabricksSql("SHOW TABLES LIKE '" + tableName + "'")).contains(row("default", tableName, false));
            assertThat(env.executeDatabricksSql("SELECT count(*) FROM " + tableName)).contains(row(3));
            String showCreateTable = format(
                    """
                    CREATE TABLE spark_catalog.default.%s (
                      integer INT,
                      string %s,
                      timetz TIMESTAMP)
                    USING delta
                    PARTITIONED BY (string)
                    LOCATION 's3://%s/%s'
                    %s\
                    """,
                    tableName,
                    getDatabricksStringColumnType(env),
                    env.getBucketName(),
                    tableDirectory,
                    getDatabricksDefaultTableProperties());
            assertThat(env.executeDatabricksSql("SHOW CREATE TABLE " + tableName)).containsExactlyInOrder(row(showCreateTable));
            testInsert(
                    tableName,
                    ImmutableList.of(
                            row(4, "four", "2020-01-01T01:00:00.000000Z"),
                            row(5, "five", "2025-01-01T01:00:00.000000Z"),
                            row(null, null, null)),
                    env);

            env.executeDatabricksSql("UPDATE default." + tableName + " SET integer = integer + 10 WHERE string = 'four'");
            assertThat(env.executeTrinoSql("SELECT integer, string, to_iso8601(timetz) FROM delta.default." + tableName))
                    .containsOnly(
                            row(14, "four", "2020-01-01T01:00:00.000000Z"),
                            row(5, "five", "2025-01-01T01:00:00.000000Z"),
                            row(null, null, null),
                            row(1, "one", "2960-10-31T01:00:00.000000Z"),
                            row(2, "two", "2020-10-31T01:00:00.000000Z"),
                            row(3, "three", "1900-10-31T01:00:00.000000Z"));
        }
        finally {
            dropDeltaTableWithRetry(env, "default." + tableName);
        }
    }

    private void testInsert(String tableName, List<Row> existingRows, DeltaLakeDatabricksEnvironment env)
    {
        env.executeDatabricksSql(
                """
                INSERT INTO default.%s VALUES
                (1, 'one', TIMESTAMP '2960-10-31 01:00:00'),
                (2, 'two', TIMESTAMP '2020-10-31 01:00:00'),
                (3, 'three', TIMESTAMP '1900-10-31 01:00:00')
                """.formatted(tableName));

        ImmutableList.Builder<Row> expected = ImmutableList.builder();
        expected.addAll(existingRows);
        expected.add(row(1, "one", "2960-10-31T01:00:00.000000Z"));
        expected.add(row(2, "two", "2020-10-31T01:00:00.000000Z"));
        expected.add(row(3, "three", "1900-10-31T01:00:00.000000Z"));

        assertThat(env.executeTrinoSql("SELECT integer, string, to_iso8601(timetz) FROM delta.default." + tableName))
                .containsOnly(expected.build());
    }

    private static String getDatabricksStringColumnType(DeltaLakeDatabricksEnvironment env)
    {
        if (getDatabricksRuntimeVersion(env).orElseThrow().isAtLeast(DATABRICKS_183_RUNTIME_VERSION)) {
            return "STRING COLLATE UTF8_BINARY";
        }
        return "STRING";
    }

    private static String getDatabricksDefaultTableProperties()
    {
        return """
               TBLPROPERTIES (
                 'delta.enableDeletionVectors' = 'false',
                 'delta.minReaderVersion' = '1',
                 'delta.minWriterVersion' = '2')
               """;
    }
}
