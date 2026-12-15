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

import io.trino.testing.containers.environment.ProductTest;
import io.trino.testing.containers.environment.RequiresEnvironment;
import io.trino.tests.product.TestGroup;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;
import java.util.Optional;

import static io.trino.testing.TestingNames.randomNameSuffix;
import static io.trino.testing.assertions.Assert.assertEqualsIgnoreOrder;
import static io.trino.testing.containers.environment.QueryResultAssert.assertThat;
import static io.trino.testing.containers.environment.Row.row;
import static java.lang.String.format;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@ProductTest
@RequiresEnvironment(DeltaLakeOssEnvironment.class)
@TestGroup.DeltaLakeOss
class TestDeltaLakeDropTableCompatibility
{
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testSparkCreatesTrinoDrops(boolean explicitLocation, DeltaLakeOssEnvironment env)
    {
        String bucketName = env.getBucketName();
        String schemaName = "test_schema_with_location_" + randomNameSuffix();
        String schemaLocation = format("s3://%s/databricks-compatibility-test-%s", bucketName, schemaName);
        String tableName = explicitLocation ? "test_external_table" : "test_managed_table";
        Optional<String> tableLocation = explicitLocation
                ? Optional.of(format("s3://%s/databricks-compatibility-test-%s/%s", bucketName, schemaName, tableName))
                : Optional.empty();

        env.executeSparkUpdate(format("CREATE SCHEMA %s LOCATION \"%s\"", schemaName, schemaLocation));
        try {
            env.executeSparkUpdate(format(
                    "CREATE TABLE %s.%s USING DELTA %s AS VALUES (1, 2), (2, 3), (3, 4)",
                    schemaName,
                    tableName,
                    tableLocation.map(location -> "LOCATION \"" + location + "\"").orElse("")));

            String objectPrefix = "databricks-compatibility-test-" + schemaName + "/" + tableName;
            List<String> tableFilesBeforeDrop = env.listObjects(objectPrefix);
            assertThat(tableFilesBeforeDrop).isNotEmpty();

            env.executeTrinoUpdate("DROP TABLE delta." + schemaName + "." + tableName);

            List<String> tableFilesAfterDrop = env.listObjects(objectPrefix);
            if (explicitLocation) {
                assertEqualsIgnoreOrder(tableFilesAfterDrop, tableFilesBeforeDrop);
            }
            else {
                assertThat(tableFilesAfterDrop).isEmpty();
            }
        }
        finally {
            env.executeSparkUpdate("DROP TABLE IF EXISTS " + schemaName + "." + tableName);
            env.executeSparkUpdate("DROP SCHEMA IF EXISTS " + schemaName);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testTrinoCreatesSparkDrops(boolean explicitLocation, DeltaLakeOssEnvironment env)
    {
        String bucketName = env.getBucketName();
        String schemaName = "test_schema_with_location_" + randomNameSuffix();
        String schemaLocation = format("s3://%s/databricks-compatibility-test-%s", bucketName, schemaName);
        String tableName = explicitLocation ? "test_external_table" : "test_managed_table";
        Optional<String> tableLocation = explicitLocation
                ? Optional.of(format("s3://%s/databricks-compatibility-test-%s/%s", bucketName, schemaName, tableName))
                : Optional.empty();

        env.executeSparkUpdate(format("CREATE SCHEMA %s LOCATION \"%s\"", schemaName, schemaLocation));
        try {
            env.executeTrinoUpdate(format(
                    "CREATE TABLE delta.%s.%s (a, b) %s AS VALUES (1, 2), (2, 3), (3, 4)",
                    schemaName,
                    tableName,
                    tableLocation.map(location -> "WITH (location = '" + location + "')").orElse("")));

            assertThat(env.executeSpark("SELECT * FROM " + schemaName + "." + tableName))
                    .containsOnly(row(1, 2), row(2, 3), row(3, 4));

            String objectPrefix = "databricks-compatibility-test-" + schemaName + "/" + tableName;
            List<String> tableFilesBeforeDrop = env.listObjects(objectPrefix);
            assertThat(tableFilesBeforeDrop).isNotEmpty();

            env.executeSparkUpdate("DROP TABLE " + schemaName + "." + tableName);

            assertThatThrownBy(() -> env.executeSpark("SELECT * FROM " + schemaName + "." + tableName))
                    .hasStackTraceContaining("TABLE_OR_VIEW_NOT_FOUND");
            assertThatThrownBy(() -> env.executeTrino("SELECT * FROM delta." + schemaName + "." + tableName))
                    .hasStackTraceContaining("does not exist");

            List<String> tableFilesAfterDrop = env.listObjects(objectPrefix);
            if (explicitLocation) {
                assertEqualsIgnoreOrder(tableFilesAfterDrop, tableFilesBeforeDrop);
            }
            else {
                assertThat(tableFilesAfterDrop).isEmpty();
            }
        }
        finally {
            env.executeSparkUpdate("DROP TABLE IF EXISTS " + schemaName + "." + tableName);
            env.executeSparkUpdate("DROP SCHEMA IF EXISTS " + schemaName);
        }
    }
}
