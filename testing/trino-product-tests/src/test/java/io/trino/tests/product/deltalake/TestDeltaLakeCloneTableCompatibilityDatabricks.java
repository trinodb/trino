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
import io.trino.testing.containers.environment.Row;
import io.trino.testing.services.junit.Flaky;
import io.trino.tests.product.TestGroup;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;

import java.util.List;

import static io.trino.testing.TestingNames.randomNameSuffix;
import static io.trino.testing.containers.environment.QueryResultAssert.assertThat;
import static io.trino.testing.containers.environment.Row.row;
import static io.trino.tests.product.deltalake.DeltaLakeDatabricksUtilsJunit.DATABRICKS_COMMUNICATION_FAILURE_ISSUE;
import static io.trino.tests.product.deltalake.DeltaLakeDatabricksUtilsJunit.DATABRICKS_COMMUNICATION_FAILURE_MATCH;
import static io.trino.tests.product.deltalake.DeltaLakeDatabricksUtilsJunit.GLUE_METASTORE_RESOURCE;
import static io.trino.tests.product.deltalake.DeltaLakeDatabricksUtilsJunit.dropDeltaTableWithRetry;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.parallel.ResourceAccessMode.READ;

@ProductTest
@RequiresEnvironment(DeltaLakeDatabricksEnvironment.class)
@TestGroup.ConfiguredFeatures
@TestGroup.DeltaLakeDatabricks
@TestGroup.ProfileSpecificTests
@ResourceLock(value = GLUE_METASTORE_RESOURCE, mode = READ)
class TestDeltaLakeCloneTableCompatibilityDatabricks
{
    @Test
    @Flaky(issue = DATABRICKS_COMMUNICATION_FAILURE_ISSUE, match = DATABRICKS_COMMUNICATION_FAILURE_MATCH)
    void testReadFromSchemaChangedDeepCloneTable(DeltaLakeDatabricksEnvironment env)
    {
        String directoryName = "/databricks-compatibility-test-";
        String baseTable = "test_dl_base_table_" + randomNameSuffix();
        String clonedTableV1 = "test_dl_clone_tableV1_" + randomNameSuffix();
        String clonedTableV4 = "test_dl_clone_tableV4_" + randomNameSuffix();
        try {
            env.executeDatabricksSql("CREATE TABLE default." + baseTable +
                    " (a_int INT, b_string STRING) USING delta PARTITIONED BY (b_string) " +
                    "LOCATION 's3://" + env.getBucketName() + directoryName + baseTable + "'" +
                    " TBLPROPERTIES ('delta.columnMapping.mode'='name')");

            env.executeDatabricksSql("INSERT INTO default." + baseTable + " VALUES (1, 'a')");
            env.executeDatabricksSql("ALTER TABLE default." + baseTable + " add columns (c_string string, d_int int)");
            env.executeDatabricksSql("INSERT INTO default." + baseTable + " VALUES (2, 'b', 'c', 3)");
            env.executeDatabricksSql("ALTER TABLE default." + baseTable + " DROP COLUMN c_string");

            env.executeDatabricksSql("CREATE TABLE default." + clonedTableV1 +
                    " DEEP CLONE default." + baseTable + " VERSION AS OF 1 " +
                    "LOCATION 's3://" + env.getBucketName() + directoryName + clonedTableV1 + "'");

            Row expectedRowV1 = row(1, "a");
            assertThat(env.executeDatabricksSql("SELECT * FROM default." + clonedTableV1)).containsOnly(expectedRowV1);
            assertThat(env.executeTrinoSql("SELECT * FROM delta.default." + clonedTableV1)).containsOnly(expectedRowV1);

            env.executeDatabricksSql("CREATE TABLE default." + clonedTableV4 +
                    " DEEP CLONE default." + baseTable + " VERSION AS OF 4 " +
                    "LOCATION 's3://" + env.getBucketName() + directoryName + clonedTableV4 + "'");

            List<Row> expectedRowsV4 = List.of(row(1, "a", null), row(2, "b", 3));
            assertThat(env.executeDatabricksSql("SELECT * FROM default." + clonedTableV4)).containsOnly(expectedRowsV4);
            assertThat(env.executeTrinoSql("SELECT * FROM delta.default." + clonedTableV4)).containsOnly(expectedRowsV4);

            env.executeDatabricksSql("INSERT INTO default." + clonedTableV4 + " VALUES (3, 'c', 3)");
            env.executeTrinoSql("INSERT INTO delta.default." + clonedTableV4 + " VALUES (4, 'd', 4)");

            List<Row> expectedRowsV5 = List.of(row(1, "a", null), row(2, "b", 3), row(3, "c", 3), row(4, "d", 4));
            assertThat(env.executeTrinoSql("SELECT * FROM delta.default." + clonedTableV4)).containsOnly(expectedRowsV5);
            assertThat(env.executeDatabricksSql("SELECT * FROM default." + clonedTableV4)).containsOnly(expectedRowsV5);
            assertThat(env.executeTrinoSql("SELECT DISTINCT \"$path\" FROM delta.default." + clonedTableV4).getRows())
                    .hasSameElementsAs(env.executeDatabricksSql("SELECT distinct _metadata.file_path FROM default." + clonedTableV4).getRows());

            env.executeDatabricksSql("DELETE FROM default." + clonedTableV4 + " WHERE a_int in (1, 2)");

            List<Row> expectedRowsV6 = List.of(row(3, "c", 3), row(4, "d", 4));
            assertThat(env.executeTrinoSql("SELECT * FROM delta.default." + clonedTableV4)).containsOnly(expectedRowsV6);
            assertThat(env.executeDatabricksSql("SELECT * FROM default." + clonedTableV4)).containsOnly(expectedRowsV6);
        }
        finally {
            dropDeltaTableWithRetry(env, "default." + baseTable);
            dropDeltaTableWithRetry(env, "default." + clonedTableV1);
            dropDeltaTableWithRetry(env, "default." + clonedTableV4);
        }
    }
}
