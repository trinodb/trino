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
import io.trino.tests.product.gcs.GcsEnvironment;
import org.junit.jupiter.api.Test;

import static io.trino.testing.TestingNames.randomNameSuffix;
import static io.trino.testing.containers.environment.QueryResultAssert.assertThat;
import static io.trino.testing.containers.environment.Row.row;
import static io.trino.tests.product.TableFormatsTestUtils.verifySparkCompatibilityOnTrinoCreatedTable;

@ProductTest
@RequiresEnvironment(GcsEnvironment.class)
@TestGroup.Gcs
@TestGroup.ProfileSpecificTests
class TestHiveGcs
{
    @Test
    void testSparkReadingTrinoData(GcsEnvironment environment)
    {
        verifySparkCompatibilityOnTrinoCreatedTable(environment, "hive", "spark_catalog");
    }

    @Test
    void testLocationContainsDiscouragedCharacter(GcsEnvironment environment)
    {
        // Characters in schema locations are passed unescaped through HMS, exercising raw GCS path handling
        String schemaName = "hive.test_discouraged_" + randomNameSuffix();
        String tableName = schemaName + ".test_table_" + randomNameSuffix();
        String locationWithDiscouragedChars = environment.getWarehouseDirectory() + "/discouraged_" + randomNameSuffix() + "/[*]#?";

        try {
            environment.executeTrinoUpdate("CREATE SCHEMA " + schemaName + " WITH (location = '" + locationWithDiscouragedChars + "')");
            environment.executeTrinoUpdate("CREATE TABLE " + tableName + " (id bigint, some_value varchar)");
            environment.executeTrinoUpdate("INSERT INTO " + tableName + " VALUES (1, 'someValue')");

            assertThat(environment.executeTrino("SELECT * FROM " + tableName))
                    .containsOnly(row(1L, "someValue"));
        }
        finally {
            environment.executeTrinoUpdate("DROP TABLE IF EXISTS " + tableName);
            environment.executeTrinoUpdate("DROP SCHEMA IF EXISTS " + schemaName);
        }
    }
}
