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
package io.trino.tests.product.iceberg;

import io.trino.testing.containers.environment.ProductTest;
import io.trino.testing.containers.environment.RequiresEnvironment;
import io.trino.tests.product.TestGroup;
import org.junit.jupiter.api.Test;

import static io.trino.testing.TestingNames.randomNameSuffix;
import static io.trino.testing.containers.environment.QueryResultAssert.assertThat;
import static io.trino.testing.containers.environment.Row.row;

/**
 * Smoke test for Iceberg stored procedures with Spark interoperability.
 */
@ProductTest
@RequiresEnvironment(SparkIcebergEnvironment.class)
@TestGroup.Iceberg
class TestIcebergProcedureCalls
{
    @Test
    void testMigrateHiveTable(SparkIcebergEnvironment env)
    {
        String tableName = "test_migrate_" + randomNameSuffix();
        String hiveTableName = "hive.default." + tableName;
        String icebergTableName = "iceberg.default." + tableName;
        String sparkTableName = "iceberg_test.default." + tableName;

        env.executeTrinoUpdate("DROP TABLE IF EXISTS " + hiveTableName);
        env.executeTrinoUpdate("CREATE TABLE " + hiveTableName + " AS SELECT 1 x");
        try {
            env.executeTrinoUpdate("CALL iceberg.system.migrate('default', '" + tableName + "')");

            assertThat(env.executeTrino("SELECT * FROM " + icebergTableName))
                    .containsOnly(row(1));
            assertThat(env.executeSpark("SELECT * FROM " + sparkTableName))
                    .containsOnly(row(1));
        }
        finally {
            env.executeTrinoUpdate("DROP TABLE IF EXISTS " + icebergTableName);
        }
    }
}
