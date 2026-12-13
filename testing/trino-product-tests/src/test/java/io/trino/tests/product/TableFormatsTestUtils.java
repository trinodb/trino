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
package io.trino.tests.product;

import io.trino.testing.containers.environment.Row;

import java.util.List;

import static io.trino.testing.TestingNames.randomNameSuffix;
import static io.trino.testing.containers.environment.QueryResultAssert.assertThat;
import static io.trino.testing.containers.environment.Row.row;
import static java.lang.String.format;

public final class TableFormatsTestUtils
{
    private TableFormatsTestUtils() {}

    public static void verifyBasicWriteOperations(TableFormatsTestEnvironment environment, String catalog)
    {
        String tableName = "table_write_operations_" + randomNameSuffix();
        String tableLocation = environment.getWarehouseDirectory() + "/" + tableName;

        try {
            environment.executeTrinoUpdate(format(
                    "CREATE TABLE %1$s.default.%2$s (a_bigint bigint, a_varchar varchar) WITH (location = '%3$s/%2$s')",
                    catalog,
                    tableName,
                    tableLocation));

            environment.executeTrinoUpdate(format("INSERT INTO %1$s.default.%2$s VALUES (1, 'hello world')", catalog, tableName));
            assertThat(environment.executeTrino(format("SELECT * FROM %1$s.default.%2$s", catalog, tableName))).containsOnly(row(1L, "hello world"));

            environment.executeTrinoUpdate(format("UPDATE %1$s.default.%2$s SET a_varchar = 'hallo Welt' WHERE a_bigint = 1", catalog, tableName));
            assertThat(environment.executeTrino(format("SELECT * FROM %1$s.default.%2$s", catalog, tableName))).containsOnly(row(1L, "hallo Welt"));

            environment.executeTrinoUpdate(format("DELETE FROM %1$s.default.%2$s WHERE a_bigint = 1", catalog, tableName));
            assertThat(environment.executeTrino(format("SELECT * FROM %1$s.default.%2$s", catalog, tableName))).hasNoRows();
        }
        finally {
            environment.executeTrinoUpdate(format("DROP TABLE IF EXISTS %1$s.default.%2$s", catalog, tableName));
        }
    }

    public static void verifySparkCompatibilityOnTrinoCreatedTable(TableFormatsTestEnvironment environment, String catalog, String sparkCatalog)
    {
        String schemaName = "test_compat_" + randomNameSuffix();
        String baseTableName = "trino_created_table_using_parquet_" + randomNameSuffix();
        String sparkTableName = format("%s.%s.%s", sparkCatalog, schemaName, baseTableName);
        String trinoTableName = format("%s.%s.%s", catalog, schemaName, baseTableName);
        try {
            environment.executeTrinoUpdate(format("CREATE SCHEMA %s.%s WITH (location = '%s/%s')", catalog, schemaName, environment.getWarehouseDirectory(), schemaName));

            environment.executeTrinoUpdate("CREATE TABLE " + trinoTableName + " (a_boolean boolean, a_varchar varchar) WITH (format = 'PARQUET')");
            environment.executeTrinoUpdate("INSERT INTO " + trinoTableName + " VALUES (true, 'test data')");

            List<Row> expected = List.of(row(true, "test data"));
            assertThat(environment.executeTrino("SELECT * FROM " + trinoTableName)).containsOnly(expected.toArray(Row[]::new));
            assertThat(environment.executeSpark("SELECT * FROM " + sparkTableName)).containsOnly(expected.toArray(Row[]::new));
        }
        finally {
            environment.executeTrinoUpdate("DROP TABLE IF EXISTS " + trinoTableName);
            environment.executeTrinoUpdate(format("DROP SCHEMA IF EXISTS %s.%s", catalog, schemaName));
        }
    }
}
