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
import static org.assertj.core.api.Assertions.assertThat;

public final class TableFormatsTestUtils
{
    private TableFormatsTestUtils() {}

    public static void verifyBasicWriteOperations(TableFormatsTestEnvironment environment, String catalog)
    {
        String tableName = "table_write_operations_" + randomNameSuffix();
        String tableLocation = environment.getWarehouseDirectory() + "/" + tableName;

        try {
            environment.executeTrinoUpdate(format(
                    "CREATE TABLE %1$s.default.%2$s (a_bigint bigint, a_varchar varchar) WITH (location = '%3$s')",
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

    public static void verifyPartitionedSpecialCharacterPaths(TableFormatsTestEnvironment environment, String catalog, String partitioningPropertyName)
    {
        String schemaName = "test_path_special_char_" + randomNameSuffix();
        String tableName = "test_table_" + randomNameSuffix();
        String qualifiedTable = "%s.%s.%s".formatted(catalog, schemaName, tableName);

        try {
            environment.executeTrinoUpdate("CREATE SCHEMA %s.%s WITH (location = '%s/%s')".formatted(catalog, schemaName, environment.getWarehouseDirectory(), schemaName));
            // Use a managed table in a uniquely owned schema so DROP TABLE removes the data and log files on cloud storage
            environment.executeTrinoUpdate(
                    "CREATE TABLE %s (id bigint, part varchar) WITH (%s = ARRAY['part'])"
                            .formatted(qualifiedTable, partitioningPropertyName));
            environment.executeTrinoUpdate(
                    """
                    INSERT INTO %s VALUES
                    (1, 'with space'),
                    (2, 'with%%percent'),
                    (3, 'with:colon'),
                    (4, 'with/slash'),
                    (5, 'with=equal'),
                    (6, 'with?question'),
                    (7, 'with!exclamation')
                    """.formatted(qualifiedTable));
            assertThat(environment.executeTrino("SELECT * FROM " + qualifiedTable))
                    .containsOnly(
                            row(1L, "with space"),
                            row(2L, "with%percent"),
                            row(3L, "with:colon"),
                            row(4L, "with/slash"),
                            row(5L, "with=equal"),
                            row(6L, "with?question"),
                            row(7L, "with!exclamation"));
            assertThat(environment.executeTrino("SELECT DISTINCT \"$path\" FROM " + qualifiedTable).rows())
                    .hasSize(7);
        }
        finally {
            environment.executeTrinoUpdate("DROP TABLE IF EXISTS " + qualifiedTable);
            environment.executeTrinoUpdate("DROP SCHEMA IF EXISTS %s.%s".formatted(catalog, schemaName));
        }
    }

    public static void verifySparkCompatibilityOnTrinoCreatedTable(TableFormatsTestEnvironment environment, String catalog, String sparkCatalog)
    {
        String schemaName = "test_compat_" + randomNameSuffix();
        String baseTableName = "trino_created_table_using_parquet_" + randomNameSuffix();
        String sparkTableName = format("%s.%s.%s", sparkCatalog, schemaName, baseTableName);
        String trinoTableName = format("%s.%s.%s", catalog, schemaName, baseTableName);
        String partitioningProperty = catalog.equals("iceberg") ? "partitioning" : "partitioned_by";
        try {
            environment.executeTrinoUpdate(format("CREATE SCHEMA %s.%s WITH (location = '%s/%s')", catalog, schemaName, environment.getWarehouseDirectory(), schemaName));

            environment.executeTrinoUpdate(format(
                    "CREATE TABLE %s (a_boolean boolean, a_varchar varchar) WITH (format = 'PARQUET', %s = ARRAY['a_varchar'])",
                    trinoTableName,
                    partitioningProperty));
            environment.executeTrinoUpdate(
                    """
                    INSERT INTO %s VALUES
                    (true, 'test data'),
                    (true, 'with:colon'),
                    (false, 'with/slash'),
                    (true, 'with=equal'),
                    (false, 'with?question'),
                    (true, 'with%%percent')
                    """.formatted(trinoTableName));

            List<Row> expected = List.of(
                    row(true, "test data"),
                    row(true, "with:colon"),
                    row(false, "with/slash"),
                    row(true, "with=equal"),
                    row(false, "with?question"),
                    row(true, "with%percent"));
            assertThat(environment.executeTrino("SELECT * FROM " + trinoTableName)).containsOnly(expected.toArray(Row[]::new));
            assertThat(environment.executeSpark("SELECT * FROM " + sparkTableName)).containsOnly(expected.toArray(Row[]::new));
        }
        finally {
            environment.executeTrinoUpdate("DROP TABLE IF EXISTS " + trinoTableName);
            environment.executeTrinoUpdate(format("DROP SCHEMA IF EXISTS %s.%s", catalog, schemaName));
        }
    }
}
