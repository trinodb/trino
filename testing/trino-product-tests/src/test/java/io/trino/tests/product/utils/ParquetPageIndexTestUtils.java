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
package io.trino.tests.product.utils;

import com.google.common.collect.ImmutableList;
import io.trino.testing.containers.environment.ProductTestEnvironment;
import io.trino.testing.containers.environment.QueryResult;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;

import static io.trino.testing.containers.environment.QueryResultAssert.assertThat;

public final class ParquetPageIndexTestUtils
{
    private ParquetPageIndexTestUtils() {}

    public static void assertPageIndexReads(ProductTestEnvironment environment, Statement reader, String catalog, String tableName, String properties)
            throws SQLException
    {
        String source =
                """
                SELECT id, CAST(id AS varchar) AS payload,
                       IF(id % 3 = 0, NULL, id % 8011) AS nullable_key,
                       IF(id % 7 = 0, NULL, ARRAY[id, -id]) AS items
                FROM TABLE(system.builtin.sequence(start => 1, stop => 120000)) t(id)
                """;
        String table = catalog + ".default." + tableName;
        try (Connection connection = environment.createTrinoConnection();
                Statement writer = connection.createStatement()) {
            writer.execute("SET SESSION " + catalog + ".parquet_writer_page_index_enabled = true");
            writer.execute("SET SESSION " + catalog + ".parquet_writer_page_value_count = 1024");
            writer.execute("SET SESSION redistribute_writes = false");
            try {
                writer.execute("CREATE TABLE " + table + " WITH (" + properties + ") AS " + source + " ORDER BY id");
                for (String predicate : ImmutableList.of("id BETWEEN 59999 AND 60011", "nullable_key = 7919", "id > 119981")) {
                    String projections = "id, payload, nullable_key, items[%d]";
                    // Spark and Hive array subscripts start at zero. Trino's start at one.
                    String expected = "SELECT " + projections.formatted(1) + " FROM (" + source + ") t WHERE " + predicate;
                    String actual = "SELECT " + projections.formatted(0) + " FROM default." + tableName + " WHERE " + predicate;
                    try (ResultSet rows = reader.executeQuery(actual)) {
                        assertThat(QueryResult.forResultSet(rows)).hasSameRowsAs(environment.executeTrino(expected));
                    }
                }
            }
            finally {
                writer.execute("DROP TABLE IF EXISTS " + table);
            }
        }
    }
}
