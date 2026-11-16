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
package io.trino.plugin.iceberg;

import com.google.common.collect.ImmutableList;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.QueryRunner;
import io.trino.testing.sql.TestTable;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

final class TestIcebergPartitionValuesScan
        extends AbstractTestQueryFramework
{
    // 3 partitions with 4 rows each
    private static final String ROWS =
            """
            VALUES
            (1, 'a', 10), (1, 'a', 11), (1, 'a', 12), (1, 'a', 13),
            (2, 'b', 20), (2, 'b', 21), (2, 'b', 22), (2, 'b', 23),
            (3, NULL, 30), (3, NULL, 31), (3, NULL, 32), (3, NULL, 33)
            """;

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        return IcebergQueryRunner.builder().build();
    }

    @Test
    void testCardinalityInsensitiveAggregations()
    {
        try (TestTable table = partitionedTable()) {
            assertScansPartitionValues("SELECT min(p), max(p) FROM " + table.getName(), "VALUES (1, 3)");
            assertScansPartitionValues("SELECT min(s), max(s) FROM " + table.getName(), "VALUES ('a', 'b')");
            assertScansPartitionValues("SELECT count(DISTINCT p) FROM " + table.getName(), "VALUES 3");
            assertScansPartitionValues("SELECT count(DISTINCT p + 5) FROM " + table.getName(), "VALUES 3");
            assertScansPartitionValues("SELECT DISTINCT p, s FROM " + table.getName(), "VALUES (1, 'a'), (2, 'b'), (3, NULL)");
            assertScansPartitionValues("SELECT p, count(DISTINCT s) FROM " + table.getName() + " GROUP BY p", "VALUES (1, 1), (2, 1), (3, 0)");
            assertScansPartitionValues("SELECT approx_distinct(p) FROM " + table.getName(), "VALUES 3");
            assertScansPartitionValues("SELECT max(p) FROM " + table.getName() + " WHERE p < 3", "VALUES 2");
            assertScansPartitionValues("SELECT DISTINCT p FROM " + table.getName() + " LIMIT 10", "VALUES 1, 2, 3");
        }
    }

    @Test
    void testNotApplicable()
    {
        try (TestTable table = partitionedTable()) {
            // non-partition column
            assertScansAllRows("SELECT min(v) FROM " + table.getName(), "VALUES 10");
            // sensitive to cardinality
            assertScansAllRows("SELECT count(*) FROM " + table.getName(), "VALUES 12");
            assertScansAllRows("SELECT sum(p) FROM " + table.getName(), "VALUES 24");
            assertScansAllRows("SELECT count(DISTINCT p) FROM (SELECT p FROM " + table.getName() + " ORDER BY p LIMIT 5)", "VALUES 2");
            // n-value overloads depend on duplicate rows
            assertScansAllRows("SELECT max(p, 5) FROM " + table.getName(), "VALUES ARRAY[3, 3, 3, 3, 2]");
            // filter on a non-partition column
            assertScansAllRows("SELECT max(p) FROM " + table.getName() + " WHERE v < 22", "VALUES 2");
        }
    }

    @Test
    void testDeleteFilesDisableScan()
    {
        try (TestTable table = newTrinoTable(
                "test_partition_values_deletes",
                "(p integer, v integer) WITH (partitioning = ARRAY['p'])",
                ImmutableList.of("1, 10", "2, 20", "3, 30"))) {
            assertUpdate("DELETE FROM " + table.getName() + " WHERE p = 3 AND v = 30", 1);
            assertQuery("SELECT max(p) FROM " + table.getName(), "VALUES 2");
            assertQuery("SELECT count(DISTINCT p) FROM " + table.getName(), "VALUES 2");
        }
    }

    @Test
    void testPartitionEvolution()
    {
        try (TestTable table = newTrinoTable(
                "test_partition_values_evolution",
                "(p integer, v integer)",
                ImmutableList.of("1, 10", "2, 20"))) {
            assertUpdate("ALTER TABLE " + table.getName() + " SET PROPERTIES partitioning = ARRAY['p']");
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (3, 30)", 1);
            assertQuery("SELECT min(p), max(p) FROM " + table.getName(), "VALUES (1, 3)");
        }
    }

    private TestTable partitionedTable()
    {
        return newTrinoTable(
                "test_partition_values_scan",
                "(p, s, v) WITH (partitioning = ARRAY['p', 's']) AS " + ROWS);
    }

    private void assertScansPartitionValues(String sql, String expected)
    {
        assertQueryStats(
                getSession(),
                sql,
                queryStats -> assertThat(queryStats.getPhysicalInputPositions()).describedAs(sql).isLessThanOrEqualTo(3),
                _ -> {});
        assertQuery(sql, expected);
    }

    private void assertScansAllRows(String sql, String expected)
    {
        assertQueryStats(
                getSession(),
                sql,
                queryStats -> assertThat(queryStats.getPhysicalInputPositions()).describedAs(sql).isGreaterThan(3),
                _ -> {});
        assertQuery(sql, expected);
    }
}
