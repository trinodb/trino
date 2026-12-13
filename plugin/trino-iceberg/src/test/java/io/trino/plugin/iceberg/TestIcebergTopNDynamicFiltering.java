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

import io.trino.Session;
import io.trino.operator.OperatorStats;
import io.trino.spi.QueryId;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.QueryRunner;
import io.trino.testing.sql.TestTable;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.Test;

import java.util.List;

import static com.google.common.collect.MoreCollectors.onlyElement;
import static io.trino.SystemSessionProperties.ENABLE_TOPN_DYNAMIC_FILTERING;
import static io.trino.SystemSessionProperties.SCALE_WRITERS;
import static io.trino.SystemSessionProperties.TASK_MAX_WRITER_COUNT;
import static io.trino.SystemSessionProperties.TASK_MIN_WRITER_COUNT;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static org.assertj.core.api.Assertions.assertThat;

final class TestIcebergTopNDynamicFiltering
        extends AbstractTestQueryFramework
{
    private static final int ROW_GROUP_COUNT = 8;
    private static final int ROWS_PER_ROW_GROUP = 1000;
    private static final int ROW_COUNT = ROW_GROUP_COUNT * ROWS_PER_ROW_GROUP;

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        return IcebergQueryRunner.builder()
                .setWorkerCount(0)
                // Run one split at a time, so that a split is opened after the previous one is processed
                .addExtraProperty("task.initial-splits-per-node", "1")
                .addExtraProperty("task.min-drivers-per-task", "1")
                .addExtraProperty("task.max-drivers-per-task", "1")
                .build();
    }

    @Test
    void testSkipRowGroups()
    {
        try (TestTable table = createSortedTable()) {
            for (@Language("SQL") String query : List.of(
                    // TopN over a table scan
                    "SELECT * FROM %s ORDER BY key LIMIT 3",
                    // TopN over a filter, which the connector does not enforce
                    "SELECT * FROM %s WHERE payload LIKE 'payload%%' ORDER BY key LIMIT 3",
                    // TopN over a projection
                    "SELECT key, upper(payload) FROM %s ORDER BY key LIMIT 3",
                    // TopN on multiple keys
                    "SELECT * FROM %s ORDER BY key, payload LIMIT 3")) {
                String sql = query.formatted(table.getName());
                assertThat(physicalInputPositions(sequentialSplits(false), sql)).isEqualTo(ROW_COUNT);
                // Only the first split is read: the boundary found in its first row group excludes the remaining row groups
                assertThat(physicalInputPositions(sequentialSplits(true), sql)).isEqualTo(ROWS_PER_ROW_GROUP);
                assertThat(query(sequentialSplits(true), sql)).ordered().matches(sequentialSplits(false), sql);
            }
        }
    }

    @Test
    void testBoundaryOfAnotherSortKey()
    {
        try (TestTable table = createSortedTable()) {
            // The first sort key does not have a column in the table scan
            String sql = "SELECT * FROM %s ORDER BY key + 1 LIMIT 3".formatted(table.getName());
            assertThat(physicalInputPositions(sequentialSplits(true), sql)).isEqualTo(ROW_COUNT);
            assertThat(query(sequentialSplits(true), sql)).ordered().matches(sequentialSplits(false), sql);
        }
    }

    @Test
    void testResultsMatch()
    {
        String tableName = "test_topn_dynamic_filtering_results_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " (" +
                "key bigint, " +
                "nullable_bigint bigint, " +
                "short_varchar varchar(10), " +
                "date_value date, " +
                "timestamp_value timestamp(6), " +
                "timestamp_tz_value timestamp(6) with time zone, " +
                "decimal_value decimal(20, 2), " +
                "boolean_value boolean, " +
                "double_value double)");
        // Multiple inserts create multiple files with overlapping ranges of values
        for (int file = 0; file < 5; file++) {
            assertUpdate(
                    """
                    INSERT INTO %s
                    SELECT
                        x,
                        IF(x %% 7 = 0, NULL, x %% 100),
                        CAST('v' || CAST(x %% 1000 AS varchar) AS varchar(10)),
                        DATE '2020-01-01' + x * INTERVAL '1' DAY,
                        TIMESTAMP '2020-01-01 00:00:00.000000' + x * INTERVAL '1' SECOND,
                        TIMESTAMP '2020-01-01 00:00:00.000000 UTC' + x * INTERVAL '1' SECOND,
                        CAST(x AS decimal(20, 2)) / 3,
                        x %% 2 = 0,
                        IF(x %% 11 = 0, nan(), x / 7e0)
                    FROM UNNEST(sequence(%s, %s)) t(x)
                    """.formatted(tableName, file, 2000 + file),
                    2001);
        }

        for (String column : List.of("key", "nullable_bigint", "short_varchar", "date_value", "timestamp_value", "timestamp_tz_value", "decimal_value", "boolean_value", "double_value")) {
            for (String ordering : List.of("ASC NULLS FIRST", "ASC NULLS LAST", "DESC NULLS FIRST", "DESC NULLS LAST")) {
                for (int limit : List.of(1, 5, 50, 1000)) {
                    // The key resolves ties, so the result is deterministic
                    String sql = "SELECT * FROM %s ORDER BY %s %s, key LIMIT %s".formatted(tableName, column, ordering, limit);
                    assertThat(query(topNDynamicFiltering(true), sql))
                            .ordered()
                            .matches(topNDynamicFiltering(false), sql);
                    String filteredSql = "SELECT t.key, t.%s FROM %s t WHERE t.key %% 3 <> 0 ORDER BY t.%s %s, t.key, t.nullable_bigint LIMIT %s".formatted(column, tableName, column, ordering, limit);
                    assertThat(query(topNDynamicFiltering(true), filteredSql))
                            .ordered()
                            .matches(topNDynamicFiltering(false), filteredSql);
                }
            }
        }

        assertUpdate("DROP TABLE " + tableName);
    }

    private TestTable createSortedTable()
    {
        TestTable table = newTrinoTable("test_topn_dynamic_filtering", "(key bigint, payload varchar) WITH (sorted_by = ARRAY['key'])");
        Session singleWriter = Session.builder(getSession())
                .setSystemProperty(SCALE_WRITERS, "false")
                .setSystemProperty(TASK_MIN_WRITER_COUNT, "1")
                .setSystemProperty(TASK_MAX_WRITER_COUNT, "1")
                .setCatalogSessionProperty("iceberg", "parquet_writer_batch_size", "100")
                .setCatalogSessionProperty("iceberg", "parquet_writer_row_group_max_row_count", Integer.toString(ROWS_PER_ROW_GROUP))
                .build();
        assertUpdate(
                singleWriter,
                "INSERT INTO %s SELECT x, 'payload ' || CAST(x AS varchar) FROM UNNEST(sequence(1, %s)) t(x)".formatted(table.getName(), ROW_COUNT),
                ROW_COUNT);
        // A single file sorted on the key, with a row group per split
        assertThat(computeScalar("SELECT cardinality(split_offsets) FROM \"%s$files\"".formatted(table.getName())))
                .isEqualTo((long) ROW_GROUP_COUNT);
        return table;
    }

    private Session topNDynamicFiltering(boolean enabled)
    {
        return Session.builder(getSession())
                .setSystemProperty(ENABLE_TOPN_DYNAMIC_FILTERING, Boolean.toString(enabled))
                .build();
    }

    private Session sequentialSplits(boolean topNDynamicFilteringEnabled)
    {
        return Session.builder(topNDynamicFiltering(topNDynamicFilteringEnabled))
                // A split per row group, which are scheduled in the order of the row groups
                .setCatalogSessionProperty("iceberg", "max_split_size", "1B")
                .build();
    }

    private long physicalInputPositions(Session session, @Language("SQL") String sql)
    {
        QueryId queryId = getDistributedQueryRunner().executeWithPlan(session, sql).queryId();
        OperatorStats scanStats = getDistributedQueryRunner().getCoordinator()
                .getQueryManager()
                .getFullQueryInfo(queryId)
                .getQueryStats()
                .getOperatorSummaries()
                .stream()
                .filter(summary -> summary.getOperatorType().startsWith("TableScan") || summary.getOperatorType().startsWith("Scan"))
                .collect(onlyElement());
        return scanStats.getPhysicalInputPositions();
    }
}
