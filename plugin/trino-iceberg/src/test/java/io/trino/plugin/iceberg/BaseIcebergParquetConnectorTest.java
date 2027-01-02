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
import io.trino.execution.QueryManagerConfig;
import io.trino.filesystem.Location;
import io.trino.operator.OperatorStats;
import io.trino.parquet.metadata.ParquetMetadata;
import io.trino.testing.MaterializedResult;
import io.trino.testing.QueryRunner;
import io.trino.testing.QueryRunner.MaterializedResultWithPlan;
import io.trino.testing.sql.TestTable;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static com.google.common.collect.MoreCollectors.onlyElement;
import static io.trino.plugin.iceberg.IcebergFileFormat.PARQUET;
import static io.trino.plugin.iceberg.IcebergTestUtils.checkParquetFileSorting;
import static io.trino.plugin.iceberg.IcebergTestUtils.getParquetFileMetadata;
import static io.trino.plugin.iceberg.IcebergTestUtils.withSmallRowGroups;
import static io.trino.testing.QueryAssertions.assertEqualsIgnoreOrder;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static java.time.ZoneOffset.UTC;
import static org.assertj.core.api.Assertions.assertThat;

public abstract class BaseIcebergParquetConnectorTest
        extends BaseIcebergConnectorTest
{
    public BaseIcebergParquetConnectorTest(int formatVersion)
    {
        super(PARQUET, formatVersion);
    }

    @Override
    protected boolean supportsIcebergFileStatistics(String typeName)
    {
        return true;
    }

    @Override
    protected boolean supportsRowGroupStatistics(String typeName)
    {
        return !(typeName.equalsIgnoreCase("varbinary") ||
                typeName.equalsIgnoreCase("time") ||
                typeName.equalsIgnoreCase("time(6)") ||
                typeName.equalsIgnoreCase("timestamp(3) with time zone") ||
                typeName.equalsIgnoreCase("timestamp(6) with time zone"));
    }

    @Test
    public void testRowGroupResetDictionary()
    {
        try (TestTable table = newTrinoTable(
                "test_row_group_reset_dictionary",
                "(plain_col varchar, dict_col int) WITH (parquet_writer_row_group_size = '1kB')")) {
            String tableName = table.getName();
            String values = IntStream.range(0, 100)
                    .mapToObj(i -> "('ABCDEFGHIJ" + i + "' , " + (i < 20 ? "1" : "null") + ")")
                    .collect(Collectors.joining(", "));
            assertUpdate(withSmallRowGroups(getSession()), "INSERT INTO " + tableName + " VALUES " + values, 100);

            MaterializedResult result = getDistributedQueryRunner().execute("SELECT * FROM " + tableName);
            assertThat(result.getRowCount()).isEqualTo(100);
        }
    }

    @Override
    protected Optional<SetColumnTypeSetup> filterSetColumnTypesDataProvider(SetColumnTypeSetup setup)
    {
        switch ("%s -> %s".formatted(setup.sourceColumnType(), setup.newColumnType())) {
            case "row(x integer) -> row(\"y\" integer)" -> {
                // TODO https://github.com/trinodb/trino/issues/15822 The connector returns incorrect NULL when a field in row type doesn't exist in Parquet files
                return Optional.of(setup.withNewValueLiteral("NULL"));
            }
        }
        return super.filterSetColumnTypesDataProvider(setup);
    }

    @Override
    protected Optional<SetColumnTypeSetup> filterSetFieldTypesDataProvider(SetColumnTypeSetup setup)
    {
        switch ("%s -> %s".formatted(setup.sourceColumnType(), setup.newColumnType())) {
            case "row(x integer) -> row(\"y\" integer)" -> {
                // TODO https://github.com/trinodb/trino/issues/15822 The connector returns incorrect NULL when a field in row type doesn't exist in Parquet files
                // Skip this test entirely, as the newValueLiteral is always wrapped in a row
                return Optional.empty();
            }
        }
        return super.filterSetColumnTypesDataProvider(setup);
    }

    @Test
    public void testIgnoreParquetStatistics()
    {
        try (TestTable table = newTrinoTable(
                "test_ignore_parquet_statistics",
                "WITH (sorted_by = ARRAY['custkey'], parquet_writer_row_group_size = '1kB') AS TABLE tpch.tiny.customer WITH NO DATA")) {
            assertUpdate(
                    withSmallRowGroups(getSession()),
                    "INSERT INTO " + table.getName() + " TABLE tpch.tiny.customer",
                    "VALUES 1500");

            @Language("SQL") String query = "SELECT * FROM " + table.getName() + " WHERE custkey = 100";

            QueryRunner queryRunner = getDistributedQueryRunner();
            MaterializedResultWithPlan resultWithoutParquetStatistics = queryRunner.executeWithPlan(
                    Session.builder(getSession())
                            .setCatalogSessionProperty(getSession().getCatalog().orElseThrow(), "parquet_ignore_statistics", "true")
                            .build(),
                    query);
            OperatorStats queryStatsWithoutParquetStatistics = getOperatorStats(resultWithoutParquetStatistics.queryId());
            assertThat(queryStatsWithoutParquetStatistics.getPhysicalInputPositions()).isGreaterThan(0);

            MaterializedResultWithPlan resultWithParquetStatistics = queryRunner.executeWithPlan(getSession(), query);
            OperatorStats queryStatsWithParquetStatistics = getOperatorStats(resultWithParquetStatistics.queryId());
            assertThat(queryStatsWithParquetStatistics.getPhysicalInputPositions()).isGreaterThan(0);
            assertThat(queryStatsWithParquetStatistics.getPhysicalInputPositions())
                    .isLessThan(queryStatsWithoutParquetStatistics.getPhysicalInputPositions());

            assertEqualsIgnoreOrder(resultWithParquetStatistics.result(), resultWithoutParquetStatistics.result());
        }
    }

    @Test
    void testFileBoundsWithNaNInOneRowGroup()
    {
        for (String type : List.of("double", "real")) {
            try (TestTable table = newTrinoTable(
                    "test_file_bounds_nan_",
                    "(x %1$s, nested ROW(y %1$s)) WITH (parquet_writer_row_group_size = '1kB')".formatted(type))) {
                // NaN and 1002 are in the first row group, the other row groups have only values below 2
                assertUpdate(
                        withSmallRowGroups(getSession()),
                        """
                        INSERT INTO %1$s
                        SELECT CAST(v AS %2$s), ROW(CAST(v AS %2$s))
                        FROM (
                            SELECT CASE n WHEN 1 THEN nan() WHEN 2 THEN 1002e0 ELSE n / 1000e0 END v
                            FROM UNNEST(sequence(1, 1000)) t(n))
                        """.formatted(table.getName(), type),
                        1000);
                assertMultipleRowGroups(table.getName());

                assertThat(query("SELECT x FROM " + table.getName() + " WHERE x = 1002"))
                        .matches("VALUES CAST(1002 AS " + type + ")");
                assertThat(query("SELECT nested.y FROM " + table.getName() + " WHERE nested.y > 1000"))
                        .matches("VALUES CAST(1002 AS " + type + ")");
                assertQuery("SELECT count(*) FROM " + table.getName() + " WHERE is_nan(x)", "VALUES 1");
                assertThat(query("SELECT lower_bounds[1], upper_bounds[1], lower_bounds[2], upper_bounds[2] FROM \"" + table.getName() + "$files\""))
                        .matches("VALUES (CAST(NULL AS %1$s), CAST(NULL AS %1$s), CAST(NULL AS %1$s), CAST(NULL AS %1$s))".formatted(type));
            }
        }
    }

    @Test
    void testFileBoundsWithOnlyNullsInOneRowGroup()
    {
        try (TestTable table = newTrinoTable(
                "test_file_bounds_nulls_",
                "(id integer, x double) WITH (parquet_writer_row_group_size = '1kB')")) {
            assertUpdate(
                    withSmallRowGroups(getSession()),
                    "INSERT INTO " + table.getName() + " SELECT n, IF(n > 500, CAST(n AS double)) FROM UNNEST(sequence(1, 1000)) t(n)",
                    1000);
            assertMultipleRowGroups(table.getName());

            assertThat(query("SELECT lower_bounds[2], upper_bounds[2] FROM \"" + table.getName() + "$files\""))
                    .matches("VALUES (501e0, 1000e0)");
        }
    }

    private void assertMultipleRowGroups(String tableName)
    {
        try {
            ParquetMetadata metadata = getParquetFileMetadata(fileSystem.newInputFile(Location.of(getOnlyTableFilePath(tableName))));
            assertThat(metadata.getBlocks()).hasSizeGreaterThan(1);
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Test
    public void testPushdownPredicateToParquetAfterColumnRename()
    {
        try (TestTable table = newTrinoTable(
                "test_pushdown_predicate_statistics",
                "WITH (sorted_by = ARRAY['custkey'], parquet_writer_row_group_size = '1kB') AS TABLE tpch.tiny.customer WITH NO DATA")) {
            assertUpdate(
                    withSmallRowGroups(getSession()),
                    "INSERT INTO " + table.getName() + " TABLE tpch.tiny.customer",
                    "VALUES 1500");

            assertUpdate("ALTER TABLE " + table.getName() + " RENAME COLUMN custkey TO custkey1");

            QueryRunner queryRunner = getDistributedQueryRunner();
            MaterializedResultWithPlan resultWithoutPredicate = queryRunner.executeWithPlan(getSession(), "TABLE " + table.getName());
            OperatorStats queryStatsWithoutPredicate = getOperatorStats(resultWithoutPredicate.queryId());
            assertThat(queryStatsWithoutPredicate.getPhysicalInputPositions()).isGreaterThan(0);
            assertThat(resultWithoutPredicate.result()).hasSize(1500);

            @Language("SQL") String selectiveQuery = "SELECT * FROM " + table.getName() + " WHERE custkey1 = 100";
            MaterializedResultWithPlan selectiveQueryResult = queryRunner.executeWithPlan(getSession(), selectiveQuery);
            OperatorStats queryStatsSelectiveQuery = getOperatorStats(selectiveQueryResult.queryId());
            assertThat(queryStatsSelectiveQuery.getPhysicalInputPositions()).isGreaterThan(0);
            assertThat(queryStatsSelectiveQuery.getPhysicalInputPositions())
                    .isLessThan(queryStatsWithoutPredicate.getPhysicalInputPositions());
            assertThat(selectiveQueryResult.result()).hasSize(1);
        }
    }

    @Test
    void testTableChangesOnMultiRowGroups()
            throws Exception
    {
        try (TestTable table = newTrinoTable(
                "test_table_changes_function_multi_row_groups_",
                "WITH (parquet_writer_row_group_size = '" + getTableChangesParquetRowGroupSize() + "') AS SELECT orderkey, partkey, suppkey FROM tpch.tiny.lineitem WITH NO DATA")) {
            long initialSnapshot = getMostRecentSnapshotId(table.getName());
            assertUpdate("INSERT INTO %s SELECT orderkey, partkey, suppkey FROM tpch.tiny.lineitem".formatted(table.getName()), 60175L);
            long snapshotAfterInsert = getMostRecentSnapshotId(table.getName());
            DateTimeFormatter instantMillisFormatter = DateTimeFormatter.ofPattern("uuuu-MM-dd'T'HH:mm:ss.SSSVV").withZone(UTC);
            String snapshotAfterInsertTime = getSnapshotTime(table.getName(), snapshotAfterInsert).format(instantMillisFormatter);

            // make sure splits are processed in more than one batch
            // Decrease parquet row groups size or add more columns if this test fails
            String filePath = getOnlyTableFilePath(table.getName());
            ParquetMetadata parquetMetadata = getParquetFileMetadata(fileSystem.newInputFile(Location.of(filePath)));
            int blocksSize = parquetMetadata.getBlocks().size();
            int splitBatchSize = getTableChangesSplitBatchSize();
            assertThat(blocksSize).isGreaterThan(splitBatchSize);

            assertQuery(
                    """
                    SELECT orderkey, partkey, suppkey, _change_type, _change_version_id, to_iso8601(_change_timestamp), _change_ordinal
                    FROM TABLE(system.table_changes(CURRENT_SCHEMA, '%s', %s, %s))
                    """.formatted(table.getName(), initialSnapshot, snapshotAfterInsert),
                    "SELECT orderkey, partkey, suppkey, 'insert', %s, '%s', 0 FROM lineitem".formatted(snapshotAfterInsert, snapshotAfterInsertTime));
        }
    }

    @Test
    void testTableChangesReportsMemoryUsage()
    {
        try (TestTable table = newTrinoTable("test_table_changes_memory_", "AS SELECT CAST(1 AS integer) id, CAST('a' AS varchar) value WITH NO DATA")) {
            long initialSnapshot = getMostRecentSnapshotId(table.getName());
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (1, 'a'), (2, 'b')", 2);
            long snapshotAfterInsert = getMostRecentSnapshotId(table.getName());
            assertQueryStats(
                    getSession(),
                    "SELECT * FROM TABLE(system.table_changes(CURRENT_SCHEMA, '%s', %s, %s))".formatted(table.getName(), initialSnapshot, snapshotAfterInsert),
                    queryStats -> assertThat(queryStats.getOperatorSummaries().stream()
                            .filter(summary -> summary.getOperatorType().equals("LeafTableFunctionOperator"))
                            .collect(onlyElement())
                            .getPeakUserMemoryReservation().toBytes())
                            .isGreaterThan(0),
                    _ -> {});
        }
    }

    protected int getTableChangesSplitBatchSize()
    {
        return new QueryManagerConfig().getScheduleSplitBatchSize();
    }

    protected String getTableChangesParquetRowGroupSize()
    {
        return "256B";
    }

    private String getOnlyTableFilePath(String tableName)
    {
        return (String) computeScalar("SELECT file_path FROM \"" + tableName + "$files\"");
    }

    private long getMostRecentSnapshotId(String tableName)
    {
        return (long) computeScalar("SELECT snapshot_id FROM \"" + tableName + "$snapshots\" ORDER BY committed_at DESC LIMIT 1");
    }

    private ZonedDateTime getSnapshotTime(String tableName, long snapshotId)
    {
        return (ZonedDateTime) computeScalar("SELECT committed_at FROM \"" + tableName + "$snapshots\" WHERE snapshot_id = " + snapshotId);
    }

    @Test
    public void testCtasReadingFromParquetTableWithNestedRowFieldNotPresentInDataFile()
    {
        // Regression test for https://github.com/trinodb/trino/issues/9264
        String targetTable = "test_nested_missing_row_field_target_" + randomNameSuffix();
        try (TestTable source = newTrinoTable(
                "test_nested_missing_row_field_source_",
                "WITH (format = 'PARQUET') AS SELECT CAST(ROW(1, ROW(2, 3)) AS ROW(foo BIGINT, a_sub_struct ROW(x BIGINT, y BIGINT))) AS a_struct")) {
            assertUpdate("ALTER TABLE " + source.getName() + " ADD COLUMN a_struct.a_sub_struct_2 ROW(z BIGINT)");
            assertUpdate(
                    "INSERT INTO " + source.getName() +
                            " SELECT CAST(ROW(1, ROW(2, 3), ROW(4)) AS ROW(foo BIGINT, a_sub_struct ROW(x BIGINT, y BIGINT), a_sub_struct_2 ROW(z BIGINT))) AS a_struct",
                    1);
            assertUpdate("CREATE TABLE " + targetTable + " WITH (format = 'PARQUET') AS SELECT * FROM " + source.getName(), 2);
            try {
                assertThat(query("SELECT a_struct FROM " + targetTable))
                        .matches(
                                """
                                VALUES
                                    ROW(CAST(ROW(1, ROW(2, 3), NULL) AS ROW(foo BIGINT, a_sub_struct ROW(x BIGINT, y BIGINT), a_sub_struct_2 ROW(z BIGINT)))),
                                    ROW(CAST(ROW(1, ROW(2, 3), ROW(4)) AS ROW(foo BIGINT, a_sub_struct ROW(x BIGINT, y BIGINT), a_sub_struct_2 ROW(z BIGINT))))
                                """);
            }
            finally {
                assertUpdate("DROP TABLE IF EXISTS " + targetTable);
            }
        }
    }

    @Override
    protected boolean isFileSorted(String path, String sortColumnName)
    {
        return checkParquetFileSorting(fileSystem.newInputFile(Location.of(path)), sortColumnName);
    }
}
