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
package io.trino.plugin.hive.statistics;

import com.google.common.collect.ImmutableList;
import io.trino.Session;
import io.trino.filesystem.Location;
import io.trino.plugin.hive.HiveQueryRunner;
import io.trino.plugin.hive.HiveStorageFormat;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.MaterializedResult;
import io.trino.testing.MaterializedRow;
import io.trino.testing.QueryRunner;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Objects;

import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.MoreCollectors.onlyElement;
import static io.trino.SystemSessionProperties.SCALE_WRITERS;
import static io.trino.SystemSessionProperties.TASK_MAX_WRITER_COUNT;
import static io.trino.SystemSessionProperties.TASK_MIN_WRITER_COUNT;
import static io.trino.SystemSessionProperties.TASK_SCALE_WRITERS_ENABLED;
import static io.trino.plugin.hive.HiveQueryRunner.HIVE_CATALOG;
import static io.trino.plugin.hive.HiveQueryRunner.TPCH_SCHEMA;
import static io.trino.plugin.hive.HiveStorageFormat.ORC;
import static io.trino.plugin.hive.HiveStorageFormat.TEXTFILE;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.testing.MaterializedResult.DEFAULT_PRECISION;
import static io.trino.testing.MaterializedResult.resultBuilder;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static io.trino.tpch.TpchTable.NATION;
import static java.util.Locale.ENGLISH;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.withinPercentage;

public class TestFileMetadataStatistics
        extends AbstractTestQueryFramework
{
    private static final String COLUMN_VALUES = "SELECT * FROM (VALUES " +
            "(TINYINT '1', SMALLINT '10', 100, BIGINT '1000', REAL '1.5', DOUBLE '2.5', DECIMAL '1.23', CAST('12345678901234567890.123' AS decimal(25, 3)), " +
            "    DATE '2020-01-01', TIMESTAMP '2020-01-01 00:00:00.000', true, rpad('', 100, 'a'), to_utf8(rpad('', 50, 'b'))), " +
            "(TINYINT '2', SMALLINT '20', 200, BIGINT '2000', REAL '-1.5', DOUBLE '-2.5', DECIMAL '4.56', CAST('-1' AS decimal(25, 3)), " +
            "    DATE '2021-06-15', TIMESTAMP '2021-06-15 12:00:00.000', false, rpad('', 200, 'c'), to_utf8(rpad('', 100, 'd'))), " +
            "(TINYINT '3', SMALLINT '30', 300, BIGINT '3000', REAL '0.25', DOUBLE '1e10', DECIMAL '-7.89', CAST('0.001' AS decimal(25, 3)), " +
            "    DATE '2019-12-31', TIMESTAMP '2019-12-31 23:59:59.999', true, rpad('', 300, 'e'), to_utf8(rpad('', 150, 'f'))), " +
            "(NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)) " +
            "AS t(c_tinyint, c_smallint, c_integer, c_bigint, c_real, c_double, c_short_decimal, c_long_decimal, c_date, c_timestamp, c_boolean, c_varchar, c_varbinary)";
    private static final Map<String, Double> COLUMN_DATA_SIZES = Map.of("c_varchar", 600.0, "c_varbinary", 300.0);

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        return HiveQueryRunner.builder()
                // create nation so tpch schema got created
                .setInitialTables(ImmutableList.of(NATION))
                .setWorkerCount(0)
                .build();
    }

    @ParameterizedTest
    @EnumSource(names = {"PARQUET", "ORC"})
    public void testNoStatistics(HiveStorageFormat format)
    {
        String tableName = createColumnValuesTable("test_no_statistics", format);
        dropStatistics(tableName);

        assertColumnValuesStatistics(computeActual(fileMetadataStatisticsSession(), "SHOW STATS FOR " + tableName), format);

        assertUpdate("DROP TABLE " + tableName);
    }

    @ParameterizedTest
    @EnumSource(names = {"PARQUET", "ORC"})
    public void testRowCountOnly(HiveStorageFormat format)
            throws IOException
    {
        String tableName = createColumnValuesTable("test_row_count_only", format);
        dropStatistics(tableName);
        assertUpdate("ANALYZE " + tableName + " WITH (columns = ARRAY[])", 4);

        assertNoColumnStatistics(computeActual("SHOW STATS FOR " + tableName), 4.0);
        assertColumnValuesStatistics(computeActual(fileMetadataStatisticsSession(), "SHOW STATS FOR " + tableName), format);

        // a file added outside of Trino doubles the row count in the files, but the metastore row count wins
        copyDataFile(tableName);
        assertThat(computeScalar("SELECT count(*) FROM " + tableName)).isEqualTo(8L);
        assertColumnValuesStatistics(computeActual(fileMetadataStatisticsSession(), "SHOW STATS FOR " + tableName), format);

        assertUpdate("DROP TABLE " + tableName);
    }

    @ParameterizedTest
    @EnumSource(names = {"PARQUET", "ORC"})
    public void testFullStatistics(HiveStorageFormat format)
    {
        String tableName = createColumnValuesTable("test_full_statistics", format);
        assertUpdate("ANALYZE " + tableName, 4);

        MaterializedResult expected = computeActual("SHOW STATS FOR " + tableName);
        assertThat(statisticsRow(expected, "c_bigint").getField(2)).isEqualTo(3.0);
        assertThat(computeActual(fileMetadataStatisticsSession(), "SHOW STATS FOR " + tableName).getMaterializedRows())
                .containsExactlyElementsOf(expected.getMaterializedRows());

        assertUpdate("DROP TABLE " + tableName);
    }

    @ParameterizedTest
    @EnumSource(names = {"PARQUET", "ORC"})
    public void testPartitionedTable(HiveStorageFormat format)
    {
        String tableName = "test_partitioned_" + format.name().toLowerCase(ENGLISH) + "_" + randomNameSuffix();
        assertUpdate(
                "CREATE TABLE " + tableName + " WITH (format = '" + format + "', partitioned_by = ARRAY['regionkey']) AS " +
                        "SELECT nationkey, name, comment, regionkey FROM tpch.tiny.nation",
                25);
        MaterializedResult expected = computeActual("SHOW STATS FOR " + tableName);
        dropStatistics(tableName);

        MaterializedResult actual = computeActual(fileMetadataStatisticsSession(), "SHOW STATS FOR " + tableName);
        assertThat(statisticsRow(actual, "regionkey")).isEqualTo(statisticsRow(expected, "regionkey"));
        assertThat(statisticsRow(actual, null)).isEqualTo(statisticsRow(expected, null));
        assertThat(statisticsRow(actual, "nationkey")).isEqualTo(new MaterializedRow(DEFAULT_PRECISION, "nationkey", null, null, 0.0, null, "0", "24"));
        assertThat(statisticsRow(actual, "name").getField(3)).isEqualTo(0.0);
        assertThat(statisticsRow(actual, "comment").getField(3)).isEqualTo(0.0);
        if (format == ORC) {
            assertThat(dataSizes(actual)).isEqualTo(Map.of("name", 177.0, "comment", 1857.0));
        }
        else {
            assertThat(dataSizes(actual)).containsOnlyKeys("name", "comment");
            assertThat(dataSizes(actual).get("name")).isGreaterThanOrEqualTo(177.0);
            assertThat(dataSizes(actual).get("comment")).isGreaterThanOrEqualTo(1857.0);
        }

        assertUpdate("DROP TABLE " + tableName);
    }

    @ParameterizedTest
    @EnumSource(names = {"PARQUET", "ORC"})
    public void testSampling(HiveStorageFormat format)
            throws IOException
    {
        String tableName = "test_sampling_" + format.name().toLowerCase(ENGLISH) + "_" + randomNameSuffix();
        Session singleWriter = Session.builder(getSession())
                .setSystemProperty(SCALE_WRITERS, "false")
                .setSystemProperty(TASK_SCALE_WRITERS_ENABLED, "false")
                .setSystemProperty(TASK_MIN_WRITER_COUNT, "1")
                .setSystemProperty(TASK_MAX_WRITER_COUNT, "1")
                .build();
        assertUpdate(singleWriter, "CREATE TABLE " + tableName + " WITH (format = '" + format + "') AS SELECT orderkey, comment FROM tpch.tiny.orders", 15000);
        // copies keep the files identical, which separate inserts do not guarantee
        for (int i = 0; i < 4; i++) {
            copyDataFile(tableName);
        }
        assertThat(computeScalar("SELECT count(DISTINCT \"$path\") FROM " + tableName)).isEqualTo(5L);
        assertThat(computeScalar("SELECT count(*) FROM " + tableName)).isEqualTo(75000L);
        dropStatistics(tableName);

        Session sampling = Session.builder(fileMetadataStatisticsSession())
                .setCatalogSessionProperty(HIVE_CATALOG, "file_metadata_statistics_max_files", "1")
                .build();
        MaterializedResult statistics = computeActual(sampling, "SHOW STATS FOR " + tableName);
        assertThat((Double) statisticsRow(statistics, null).getField(4)).isCloseTo(75000.0, withinPercentage(1));
        assertThat(statisticsRow(statistics, "orderkey")).isEqualTo(new MaterializedRow(DEFAULT_PRECISION, "orderkey", null, null, 0.0, null, "1", "60000"));

        assertUpdate("DROP TABLE " + tableName);
    }

    @ParameterizedTest
    @EnumSource(names = {"PARQUET", "ORC"})
    public void testPropertyDisabled(HiveStorageFormat format)
    {
        String tableName = createColumnValuesTable("test_property_disabled", format);
        dropStatistics(tableName);

        assertNoColumnStatistics(computeActual("SHOW STATS FOR " + tableName), null);

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testUnsupportedFormat()
    {
        String tableName = createColumnValuesTable("test_unsupported_format", TEXTFILE);
        dropStatistics(tableName);

        assertNoColumnStatistics(computeActual(fileMetadataStatisticsSession(), "SHOW STATS FOR " + tableName), null);

        assertUpdate("DROP TABLE " + tableName);
    }

    private String createColumnValuesTable(String prefix, HiveStorageFormat format)
    {
        String tableName = prefix + "_" + format.name().toLowerCase(ENGLISH) + "_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " WITH (format = '" + format + "') AS " + COLUMN_VALUES, 4);
        return tableName;
    }

    private void assertColumnValuesStatistics(MaterializedResult statistics, HiveStorageFormat format)
    {
        MaterializedResult expected = resultBuilder(VARCHAR, DOUBLE, DOUBLE, DOUBLE, VARCHAR, VARCHAR)
                // the Trino ORC writer does not record the minimum and maximum of tinyint columns
                .row("c_tinyint", null, 0.25, null, format == ORC ? null : "1", format == ORC ? null : "3")
                .row("c_smallint", null, 0.25, null, "10", "30")
                .row("c_integer", null, 0.25, null, "100", "300")
                .row("c_bigint", null, 0.25, null, "1000", "3000")
                .row("c_real", null, 0.25, null, "-1.5", "1.5")
                .row("c_double", null, 0.25, null, "-2.5", "1.0E10")
                .row("c_short_decimal", null, 0.25, null, "-7.89", "4.56")
                .row("c_long_decimal", null, 0.25, null, "-1.0", "1.2345678901234567E19")
                .row("c_date", null, 0.25, null, "2019-12-31", "2021-06-15")
                .row("c_timestamp", null, 0.25, null, null, null)
                .row("c_boolean", null, 0.25, null, null, null)
                .row("c_varchar", null, 0.25, null, null, null)
                .row("c_varbinary", null, 0.25, null, null, null)
                .row(null, null, null, 4.0, null, null)
                .build();
        assertThat(statistics.exceptColumns("data_size").getMaterializedRows())
                .containsExactlyElementsOf(expected.getMaterializedRows());

        Map<String, Double> dataSizes = dataSizes(statistics);
        if (format == ORC) {
            assertThat(dataSizes).isEqualTo(COLUMN_DATA_SIZES);
            return;
        }
        // Parquet sizes are uncompressed column chunk sizes, which add length prefixes and page headers to the values
        assertThat(dataSizes).containsOnlyKeys(COLUMN_DATA_SIZES.keySet());
        COLUMN_DATA_SIZES.forEach((column, size) -> assertThat(dataSizes.get(column)).isBetween(size, size * 1.25));
    }

    private static void assertNoColumnStatistics(MaterializedResult statistics, Double rowCount)
    {
        assertThat(statistics.getMaterializedRows())
                .hasSize(14)
                .filteredOn(row -> row.getField(0) != null)
                .allSatisfy(row -> assertThat(row.getFields().subList(1, row.getFieldCount())).containsOnlyNulls());
        assertThat(statisticsRow(statistics, null).getField(4)).isEqualTo(rowCount);
    }

    private static MaterializedRow statisticsRow(MaterializedResult statistics, String columnName)
    {
        return statistics.getMaterializedRows().stream()
                .filter(row -> Objects.equals(row.getField(0), columnName))
                .collect(onlyElement());
    }

    private static Map<String, Double> dataSizes(MaterializedResult statistics)
    {
        return statistics.getMaterializedRows().stream()
                .filter(row -> row.getField(0) != null && row.getField(1) != null)
                .collect(toImmutableMap(row -> (String) row.getField(0), row -> (Double) row.getField(1)));
    }

    private void dropStatistics(String tableName)
    {
        assertUpdate("CALL system.drop_stats('%s', '%s')".formatted(TPCH_SCHEMA, tableName));
    }

    private void copyDataFile(String tableName)
            throws IOException
    {
        String path = (String) computeScalar("SELECT \"$path\" FROM " + tableName + " LIMIT 1");
        Path file = getDistributedQueryRunner().getCoordinator().getBaseDataDir()
                .resolve("hive_data")
                .resolve(Location.of(path).path());
        Files.copy(file, file.resolveSibling("copy_" + randomNameSuffix() + "_" + file.getFileName()));
    }

    private Session fileMetadataStatisticsSession()
    {
        return Session.builder(getSession())
                .setCatalogSessionProperty(HIVE_CATALOG, "file_metadata_statistics_enabled", "true")
                .build();
    }
}
