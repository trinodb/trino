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

import com.google.common.io.Resources;
import io.trino.Session;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.metastore.HiveMetastore;
import io.trino.parquet.metadata.BlockMetadata;
import io.trino.parquet.metadata.ParquetMetadata;
import io.trino.plugin.hive.BaseTestParquetPageSkipping;
import io.trino.testing.QueryRunner;
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.Schema;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.io.FileAppender;
import org.apache.iceberg.mapping.MappingUtil;
import org.apache.iceberg.parquet.Parquet;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.Optional;

import static com.google.common.io.Resources.getResource;
import static io.trino.plugin.iceberg.IcebergQueryRunner.ICEBERG_CATALOG;
import static io.trino.plugin.iceberg.IcebergTestUtils.SESSION;
import static io.trino.plugin.iceberg.IcebergTestUtils.getFileSystemFactory;
import static io.trino.plugin.iceberg.IcebergTestUtils.getHiveMetastore;
import static io.trino.plugin.iceberg.IcebergTestUtils.getParquetFileMetadata;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static java.lang.String.format;
import static org.apache.iceberg.TableProperties.DEFAULT_NAME_MAPPING;
import static org.apache.iceberg.TableProperties.PARQUET_PAGE_ROW_LIMIT;
import static org.apache.iceberg.TableProperties.PARQUET_PAGE_SIZE_BYTES;
import static org.apache.iceberg.TableProperties.PARQUET_ROW_GROUP_SIZE_BYTES;
import static org.apache.iceberg.mapping.NameMappingParser.toJson;
import static org.apache.parquet.column.ParquetProperties.WriterVersion.PARQUET_2_0;
import static org.assertj.core.api.Assertions.assertThat;

public class TestIcebergParquetPageSkipping
        extends BaseTestParquetPageSkipping
{
    private TrinoFileSystem fileSystem;
    private HiveMetastore metastore;

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        return IcebergQueryRunner.builder()
                .addIcebergProperty("iceberg.file-format", "PARQUET")
                .addIcebergProperty("parquet.use-column-index", "true")
                .addIcebergProperty("parquet.max-buffer-size", "1MB")
                .build();
    }

    @BeforeAll
    public void setUp()
    {
        fileSystem = getFileSystemFactory(getQueryRunner()).create(SESSION);
        metastore = getHiveMetastore(getQueryRunner());
    }

    @Override
    protected String createTableWithDataFile(String tableNamePrefix, String columnsDefinition, String resourceFileName)
            throws Exception
    {
        String tableName = tableName(tableNamePrefix);
        assertUpdate(format("CREATE TABLE %s %s WITH (format = 'PARQUET')", tableName, columnsDefinition));
        BaseTable table = loadTable(tableName);
        table.updateProperties()
                .set(DEFAULT_NAME_MAPPING, toJson(MappingUtil.create(table.schema())))
                .commit();
        appendIndexedFile(tableName, resourceFileName, Optional.empty());
        return tableName;
    }

    @Override
    protected String timestampMillisType()
    {
        return "timestamp(6)";
    }

    @Test
    public void testTimestampWithTimeZoneRowGroupPruning()
    {
        String tableName = "test_timestamp_tz_row_group_pruning_" + randomNameSuffix();
        Session smallRowGroups = Session.builder(getSession())
                .setCatalogSessionProperty(ICEBERG_CATALOG, "parquet_writer_row_group_max_row_count", "1000")
                .build();
        assertUpdate("CREATE TABLE " + tableName + " (n bigint, ts timestamp(6) with time zone, ts_millis timestamp(3) with time zone) WITH (format = 'PARQUET', sorted_by = ARRAY['n'])");
        assertUpdate(
                smallRowGroups,
                "INSERT INTO " + tableName + " SELECT n, " +
                        "date_add('second', n, TIMESTAMP '2024-01-01 00:00:00.000000 UTC'), " +
                        "date_add('second', n, TIMESTAMP '2024-01-01 00:00:00.000 UTC') " +
                        "FROM (SELECT x * 10000 + y AS n FROM UNNEST(sequence(0, 9)) AS a(x) CROSS JOIN UNNEST(sequence(0, 9999)) AS b(y))",
                100_000);

        // the 10 values are inside one of the 100 row groups of a file, the predicate value is in a time zone other than the one of the data
        for (String column : new String[] {"ts", "ts_millis"}) {
            String query = "SELECT count(*) FROM " + tableName + " WHERE " + column + " >= TIMESTAMP '2024-01-01 05:40:00 +05:30' AND " + column + " < TIMESTAMP '2024-01-01 05:40:10 +05:30'";
            assertQueryStats(
                    noParquetColumnIndexFiltering(getSession()),
                    query,
                    queryStats -> assertThat(queryStats.getPhysicalInputPositions()).isLessThanOrEqualTo(5_000),
                    results -> assertThat(results.getOnlyValue()).isEqualTo(10L));
        }
        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testPartitionEvolutionDoesNotReturnEmpty()
            throws Exception
    {
        String tableName = createTableWithDataFile(
                "test_partition_evolution",
                """
                (
                   orderkey bigint,
                   custkey bigint,
                   orderstatus varchar,
                   totalprice double,
                   orderdate date,
                   orderpriority varchar,
                   clerk varchar,
                   shippriority integer,
                   comment varchar,
                   rvalues array(double))
                """,
                "parquet_page_skipping/orders_sorted_by_totalprice/data.parquet");
        assertUpdate("ALTER TABLE " + tableName + " SET PROPERTIES partitioning = ARRAY['orderstatus']");
        appendIndexedFile(
                tableName,
                "parquet_page_skipping/orders_sorted_by_totalprice/data.parquet",
                Optional.of("O"));
        @Language("SQL") String query = "SELECT orderkey FROM " + tableName +
                " WHERE orderstatus = 'O' AND totalprice BETWEEN 100000 AND 131280";
        assertThat(assertColumnIndexResults(query)).isGreaterThan(0);
        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testPositionDeletesWithPageSkipping()
            throws Exception
    {
        testDeletesWithPageSkipping(2);
    }

    @Test
    public void testDeletionVectorsWithPageSkipping()
            throws Exception
    {
        testDeletesWithPageSkipping(3);
    }

    private void testDeletesWithPageSkipping(int formatVersion)
            throws Exception
    {
        String tableName = createParquetV2IndexedTable(formatVersion);
        @Language("SQL") String neighbors = "SELECT id, payload FROM " + tableName + " WHERE id BETWEEN 8 AND 12 ORDER BY id";
        assertQuery(neighbors, "VALUES (8, 'row-8'), (9, 'row-9'), (10, 'row-10'), (11, 'row-11'), (12, 'row-12')");

        assertUpdateWithPageSkipping("DELETE FROM " + tableName + " WHERE id = 10", 1);
        assertQuery(neighbors, "VALUES (8, 'row-8'), (9, 'row-9'), (11, 'row-11'), (12, 'row-12')");
        assertQueryReturnsEmptyResult("SELECT id FROM " + tableName + " WHERE id = 10");
        verifyFilteringWithColumnIndex("SELECT id, payload FROM " + tableName + " WHERE id BETWEEN 8 AND 12");
        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testParquetV2PageSkipping()
            throws Exception
    {
        String tableName = createParquetV2IndexedTable(2);
        assertParquetV2Pages(tableName);
        verifyFilteringWithColumnIndex("SELECT * FROM " + tableName + " WHERE id = 10");
        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testRowIdWithPageSkipping()
            throws Exception
    {
        String tableName = createParquetV2IndexedTable(3, 2);
        assertUpdateWithPageSkipping("DELETE FROM " + tableName + " WHERE id = 1500", 2);
        assertQuery(
                "SELECT id, \"$row_id\" FROM " + tableName + " WHERE id BETWEEN 1499 AND 1501",
                "VALUES (1499, 1499), (1501, 1501), (1499, 3499), (1501, 3501)");
        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testUpdateWithPageSkipping()
            throws Exception
    {
        testUpdateWithPageSkipping(2);
        testUpdateWithPageSkipping(3);
    }

    private void testUpdateWithPageSkipping(int formatVersion)
            throws Exception
    {
        String tableName = createParquetV2IndexedTable(formatVersion);
        assertUpdateWithPageSkipping("UPDATE " + tableName + " SET payload = 'updated' WHERE id = 10", 1);
        assertQuery(
                "SELECT id, payload FROM " + tableName + " WHERE id BETWEEN 8 AND 12 ORDER BY id",
                "VALUES (8, 'row-8'), (9, 'row-9'), (10, 'updated'), (11, 'row-11'), (12, 'row-12')");
        verifyFilteringWithColumnIndex("SELECT id, payload FROM " + tableName + " WHERE id BETWEEN 8 AND 12");
        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testMergeWithPageSkipping()
            throws Exception
    {
        testMergeWithPageSkipping(2);
        testMergeWithPageSkipping(3);
    }

    private void testMergeWithPageSkipping(int formatVersion)
            throws Exception
    {
        String tableName = createParquetV2IndexedTable(formatVersion);
        assertUpdateWithPageSkipping(
                "MERGE INTO " + tableName + " t USING (VALUES BIGINT '10') s(id) ON t.id = s.id " +
                        "WHEN MATCHED THEN UPDATE SET payload = 'updated'",
                1);
        assertQuery(
                "SELECT id, payload FROM " + tableName + " WHERE id BETWEEN 8 AND 12 ORDER BY id",
                "VALUES (8, 'row-8'), (9, 'row-9'), (10, 'updated'), (11, 'row-11'), (12, 'row-12')");
        assertUpdate("DROP TABLE " + tableName);
    }

    private String createParquetV2IndexedTable(int formatVersion)
            throws Exception
    {
        return createParquetV2IndexedTable(formatVersion, 1);
    }

    private String createParquetV2IndexedTable(int formatVersion, int fileCopies)
            throws Exception
    {
        String tableName = "test_iceberg_page_skipping_v2_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName +
                " (id bigint, payload varchar) WITH (format = 'PARQUET', format_version = " + formatVersion + ")");
        BaseTable table = loadTable(tableName);
        Schema schema = table.schema();
        AppendFiles append = table.newAppend();
        for (int copy = 0; copy < fileCopies; copy++) {
            String dataPath = table.location() + "/data/v2-indexed-" + randomNameSuffix() + ".parquet";
            FileAppender<Record> writer = Parquet.write(table.io().newOutputFile(dataPath))
                    .schema(schema)
                    .createWriterFunc(GenericParquetWriter::create)
                    .writerVersion(PARQUET_2_0)
                    .set(PARQUET_ROW_GROUP_SIZE_BYTES, "4096")
                    .set(PARQUET_PAGE_ROW_LIMIT, "32")
                    .set(PARQUET_PAGE_SIZE_BYTES, "256")
                    .build();
            try {
                Record record = GenericRecord.create(schema);
                for (long id = 0; id < 2000; id++) {
                    record.setField("id", id);
                    record.setField("payload", "row-" + id);
                    writer.add(record);
                }
            }
            finally {
                writer.close();
            }
            append.appendFile(DataFiles.builder(table.spec())
                    .withPath(dataPath)
                    .withFormat(FileFormat.PARQUET)
                    .withFileSizeInBytes(writer.length())
                    .withMetrics(writer.metrics())
                    .build());
        }
        append.commit();
        return tableName;
    }

    private BaseTable loadTable(String tableName)
    {
        return IcebergTestUtils.loadTable(tableName, metastore, getFileSystemFactory(getQueryRunner()), ICEBERG_CATALOG, "tpch");
    }

    private void assertParquetV2Pages(String tableName)
            throws Exception
    {
        String filePath = (String) computeScalar(format("SELECT file_path FROM \"%s$files\"", tableName));
        ParquetMetadata parquetMetadata = getParquetFileMetadata(fileSystem.newInputFile(Location.of(filePath)));
        assertThat(parquetMetadata.getBlocks()).isNotEmpty();
        boolean usesV2Pages = parquetMetadata.getBlocks().stream()
                .flatMap(block -> block.columns().stream())
                .anyMatch(column -> column.getEncodingStats() != null && column.getEncodingStats().usesV2Pages());
        assertThat(usesV2Pages).isTrue();
        boolean hasColumnIndex = parquetMetadata.getBlocks().stream()
                .flatMap(block -> block.columns().stream())
                .anyMatch(column -> column.getColumnIndexReference() != null);
        assertThat(hasColumnIndex).isTrue();
    }

    private void appendIndexedFile(String tableName, String resourceName, Optional<String> orderstatus)
            throws Exception
    {
        BaseTable table = loadTable(tableName);
        String dataPath = table.location() + "/data/" + randomNameSuffix() + ".parquet";
        byte[] parquetFileData = Resources.toByteArray(getResource(resourceName));
        fileSystem.newOutputFile(Location.of(dataPath)).createOrOverwrite(parquetFileData);
        ParquetMetadata parquetMetadata = getParquetFileMetadata(fileSystem.newInputFile(Location.of(dataPath)));
        long recordCount = parquetMetadata.getBlocks().stream()
                .mapToLong(BlockMetadata::rowCount)
                .sum();
        DataFiles.Builder builder = DataFiles.builder(table.spec())
                .withPath(dataPath)
                .withFormat(FileFormat.PARQUET)
                .withFileSizeInBytes(parquetFileData.length)
                .withRecordCount(recordCount);
        orderstatus.ifPresent(value -> builder.withPartition(new PartitionData(new Object[] {value})));
        table.newAppend()
                .appendFile(builder.build())
                .commit();
    }
}
