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
import com.google.common.collect.ImmutableMap;
import io.trino.filesystem.TrinoFileSystemFactory;
import io.trino.metastore.HiveMetastore;
import io.trino.plugin.iceberg.catalog.TrinoCatalog;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.type.ArrayType;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.MaterializedResult;
import io.trino.testing.MaterializedRow;
import io.trino.testing.QueryRunner;
import io.trino.testing.sql.TestTable;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.Table;
import org.apache.iceberg.types.Types;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.lang.reflect.Field;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static io.trino.plugin.iceberg.IcebergFileFormat.ORC;
import static io.trino.plugin.iceberg.IcebergFileFormat.PARQUET;
import static io.trino.plugin.iceberg.IcebergTableName.tableNameWithType;
import static io.trino.plugin.iceberg.IcebergTestUtils.SESSION;
import static io.trino.plugin.iceberg.IcebergTestUtils.getFileSystemFactory;
import static io.trino.plugin.iceberg.IcebergTestUtils.getHiveMetastore;
import static io.trino.plugin.iceberg.IcebergTestUtils.getTrinoCatalog;
import static io.trino.plugin.iceberg.util.EqualityDeleteUtils.writeEqualityDeleteForTable;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.testing.MaterializedResult.DEFAULT_PRECISION;
import static io.trino.testing.MaterializedResult.resultBuilder;
import static java.util.Locale.ENGLISH;
import static java.util.Map.entry;
import static java.util.Objects.requireNonNull;
import static java.util.stream.Collectors.joining;
import static org.apache.iceberg.MetadataColumns.DELETE_FILE_PATH;
import static org.apache.iceberg.MetadataColumns.DELETE_FILE_POS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

@TestInstance(PER_CLASS)
public abstract class BaseIcebergSystemTables
        extends AbstractTestQueryFramework
{
    private final IcebergFileFormat format;
    private HiveMetastore metastore;
    private TrinoFileSystemFactory fileSystemFactory;
    private TrinoCatalog catalog;

    protected BaseIcebergSystemTables(IcebergFileFormat format)
    {
        this.format = requireNonNull(format, "format is null");
    }

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        DistributedQueryRunner queryRunner = IcebergQueryRunner.builder()
                .setIcebergProperties(ImmutableMap.of("iceberg.file-format", format.name()))
                .build();
        metastore = getHiveMetastore(queryRunner);
        fileSystemFactory = getFileSystemFactory(queryRunner);
        catalog = getTrinoCatalog(metastore, fileSystemFactory, "iceberg");
        return queryRunner;
    }

    @BeforeAll
    public void setUp()
    {
        assertUpdate("CREATE SCHEMA test_schema");
        assertUpdate("CREATE TABLE test_schema.test_table (_bigint BIGINT, _date DATE) WITH (partitioning = ARRAY['_date'])");
        assertUpdate("INSERT INTO test_schema.test_table VALUES (0, CAST('2019-09-08' AS DATE)), (1, CAST('2019-09-09' AS DATE)), (2, CAST('2019-09-09' AS DATE))", 3);
        assertUpdate("INSERT INTO test_schema.test_table VALUES (3, CAST('2019-09-09' AS DATE)), (4, CAST('2019-09-10' AS DATE)), (5, CAST('2019-09-10' AS DATE))", 3);
        assertQuery("SELECT count(*) FROM test_schema.test_table", "VALUES 6");

        assertUpdate("CREATE TABLE test_schema.test_table_multilevel_partitions (_varchar VARCHAR, _bigint BIGINT, _date DATE) WITH (partitioning = ARRAY['_bigint', '_date'])");
        assertUpdate("INSERT INTO test_schema.test_table_multilevel_partitions VALUES ('a', 0, CAST('2019-09-08' AS DATE)), ('a', 1, CAST('2019-09-08' AS DATE)), ('a', 0, CAST('2019-09-09' AS DATE))", 3);
        assertQuery("SELECT count(*) FROM test_schema.test_table_multilevel_partitions", "VALUES 3");

        assertUpdate("CREATE TABLE test_schema.test_table_drop_column (_varchar VARCHAR, _bigint BIGINT, _date DATE) WITH (partitioning = ARRAY['_date'])");
        assertUpdate("INSERT INTO test_schema.test_table_drop_column VALUES ('a', 0, CAST('2019-09-08' AS DATE)), ('a', 1, CAST('2019-09-09' AS DATE)), ('b', 2, CAST('2019-09-09' AS DATE))", 3);
        assertUpdate("INSERT INTO test_schema.test_table_drop_column VALUES ('c', 3, CAST('2019-09-09' AS DATE)), ('a', 4, CAST('2019-09-10' AS DATE)), ('b', 5, CAST('2019-09-10' AS DATE))", 3);
        assertQuery("SELECT count(*) FROM test_schema.test_table_drop_column", "VALUES 6");
        assertUpdate("ALTER TABLE test_schema.test_table_drop_column DROP COLUMN _varchar");

        assertUpdate("CREATE TABLE test_schema.test_table_nan (_bigint BIGINT, _double DOUBLE, _real REAL, _date DATE) WITH (partitioning = ARRAY['_date'])");
        assertUpdate("INSERT INTO test_schema.test_table_nan VALUES (1, 1.1, 1.2, CAST('2022-01-01' AS DATE)), (2, nan(), 2.2, CAST('2022-01-02' AS DATE)), (3, 3.3, nan(), CAST('2022-01-03' AS DATE))", 3);
        assertUpdate("INSERT INTO test_schema.test_table_nan VALUES (4, nan(), 4.1, CAST('2022-01-04' AS DATE)), (5, 4.2, nan(), CAST('2022-01-04' AS DATE)), (6, nan(), nan(), CAST('2022-01-04' AS DATE))", 3);
        assertQuery("SELECT count(*) FROM test_schema.test_table_nan", "VALUES 6");

        assertUpdate("CREATE TABLE test_schema.test_table_with_dml (_varchar VARCHAR, _date DATE) WITH (partitioning = ARRAY['_date'])");
        assertUpdate(
                "INSERT INTO test_schema.test_table_with_dml " +
                        "VALUES " +
                        "('a1', DATE '2022-01-01'), ('a2', DATE '2022-01-01'), " +
                        "('b1', DATE '2022-02-02'), ('b2', DATE '2022-02-02'), " +
                        "('c1', DATE '2022-03-03'), ('c2', DATE '2022-03-03')",
                6);
        assertUpdate("UPDATE test_schema.test_table_with_dml SET _varchar = 'a1.updated' WHERE _date = DATE '2022-01-01' AND _varchar = 'a1'", 1);
        assertUpdate("DELETE FROM test_schema.test_table_with_dml WHERE _date = DATE '2022-02-02' AND _varchar = 'b2'", 1);
        assertUpdate("INSERT INTO test_schema.test_table_with_dml VALUES ('c3', DATE '2022-03-03'), ('d1', DATE '2022-04-04')", 2);
        assertQuery("SELECT count(*) FROM test_schema.test_table_with_dml", "VALUES 7");
    }

    @AfterAll
    public void tearDown()
    {
        assertUpdate("DROP TABLE IF EXISTS test_schema.test_table");
        assertUpdate("DROP TABLE IF EXISTS test_schema.test_table_multilevel_partitions");
        assertUpdate("DROP TABLE IF EXISTS test_schema.test_table_drop_column");
        assertUpdate("DROP TABLE IF EXISTS test_schema.test_table_nan");
        assertUpdate("DROP TABLE IF EXISTS test_schema.test_table_with_dml");
        assertUpdate("DROP TABLE IF EXISTS test_schema.test_metadata_log_entries");
        assertUpdate("DROP SCHEMA IF EXISTS test_schema");
    }

    @Test
    public void testPartitionsTable()
    {
        assertQuery("SELECT count(*) FROM test_schema.test_table", "VALUES 6");
        assertQuery("SHOW COLUMNS FROM test_schema.\"test_table$partitions\"",
                "VALUES ('partition', 'row(\"_date\" date)', '', '')," +
                        "('record_count', 'bigint', '', '')," +
                        "('file_count', 'bigint', '', '')," +
                        "('total_size', 'bigint', '', '')," +
                        "('data', 'row(\"_bigint\" row(\"min\" bigint, \"max\" bigint, \"null_count\" bigint, \"nan_count\" bigint))', '', '')");

        MaterializedResult result = computeActual("SELECT * from test_schema.\"test_table$partitions\"");
        assertThat(result.getRowCount()).isEqualTo(3);

        Map<LocalDate, MaterializedRow> rowsByPartition = result.getMaterializedRows().stream()
                .collect(toImmutableMap(row -> ((LocalDate) ((MaterializedRow) row.getField(0)).getField(0)), Function.identity()));

        // Test if row counts are computed correctly
        assertThat(rowsByPartition.get(LocalDate.parse("2019-09-08")).getField(1)).isEqualTo(1L);
        assertThat(rowsByPartition.get(LocalDate.parse("2019-09-09")).getField(1)).isEqualTo(3L);
        assertThat(rowsByPartition.get(LocalDate.parse("2019-09-10")).getField(1)).isEqualTo(2L);

        // Test if min/max values, null value count and nan value count are computed correctly.
        assertThat(rowsByPartition.get(LocalDate.parse("2019-09-08")).getField(4)).isEqualTo(new MaterializedRow(DEFAULT_PRECISION, new MaterializedRow(DEFAULT_PRECISION, 0L, 0L, 0L, null)));
        assertThat(rowsByPartition.get(LocalDate.parse("2019-09-09")).getField(4)).isEqualTo(new MaterializedRow(DEFAULT_PRECISION, new MaterializedRow(DEFAULT_PRECISION, 1L, 3L, 0L, null)));
        assertThat(rowsByPartition.get(LocalDate.parse("2019-09-10")).getField(4)).isEqualTo(new MaterializedRow(DEFAULT_PRECISION, new MaterializedRow(DEFAULT_PRECISION, 4L, 5L, 0L, null)));
    }

    @Test
    public void testPartitionsTableAfterPositionDeleteV2()
    {
        testPartitionsTableAfterPositionDelete(2);
    }

    @Test
    public void testPartitionsTableAfterPositionDeleteV3()
    {
        testPartitionsTableAfterPositionDelete(3);
    }

    private void testPartitionsTableAfterPositionDelete(int formatVersion)
    {
        try (TestTable table = newTrinoTable(
                "test_partitions_position_delete_",
                "(id INTEGER, p INTEGER) WITH (format_version = %d, partitioning = ARRAY['p'])".formatted(formatVersion))) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (1, 10), (2, 10)", 2);
            assertUpdate("DELETE FROM " + table.getName() + " WHERE id = 1", 1);

            assertThat(query("SELECT partition.p, record_count, file_count, total_size FROM \"" + table.getName() + "$partitions\""))
                    .matches("SELECT 10, BIGINT '2', BIGINT '1', sum(file_size_in_bytes) FROM \"" + table.getName() + "$files\" WHERE content = " + FileContent.DATA.id());
        }
    }

    @Test
    public void testPartitionsTableAfterEqualityDelete()
            throws Exception
    {
        try (TestTable table = newTrinoTable(
                "test_partitions_equality_delete_",
                "(id INTEGER, p INTEGER) WITH (format_version = 2, partitioning = ARRAY['p'])")) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (1, 10), (2, 10)", 2);
            Table icebergTable = loadTable(table.getName());
            writeEqualityDeleteForTable(
                    icebergTable,
                    fileSystemFactory,
                    Optional.of(icebergTable.spec()),
                    Optional.of(new PartitionData(new Integer[] {10})),
                    ImmutableMap.of("id", 100),
                    Optional.empty());

            assertThat(query("SELECT partition.p, record_count, file_count, total_size, data.id FROM \"" + table.getName() + "$partitions\""))
                    .matches(
                            "SELECT 10, BIGINT '2', BIGINT '1', sum(file_size_in_bytes), " +
                                    "CAST(ROW(1, 2, BIGINT '0', NULL) AS row(\"min\" integer, \"max\" integer, \"null_count\" bigint, \"nan_count\" bigint)) " +
                                    "FROM \"" + table.getName() + "$files\" WHERE content = " + FileContent.DATA.id());
        }
    }

    @Test
    public void testPartitionsTableAfterDataFilesRemoved()
            throws Exception
    {
        try (TestTable table = newTrinoTable(
                "test_partitions_data_files_removed_",
                "(id INTEGER, p INTEGER) WITH (format_version = 2, partitioning = ARRAY['p'])")) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (1, 10), (2, 10)", 2);
            Table icebergTable = loadTable(table.getName());
            writeEqualityDeleteForTable(
                    icebergTable,
                    fileSystemFactory,
                    Optional.of(icebergTable.spec()),
                    Optional.of(new PartitionData(new Integer[] {20})),
                    ImmutableMap.of("id", 100),
                    Optional.empty());

            assertThat(query("SELECT partition.p, record_count, file_count, total_size, data.id FROM \"" + table.getName() + "$partitions\""))
                    .matches(
                            "SELECT 10, BIGINT '2', BIGINT '1', sum(file_size_in_bytes), " +
                                    "CAST(ROW(1, 2, BIGINT '0', NULL) AS row(\"min\" integer, \"max\" integer, \"null_count\" bigint, \"nan_count\" bigint)) " +
                                    "FROM \"" + table.getName() + "$files\" WHERE content = " + FileContent.DATA.id() +
                                    " UNION ALL " +
                                    "SELECT 20, BIGINT '0', BIGINT '0', BIGINT '0', " +
                                    "CAST(NULL AS row(\"min\" integer, \"max\" integer, \"null_count\" bigint, \"nan_count\" bigint))");
        }
    }

    @Test
    public void testPartitionsTableWithNan()
    {
        assertQuery("SELECT count(*) FROM test_schema.test_table_nan", "VALUES 6");

        MaterializedResult result = computeActual("SELECT * from test_schema.\"test_table_nan$partitions\"");
        assertThat(result.getRowCount()).isEqualTo(4);

        Map<LocalDate, MaterializedRow> rowsByPartition = result.getMaterializedRows().stream()
                .collect(toImmutableMap(row -> ((LocalDate) ((MaterializedRow) row.getField(0)).getField(0)), Function.identity()));

        // Test if row counts are computed correctly
        assertThat(rowsByPartition.get(LocalDate.parse("2022-01-01")).getField(1)).isEqualTo(1L);
        assertThat(rowsByPartition.get(LocalDate.parse("2022-01-02")).getField(1)).isEqualTo(1L);
        assertThat(rowsByPartition.get(LocalDate.parse("2022-01-03")).getField(1)).isEqualTo(1L);
        assertThat(rowsByPartition.get(LocalDate.parse("2022-01-04")).getField(1)).isEqualTo(3L);

        // Test if min/max values, null value count and nan value count are computed correctly.
        assertThat(rowsByPartition.get(LocalDate.parse("2022-01-01")).getField(4)).isEqualTo(new MaterializedRow(
                DEFAULT_PRECISION,
                new MaterializedRow(DEFAULT_PRECISION, 1L, 1L, 0L, null),
                new MaterializedRow(DEFAULT_PRECISION, 1.1d, 1.1d, 0L, null),
                new MaterializedRow(DEFAULT_PRECISION, 1.2f, 1.2f, 0L, null)));
        assertThat(rowsByPartition.get(LocalDate.parse("2022-01-02")).getField(4)).isEqualTo(new MaterializedRow(
                DEFAULT_PRECISION,
                new MaterializedRow(DEFAULT_PRECISION, 2L, 2L, 0L, null),
                new MaterializedRow(DEFAULT_PRECISION, null, null, 0L, nanCount(1L)),
                new MaterializedRow(DEFAULT_PRECISION, 2.2f, 2.2f, 0L, null)));
        assertThat(rowsByPartition.get(LocalDate.parse("2022-01-03")).getField(4)).isEqualTo(new MaterializedRow(
                DEFAULT_PRECISION,
                new MaterializedRow(DEFAULT_PRECISION, 3L, 3L, 0L, null),
                new MaterializedRow(DEFAULT_PRECISION, 3.3, 3.3d, 0L, null),
                new MaterializedRow(DEFAULT_PRECISION, null, null, 0L, nanCount(1L))));
        assertThat(rowsByPartition.get(LocalDate.parse("2022-01-04")).getField(4)).isEqualTo(new MaterializedRow(
                DEFAULT_PRECISION,
                new MaterializedRow(DEFAULT_PRECISION, 4L, 6L, 0L, null),
                new MaterializedRow(DEFAULT_PRECISION, null, null, 0L, nanCount(2L)),
                new MaterializedRow(DEFAULT_PRECISION, null, null, 0L, nanCount(2L))));
    }

    @Test
    public void testPartitionsTableAfterAddColumn()
    {
        try (TestTable table = newTrinoTable("test_partitions_new_column", "AS SELECT 1 col")) {
            assertThat(computeScalar("SELECT data.col FROM \"" + table.getName() + "$partitions\""))
                    .isEqualTo(new MaterializedRow(DEFAULT_PRECISION, 1, 1, 0L, null));

            assertUpdate("ALTER TABLE " + table.getName() + " ADD COLUMN new_col int");

            assertThat(computeScalar("SELECT data.col FROM \"" + table.getName() + "$partitions\""))
                    .isEqualTo(new MaterializedRow(DEFAULT_PRECISION, 1, 1, 0L, null));
            assertThat(computeScalar("SELECT data.new_col FROM \"" + table.getName() + "$partitions\""))
                    .isNull();
        }
    }

    @Test
    public void testPartitionsTableWithManyColumns()
    {
        // Regression test for https://github.com/trinodb/trino/issues/30311: the data column builds one
        // ROW(min, max, null_count, nan_count) per column, and packing those fields into partial row
        // constructors by a fixed count exceeded the 64KB JVM method size limit for bulky field types
        String columns = IntStream.rangeClosed(1, 121)
                .mapToObj(column -> "col_%03d timestamp(6) with time zone".formatted(column))
                .collect(joining(", "));

        try (TestTable table = newTrinoTable("test_partitions_many_columns", "(" + columns + ")")) {
            assertUpdate("INSERT INTO " + table.getName() + " (col_001) VALUES TIMESTAMP '2022-01-01 12:00:00.000000 UTC'", 1);
            assertThat(computeActual("SELECT data FROM \"" + table.getName() + "$partitions\"").getRowCount())
                    .isEqualTo(1);
        }
    }

    @Test
    public void testPartitionsTableWithReservedKeywordColumnName()
    {
        try (TestTable table = newTrinoTable(
                "test_partitions_reserved_keyword",
                "(\"group\" varchar, \"order\" bigint, _date date) WITH (partitioning = ARRAY['_date'])")) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES ('a', 1, DATE '2024-01-01'), ('b', 2, DATE '2024-01-02')", 2);

            assertQuery(
                    "SELECT partition._date, record_count, data.\"group\".min, data.\"order\".max FROM \"" + table.getName() + "$partitions\"",
                    "VALUES (DATE '2024-01-01', 1, 'a', 1), (DATE '2024-01-02', 1, 'b', 2)");
        }
    }

    @Test
    public void testPartitionsTableWithTimestampWithTimeZone()
    {
        // View column ids use SQL type spelling, including nested zoned timestamp fields in both
        // the partition row and the data row's min/max fields.
        try (TestTable table = newTrinoTable(
                "test_partitions_tz",
                "(part_ts timestamp(6) with time zone, data_ts timestamp(6) with time zone) WITH (partitioning = ARRAY['part_ts'])")) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (TIMESTAMP '2024-01-01 00:00:00.000000 UTC', TIMESTAMP '2024-06-01 12:00:00.000000 UTC')", 1);

            // SELECT * resolves the whole view row type.
            assertThat(computeActual("SELECT * FROM \"" + table.getName() + "$partitions\"").getRowCount()).isEqualTo(1);
            assertThat(computeScalar("SELECT partition.part_ts FROM \"" + table.getName() + "$partitions\"")).isNotNull();
            assertThat(computeScalar("SELECT data.data_ts.min FROM \"" + table.getName() + "$partitions\"")).isNotNull();
        }
    }

    @Test
    public void testPartitionsTableOnDropColumn()
    {
        MaterializedResult resultAfterDrop = computeActual("SELECT * from test_schema.\"test_table_drop_column$partitions\"");
        assertThat(resultAfterDrop.getRowCount()).isEqualTo(3);
        Map<LocalDate, MaterializedRow> rowsByPartitionAfterDrop = resultAfterDrop.getMaterializedRows().stream()
                .collect(toImmutableMap(row -> ((LocalDate) ((MaterializedRow) row.getField(0)).getField(0)), Function.identity()));
        assertThat(rowsByPartitionAfterDrop.get(LocalDate.parse("2019-09-08")).getField(4)).isEqualTo(new MaterializedRow(
                DEFAULT_PRECISION,
                new MaterializedRow(DEFAULT_PRECISION, 0L, 0L, 0L, null)));
    }

    @Test
    public void testFilesTableOnDropColumn()
    {
        assertQuery("SELECT sum(record_count) FROM test_schema.\"test_table_drop_column$files\"", "VALUES 6");
    }

    @Test
    public void testFilesAndPartitionsTableWithoutSnapshot()
    {
        SchemaTableName tableName = new SchemaTableName("test_schema", "test_table_without_snapshot");
        createTableWithoutSnapshot(tableName);
        try {
            assertThat(computeActual("SELECT * FROM test_schema.\"test_table_without_snapshot$files\"").getRowCount()).isEqualTo(0);
            assertThat(computeActual("SELECT * FROM test_schema.\"test_table_without_snapshot$partitions\"").getRowCount()).isEqualTo(0);
        }
        finally {
            catalog.dropTable(SESSION, tableName);
        }
    }

    @Test
    public void testMetadataTablesWithoutSnapshot()
    {
        SchemaTableName tableName = new SchemaTableName("test_schema", "test_metadata_tables_without_snapshot");
        createTableWithoutSnapshot(tableName);
        try {
            for (TableType tableType : TableType.values()) {
                if (tableType == TableType.DATA || tableType == TableType.MATERIALIZED_VIEW_STORAGE) {
                    continue;
                }
                String metadataTable = tableNameWithType(tableName.getTableName(), tableType);
                assertThatCode(() -> computeActual("SELECT * FROM test_schema.\"" + metadataTable + "\""))
                        .describedAs(tableType.name())
                        .doesNotThrowAnyException();
            }
        }
        finally {
            catalog.dropTable(SESSION, tableName);
        }
    }

    @Test
    public void testMetadataTablesForNonExistentTable()
    {
        String tableName = "nonexistent_table";
        for (TableType tableType : TableType.values()) {
            if (tableType == TableType.DATA || tableType == TableType.MATERIALIZED_VIEW_STORAGE) {
                continue;
            }
            String metadataTable = tableNameWithType(tableName, tableType);
            assertThat(query("SELECT * FROM test_schema.\"" + metadataTable + "\""))
                    .describedAs(tableType.name())
                    .failure().hasMessageMatching(".* Table '.*.\"" + tableName + "\\$" + tableType.name().toLowerCase(ENGLISH) + "\"' does not exist");
        }
    }

    // Create the table with the Iceberg API so that it has no snapshot (Trino CREATE TABLE would add an empty one)
    private void createTableWithoutSnapshot(SchemaTableName tableName)
    {
        Schema schema = new Schema(
                Types.NestedField.optional(1, "_bigint", Types.LongType.get()),
                Types.NestedField.optional(2, "_date", Types.DateType.get()));
        catalog.newCreateTableTransaction(
                        SESSION,
                        tableName,
                        schema,
                        PartitionSpec.builderFor(schema).identity("_date").build(),
                        SortOrder.unsorted(),
                        Optional.ofNullable(catalog.defaultTableLocation(SESSION, tableName)),
                        ImmutableMap.of())
                .commitTransaction();
    }

    @Test
    public void testHistoryTable()
    {
        assertQuery("SHOW COLUMNS FROM test_schema.\"test_table$history\"",
                "VALUES ('made_current_at', 'timestamp(3) with time zone', '', '')," +
                        "('snapshot_id', 'bigint', '', '')," +
                        "('parent_id', 'bigint', '', '')," +
                        "('is_current_ancestor', 'boolean', '', '')");

        // Test the number of history entries
        assertQuery("SELECT count(*) FROM test_schema.\"test_table$history\"", "VALUES 3");
    }

    @Test
    void testHistoryTableAfterRollback()
    {
        try (TestTable table = newTrinoTable("test_history_rollback", "AS SELECT 1 id")) {
            long firstSnapshotId = loadTable(table.getName()).currentSnapshot().snapshotId();
            assertUpdate("INSERT INTO " + table.getName() + " VALUES 2", 1);
            long secondSnapshotId = loadTable(table.getName()).currentSnapshot().snapshotId();

            assertUpdate("ALTER TABLE " + table.getName() + " EXECUTE rollback_to_snapshot(" + firstSnapshotId + ")");

            // Rolling back adds a second log entry for the snapshot which became current again
            assertThat(query("SELECT snapshot_id, count(*) FROM \"" + table.getName() + "$history\" GROUP BY snapshot_id"))
                    .matches("VALUES (BIGINT '" + firstSnapshotId + "', BIGINT '2'), (BIGINT '" + secondSnapshotId + "', BIGINT '1')");
            assertThat(query("SELECT count(*) FROM \"" + table.getName() + "$snapshots\""))
                    .matches("VALUES BIGINT '2'");
            assertThat(query("SELECT DISTINCT is_current_ancestor FROM \"" + table.getName() + "$history\" WHERE snapshot_id = " + secondSnapshotId))
                    .matches("VALUES false");
            // The rollback entry records when the snapshot became current again, after the second commit
            assertThat(query("SELECT count(*) FROM \"" + table.getName() + "$history\" WHERE snapshot_id = " + firstSnapshotId +
                    " AND made_current_at >= (SELECT committed_at FROM \"" + table.getName() + "$snapshots\" WHERE snapshot_id = " + secondSnapshotId + ")"))
                    .matches("VALUES BIGINT '1'");
        }
    }

    @Test
    void testHistoryTableExcludesSnapshotNeverMadeCurrent()
    {
        // Trino cannot write to a branch, so commit the branch snapshot through the Iceberg API
        try (TestTable table = newTrinoTable("test_history_branch", "AS SELECT 1 id")) {
            Table icebergTable = loadTable(table.getName());
            long mainSnapshotId = icebergTable.currentSnapshot().snapshotId();

            DataFile dataFile = DataFiles.builder(icebergTable.spec())
                    .withPath(icebergTable.location() + "/data/branch-only." + format.name().toLowerCase(ENGLISH))
                    .withFormat(FileFormat.fromString(format.name()))
                    .withFileSizeInBytes(1234)
                    .withRecordCount(1)
                    .build();
            icebergTable.manageSnapshots().createBranch("test_branch", mainSnapshotId).commit();
            icebergTable.newAppend().appendFile(dataFile).toBranch("test_branch").commit();
            icebergTable.refresh();
            long branchSnapshotId = icebergTable.snapshot("test_branch").snapshotId();

            assertThat(query("SELECT snapshot_id FROM \"" + table.getName() + "$snapshots\""))
                    .matches("VALUES BIGINT '" + mainSnapshotId + "', BIGINT '" + branchSnapshotId + "'");
            assertThat(query("SELECT snapshot_id FROM \"" + table.getName() + "$history\""))
                    .matches("VALUES BIGINT '" + mainSnapshotId + "'");
        }
    }

    @Test
    public void testMetadataLogEntriesTable()
    {
        assertQuery("SHOW COLUMNS FROM test_schema.\"test_table$metadata_log_entries\"",
                "VALUES ('timestamp', 'timestamp(3) with time zone', '', '')," +
                        "('file', 'varchar', '', '')," +
                        "('latest_snapshot_id', 'bigint', '', '')," +
                        "('latest_schema_id', 'integer', '', '')," +
                        "('latest_sequence_number', 'bigint', '', '')");

        List<Integer> latestSchemaIds = new ArrayList<>();
        List<Long> latestSequenceNumbers = new ArrayList<>();

        assertUpdate("CREATE TABLE test_schema.test_metadata_log_entries (c1 BIGINT)");
        latestSchemaIds.add(0);
        latestSequenceNumbers.add(1L);
        assertMetadataLogEntries(latestSchemaIds, latestSequenceNumbers);

        assertUpdate("INSERT INTO test_schema.test_metadata_log_entries VALUES (1)", 1);
        latestSchemaIds.add(0);
        latestSequenceNumbers.add(2L);
        assertMetadataLogEntries(latestSchemaIds, latestSequenceNumbers);

        assertUpdate("ALTER TABLE test_schema.test_metadata_log_entries ADD COLUMN c2 VARCHAR");
        latestSchemaIds.add(0);
        latestSequenceNumbers.add(2L);
        assertMetadataLogEntries(latestSchemaIds, latestSequenceNumbers);

        assertUpdate("DELETE FROM test_schema.test_metadata_log_entries WHERE c1 = 1", 1);
        latestSchemaIds.add(1);
        latestSequenceNumbers.add(3L);
        assertMetadataLogEntries(latestSchemaIds, latestSequenceNumbers);

        assertUpdate("ALTER TABLE test_schema.test_metadata_log_entries execute optimize");
        latestSchemaIds.add(1);
        latestSequenceNumbers.add(4L);
        assertMetadataLogEntries(latestSchemaIds, latestSequenceNumbers);

        assertUpdate("CREATE OR REPLACE TABLE test_schema.test_metadata_log_entries (c3 INTEGER)");
        latestSchemaIds.add(2);
        latestSequenceNumbers.add(5L);
        assertMetadataLogEntries(latestSchemaIds, latestSequenceNumbers);

        assertUpdate("INSERT INTO test_schema.test_metadata_log_entries VALUES (1)", 1);
        latestSchemaIds.add(2);
        latestSequenceNumbers.add(6L);
        assertMetadataLogEntries(latestSchemaIds, latestSequenceNumbers);

        assertUpdate("DROP TABLE IF EXISTS test_schema.test_metadata_log_entries");
    }

    private void assertMetadataLogEntries(List<Integer> latestSchemaIds, List<Long> latestSequenceNumbers)
    {
        MaterializedResult result = computeActual("SELECT latest_schema_id, latest_sequence_number FROM test_schema.\"test_metadata_log_entries$metadata_log_entries\" ORDER BY timestamp");
        List<MaterializedRow> materializedRows = result.getMaterializedRows();

        assertThat(result.getRowCount()).isEqualTo(latestSchemaIds.size());
        for (int i = 0; i < result.getRowCount(); i++) {
            assertThat(materializedRows.get(i).getField(0)).isEqualTo(latestSchemaIds.get(i));
            assertThat(materializedRows.get(i).getField(1)).isEqualTo(latestSequenceNumbers.get(i));
        }
    }

    @Test
    public void testSnapshotsTable()
    {
        assertQuery("SHOW COLUMNS FROM test_schema.\"test_table$snapshots\"",
                "VALUES ('committed_at', 'timestamp(3) with time zone', '', '')," +
                        "('snapshot_id', 'bigint', '', '')," +
                        "('parent_id', 'bigint', '', '')," +
                        "('operation', 'varchar', '', '')," +
                        "('manifest_list', 'varchar', '', '')," +
                        "('summary', 'map(varchar, varchar)', '', '')");

        assertQuery("SELECT operation FROM test_schema.\"test_table$snapshots\"", "VALUES 'append', 'append', 'append'");
        assertQuery("SELECT summary['total-records'] FROM test_schema.\"test_table$snapshots\"", "VALUES '0', '3', '6'");
    }

    @Test
    void testAllManifests()
    {
        try (TestTable table = newTrinoTable("test_all_manifests", "(x) AS VALUES 1, 2")) {
            assertThat(query("SHOW COLUMNS FROM \"" + table.getName() + "$all_manifests\""))
                    .skippingTypesCheck()
                    .matches("VALUES " +
                            "('content', 'integer', '', '')," +
                            "('path', 'varchar', '', '')," +
                            "('length', 'bigint', '', '')," +
                            "('partition_spec_id', 'integer', '', '')," +
                            "('added_snapshot_id', 'bigint', '', '')," +
                            "('added_data_files_count', 'integer', '', '')," +
                            "('existing_data_files_count', 'integer', '', '')," +
                            "('deleted_data_files_count', 'integer', '', '')," +
                            "('added_delete_files_count', 'integer', '', '')," +
                            "('existing_delete_files_count', 'integer', '', '')," +
                            "('deleted_delete_files_count', 'integer', '', '')," +
                            "('partition_summaries', 'array(row(\"contains_null\" boolean, \"contains_nan\" boolean, \"lower_bound\" varchar, \"upper_bound\" varchar))', '', '')," +
                            "('reference_snapshot_id', 'bigint', '', '')");

            assertThat((String) computeScalar("SELECT path FROM \"" + table.getName() + "$all_manifests\"")).endsWith("-m0.avro");
            assertThat((Long) computeScalar("SELECT length FROM \"" + table.getName() + "$all_manifests\"")).isPositive();
            assertThat((Integer) computeScalar("SELECT partition_spec_id FROM \"" + table.getName() + "$all_manifests\"")).isZero();
            assertThat((Long) computeScalar("SELECT added_snapshot_id FROM \"" + table.getName() + "$all_manifests\"")).isPositive();
            assertThat((Integer) computeScalar("SELECT added_data_files_count FROM \"" + table.getName() + "$all_manifests\"")).isEqualTo(1);
            assertThat((Integer) computeScalar("SELECT existing_data_files_count FROM \"" + table.getName() + "$all_manifests\"")).isZero();
            assertThat((Integer) computeScalar("SELECT deleted_data_files_count FROM \"" + table.getName() + "$all_manifests\"")).isZero();
            assertThat((Integer) computeScalar("SELECT added_delete_files_count FROM \"" + table.getName() + "$all_manifests\"")).isZero();
            assertThat((Integer) computeScalar("SELECT existing_delete_files_count FROM \"" + table.getName() + "$all_manifests\"")).isZero();
            assertThat((Integer) computeScalar("SELECT deleted_delete_files_count FROM \"" + table.getName() + "$all_manifests\"")).isZero();
            assertThat((List<?>) computeScalar("SELECT partition_summaries FROM \"" + table.getName() + "$all_manifests\"")).isEmpty();
            assertThat((Long) computeScalar("SELECT reference_snapshot_id FROM \"" + table.getName() + "$all_manifests\"")).isPositive();
            // Verify initial manifest contains DATA files (content = 0)
            assertThat((Integer) computeScalar("SELECT content FROM \"" + table.getName() + "$all_manifests\"")).isZero();

            assertUpdate("DELETE FROM " + table.getName() + " WHERE x = 1", 1);
            assertThat((Long) computeScalar("SELECT count(1) FROM \"" + table.getName() + "$all_manifests\"")).isEqualTo(3);
            assertThat((Long) computeScalar("SELECT count(1) FROM \"" + table.getName() + "$all_manifests\" WHERE added_delete_files_count > 0")).isEqualTo(1);
            // Verify after DELETE we have both DATA manifests (content = 0) and DELETE manifests (content = 1)
            assertThat((Long) computeScalar("SELECT count(1) FROM \"" + table.getName() + "$all_manifests\" WHERE content = 0")).isEqualTo(2);
            assertThat((Long) computeScalar("SELECT count(1) FROM \"" + table.getName() + "$all_manifests\" WHERE content = 1")).isEqualTo(1);
        }
    }

    @Test
    void testAllManifestsWithPartitionTable()
    {
        try (TestTable table = newTrinoTable("test_all_manifests", "WITH (partitioning = ARRAY['dt']) AS SELECT 1 x, DATE '2021-01-01' dt")) {
            assertThat(query("SELECT partition_summaries FROM \"" + table.getName() + "$all_manifests\""))
                    .matches("VALUES CAST(ARRAY[ROW(false, false, VARCHAR '2021-01-01', VARCHAR '2021-01-01')] AS array(row(contains_null boolean, contains_nan boolean, lower_bound varchar, upper_bound varchar)))");
        }
    }

    @Test
    public void testManifestsTable()
    {
        assertQuery("SHOW COLUMNS FROM test_schema.\"test_table$manifests\"",
                "VALUES ('content', 'integer', '', '')," +
                        "('path', 'varchar', '', '')," +
                        "('length', 'bigint', '', '')," +
                        "('partition_spec_id', 'integer', '', '')," +
                        "('added_snapshot_id', 'bigint', '', '')," +
                        "('added_data_files_count', 'integer', '', '')," +
                        "('added_rows_count', 'bigint', '', '')," +
                        "('existing_data_files_count', 'integer', '', '')," +
                        "('existing_rows_count', 'bigint', '', '')," +
                        "('deleted_data_files_count', 'integer', '', '')," +
                        "('deleted_rows_count', 'bigint', '', '')," +
                        "('partition_summaries', 'array(row(\"contains_null\" boolean, \"contains_nan\" boolean, \"lower_bound\" varchar, \"upper_bound\" varchar))', '', '')");
        assertQuerySucceeds("SELECT * FROM test_schema.\"test_table$manifests\"");
        assertThat(query("SELECT content, added_data_files_count, existing_rows_count, added_rows_count, deleted_data_files_count, deleted_rows_count, partition_summaries FROM test_schema.\"test_table$manifests\""))
                .matches(
                        "VALUES " +
                                "    (0, 2, BIGINT '0', BIGINT '3', 0, BIGINT '0', CAST(ARRAY[ROW(false, false, '2019-09-08', '2019-09-09')] AS array(row(contains_null boolean, contains_nan boolean, lower_bound varchar, upper_bound varchar)))) , " +
                                "    (0, 2, BIGINT '0', BIGINT '3', 0, BIGINT '0', CAST(ARRAY[ROW(false, false, '2019-09-09', '2019-09-10')] AS array(row(contains_null boolean, contains_nan boolean, lower_bound varchar, upper_bound varchar))))");
        assertQuery("SELECT DISTINCT content FROM test_schema.\"test_table$manifests\"", "VALUES 0");

        assertQuerySucceeds("SELECT * FROM test_schema.\"test_table_multilevel_partitions$manifests\"");
        assertThat(query("SELECT content, added_data_files_count, existing_rows_count, added_rows_count, deleted_data_files_count, deleted_rows_count, partition_summaries FROM test_schema.\"test_table_multilevel_partitions$manifests\""))
                .matches(
                        "VALUES " +
                                "(0, 3, BIGINT '0', BIGINT '3', 0, BIGINT '0', CAST(ARRAY[ROW(false, false, '0', '1'), ROW(false, false, '2019-09-08', '2019-09-09')] AS array(row(contains_null boolean, contains_nan boolean, lower_bound varchar, upper_bound varchar))))");

        assertQuerySucceeds("SELECT * FROM test_schema.\"test_table_with_dml$manifests\"");
        assertThat(query("SELECT content, added_data_files_count, existing_rows_count, added_rows_count, deleted_data_files_count, deleted_rows_count, partition_summaries FROM test_schema.\"test_table_with_dml$manifests\""))
                .matches(
                        "VALUES " +
                                // INSERT on '2022-01-01', '2022-02-02', '2022-03-03' partitions
                                "(0, 3, BIGINT '0', BIGINT '6', 0, BIGINT '0', CAST(ARRAY[ROW(false, false, '2022-01-01', '2022-03-03')] AS array(row(contains_null boolean, contains_nan boolean, lower_bound varchar, upper_bound varchar)))), " +
                                // UPDATE on '2022-01-01' partition
                                "(1, 1, BIGINT '0', BIGINT '1', 0, BIGINT '0', CAST(ARRAY[ROW(false, false, '2022-01-01', '2022-01-01')] AS array(row(contains_null boolean, contains_nan boolean, lower_bound varchar, upper_bound varchar)))), " +
                                "(0, 1, BIGINT '0', BIGINT '1', 0, BIGINT '0', CAST(ARRAY[ROW(false, false, '2022-01-01', '2022-01-01')] AS array(row(contains_null boolean, contains_nan boolean, lower_bound varchar, upper_bound varchar)))), " +
                                // DELETE from '2022-02-02' partition
                                "(1, 1, BIGINT '0', BIGINT '1', 0, BIGINT '0', CAST(ARRAY[ROW(false, false, '2022-02-02', '2022-02-02')] AS array(row(contains_null boolean, contains_nan boolean, lower_bound varchar, upper_bound varchar)))), " +
                                // INSERT on '2022-03-03', '2022-04-04' partitions
                                "(0, 2, BIGINT '0', BIGINT '2', 0, BIGINT '0', CAST(ARRAY[ROW(false, false, '2022-03-03', '2022-04-04')] AS array(row(contains_null boolean, contains_nan boolean, lower_bound varchar, upper_bound varchar))))");
    }

    @Test
    public void testFilesTable()
    {
        try (TestTable table = newTrinoTable("test_files_table", "AS SELECT 1 x")) {
            MaterializedResult result = computeActual("DESCRIBE " + table.getName());
            assertThat(result.getMaterializedRows().stream().map(row -> (String) row.getField(0)))
                    .doesNotContain("partition");
            assertQuerySucceeds("SELECT * FROM \"" + table.getName() + "$files\"");
        }
    }

    @Test
    public void testFilesTableDeleteFileDeduplication()
            throws Exception
    {
        try (TestTable testTable = newTrinoTable("test_files_delete_dedup_", "WITH (partitioning = ARRAY['regionkey']) AS SELECT * FROM tpch.tiny.nation")) {
            String tableName = testTable.getName();
            Table icebergTable = loadTable(tableName);

            // Verify initial state: only data files, no delete files
            assertThat(query("SELECT count(*) FROM \"" + tableName + "$files\" WHERE content = 0"))
                    .matches("VALUES BIGINT '5'"); // one data file per regionkey partition
            assertThat(query("SELECT count(*) FROM \"" + tableName + "$files\" WHERE content != 0"))
                    .matches("VALUES BIGINT '0'");

            // Write a position delete via MOR path
            assertUpdate("DELETE FROM " + tableName + " WHERE nationkey = 7", 1);

            // Write an equality delete file for regionkey=2
            writeEqualityDeleteForTable(
                    icebergTable,
                    fileSystemFactory,
                    Optional.of(icebergTable.spec()),
                    Optional.of(new PartitionData(new Long[] {2L})),
                    ImmutableMap.of("regionkey", 2L),
                    Optional.empty());

            // Verify: each file path should appear exactly once (no duplicates)
            assertThat(query("SELECT count(*) FROM \"" + tableName + "$files\" WHERE content = 1"))
                    .matches("VALUES BIGINT '1'"); // exactly 1 position delete file
            assertThat(query("SELECT count(*) FROM \"" + tableName + "$files\" WHERE content = 2"))
                    .matches("VALUES BIGINT '1'"); // exactly 1 equality delete file

            // Verify no duplicate file paths exist
            assertThat(query("SELECT count(file_path) - count(DISTINCT file_path) FROM \"" + tableName + "$files\""))
                    .matches("VALUES BIGINT '0'");
        }
    }

    @Test
    public void testFilesTableDeletionVectors()
    {
        try (TestTable testTable = newTrinoTable("test_files_dv_", "(id INTEGER) WITH (format_version = 3, format = 'PARQUET')")) {
            String tableName = testTable.getName();

            // Insert data across multiple data files
            for (int i = 0; i < 3; i++) {
                assertUpdate("INSERT INTO " + tableName + " SELECT x FROM UNNEST(sequence(%s, %s)) t(x)".formatted(i * 100 + 1, (i + 1) * 100), 100);
            }

            // Verify initial state: 3 data files, no delete files
            assertThat(query("SELECT count(*) FROM \"" + tableName + "$files\" WHERE content = 0"))
                    .matches("VALUES BIGINT '3'");
            assertThat(query("SELECT count(*) FROM \"" + tableName + "$files\" WHERE content != 0"))
                    .matches("VALUES BIGINT '0'");

            // Delete rows to create deletion vectors (stored in shared Puffin files)
            assertUpdate("DELETE FROM " + tableName + " WHERE id % 2 = 0", 150);

            // In v3, deletion vectors for multiple data files are stored in a single Puffin file.
            // The $files table shows one entry per DV (one per data file), all sharing the same file_path.
            // content_offset and content_size_in_bytes distinguish individual DVs within the shared Puffin file.
            assertThat(query("SELECT count(*) FROM \"" + tableName + "$files\" WHERE content = 1"))
                    .matches("VALUES BIGINT '3'"); // one DV entry per data file
            assertThat(query("SELECT count_if(file_format = 'PUFFIN') FROM \"" + tableName + "$files\" WHERE content = 1"))
                    .matches("VALUES BIGINT '3'");
            // All DV entries share the same Puffin file path
            assertThat(query("SELECT count(DISTINCT file_path) FROM \"" + tableName + "$files\" WHERE content = 1"))
                    .matches("VALUES BIGINT '1'");

            // Each DV entry has distinct content_offset within the shared Puffin file
            assertThat(query("SELECT count(DISTINCT content_offset) FROM \"" + tableName + "$files\" WHERE content = 1"))
                    .matches("VALUES BIGINT '3'");
            // All DV entries have non-null content_offset and content_size_in_bytes
            assertThat(query("SELECT count(*) FROM \"" + tableName + "$files\" WHERE content = 1 AND content_offset IS NOT NULL AND content_size_in_bytes IS NOT NULL"))
                    .matches("VALUES BIGINT '3'");
            // Data files have null content_offset and content_size_in_bytes
            assertThat(query("SELECT count(*) FROM \"" + tableName + "$files\" WHERE content = 0 AND content_offset IS NULL AND content_size_in_bytes IS NULL"))
                    .matches("VALUES BIGINT '3'");
        }
    }

    @Test
    public void testFilesPartitionTable()
    {
        assertQuery("SHOW COLUMNS FROM test_schema.\"test_table$files\"",
                "VALUES ('content', 'integer', '', '')," +
                        "('file_path', 'varchar', '', '')," +
                        "('file_format', 'varchar', '', '')," +
                        "('spec_id', 'integer', '', '')," +
                        "('partition', 'row(\"_date\" date)', '', '')," +
                        "('record_count', 'bigint', '', '')," +
                        "('file_size_in_bytes', 'bigint', '', '')," +
                        "('column_sizes', 'map(integer, bigint)', '', '')," +
                        "('value_counts', 'map(integer, bigint)', '', '')," +
                        "('null_value_counts', 'map(integer, bigint)', '', '')," +
                        "('nan_value_counts', 'map(integer, bigint)', '', '')," +
                        "('lower_bounds', 'row(\"1\" bigint, \"2\" date)', '', '')," +
                        "('upper_bounds', 'row(\"1\" bigint, \"2\" date)', '', '')," +
                        "('key_metadata', 'varbinary', '', '')," +
                        "('split_offsets', 'array(bigint)', '', '')," +
                        "('equality_ids', 'array(integer)', '', '')," +
                        "('sort_order_id', 'integer', '', '')," +
                        "('readable_metrics', 'json', '', '')," +
                        "('added_snapshot_id', 'bigint', '', '')," +
                        "('file_sequence_number', 'bigint', '', '')," +
                        "('data_sequence_number', 'bigint', '', '')," +
                        "('referenced_data_file', 'varchar', '', '')," +
                        "('pos', 'bigint', '', '')," +
                        "('manifest_location', 'varchar', '', '')," +
                        "('first_row_id', 'bigint', '', '')," +
                        "('content_offset', 'bigint', '', '')," +
                        "('content_size_in_bytes', 'bigint', '', '')");
        assertQuerySucceeds("SELECT * FROM test_schema.\"test_table$files\"");

        long offset = format == PARQUET ? 4L : 3L;
        assertThat(computeActual("SELECT split_offsets FROM test_schema.\"test_table$files\""))
                .isEqualTo(resultBuilder(ImmutableList.of(new ArrayType(BIGINT)))
                        .row(ImmutableList.of(offset))
                        .row(ImmutableList.of(offset))
                        .row(ImmutableList.of(offset))
                        .row(ImmutableList.of(offset))
                        .build());
    }

    @Test
    public void testFilesTableAddedSnapshotId()
    {
        assertThat(query("SELECT count(*) FROM test_schema.\"test_table$files\" WHERE added_snapshot_id IS NOT NULL"))
                .matches("VALUES BIGINT '4'");
        assertThat(query("SELECT count(DISTINCT added_snapshot_id) FROM test_schema.\"test_table$files\""))
                .matches("VALUES BIGINT '2'");
        assertThat(query("SELECT count(*) FROM test_schema.\"test_table$files\" f " +
                "WHERE f.added_snapshot_id IN (SELECT snapshot_id FROM test_schema.\"test_table$snapshots\")"))
                .matches("VALUES BIGINT '4'");
    }

    @Test
    void testFilesTableReadableMetrics()
    {
        testFilesTableReadableMetrics(
                "boolean",
                "VALUES  true, false, NULL",
                "{\"x\":{\"column_size\":" + columnSize(33) + ",\"value_count\":3,\"null_value_count\":1,\"nan_value_count\":null,\"lower_bound\":false,\"upper_bound\":true}}");
        testFilesTableReadableMetrics(
                "int",
                "VALUES -1, 1",
                "{\"x\":{\"column_size\":" + columnSize(40) + ",\"value_count\":2,\"null_value_count\":0,\"nan_value_count\":null,\"lower_bound\":-1,\"upper_bound\":1}}");
        testFilesTableReadableMetrics(
                "bigint",
                "VALUES -123, 999",
                "{\"x\":{\"column_size\":" + columnSize(48) + ",\"value_count\":2,\"null_value_count\":0,\"nan_value_count\":null,\"lower_bound\":-123,\"upper_bound\":999}}");
        testFilesTableReadableMetrics(
                "real",
                "VALUES -1.1, 1.1, nan()",
                "{\"x\":{\"column_size\":" + columnSize(44) + ",\"value_count\":3,\"null_value_count\":0,\"nan_value_count\":" + nanCount(1) + ",\"lower_bound\":null,\"upper_bound\":null}}");
        testFilesTableReadableMetrics(
                "double",
                "VALUES -1.1, 1.1, nan()",
                "{\"x\":{\"column_size\":" + columnSize(53) + ",\"value_count\":3,\"null_value_count\":0,\"nan_value_count\":" + nanCount(1) + ",\"lower_bound\":null,\"upper_bound\":null}}");
        testFilesTableReadableMetrics(
                "decimal(3,1)",
                "VALUES -3.14, 3.14",
                "{\"x\":{\"column_size\":" + columnSize(40) + ",\"value_count\":2,\"null_value_count\":0,\"nan_value_count\":null,\"lower_bound\":\"-3.1\",\"upper_bound\":\"3.1\"}}");
        testFilesTableReadableMetrics(
                "date",
                "VALUES DATE '1960-01-01', DATE '9999-12-31'",
                "{\"x\":{\"column_size\":" + columnSize(40) + ",\"value_count\":2,\"null_value_count\":0,\"nan_value_count\":null,\"lower_bound\":\"1960-01-01\",\"upper_bound\":\"9999-12-31\"}}");
        testFilesTableReadableMetrics(
                "time",
                "VALUES TIME '00:00:00.000', TIME '12:34:56.999999'",
                "{\"x\":{\"column_size\":" + columnSize(48) + ",\"value_count\":2,\"null_value_count\":0,\"nan_value_count\":null,\"lower_bound\":\"00:00:00\",\"upper_bound\":\"12:34:56.999999\"}}");
        testFilesTableReadableMetrics(
                "timestamp",
                "VALUES TIMESTAMP '1960-01-01 00:00:00', TIMESTAMP '9999-12-31 12:34:56.999999'",
                "{\"x\":{\"column_size\":" + columnSize(48) + ",\"value_count\":2,\"null_value_count\":0,\"nan_value_count\":null,\"lower_bound\":\"1960-01-01T00:00:00\",\"upper_bound\":\"9999-12-31T12:34:56.999999\"}}");
        testFilesTableReadableMetrics(
                "timestamp with time zone",
                "VALUES TIMESTAMP '1960-01-01 00:00:00 UTC', TIMESTAMP '9999-12-31 12:34:56.999999 UTC'",
                "{\"x\":{\"column_size\":" + columnSize(48) + ",\"value_count\":2,\"null_value_count\":0,\"nan_value_count\":null,\"lower_bound\":\"1960-01-01T00:00:00+00:00\",\"upper_bound\":\"9999-12-31T12:34:56.999999+00:00\"}}");
        testFilesTableReadableMetrics(
                "varchar",
                "VALUES 'alice', 'bob'",
                "{\"x\":{\"column_size\":" + columnSize(50) + ",\"value_count\":2,\"null_value_count\":0,\"nan_value_count\":null,\"lower_bound\":\"alice\",\"upper_bound\":\"bob\"}}");
        testFilesTableReadableMetrics(
                "uuid",
                "VALUES UUID '09e1efb9-9e87-465e-abaf-0c67f4841114', UUID '0f2ef2b3-3c5a-4834-ba91-61be53ff8fbb'",
                "{\"x\":{\"column_size\":" + columnSize(64) + ",\"value_count\":2,\"null_value_count\":0,\"nan_value_count\":null,\"lower_bound\":" + value("\"09e1efb9-9e87-465e-abaf-0c67f4841114\"", null) + ",\"upper_bound\":" + value("\"0f2ef2b3-3c5a-4834-ba91-61be53ff8fbb\"", null) + "}}");
        testFilesTableReadableMetrics(
                "varbinary",
                "VALUES x'12', x'34'",
                "{\"x\":{\"column_size\":" + columnSize(44) + ",\"value_count\":2,\"null_value_count\":0,\"nan_value_count\":null,\"lower_bound\":" + value("\"12\"", null) + ",\"upper_bound\":" + value("\"34\"", null) + "}}");
        testFilesTableReadableMetrics(
                "row(y int)",
                "SELECT (CAST(ROW(123) AS ROW(y int)))",
                "{\"x.y\":{\"column_size\":" + columnSize(37) + ",\"value_count\":1,\"null_value_count\":0,\"nan_value_count\":null,\"lower_bound\":123,\"upper_bound\":123}}");
        testFilesTableReadableMetrics(
                "array(int)",
                "VALUES ARRAY[123]",
                "{\"x.element\":{\"column_size\":" + columnSize(43) + ",\"value_count\":" + value(1, null) + ",\"null_value_count\":" + value(0, null) + ",\"nan_value_count\":null,\"lower_bound\":null,\"upper_bound\":null}}");
        testFilesTableReadableMetrics(
                "map(int, int)",
                "VALUES map(ARRAY[1,3], ARRAY[2,4])",
                "{" +
                        "\"x.key\":{\"column_size\":" + columnSize(47) + ",\"value_count\":" + value(2, null) + ",\"null_value_count\":" + value(0, null) + ",\"nan_value_count\":null,\"lower_bound\":null,\"upper_bound\":null}," +
                        "\"x.value\":{\"column_size\":" + columnSize(47) + ",\"value_count\":" + value(2, null) + ",\"null_value_count\":" + value(0, null) + ",\"nan_value_count\":null,\"lower_bound\":null,\"upper_bound\":null}" +
                        "}");
    }

    private void testFilesTableReadableMetrics(@Language("SQL") String type, @Language("SQL") String values, @Language("JSON") String... readableMetrics)
    {
        try (TestTable table = newTrinoTable("test_files_table", "(x " + type + ")")) {
            getQueryRunner().execute("INSERT INTO " + table.getName() + " " + values);
            assertThat(computeActual("SELECT readable_metrics FROM \"" + table.getName() + "$files\"").getOnlyColumnAsSet())
                    .containsExactlyInAnyOrder(readableMetrics);
        }
    }

    @Test
    public void testFilesSchemaEvolution()
    {
        try (TestTable table = newTrinoTable("test_files_table", "WITH (partitioning = ARRAY['part']) AS SELECT 1 x, 2 part")) {
            assertThat(query("SELECT partition FROM \"" + table.getName() + "$files\""))
                    .matches("SELECT CAST(ROW(2) AS ROW(part int))");

            assertUpdate("ALTER TABLE " + table.getName() + " ADD COLUMN another_part int");
            assertUpdate("ALTER TABLE " + table.getName() + " SET PROPERTIES partitioning = ARRAY['part', 'another_part']");
            assertThat(query("SELECT partition FROM \"" + table.getName() + "$files\""))
                    .matches("SELECT CAST(ROW(2, NULL) AS ROW(part int, another_part int))");

            assertUpdate("ALTER TABLE " + table.getName() + " RENAME COLUMN part TO part_renamed");
            assertThat(query("SELECT partition FROM \"" + table.getName() + "$files\""))
                    .matches("SELECT CAST(ROW(2, NULL) AS ROW(part int, another_part int))");
        }
    }

    @Test
    public void testFilesNestedPartition()
    {
        try (TestTable table = newTrinoTable(
                "test_files_table",
                "WITH (partitioning = ARRAY['\"part.nested\"']) AS SELECT 1 x, CAST(ROW(2) AS ROW(nested int)) part")) {
            assertThat(query("SELECT partition.\"part.nested\" FROM \"" + table.getName() + "$files\""))
                    .matches("VALUES 2");
        }
    }

    @Test
    public void testFilesTableWithDelete()
    {
        assertUpdate("CREATE TABLE test_schema.test_table_with_delete (_bigint BIGINT, _date DATE) WITH (partitioning = ARRAY['_date'])");
        assertUpdate("INSERT INTO test_schema.test_table_with_delete VALUES (0, CAST('2019-09-08' AS DATE)), (1, CAST('2019-09-09' AS DATE)), (2, CAST('2019-09-09' AS DATE))", 3);
        assertUpdate("INSERT INTO test_schema.test_table_with_delete VALUES (3, CAST('2019-09-09' AS DATE)), (4, CAST('2019-09-10' AS DATE)), (5, CAST('2019-09-10' AS DATE))", 3);
        assertUpdate("DELETE FROM test_schema.test_table_with_delete WHERE _bigint = 5", 1);
        assertUpdate("DELETE FROM test_schema.test_table_with_delete WHERE _bigint = 2", 1);

        assertQuery("SELECT count(*) FROM test_schema.test_table_with_delete", "VALUES 4");
        assertQuery("SELECT count(*) FROM test_schema.\"test_table_with_delete$files\" WHERE content = " + FileContent.DATA.id(), "VALUES 4");
        assertQuery("SELECT count(*) FROM test_schema.\"test_table_with_delete$files\" WHERE content = " + FileContent.POSITION_DELETES.id(), "VALUES 2");
        assertQuery("SELECT count(*) FROM test_schema.\"test_table_with_delete$files\" WHERE content = " + FileContent.EQUALITY_DELETES.id(), "VALUES 0");

        assertUpdate("DROP TABLE IF EXISTS test_schema.test_table_with_delete");
    }

    @Test
    void testAllEntriesTable()
    {
        try (TestTable table = newTrinoTable("test_all_entries", "AS SELECT 1 id, DATE '2014-01-01' dt")) {
            assertThat(query("DESCRIBE \"" + table.getName() + "$all_entries\""))
                    .matches("DESCRIBE \"" + table.getName() + "$entries\"");

            assertThat(query("SELECT * FROM \"" + table.getName() + "$all_entries\""))
                    .matches("SELECT * FROM \"" + table.getName() + "$entries\"");

            assertUpdate("DELETE FROM " + table.getName(), 1);

            assertThat(computeActual("SELECT status FROM \"" + table.getName() + "$all_entries\"").getOnlyColumnAsSet())
                    .containsExactly(1, 2);
            assertThat(computeActual("SELECT status FROM \"" + table.getName() + "$entries\"").getOnlyColumnAsSet())
                    .containsExactly(2);
            assertThat(query("SELECT * FROM \"" + table.getName() + "$all_entries\" WHERE status = 2"))
                    .matches("SELECT * FROM \"" + table.getName() + "$entries\"");
        }
    }

    @Test
    void testEntriesTableAfterDropColumn()
    {
        try (TestTable table = newTrinoTable("test_entries_drop_column", "AS SELECT 1 id, 'a' dropped")) {
            assertUpdate("ALTER TABLE " + table.getName() + " DROP COLUMN dropped");

            assertThat(query("SELECT data_file.lower_bounds, data_file.upper_bounds FROM \"" + table.getName() + "$entries\"")).skippingTypesCheck()
                    .matches("VALUES (MAP(ARRAY[1], ARRAY['1']), MAP(ARRAY[1], ARRAY['1']))");

            assertThat(query("SELECT data_file.lower_bounds, data_file.upper_bounds FROM \"" + table.getName() + "$all_entries\"")).skippingTypesCheck()
                    .matches("VALUES (MAP(ARRAY[1], ARRAY['1']), MAP(ARRAY[1], ARRAY['1']))");
        }
    }

    @Test
    void testEntriesTable()
    {
        try (TestTable table = newTrinoTable("test_entries", "AS SELECT 1 id, DATE '2014-01-01' dt")) {
            assertQuery("SHOW COLUMNS FROM \"" + table.getName() + "$entries\"",
                    "VALUES ('status', 'integer', '', '')," +
                            "('snapshot_id', 'bigint', '', '')," +
                            "('sequence_number', 'bigint', '', '')," +
                            "('file_sequence_number', 'bigint', '', '')," +
                            "('data_file', 'row(\"content\" integer, \"file_path\" varchar, \"file_format\" varchar, \"spec_id\" integer, \"record_count\" bigint, \"file_size_in_bytes\" bigint, " +
                            "\"column_sizes\" map(integer, bigint), \"value_counts\" map(integer, bigint), \"null_value_counts\" map(integer, bigint), \"nan_value_counts\" map(integer, bigint), " +
                            "\"lower_bounds\" map(integer, varchar), \"upper_bounds\" map(integer, varchar), \"key_metadata\" varbinary, \"split_offsets\" array(bigint), " +
                            "\"equality_ids\" array(integer), \"sort_order_id\" integer)', '', '')," +
                            "('readable_metrics', 'json', '', '')");

            Table icebergTable = loadTable(table.getName());
            Snapshot snapshot = icebergTable.currentSnapshot();
            long snapshotId = snapshot.snapshotId();
            long sequenceNumber = snapshot.sequenceNumber();

            assertThat(computeScalar("SELECT status FROM \"" + table.getName() + "$entries\""))
                    .isEqualTo(1);
            assertThat(computeScalar("SELECT snapshot_id FROM \"" + table.getName() + "$entries\""))
                    .isEqualTo(snapshotId);
            assertThat(computeScalar("SELECT sequence_number FROM \"" + table.getName() + "$entries\""))
                    .isEqualTo(sequenceNumber);
            assertThat(computeScalar("SELECT file_sequence_number FROM \"" + table.getName() + "$entries\""))
                    .isEqualTo(1L);

            MaterializedRow dataFile = (MaterializedRow) computeScalar("SELECT data_file FROM \"" + table.getName() + "$entries\"");
            assertThat(dataFile.getFieldCount()).isEqualTo(16);
            assertThat(dataFile.getField(0)).isEqualTo(0); // content
            assertThat((String) dataFile.getField(1)).endsWith(format.toString().toLowerCase(ENGLISH)); // file_path
            assertThat(dataFile.getField(2)).isEqualTo(format.toString()); // file_format
            assertThat(dataFile.getField(3)).isEqualTo(0); // spec_id
            assertThat(dataFile.getField(4)).isEqualTo(1L); // record_count
            assertThat((long) dataFile.getField(5)).isPositive(); // file_size_in_bytes
            assertThat(dataFile.getField(6)).isEqualTo(value(Map.of(1, 36L, 2, 36L), null)); // column_sizes
            assertThat(dataFile.getField(7)).isEqualTo(Map.of(1, 1L, 2, 1L)); // value_counts
            assertThat(dataFile.getField(8)).isEqualTo(Map.of(1, 0L, 2, 0L)); // null_value_counts
            assertThat(dataFile.getField(9)).isEqualTo(value(Map.of(), null)); // nan_value_counts
            assertThat(dataFile.getField(10)).isEqualTo(Map.of(1, "1", 2, "2014-01-01")); // lower_bounds
            assertThat(dataFile.getField(11)).isEqualTo(Map.of(1, "1", 2, "2014-01-01")); // upper_bounds
            assertThat(dataFile.getField(12)).isNull(); // key_metadata
            assertThat(dataFile.getField(13)).isEqualTo(List.of(value(4L, 3L))); // split_offsets
            assertThat(dataFile.getField(14)).isNull(); // equality_ids
            assertThat(dataFile.getField(15)).isEqualTo(0); // sort_order_id

            assertThat(computeScalar("SELECT readable_metrics FROM \"" + table.getName() + "$entries\""))
                    .isEqualTo("{" +
                            "\"dt\":{\"column_size\":" + value(36, null) + ",\"value_count\":1,\"null_value_count\":0,\"nan_value_count\":null,\"lower_bound\":\"2014-01-01\",\"upper_bound\":\"2014-01-01\"}," +
                            "\"id\":{\"column_size\":" + value(36, null) + ",\"value_count\":1,\"null_value_count\":0,\"nan_value_count\":null,\"lower_bound\":1,\"upper_bound\":1}" +
                            "}");
        }
    }

    @Test
    void testEntriesAfterPositionDelete()
    {
        try (TestTable table = new TestTable(getQueryRunner()::execute, "test_entries", "AS SELECT 1 id, DATE '2014-01-01' dt")) {
            assertUpdate("DELETE FROM " + table.getName() + " WHERE id = 1", 1);

            Table icebergTable = loadTable(table.getName());
            Snapshot snapshot = icebergTable.currentSnapshot();
            long snapshotId = snapshot.snapshotId();
            long sequenceNumber = snapshot.sequenceNumber();

            assertThat(computeScalar("SELECT status FROM \"" + table.getName() + "$entries\"" + " WHERE snapshot_id = " + snapshotId))
                    .isEqualTo(1);
            assertThat(computeScalar("SELECT snapshot_id FROM \"" + table.getName() + "$entries\"" + " WHERE snapshot_id = " + snapshotId))
                    .isEqualTo(snapshotId);
            assertThat(computeScalar("SELECT sequence_number FROM \"" + table.getName() + "$entries\"" + " WHERE snapshot_id = " + snapshotId))
                    .isEqualTo(sequenceNumber);
            assertThat(computeScalar("SELECT file_sequence_number FROM \"" + table.getName() + "$entries\"" + " WHERE snapshot_id = " + snapshotId))
                    .isEqualTo(2L);

            MaterializedRow deleteFile = (MaterializedRow) computeScalar("SELECT data_file FROM \"" + table.getName() + "$entries\"" + " WHERE snapshot_id = " + snapshotId);
            assertThat(deleteFile.getFieldCount()).isEqualTo(16);
            assertThat(deleteFile.getField(0)).isEqualTo(1); // content
            assertThat((String) deleteFile.getField(1)).endsWith(format.toString().toLowerCase(ENGLISH)); // file_path
            assertThat(deleteFile.getField(2)).isEqualTo(format.toString()); // file_format
            assertThat(deleteFile.getField(3)).isEqualTo(0); // spec_id
            assertThat(deleteFile.getField(4)).isEqualTo(1L); // record_count
            assertThat((long) deleteFile.getField(5)).isPositive(); // file_size_in_bytes

            @SuppressWarnings("unchecked")
            Map<Integer, Long> columnSizes = (Map<Integer, Long>) deleteFile.getField(6);
            switch (format) {
                case ORC -> assertThat(columnSizes).isNull();
                case PARQUET -> assertThat(columnSizes)
                        .hasSize(2)
                        .satisfies(_ -> assertThat(columnSizes.get(DELETE_FILE_POS.fieldId())).isPositive())
                        .satisfies(_ -> assertThat(columnSizes.get(DELETE_FILE_PATH.fieldId())).isPositive());
                default -> throw new IllegalArgumentException("Unsupported format: " + format);
            }

            assertThat(deleteFile.getField(7)).isEqualTo(Map.of(DELETE_FILE_POS.fieldId(), 1L, DELETE_FILE_PATH.fieldId(), 1L)); // value_counts
            assertThat(deleteFile.getField(8)).isEqualTo(Map.of(DELETE_FILE_POS.fieldId(), 0L, DELETE_FILE_PATH.fieldId(), 0L)); // null_value_counts
            assertThat(deleteFile.getField(9)).isEqualTo(value(Map.of(), null)); // nan_value_counts

            // lower_bounds
            @SuppressWarnings("unchecked")
            Map<Integer, String> lowerBounds = (Map<Integer, String>) deleteFile.getField(10);
            assertThat(lowerBounds)
                    .hasSize(2)
                    .satisfies(_ -> assertThat(lowerBounds.get(DELETE_FILE_POS.fieldId())).isEqualTo("0"))
                    .satisfies(_ -> assertThat(lowerBounds.get(DELETE_FILE_PATH.fieldId())).contains(table.getName()));

            // upper_bounds
            @SuppressWarnings("unchecked")
            Map<Integer, String> upperBounds = (Map<Integer, String>) deleteFile.getField(11);
            assertThat(upperBounds)
                    .hasSize(2)
                    .satisfies(_ -> assertThat(upperBounds.get(DELETE_FILE_POS.fieldId())).isEqualTo("0"))
                    .satisfies(_ -> assertThat(upperBounds.get(DELETE_FILE_PATH.fieldId())).contains(table.getName()));

            assertThat(deleteFile.getField(12)).isNull(); // key_metadata
            assertThat(deleteFile.getField(13)).isEqualTo(List.of(value(4L, 3L))); // split_offsets
            assertThat(deleteFile.getField(14)).isNull(); // equality_ids
            assertThat(deleteFile.getField(15)).isNull(); // sort_order_id

            assertThat(computeScalar("SELECT readable_metrics FROM \"" + table.getName() + "$entries\"" + " WHERE snapshot_id = " + snapshotId))
                    .isEqualTo(
                            """
                            {\
                            "dt":{"column_size":null,"value_count":null,"null_value_count":null,"nan_value_count":null,"lower_bound":null,"upper_bound":null},\
                            "id":{"column_size":null,"value_count":null,"null_value_count":null,"nan_value_count":null,"lower_bound":null,"upper_bound":null}\
                            }""");
        }
    }

    @Test
    void testEntriesAfterEqualityDelete()
            throws Exception
    {
        try (TestTable table = new TestTable(getQueryRunner()::execute, "test_entries", "AS SELECT 1 id, DATE '2014-01-01' dt")) {
            Table icebergTable = loadTable(table.getName());
            assertThat(icebergTable.currentSnapshot().summary()).containsEntry("total-equality-deletes", "0");
            writeEqualityDeleteForTable(icebergTable, fileSystemFactory, Optional.empty(), Optional.empty(), ImmutableMap.of("id", 1), Optional.empty());
            assertThat(icebergTable.currentSnapshot().summary()).containsEntry("total-equality-deletes", "1");

            Snapshot snapshot = icebergTable.currentSnapshot();
            long snapshotId = snapshot.snapshotId();
            long sequenceNumber = snapshot.sequenceNumber();

            assertThat(computeScalar("SELECT status FROM \"" + table.getName() + "$entries\"" + " WHERE snapshot_id = " + snapshotId))
                    .isEqualTo(1);
            assertThat(computeScalar("SELECT snapshot_id FROM \"" + table.getName() + "$entries\"" + " WHERE snapshot_id = " + snapshotId))
                    .isEqualTo(snapshotId);
            assertThat(computeScalar("SELECT sequence_number FROM \"" + table.getName() + "$entries\"" + " WHERE snapshot_id = " + snapshotId))
                    .isEqualTo(sequenceNumber);
            assertThat(computeScalar("SELECT file_sequence_number FROM \"" + table.getName() + "$entries\"" + " WHERE snapshot_id = " + snapshotId))
                    .isEqualTo(2L);

            MaterializedRow dataFile = (MaterializedRow) computeScalar("SELECT data_file FROM \"" + table.getName() + "$entries\"" + " WHERE snapshot_id = " + snapshotId);
            assertThat(dataFile.getFieldCount()).isEqualTo(16);
            assertThat(dataFile.getField(0)).isEqualTo(2); // content
            assertThat(dataFile.getField(3)).isEqualTo(0); // spec_id
            assertThat(dataFile.getField(4)).isEqualTo(1L); // record_count
            assertThat((long) dataFile.getField(5)).isPositive(); // file_size_in_bytes
            assertThat(dataFile.getField(6)).isEqualTo(Map.of(1, 51L)); // column_sizes
            assertThat(dataFile.getField(7)).isEqualTo(Map.of(1, 1L)); // value_counts
            assertThat(dataFile.getField(8)).isEqualTo(Map.of(1, 0L)); // null_value_counts
            assertThat(dataFile.getField(9)).isEqualTo(Map.of()); // nan_value_counts
            assertThat(dataFile.getField(10)).isEqualTo(Map.of(1, "1")); // lower_bounds
            assertThat(dataFile.getField(11)).isEqualTo(Map.of(1, "1")); // upper_bounds
            assertThat(dataFile.getField(12)).isNull(); // key_metadata
            assertThat(dataFile.getField(13)).isEqualTo(List.of(4L)); // split_offsets
            assertThat(dataFile.getField(14)).isEqualTo(List.of(1)); // equality_ids
            assertThat(dataFile.getField(15)).isEqualTo(0); // sort_order_id

            assertThat(computeScalar("SELECT readable_metrics FROM \"" + table.getName() + "$entries\"" + " WHERE snapshot_id = " + snapshotId))
                    .isEqualTo(
                            """
                            {\
                            "dt":{"column_size":null,"value_count":null,"null_value_count":null,"nan_value_count":null,"lower_bound":null,"upper_bound":null},\
                            "id":{"column_size":51,"value_count":1,"null_value_count":0,"nan_value_count":null,"lower_bound":1,"upper_bound":1}\
                            }""");
        }
    }

    @Test
    void testEntriesTableWithNullSortOrderId()
            throws Exception
    {
        // Iceberg spec (table spec v1/v2/v3) marks data_file.sort_order_id as optional: a null value
        // is a valid on-disk state meaning "unsorted", and readers must tolerate it. Writers such as
        // PyIceberg emit null here on default appends. Trino's own writer populates 0, which is why
        // reaching the code path from SQL is impossible — commit a DataFile directly through the
        // Iceberg Java API to produce a manifest entry with sort_order_id unset.
        try (TestTable table = new TestTable(getQueryRunner()::execute, "test_entries_null_sort_order", "AS SELECT 1 id")) {
            Table icebergTable = loadTable(table.getName());
            DataFile dataFile = DataFiles.builder(icebergTable.spec())
                    .withPath(icebergTable.location() + "/data/synthetic-no-sort-order." + format.name().toLowerCase(ENGLISH))
                    .withFormat(FileFormat.fromString(format.name()))
                    .withFileSizeInBytes(1234)
                    .withRecordCount(1)
                    .build();
            // DataFiles.Builder defaults sort_order_id to SortOrder.unsorted().orderId() (== 0).
            // The spec-valid null state is what PyIceberg emits; reach it by clearing the inherited
            // BaseFile.sortOrderId field so the manifest row is written with the column unset.
            Field sortOrderIdField = dataFile.getClass().getSuperclass().getDeclaredField("sortOrderId");
            sortOrderIdField.setAccessible(true);
            sortOrderIdField.set(dataFile, null);
            assertThat(dataFile.sortOrderId()).isNull();

            icebergTable.newAppend().appendFile(dataFile).commit();
            long appendedSnapshotId = icebergTable.currentSnapshot().snapshotId();

            // Reading $entries must not throw and must surface the null as SQL NULL.
            assertThat(computeScalar("SELECT data_file.sort_order_id FROM \"" + table.getName() + "$entries\"" +
                    " WHERE snapshot_id = " + appendedSnapshotId))
                    .isNull();
            // $all_entries shares the same code path and must also tolerate the null.
            assertThat(computeScalar("SELECT data_file.sort_order_id FROM \"" + table.getName() + "$all_entries\"" +
                    " WHERE snapshot_id = " + appendedSnapshotId))
                    .isNull();
        }
    }

    @Test
    public void testPartitionsColumns()
    {
        try (TestTable testTable = newTrinoTable("test_partition_columns",
                """
                WITH (partitioning = ARRAY[
                    '"r1.f1"',
                    'bucket(b1, 4)'
                ]) AS
                SELECT
                    CAST(ROW(1, 2) AS ROW(f1 INTEGER, f2 integeR)) as r1
                    , CAST('b' AS VARCHAR) as b1""")) {
            assertThat(query("SELECT partition FROM \"" + testTable.getName() + "$partitions\""))
                    .matches("SELECT CAST(ROW(1, 3) AS ROW(\"r1.f1\" INTEGER, b1_bucket INTEGER))");
        }

        try (TestTable testTable = newTrinoTable("test_partition_columns",
                """
                WITH (partitioning = ARRAY[
                    '"r1.f2"',
                    'bucket(b1, 4)',
                    '"r1.f1"'
                ]) AS
                SELECT
                    CAST(ROW('f1', 'f2') AS ROW(f1 VARCHAR, f2 VARCHAR)) as r1
                    , CAST('b' AS VARCHAR) as b1""")) {
            assertThat(query("SELECT partition FROM \"" + testTable.getName() + "$partitions\""))
                    .matches("SELECT CAST(ROW('f2', 3, 'f1') AS ROW(\"r1.f2\" VARCHAR, b1_bucket INTEGER, \"r1.f1\" VARCHAR))");
        }
    }

    @Test
    void testEntriesPartitionTable()
    {
        try (TestTable table = newTrinoTable(
                "test_entries_partition",
                "WITH (partitioning = ARRAY['dt']) AS SELECT 1 id, DATE '2014-01-01' dt")) {
            assertQuery("SHOW COLUMNS FROM \"" + table.getName() + "$entries\"",
                    "VALUES ('status', 'integer', '', '')," +
                            "('snapshot_id', 'bigint', '', '')," +
                            "('sequence_number', 'bigint', '', '')," +
                            "('file_sequence_number', 'bigint', '', '')," +
                            "('data_file', 'row(\"content\" integer, \"file_path\" varchar, \"file_format\" varchar, \"spec_id\" integer, \"partition\" row(\"dt\" date), \"record_count\" bigint, \"file_size_in_bytes\" bigint, " +
                            "\"column_sizes\" map(integer, bigint), \"value_counts\" map(integer, bigint), \"null_value_counts\" map(integer, bigint), \"nan_value_counts\" map(integer, bigint), " +
                            "\"lower_bounds\" map(integer, varchar), \"upper_bounds\" map(integer, varchar), \"key_metadata\" varbinary, \"split_offsets\" array(bigint), " +
                            "\"equality_ids\" array(integer), \"sort_order_id\" integer)', '', '')," +
                            "('readable_metrics', 'json', '', '')");

            assertThat(query("SELECT data_file.partition FROM \"" + table.getName() + "$entries\""))
                    .matches("SELECT CAST(ROW(DATE '2014-01-01') AS ROW(dt date))");
        }
    }

    @Test
    public void testPropertiesTable()
    {
        try (TestTable table = newTrinoTable("test_properties", "(x BIGINT,y DOUBLE) WITH (sorted_by = ARRAY['y', 'bucket(x, 3) DESC'])")) {
            Table icebergTable = loadTable(table.getName());
            Map<String, String> actualProperties = getTableProperties(table.getName());
            assertThat(actualProperties).contains(
                    entry("format", "iceberg/" + format.name()),
                    entry("provider", "iceberg"),
                    entry("current-snapshot-id", Long.toString(icebergTable.currentSnapshot().snapshotId())),
                    entry("location", icebergTable.location()),
                    entry("format-version", "2"),
                    entry("sort-order", "y ASC NULLS FIRST, bucket(x, 3) DESC NULLS LAST"),
                    entry("write.format.default", format.name()));
        }
    }

    @Test
    public void testPropertiesTableWithSortOrderTableProperty()
    {
        try (TestTable table = newTrinoTable("test_properties_sort_order", "(x BIGINT, y DOUBLE) WITH (sorted_by = ARRAY['y'])")) {
            loadTable(table.getName()).updateProperties().set("sort-order", "x ASC NULLS FIRST").commit();
            assertThat(getTableProperties(table.getName())).containsEntry("sort-order", "y ASC NULLS FIRST");
        }

        try (TestTable table = newTrinoTable("test_properties_sort_order", "(x BIGINT, y DOUBLE)")) {
            loadTable(table.getName()).updateProperties().set("sort-order", "x ASC NULLS FIRST").commit();
            assertThat(getTableProperties(table.getName())).doesNotContainKey("sort-order");
        }

        try (TestTable table = newTrinoTable(
                "test_properties_sort_order_transforms",
                "(vc VARCHAR, ts TIMESTAMP(6)) WITH (sorted_by = ARRAY['bucket(vc, 3)', 'truncate(vc, 3) DESC', 'year(ts) ASC NULLS LAST', 'month(ts) DESC NULLS FIRST', 'day(ts)', 'hour(ts)', 'void(vc)'])")) {
            assertThat(getTableProperties(table.getName())).containsEntry(
                    "sort-order",
                    "bucket(vc, 3) ASC NULLS FIRST, truncate(vc, 3) DESC NULLS LAST, year(ts) ASC NULLS LAST, month(ts) DESC NULLS FIRST, day(ts) ASC NULLS FIRST, hour(ts) ASC NULLS FIRST, void(vc) ASC NULLS FIRST");
        }
    }

    private Map<String, String> getTableProperties(String tableName)
    {
        return computeActual("SELECT key, value FROM \"" + tableName + "$properties\"").getMaterializedRows().stream()
                .collect(toImmutableMap(row -> (String) row.getField(0), row -> (String) row.getField(1)));
    }

    private Long nanCount(long value)
    {
        // Parquet does not have nan count metrics
        return format == PARQUET ? null : value;
    }

    private Long columnSize(long value)
    {
        // ORC does not have column size in readable metrics
        return format == ORC ? null : value;
    }

    private Object value(Object parquet, Object orc)
    {
        return format == PARQUET ? parquet : orc;
    }

    private BaseTable loadTable(String tableName)
    {
        return IcebergTestUtils.loadTable(tableName, metastore, fileSystemFactory, "hive", "tpch");
    }
}
