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
import com.google.common.collect.Lists;
import io.trino.metadata.Metadata;
import io.trino.metadata.QualifiedObjectName;
import io.trino.metadata.TableHandle;
import io.trino.metadata.TableVersion;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.PointerType;
import io.trino.spi.expression.FieldDereference;
import io.trino.spi.expression.Variable;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.MaterializedRow;
import io.trino.testing.QueryRunner;
import io.trino.tpch.TpchTable;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.RowType.field;
import static io.trino.spi.type.RowType.rowType;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static java.lang.Math.toIntExact;
import static org.assertj.core.api.Assertions.assertThat;

public class TestIcebergPartitionEvolution
        extends AbstractTestQueryFramework
{
    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        return IcebergQueryRunner.builder()
                .setInitialTables(ImmutableList.of(TpchTable.NATION))
                .build();
    }

    @Test
    public void testSelectPartition()
    {
        String tableName = "test_select_partition_from_files" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " WITH (partitioning = ARRAY['regionkey', 'truncate(name, 1)']) AS SELECT * FROM nation WHERE nationkey <= 2", 3);
        assertUpdate("ALTER TABLE " + tableName + " SET PROPERTIES partitioning = DEFAULT");
        assertUpdate("INSERT INTO " + tableName + " SELECT * FROM nation WHERE nationkey <= 2", 3);
        assertUpdate("ALTER TABLE " + tableName + " SET PROPERTIES partitioning = ARRAY['nationkey', 'regionkey', 'truncate(name, 1)']");
        assertUpdate("INSERT INTO " + tableName + " SELECT * FROM nation WHERE nationkey <= 2", 3);

        List<MaterializedRow> files = computeActual("SELECT partition FROM \"" + tableName + "$files\"").getMaterializedRows();
        assertThat(files).hasSize(7);
        List<List<Object>> partitionColumn = files.stream().map(materializedRow -> ((MaterializedRow) materializedRow.getField(0)).getFields()).toList();
        assertThat(partitionColumn).containsExactlyInAnyOrder(
                // ['regionkey', 'truncate(name, 1)']
                Lists.newArrayList(1L, "B", null),
                Lists.newArrayList(0L, "A", null),
                Lists.newArrayList(1L, "A", null),
                // DEFAULT
                Lists.newArrayList(null, null, null),
                // ['nationkey', 'regionkey', 'truncate(name, 1)']
                Lists.newArrayList(1L, "B", 2L),
                Lists.newArrayList(0L, "A", 0L),
                Lists.newArrayList(1L, "A", 1L));
        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testRemovePartitioning()
    {
        String tableName = "test_remove_partition_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " WITH (partitioning = ARRAY['regionkey', 'truncate(name, 1)']) AS SELECT * FROM nation WHERE nationkey < 10", 10);
        assertUpdate("ALTER TABLE " + tableName + " SET PROPERTIES partitioning = ARRAY[]");
        assertUpdate("INSERT INTO " + tableName + " SELECT * FROM nation WHERE nationkey >= 10", 15);

        List<MaterializedRow> files = computeActual("SELECT file_path, record_count FROM \"" + tableName + "$files\"").getMaterializedRows();
        List<MaterializedRow> unpartitionedFiles = files.stream()
                .filter(file -> !((String) file.getField(0)).contains("regionkey="))
                .collect(toImmutableList());

        List<MaterializedRow> partitionedFiles = files.stream()
                .filter(file -> ((String) file.getField(0)).contains("regionkey="))
                .collect(toImmutableList());

        int expectedFileCount = computeActual("SELECT DISTINCT regionkey, substring(name, 1, 1) FROM nation WHERE nationkey < 10").getRowCount();
        assertThat(partitionedFiles).hasSize(expectedFileCount);
        assertThat(partitionedFiles.stream().mapToLong(row -> (long) row.getField(1)).sum()).isEqualTo(10L);

        assertThat(unpartitionedFiles).hasSize(1);
        assertThat((long) unpartitionedFiles.get(0).getField(1)).isEqualTo(15);

        assertQuery("SELECT * FROM " + tableName, "SELECT * FROM nation");
        // Most partitions have one record each. regionkey=2, trunc_name=I has two records, and 15 records are unpartitioned
        assertQuery("SELECT record_count, count(*) FROM \"" + tableName + "$partitions\" GROUP BY record_count", "VALUES (1, 8), (2, 1), (15, 1)");
        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testGetPartitionColumns()
    {
        String tableName = "test_get_partition_columns_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " (a bigint, b bigint, ts timestamp(6), parent row(child bigint), unused bigint, event_date date, new_date date) " +
                "WITH (partitioning = ARRAY['a', 'day(ts)', '\"parent.child\"', 'void(unused)'])");
        assertUpdate("ALTER TABLE " + tableName + " SET PROPERTIES partitioning = ARRAY['bucket(b, 4)']");

        inTransaction(session -> {
            Metadata metadata = getQueryRunner().getPlannerContext().getMetadata();
            TableHandle table = metadata.getTableHandle(session, new QualifiedObjectName(session.getCatalog().orElseThrow(), session.getSchema().orElseThrow(), tableName)).orElseThrow();
            Map<String, ColumnHandle> columns = metadata.getColumnHandles(session, table);
            // the handle that a scan uses for the nested field
            ColumnHandle child = getOnlyElement(metadata.applyProjection(
                            session,
                            table,
                            ImmutableList.of(new FieldDereference(BIGINT, new Variable("parent", rowType(field("child", BIGINT))), 0)),
                            ImmutableMap.of("parent", columns.get("parent")))
                    .orElseThrow()
                    .getAssignments())
                    .getColumn();

            assertThat(metadata.getPartitionColumns(session, table)).containsExactlyInAnyOrder(columns.get("a"), columns.get("b"), columns.get("ts"), child);
        });

        // one partition column has the name of another column in the old snapshot, and the other one is missing there
        assertUpdate("INSERT INTO " + tableName + " (a) VALUES 1", 1);
        long snapshotId = (long) computeScalar("SELECT snapshot_id FROM \"" + tableName + "$history\" ORDER BY made_current_at DESC LIMIT 1");
        assertUpdate("ALTER TABLE " + tableName + " DROP COLUMN event_date");
        assertUpdate("ALTER TABLE " + tableName + " RENAME COLUMN new_date TO event_date");
        assertUpdate("ALTER TABLE " + tableName + " ADD COLUMN added bigint");
        assertUpdate("ALTER TABLE " + tableName + " SET PROPERTIES partitioning = ARRAY['event_date', 'added']");
        inTransaction(session -> {
            Metadata metadata = getQueryRunner().getPlannerContext().getMetadata();
            TableHandle table = metadata.getTableHandle(
                            session,
                            new QualifiedObjectName(session.getCatalog().orElseThrow(), session.getSchema().orElseThrow(), tableName),
                            Optional.empty(),
                            Optional.of(new TableVersion(PointerType.TARGET_ID, BIGINT, snapshotId)))
                    .orElseThrow();
            Map<String, ColumnHandle> columns = metadata.getColumnHandles(session, table);

            assertThat(metadata.getPartitionColumns(session, table))
                    .contains(columns.get("new_date"))
                    .doesNotContain(columns.get("event_date"));
        });
        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testDroppedPartitionFieldOnV1Table()
    {
        assertDroppedPartitionFieldOnV1Table("a", "b", "'void(a)','b'", "(NULL, 'another', 1, 1)");
        assertDroppedPartitionFieldOnV1Table("b", "a", "'a','void(b)'", "('yet', NULL, 1, 1)");
    }

    private void assertDroppedPartitionFieldOnV1Table(String droppedColumn, String keptColumn, String expectedPartitioning, String expectedAppendedPartitionRow)
    {
        String tableName = "test_dropped_partition_field_" + randomNameSuffix();
        try {
            assertUpdate("CREATE TABLE " + tableName + " (a varchar, b varchar, c varchar) WITH (format_version = 1, partitioning = ARRAY['a', 'b'])");
            assertUpdate(
                    "INSERT INTO " + tableName + " VALUES " +
                            "('one', 'small', 'snake')," +
                            "('one', 'small', 'rabbit')," +
                            "('one', 'big', 'rabbit')," +
                            "('another', 'small', 'snake')," +
                            "('something', 'completely', 'else')," +
                            "(NULL, NULL, 'nothing')",
                    6);

            assertUpdate("ALTER TABLE " + tableName + " SET PROPERTIES partitioning = ARRAY['" + keptColumn + "']");

            assertThat((String) computeScalar("SHOW CREATE TABLE " + tableName))
                    .contains("format_version = 1")
                    .contains("partitioning = ARRAY[" + expectedPartitioning + "]");

            assertQuery(
                    "SELECT * FROM " + tableName,
                    "VALUES ('one', 'small', 'snake'), ('one', 'small', 'rabbit'), ('one', 'big', 'rabbit'), ('another', 'small', 'snake'), ('something', 'completely', 'else'), (NULL, NULL, 'nothing')");

            assertQuery(
                    "SELECT column_name, data_type FROM information_schema.columns WHERE table_schema = CURRENT_SCHEMA AND table_name = '" + tableName + "$partitions'",
                    "VALUES " +
                            "('partition', 'row(\"a\" varchar, \"b\" varchar)')," +
                            "('record_count', 'bigint')," +
                            "('file_count', 'bigint')," +
                            "('total_size', 'bigint')," +
                            "('data', 'row(\"" + droppedColumn + "\" row(\"min\" varchar, \"max\" varchar, \"null_count\" bigint, \"nan_count\" bigint), \"c\" row(\"min\" varchar, \"max\" varchar, \"null_count\" bigint, \"nan_count\" bigint))')");

            assertQuery(
                    "SELECT partition.a, partition.b, record_count, file_count FROM \"" + tableName + "$partitions\"",
                    "VALUES " +
                            "('one', 'small', 2, 1)," +
                            "('one', 'big', 1, 1)," +
                            "('another', 'small', 1, 1)," +
                            "('something', 'completely', 1, 1)," +
                            "(NULL, NULL, 1, 1)");
            assertThat(query(
                    "SELECT partition.a, partition.b, data." + droppedColumn + ".min, data." + droppedColumn + ".max, data." + droppedColumn + ".null_count FROM \"" + tableName + "$partitions\" WHERE partition.a = 'one' AND partition.b = 'small'"))
                    .matches(droppedColumn.equals("a")
                            ? "VALUES (VARCHAR 'one', VARCHAR 'small', VARCHAR 'one', VARCHAR 'one', BIGINT '0')"
                            : "VALUES (VARCHAR 'one', VARCHAR 'small', VARCHAR 'small', VARCHAR 'small', BIGINT '0')");

            assertQuery(
                    "SHOW STATS FOR " + tableName,
                    "VALUES " +
                            "('a', 621.0, 3.0, 1. / 6, null, null, null)," +
                            "('b', 623.0, 3.0, 1. / 6, null, null, null)," +
                            "('c', 602.0, 4.0, 0.0, null, null, null)," +
                            "(null, null, null, null, 6.0, null, null)");

            assertUpdate("INSERT INTO " + tableName + " VALUES ('yet', 'another', 'row')", 1);
            assertQuery(
                    "SELECT * FROM " + tableName,
                    "VALUES ('one', 'small', 'snake'), ('one', 'small', 'rabbit'), ('one', 'big', 'rabbit'), ('another', 'small', 'snake'), ('something', 'completely', 'else'), (NULL, NULL, 'nothing'), ('yet', 'another', 'row')");
            assertQuery(
                    "SELECT partition.a, partition.b, record_count, file_count FROM \"" + tableName + "$partitions\"",
                    "VALUES " +
                            "('one', 'small', 2, 1)," +
                            "('one', 'big', 1, 1)," +
                            "('another', 'small', 1, 1)," +
                            "('something', 'completely', 1, 1)," +
                            "(NULL, NULL, 1, 1)," +
                            expectedAppendedPartitionRow);
        }
        finally {
            assertUpdate("DROP TABLE IF EXISTS " + tableName);
        }
    }

    @Test
    public void testAddPartitionColumn()
    {
        String tableName = "test_add_partition_column_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " WITH (partitioning = ARRAY['regionkey']) AS SELECT * FROM nation WHERE nationkey < 10", 10);
        assertUpdate("ALTER TABLE " + tableName + " SET PROPERTIES partitioning = ARRAY['regionkey', 'truncate(name, 1)']");
        assertUpdate("INSERT INTO " + tableName + " SELECT * FROM nation WHERE nationkey >= 10", 15);
        assertThat((String) computeActual("SHOW CREATE TABLE " + tableName).getOnlyValue()).contains("partitioning = ARRAY['regionkey','truncate(name, 1)']");

        List<MaterializedRow> files = computeActual("SELECT file_path, record_count FROM \"" + tableName + "$files\"").getMaterializedRows();
        List<MaterializedRow> initialFiles = files.stream()
                .filter(file -> !((String) file.getField(0)).contains("name_trunc"))
                .collect(toImmutableList());

        List<MaterializedRow> partitionedFiles = files.stream()
                .filter(file -> ((String) file.getField(0)).contains("name_trunc"))
                .collect(toImmutableList());

        int expectedInitialFiles = toIntExact((long) computeActual("SELECT count(distinct regionkey) FROM nation WHERE nationkey < 10").getOnlyValue());
        assertThat(initialFiles).hasSize(expectedInitialFiles);
        assertThat(initialFiles.stream().mapToLong(row -> (long) row.getField(1)).sum()).isEqualTo(10L);

        int expectedFinalFileCount = computeActual("SELECT DISTINCT regionkey, substring(name, 1, 1) FROM nation WHERE nationkey >= 10").getRowCount();
        assertThat(partitionedFiles).hasSize(expectedFinalFileCount);
        assertThat(partitionedFiles.stream().mapToLong(row -> (long) row.getField(1)).sum()).isEqualTo(15L);

        assertQuery("SELECT * FROM " + tableName, "SELECT * FROM nation");
        assertUpdate("DROP TABLE " + tableName);

        assertUpdate("CREATE TABLE " + tableName + " WITH (partitioning = ARRAY['truncate(name, 1)']) AS SELECT * FROM nation WHERE nationkey < 10", 10);
        assertUpdate("ALTER TABLE " + tableName + " SET PROPERTIES partitioning = ARRAY['truncate(name, 1)', 'regionkey']");
        assertUpdate("INSERT INTO " + tableName + " SELECT * FROM nation WHERE nationkey >= 10", 15);
        assertThat((String) computeActual("SHOW CREATE TABLE " + tableName).getOnlyValue()).contains("partitioning = ARRAY['truncate(name, 1)','regionkey']");

        files = computeActual("SELECT file_path, record_count FROM \"" + tableName + "$files\"").getMaterializedRows();
        initialFiles = files.stream()
                .filter(file -> !((String) file.getField(0)).contains("regionkey="))
                .collect(toImmutableList());

        partitionedFiles = files.stream()
                .filter(file -> ((String) file.getField(0)).contains("regionkey="))
                .collect(toImmutableList());

        expectedInitialFiles = computeActual("SELECT DISTINCT substring(name, 1, 1) FROM nation WHERE nationkey < 10").getRowCount();
        assertThat(initialFiles).hasSize(expectedInitialFiles);
        assertThat(initialFiles.stream().mapToLong(row -> (long) row.getField(1)).sum()).isEqualTo(10L);

        expectedFinalFileCount = computeActual("SELECT DISTINCT regionkey, substring(name, 1, 1) FROM nation WHERE nationkey >= 10").getRowCount();
        assertThat(partitionedFiles).hasSize(expectedFinalFileCount);
        assertThat(partitionedFiles.stream().mapToLong(row -> (long) row.getField(1)).sum()).isEqualTo(15L);

        assertQuery("SELECT * FROM " + tableName, "SELECT * FROM nation");
        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testChangePartitionTransform()
    {
        String tableName = "test_change_partition_transform_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " (ts, a) WITH (partitioning = ARRAY['year(ts)']) " +
                "AS VALUES (TIMESTAMP '2021-01-01 01:01:01.111111', 1), (TIMESTAMP '2022-02-02 02:02:02.222222', 2), (TIMESTAMP '2023-03-03 03:03:03.333333', 3)", 3);
        assertUpdate("ALTER TABLE " + tableName + " SET PROPERTIES partitioning = ARRAY['month(ts)']");
        assertUpdate("INSERT INTO " + tableName + " VALUES (TIMESTAMP '2024-04-04 04:04:04.444444', 4), (TIMESTAMP '2025-05-05 05:05:05.555555', 5)", 2);
        assertThat((String) computeActual("SHOW CREATE TABLE " + tableName).getOnlyValue()).contains("partitioning = ARRAY['month(ts)']");

        List<MaterializedRow> files = computeActual("SELECT file_path, record_count FROM \"" + tableName + "$files\"").getMaterializedRows();
        List<MaterializedRow> yearPartitionedFiles = files.stream()
                .filter(file -> {
                    String filePath = ((String) file.getField(0));
                    return filePath.contains("ts_year") && !filePath.contains("ts_month");
                })
                .collect(toImmutableList());

        List<MaterializedRow> monthPartitionedFiles = files.stream()
                .filter(file -> {
                    String filePath = ((String) file.getField(0));
                    return !filePath.contains("ts_year") && filePath.contains("ts_month");
                })
                .collect(toImmutableList());

        assertThat(yearPartitionedFiles).hasSize(3);
        assertThat(monthPartitionedFiles).hasSize(2);
        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testAddNestedPartitioning()
    {
        String tableName = "test_add_nested_partition_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " (id INT, district ROW(name VARCHAR), state ROW(name VARCHAR)) WITH (partitioning = ARRAY['\"state.name\"'])");
        assertUpdate(
                "INSERT INTO " + tableName + " VALUES " +
                        "(1, ROW('Patna'), ROW('BH')), " +
                        "(2, ROW('Gaya'), ROW('BH')), " +
                        "(3, ROW('Bengaluru'), ROW('KA')), " +
                        "(4, ROW('Mengaluru'), ROW('KA'))",
                4);

        assertUpdate("ALTER TABLE " + tableName + " SET PROPERTIES partitioning = ARRAY['\"state.name\"', '\"district.name\"']");

        assertThat((String) computeActual("SHOW CREATE TABLE " + tableName).getOnlyValue()).contains("partitioning = ARRAY['\"state.name\"','\"district.name\"']");

        assertUpdate(
                "INSERT INTO " + tableName + " VALUES " +
                        "(1, ROW('Patna'), ROW('BH')), " +
                        "(2, ROW('Patna'), ROW('BH')), " +
                        "(3, ROW('Bengaluru'), ROW('KA')), " +
                        "(4, ROW('Mengaluru'), ROW('KA'))",
                4);

        List<MaterializedRow> files = computeActual("SELECT file_path, record_count FROM \"" + tableName + "$files\"").getMaterializedRows();
        List<MaterializedRow> initialPartitionedFiles = files.stream()
                .filter(file -> !((String) file.getField(0)).contains("district.name="))
                .collect(toImmutableList());

        List<MaterializedRow> laterPartitionedFiles = files.stream()
                .filter(file -> ((String) file.getField(0)).contains("district.name="))
                .collect(toImmutableList());

        assertThat(initialPartitionedFiles).hasSize(2);
        assertThat(initialPartitionedFiles.stream().mapToLong(row -> (long) row.getField(1)).sum()).isEqualTo(4L);

        assertThat(laterPartitionedFiles).hasSize(3);
        assertThat(laterPartitionedFiles.stream().mapToLong(row -> (long) row.getField(1)).sum()).isEqualTo(4L);

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testRemoveNestedPartitioning()
    {
        String tableName = "test_remove_nested_partition_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " (id INT, district ROW(name VARCHAR), state ROW(name VARCHAR)) WITH (partitioning = ARRAY['\"state.name\"'])");
        assertUpdate(
                "INSERT INTO " + tableName + " VALUES " +
                        "(1, ROW('Patna'), ROW('BH')), " +
                        "(2, ROW('Gaya'), ROW('BH')), " +
                        "(3, ROW('Bengaluru'), ROW('KA')), " +
                        "(4, ROW('Mengaluru'), ROW('KA'))",
                4);

        assertUpdate("ALTER TABLE " + tableName + " SET PROPERTIES partitioning = ARRAY[]");

        assertUpdate(
                "INSERT INTO " + tableName + " VALUES " +
                        "(1, ROW('Patna'), ROW('BH')), " +
                        "(2, ROW('Gaya'), ROW('BH')), " +
                        "(3, ROW('Bengaluru'), ROW('KA')), " +
                        "(4, ROW('Mengaluru'), ROW('KA'))",
                4);

        List<MaterializedRow> files = computeActual("SELECT file_path, record_count FROM \"" + tableName + "$files\"").getMaterializedRows();
        List<MaterializedRow> unpartitionedFiles = files.stream()
                .filter(file -> !((String) file.getField(0)).contains("state.name="))
                .collect(toImmutableList());

        List<MaterializedRow> partitionedFiles = files.stream()
                .filter(file -> ((String) file.getField(0)).contains("state.name="))
                .collect(toImmutableList());

        assertThat(partitionedFiles).hasSize(2);
        assertThat(partitionedFiles.stream().mapToLong(row -> (long) row.getField(1)).sum()).isEqualTo(4L);

        assertThat(unpartitionedFiles).hasSize(1);
        assertThat((long) unpartitionedFiles.get(0).getField(1)).isEqualTo(4);

        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testNestedFieldChangePartitionTransform()
    {
        String tableName = "test_nested_field_change_partition_transform_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " (grandparent ROW(parent ROW(ts TIMESTAMP(6), a INT), b INT), c INT) " +
                "WITH (partitioning = ARRAY['year(\"grandparent.parent.ts\")'])");
        assertUpdate(
                "INSERT INTO " + tableName + " VALUES " +
                        "(ROW(ROW(TIMESTAMP '2021-01-01 01:01:01.111111', 1), 1), 1), " +
                        "(ROW(ROW(TIMESTAMP '2022-02-02 02:02:02.222222', 2), 2), 2), " +
                        "(ROW(ROW(TIMESTAMP '2023-03-03 03:03:03.333333', 3), 3), 3)",
                3);
        assertUpdate("ALTER TABLE " + tableName + " SET PROPERTIES partitioning = ARRAY['month(\"grandparent.parent.ts\")']");
        assertUpdate(
                "INSERT INTO " + tableName + " VALUES " +
                        "(ROW(ROW(TIMESTAMP '2024-04-04 04:04:04.444444', 4), 4), 4), " +
                        "(ROW(ROW(TIMESTAMP '2025-05-05 05:05:05.555555', 5), 5), 5)",
                2);

        assertThat((String) computeActual("SHOW CREATE TABLE " + tableName).getOnlyValue()).contains("partitioning = ARRAY['month(\"grandparent.parent.ts\")']");

        List<MaterializedRow> files = computeActual("SELECT file_path, record_count FROM \"" + tableName + "$files\"").getMaterializedRows();
        List<MaterializedRow> yearPartitionedFiles = files.stream()
                .filter(file -> {
                    String filePath = ((String) file.getField(0));
                    return filePath.contains("grandparent.parent.ts_year=") && !filePath.contains("grandparent.parent.ts_month=");
                })
                .collect(toImmutableList());

        List<MaterializedRow> monthPartitionedFiles = files.stream()
                .filter(file -> {
                    String filePath = ((String) file.getField(0));
                    return !filePath.contains("grandparent.parent.ts_year=") && filePath.contains("grandparent.parent.ts_month=");
                })
                .collect(toImmutableList());

        assertThat(yearPartitionedFiles).hasSize(3);
        assertThat(monthPartitionedFiles).hasSize(2);
        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testReAddPartitionFieldInV1Table()
    {
        String tableName = "test_readd_partition_field_v1_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " WITH (format_version = 1, partitioning = ARRAY['x']) AS SELECT 1 x, 10 y", 1);
        assertUpdate("ALTER TABLE " + tableName + " SET PROPERTIES partitioning = ARRAY[]");
        assertUpdate("ALTER TABLE " + tableName + " SET PROPERTIES partitioning = ARRAY['x']");
        assertUpdate("INSERT INTO " + tableName + " VALUES (3, 30)", 1);

        // In v1 the removed field keeps its id, so the original x and the re-added x both appear; the earlier one is suffixed with its field id
        assertQuery("SELECT partition.x_1000, partition.x FROM \"" + tableName + "$partitions\"", "VALUES (1, NULL), (NULL, 3)");
        assertUpdate("DROP TABLE " + tableName);
    }

    @Test
    public void testReAddPartitionFieldInV2Table()
    {
        String tableName = "test_readd_partition_field_v2_" + randomNameSuffix();
        try {
            assertUpdate("CREATE TABLE " + tableName + " WITH (format_version = 2, partitioning = ARRAY['x']) AS SELECT 1 x, 10 y", 1);
            assertUpdate("ALTER TABLE " + tableName + " SET PROPERTIES partitioning = ARRAY[]");
            assertUpdate("INSERT INTO " + tableName + " VALUES (2, 20)", 1);
            assertUpdate("ALTER TABLE " + tableName + " SET PROPERTIES partitioning = ARRAY['x']");
            assertUpdate("INSERT INTO " + tableName + " VALUES (3, 30)", 1);

            assertQuery("SELECT * FROM " + tableName, "VALUES (1, 10), (2, 20), (3, 30)");
            assertQuery("SELECT partition.x, record_count FROM \"" + tableName + "$partitions\"", "VALUES (1, 1), (NULL, 1), (3, 1)");
        }
        finally {
            assertUpdate("DROP TABLE IF EXISTS " + tableName);
        }
    }
}
