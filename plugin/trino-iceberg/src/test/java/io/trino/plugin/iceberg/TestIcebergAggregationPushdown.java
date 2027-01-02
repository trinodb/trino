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

import com.google.common.collect.ImmutableMap;
import io.trino.Session;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystemFactory;
import io.trino.metadata.QualifiedObjectName;
import io.trino.metastore.HiveMetastore;
import io.trino.plugin.hive.TestingHivePlugin;
import io.trino.spi.security.ViewExpression;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.query.QueryAssertions.QueryAssert;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.QueryRunner;
import io.trino.testing.QueryRunner.MaterializedResultWithPlan;
import io.trino.testing.sql.TestTable;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.Schema;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.parquet.Parquet;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static io.airlift.json.JsonCodec.jsonCodec;
import static io.trino.plugin.iceberg.IcebergMetadataAggregation.MAX_GROUPS;
import static io.trino.plugin.iceberg.IcebergMetadataAggregation.MAX_RESULT_CHARACTERS;
import static io.trino.plugin.iceberg.IcebergQueryRunner.ICEBERG_CATALOG;
import static io.trino.plugin.iceberg.IcebergTestUtils.getFileSystemFactory;
import static io.trino.plugin.iceberg.IcebergTestUtils.getHiveMetastore;
import static io.trino.plugin.iceberg.util.EqualityDeleteUtils.writeEqualityDeleteForTable;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static org.assertj.core.api.Assertions.assertThat;

public class TestIcebergAggregationPushdown
        extends AbstractTestQueryFramework
{
    private HiveMetastore metastore;
    private TrinoFileSystemFactory fileSystemFactory;

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        QueryRunner queryRunner = IcebergQueryRunner.builder()
                .addIcebergProperty("iceberg.add-files-procedure.enabled", "true")
                .build();
        metastore = getHiveMetastore(queryRunner);
        fileSystemFactory = getFileSystemFactory(queryRunner);

        // Hive writes Parquet files without field ids, in the file system root of the Iceberg catalog, for add_files
        queryRunner.installPlugin(new TestingHivePlugin(queryRunner.getCoordinator().getBaseDataDir().resolve("iceberg_data")));
        queryRunner.createCatalog("hive", "hive", Map.of("hive.security", "allow-all"));
        queryRunner.execute("CREATE SCHEMA hive.tpch");
        return queryRunner;
    }

    @Test
    public void testGlobalAggregation()
    {
        try (TestTable table = newTrinoTable(
                "test_global_aggregation_",
                "(b boolean, i integer, l bigint, d date, t time(6), ts timestamp(6), tstz timestamp(6) with time zone, " +
                        "short_decimal decimal(10, 2), long_decimal decimal(30, 5), all_null bigint, s varchar, u uuid, r real, f double)")) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES " +
                    "(true, 5, 50, DATE '2024-03-01', TIME '10:00:00.123456', TIMESTAMP '2024-03-01 10:00:00.123456', TIMESTAMP '2024-03-01 10:00:00.123456 UTC', " +
                    "12.34, 123456789012345678901.12345, NULL, 'xyz', UUID '12151fd2-7586-11e9-8f9e-2a86e4085a59', 1.5, 2.5), " +
                    "(NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)", 2);
            assertUpdate("INSERT INTO " + table.getName() + " VALUES " +
                    "(false, -7, -70, DATE '1969-12-31', TIME '00:00:00.000001', TIMESTAMP '1969-12-31 23:59:59.999999', TIMESTAMP '2024-03-01 09:00:00.000001 +05:00', " +
                    "-0.01, -0.00001, NULL, 'abc', UUID '00000000-0000-0000-0000-000000000000', -1.5, -2.5)", 1);

            assertThat(query("SELECT count(*), count(i), count(all_null), count(s), count(u), count(f) FROM " + table.getName()))
                    .isFullyPushedDown();
            assertThat(query("SELECT " +
                    "min(b), max(b), min(i), max(i), min(l), max(l), min(d), max(d), min(t), max(t), min(ts), max(ts), min(tstz), max(tstz), " +
                    "min(short_decimal), max(short_decimal), min(long_decimal), max(long_decimal), min(all_null), max(all_null), min(DISTINCT i) " +
                    "FROM " + table.getName()))
                    .isFullyPushedDown();
            assertThat(computeScalar("EXPLAIN SELECT count(*), min(i) FROM " + table.getName()).toString())
                    .contains("metadata aggregation [count(*), min(i)]");

            // String bounds may be truncated
            assertNotPushedDown("SELECT min(s) FROM " + table.getName());
            assertNotPushedDown("SELECT max(u) FROM " + table.getName());
            // Trino's Parquet writer does not record NaN counts
            assertNotPushedDown("SELECT min(r), max(f) FROM " + table.getName());
            assertNotPushedDown("SELECT count(DISTINCT i) FROM " + table.getName());
            assertNotPushedDown("SELECT count(*), sum(i) FROM " + table.getName());
            assertNotPushedDown("SELECT count(i) FILTER (WHERE l > 0) FROM " + table.getName());

            Session pushdownDisabled = Session.builder(getSession())
                    .setCatalogSessionProperty(ICEBERG_CATALOG, "aggregation_pushdown_enabled", "false")
                    .build();
            assertThat(computeScalar(pushdownDisabled, "EXPLAIN SELECT count(*) FROM " + table.getName()).toString())
                    .doesNotContain("metadata aggregation");
        }

        try (TestTable table = newTrinoTable("test_global_aggregation_nanos_", "(ts timestamp(9), tstz timestamp(9) with time zone) WITH (format_version = 3)")) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES " +
                    "(TIMESTAMP '2024-03-01 10:00:00.123456789', TIMESTAMP '2024-03-01 10:00:00.123456789 UTC'), " +
                    "(TIMESTAMP '1969-12-31 23:59:59.999999999', TIMESTAMP '1969-12-31 23:59:59.999999999 UTC')", 2);
            assertThat(query("SELECT min(ts), max(ts), min(tstz), max(tstz) FROM " + table.getName()))
                    .isFullyPushedDown();
        }
    }

    @Test
    public void testEmptyTable()
    {
        try (TestTable table = newTrinoTable("test_empty_table_", "(x bigint, part bigint) WITH (partitioning = ARRAY['part'])")) {
            assertThat(query("SELECT count(*), count(x), min(x), max(x) FROM " + table.getName()))
                    .isFullyPushedDown()
                    .matches("VALUES (BIGINT '0', BIGINT '0', CAST(NULL AS bigint), CAST(NULL AS bigint))");
            assertThat(query("SELECT part, count(*) FROM " + table.getName() + " GROUP BY part"))
                    .isFullyPushedDown()
                    .returnsEmptyResult();

            assertUpdate("INSERT INTO " + table.getName() + " VALUES (1, 1), (2, 2)", 2);
            assertThat(query("SELECT count(*), max(x) FROM " + table.getName() + " WHERE part = 3"))
                    .isFullyPushedDown()
                    .matches("VALUES (BIGINT '0', CAST(NULL AS bigint))");

            // Deleting every row removes the data files instead of writing delete files
            assertUpdate("DELETE FROM " + table.getName(), 2);
            assertThat(query("SELECT count(*), min(x) FROM " + table.getName()))
                    .isFullyPushedDown()
                    .matches("VALUES (BIGINT '0', CAST(NULL AS bigint))");
            assertThat(query("SELECT part, count(*) FROM " + table.getName() + " GROUP BY part"))
                    .isFullyPushedDown()
                    .returnsEmptyResult();
        }
    }

    @Test
    public void testGroupByPartitionColumns()
    {
        try (TestTable table = newTrinoTable("test_group_by_partition_", "(x bigint, part bigint, other bigint) WITH (partitioning = ARRAY['part'])")) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (1, 1, 10), (NULL, 1, 10), (5, 2, 20), (NULL, 3, 30), (7, NULL, 40)", 5);
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (-1, 1, 10), (9, NULL, 50)", 2);

            assertThat(query("SELECT part, count(*), count(x), min(x), max(x) FROM " + table.getName() + " GROUP BY part"))
                    .isFullyPushedDown()
                    .matches("VALUES " +
                            "(BIGINT '1', BIGINT '3', BIGINT '2', BIGINT '-1', BIGINT '1'), " +
                            "(2, 1, 1, 5, 5), " +
                            "(3, 1, 0, NULL, NULL), " +
                            "(NULL, 2, 2, 7, 9)");
            assertThat(query("SELECT count(*), max(x) FROM " + table.getName() + " WHERE part = 1"))
                    .isFullyPushedDown();
            assertThat(query("SELECT part, min(x) FROM " + table.getName() + " WHERE part IS NULL OR part > 1 GROUP BY part"))
                    .isFullyPushedDown();

            assertNotPushedDown("SELECT other, count(*) FROM " + table.getName() + " GROUP BY other");
            assertNotPushedDown("SELECT count(*) FROM " + table.getName() + " WHERE other = 10");
            assertNotPushedDown("SELECT count(*) FROM " + table.getName() + " WHERE \"$path\" <> ''");

            // The partition filter is still the constraint of the table input
            assertThat((String) computeScalar("EXPLAIN (TYPE IO, FORMAT JSON) SELECT count(*) FROM " + table.getName() + " WHERE part = 1"))
                    .containsPattern("\"columnName\"\\s*:\\s*\"part\"");
        }

        try (TestTable table = newTrinoTable("test_group_by_evolved_partition_", "(x bigint, part bigint, other bigint) WITH (partitioning = ARRAY['part'])")) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (1, 1, 10), (2, 2, 20)", 2);
            assertUpdate("ALTER TABLE " + table.getName() + " SET PROPERTIES partitioning = ARRAY['part', 'other']");
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (3, 1, 30), (4, 3, 30)", 2);

            // Both partition specs hold part as an identity partition
            assertThat(query("SELECT part, count(*), max(x) FROM " + table.getName() + " GROUP BY part"))
                    .isFullyPushedDown()
                    .matches("VALUES (BIGINT '1', BIGINT '2', BIGINT '3'), (2, 1, 2), (3, 1, 4)");
            // The files written before other was a partition column do not hold its value
            assertNotPushedDown("SELECT other, count(*) FROM " + table.getName() + " GROUP BY other");
        }

        try (TestTable table = newTrinoTable("test_group_by_double_partition_", "(x bigint, part double) WITH (partitioning = ARRAY['part'])")) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (1, 0e0), (2, -0e0), (3, 1.5e0)", 3);
            // Identity partitions keep 0.0 and -0.0 apart, but GROUP BY does not
            assertNotPushedDown("SELECT part, count(*) FROM " + table.getName() + " GROUP BY part");
        }

        try (TestTable table = newTrinoTable("test_group_by_compound_partition_", "(x bigint, s varchar, ts timestamp(6)) WITH (partitioning = ARRAY['s', 'ts'])")) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES " +
                    "(1, 'a', TIMESTAMP '2024-01-01 00:00:00.000001'), (2, 'a', TIMESTAMP '2024-01-02 00:00:00'), (3, 'b', TIMESTAMP '2024-01-01 00:00:00.000001'), " +
                    "(4, NULL, NULL), (5, 'a', TIMESTAMP '2024-01-01 00:00:00.000001')", 5);
            assertThat(query("SELECT s, ts, count(*), max(x) FROM " + table.getName() + " GROUP BY s, ts"))
                    .isFullyPushedDown();
        }
    }

    @Test
    public void testTooManyGroups()
            throws IOException
    {
        try (TestTable table = newTrinoTable("test_too_many_groups_", "(x bigint, part bigint) WITH (partitioning = ARRAY['part'])")) {
            // The default writer limit is 100 partitions
            for (int first = 1; first <= MAX_GROUPS; first += 100) {
                assertUpdate("INSERT INTO %s SELECT x, x FROM UNNEST(sequence(%s, %s)) t(x)".formatted(table.getName(), first, first + 99), 100);
            }
            assertThat(query("SELECT part, count(*) FROM " + table.getName() + " GROUP BY part"))
                    .isFullyPushedDown();

            assertUpdate("INSERT INTO " + table.getName() + " VALUES (0, 0)", 1);
            assertNotPushedDown("SELECT part, count(*) FROM " + table.getName() + " GROUP BY part");
            assertThat(query("SELECT count(*) FROM " + table.getName()))
                    .isFullyPushedDown();
        }

        try (TestTable table = newTrinoTable("test_too_large_result_", "(x bigint, part varchar) WITH (partitioning = ARRAY['part'])")) {
            // Partition values this long do not fit in a file path, so the files are written with the Iceberg API
            BaseTable icebergTable = loadTable(table.getName());
            appendIcebergWrittenFile(icebergTable, List.of(Map.of("x", 1L, "part", "a".repeat(MAX_RESULT_CHARACTERS / 2))));
            assertThat(query("SELECT part, count(*) FROM " + table.getName() + " GROUP BY part"))
                    .isFullyPushedDown();

            appendIcebergWrittenFile(icebergTable, List.of(Map.of("x", 2L, "part", "b".repeat(MAX_RESULT_CHARACTERS / 2))));
            assertNotPushedDown("SELECT part, count(*) FROM " + table.getName() + " GROUP BY part");
        }
    }

    @Test
    public void testPartitionTransforms()
    {
        try (TestTable table = newTrinoTable("test_partition_transforms_", "(x bigint, ts timestamp(6)) WITH (partitioning = ARRAY['day(ts)', 'bucket(x, 4)'])")) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES " +
                    "(1, TIMESTAMP '2024-01-01 06:00:00'), (2, TIMESTAMP '2024-01-02 06:00:00'), (3, TIMESTAMP '2024-01-02 18:00:00'), (4, TIMESTAMP '2024-01-03 00:00:00')", 4);

            // Whole days select whole partitions
            assertThat(query("SELECT count(*), min(x), max(ts) FROM " + table.getName() + " WHERE ts >= TIMESTAMP '2024-01-02 00:00:00'"))
                    .isFullyPushedDown()
                    .matches("VALUES (BIGINT '3', BIGINT '2', TIMESTAMP '2024-01-03 00:00:00.000000')");
            assertNotPushedDown("SELECT count(*) FROM " + table.getName() + " WHERE ts >= TIMESTAMP '2024-01-02 12:00:00'");
            // A bucket does not decide the value of a row
            assertNotPushedDown("SELECT count(*) FROM " + table.getName() + " WHERE x = 2");
            // Only identity partitions give the value of every row
            assertNotPushedDown("SELECT ts, count(*) FROM " + table.getName() + " GROUP BY ts");
        }
    }

    @Test
    public void testDeleteFiles()
            throws IOException
    {
        try (TestTable table = newTrinoTable("test_delete_files_", "(x bigint, part bigint) WITH (partitioning = ARRAY['part'])")) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (1, 1), (2, 1), (3, 2), (4, 2)", 4);
            assertUpdate("DELETE FROM " + table.getName() + " WHERE x = 2", 1);

            assertNotPushedDown("SELECT count(*), max(x) FROM " + table.getName());
            assertNotPushedDown("SELECT count(*), max(x) FROM " + table.getName() + " WHERE part = 1");
            // The delete file applies only to the files of the other partition
            assertThat(query("SELECT count(*), max(x) FROM " + table.getName() + " WHERE part = 2"))
                    .isFullyPushedDown();
        }

        try (TestTable table = newTrinoTable("test_deletion_vectors_", "(x bigint) WITH (format_version = 3)")) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES 1, 2, 3", 3);
            assertUpdate("DELETE FROM " + table.getName() + " WHERE x = 3", 1);
            assertNotPushedDown("SELECT count(*), max(x) FROM " + table.getName());
        }

        try (TestTable table = newTrinoTable("test_equality_deletes_", "(x bigint, y bigint)")) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (1, 10), (2, 20), (3, 30)", 3);
            writeEqualityDeleteForTable(loadTable(table.getName()), fileSystemFactory, Optional.empty(), Optional.empty(), ImmutableMap.of("x", 3L), Optional.empty());
            assertNotPushedDown("SELECT count(*), max(x), max(y) FROM " + table.getName())
                    .matches("VALUES (BIGINT '2', BIGINT '2', BIGINT '20')");
        }
    }

    @Test
    public void testFloatingPointBounds()
            throws IOException
    {
        try (TestTable table = newTrinoTable("test_floating_point_bounds_", "(r real, d double)")) {
            BaseTable icebergTable = loadTable(table.getName());
            appendIcebergWrittenFile(icebergTable, List.of(Map.of("r", 1.5f, "d", -2.5), Map.of("r", -3.5f, "d", 4.5)));
            assertThat(query("SELECT min(r), max(r), min(d), max(d) FROM " + table.getName()))
                    .isFullyPushedDown()
                    .matches("VALUES (REAL '-3.5', REAL '1.5', DOUBLE '-2.5', DOUBLE '4.5')");

            // Bounds leave out NaN
            appendIcebergWrittenFile(icebergTable, List.of(Map.of("r", Float.NaN, "d", Double.NaN), Map.of("r", 0.5f, "d", 0.5)));
            assertNotPushedDown("SELECT min(r), max(r), min(d), max(d) FROM " + table.getName());
            assertThat(query("SELECT count(r), count(d) FROM " + table.getName()))
                    .isFullyPushedDown();
        }

        try (TestTable table = newTrinoTable("test_zero_bounds_", "(d double)")) {
            // Parquet writes a zero bound as -0.0 or 0.0 regardless of which zero the file holds
            appendIcebergWrittenFile(loadTable(table.getName()), List.of(Map.of("d", 0.0), Map.of("d", 1.0)));
            assertNotPushedDown("SELECT min(d) FROM " + table.getName());
        }
    }

    @Test
    public void testFileFormats()
    {
        for (String format : List.of("ORC", "AVRO")) {
            try (TestTable table = newTrinoTable("test_file_format_", "(x bigint) WITH (format = '" + format + "')")) {
                assertUpdate("INSERT INTO " + table.getName() + " VALUES 1, 2, NULL", 3);
                assertThat(query("SELECT count(*) FROM " + table.getName()))
                        .isFullyPushedDown();
                // Only Parquet bounds are used: ORC timestamp bounds have millisecond precision, and Avro files carry no column bounds
                assertNotPushedDown("SELECT min(x) FROM " + table.getName());
            }
        }
    }

    @Test
    public void testSchemaEvolution()
    {
        try (TestTable table = newTrinoTable("test_schema_evolution_", "(x integer)")) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES 1, 2", 2);

            // Files written before the column was added hold no statistics for it
            assertUpdate("ALTER TABLE " + table.getName() + " ADD COLUMN y bigint");
            assertNotPushedDown("SELECT count(y), max(y) FROM " + table.getName());
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (3, 30)", 1);
            assertNotPushedDown("SELECT count(y) FROM " + table.getName());
            assertNotPushedDown("SELECT max(y) FROM " + table.getName());

            assertUpdate("ALTER TABLE " + table.getName() + " RENAME COLUMN x TO z");
            assertThat(query("SELECT count(z), min(z), max(z) FROM " + table.getName()))
                    .isFullyPushedDown()
                    .matches("VALUES (BIGINT '3', 1, 3)");

            // The bounds of files written before the promotion are integers
            assertUpdate("ALTER TABLE " + table.getName() + " ALTER COLUMN z SET DATA TYPE bigint");
            assertNotPushedDown("SELECT max(z) FROM " + table.getName());
            assertThat(query("SELECT count(z) FROM " + table.getName()))
                    .isFullyPushedDown();
        }

        try (TestTable table = newTrinoTable("test_initial_default_", "(x integer) WITH (format_version = 3)")) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES 1, 2", 2);
            assertUpdate("ALTER TABLE " + table.getName() + " ADD COLUMN y integer DEFAULT 7");
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (3, 30)", 1);
            assertNotPushedDown("SELECT count(y), min(y), max(y) FROM " + table.getName())
                    .matches("VALUES (BIGINT '3', 7, 30)");
        }
    }

    @Test
    public void testNameMapping()
    {
        try (TestTable table = newTrinoTable("test_name_mapping_", "(x bigint, y bigint)")) {
            addHiveWrittenFiles(table.getName(), "SELECT * FROM (VALUES (BIGINT '1', BIGINT '10'), (3, NULL)) t(x, y)");
            assertUpdate("ALTER TABLE " + table.getName() + " RENAME COLUMN y TO z");
            assertUpdate("ALTER TABLE " + table.getName() + " ADD COLUMN y bigint");
            assertThat(query("SELECT count(*) FROM " + table.getName()))
                    .isFullyPushedDown()
                    .matches("VALUES BIGINT '2'");
            // The reader gives the values of the file to the new column, while the file metrics still describe the renamed column
            assertNotPushedDown("SELECT count(*), count(z) FROM " + table.getName())
                    .matches("VALUES (BIGINT '2', BIGINT '0')");
            assertNotPushedDown("SELECT min(z) FROM " + table.getName())
                    .matches("VALUES CAST(NULL AS bigint)");
            assertNotPushedDown("SELECT max(z) FROM " + table.getName())
                    .matches("VALUES CAST(NULL AS bigint)");
        }
    }

    @Test
    public void testTimeTravel()
    {
        try (TestTable table = newTrinoTable("test_time_travel_", "(x bigint)")) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES 1, 2", 2);
            long snapshotId = loadTable(table.getName()).currentSnapshot().snapshotId();
            assertUpdate("INSERT INTO " + table.getName() + " VALUES 10", 1);
            assertUpdate("DELETE FROM " + table.getName() + " WHERE x = 1", 1);

            assertThat(query("SELECT count(*), max(x) FROM " + table.getName() + " FOR VERSION AS OF " + snapshotId))
                    .isFullyPushedDown()
                    .matches("VALUES (BIGINT '2', BIGINT '2')");
            assertNotPushedDown("SELECT count(*), max(x) FROM " + table.getName());
        }

        try (TestTable table = newTrinoTable("test_time_travel_promoted_partition_", "(x integer, part integer) WITH (partitioning = ARRAY['part'])")) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (1, 1)", 1);
            long snapshotId = loadTable(table.getName()).currentSnapshot().snapshotId();
            assertUpdate("ALTER TABLE " + table.getName() + " ALTER COLUMN part SET DATA TYPE bigint");
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (2, 2)", 1);

            // Reading the files of the old snapshot fails on the partition values written before the promotion
            assertThat(query("SELECT part, count(*) FROM " + table.getName() + " FOR VERSION AS OF " + snapshotId + " GROUP BY part"))
                    .skipResultsCorrectnessCheckForPushdown()
                    .isFullyPushedDown()
                    .matches("VALUES (1, BIGINT '1')");
        }
    }

    @Test
    public void testRowFilter()
    {
        try (TestTable table = newTrinoTable("test_row_filter_", "(x bigint, part bigint) WITH (partitioning = ARRAY['part'])")) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (1, 1), (2, 1), (3, 2)", 3);
            QualifiedObjectName tableName = new QualifiedObjectName(ICEBERG_CATALOG, getSession().getSchema().orElseThrow(), table.getName());
            // The access control is shared with the tests running concurrently
            executeExclusively(() -> {
                try {
                    getQueryRunner().getAccessControl().rowFilter(tableName, getSession().getUser(), ViewExpression.builder().expression("x > 1").build());
                    assertNotPushedDown("SELECT count(*), min(x) FROM " + table.getName())
                            .matches("VALUES (BIGINT '2', BIGINT '2')");

                    getQueryRunner().getAccessControl().reset();
                    getQueryRunner().getAccessControl().rowFilter(tableName, getSession().getUser(), ViewExpression.builder().expression("part = 1").build());
                    assertThat(query("SELECT count(*), max(x) FROM " + table.getName()))
                            .isFullyPushedDown()
                            .matches("VALUES (BIGINT '2', BIGINT '2')");
                }
                finally {
                    getQueryRunner().getAccessControl().reset();
                }
            });
        }
    }

    @Test
    public void testPartitionFilterRequired()
    {
        Session session = Session.builder(getSession())
                .setCatalogSessionProperty(ICEBERG_CATALOG, "query_partition_filter_required", "true")
                .build();
        try (TestTable table = newTrinoTable("test_partition_filter_required_", "(x bigint, part bigint) WITH (partitioning = ARRAY['part'])")) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES (1, 1), (2, 2)", 2);
            assertQueryFails(session, "SELECT count(*) FROM " + table.getName(), "Filter required for .*" + table.getName() + " on at least one of the partition columns: part");
            // With connector pushdown disabled, Iceberg cannot see the required partition filter
            assertThat(query(session, "SELECT count(*) FROM " + table.getName() + " WHERE part = 1"))
                    .skipResultsCorrectnessCheckForPushdown()
                    .isFullyPushedDown()
                    .matches("VALUES BIGINT '1'");
        }
    }

    @Test
    public void testResultNotInQueryPlan()
    {
        try (TestTable table = newTrinoTable("test_result_not_in_query_plan_", "(x bigint)")) {
            assertUpdate("INSERT INTO " + table.getName() + " VALUES 987654321", 1);
            MaterializedResultWithPlan result = getDistributedQueryRunner().executeWithPlan(getSession(), "SELECT max(x) FROM " + table.getName());
            assertThat(result.result().getOnlyValue()).isEqualTo(987654321L);

            // The table handle is serialized into the query plan, which users who may not see the aggregate can read, for example behind a view
            TableScanNode tableScan = (TableScanNode) searchFrom(getDistributedQueryRunner().getQueryPlan(result.queryId()).getRoot())
                    .whereIsInstanceOfAny(TableScanNode.class)
                    .findOnlyElement();
            IcebergMetadataAggregationTableHandle handle = (IcebergMetadataAggregationTableHandle) tableScan.getTable().connectorHandle();
            assertThat(handle.rows()).containsExactly(List.of(Optional.of("987654321")));
            assertThat(jsonCodec(IcebergMetadataAggregationTableHandle.class).toJson(handle))
                    .contains("max(x)")
                    .doesNotContain("987654321");
        }
    }

    private QueryAssert assertNotPushedDown(@Language("SQL") String sql)
    {
        assertThat(computeScalar("EXPLAIN " + sql).toString()).doesNotContain("metadata aggregation");
        return assertThat(query(sql)).hasCorrectResultsRegardlessOfPushdown();
    }

    /**
     * Adds the Parquet files of a new Hive table, which have no field ids, so the reader matches their columns through the
     * name mapping. The Hive table is kept, since dropping it deletes the files.
     */
    private void addHiveWrittenFiles(String tableName, @Language("SQL") String query)
    {
        String hiveTableName = "hive.tpch.test_hive_written_" + randomNameSuffix();
        getQueryRunner().execute("CREATE TABLE " + hiveTableName + " WITH (format = 'PARQUET') AS " + query);
        String path = (String) computeScalar("SELECT \"$path\" FROM " + hiveTableName + " LIMIT 1");
        assertUpdate("ALTER TABLE " + tableName + " EXECUTE add_files('" + Location.of(path).parentDirectory() + "', 'PARQUET')");
    }

    private BaseTable loadTable(String tableName)
    {
        return IcebergTestUtils.loadTable(tableName, metastore, fileSystemFactory, ICEBERG_CATALOG, getSession().getSchema().orElseThrow());
    }

    /**
     * Appends a data file written by the Iceberg Parquet writer, which records NaN counts unlike the Trino writer, in the
     * partition of the first row.
     */
    private static void appendIcebergWrittenFile(BaseTable icebergTable, List<Map<String, Object>> rows)
            throws IOException
    {
        Schema schema = icebergTable.schema();
        List<Record> records = rows.stream()
                .map(row -> {
                    Record record = GenericRecord.create(schema);
                    row.forEach(record::setField);
                    return record;
                })
                .toList();
        // Every row of the file is in the partition of the first row
        PartitionKey partition = new PartitionKey(icebergTable.spec(), schema);
        partition.partition(records.getFirst());
        DataWriter<Record> writer = Parquet.writeData(icebergTable.io().newOutputFile(icebergTable.location() + "/data/" + randomNameSuffix() + ".parquet"))
                .schema(schema)
                .createWriterFunc(GenericParquetWriter::create)
                .withSpec(icebergTable.spec())
                .withPartition(partition)
                .build();
        try (writer) {
            for (Record record : records) {
                writer.write(record);
            }
        }
        icebergTable.newAppend().appendFile(writer.toDataFile()).commit();
    }
}
