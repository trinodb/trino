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
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.QueryRunner;
import io.trino.testing.sql.TestTable;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.BlobMetadata;
import org.junit.jupiter.api.Test;

import static com.google.common.collect.MoreCollectors.onlyElement;
import static io.trino.plugin.iceberg.IcebergQueryRunner.ICEBERG_CATALOG;
import static io.trino.plugin.iceberg.IcebergSessionProperties.COLLECT_EXTENDED_STATISTICS_ON_WRITE;
import static io.trino.plugin.iceberg.IcebergTestUtils.getFileSystemFactory;
import static io.trino.plugin.iceberg.IcebergTestUtils.getHiveMetastore;
import static io.trino.plugin.iceberg.IcebergTestUtils.loadTable;
import static io.trino.plugin.iceberg.NdvSketchAlgorithm.HLL;
import static org.assertj.core.api.Assertions.assertThat;

final class TestIcebergHllStatistics
        extends AbstractTestQueryFramework
{
    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        return IcebergQueryRunner.builder()
                .addIcebergProperty("iceberg.extended-statistics.ndv-sketch-algorithm", "HLL")
                .build();
    }

    @Test
    void testAnalyze()
    {
        try (TestTable table = new TestTable(sql -> getQueryRunner().execute(noStatsOnWrite(), sql), "test_hll_analyze", "AS SELECT * FROM tpch.sf1.nation")) {
            assertQuery(
                    "SHOW STATS FOR " + table.getName(),
                    """
                    VALUES
                      ('nationkey', null, null, 0, null, '0', '24'),
                      ('regionkey', null, null, 0, null, '0', '4'),
                      ('comment', 2087.0, null, 0, null, null, null),
                      ('name', 513.0, null, 0, null, null, null),
                      (null, null, null, null, 25, null, null)
                    """);

            assertUpdate("ANALYZE " + table.getName());
            assertHllBlobs(table.getName());
            assertQuery(
                    "SHOW STATS FOR " + table.getName(),
                    """
                    VALUES
                      ('nationkey', null, 25, 0, null, '0', '24'),
                      ('regionkey', null, 5, 0, null, '0', '4'),
                      ('comment', 2087.0, 25, 0, null, null, null),
                      ('name', 513.0, 25, 0, null, null, null),
                      (null, null, null, null, 25, null, null)
                    """);
        }
    }

    @Test
    void testAnalyzeSomeColumns()
    {
        try (TestTable table = newTrinoTable("test_hll_analyze_some_columns", "AS SELECT * FROM tpch.sf1.nation")) {
            assertUpdate(noStatsOnWrite(), "INSERT INTO " + table.getName() + " SELECT nationkey + 25, concat(name, '1'), regionkey + 5, concat(comment, '21') FROM tpch.sf1.nation", 25);

            // the other columns keep their NDV
            assertUpdate("ANALYZE " + table.getName() + " WITH (columns = ARRAY['nationkey', 'regionkey'])");
            assertHllBlobs(table.getName());
            assertQuery(
                    "SHOW STATS FOR " + table.getName(),
                    """
                    VALUES
                      ('nationkey', null, 50, 0, null, '0', '49'),
                      ('regionkey', null, 10, 0, null, '0', '9'),
                      ('comment', 4293.0, 25, 0, null, null, null),
                      ('name', 1069.0, 25, 0, null, null, null),
                      (null, null, null, null, 50, null, null)
                    """);
        }
    }

    @Test
    void testInsert()
    {
        // Values are multiplied, so that SHOW STATS capping NDV at the value range does not hide an overcount
        try (TestTable table = newTrinoTable("test_hll_insert", "AS SELECT nationkey * 3 AS nationkey, name, regionkey * 3 AS regionkey, comment FROM tpch.sf1.nation")) {
            // nationkey and regionkey get some existing and some new values
            assertUpdate("INSERT INTO " + table.getName() + " SELECT (nationkey + 10) * 3, name, (regionkey + 2) * 3, comment FROM tpch.sf1.nation", 25);
            assertQuery(
                    "SHOW STATS FOR " + table.getName(),
                    """
                    VALUES
                      ('nationkey', null, 35, 0, null, '0', '102'),
                      ('regionkey', null, 7, 0, null, '0', '18'),
                      ('comment', 4174.0, 25, 0, null, null, null),
                      ('name', 1026.0, 25, 0, null, null, null),
                      (null, null, null, null, 50, null, null)
                    """);
        }
    }

    @Test
    void testAllNullColumn()
    {
        try (TestTable table = newTrinoTable("test_hll_all_null", "AS SELECT nationkey, CAST(NULL AS bigint) AS x FROM tpch.sf1.nation")) {
            assertQuery(
                    "SHOW STATS FOR " + table.getName(),
                    """
                    VALUES
                      ('nationkey', null, 25, 0, null, '0', '24'),
                      ('x', 0.0, 0, 1, null, null, null),
                      (null, null, null, null, 25, null, null)
                    """);

            // NDV keeps being collected after non-null values arrive
            assertUpdate("INSERT INTO " + table.getName() + " SELECT nationkey, nationkey FROM tpch.sf1.nation", 25);
            assertQuery(
                    "SHOW STATS FOR " + table.getName(),
                    """
                    VALUES
                      ('nationkey', null, 25, 0, null, '0', '24'),
                      ('x', null, 25, 0.5, null, '0', '24'),
                      (null, null, null, null, 50, null, null)
                    """);
        }
    }

    private Session noStatsOnWrite()
    {
        return Session.builder(getSession())
                .setCatalogSessionProperty(ICEBERG_CATALOG, COLLECT_EXTENDED_STATISTICS_ON_WRITE, "false")
                .build();
    }

    private void assertHllBlobs(String tableName)
    {
        BaseTable table = loadTable(tableName, getHiveMetastore(getQueryRunner()), getFileSystemFactory(getQueryRunner()), ICEBERG_CATALOG, "tpch");
        long snapshotId = table.currentSnapshot().snapshotId();
        assertThat(table.statisticsFiles().stream()
                .filter(statisticsFile -> statisticsFile.snapshotId() == snapshotId)
                .collect(onlyElement())
                .blobMetadata())
                .extracting(BlobMetadata::type)
                .containsOnly(HLL.blobType());
    }
}
