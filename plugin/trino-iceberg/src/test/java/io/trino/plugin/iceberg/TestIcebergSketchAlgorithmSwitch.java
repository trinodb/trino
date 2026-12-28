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
import io.trino.Session;
import io.trino.plugin.iceberg.aggregation.IcebergHllSketchForStats;
import io.trino.plugin.iceberg.aggregation.IcebergThetaSketchForStats;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.QueryRunner;
import io.trino.testing.sql.TestTable;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.BlobMetadata;
import org.apache.iceberg.GenericBlobMetadata;
import org.apache.iceberg.GenericStatisticsFile;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.StatisticsFile;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.puffin.Blob;
import org.apache.iceberg.puffin.Puffin;
import org.apache.iceberg.puffin.PuffinReader;
import org.apache.iceberg.puffin.PuffinWriter;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.Pair;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.Set;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.collect.Iterables.getOnlyElement;
import static com.google.common.collect.MoreCollectors.onlyElement;
import static io.trino.plugin.iceberg.IcebergQueryRunner.ICEBERG_CATALOG;
import static io.trino.plugin.iceberg.IcebergSessionProperties.COLLECT_EXTENDED_STATISTICS_ON_WRITE;
import static io.trino.plugin.iceberg.IcebergTestUtils.getFileSystemFactory;
import static io.trino.plugin.iceberg.IcebergTestUtils.getHiveMetastore;
import static io.trino.plugin.iceberg.NdvSketchAlgorithm.HLL;
import static io.trino.plugin.iceberg.NdvSketchAlgorithm.THETA;
import static io.trino.testing.assertions.Assert.assertEqualsIgnoreOrder;
import static java.util.UUID.randomUUID;
import static org.apache.iceberg.puffin.PuffinCompressionCodec.ZSTD;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.parallel.ExecutionMode.SAME_THREAD;

/**
 * Verifies how the sketch algorithm of a table changes when {@code iceberg.extended-statistics.ndv-sketch-algorithm}
 * differs from the one of existing statistics. The default catalog uses THETA, and a second catalog sharing its
 * metastore uses HLL.
 */
@Execution(SAME_THREAD) // Uses file metastore sharing location between catalogs
final class TestIcebergSketchAlgorithmSwitch
        extends AbstractTestQueryFramework
{
    private static final String HLL_CATALOG = "iceberg_hll";
    private static final String NATION_STATS =
            """
            VALUES
              ('nationkey', null, 25, 0, null, '0', '24'),
              ('regionkey', null, 5, 0, null, '0', '4'),
              ('comment', 2087.0, 25, 0, null, null, null),
              ('name', 513.0, 25, 0, null, null, null),
              (null, null, null, null, 25, null, null)
            """;
    // After inserting nation with nationkey shifted by 10 and regionkey by 2
    private static final String INSERTED_NATION_STATS =
            """
            VALUES
              ('nationkey', null, 35, 0, null, '0', '34'),
              ('regionkey', null, 7, 0, null, '0', '6'),
              ('comment', 4174.0, 25, 0, null, null, null),
              ('name', 1026.0, 25, 0, null, null, null),
              (null, null, null, null, 50, null, null)
            """;
    private static final String INSERT_SHIFTED_NATION = " SELECT nationkey + 10, name, regionkey + 2, comment FROM tpch.sf1.nation";

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        QueryRunner queryRunner = IcebergQueryRunner.builder().build();
        queryRunner.createCatalog(HLL_CATALOG, "iceberg", ImmutableMap.of(
                "iceberg.extended-statistics.ndv-sketch-algorithm", "HLL",
                "hive.metastore.catalog.dir", "local:///" + ICEBERG_CATALOG));
        return queryRunner;
    }

    @Test
    void testAnalyzeKeepsExistingThetaAlgorithm()
    {
        try (TestTable table = newTrinoTable("test_switch_algorithm_analyze", "AS SELECT * FROM tpch.sf1.nation")) {
            String statisticsFilePath = currentStatisticsFile(table.getName()).path();

            assertUpdate(hllSession(), "ANALYZE " + table.getName());
            assertThat(currentStatisticsFile(table.getName()).path()).isNotEqualTo(statisticsFilePath);
            assertNdvBlobs(table.getName(), THETA);
        }
    }

    @Test
    void testInsertKeepsExistingThetaAlgorithm()
    {
        try (TestTable table = newTrinoTable("test_switch_algorithm_insert", "AS SELECT * FROM tpch.sf1.nation")) {
            assertUpdate(hllSession(), "INSERT INTO " + table.getName() + INSERT_SHIFTED_NATION, 25);
            assertNdvBlobs(table.getName(), THETA);
            assertQuery("SHOW STATS FOR " + table.getName(), INSERTED_NATION_STATS);
        }
    }

    @Test
    void testInsertAfterDeleteKeepsExistingThetaAlgorithm()
    {
        try (TestTable table = newTrinoTable("test_switch_algorithm_insert_after_delete", "AS SELECT * FROM tpch.sf1.nation")) {
            assertUpdate(hllSession(), "DELETE FROM " + table.getName(), 25);
            assertUpdate(hllSession(), "INSERT INTO " + table.getName() + " SELECT * FROM tpch.sf1.nation", 25);
            assertNdvBlobs(table.getName(), THETA);
        }
    }

    @Test
    void testInsertKeepsExistingHllAlgorithm()
    {
        try (TestTable table = newHllTable("test_switch_algorithm_insert_hll", "AS SELECT * FROM tpch.sf1.nation")) {
            assertThat(currentBlobTypes(table.getName())).containsOnly("trino-datasketches-hll-v1");

            assertUpdate("INSERT INTO " + table.getName() + INSERT_SHIFTED_NATION, 25);
            assertNdvBlobs(table.getName(), HLL);
            assertQuery("SHOW STATS FOR " + table.getName(), INSERTED_NATION_STATS);
        }
    }

    @Test
    void testNoExistingStatsUsesConfiguredAlgorithm()
    {
        try (TestTable table = new TestTable(sql -> getQueryRunner().execute(noStatsOnWrite(), sql), "test_switch_algorithm_no_existing_stats", "AS SELECT * FROM tpch.sf1.nation")) {
            assertUpdate(hllSession(), "ANALYZE " + table.getName());
            assertNdvBlobs(table.getName(), HLL);
        }
    }

    @Test
    void testSwitchAlgorithmAfterDropExtendedStats()
    {
        try (TestTable table = newTrinoTable("test_switch_algorithm_drop_extended_stats", "AS SELECT * FROM tpch.sf1.nation")) {
            assertThat(query("ALTER TABLE " + table.getName() + " EXECUTE DROP_EXTENDED_STATS"))
                    .matches("VALUES (VARCHAR 'removed_statistics_count', BIGINT '1')");

            assertUpdate(hllSession(), "ANALYZE " + table.getName());
            assertNdvBlobs(table.getName(), HLL);
            assertQuery("SHOW STATS FOR " + table.getName(), NATION_STATS);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testStatisticsFileWithBothAlgorithms(boolean thetaFirst)
    {
        // Different NDVs from the HLL tables, so that SHOW STATS reveals which blob is read
        try (TestTable thetaTable = newTrinoTable("test_switch_algorithm_both_theta", "AS SELECT * FROM tpch.sf1.nation WHERE nationkey < 10");
                TestTable insertTable = newHllTable("test_switch_algorithm_both_insert", "AS SELECT * FROM tpch.sf1.nation");
                TestTable analyzeTable = newHllTable("test_switch_algorithm_both_analyze", "AS SELECT * FROM tpch.sf1.nation")) {
            // Older versions copy unknown blobs forward, so their ANALYZE on an HLL table leaves both algorithms
            addBlobs(insertTable.getName(), thetaTable.getName(), thetaFirst);
            assertThat(currentBlobTypes(insertTable.getName())).containsOnly(THETA.blobType(), HLL.blobType());
            // THETA takes precedence
            assertQuery(
                    "SHOW STATS FOR " + insertTable.getName(),
                    """
                    VALUES
                      ('nationkey', null, 10, 0, null, '0', '24'),
                      ('regionkey', null, 5, 0, null, '0', '4'),
                      ('comment', 2087.0, 10, 0, null, null, null),
                      ('name', 513.0, 10, 0, null, null, null),
                      (null, null, null, null, 25, null, null)
                    """);

            assertUpdate(hllSession(), "INSERT INTO " + insertTable.getName() + " SELECT * FROM tpch.sf1.nation", 25);
            assertNdvBlobs(insertTable.getName(), THETA);

            addBlobs(analyzeTable.getName(), thetaTable.getName(), thetaFirst);
            assertUpdate(hllSession(), "ANALYZE " + analyzeTable.getName());
            assertNdvBlobs(analyzeTable.getName(), THETA);
            assertQuery("SHOW STATS FOR " + analyzeTable.getName(), NATION_STATS);
        }
    }

    @Test
    void testInsertIgnoresSketchesOfDroppedColumns()
    {
        try (TestTable thetaTable = newTrinoTable("test_switch_algorithm_dropped_theta", "AS SELECT nationkey a FROM tpch.sf1.nation");
                TestTable table = newHllTable("test_switch_algorithm_dropped", "AS SELECT nationkey a, regionkey b FROM tpch.sf1.nation")) {
            addBlobs(table.getName(), thetaTable.getName(), false);
            assertUpdate("ALTER TABLE " + table.getName() + " DROP COLUMN a");

            assertUpdate(hllSession(), "INSERT INTO " + table.getName() + " SELECT regionkey + 5 FROM tpch.sf1.nation", 25);
            assertNdvBlobs(table.getName(), HLL);
            assertQuery(
                    "SHOW STATS FOR " + table.getName(),
                    """
                    VALUES
                      ('b', null, 10, 0, null, '0', '9'),
                      (null, null, null, null, 50, null, null)
                    """);
        }
    }

    @Test
    void testInsertCollectsOnlyColumnsWithSketchOfExistingAlgorithm()
    {
        try (TestTable thetaTable = newTrinoTable("test_switch_algorithm_partial_theta", "AS SELECT nationkey a FROM tpch.sf1.nation");
                TestTable table = newHllTable("test_switch_algorithm_partial", "AS SELECT nationkey a, regionkey b FROM tpch.sf1.nation")) {
            addBlobs(table.getName(), thetaTable.getName(), false);

            assertThat((String) computeScalar(hllSession(), "EXPLAIN INSERT INTO " + table.getName() + " SELECT nationkey, regionkey FROM tpch.sf1.nation"))
                    .contains(IcebergThetaSketchForStats.NAME + "[a]")
                    .doesNotContain(IcebergThetaSketchForStats.NAME + "[b]")
                    .doesNotContain(IcebergHllSketchForStats.NAME);
        }
    }

    private TestTable newHllTable(String namePrefix, String tableDefinition)
    {
        return new TestTable(sql -> getQueryRunner().execute(hllSession(), sql), namePrefix, tableDefinition);
    }

    private Session hllSession()
    {
        return Session.builder(getSession())
                .setCatalog(HLL_CATALOG)
                .build();
    }

    private Session noStatsOnWrite()
    {
        return Session.builder(getSession())
                .setCatalogSessionProperty(ICEBERG_CATALOG, COLLECT_EXTENDED_STATISTICS_ON_WRITE, "false")
                .build();
    }

    // Asserts that every column has exactly one NDV blob, of the given algorithm
    private void assertNdvBlobs(String tableName, NdvSketchAlgorithm algorithm)
    {
        BaseTable table = loadTable(tableName);
        List<BlobMetadata> blobs = currentStatisticsFile(table).blobMetadata();
        assertThat(blobs).extracting(BlobMetadata::type).containsOnly(algorithm.blobType());
        assertEqualsIgnoreOrder(
                blobs.stream()
                        .map(blob -> getOnlyElement(blob.fields()))
                        .collect(toImmutableList()),
                table.schema().columns().stream()
                        .map(Types.NestedField::fieldId)
                        .collect(toImmutableList()));
    }

    private Set<String> currentBlobTypes(String tableName)
    {
        return currentStatisticsFile(loadTable(tableName)).blobMetadata().stream()
                .map(BlobMetadata::type)
                .collect(toImmutableSet());
    }

    private StatisticsFile currentStatisticsFile(String tableName)
    {
        return currentStatisticsFile(loadTable(tableName));
    }

    private static StatisticsFile currentStatisticsFile(BaseTable table)
    {
        long snapshotId = table.currentSnapshot().snapshotId();
        return table.statisticsFiles().stream()
                .filter(statisticsFile -> statisticsFile.snapshotId() == snapshotId)
                .collect(onlyElement());
    }

    // Replaces the current statistics file of the table with one that also holds the blobs of the source table
    private void addBlobs(String tableName, String sourceTableName, boolean sourceFirst)
    {
        BaseTable table = loadTable(tableName);
        BaseTable sourceTable = loadTable(sourceTableName);
        Snapshot snapshot = table.currentSnapshot();
        String path = table.operations().metadataFileLocation("%s.stats".formatted(randomUUID()));
        try (PuffinWriter writer = Puffin.write(table.io().newOutputFile(path)).build()) {
            List<BaseTable> sources = sourceFirst ? ImmutableList.of(sourceTable, table) : ImmutableList.of(table, sourceTable);
            for (BaseTable source : sources) {
                copyBlobs(source.io(), currentStatisticsFile(source), snapshot, writer);
            }
            writer.finish();
            table.updateStatistics()
                    .setStatistics(new GenericStatisticsFile(
                            snapshot.snapshotId(),
                            path,
                            writer.fileSize(),
                            writer.footerSize(),
                            writer.writtenBlobsMetadata().stream()
                                    .map(GenericBlobMetadata::from)
                                    .collect(toImmutableList())))
                    .commit();
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static void copyBlobs(FileIO fileIO, StatisticsFile statisticsFile, Snapshot snapshot, PuffinWriter writer)
            throws IOException
    {
        try (PuffinReader reader = Puffin.read(fileIO.newInputFile(statisticsFile.path()))
                .withFileSize(statisticsFile.fileSizeInBytes())
                .withFooterSize(statisticsFile.fileFooterSizeInBytes())
                .build()) {
            for (Pair<org.apache.iceberg.puffin.BlobMetadata, ByteBuffer> blob : reader.readAll(reader.fileMetadata().blobs())) {
                writer.add(new Blob(
                        blob.first().type(),
                        blob.first().inputFields(),
                        snapshot.snapshotId(),
                        snapshot.sequenceNumber(),
                        blob.second(),
                        ZSTD,
                        blob.first().properties()));
            }
        }
    }

    private BaseTable loadTable(String tableName)
    {
        return IcebergTestUtils.loadTable(tableName, getHiveMetastore(getQueryRunner()), getFileSystemFactory(getQueryRunner()), ICEBERG_CATALOG, "tpch");
    }
}
