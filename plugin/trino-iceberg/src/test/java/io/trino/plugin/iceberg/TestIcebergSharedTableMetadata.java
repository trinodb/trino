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

import io.trino.plugin.iceberg.catalog.TableMetadataReader;
import io.trino.plugin.iceberg.fileio.ForwardingFileIo;
import io.trino.spi.connector.SchemaTableName;
import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.QueryRunner;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.TableMetadata;
import org.junit.jupiter.api.Test;
import org.openjdk.jol.info.GraphLayout;

import static io.trino.plugin.iceberg.IcebergTestUtils.getConnectorService;
import static io.trino.plugin.iceberg.IcebergTestUtils.getFileSystemFactory;
import static io.trino.testing.TestingConnectorSession.SESSION;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static org.assertj.core.api.Assertions.assertThat;

final class TestIcebergSharedTableMetadata
        extends AbstractTestQueryFramework
{
    static {
        // Lets JOL measure the lambda that a partition spec keeps
        System.setProperty("jol.magicFieldOffset", "true");
    }

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        return IcebergQueryRunner.builder().build();
    }

    // The weight of shared metadata counts the manifest list of the current snapshot only
    @Test
    void testScansOfOtherSnapshotsDoNotChangeSharedMetadata()
    {
        String tableName = "test_scans_of_other_snapshots_" + randomNameSuffix();
        String viewName = "test_scans_of_other_snapshots_view_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " (a bigint)");
        assertUpdate("INSERT INTO " + tableName + " VALUES 1", 1);
        long startSnapshotId = getCurrentSnapshotId(tableName);
        assertUpdate("CREATE MATERIALIZED VIEW " + viewName + " AS SELECT a FROM " + tableName);
        assertUpdate("REFRESH MATERIALIZED VIEW " + viewName, 1);
        assertUpdate("INSERT INTO " + tableName + " VALUES 2", 1);
        assertUpdate("INSERT INTO " + tableName + " VALUES 3", 1);
        long endSnapshotId = getCurrentSnapshotId(tableName);

        // Planning loads the manifest list of the current snapshot into the shared metadata
        assertQuery("SELECT a FROM " + tableName, "VALUES 1, 2, 3");
        TableMetadata shared = readSharedMetadata(tableName);
        long manifests = countManifests(shared);
        assertThat(manifests).isPositive();

        assertQuery("SELECT count(*) FROM \"" + tableName + "$all_entries\"", "VALUES 3");
        assertThat(countManifests(shared)).isEqualTo(manifests);

        assertQuery("SELECT a FROM TABLE(system.table_changes(CURRENT_SCHEMA, '%s', %s, %s))".formatted(tableName, startSnapshotId, endSnapshotId), "VALUES 2, 3");
        assertThat(countManifests(shared)).isEqualTo(manifests);

        // An incremental refresh writes only the new rows
        assertUpdate("REFRESH MATERIALIZED VIEW " + viewName, 2);
        assertThat(countManifests(shared)).isEqualTo(manifests);

        // Time travel reads an older snapshot, also for its statistics and for aggregations answered from metadata
        assertQuery("SELECT a FROM " + tableName + " FOR VERSION AS OF " + startSnapshotId, "VALUES 1");
        assertThat(countManifests(shared)).isEqualTo(manifests);
        assertQuery("SELECT count(*) FROM " + tableName + " FOR VERSION AS OF " + startSnapshotId, "VALUES 1");
        assertThat(countManifests(shared)).isEqualTo(manifests);

        assertThat(readSharedMetadata(tableName)).isSameAs(shared);
        assertUpdate("DROP MATERIALIZED VIEW " + viewName);
        assertUpdate("DROP TABLE " + tableName);
    }

    // Removing the partition specs that no kept snapshot uses loads the manifest lists of the kept snapshots
    @Test
    void testExpireSnapshotsDropsSharedMetadata()
    {
        String tableName = "test_expire_snapshots_drops_shared_metadata_" + randomNameSuffix();
        assertUpdate("CREATE TABLE " + tableName + " (a bigint, b bigint) WITH (partitioning = ARRAY['a'])");
        assertUpdate("INSERT INTO " + tableName + " VALUES (1, 1)", 1);
        assertUpdate("ALTER TABLE " + tableName + " SET PROPERTIES partitioning = ARRAY['b']");
        assertUpdate("INSERT INTO " + tableName + " VALUES (2, 2)", 1);
        assertQuery("SELECT a FROM " + tableName, "VALUES 1, 2");
        String metadataLocation = getLatestMetadataLocation(tableName);
        TableMetadata shared = readSharedMetadata(tableName, metadataLocation);

        assertQuerySucceeds("ALTER TABLE " + tableName + " EXECUTE expire_snapshots(retention_threshold => '7d', clean_expired_metadata => true)");
        assertThat(readSharedMetadata(tableName, metadataLocation)).isNotSameAs(shared);
        assertUpdate("DROP TABLE " + tableName);
    }

    private long getCurrentSnapshotId(String tableName)
    {
        return (long) computeScalar("SELECT snapshot_id FROM \"" + tableName + "$snapshots\" ORDER BY committed_at DESC FETCH FIRST 1 ROW WITH TIES");
    }

    private String getLatestMetadataLocation(String tableName)
    {
        return (String) computeScalar("SELECT file FROM \"" + tableName + "$metadata_log_entries\" ORDER BY latest_sequence_number DESC FETCH FIRST 1 ROW WITH TIES");
    }

    private TableMetadata readSharedMetadata(String tableName)
    {
        return readSharedMetadata(tableName, getLatestMetadataLocation(tableName));
    }

    private TableMetadata readSharedMetadata(String tableName, String metadataLocation)
    {
        ForwardingFileIo fileIo = new ForwardingFileIo(getFileSystemFactory(getQueryRunner()).create(SESSION), false);
        return getConnectorService(getQueryRunner(), TableMetadataReader.class)
                .read(new SchemaTableName(getSession().getSchema().orElseThrow(), tableName), fileIo, metadataLocation);
    }

    private static long countManifests(TableMetadata metadata)
    {
        GraphLayout layout = GraphLayout.parseInstance(metadata);
        return layout.getClasses().stream()
                .filter(ManifestFile.class::isAssignableFrom)
                .mapToLong(layout.getClassCounts()::count)
                .sum();
    }
}
