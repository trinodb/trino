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
package io.trino.plugin.iceberg.catalog;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.airlift.testing.TestingTicker;
import io.trino.plugin.iceberg.IcebergConfig;
import io.trino.spi.connector.SchemaTableName;
import org.apache.iceberg.GenericBlobMetadata;
import org.apache.iceberg.GenericStatisticsFile;
import org.apache.iceberg.ImmutableGenericPartitionStatisticsFile;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotParser;
import org.apache.iceberg.SnapshotRef;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.inmemory.InMemoryFileIO;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.UUID;

import static java.util.concurrent.TimeUnit.MINUTES;
import static org.assertj.core.api.Assertions.assertThat;

final class TestTableMetadataReader
{
    private static final SchemaTableName TABLE = new SchemaTableName("test_schema", "test_table");
    private static final long MAX_RETAINED_BYTES = 1024 * 1024;
    private static final Schema SCHEMA = new Schema(
            Types.NestedField.required(1, "id", Types.LongType.get()),
            Types.NestedField.optional(2, "name", Types.StringType.get()));

    private final InMemoryFileIO fileIo = new InMemoryFileIO();

    @Test
    void testCommitDoesNotChangeSharedMetadata()
    {
        String metadataLocation = writeMetadata(ImmutableMap.of());
        TableMetadataReader reader = new TableMetadataReader(MAX_RETAINED_BYTES, new TestingTicker());

        // Sharing relies on parsed metadata having no pending changes, and on a commit built from it leaving it unchanged
        TableMetadata shared = reader.read(TABLE, fileIo, metadataLocation);
        assertThat(shared.changes()).isEmpty();

        TableMetadata updated = TableMetadata.buildFrom(shared)
                .setProperties(ImmutableMap.of("key", "value"))
                .build();
        assertThat(updated.changes()).isNotEmpty();
        assertThat(updated.properties()).containsEntry("key", "value");

        assertThat(shared.changes()).isEmpty();
        assertThat(shared.properties()).doesNotContainKey("key");
        assertThat(reader.read(TABLE, fileIo, metadataLocation)).isSameAs(shared);
    }

    @Test
    void testSharedWithinCatalog()
    {
        String metadataLocation = writeMetadata(ImmutableMap.of());
        TableMetadataReader reader = new TableMetadataReader(new IcebergConfig());

        TableMetadata first = reader.read(TABLE, fileIo, metadataLocation);
        assertThat(reader.read(TABLE, fileIo, metadataLocation)).isSameAs(first);
        assertThat(first.metadataFileLocation()).isEqualTo(metadataLocation);
    }

    @Test
    void testNotSharedBetweenCatalogs()
    {
        String metadataLocation = writeMetadata(ImmutableMap.of());

        // Catalogs can resolve the same location to different file systems
        TableMetadata first = new TableMetadataReader(new IcebergConfig()).read(TABLE, fileIo, metadataLocation);
        TableMetadata second = new TableMetadataReader(new IcebergConfig()).read(TABLE, fileIo, metadataLocation);
        assertThat(second).isNotSameAs(first);
    }

    @Test
    void testNotSharedWhenDisabled()
    {
        String metadataLocation = writeMetadata(ImmutableMap.of());

        for (TableMetadataReader reader : List.of(new TableMetadataReader(new IcebergConfig().setMetadataCacheEnabled(false)), TableMetadataReader.uncached())) {
            TableMetadata first = reader.read(TABLE, fileIo, metadataLocation);
            assertThat(reader.read(TABLE, fileIo, metadataLocation)).isNotSameAs(first);
        }
    }

    @Test
    void testInvalidate()
    {
        String metadataLocation = writeMetadata(ImmutableMap.of());
        String otherMetadataLocation = writeMetadata(ImmutableMap.of());
        SchemaTableName otherTable = new SchemaTableName("test_schema", "other_table");
        TableMetadataReader reader = new TableMetadataReader(MAX_RETAINED_BYTES, new TestingTicker());

        TableMetadata cached = reader.read(TABLE, fileIo, metadataLocation);
        TableMetadata otherCached = reader.read(otherTable, fileIo, otherMetadataLocation);

        // A table registered again can reuse a metadata location with different content
        rewriteMetadata(metadataLocation, ImmutableMap.of("key", "value"));
        assertThat(reader.read(TABLE, fileIo, metadataLocation)).isSameAs(cached);

        reader.invalidate(TABLE);
        assertThat(reader.read(TABLE, fileIo, metadataLocation).properties()).containsEntry("key", "value");
        assertThat(reader.read(otherTable, fileIo, otherMetadataLocation)).isSameAs(otherCached);
    }

    @Test
    void testExpireAfterAccess()
    {
        String metadataLocation = writeMetadata(ImmutableMap.of());
        TestingTicker ticker = new TestingTicker();
        TableMetadataReader reader = new TableMetadataReader(MAX_RETAINED_BYTES, ticker);

        TableMetadata cached = reader.read(TABLE, fileIo, metadataLocation);
        ticker.increment(4, MINUTES);
        assertThat(reader.read(TABLE, fileIo, metadataLocation)).isSameAs(cached);
        ticker.increment(4, MINUTES);
        assertThat(reader.read(TABLE, fileIo, metadataLocation)).isSameAs(cached);

        ticker.increment(6, MINUTES);
        assertThat(reader.read(TABLE, fileIo, metadataLocation)).isNotSameAs(cached);
    }

    @Test
    void testExpireAfterWrite()
    {
        String metadataLocation = writeMetadata(ImmutableMap.of());
        TestingTicker ticker = new TestingTicker();
        TableMetadataReader reader = new TableMetadataReader(MAX_RETAINED_BYTES, ticker);

        TableMetadata cached = reader.read(TABLE, fileIo, metadataLocation);
        // A metadata file rewritten in place is read again within an hour, even when queries keep reading it
        for (int i = 0; i < 14; i++) {
            ticker.increment(4, MINUTES);
            assertThat(reader.read(TABLE, fileIo, metadataLocation)).isSameAs(cached);
        }
        ticker.increment(4, MINUTES);
        assertThat(reader.read(TABLE, fileIo, metadataLocation)).isNotSameAs(cached);
    }

    @Test
    void testEstimatedRetainedBytes()
    {
        TableMetadata metadata = TableMetadata.newTableMetadata(SCHEMA, PartitionSpec.unpartitioned(), "memory:/table", ImmutableMap.of());
        // Base, plus each field once in the schemas and once in the indexes of the current schema
        assertThat(TableMetadataReader.estimatedRetainedBytes(metadata)).isEqualTo(20 * 1024 + 2 * 100 + 2 * 120);

        TableMetadata withSnapshot = withCurrentSnapshot(metadata, 1, "\"manifests-created\": \"1\", \"manifests-kept\": \"2\"");
        assertThat(TableMetadataReader.estimatedRetainedBytes(withSnapshot))
                .isEqualTo(TableMetadataReader.estimatedRetainedBytes(metadata) + 2 * 1024 + 3 * 540);

        // Snapshots written without manifest counts, or with invalid ones, add only the snapshot
        TableMetadata withoutCounts = withCurrentSnapshot(metadata, 2, "\"manifests-created\": \"invalid\"");
        assertThat(TableMetadataReader.estimatedRetainedBytes(withoutCounts))
                .isEqualTo(TableMetadataReader.estimatedRetainedBytes(metadata) + 2 * 1024);

        // Each statistics file, each of its blobs, and each partition statistics file
        Snapshot snapshot = withSnapshot.currentSnapshot();
        TableMetadata withStatistics = TableMetadata.buildFrom(withSnapshot)
                .setStatistics(new GenericStatisticsFile(
                        snapshot.snapshotId(),
                        "memory:/table/metadata/stats.puffin",
                        1024,
                        128,
                        ImmutableList.of(
                                new GenericBlobMetadata("apache-datasketches-theta-v1", snapshot.snapshotId(), snapshot.sequenceNumber(), ImmutableList.of(1), ImmutableMap.of("ndv", "10")),
                                new GenericBlobMetadata("apache-datasketches-theta-v1", snapshot.snapshotId(), snapshot.sequenceNumber(), ImmutableList.of(2), ImmutableMap.of("ndv", "20")))))
                .setPartitionStatistics(ImmutableGenericPartitionStatisticsFile.builder()
                        .snapshotId(snapshot.snapshotId())
                        .path("memory:/table/metadata/partition-stats.parquet")
                        .fileSizeInBytes(1024)
                        .build())
                .build();
        assertThat(TableMetadataReader.estimatedRetainedBytes(withStatistics))
                .isEqualTo(TableMetadataReader.estimatedRetainedBytes(withSnapshot) + 240 + 2 * 200 + 200);
    }

    private static TableMetadata withCurrentSnapshot(TableMetadata metadata, long snapshotId, String summary)
    {
        Snapshot snapshot = SnapshotParser.fromJson(
                """
                {
                  "sequence-number": 1,
                  "snapshot-id": %s,
                  "timestamp-ms": %s,
                  "summary": {"operation": "append", %s},
                  "manifest-list": "memory:/table/metadata/snap-%s.avro",
                  "schema-id": 0
                }
                """.formatted(snapshotId, System.currentTimeMillis(), summary, snapshotId));
        return TableMetadata.buildFrom(metadata)
                .setBranchSnapshot(snapshot, SnapshotRef.MAIN_BRANCH)
                .build();
    }

    private String writeMetadata(ImmutableMap<String, String> properties)
    {
        String metadataLocation = "memory:/%s/metadata/00000-%s.metadata.json".formatted(UUID.randomUUID(), UUID.randomUUID());
        rewriteMetadata(metadataLocation, properties);
        return metadataLocation;
    }

    private void rewriteMetadata(String metadataLocation, ImmutableMap<String, String> properties)
    {
        TableMetadata metadata = TableMetadata.newTableMetadata(SCHEMA, PartitionSpec.unpartitioned(), "memory:/table", properties);
        TableMetadataParser.overwrite(metadata, fileIo.newOutputFile(metadataLocation));
    }
}
