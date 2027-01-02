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
import io.trino.cache.CacheStatsMBean;
import io.trino.plugin.iceberg.IcebergConfig;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.security.AccessDeniedException;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotParser;
import org.apache.iceberg.SnapshotRef;
import org.apache.iceberg.StaticTableOperations;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.inmemory.InMemoryFileIO;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.openjdk.jol.info.GraphLayout;

import java.util.List;
import java.util.UUID;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.plugin.iceberg.IcebergUtil.buildSchemaIndexes;
import static io.trino.plugin.iceberg.IcebergUtil.withPrivateMetadata;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static java.util.concurrent.TimeUnit.MINUTES;
import static org.apache.iceberg.TableProperties.FORMAT_VERSION;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestTableMetadataReader
{
    static {
        // Lets JOL measure the lambda that a partition spec keeps
        System.setProperty("jol.magicFieldOffset", "true");
    }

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
    void testUpdatesDoNotChangeSharedMetadata()
    {
        Table table = createTable(SCHEMA, ImmutableMap.of());
        appendFile(table);
        appendFile(table);
        TableMetadata shared = readAndPlan(table);
        String json = TableMetadataParser.toJson(shared);

        TableMetadata updated = TableMetadata.buildFrom(shared)
                .setCurrentSchema(new Schema(Types.NestedField.required(1, "id", Types.LongType.get())), 2)
                .removeRef(SnapshotRef.MAIN_BRANCH)
                .removeSnapshots(ImmutableList.of(shared.currentSnapshot()))
                .build();
        assertThat(updated.snapshots()).hasSize(1);

        assertThat(TableMetadataParser.toJson(shared)).isEqualTo(json);
        assertThat(shared.currentSnapshot().allManifests(table.io())).hasSize(2);
    }

    // The FileIO of the query that loads the metadata holds the credentials of its user
    @Test
    void testSharedMetadataDoesNotKeepFileIo()
    {
        Table table = createTable(SCHEMA, ImmutableMap.of());
        appendFile(table);
        assertThat(GraphLayout.parseInstance(readAndPlan(table)).getClasses())
                .isNotEmpty()
                .noneMatch(FileIO.class::isAssignableFrom);
    }

    // Iceberg builds the indexes of a schema on first use without synchronization, so they are built before queries share the schema
    @Test
    void testSharedMetadataHasSchemaIndexes()
    {
        Table table = createTable(SCHEMA, ImmutableMap.of());
        table.updateSchema().addColumn("comment", Types.StringType.get()).commit();
        TableMetadata shared = new TableMetadataReader(MAX_RETAINED_BYTES, new TestingTicker()).read(TABLE, table.io(), currentMetadataLocation(table));
        assertThat(shared.schemas()).hasSize(2);

        long retainedSize = GraphLayout.parseInstance(shared).totalSize();
        buildSchemaIndexes(shared);
        assertThat(GraphLayout.parseInstance(shared).totalSize()).isEqualTo(retainedSize);
    }

    // A user whose file system denies the location, such as with S3 security mapping, cannot read metadata that another user loaded
    @Test
    void testCachedMetadataChecksAccess()
    {
        String metadataLocation = writeMetadata(ImmutableMap.of());
        TableMetadataReader reader = new TableMetadataReader(MAX_RETAINED_BYTES, new TestingTicker());
        reader.read(TABLE, fileIo, metadataLocation);

        FileIO deniedFileIo = new FileIO()
        {
            @Override
            public InputFile newInputFile(String path)
            {
                throw new AccessDeniedException("No matching S3 security mapping");
            }

            @Override
            public OutputFile newOutputFile(String path)
            {
                throw new UnsupportedOperationException();
            }

            @Override
            public void deleteFile(String path)
            {
                throw new UnsupportedOperationException();
            }
        };
        assertThatThrownBy(() -> reader.read(TABLE, deniedFileIo, metadataLocation))
                .isInstanceOf(AccessDeniedException.class);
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

    // Snapshots that embed their manifests, as format version 1 allows, keep the file IO of the first query that loads them
    @Test
    void testNotSharedWithInlineManifests()
    {
        String metadataLocation = writeMetadataWithInlineManifests("memory:/table/metadata/manifest.avro");
        TableMetadataReader reader = new TableMetadataReader(MAX_RETAINED_BYTES, new TestingTicker());

        TableMetadata first = reader.read(TABLE, fileIo, metadataLocation);
        assertThat(first.currentSnapshot().manifestListLocation()).isNull();
        assertThat(reader.read(TABLE, fileIo, metadataLocation)).isNotSameAs(first);
    }

    // Serializing a snapshot that embeds its manifests leaves placeholders, which cannot read their length, for the manifests it did not load
    @Test
    void testPrivateMetadataWithInlineManifests()
    {
        String manifestLocation = "memory:/%s/metadata/manifest.avro".formatted(UUID.randomUUID());
        fileIo.addFile(manifestLocation, new byte[10]);
        Table table = new BaseTable(new StaticTableOperations(writeMetadataWithInlineManifests(manifestLocation), fileIo), "test_table");

        withPrivateMetadata(table);
        assertThat(table.currentSnapshot().allManifests(fileIo).getFirst().length()).isEqualTo(10);
    }

    // Iceberg writes both manifest counts for every commit only since version 1.11, and without them the weight leaves out the manifest list
    @Test
    void testNotSharedWithoutManifestCounts()
    {
        TableMetadataReader reader = new TableMetadataReader(MAX_RETAINED_BYTES, new TestingTicker());
        for (String summary : ImmutableList.of("\"total-records\": \"1\"", "\"manifests-created\": \"1\"", "\"manifests-kept\": \"1\"")) {
            String metadataLocation = writeMetadataWithSnapshot(summary);
            TableMetadata first = reader.read(TABLE, fileIo, metadataLocation);
            assertThat(reader.read(TABLE, fileIo, metadataLocation)).isNotSameAs(first);
        }

        String metadataLocation = writeMetadataWithSnapshot("\"manifests-created\": \"1\", \"manifests-kept\": \"1\"");
        TableMetadata shared = reader.read(TABLE, fileIo, metadataLocation);
        assertThat(reader.read(TABLE, fileIo, metadataLocation)).isSameAs(shared);
    }

    // An entry heavier than the whole budget would evict all others
    @Test
    void testNotSharedWhenHeavierThanBudget()
    {
        String metadataLocation = writeMetadata(ImmutableMap.of());
        String heavyMetadataLocation = writeMetadataWithManifests(Integer.MAX_VALUE);
        // The budget is over the largest weight of an entry, as on heaps over about 40 GB
        TableMetadataReader reader = new TableMetadataReader(Integer.MAX_VALUE + 1000L, new TestingTicker());

        TableMetadata cached = reader.read(TABLE, fileIo, metadataLocation);
        TableMetadata heavy = reader.read(TABLE, fileIo, heavyMetadataLocation);
        assertThat(reader.read(TABLE, fileIo, heavyMetadataLocation)).isNotSameAs(heavy);
        assertThat(reader.read(TABLE, fileIo, metadataLocation)).isSameAs(cached);
    }

    // Scans of other snapshots copy only the metadata that queries share
    @Test
    void testIsShared()
    {
        String metadataLocation = writeMetadata(ImmutableMap.of());
        String notSharedMetadataLocation = writeMetadataWithSnapshot("\"total-records\": \"1\"");
        TableMetadataReader reader = new TableMetadataReader(new IcebergConfig());
        assertThat(reader.isShared(TABLE, metadataLocation)).isFalse();

        reader.read(TABLE, fileIo, metadataLocation);
        reader.read(TABLE, fileIo, notSharedMetadataLocation);
        assertThat(reader.isShared(TABLE, metadataLocation)).isTrue();
        assertThat(reader.isShared(TABLE, notSharedMetadataLocation)).isFalse();
        assertThat(new TableMetadataReader(new IcebergConfig()).isShared(TABLE, metadataLocation)).isFalse();

        TableMetadataReader uncached = TableMetadataReader.uncached();
        uncached.read(TABLE, fileIo, metadataLocation);
        assertThat(uncached.isShared(TABLE, metadataLocation)).isFalse();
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

    // Other catalogs of the plugin can read the table from the same metastore
    @Test
    void testInvalidateInAllCatalogs()
    {
        String metadataLocation = writeMetadata(ImmutableMap.of());
        // Other tests use the same cache at the same time, so the table has its own name
        SchemaTableName table = new SchemaTableName("test_schema", "test_table_" + randomNameSuffix());
        TableMetadataReader reader = new TableMetadataReader(new IcebergConfig());
        TableMetadataReader otherReader = new TableMetadataReader(new IcebergConfig());

        reader.read(table, fileIo, metadataLocation);
        TableMetadata otherCached = otherReader.read(table, fileIo, metadataLocation);
        rewriteMetadata(metadataLocation, ImmutableMap.of("key", "value"));
        assertThat(otherReader.read(table, fileIo, metadataLocation)).isSameAs(otherCached);

        reader.invalidate(table);
        assertThat(otherReader.read(table, fileIo, metadataLocation).properties()).containsEntry("key", "value");
    }

    @Test
    void testInvalidateAll()
    {
        String metadataLocation = writeMetadata(ImmutableMap.of());
        TableMetadataReader reader = new TableMetadataReader(new IcebergConfig());
        TableMetadataReader otherReader = new TableMetadataReader(new IcebergConfig());

        TableMetadata cached = reader.read(TABLE, fileIo, metadataLocation);
        TableMetadata otherCached = otherReader.read(TABLE, fileIo, metadataLocation);

        // A catalog that shuts down drops its entries from the shared cache, and leaves those of other catalogs
        reader.invalidateAll();
        assertThat(reader.read(TABLE, fileIo, metadataLocation)).isNotSameAs(cached);
        assertThat(otherReader.read(TABLE, fileIo, metadataLocation)).isSameAs(otherCached);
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
    void testEvictsByWeight()
    {
        // Each file weighs just over half of the budget
        String metadataLocation = writeMetadataWithManifests(1000);
        String otherMetadataLocation = writeMetadataWithManifests(1000);
        TableMetadataReader reader = new TableMetadataReader(MAX_RETAINED_BYTES, new TestingTicker());

        TableMetadata cached = reader.read(TABLE, fileIo, metadataLocation);
        assertThat(reader.read(TABLE, fileIo, metadataLocation)).isSameAs(cached);

        reader.read(TABLE, fileIo, otherMetadataLocation);
        assertThat(reader.read(TABLE, fileIo, metadataLocation)).isNotSameAs(cached);
    }

    @Test
    void testWeighsUncompressedJson()
    {
        // Each file is small, while its JSON weighs just over half of the budget
        String metadataLocation = writeCompressedMetadata();
        String otherMetadataLocation = writeCompressedMetadata();
        TableMetadataReader reader = new TableMetadataReader(MAX_RETAINED_BYTES, new TestingTicker());

        TableMetadata cached = reader.read(TABLE, fileIo, metadataLocation);
        assertThat(cached.properties()).containsKey("comment");
        assertThat(reader.read(TABLE, fileIo, metadataLocation)).isSameAs(cached);

        reader.read(TABLE, fileIo, otherMetadataLocation);
        assertThat(reader.read(TABLE, fileIo, metadataLocation)).isNotSameAs(cached);
    }

    @Test
    void testCacheStats()
    {
        String metadataLocation = writeMetadata(ImmutableMap.of());
        TableMetadataReader reader = new TableMetadataReader(new IcebergConfig());
        CacheStatsMBean stats = reader.getCacheStats();
        long requests = stats.getRequestCount();
        long loads = stats.getLoadCount();

        reader.read(TABLE, fileIo, metadataLocation);
        reader.read(TABLE, fileIo, metadataLocation);

        // Other tests can use the shared cache at the same time
        assertThat(stats.getRequestCount()).isGreaterThanOrEqualTo(requests + 2);
        assertThat(stats.getLoadCount()).isGreaterThanOrEqualTo(loads + 1);
    }

    @Test
    void testEstimatedRetainedBytes()
    {
        TableMetadata metadata = TableMetadata.newTableMetadata(SCHEMA, PartitionSpec.unpartitioned(), "memory:/table", ImmutableMap.of());
        // Twice the JSON, plus each field of the schema for its indexes
        assertThat(TableMetadataReader.estimatedRetainedBytes(metadata, 1000)).isEqualTo(2 * 1000 + 2 * 300);

        // Each manifest of the current snapshot
        TableMetadata withSnapshot = withCurrentSnapshot(metadata, 1, "\"manifests-created\": \"1\", \"manifests-kept\": \"2\"");
        assertThat(TableMetadataReader.estimatedRetainedBytes(withSnapshot, 1000)).isEqualTo(2 * 1000 + 2 * 300 + 3 * 540);

        // Snapshots written without manifest counts, or with invalid ones, add nothing
        for (String summary : List.of("\"total-records\": \"1\"", "\"manifests-created\": \"invalid\"", "\"manifests-created\": \"-1\"", "\"manifests-created\": \"%s\"".formatted(Long.MAX_VALUE))) {
            assertThat(TableMetadataReader.estimatedRetainedBytes(withCurrentSnapshot(metadata, 2, summary), 1000)).isEqualTo(2 * 1000 + 2 * 300);
        }

        // Each manifest also keeps a summary of each partition field
        TableMetadata partitioned = TableMetadata.newTableMetadata(SCHEMA, PartitionSpec.builderFor(SCHEMA).identity("id").identity("name").build(), "memory:/table", ImmutableMap.of());
        TableMetadata partitionedWithSnapshot = withCurrentSnapshot(partitioned, 1, "\"manifests-created\": \"1\", \"manifests-kept\": \"2\"");
        assertThat(TableMetadataReader.estimatedRetainedBytes(partitionedWithSnapshot, 1000)).isEqualTo(2 * 1000 + 2 * 300 + 3 * (540 + 2 * 100));

        // Each field of every schema, as each schema keeps its indexes
        TableMetadata withSchemas = TableMetadata.buildFrom(metadata)
                .setCurrentSchema(new Schema(SCHEMA.columns().get(0), SCHEMA.columns().get(1), Types.NestedField.optional(3, "comment", Types.StringType.get())), 3)
                .build();
        assertThat(TableMetadataReader.estimatedRetainedBytes(withSchemas, 1000)).isEqualTo(2 * 1000 + (2 + 3) * 300);

        TableMetadata withLargeCounts = withCurrentSnapshot(metadata, 3, "\"manifests-created\": \"%1$s\", \"manifests-kept\": \"%1$s\"".formatted(Integer.MAX_VALUE));
        assertThat(TableMetadataReader.estimatedRetainedBytes(withLargeCounts, 1000)).isEqualTo(2 * 1000 + 2 * 300 + 2L * Integer.MAX_VALUE * 540);
    }

    @Test
    void testEstimateTracksRetainedSizeOfSnapshots()
    {
        Table table = createTable(SCHEMA, ImmutableMap.of());
        for (int i = 0; i < 200; i++) {
            appendFile(table);
        }
        assertEstimateTracksRetainedSize(table);
    }

    @Test
    void testEstimateTracksRetainedSizeOfSchema()
    {
        List<Types.NestedField> columns = IntStream.rangeClosed(1, 1000)
                .mapToObj(id -> Types.NestedField.optional(id, "column_" + id, Types.StringType.get()))
                .collect(toImmutableList());
        Table table = createTable(new Schema(columns), ImmutableMap.of());
        appendFile(table);
        assertEstimateTracksRetainedSize(table);
    }

    @Test
    void testEstimateTracksRetainedSizeOfProperties()
    {
        Table table = createTable(SCHEMA, ImmutableMap.of("comment", "x".repeat(200_000)));
        appendFile(table);
        assertEstimateTracksRetainedSize(table);
    }

    @Test
    void testEstimateTracksRetainedSizeOfPartitionSummaries()
    {
        Schema schema = new Schema(IntStream.rangeClosed(1, 4)
                .mapToObj(id -> Types.NestedField.optional(id, "column_" + id, id % 2 == 0 ? Types.StringType.get() : Types.LongType.get()))
                .collect(toImmutableList()));
        PartitionSpec.Builder spec = PartitionSpec.builderFor(schema);
        schema.columns().forEach(column -> spec.identity(column.name()));
        Table table = createTable(schema, spec.build(), ImmutableMap.of());
        for (int i = 0; i < 200; i++) {
            appendFile(table);
        }
        assertEstimateTracksRetainedSize(table);
    }

    // The bound leaves room for JVM flags that change object layout
    private static void assertEstimateTracksRetainedSize(Table table)
    {
        TableMetadata metadata = readAndPlan(table);
        long jsonLength = table.io().newInputFile(metadata.metadataFileLocation()).getLength();
        double ratio = (double) TableMetadataReader.estimatedRetainedBytes(metadata, jsonLength) / GraphLayout.parseInstance(metadata).totalSize();
        assertThat(ratio).isBetween(0.4, 2.5);
    }

    // Loads the state that Iceberg fills in when a query first plans the table, in addition to the schema indexes that the reader builds
    private static TableMetadata readAndPlan(Table table)
    {
        TableMetadata metadata = new TableMetadataReader(MAX_RETAINED_BYTES, new TestingTicker()).read(TABLE, table.io(), currentMetadataLocation(table));
        metadata.currentSnapshot().allManifests(table.io());
        return metadata;
    }

    private static void appendFile(Table table)
    {
        DataFiles.Builder dataFile = DataFiles.builder(table.spec())
                .withPath("memory:/%s.parquet".formatted(UUID.randomUUID()))
                .withFileSizeInBytes(1024)
                .withRecordCount(1);
        if (table.spec().isPartitioned()) {
            // Each file is in its own partition, so the summaries of the manifests have different bounds
            long partition = table.currentSnapshot() == null ? 0 : table.currentSnapshot().sequenceNumber();
            dataFile.withPartitionValues(table.spec().fields().stream()
                    .map(_ -> String.valueOf(1_000_000 + partition))
                    .collect(toImmutableList()));
        }
        table.newFastAppend()
                .appendFile(dataFile.build())
                .commit();
    }

    private static Table createTable(Schema schema, ImmutableMap<String, String> properties)
    {
        return createTable(schema, PartitionSpec.unpartitioned(), properties);
    }

    private static Table createTable(Schema schema, PartitionSpec spec, ImmutableMap<String, String> properties)
    {
        InMemoryCatalog catalog = new InMemoryCatalog();
        catalog.initialize("test", ImmutableMap.of());
        catalog.createNamespace(Namespace.of("test_schema"));
        return catalog.createTable(TableIdentifier.of("test_schema", "test_table"), schema, spec, properties);
    }

    private static String currentMetadataLocation(Table table)
    {
        return ((HasTableOperations) table).operations().current().metadataFileLocation();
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

    private String writeMetadataWithManifests(int manifests)
    {
        return writeMetadataWithSnapshot("\"manifests-created\": \"%s\", \"manifests-kept\": \"0\"".formatted(manifests));
    }

    private String writeMetadataWithSnapshot(String summary)
    {
        String metadataLocation = "memory:/%s/metadata/00000-%s.metadata.json".formatted(UUID.randomUUID(), UUID.randomUUID());
        TableMetadata metadata = TableMetadata.newTableMetadata(SCHEMA, PartitionSpec.unpartitioned(), "memory:/table", ImmutableMap.of());
        TableMetadataParser.overwrite(withCurrentSnapshot(metadata, 1, summary), fileIo.newOutputFile(metadataLocation));
        return metadataLocation;
    }

    private String writeMetadataWithInlineManifests(String manifestLocation)
    {
        String metadataLocation = "memory:/%s/metadata/00000-%s.metadata.json".formatted(UUID.randomUUID(), UUID.randomUUID());
        TableMetadata metadata = TableMetadata.newTableMetadata(SCHEMA, PartitionSpec.unpartitioned(), "memory:/table", ImmutableMap.of(FORMAT_VERSION, "1"));
        Snapshot snapshot = SnapshotParser.fromJson(
                """
                {
                  "snapshot-id": 1,
                  "timestamp-ms": %s,
                  "summary": {"operation": "append"},
                  "manifests": ["%s"]
                }
                """.formatted(metadata.lastUpdatedMillis(), manifestLocation));
        TableMetadataParser.overwrite(TableMetadata.buildFrom(metadata).setBranchSnapshot(snapshot, SnapshotRef.MAIN_BRANCH).build(), fileIo.newOutputFile(metadataLocation));
        return metadataLocation;
    }

    private String writeCompressedMetadata()
    {
        String metadataLocation = "memory:/%s/metadata/00000-%s.gz.metadata.json".formatted(UUID.randomUUID(), UUID.randomUUID());
        rewriteMetadata(metadataLocation, ImmutableMap.of("comment", "x".repeat(300_000)));
        assertThat(fileIo.newInputFile(metadataLocation).getLength()).isLessThan(10_000);
        return metadataLocation;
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
