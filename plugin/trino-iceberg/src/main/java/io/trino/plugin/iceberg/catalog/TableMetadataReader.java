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

import com.fasterxml.jackson.databind.JsonNode;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Ticker;
import com.google.common.cache.Cache;
import com.google.common.io.CountingInputStream;
import com.google.common.util.concurrent.UncheckedExecutionException;
import com.google.inject.Inject;
import io.trino.cache.CacheStatsMBean;
import io.trino.cache.EvictableCacheBuilder;
import io.trino.plugin.base.configuration.HeapSizeParser;
import io.trino.plugin.iceberg.IcebergConfig;
import io.trino.spi.connector.SchemaTableName;
import jakarta.annotation.Nullable;
import jakarta.annotation.PreDestroy;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.TableMetadataParser.Codec;
import org.apache.iceberg.exceptions.RuntimeIOException;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.util.JsonUtil;
import org.weakref.jmx.Managed;
import org.weakref.jmx.Nested;

import java.io.IOException;
import java.io.InputStream;
import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;
import java.util.zip.GZIPInputStream;

import static com.google.common.base.Throwables.throwIfUnchecked;
import static com.google.common.primitives.Ints.saturatedCast;
import static io.trino.cache.CacheUtils.invalidateAllIf;
import static io.trino.cache.CacheUtils.uncheckedCacheGet;
import static io.trino.plugin.iceberg.IcebergUtil.buildSchemaIndexes;
import static io.trino.plugin.iceberg.IcebergUtil.hasInlineManifests;
import static java.lang.Math.max;
import static java.util.Objects.requireNonNull;
import static org.apache.iceberg.SnapshotSummary.CREATED_MANIFESTS_COUNT;
import static org.apache.iceberg.SnapshotSummary.KEPT_MANIFESTS_COUNT;

/**
 * Reads table metadata files of a catalog. Unless {@code iceberg.metadata-cache.enabled} is false, queries that
 * read the same metadata file of a table share one parsed copy. The copies are kept in a cache that all catalogs
 * of this plugin share, so its memory budget is per plugin rather than per catalog.
 */
public final class TableMetadataReader
{
    private static final long SHARED_CACHE_MAX_RETAINED_BYTES = HeapSizeParser.DEFAULT.parse("5%").toBytes();
    // Matches the default of fs.memory-cache.ttl, and bounds how long a metadata file rewritten in place can be
    // served from the cache
    private static final Duration EXPIRE_AFTER_WRITE = Duration.ofHours(1);
    // A version that new queries no longer read, such as one replaced by a commit, leaves the cache 5 minutes after
    // its last read
    private static final Duration EXPIRE_AFTER_ACCESS = Duration.ofMinutes(5);

    // Parsed metadata keeps about twice the size of its JSON, and each schema about 300 bytes for each field in its
    // indexes. Once a query plans the table, the current snapshot also keeps about 540 bytes for each manifest in its
    // manifest list, and about 100 bytes more for the summary of each partition field in the manifest.
    private static final long RETAINED_BYTES_PER_JSON_BYTE = 2;
    private static final long INDEXED_FIELD_RETAINED_BYTES = 300;
    private static final long MANIFEST_RETAINED_BYTES = 540;
    private static final long PARTITION_FIELD_SUMMARY_RETAINED_BYTES = 100;

    private static final Cache<CacheKey, CachedMetadata> SHARED_CACHE = createCache(SHARED_CACHE_MAX_RETAINED_BYTES, Ticker.systemTicker());

    private final Optional<Cache<CacheKey, CachedMetadata>> cache;
    private final long maxRetainedBytes;

    @Inject
    public TableMetadataReader(IcebergConfig config)
    {
        this(config.isMetadataCacheEnabled() ? Optional.of(SHARED_CACHE) : Optional.empty(), SHARED_CACHE_MAX_RETAINED_BYTES);
    }

    @VisibleForTesting
    TableMetadataReader(long maxRetainedBytes, Ticker ticker)
    {
        this(Optional.of(createCache(maxRetainedBytes, ticker)), maxRetainedBytes);
    }

    private TableMetadataReader(Optional<Cache<CacheKey, CachedMetadata>> cache, long maxRetainedBytes)
    {
        this.cache = requireNonNull(cache, "cache is null");
        this.maxRetainedBytes = maxRetainedBytes;
    }

    public static TableMetadataReader uncached()
    {
        return new TableMetadataReader(Optional.empty(), 0);
    }

    public TableMetadata read(SchemaTableName schemaTableName, FileIO fileIo, String metadataLocation)
    {
        // Creating the file does not read it, but lets the file system of the user check access to the location,
        // such as with S3 security mapping, also when the metadata is cached
        InputFile file = fileIo.newInputFile(metadataLocation);
        if (cache.isEmpty()) {
            return TableMetadataParser.read(file);
        }
        AtomicReference<TableMetadata> notShared = new AtomicReference<>();
        CachedMetadata cached;
        try {
            cached = uncheckedCacheGet(cache.get(), new CacheKey(this, schemaTableName, metadataLocation), () -> load(file, notShared));
        }
        catch (UncheckedExecutionException e) {
            // Keeps the exceptions that TableMetadataParser.read throws, which refreshFromMetadataLocation and
            // translateMetadataException rely on
            throwIfUnchecked(e.getCause());
            throw e;
        }
        if (cached.metadata().isPresent()) {
            return cached.metadata().get();
        }
        // Metadata that is not shared goes to the query that parsed it, and other queries parse their own copy
        TableMetadata metadata = notShared.get();
        return metadata != null ? metadata : TableMetadataParser.read(file);
    }

    // Whether queries share the metadata that the reader keeps for the table at the location
    boolean isShared(SchemaTableName schemaTableName, String metadataLocation)
    {
        return cache.map(cache -> cache.getIfPresent(new CacheKey(this, schemaTableName, metadataLocation)))
                .flatMap(CachedMetadata::metadata)
                .isPresent();
    }

    /**
     * Drops the metadata cached for the table, as a dropped or unregistered table can later be registered again
     * with different content at a metadata location it used before. Entries of other catalogs of this plugin are
     * dropped too, as they can read the table from the same metastore.
     */
    public void invalidate(SchemaTableName schemaTableName)
    {
        cache.ifPresent(cache -> invalidateAllIf(cache, key -> key.schemaTableName().equals(schemaTableName)));
    }

    // Removes this catalog's entries when it shuts down, such as on DROP CATALOG
    @PreDestroy
    public void invalidateCatalog()
    {
        cache.ifPresent(cache -> invalidateAllIf(cache, key -> key.reader() == this));
    }

    // Covers every catalog of this plugin, as they share the cache, and nothing when the catalog does not share metadata
    @Managed
    @Nested
    @Nullable
    public CacheStatsMBean getCacheStats()
    {
        return cache.map(CacheStatsMBean::new).orElse(null);
    }

    private static Cache<CacheKey, CachedMetadata> createCache(long maxRetainedBytes, Ticker ticker)
    {
        return EvictableCacheBuilder.newBuilder()
                .ticker(ticker)
                .maximumWeight(maxRetainedBytes)
                .<CacheKey, CachedMetadata>weigher((_, cached) -> cached.weight())
                // Guava splits the weight across segments, and keeps no entry heavier than one segment's share
                .concurrencyLevel(1)
                .expireAfterWrite(EXPIRE_AFTER_WRITE)
                .expireAfterAccess(EXPIRE_AFTER_ACCESS)
                .recordStats()
                .build();
    }

    // Parses the file like TableMetadataParser.read, and counts the uncompressed length of its JSON. The weigher runs
    // under the cache lock, so the weight is computed here. Metadata that is not shared is set in notShared, and the
    // entry records only that.
    private CachedMetadata load(InputFile file, AtomicReference<TableMetadata> notShared)
    {
        boolean compressed = Codec.fromFileName(file.location()) == Codec.GZIP;
        try (InputStream stream = file.newStream();
                CountingInputStream json = new CountingInputStream(compressed ? new GZIPInputStream(stream) : stream)) {
            // Iceberg builds the indexes on first use without synchronization, so they are built before queries share the metadata
            TableMetadata metadata = buildSchemaIndexes(TableMetadataParser.fromJson(file, JsonUtil.mapper().readValue(json, JsonNode.class)));
            long weight = estimatedRetainedBytes(metadata, json.getCount());
            // A snapshot that embeds its manifests loads them with the file IO of the first query that plans it, the
            // weight of a snapshot without manifest counts leaves out its manifest list, and an entry heavier than the
            // whole budget would evict all others
            if (hasInlineManifests(metadata) || !hasManifestCounts(metadata) || weight > maxRetainedBytes) {
                notShared.set(metadata);
                return CachedMetadata.NOT_SHARED;
            }
            return new CachedMetadata(Optional.of(metadata), saturatedCast(weight));
        }
        catch (IOException e) {
            throw new RuntimeIOException(e, "Failed to read file: %s", file.location());
        }
    }

    @VisibleForTesting
    static long estimatedRetainedBytes(TableMetadata metadata, long jsonLength)
    {
        long indexedFields = metadata.schemas().stream()
                .mapToLong(schema -> schema.idToName().size())
                .sum();
        long bytes = RETAINED_BYTES_PER_JSON_BYTE * jsonLength + INDEXED_FIELD_RETAINED_BYTES * indexedFields;
        Snapshot currentSnapshot = metadata.currentSnapshot();
        if (currentSnapshot != null && currentSnapshot.summary() != null) {
            // Without these counts the manifest list is not counted, so such metadata is not shared
            Map<String, String> summary = currentSnapshot.summary();
            long manifests = parseCount(summary.get(CREATED_MANIFESTS_COUNT)) + parseCount(summary.get(KEPT_MANIFESTS_COUNT));
            // Counts the partition fields of the current spec, although manifests written with an earlier spec can have others
            bytes += manifests * (MANIFEST_RETAINED_BYTES + PARTITION_FIELD_SUMMARY_RETAINED_BYTES * metadata.spec().fields().size());
        }
        return bytes;
    }

    // Iceberg writes these counts for every commit since version 1.11, but older versions and other writers, such as
    // PyIceberg, leave them out
    private static boolean hasManifestCounts(TableMetadata metadata)
    {
        Snapshot currentSnapshot = metadata.currentSnapshot();
        if (currentSnapshot == null) {
            return true;
        }
        Map<String, String> summary = currentSnapshot.summary();
        return summary != null && summary.containsKey(CREATED_MANIFESTS_COUNT) && summary.containsKey(KEPT_MANIFESTS_COUNT);
    }

    // Counts that are missing, invalid or negative add nothing, so that they cannot make the weight negative
    private static long parseCount(String value)
    {
        if (value == null) {
            return 0;
        }
        try {
            return max(0, Integer.parseInt(value));
        }
        catch (NumberFormatException _) {
            return 0;
        }
    }

    // The reader identifies the catalog, since catalogs can resolve the same location to different file systems
    private record CacheKey(TableMetadataReader reader, SchemaTableName schemaTableName, String metadataLocation)
    {
        private CacheKey
        {
            requireNonNull(reader, "reader is null");
            requireNonNull(schemaTableName, "schemaTableName is null");
            requireNonNull(metadataLocation, "metadataLocation is null");
        }
    }

    private record CachedMetadata(Optional<TableMetadata> metadata, int weight)
    {
        // Records that the metadata at the location is not shared, and weighs nothing, as it keeps no metadata
        private static final CachedMetadata NOT_SHARED = new CachedMetadata(Optional.empty(), 0);

        private CachedMetadata
        {
            requireNonNull(metadata, "metadata is null");
        }
    }
}
