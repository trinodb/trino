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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Ticker;
import com.google.common.cache.Cache;
import com.google.common.util.concurrent.UncheckedExecutionException;
import com.google.inject.Inject;
import io.trino.cache.EvictableCacheBuilder;
import io.trino.plugin.base.configuration.HeapSizeParser;
import io.trino.plugin.iceberg.IcebergConfig;
import io.trino.spi.connector.SchemaTableName;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.StatisticsFile;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.io.FileIO;

import java.time.Duration;
import java.util.Map;
import java.util.Optional;

import static com.google.common.base.Throwables.throwIfUnchecked;
import static io.trino.cache.CacheUtils.invalidateAllIf;
import static io.trino.cache.CacheUtils.uncheckedCacheGet;
import static java.lang.Math.min;
import static java.util.Objects.requireNonNull;
import static org.apache.iceberg.SnapshotSummary.CREATED_MANIFESTS_COUNT;
import static org.apache.iceberg.SnapshotSummary.KEPT_MANIFESTS_COUNT;

/**
 * Reads table metadata files of a catalog. Unless {@code iceberg.metadata-cache.enabled} is false, queries that
 * read the same metadata file of a table share one parsed copy. The copies are kept in a cache that all catalogs
 * of this plugin share, so its memory budget is per server rather than per catalog.
 */
public final class TableMetadataReader
{
    private static final long SHARED_CACHE_MAX_SIZE = HeapSizeParser.DEFAULT.parse("5%").toBytes();
    // Like fs.memory-cache.ttl, bounds how long a metadata file rewritten in place can be served from the cache
    private static final Duration EXPIRE_AFTER_WRITE = Duration.ofHours(1);
    // A version that new queries no longer read, such as one replaced by a commit, does not stay cached
    private static final Duration EXPIRE_AFTER_ACCESS = Duration.ofMinutes(5);

    // Retained sizes measured with a class histogram of live objects: a snapshot with a typical summary keeps
    // about 2 KB, and each field of a schema about 100 bytes. Once a query plans the table, the current snapshot
    // also keeps about 540 bytes for each manifest in its manifest list, and the current schema about 120 bytes
    // for each field in the indexes it builds on first use. The base covers properties, partition specs, sort
    // orders and the metadata log. Statistics can outweigh snapshots: a statistics file keeps about 240 bytes, and
    // each blob it lists, such as the NDV sketch of one column, about 200 bytes. A partition statistics file keeps
    // about 200 bytes.
    private static final long BASE_RETAINED_BYTES = 20 * 1024;
    private static final long SNAPSHOT_RETAINED_BYTES = 2 * 1024;
    private static final long FIELD_RETAINED_BYTES = 100;
    private static final long INDEXED_FIELD_RETAINED_BYTES = 120;
    private static final long MANIFEST_RETAINED_BYTES = 540;
    private static final long STATISTICS_FILE_RETAINED_BYTES = 240;
    private static final long BLOB_RETAINED_BYTES = 200;
    private static final long PARTITION_STATISTICS_FILE_RETAINED_BYTES = 200;

    private static final Cache<CacheKey, TableMetadata> SHARED_CACHE = createCache(SHARED_CACHE_MAX_SIZE, Ticker.systemTicker());

    private final Optional<Cache<CacheKey, TableMetadata>> cache;

    @Inject
    public TableMetadataReader(IcebergConfig config)
    {
        this(config.isMetadataCacheEnabled() ? Optional.of(SHARED_CACHE) : Optional.empty());
    }

    @VisibleForTesting
    TableMetadataReader(long maxRetainedBytes, Ticker ticker)
    {
        this(Optional.of(createCache(maxRetainedBytes, ticker)));
    }

    private TableMetadataReader(Optional<Cache<CacheKey, TableMetadata>> cache)
    {
        this.cache = requireNonNull(cache, "cache is null");
    }

    public static TableMetadataReader uncached()
    {
        return new TableMetadataReader(Optional.empty());
    }

    public TableMetadata read(SchemaTableName table, FileIO fileIo, String metadataLocation)
    {
        if (cache.isEmpty()) {
            return TableMetadataParser.read(fileIo, metadataLocation);
        }
        try {
            return uncheckedCacheGet(cache.get(), new CacheKey(this, table, metadataLocation), () -> TableMetadataParser.read(fileIo, metadataLocation));
        }
        catch (UncheckedExecutionException e) {
            throwIfUnchecked(e.getCause());
            throw e;
        }
    }

    /**
     * Drops the metadata cached for the table, as a dropped or unregistered table can later be registered again
     * with different content at a metadata location it used before.
     */
    public void invalidate(SchemaTableName table)
    {
        cache.ifPresent(cache -> invalidateAllIf(cache, key -> key.reader() == this && key.table().equals(table)));
    }

    private static Cache<CacheKey, TableMetadata> createCache(long maxRetainedBytes, Ticker ticker)
    {
        return EvictableCacheBuilder.newBuilder()
                .ticker(ticker)
                .maximumWeight(maxRetainedBytes)
                .<CacheKey, TableMetadata>weigher((_, metadata) -> estimatedRetainedBytes(metadata))
                .expireAfterWrite(EXPIRE_AFTER_WRITE)
                .expireAfterAccess(EXPIRE_AFTER_ACCESS)
                .build();
    }

    @VisibleForTesting
    static int estimatedRetainedBytes(TableMetadata metadata)
    {
        long bytes = BASE_RETAINED_BYTES + SNAPSHOT_RETAINED_BYTES * metadata.snapshots().size();
        for (Schema schema : metadata.schemas()) {
            bytes += FIELD_RETAINED_BYTES * schema.highestFieldId();
        }
        bytes += INDEXED_FIELD_RETAINED_BYTES * metadata.schema().highestFieldId();
        for (StatisticsFile statisticsFile : metadata.statisticsFiles()) {
            bytes += STATISTICS_FILE_RETAINED_BYTES + BLOB_RETAINED_BYTES * statisticsFile.blobMetadata().size();
        }
        bytes += PARTITION_STATISTICS_FILE_RETAINED_BYTES * metadata.partitionStatisticsFiles().size();
        Snapshot currentSnapshot = metadata.currentSnapshot();
        if (currentSnapshot != null && currentSnapshot.summary() != null) {
            // The Iceberg Java library writes these counts. Without them, the manifest list is not counted.
            Map<String, String> summary = currentSnapshot.summary();
            bytes += MANIFEST_RETAINED_BYTES * (parseCount(summary.get(CREATED_MANIFESTS_COUNT)) + parseCount(summary.get(KEPT_MANIFESTS_COUNT)));
        }
        return (int) min(Integer.MAX_VALUE, bytes);
    }

    private static long parseCount(String value)
    {
        if (value == null) {
            return 0;
        }
        try {
            return Long.parseLong(value);
        }
        catch (NumberFormatException _) {
            return 0;
        }
    }

    // The reader identifies the catalog, since catalogs can resolve the same location to different file systems
    private record CacheKey(TableMetadataReader reader, SchemaTableName table, String metadataLocation)
    {
        private CacheKey
        {
            requireNonNull(reader, "reader is null");
            requireNonNull(table, "table is null");
            requireNonNull(metadataLocation, "metadataLocation is null");
        }
    }
}
