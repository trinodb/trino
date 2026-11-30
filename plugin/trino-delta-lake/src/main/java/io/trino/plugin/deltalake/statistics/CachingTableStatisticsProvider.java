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
package io.trino.plugin.deltalake.statistics;

import com.google.common.cache.Cache;
import com.google.common.cache.Weigher;
import com.google.common.collect.ImmutableSet;
import com.google.common.primitives.Ints;
import com.google.common.util.concurrent.UncheckedExecutionException;
import com.google.inject.Inject;
import io.airlift.slice.SizeOf;
import io.trino.cache.CacheStatsMBean;
import io.trino.cache.EvictableCacheBuilder;
import io.trino.plugin.deltalake.DeltaLakeColumnHandle;
import io.trino.plugin.deltalake.DeltaLakeConfig;
import io.trino.plugin.deltalake.DeltaLakeTableCredentials;
import io.trino.plugin.deltalake.DeltaLakeTableHandle;
import io.trino.plugin.deltalake.transactionlog.TableSnapshot;
import io.trino.plugin.deltalake.transactionlog.TransactionLogAccess;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.statistics.ColumnStatistics;
import io.trino.spi.statistics.DoubleRange;
import io.trino.spi.statistics.Estimate;
import io.trino.spi.statistics.TableStatistics;
import io.trino.spi.type.TypeManager;
import org.weakref.jmx.Managed;
import org.weakref.jmx.Nested;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.google.common.base.Throwables.throwIfUnchecked;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.airlift.slice.SizeOf.estimatedSizeOf;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.trino.cache.CacheUtils.invalidateAllIf;
import static io.trino.cache.CacheUtils.uncheckedCacheGet;
import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.MILLISECONDS;

public class CachingTableStatisticsProvider
{
    private static final long TABLE_STATISTICS_INSTANCE_SIZE = instanceSize(TableStatistics.class) + instanceSize(Estimate.class);
    private static final long COLUMN_STATISTICS_INSTANCE_SIZE = instanceSize(ColumnStatistics.class) + 4 * instanceSize(Estimate.class) + instanceSize(DoubleRange.class);

    private final FileBasedTableStatisticsProvider delegate;
    private final Cache<CacheKey, Entry> cache;

    @Inject
    public CachingTableStatisticsProvider(
            TypeManager typeManager,
            TransactionLogAccess transactionLogAccess,
            CachingExtendedStatisticsAccess statisticsAccess,
            DeltaLakeConfig config)
    {
        this.delegate = new FileBasedTableStatisticsProvider(typeManager, transactionLogAccess, statisticsAccess);
        this.cache = EvictableCacheBuilder.newBuilder()
                .expireAfterWrite(config.getTableStatisticsCacheTtl().toMillis(), MILLISECONDS)
                .weigher((Weigher<CacheKey, Entry>) (key, value) -> Ints.saturatedCast(key.retainedSizeInBytes() + value.retainedSizeInBytes()))
                .maximumWeight(config.getTableStatisticsCacheMaxRetainedSize().toBytes())
                .shareNothingWhenDisabled()
                .recordStats()
                .build();
    }

    @Managed
    @Nested
    public CacheStatsMBean getTableStatisticsCacheStats()
    {
        return new CacheStatsMBean(cache);
    }

    public TableStatistics getTableStatistics(ConnectorSession session, DeltaLakeTableHandle tableHandle, TableSnapshot tableSnapshot, Optional<DeltaLakeTableCredentials> tableCredentials)
    {
        return delegate.withExtendedStatistics(session, tableHandle, tableCredentials, getFileStatistics(session, tableHandle, tableSnapshot, tableCredentials));
    }

    private TableStatistics getFileStatistics(ConnectorSession session, DeltaLakeTableHandle tableHandle, TableSnapshot tableSnapshot, Optional<DeltaLakeTableCredentials> tableCredentials)
    {
        CacheKey key = new CacheKey(
                tableHandle.getSchemaTableName(),
                tableHandle.getLocation(),
                tableHandle.getMetadataEntry().getId(),
                tableSnapshot.getVersion(),
                tableHandle.getEnforcedPartitionConstraint(),
                tableHandle.getNonPartitionConstraint());
        Optional<Set<DeltaLakeColumnHandle>> requested = tableHandle.getProjectedColumns();
        try {
            Entry cached = cache.getIfPresent(key);
            if (cached != null && cached.covers(requested)) {
                return cached.statistics();
            }
            if (cached == null) {
                Entry loaded = uncheckedCacheGet(cache, key, () -> Entry.load(delegate, session, tableHandle, tableSnapshot, tableCredentials));
                if (loaded.covers(requested)) {
                    return loaded.statistics();
                }
                // joined another query's load for other columns, compute ours without caching
                return delegate.getFileStatistics(session, tableHandle, tableSnapshot, tableCredentials);
            }
            DeltaLakeTableHandle missingColumnsHandle = requested
                    .map(columns -> tableHandle.withProjectedColumns(ImmutableSet.<DeltaLakeColumnHandle>builder()
                            .addAll(columns.stream()
                                    .filter(column -> !cached.covers(column))
                                    .collect(toImmutableSet()))
                            // keep constrained columns so their checkpoint min/max still prune files
                            .addAll(tableHandle.getNonPartitionConstraint().getDomains().map(Map::keySet).orElse(ImmutableSet.of()))
                            .build()))
                    .orElse(tableHandle);
            cache.invalidate(key);
            Entry merged = uncheckedCacheGet(cache, key, () -> cached.merge(Entry.load(delegate, session, missingColumnsHandle, tableSnapshot, tableCredentials)));
            if (merged.covers(requested)) {
                return merged.statistics();
            }
            return delegate.getFileStatistics(session, tableHandle, tableSnapshot, tableCredentials);
        }
        catch (UncheckedExecutionException e) {
            throwIfUnchecked(e.getCause());
            throw new TrinoException(GENERIC_INTERNAL_ERROR, "Error reading table statistics from cache", e.getCause());
        }
    }

    public void flushCache()
    {
        cache.invalidateAll();
    }

    public void invalidateCache(SchemaTableName schemaTableName, Optional<String> tableLocation)
    {
        tableLocation.ifPresent(location -> invalidateAllIf(cache, key -> key.location().equals(location)));
        invalidateAllIf(cache, key -> key.schemaTableName().equals(schemaTableName));
    }

    // columnNames empty: statistics cover all columns (also used when row count is unknown).
    // Cached statistics may include more columns than requested.
    private record Entry(TableStatistics statistics, Optional<Set<String>> columnNames)
    {
        private static final int INSTANCE_SIZE = instanceSize(Entry.class);

        private Entry
        {
            requireNonNull(statistics, "statistics is null");
            requireNonNull(columnNames, "columnNames is null");
        }

        public static Entry load(FileBasedTableStatisticsProvider delegate, ConnectorSession session, DeltaLakeTableHandle tableHandle, TableSnapshot tableSnapshot, Optional<DeltaLakeTableCredentials> tableCredentials)
        {
            TableStatistics statistics = delegate.getFileStatistics(session, tableHandle, tableSnapshot, tableCredentials);
            if (statistics.getRowCount().isUnknown()) {
                return new Entry(statistics, Optional.empty());
            }
            return new Entry(statistics, tableHandle.getProjectedColumns().map(columns -> columns.stream()
                    .map(DeltaLakeColumnHandle::baseColumnName)
                    .collect(toImmutableSet())));
        }

        public boolean covers(DeltaLakeColumnHandle column)
        {
            return columnNames.map(names -> names.contains(column.baseColumnName())).orElse(true);
        }

        public boolean covers(Optional<Set<DeltaLakeColumnHandle>> requested)
        {
            if (columnNames.isEmpty()) {
                return true;
            }
            return requested.map(columns -> columns.stream().allMatch(this::covers)).orElse(false);
        }

        public Entry merge(Entry loaded)
        {
            if (loaded.columnNames().isEmpty()) {
                return loaded;
            }
            Map<ColumnHandle, ColumnStatistics> columnStatistics = new HashMap<>(statistics.getColumnStatistics());
            columnStatistics.putAll(loaded.statistics().getColumnStatistics());
            return new Entry(
                    new TableStatistics(loaded.statistics().getRowCount(), columnStatistics),
                    Optional.of(ImmutableSet.<String>builder()
                            .addAll(columnNames.orElseThrow())
                            .addAll(loaded.columnNames().orElseThrow())
                            .build()));
        }

        public long retainedSizeInBytes()
        {
            return INSTANCE_SIZE
                    + TABLE_STATISTICS_INSTANCE_SIZE
                    + estimatedSizeOf(
                    statistics.getColumnStatistics(),
                    column -> ((DeltaLakeColumnHandle) column).retainedSizeInBytes(),
                    _ -> COLUMN_STATISTICS_INSTANCE_SIZE)
                    + columnNames.map(names -> estimatedSizeOf(names, SizeOf::estimatedSizeOf)).orElse(0L);
        }
    }

    private record CacheKey(
            SchemaTableName schemaTableName,
            String location,
            String tableId,
            long version,
            TupleDomain<DeltaLakeColumnHandle> enforcedPartitionConstraint,
            TupleDomain<DeltaLakeColumnHandle> nonPartitionConstraint)
    {
        private static final int INSTANCE_SIZE = instanceSize(CacheKey.class);

        private CacheKey
        {
            requireNonNull(schemaTableName, "schemaTableName is null");
            requireNonNull(location, "location is null");
            requireNonNull(enforcedPartitionConstraint, "enforcedPartitionConstraint is null");
            requireNonNull(nonPartitionConstraint, "nonPartitionConstraint is null");
        }

        public long retainedSizeInBytes()
        {
            return INSTANCE_SIZE
                    + schemaTableName.getRetainedSizeInBytes()
                    + estimatedSizeOf(location)
                    + estimatedSizeOf(tableId)
                    + enforcedPartitionConstraint.getRetainedSizeInBytes(DeltaLakeColumnHandle::retainedSizeInBytes)
                    + nonPartitionConstraint.getRetainedSizeInBytes(DeltaLakeColumnHandle::retainedSizeInBytes);
        }
    }
}
