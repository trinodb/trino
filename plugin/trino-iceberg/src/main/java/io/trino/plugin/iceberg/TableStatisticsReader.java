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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.google.common.cache.CacheLoader;
import com.google.common.cache.Weigher;
import com.google.common.collect.AbstractSequentialIterator;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.primitives.Ints;
import com.google.common.util.concurrent.UncheckedExecutionException;
import com.google.inject.Inject;
import io.airlift.log.Logger;
import io.trino.cache.CacheStatsMBean;
import io.trino.cache.EvictableCacheBuilder;
import io.trino.cache.NonEvictableLoadingCache;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.statistics.ColumnStatistics;
import io.trino.spi.statistics.DoubleRange;
import io.trino.spi.statistics.Estimate;
import io.trino.spi.statistics.TableStatistics;
import io.trino.spi.type.FixedWidthType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeManager;
import io.trino.spi.type.VariantType;
import jakarta.annotation.Nullable;
import org.apache.iceberg.BlobMetadata;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.StatisticsFile;
import org.apache.iceberg.Table;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.ManifestEvaluator;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.types.Types;
import org.weakref.jmx.Managed;
import org.weakref.jmx.Nested;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Stream;

import static com.google.common.base.Throwables.throwIfUnchecked;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.collect.Iterables.getOnlyElement;
import static com.google.common.collect.Sets.difference;
import static com.google.common.collect.Streams.stream;
import static io.airlift.slice.SizeOf.estimatedSizeOf;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.cache.CacheUtils.uncheckedCacheGet;
import static io.trino.cache.SafeCaches.buildNonEvictableCache;
import static io.trino.plugin.base.util.ExecutorUtil.processWithAdditionalThreads;
import static io.trino.plugin.iceberg.ExpressionConverter.toIcebergExpression;
import static io.trino.plugin.iceberg.IcebergErrorCode.ICEBERG_INVALID_METADATA;
import static io.trino.plugin.iceberg.IcebergMetadataColumn.FILE_MODIFIED_TIME;
import static io.trino.plugin.iceberg.IcebergUtil.INLINE_MANIFEST_DECODE_THRESHOLD;
import static io.trino.plugin.iceberg.IcebergUtil.getPathDomain;
import static io.trino.plugin.iceberg.IcebergUtil.loadDataManifests;
import static io.trino.plugin.iceberg.NdvSketchAlgorithm.HLL;
import static io.trino.plugin.iceberg.NdvSketchAlgorithm.THETA;
import static io.trino.plugin.iceberg.TypeConverter.toTrinoType;
import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.lang.Long.parseLong;
import static java.util.Objects.requireNonNull;
import static java.util.Objects.requireNonNullElse;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.function.Function.identity;
import static java.util.stream.Collectors.groupingBy;
import static java.util.stream.Collectors.toUnmodifiableMap;
import static org.apache.iceberg.IcebergManifestUtils.liveEntries;

public final class TableStatisticsReader
{
    private static final Logger log = Logger.get(TableStatisticsReader.class);

    public static final String NDV_PROPERTY = "ndv";

    private static final long TABLE_STATISTICS_INSTANCE_SIZE = instanceSize(TableStatistics.class) + instanceSize(Estimate.class);
    private static final long COLUMN_STATISTICS_INSTANCE_SIZE = instanceSize(ColumnStatistics.class) + 4 * instanceSize(Estimate.class) + instanceSize(DoubleRange.class);

    private final TypeManager typeManager;
    private final ExecutorService icebergPlanningExecutor;
    private final Cache<CacheKey, TableStatistics> cache;

    @Inject
    public TableStatisticsReader(
            TypeManager typeManager,
            @ForIcebergPlanning ExecutorService icebergPlanningExecutor,
            IcebergConfig config)
    {
        this.typeManager = requireNonNull(typeManager, "typeManager is null");
        this.icebergPlanningExecutor = requireNonNull(icebergPlanningExecutor, "icebergPlanningExecutor is null");
        this.cache = EvictableCacheBuilder.newBuilder()
                .expireAfterWrite(config.getTableStatisticsCacheTtl().toMillis(), MILLISECONDS)
                .weigher((Weigher<CacheKey, TableStatistics>) (key, value) -> Ints.saturatedCast(key.retainedSizeInBytes() + retainedSizeInBytes(value)))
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

    /**
     * Returns statistics of {@code projectedColumns}. They are cached across queries for each
     * metadata file, snapshot and predicate: a metadata file is never rewritten, and every commit, including
     * one that only replaces the statistics files, writes a new one.
     */
    public TableStatistics getTableStatistics(
            IcebergTableHandle tableHandle,
            Set<IcebergColumnHandle> projectedColumns,
            Table icebergTable)
    {
        Optional<CacheKey> key = cacheKey(tableHandle, icebergTable);
        if (key.isEmpty()) {
            return loadTableStatistics(tableHandle, projectedColumns, icebergTable);
        }
        AtomicBoolean loaded = new AtomicBoolean();
        TableStatistics cached;
        try {
            cached = uncheckedCacheGet(cache, key.get(), () -> {
                loaded.set(true);
                return loadTableStatistics(tableHandle, projectedColumns, icebergTable);
            });
        }
        catch (UncheckedExecutionException e) {
            // Another query's load failed, for example because it was cancelled; that failure says nothing about this query
            if (!loaded.get() && !Thread.currentThread().isInterrupted()) {
                return loadTableStatistics(tableHandle, projectedColumns, icebergTable);
            }
            throwIfUnchecked(e.getCause());
            throw new TrinoException(GENERIC_INTERNAL_ERROR, "Error reading table statistics from cache", e.getCause());
        }
        if (loaded.get()) {
            return cached;
        }
        // Statistics of no rows without column statistics cover every column
        if (isNoRowsWithoutColumns(cached) || cached.getColumnStatistics().keySet().containsAll(projectedColumns)) {
            return withColumns(cached, projectedColumns);
        }
        Set<IcebergColumnHandle> missingColumns = ImmutableSet.copyOf(difference(projectedColumns, cached.getColumnStatistics().keySet()));
        TableStatistics merged = mergeColumnStatistics(cached, loadTableStatistics(tableHandle, missingColumns, icebergTable));
        cache.asMap().replace(key.get(), cached, merged);
        return withColumns(merged, projectedColumns);
    }

    private static boolean isNoRowsWithoutColumns(TableStatistics statistics)
    {
        return statistics.getColumnStatistics().isEmpty() && !statistics.getRowCount().isUnknown() && statistics.getRowCount().getValue() == 0;
    }

    /**
     * Restricts cached statistics, which hold the columns of every query that read them, to the requested columns,
     * so a query gets the same estimates regardless of what other queries cached. The statistics must cover
     * {@code columns}, or have no column statistics.
     */
    private static TableStatistics withColumns(TableStatistics statistics, Set<IcebergColumnHandle> columns)
    {
        Map<ColumnHandle, ColumnStatistics> columnStatistics = statistics.getColumnStatistics();
        if (columnStatistics.size() <= columns.size()) {
            return statistics;
        }
        ImmutableMap.Builder<ColumnHandle, ColumnStatistics> requested = ImmutableMap.builderWithExpectedSize(columns.size());
        for (IcebergColumnHandle column : columns) {
            requested.put(column, columnStatistics.get(column));
        }
        return new TableStatistics(statistics.getRowCount(), requested.buildOrThrow());
    }

    private static Optional<CacheKey> cacheKey(IcebergTableHandle tableHandle, Table icebergTable)
    {
        if (!(icebergTable instanceof HasTableOperations table)) {
            return Optional.empty();
        }
        // Metadata that was not read from a file has no stable identity to cache by
        String metadataLocation = table.operations().current().metadataFileLocation();
        if (metadataLocation == null) {
            return Optional.empty();
        }
        return Optional.of(new CacheKey(
                metadataLocation,
                tableHandle.getSnapshotId(),
                // Skip $file_modified_time in cache key as the statistics do not depend on it
                tableHandle.getEnforcedPredicate().filter((column, _) -> FILE_MODIFIED_TIME.getId() != column.getId()),
                tableHandle.getUnenforcedPredicate()));
    }

    static TableStatistics mergeColumnStatistics(@Nullable TableStatistics currentStats, TableStatistics newStats)
    {
        requireNonNull(newStats, "newStats is null");
        TableStatistics.Builder statisticsBuilder = TableStatistics.builder();
        if (currentStats != null) {
            currentStats.getColumnStatistics().forEach(statisticsBuilder::setColumnStatistics);
        }
        statisticsBuilder.setRowCount(newStats.getRowCount());
        newStats.getColumnStatistics().forEach(statisticsBuilder::setColumnStatistics);
        return statisticsBuilder.build();
    }

    private static long retainedSizeInBytes(TableStatistics statistics)
    {
        return TABLE_STATISTICS_INSTANCE_SIZE + estimatedSizeOf(
                statistics.getColumnStatistics(),
                column -> ((IcebergColumnHandle) column).getRetainedSizeInBytes(),
                _ -> COLUMN_STATISTICS_INSTANCE_SIZE);
    }

    private TableStatistics loadTableStatistics(
            IcebergTableHandle tableHandle,
            Set<IcebergColumnHandle> projectedColumns,
            Table icebergTable)
    {
        return makeTableStatistics(
                typeManager,
                icebergTable,
                tableHandle.getSnapshotId(),
                tableHandle.getEnforcedPredicate(),
                tableHandle.getUnenforcedPredicate(),
                projectedColumns,
                icebergPlanningExecutor);
    }

    @VisibleForTesting
    public static TableStatistics makeTableStatistics(
            TypeManager typeManager,
            Table icebergTable,
            OptionalLong snapshot,
            TupleDomain<IcebergColumnHandle> enforcedConstraint,
            TupleDomain<IcebergColumnHandle> unenforcedConstraint,
            Set<IcebergColumnHandle> projectedColumns,
            ExecutorService icebergPlanningExecutor)
    {
        if (snapshot.isEmpty()) {
            // No snapshot, so no data.
            return TableStatistics.builder()
                    .setRowCount(Estimate.of(0))
                    .build();
        }
        long snapshotId = snapshot.orElseThrow();

        // Including both enforced and unenforced constraint matches how Splits will eventually be generated and allows
        // us to provide more accurate estimates. Stats will be estimated again by FilterStatsCalculator based on the
        // unenforced constraint.
        TupleDomain<IcebergColumnHandle> effectivePredicate = enforcedConstraint.intersect(unenforcedConstraint);
        if (effectivePredicate.isNone()) {
            return TableStatistics.builder()
                    .setRowCount(Estimate.of(0))
                    .build();
        }

        // Metadata columns have no data file statistics, and partition field ids can equal data column ids
        Set<Integer> columnIds = projectedColumns.stream()
                .filter(column -> !column.isMetadataColumn())
                .map(IcebergColumnHandle::getId)
                .collect(toImmutableSet());

        PartitionFieldPredicate partitionFieldPredicate = PartitionFieldPredicate.fromPredicate(effectivePredicate);
        Domain pathDomain = getPathDomain(effectivePredicate);
        Expression filter = toIcebergExpression(effectivePredicate.filter((column, _) -> !column.isMetadataColumn()), icebergTable.schema());

        NonEvictableLoadingCache<Integer, ManifestEvaluator> manifestPartitionFilterEvaluators = buildNonEvictableCache(
                CacheBuilder.newBuilder().maximumSize(1000),
                CacheLoader.from(specId -> {
                    PartitionSpec partitionSpec = icebergTable.specs().get(specId);
                    return ManifestEvaluator.forRowFilter(filter, partitionSpec, true);
                }));
        // We only need to look at data files to estimate statistics
        List<ManifestFile> filteredManifests = loadDataManifests(icebergTable.snapshot(snapshotId), icebergTable.io())
                .stream()
                // remove any manifests that don't have any existing or added files
                .filter(manifest -> manifest.hasAddedFiles() || manifest.hasExistingFiles())
                // remove manifests that don't match the scan filter
                .filter(manifestFile -> {
                    ManifestEvaluator evaluator = manifestPartitionFilterEvaluators.getUnchecked(manifestFile.partitionSpecId());
                    return evaluator.eval(manifestFile);
                })
                .collect(toImmutableList());

        ImmutableList.Builder<Types.NestedField> columnsBuilder = ImmutableList.builder();
        ImmutableList.Builder<Type> columnTypesBuilder = ImmutableList.builder();
        for (Types.NestedField column : icebergTable.schema().columns()) {
            if (columnIds.contains(column.fieldId())) {
                columnsBuilder.add(column);
                columnTypesBuilder.add(toTrinoType(column.type(), typeManager));
            }
        }
        List<Types.NestedField> columns = columnsBuilder.build();
        List<Type> columnTypes = columnTypesBuilder.build();
        IcebergStatistics.Builder icebergStatisticsBuilder = new IcebergStatistics.Builder(columns, columnTypes, typeManager);

        // Decode small manifest sets inline to avoid bottlenecking small scans on resource contention in the shared planning pool
        if (filteredManifests.size() < INLINE_MANIFEST_DECODE_THRESHOLD) {
            for (ManifestFile manifestFile : filteredManifests) {
                collectManifestStatistics(icebergStatisticsBuilder, icebergTable, manifestFile, filter, columnIds, partitionFieldPredicate, pathDomain);
            }
        }
        else {
            // Aggregate each manifest into its own accumulator on the planning pool and merge it into the result
            // as soon as it is done. Data files are consumed on the thread that decodes them and partial results
            // are not retained after merging, so memory usage stays independent of the number of data files.
            List<Callable<Void>> tasks = filteredManifests.stream()
                    .map(manifestFile -> (Callable<Void>) () -> {
                        IcebergStatistics.Builder statisticsBuilder = new IcebergStatistics.Builder(columns, columnTypes, typeManager);
                        collectManifestStatistics(statisticsBuilder, icebergTable, manifestFile, filter, columnIds, partitionFieldPredicate, pathDomain);
                        synchronized (icebergStatisticsBuilder) {
                            icebergStatisticsBuilder.merge(statisticsBuilder);
                        }
                        return null;
                    })
                    .collect(toImmutableList());
            try {
                processWithAdditionalThreads(tasks, icebergPlanningExecutor);
            }
            catch (ExecutionException e) {
                throwIfUnchecked(e.getCause());
                throw new RuntimeException(e.getCause());
            }
        }

        IcebergStatistics summary = icebergStatisticsBuilder.build();

        if (summary.recordCount() == 0) {
            return TableStatistics.builder()
                    .setRowCount(Estimate.of(0))
                    .build();
        }

        Map<Integer, Long> ndvs = readNdvs(
                icebergTable,
                snapshotId,
                columnIds);

        Map<Integer, org.apache.iceberg.types.Type> idToType = columns.stream()
                .map(column -> Map.entry(column.fieldId(), column.type()))
                .collect(toUnmodifiableMap(Map.Entry::getKey, Map.Entry::getValue));

        ImmutableMap.Builder<ColumnHandle, ColumnStatistics> columnHandleBuilder = ImmutableMap.builder();
        double recordCount = summary.recordCount();
        for (IcebergColumnHandle columnHandle : projectedColumns) {
            if (columnHandle.isMetadataColumn()) {
                columnHandleBuilder.put(columnHandle, ColumnStatistics.empty());
                continue;
            }
            int fieldId = columnHandle.getId();
            ColumnStatistics.Builder columnBuilder = new ColumnStatistics.Builder();
            Long nullCount = summary.nullCounts().get(fieldId);
            if (nullCount != null) {
                columnBuilder.setNullsFraction(Estimate.of(nullCount / recordCount));
            }
            if (idToType.get(columnHandle.getId()) instanceof Types.FixedType fixedType) {
                // every value that is not null has the same size
                double nonNullCount = recordCount - requireNonNullElse(nullCount, 0L);
                columnBuilder.setDataSize(Estimate.of(fixedType.length() * nonNullCount));
            }
            // Only files written by Trino have the size of a variant, so the sum can be much smaller than the column
            else if (!(columnHandle.getType() instanceof VariantType)) {
                Long columnSize = summary.columnSizes().get(fieldId);
                if (columnSize != null) {
                    // columnSize is the size on disk and Trino column stats is size in memory.
                    // The relation between the two is type and data dependent.
                    // However, Trino currently does not use data size statistics for fixed-width types
                    // (it's not needed for them), so do not report it at all, to avoid reporting some bogus value.
                    if (!(columnHandle.getBaseType() instanceof FixedWidthType)) {
                        if (columnHandle.getBaseType() == VARCHAR) {
                            // Tested using item table from TPCDS benchmark
                            // compared column size of item_desc column stored inside files
                            // with length of values in that column reported by trino
                            columnSize = (long) (columnSize * 2.7);
                        }
                        else if (columnHandle.getBaseType() == VARBINARY) {
                            // Tested using VARBINARY columns with random, both in length and content, data
                            // compared column size stored inside parquet files with length of bytes written to it
                            // Data used for testing came from alpha numeric characters so it was not very real life like scenario
                            // In the future better heuristic could be used here
                            columnSize = (long) (columnSize * 1.4);
                        }
                        columnBuilder.setDataSize(Estimate.of(columnSize));
                    }
                }
            }
            Object min = summary.minValues().get(fieldId);
            Object max = summary.maxValues().get(fieldId);
            if (min != null && max != null) {
                // The values are typed by the current schema, unlike a time travel column handle
                columnBuilder.setRange(DoubleRange.from(toTrinoType(idToType.get(fieldId), typeManager), min, max));
            }
            columnBuilder.setDistinctValuesCount(
                    Optional.ofNullable(ndvs.get(fieldId))
                            .map(Estimate::of)
                            .orElseGet(Estimate::unknown));
            columnHandleBuilder.put(columnHandle, columnBuilder.build());
        }
        return new TableStatistics(Estimate.of(recordCount), columnHandleBuilder.buildOrThrow());
    }

    public static Map<Integer, Long> readNdvs(Table icebergTable, long snapshotId, Set<Integer> columnIds)
    {
        ImmutableMap.Builder<Integer, Long> ndvByColumnId = ImmutableMap.builder();

        Map<Integer, List<BlobMetadata>> ndvBlobsByFieldId = ndvBlobs(getLatestStatisticsFile(icebergTable, snapshotId), columnIds)
                .collect(groupingBy(blobMetadata -> getOnlyElement(blobMetadata.fields())));

        for (Entry<Integer, List<BlobMetadata>> entry : ndvBlobsByFieldId.entrySet()) {
            int fieldId = entry.getKey();
            BlobMetadata blobMetadata = preferredNdvBlob(icebergTable, fieldId, entry.getValue());
            String ndv = blobMetadata.properties().get(NDV_PROPERTY);
            if (ndv == null) {
                log.debug("Blob %s is missing %s property", blobMetadata.type(), NDV_PROPERTY);
            }
            else {
                ndvByColumnId.put(fieldId, parseLong(ndv));
            }
        }

        return ndvByColumnId.buildOrThrow();
    }

    /**
     * Returns the algorithm of the NDV sketches of {@code columnIds} in {@code statisticsFile}, or {@code configured}
     * if it holds none. Older versions copy unknown blobs forward, so a file can hold both algorithms; THETA takes precedence.
     */
    public static NdvSketchAlgorithm resolveNdvSketchAlgorithm(Optional<StatisticsFile> statisticsFile, Set<Integer> columnIds, NdvSketchAlgorithm configured)
    {
        Set<NdvSketchAlgorithm> algorithms = ndvBlobs(statisticsFile, columnIds)
                .map(blobMetadata -> NdvSketchAlgorithm.fromBlobType(blobMetadata.type()).orElseThrow())
                .collect(toImmutableSet());
        return preferredAlgorithm(algorithms).orElse(configured);
    }

    public static Set<Integer> columnsWithNdvSketch(Optional<StatisticsFile> statisticsFile, Set<Integer> columnIds, NdvSketchAlgorithm algorithm)
    {
        return ndvBlobs(statisticsFile, columnIds)
                .filter(blobMetadata -> blobMetadata.type().equals(algorithm.blobType()))
                .map(blobMetadata -> getOnlyElement(blobMetadata.fields()))
                .collect(toImmutableSet());
    }

    private static Stream<BlobMetadata> ndvBlobs(Optional<StatisticsFile> statisticsFile, Set<Integer> columnIds)
    {
        return statisticsFile.stream()
                .flatMap(file -> file.blobMetadata().stream())
                .filter(blobMetadata -> NdvSketchAlgorithm.fromBlobType(blobMetadata.type()).isPresent())
                .filter(blobMetadata -> blobMetadata.fields().size() == 1)
                .filter(blobMetadata -> columnIds.contains(getOnlyElement(blobMetadata.fields())));
    }

    private static BlobMetadata preferredNdvBlob(Table icebergTable, int fieldId, List<BlobMetadata> blobs)
    {
        Map<NdvSketchAlgorithm, BlobMetadata> blobsByAlgorithm = blobs.stream()
                .collect(toImmutableMap(
                        blobMetadata -> NdvSketchAlgorithm.fromBlobType(blobMetadata.type()).orElseThrow(),
                        identity(),
                        (blob1, _) -> {
                            throw new TrinoException(
                                    ICEBERG_INVALID_METADATA,
                                    "Table '%s' has duplicate %s blobs for field ID %s".formatted(icebergTable, blob1.type(), fieldId));
                        }));
        return blobsByAlgorithm.get(preferredAlgorithm(blobsByAlgorithm.keySet()).orElseThrow());
    }

    private static Optional<NdvSketchAlgorithm> preferredAlgorithm(Set<NdvSketchAlgorithm> algorithms)
    {
        if (algorithms.contains(THETA)) {
            return Optional.of(THETA);
        }
        if (algorithms.contains(HLL)) {
            return Optional.of(HLL);
        }
        return Optional.empty();
    }

    /**
     * Returns most recent statistics file for the given {@code snapshotId}
     */
    public static Optional<StatisticsFile> getLatestStatisticsFile(Table icebergTable, long snapshotId)
    {
        if (icebergTable.statisticsFiles().isEmpty()) {
            return Optional.empty();
        }

        Map<Long, StatisticsFile> statsFileBySnapshot = icebergTable.statisticsFiles().stream()
                .collect(toImmutableMap(
                        StatisticsFile::snapshotId,
                        identity(),
                        (file1, file2) -> {
                            throw new TrinoException(
                                    ICEBERG_INVALID_METADATA,
                                    "Table '%s' has duplicate statistics files '%s' and '%s' for snapshot ID %s"
                                            .formatted(icebergTable, file1.path(), file2.path(), file1.snapshotId()));
                        }));

        return stream(walkSnapshots(icebergTable, snapshotId))
                .map(statsFileBySnapshot::get)
                .filter(Objects::nonNull)
                .findFirst();
    }

    /**
     * Iterates over parent snapshot chain, starting at {@code startingSnapshotId} (inclusive).
     */
    private static Iterator<Long> walkSnapshots(Table icebergTable, long startingSnapshotId)
    {
        return new AbstractSequentialIterator<>(startingSnapshotId)
        {
            @Override
            protected Long computeNext(Long previous)
            {
                requireNonNull(previous, "previous is null");
                @Nullable
                Snapshot snapshot = icebergTable.snapshot(previous);
                if (snapshot == null) {
                    // Snapshot referenced by `previous` is expired from table history
                    return null;
                }
                // Returns null when the snapshot has no parent
                return snapshot.parentId();
            }
        };
    }

    private static void collectManifestStatistics(
            IcebergStatistics.Builder statisticsBuilder,
            Table icebergTable,
            ManifestFile manifestFile,
            Expression filter,
            Set<Integer> columnIds,
            PartitionFieldPredicate partitionFieldPredicate,
            Domain pathDomain)
    {
        try (CloseableIterable<DataFile> dataFiles = readManifest(icebergTable, manifestFile, filter, columnIds)) {
            for (DataFile dataFile : dataFiles) {
                PartitionSpec spec = icebergTable.specs().get(dataFile.specId());
                if (!partitionFieldPredicate.isAll() && !partitionFieldPredicate.matches(spec, dataFile.partition())) {
                    continue;
                }
                if (!pathDomain.isAll() && !pathDomain.includesNullableValue(utf8Slice(dataFile.location()))) {
                    continue;
                }

                // Filtering by $file_modified_time is skipped to avoid making filesystem calls on each matched data file
                statisticsBuilder.acceptDataFile(dataFile, spec);
            }
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static CloseableIterable<DataFile> readManifest(Table icebergTable, ManifestFile manifestFile, Expression filter, Set<Integer> columnIds)
    {
        return CloseableIterable.transform(
                liveEntries(
                        ManifestFiles.read(manifestFile, icebergTable.io(), icebergTable.specs())
                                .select(ImmutableSet.of(
                                        "partition",
                                        "file_path",
                                        "column_sizes",
                                        "value_counts",
                                        "null_value_counts",
                                        "nan_value_counts",
                                        "lower_bounds",
                                        "upper_bounds",
                                        "record_count"))
                                .filterRows(filter)),
                dataFile -> dataFile.copyWithStats(columnIds));
    }

    private record CacheKey(
            String metadataLocation,
            OptionalLong snapshotId,
            TupleDomain<IcebergColumnHandle> enforcedPredicate,
            TupleDomain<IcebergColumnHandle> unenforcedPredicate)
    {
        private static final int INSTANCE_SIZE = instanceSize(CacheKey.class);

        private CacheKey
        {
            requireNonNull(metadataLocation, "metadataLocation is null");
            requireNonNull(snapshotId, "snapshotId is null");
            requireNonNull(enforcedPredicate, "enforcedPredicate is null");
            requireNonNull(unenforcedPredicate, "unenforcedPredicate is null");
        }

        public long retainedSizeInBytes()
        {
            return INSTANCE_SIZE
                    + estimatedSizeOf(metadataLocation)
                    + enforcedPredicate.getRetainedSizeInBytes(IcebergColumnHandle::getRetainedSizeInBytes)
                    + unenforcedPredicate.getRetainedSizeInBytes(IcebergColumnHandle::getRetainedSizeInBytes);
        }
    }
}
