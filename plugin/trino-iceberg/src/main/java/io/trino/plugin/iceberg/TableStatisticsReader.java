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
import com.google.common.cache.CacheBuilder;
import com.google.common.cache.CacheLoader;
import com.google.common.collect.AbstractSequentialIterator;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.inject.Inject;
import io.airlift.log.Logger;
import io.airlift.units.DataSize;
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
import jakarta.annotation.Nullable;
import org.apache.iceberg.BlobMetadata;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.StatisticsFile;
import org.apache.iceberg.Table;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.expressions.ManifestEvaluator;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.puffin.StandardBlobTypes;
import org.apache.iceberg.types.Types;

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

import static com.google.common.base.Throwables.throwIfUnchecked;
import static com.google.common.base.Verify.verifyNotNull;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.collect.Iterables.getOnlyElement;
import static com.google.common.collect.Streams.stream;
import static com.google.common.hash.Hashing.murmur3_128;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.cache.SafeCaches.buildNonEvictableCache;
import static io.trino.plugin.base.util.ExecutorUtil.processWithAdditionalThreads;
import static io.trino.plugin.iceberg.ExpressionConverter.toIcebergExpression;
import static io.trino.plugin.iceberg.IcebergErrorCode.ICEBERG_INVALID_METADATA;
import static io.trino.plugin.iceberg.IcebergUtil.getPathDomain;
import static io.trino.plugin.iceberg.TypeConverter.toTrinoType;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.lang.Long.parseLong;
import static java.lang.Math.max;
import static java.util.Comparator.comparingLong;
import static java.util.Objects.requireNonNull;
import static java.util.Objects.requireNonNullElse;
import static java.util.function.Function.identity;
import static java.util.stream.Collectors.partitioningBy;
import static java.util.stream.Collectors.toUnmodifiableMap;
import static org.apache.iceberg.IcebergManifestUtils.liveEntries;
import static org.apache.iceberg.expressions.Expressions.alwaysFalse;

public final class TableStatisticsReader
{
    private static final Logger log = Logger.get(TableStatisticsReader.class);

    public static final String APACHE_DATASKETCHES_THETA_V1_NDV_PROPERTY = "ndv";

    @VisibleForTesting
    static final int INLINE_MANIFEST_DECODE_THRESHOLD = 4;

    private final TypeManager typeManager;
    private final ExecutorService icebergPlanningExecutor;

    @Inject
    public TableStatisticsReader(
            TypeManager typeManager,
            @ForIcebergPlanning ExecutorService icebergPlanningExecutor)
    {
        this.typeManager = requireNonNull(typeManager, "typeManager is null");
        this.icebergPlanningExecutor = requireNonNull(icebergPlanningExecutor, "icebergPlanningExecutor is null");
    }

    public TableStatistics getTableStatistics(
            IcebergTableHandle tableHandle,
            Set<IcebergColumnHandle> projectedColumns,
            Table icebergTable,
            DataSize maxTotalManifestSize)
    {
        return makeTableStatistics(
                typeManager,
                icebergTable,
                tableHandle.getSnapshotId(),
                tableHandle.getEnforcedPredicate(),
                tableHandle.getUnenforcedPredicate(),
                projectedColumns,
                icebergPlanningExecutor,
                maxTotalManifestSize);
    }

    @VisibleForTesting
    public static TableStatistics makeTableStatistics(
            TypeManager typeManager,
            Table icebergTable,
            OptionalLong snapshot,
            TupleDomain<IcebergColumnHandle> enforcedConstraint,
            TupleDomain<IcebergColumnHandle> unenforcedConstraint,
            Set<IcebergColumnHandle> projectedColumns,
            ExecutorService icebergPlanningExecutor,
            DataSize maxTotalManifestSize)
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
        List<ManifestFile> filteredManifests = icebergTable.snapshot(snapshotId)
                // We only need to look at data files to estimate statistics
                .dataManifests(icebergTable.io())
                .stream()
                // remove any manifests that don't have any existing or added files
                .filter(manifest -> manifest.hasAddedFiles() || manifest.hasExistingFiles())
                // remove manifests that don't match the scan filter
                .filter(manifestFile -> {
                    ManifestEvaluator evaluator = manifestPartitionFilterEvaluators.getUnchecked(manifestFile.partitionSpecId());
                    return evaluator.eval(manifestFile);
                })
                .collect(toImmutableList());

        // Decoding cost scales with manifest size, which the manifest list records
        long totalManifestSizeInBytes = filteredManifests.stream()
                .mapToLong(ManifestFile::length)
                .sum();
        ManifestSample manifestSample = new ManifestSample(filteredManifests, 0, 1);
        // Unpartitioned manifests are rarely large. Sampling relies on the manifest list row counts.
        if (filteredManifests.stream().anyMatch(manifest -> icebergTable.specs().get(manifest.partitionSpecId()).isPartitioned())
                && totalManifestSizeInBytes > maxTotalManifestSize.toBytes()
                && filteredManifests.stream().allMatch(manifest -> manifest.addedRowsCount() != null && manifest.existingRowsCount() != null)) {
            manifestSample = sampleManifests(
                    icebergTable,
                    filteredManifests,
                    effectivePredicate,
                    partitionFieldPredicate.isAll() && pathDomain.isAll(),
                    maxTotalManifestSize.toBytes());
        }
        List<ManifestFile> manifestsToDecode = manifestSample.manifests();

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
        if (manifestsToDecode.size() < INLINE_MANIFEST_DECODE_THRESHOLD) {
            for (ManifestFile manifestFile : manifestsToDecode) {
                collectManifestStatistics(icebergStatisticsBuilder, icebergTable, manifestFile, filter, columnIds, partitionFieldPredicate, pathDomain);
            }
        }
        else {
            // Aggregate each manifest into its own accumulator on the planning pool and merge it into the result
            // as soon as it is done. Data files are consumed on the thread that decodes them and partial results
            // are not retained after merging, so memory usage stays independent of the number of data files.
            List<Callable<Void>> tasks = manifestsToDecode.stream()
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
        // Decoded rows scaled up to all straddling manifests, plus the rows of skipped manifests
        double recordCount = manifestSample.skippedRowCount() + (summary.recordCount() * manifestSample.straddlingScale());

        if (summary.recordCount() == 0) {
            if (manifestSample.straddlingScale() > 1 && manifestSample.skippedRowCount() == 0) {
                // Nothing matched in the sample, so there is nothing to extrapolate from
                return TableStatistics.empty();
            }
            return TableStatistics.builder()
                    .setRowCount(Estimate.of(recordCount))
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
        double decodedRecordCount = summary.recordCount();
        double sampleScale = recordCount / decodedRecordCount;
        for (IcebergColumnHandle columnHandle : projectedColumns) {
            if (columnHandle.isMetadataColumn()) {
                columnHandleBuilder.put(columnHandle, ColumnStatistics.empty());
                continue;
            }
            int fieldId = columnHandle.getId();
            ColumnStatistics.Builder columnBuilder = new ColumnStatistics.Builder();
            Long nullCount = summary.nullCounts().get(fieldId);
            if (nullCount != null) {
                columnBuilder.setNullsFraction(Estimate.of(nullCount / decodedRecordCount));
            }
            if (idToType.get(columnHandle.getId()) instanceof Types.FixedType fixedType) {
                // every value that is not null has the same size
                double nonNullCount = decodedRecordCount - requireNonNullElse(nullCount, 0L);
                columnBuilder.setDataSize(Estimate.of(fixedType.length() * nonNullCount * sampleScale));
            }
            else if (summary.columnSizes() != null) {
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
                        // Column sizes cover only the decoded data files
                        columnBuilder.setDataSize(Estimate.of(columnSize * sampleScale));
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

        getLatestStatisticsFile(icebergTable, snapshotId).ifPresent(statisticsFile -> {
            Map<Integer, BlobMetadata> thetaBlobsByFieldId = statisticsFile.blobMetadata().stream()
                    .filter(blobMetadata -> blobMetadata.type().equals(StandardBlobTypes.APACHE_DATASKETCHES_THETA_V1))
                    .filter(blobMetadata -> blobMetadata.fields().size() == 1)
                    .filter(blobMetadata -> columnIds.contains(getOnlyElement(blobMetadata.fields())))
                    // Fail loud upon duplicates (there must be none)
                    .collect(toImmutableMap(blobMetadata -> getOnlyElement(blobMetadata.fields()), identity()));

            for (Entry<Integer, BlobMetadata> entry : thetaBlobsByFieldId.entrySet()) {
                int fieldId = entry.getKey();
                BlobMetadata blobMetadata = entry.getValue();
                String ndv = blobMetadata.properties().get(APACHE_DATASKETCHES_THETA_V1_NDV_PROPERTY);
                if (ndv == null) {
                    log.debug("Blob %s is missing %s property", blobMetadata.type(), APACHE_DATASKETCHES_THETA_V1_NDV_PROPERTY);
                }
                else {
                    ndvByColumnId.put(fieldId, parseLong(ndv));
                }
            }
        });

        return ndvByColumnId.buildOrThrow();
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
                if (snapshot.parentId() == null) {
                    // Snapshot referenced by `previous` had no parent.
                    return null;
                }
                return verifyNotNull(snapshot.parentId(), "snapshot.parentId()");
            }
        };
    }

    /**
     * @param skippedRowCount rows in manifests inside the filter that are not decoded
     * @param straddlingScale ratio of rows in all manifests straddling the filter to rows in the decoded ones
     */
    private record ManifestSample(List<ManifestFile> manifests, long skippedRowCount, double straddlingScale) {}

    /**
     * Samples manifests up to the limit. Manifests straddling the filter are sampled first, as their
     * matching row count is known only by decoding them.
     */
    private static ManifestSample sampleManifests(
            Table icebergTable,
            List<ManifestFile> filteredManifests,
            TupleDomain<IcebergColumnHandle> effectivePredicate,
            boolean partitionBoundsSufficient,
            long maxTotalManifestSizeInBytes)
    {
        // Manifests that cannot contain rows outside the filter are inside it
        Expression outsideFilter = effectivePredicate.getDomains().orElseThrow().entrySet().stream()
                .filter(entry -> !entry.getKey().isMetadataColumn())
                .map(entry -> toIcebergExpression(TupleDomain.withColumnDomains(ImmutableMap.of(entry.getKey(), entry.getValue().complement())), icebergTable.schema()))
                .reduce(alwaysFalse(), Expressions::or);
        Map<Integer, ManifestEvaluator> outsideFilterEvaluators = icebergTable.specs().values().stream()
                .collect(toImmutableMap(PartitionSpec::specId, spec -> ManifestEvaluator.forRowFilter(outsideFilter, spec, true)));
        Map<Boolean, List<ManifestFile>> manifestsByInside = filteredManifests.stream()
                // Order by path hash, so that the sample is stable and spread across commits
                .sorted(comparingLong(manifestFile -> murmur3_128().hashUnencodedChars(manifestFile.path()).asLong()))
                // Partition bounds cannot answer $partition and $path filters
                .collect(partitioningBy(manifestFile -> partitionBoundsSufficient && !outsideFilterEvaluators.get(manifestFile.partitionSpecId()).eval(manifestFile)));

        // Always decode at least one manifest
        long budgetInBytes = max(maxTotalManifestSizeInBytes, 1);
        ImmutableList.Builder<ManifestFile> manifests = ImmutableList.builder();
        long selectedSizeInBytes = 0;
        long straddlingRowCount = 0;
        long decodedStraddlingRowCount = 0;
        for (ManifestFile manifestFile : manifestsByInside.get(false)) {
            long rowCount = manifestFile.addedRowsCount() + manifestFile.existingRowsCount();
            straddlingRowCount += rowCount;
            if (selectedSizeInBytes < budgetInBytes) {
                manifests.add(manifestFile);
                selectedSizeInBytes += manifestFile.length();
                decodedStraddlingRowCount += rowCount;
            }
        }
        long skippedRowCount = 0;
        for (ManifestFile manifestFile : manifestsByInside.get(true)) {
            if (selectedSizeInBytes < budgetInBytes) {
                manifests.add(manifestFile);
                selectedSizeInBytes += manifestFile.length();
            }
            else {
                skippedRowCount += manifestFile.addedRowsCount() + manifestFile.existingRowsCount();
            }
        }
        double straddlingScale = 1;
        if (decodedStraddlingRowCount > 0) {
            straddlingScale = (double) straddlingRowCount / decodedStraddlingRowCount;
        }
        return new ManifestSample(manifests.build(), skippedRowCount, straddlingScale);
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
}
