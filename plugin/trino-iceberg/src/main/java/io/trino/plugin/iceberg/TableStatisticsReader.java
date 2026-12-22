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
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.IcebergManifestUtils.FileEntryWithMetadata;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SchemaParser;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.StatisticsFile;
import org.apache.iceberg.Table;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.ManifestEvaluator;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.puffin.StandardBlobTypes;
import org.apache.iceberg.types.TypeUtil;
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
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.cache.SafeCaches.buildNonEvictableCache;
import static io.trino.plugin.base.util.ExecutorUtil.processWithAdditionalThreads;
import static io.trino.plugin.iceberg.ExpressionConverter.toIcebergExpression;
import static io.trino.plugin.iceberg.IcebergErrorCode.ICEBERG_INVALID_METADATA;
import static io.trino.plugin.iceberg.IcebergUtil.getPathDomain;
import static io.trino.plugin.iceberg.IcebergUtil.primitiveFieldTypes;
import static io.trino.plugin.iceberg.TypeConverter.toTrinoType;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.lang.Long.parseLong;
import static java.util.Objects.requireNonNull;
import static java.util.Objects.requireNonNullElse;
import static java.util.function.Function.identity;
import static java.util.stream.Collectors.toUnmodifiableMap;
import static org.apache.iceberg.IcebergManifestUtils.liveEntriesWithMetadata;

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
            Table icebergTable)
    {
        return makeTableStatistics(
                typeManager,
                icebergTable,
                SchemaParser.fromJson(tableHandle.getTableSchemaJson()),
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
            Schema schema,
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

        // Iceberg tracks column sizes only for primitive fields, so the size of a nested column (row, array, map)
        // is derived from the statistics of its leaf fields while reading manifests
        Map<Integer, Integer> parentIds = TypeUtil.indexParents(schema.asStruct());
        Map<Integer, List<LeafField>> nestedColumnLeaves = columnIds.stream()
                .map(schema::findField)
                .filter(Objects::nonNull)
                .filter(field -> field.type().isNestedType())
                // Writers record no size for variant fields, so a sum over the other leaves would underestimate the size
                .filter(field -> TypeUtil.find(field.type(), org.apache.iceberg.types.Type::isVariantType) == null)
                .collect(toImmutableMap(Types.NestedField::fieldId, field -> leafFields(field, schema, parentIds, typeManager)));
        Map<Long, Schema> writeSchemas = nestedColumnLeaves.isEmpty() ? ImmutableMap.of() : writeSchemas(icebergTable);

        PartitionFieldPredicate partitionFieldPredicate = PartitionFieldPredicate.fromPredicate(effectivePredicate);
        Domain pathDomain = getPathDomain(effectivePredicate);
        Expression filter = toIcebergExpression(effectivePredicate.filter((column, _) -> !column.isMetadataColumn()));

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

        ImmutableList.Builder<Types.NestedField> columnsBuilder = ImmutableList.builder();
        ImmutableList.Builder<Type> columnTypesBuilder = ImmutableList.builder();
        for (Types.NestedField column : schema.columns()) {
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
                collectManifestStatistics(icebergStatisticsBuilder, icebergTable, manifestFile, filter, columnIds, nestedColumnLeaves, writeSchemas, partitionFieldPredicate, pathDomain);
            }
        }
        else {
            // Aggregate each manifest into its own accumulator on the planning pool and merge it into the result
            // as soon as it is done. Data files are consumed on the thread that decodes them and partial results
            // are not retained after merging, so memory usage stays independent of the number of data files.
            List<Callable<Void>> tasks = filteredManifests.stream()
                    .map(manifestFile -> (Callable<Void>) () -> {
                        IcebergStatistics.Builder statisticsBuilder = new IcebergStatistics.Builder(columns, columnTypes, typeManager);
                        collectManifestStatistics(statisticsBuilder, icebergTable, manifestFile, filter, columnIds, nestedColumnLeaves, writeSchemas, partitionFieldPredicate, pathDomain);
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

        if (summary.fileCount() == 0) {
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
            Types.NestedField field = schema.findField(fieldId);
            if (field != null && field.type().isNestedType()) {
                // The size that ORC files record for a nested field itself does not cover its children
                Long nestedColumnSize = summary.nestedColumnSizes().get(fieldId);
                if (nestedColumnSize != null) {
                    columnBuilder.setDataSize(Estimate.of(nestedColumnSize));
                }
            }
            else if (idToType.get(columnHandle.getId()) instanceof Types.FixedType fixedType) {
                long columnSize = fixedType.length();
                columnBuilder.setDataSize(Estimate.of(columnSize));
            }
            else if (summary.columnSizes() != null) {
                Long columnSize = summary.columnSizes().get(fieldId);
                // Trino currently does not use data size statistics for fixed-width types
                // (it's not needed for them), so do not report it at all, to avoid reporting some bogus value.
                if (columnSize != null && !(columnHandle.getType() instanceof FixedWidthType)) {
                    columnBuilder.setDataSize(Estimate.of(inMemoryDataSize(columnHandle.getType(), columnSize)));
                }
            }
            Object min = summary.minValues().get(fieldId);
            Object max = summary.maxValues().get(fieldId);
            if (min != null && max != null) {
                columnBuilder.setRange(DoubleRange.from(columnHandle.getType(), min, max));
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

    private static void collectManifestStatistics(
            IcebergStatistics.Builder statisticsBuilder,
            Table icebergTable,
            ManifestFile manifestFile,
            Expression filter,
            Set<Integer> columnIds,
            Map<Integer, List<LeafField>> nestedColumnLeaves,
            Map<Long, Schema> writeSchemas,
            PartitionFieldPredicate partitionFieldPredicate,
            Domain pathDomain)
    {
        try (CloseableIterable<FileEntryWithMetadata> entries = readManifest(icebergTable, manifestFile, filter)) {
            for (FileEntryWithMetadata entry : entries) {
                DataFile dataFile = (DataFile) entry.file();
                PartitionSpec spec = icebergTable.specs().get(dataFile.specId());
                if (!partitionFieldPredicate.isAll() && !partitionFieldPredicate.matches(spec, dataFile.partition())) {
                    continue;
                }
                if (!pathDomain.isAll() && !pathDomain.includesNullableValue(utf8Slice(dataFile.location()))) {
                    continue;
                }

                // Filtering by $file_modified_time is skipped to avoid making filesystem calls on each matched data file
                statisticsBuilder.acceptDataFile(dataFile.copyWithStats(columnIds), spec);
                // Only the sizes of nested columns are kept, not the statistics of their leaf fields
                // The schema of the snapshot that added the file shows which leaf fields existed when it was written
                Optional<Schema> writeSchema = Optional.ofNullable(writeSchemas.get(entry.snapshotId()));
                nestedColumnLeaves.forEach((fieldId, leaves) -> statisticsBuilder.acceptNestedColumnSize(fieldId, nestedColumnSize(dataFile, writeSchema, leaves)));
            }
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static CloseableIterable<FileEntryWithMetadata> readManifest(Table icebergTable, ManifestFile manifestFile, Expression filter)
    {
        return liveEntriesWithMetadata(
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
                        .filterRows(filter));
    }

    private static Map<Long, Schema> writeSchemas(Table icebergTable)
    {
        Map<Integer, Schema> schemas = icebergTable.schemas();
        ImmutableMap.Builder<Long, Schema> writeSchemas = ImmutableMap.builder();
        for (Snapshot snapshot : icebergTable.snapshots()) {
            Integer schemaId = snapshot.schemaId();
            if (schemaId != null && schemas.containsKey(schemaId)) {
                writeSchemas.put(snapshot.snapshotId(), schemas.get(schemaId));
            }
        }
        return writeSchemas.buildOrThrow();
    }

    private static OptionalLong nestedColumnSize(ContentFile<?> dataFile, Optional<Schema> writeSchema, List<LeafField> leaves)
    {
        Map<Integer, Long> columnSizes = dataFile.columnSizes();
        if (columnSizes == null) {
            // Some file formats (e.g. ORC) do not report column sizes, and a sum over the other files would cover only part of the data
            return OptionalLong.empty();
        }
        Map<Integer, Long> valueCounts = requireNonNullElse(dataFile.valueCounts(), ImmutableMap.of());
        Map<Integer, Long> nullCounts = requireNonNullElse(dataFile.nullValueCounts(), ImmutableMap.of());
        long size = 0;
        for (LeafField leaf : leaves) {
            Long leafValueCount = valueCounts.get(leaf.fieldId());
            Long leafColumnSize = columnSizes.get(leaf.fieldId());
            if (leafValueCount == null) {
                if (leafColumnSize != null && leaf.inListOrMap()) {
                    // Iceberg's Parquet writer records no value counts for fields in lists and maps
                    size += inMemoryDataSize(leaf.type(), leafColumnSize);
                }
                else if (writeSchema.isEmpty() || writeSchema.get().findField(leaf.fieldId()) != null) {
                    // The writer recorded no value count for a leaf that existed when the file was written
                    return OptionalLong.empty();
                }
                // Otherwise the leaf was added after the file was written, and the file has no data for it
                continue;
            }
            long valueCount = leafValueCount;
            long nullCount = nullCounts.getOrDefault(leaf.fieldId(), 0L);
            if (leaf.inListOrMap()) {
                // Parquet also counts a null value for each null or empty list and map, which has no entry in memory
                long emptyCount = Math.min(nullCount, dataFile.recordCount());
                valueCount -= emptyCount;
                nullCount -= emptyCount;
            }
            // Each value of a field in a row, array or map block has a null flag, and an offset for a variable width type
            if (leaf.icebergType() instanceof Types.FixedType fixedType) {
                size += valueCount * (1 + Integer.BYTES) + (valueCount - nullCount) * fixedType.length();
            }
            else if (leaf.type() instanceof FixedWidthType fixedWidthType) {
                size += valueCount * (1 + fixedWidthType.getFixedSize());
            }
            else {
                size += valueCount * (1 + Integer.BYTES) + inMemoryDataSize(leaf.type(), requireNonNullElse(leafColumnSize, 0L));
            }
        }
        return OptionalLong.of(size);
    }

    /**
     * Converts the size on disk of a variable width column to the size in memory used by Trino column statistics.
     * The relation between the two is type and data dependent.
     */
    private static long inMemoryDataSize(Type type, long columnSize)
    {
        if (type == VARCHAR) {
            // Tested using item table from TPCDS benchmark
            // compared column size of item_desc column stored inside files
            // with length of values in that column reported by trino
            return (long) (columnSize * 2.7);
        }
        if (type == VARBINARY) {
            // Tested using VARBINARY columns with random, both in length and content, data
            // compared column size stored inside parquet files with length of bytes written to it
            // Data used for testing came from alpha numeric characters so it was not very real life like scenario
            // In the future better heuristic could be used here
            return (long) (columnSize * 1.4);
        }
        return columnSize;
    }

    private static List<LeafField> leafFields(
            Types.NestedField nestedField,
            Schema schema,
            Map<Integer, Integer> parentIds,
            TypeManager typeManager)
    {
        return primitiveFieldTypes(nestedField)
                .map(entry -> new LeafField(
                        entry.getKey(),
                        entry.getValue(),
                        toTrinoType(entry.getValue(), typeManager),
                        isInListOrMap(entry.getKey(), schema, parentIds)))
                .collect(toImmutableList());
    }

    private static boolean isInListOrMap(int fieldId, Schema schema, Map<Integer, Integer> parentIds)
    {
        for (Integer parentId = parentIds.get(fieldId); parentId != null; parentId = parentIds.get(parentId)) {
            org.apache.iceberg.types.Type parentType = schema.findType(parentId);
            if (parentType.isListType() || parentType.isMapType()) {
                return true;
            }
        }
        return false;
    }

    private record LeafField(int fieldId, org.apache.iceberg.types.Type icebergType, Type type, boolean inListOrMap)
    {
        private LeafField
        {
            requireNonNull(icebergType, "icebergType is null");
            requireNonNull(type, "type is null");
        }
    }
}
