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
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.airlift.log.Logger;
import io.trino.plugin.iceberg.IcebergUtil.SnapshotManifests;
import io.trino.spi.connector.AggregateFunction;
import io.trino.spi.connector.AggregationApplicationResult;
import io.trino.spi.connector.Assignment;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.expression.ConnectorExpression;
import io.trino.spi.expression.Variable;
import io.trino.spi.predicate.TupleDomain;
import jakarta.annotation.Nullable;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SchemaParser;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableScan;
import org.apache.iceberg.expressions.Expression.Operation;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.types.Comparators;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types.NestedField;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.function.Function;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.plugin.iceberg.ColumnIdentity.primitiveColumnIdentity;
import static io.trino.plugin.iceberg.ExpressionConverter.toIcebergExpression;
import static io.trino.plugin.iceberg.IcebergUtil.getIdentityPartitions;
import static io.trino.plugin.iceberg.IcebergUtil.getPartitionKeys;
import static io.trino.plugin.iceberg.IcebergUtil.loadManifests;
import static io.trino.plugin.iceberg.IcebergUtil.scanPlanningExecutor;
import static io.trino.plugin.iceberg.TableType.DATA;
import static io.trino.spi.type.BigintType.BIGINT;
import static java.lang.Double.isNaN;
import static java.lang.Math.addExact;
import static java.util.Objects.requireNonNull;
import static org.apache.iceberg.FileFormat.PARQUET;
import static org.apache.iceberg.types.Conversions.fromByteBuffer;
import static org.apache.iceberg.types.Type.TypeID.DOUBLE;
import static org.apache.iceberg.types.Type.TypeID.FLOAT;
import static org.apache.iceberg.util.SnapshotUtil.schemaFor;

/**
 * Answers {@code count(*)}, {@code count(column)}, {@code min(column)} and {@code max(column)}, globally or grouped by
 * identity partition columns, from the file metrics in the table manifests. An unfiltered {@code count(*)} is answered
 * from the row counts in the manifest list without reading the manifests, when no delete files are live.
 * <p>
 * The answer must equal what reading the data files would produce, so the pushdown is refused whenever any matching
 * file has delete files, a filter is not fully decided by the partition values, or a metric the answer needs is
 * missing or may be inexact.
 */
final class IcebergMetadataAggregation
{
    private static final Logger log = Logger.get(IcebergMetadataAggregation.class);

    // Bounds the rows carried to the page source
    static final int MAX_GROUPS = 1000;
    // Bounds the size of those rows, which long partition values or many aggregates can make large
    static final int MAX_RESULT_CHARACTERS = 1_000_000;

    // Iceberg field ids are positive, and Trino's own hidden columns count up from Integer.MIN_VALUE
    private static final int FIRST_AGGREGATE_COLUMN_ID = Integer.MIN_VALUE + 1_000_000;

    private IcebergMetadataAggregation() {}

    /**
     * Evaluates the aggregation, or returns the outcome cached in {@code evaluationCache} by an earlier optimizer pass.
     * The cache holds refusals too, as an empty result, so a declined pushdown reads the manifests only once.
     */
    public static Optional<AggregationApplicationResult<ConnectorTableHandle>> applyAggregation(
            Table icebergTable,
            IcebergTableHandle table,
            List<AggregateFunction> aggregates,
            Map<String, ColumnHandle> assignments,
            List<List<ColumnHandle>> groupingSets,
            ExecutorService planningExecutor,
            Map<EvaluationKey, Optional<List<List<Optional<String>>>>> evaluationCache)
    {
        if (groupingSets.size() != 1) {
            return decline(table, "grouping sets are not supported");
        }
        if (aggregates.isEmpty()) {
            return decline(table, "no aggregate function");
        }
        Optional<String> unsupportedScan = unsupportedScan(table);
        if (unsupportedScan.isPresent()) {
            return decline(table, unsupportedScan.get());
        }

        Schema schema = SchemaParser.fromJson(table.getTableSchemaJson());

        List<IcebergColumnHandle> groupingColumns = groupingSets.getFirst().stream().map(IcebergColumnHandle.class::cast).collect(toImmutableList());
        for (IcebergColumnHandle groupingColumn : groupingColumns) {
            Optional<NestedField> field = dataField(schema, groupingColumn);
            if (field.isEmpty()) {
                return decline(table, "grouping column " + groupingColumn.getName() + " is not a top-level primitive column without an initial default");
            }
            // Identity partitions keep 0.0 and -0.0 apart, but GROUP BY does not
            if (isFloatingPoint(field.get().type())) {
                return decline(table, "grouping column " + groupingColumn.getName() + " is a floating point column");
            }
        }
        // Refuse before reading any manifest when no partition spec holds every grouping column as an identity partition
        if (!groupingColumns.isEmpty() && icebergTable.specs().values().stream().noneMatch(spec -> isIdentityPartitionedBy(spec, groupingColumns))) {
            return decline(table, "no partition spec has every grouping column as an identity partition");
        }

        ImmutableList.Builder<Aggregate> aggregatesBuilder = ImmutableList.builder();
        for (AggregateFunction aggregate : aggregates) {
            Optional<Aggregate> resolved = resolve(table, aggregate, assignments, schema);
            if (resolved.isEmpty()) {
                return Optional.empty();
            }
            aggregatesBuilder.add(resolved.get());
        }
        List<Aggregate> resolvedAggregates = aggregatesBuilder.build();

        EvaluationKey evaluationKey = new EvaluationKey(
                table.getSchemaTableName(),
                table.getSnapshotId(),
                table.getEnforcedPredicate(),
                groupingColumns.stream().map(IcebergColumnHandle::getId).collect(toImmutableList()),
                resolvedAggregates.stream().map(Aggregate::key).collect(toImmutableList()));
        Optional<List<List<Optional<String>>>> resultRows = evaluationCache.get(evaluationKey);
        if (resultRows == null) {
            resultRows = evaluate(icebergTable, table, groupingColumns, resolvedAggregates, planningExecutor);
            evaluationCache.put(evaluationKey, resultRows);
        }
        if (resultRows.isEmpty()) {
            return Optional.empty();
        }

        ImmutableList.Builder<IcebergColumnHandle> columns = ImmutableList.<IcebergColumnHandle>builder().addAll(groupingColumns);
        ImmutableList.Builder<ConnectorExpression> projections = ImmutableList.builder();
        ImmutableList.Builder<Assignment> resultAssignments = ImmutableList.builder();
        for (int index = 0; index < resolvedAggregates.size(); index++) {
            Aggregate aggregate = resolvedAggregates.get(index);
            IcebergColumnHandle column = IcebergColumnHandle.optional(primitiveColumnIdentity(FIRST_AGGREGATE_COLUMN_ID + index, aggregate.description()))
                    .columnType(aggregate.outputType())
                    .build();
            String variable = "_metadata_aggregate_" + index;
            columns.add(column);
            projections.add(new Variable(variable, aggregate.outputType()));
            resultAssignments.add(new Assignment(variable, column, aggregate.outputType()));
        }

        return Optional.of(new AggregationApplicationResult<>(
                new IcebergMetadataAggregationTableHandle(table, columns.build(), resultRows.get()),
                projections.build(),
                resultAssignments.build(),
                ImmutableMap.of(),
                false));
    }

    private static Optional<String> unsupportedScan(IcebergTableHandle table)
    {
        if (table.getTableType() != DATA) {
            return Optional.of("the scan does not read the table data");
        }
        if (!table.getUnenforcedPredicate().isAll() || !table.getVariantPredicates().isEmpty()) {
            return Optional.of("a filter does not select whole partitions");
        }
        if (table.getLimit().isPresent()) {
            return Optional.of("the scan has a limit");
        }
        if (table.isRecordScannedFiles() || table.getMaxScannedFileSize().isPresent() || table.getForAnalyze().orElse(false)) {
            return Optional.of("the scan is for a table procedure or ANALYZE");
        }
        // Files without field ids are matched to columns by name, which the file metrics may not agree with
        if (table.getNameMappingJson().isPresent()) {
            return Optional.of("the table has a name mapping");
        }
        // Predicates on hidden columns are enforced per file by the split source, not by the Iceberg scan
        if (table.getEnforcedPredicate().getDomains().map(domains -> domains.keySet().stream().anyMatch(IcebergColumnHandle::isMetadataColumn)).orElse(false)) {
            return Optional.of("a filter is on a hidden column");
        }
        return Optional.empty();
    }

    private static boolean isIdentityPartitionedBy(PartitionSpec spec, List<IcebergColumnHandle> columns)
    {
        Set<Integer> identitySourceIds = getIdentityPartitions(spec).keySet().stream()
                .map(PartitionField::sourceId)
                .collect(toImmutableSet());
        return columns.stream().allMatch(column -> identitySourceIds.contains(column.getId()));
    }

    private static Optional<NestedField> dataField(Schema schema, IcebergColumnHandle column)
    {
        if (!column.isBaseColumn() || column.isMetadataColumn()) {
            return Optional.empty();
        }
        NestedField field = schema.findField(column.getId());
        // Files written before a column with an initial default was added hold no metrics for it
        if (field == null || !field.type().isPrimitiveType() || field.initialDefault() != null) {
            return Optional.empty();
        }
        return Optional.of(field);
    }

    private static Optional<Aggregate> resolve(IcebergTableHandle table, AggregateFunction aggregate, Map<String, ColumnHandle> assignments, Schema schema)
    {
        String functionName = aggregate.getFunctionName();
        if (aggregate.getFilter().isPresent() || !aggregate.getSortItems().isEmpty()) {
            return decline(table, functionName + " has a filter or an ordering");
        }
        List<ConnectorExpression> arguments = aggregate.getArguments();

        if (functionName.equals("count") && !aggregate.getOutputType().equals(BIGINT)) {
            return decline(table, "count returns " + aggregate.getOutputType());
        }
        if (functionName.equals("count") && arguments.isEmpty()) {
            return Optional.of(new Aggregate(AggregateKind.COUNT_ALL, Optional.empty(), aggregate.getOutputType()));
        }
        if (arguments.size() != 1 || !(arguments.getFirst() instanceof Variable variable)) {
            return decline(table, functionName + " does not take a single column argument");
        }
        IcebergColumnHandle column = (IcebergColumnHandle) assignments.get(variable.getName());
        if (column == null || !column.getType().equals(variable.getType())) {
            return decline(table, functionName + " does not take a single column argument");
        }
        Optional<NestedField> field = dataField(schema, column);
        if (field.isEmpty()) {
            return decline(table, functionName + " argument " + column.getName() + " is not a top-level primitive column without an initial default");
        }

        return switch (functionName) {
            case "count" -> {
                if (aggregate.isDistinct()) {
                    yield decline(table, "count(DISTINCT) is not supported");
                }
                yield Optional.of(new Aggregate(AggregateKind.COUNT, field, aggregate.getOutputType()));
            }
            case "min", "max" -> {
                // DISTINCT does not change the minimum or the maximum
                if (!hasExactBounds(field.get().type())) {
                    yield decline(table, "the bounds of column " + column.getName() + " may be truncated");
                }
                if (!aggregate.getOutputType().equals(column.getType())) {
                    yield decline(table, functionName + " returns " + aggregate.getOutputType());
                }
                yield Optional.of(new Aggregate(functionName.equals("min") ? AggregateKind.MIN : AggregateKind.MAX, field, aggregate.getOutputType()));
            }
            default -> decline(table, "function " + functionName + " is not supported");
        };
    }

    /**
     * Types whose file bounds are never truncated. String and binary bounds may be truncated, and nothing in the metrics
     * says whether they were. {@link BoundAccumulator} rejects the remaining inexact cases file by file: floating point
     * files without a zero NaN count or with a zero bound, non-Parquet files, and bounds written before a type was widened.
     */
    private static boolean hasExactBounds(Type type)
    {
        return switch (type.typeId()) {
            case BOOLEAN, INTEGER, LONG, FLOAT, DOUBLE, DATE, TIME, TIMESTAMP, TIMESTAMP_NANO, DECIMAL -> true;
            case STRING, UUID, FIXED, BINARY, STRUCT, LIST, MAP, VARIANT, UNKNOWN, GEOMETRY, GEOGRAPHY -> false;
        };
    }

    private static boolean isFloatingPoint(Type type)
    {
        return type.typeId() == FLOAT || type.typeId() == DOUBLE;
    }

    /**
     * Returns one row per group, each holding the group key followed by the aggregate results, or empty when the manifests
     * cannot give an exact answer or the result is too large.
     */
    private static Optional<List<List<Optional<String>>>> evaluate(
            Table icebergTable,
            IcebergTableHandle table,
            List<IcebergColumnHandle> groupingColumns,
            List<Aggregate> aggregates,
            ExecutorService planningExecutor)
    {
        Optional<Map<List<Optional<String>>, List<Accumulator>>> groups = evaluateGroups(icebergTable, table, groupingColumns, aggregates, planningExecutor);
        if (groups.isEmpty()) {
            return Optional.empty();
        }

        ImmutableList.Builder<List<Optional<String>>> rows = ImmutableList.builder();
        for (Map.Entry<List<Optional<String>>, List<Accumulator>> group : groups.get().entrySet()) {
            rows.add(ImmutableList.<Optional<String>>builder()
                    .addAll(group.getKey())
                    .addAll(group.getValue().stream().map(Accumulator::result).iterator())
                    .build());
        }
        if (groupingColumns.isEmpty() && groups.get().isEmpty()) {
            // A global aggregation over no rows still produces one row
            rows.add(aggregates.stream().map(aggregate -> aggregate.newAccumulator().result()).collect(toImmutableList()));
        }

        List<List<Optional<String>>> resultRows = rows.build();
        long resultCharacters = 0;
        for (List<Optional<String>> row : resultRows) {
            for (Optional<String> value : row) {
                resultCharacters += value.map(String::length).orElse(0);
            }
        }
        if (resultCharacters > MAX_RESULT_CHARACTERS) {
            return decline(table, "the result has more than " + MAX_RESULT_CHARACTERS + " characters");
        }
        return Optional.of(resultRows);
    }

    private static Optional<Map<List<Optional<String>>, List<Accumulator>>> evaluateGroups(
            Table icebergTable,
            IcebergTableHandle table,
            List<IcebergColumnHandle> groupingColumns,
            List<Aggregate> aggregates,
            ExecutorService planningExecutor)
    {
        Map<List<Optional<String>>, List<Accumulator>> groups = new LinkedHashMap<>();
        if (table.getSnapshotId().isEmpty() || table.getEnforcedPredicate().isNone()) {
            return Optional.of(groups);
        }

        long snapshotId = table.getSnapshotId().orElseThrow();
        if (table.getEnforcedPredicate().isAll()) {
            SnapshotManifests manifests = loadManifests(icebergTable.snapshot(snapshotId), icebergTable.io());
            // Without a filter a live delete file almost always applies to some scanned file, so refuse from the manifest list alone
            if (manifests.deleteManifests().stream().anyMatch(manifest -> manifest.hasAddedFiles() || manifest.hasExistingFiles())) {
                return decline(table, "the snapshot has delete files");
            }
            if (groupingColumns.isEmpty() && aggregates.stream().allMatch(aggregate -> aggregate.kind() == AggregateKind.COUNT_ALL)) {
                OptionalLong recordCount = recordCount(manifests.dataManifests());
                if (recordCount.isPresent()) {
                    // As in the file scan, no rows create no group
                    if (recordCount.orElseThrow() > 0) {
                        groups.put(ImmutableList.of(), aggregates.stream()
                                .<Accumulator>map(_ -> new CountAccumulator(Optional.empty(), recordCount.orElseThrow()))
                                .collect(toImmutableList()));
                    }
                    return Optional.of(groups);
                }
            }
        }

        Schema snapshotSchema = schemaFor(icebergTable, snapshotId);
        TableScan scan = icebergTable.newScan()
                .useSnapshot(snapshotId)
                .filter(toIcebergExpression(table.getEnforcedPredicate(), snapshotSchema))
                .planWith(scanPlanningExecutor(icebergTable.snapshot(snapshotId), icebergTable.io(), planningExecutor));
        List<NestedField> statisticsFields = aggregates.stream().flatMap(aggregate -> aggregate.field().stream()).distinct().collect(toImmutableList());
        // A column added after the snapshot is not in its schema
        if (statisticsFields.stream().anyMatch(field -> snapshotSchema.findField(field.fieldId()) == null)) {
            return decline(table, "an aggregated column is not in the snapshot schema");
        }
        List<String> statisticsColumns = statisticsFields.stream().map(field -> snapshotSchema.findColumnName(field.fieldId())).collect(toImmutableList());
        if (!statisticsColumns.isEmpty()) {
            scan = scan.includeColumnStats(statisticsColumns);
        }

        // FileScanTask.spec() parses the schema and spec JSON on every call, so resolve each spec once. The task's spec is
        // bound to the snapshot schema, which the partition values of an older snapshot need.
        Map<Integer, PartitionSpec> specs = new HashMap<>();
        try (CloseableIterable<FileScanTask> fileScanTasks = scan.planFiles()) {
            for (FileScanTask fileScanTask : fileScanTasks) {
                // Rows removed by delete files are still counted in the file metrics
                if (!fileScanTask.deletes().isEmpty()) {
                    return decline(table, "a matching data file has delete files");
                }
                // A residual filter selects rows within the file, which the file metrics cannot describe
                if (fileScanTask.residual().op() != Operation.TRUE) {
                    return decline(table, "a filter does not select whole files");
                }
                if (fileScanTask.file().recordCount() == 0) {
                    // An empty file must not create a group
                    continue;
                }
                List<Optional<String>> groupKey = ImmutableList.of();
                if (!groupingColumns.isEmpty()) {
                    Optional<List<Optional<String>>> partitionGroupKey = groupKey(specs.computeIfAbsent(fileScanTask.file().specId(), _ -> fileScanTask.spec()), fileScanTask.file(), groupingColumns);
                    if (partitionGroupKey.isEmpty()) {
                        return decline(table, "the partition spec of a matching file does not have every grouping column as an identity partition");
                    }
                    groupKey = partitionGroupKey.get();
                }
                List<Accumulator> accumulators = groups.get(groupKey);
                if (accumulators == null) {
                    if (groups.size() == MAX_GROUPS) {
                        return decline(table, "the result has more than " + MAX_GROUPS + " groups");
                    }
                    accumulators = aggregates.stream().map(Aggregate::newAccumulator).collect(toImmutableList());
                    groups.put(groupKey, accumulators);
                }
                for (Accumulator accumulator : accumulators) {
                    if (!accumulator.add(fileScanTask.file())) {
                        return Optional.empty();
                    }
                }
            }
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return Optional.of(groups);
    }

    /**
     * Returns the number of rows in the data manifests from the row counts of the manifest list, or empty when any count is
     * missing or inconsistent. The counts are supplied by the committer and not verified here, while Iceberg Java always
     * derives them from the manifests it writes.
     */
    @VisibleForTesting
    static OptionalLong recordCount(List<ManifestFile> dataManifests)
    {
        long recordCount = 0;
        // As in scan planning, a manifest listed twice is read once
        Set<String> manifestPaths = new HashSet<>();
        for (ManifestFile manifest : dataManifests) {
            if (!manifestPaths.add(manifest.path())) {
                continue;
            }
            Integer addedFiles = manifest.addedFilesCount();
            Integer existingFiles = manifest.existingFilesCount();
            Long addedRows = manifest.addedRowsCount();
            Long existingRows = manifest.existingRowsCount();
            if (addedFiles == null || existingFiles == null || addedRows == null || existingRows == null ||
                    addedFiles < 0 || existingFiles < 0 || addedRows < 0 || existingRows < 0) {
                return OptionalLong.empty();
            }
            if (addedFiles == 0 && existingFiles == 0) {
                // As in scan planning, a manifest without added or existing files is skipped, so it must hold no rows either
                if (addedRows != 0 || existingRows != 0) {
                    return OptionalLong.empty();
                }
                continue;
            }
            try {
                recordCount = addExact(recordCount, addExact(addedRows, existingRows));
            }
            catch (ArithmeticException _) {
                return OptionalLong.empty();
            }
        }
        return OptionalLong.of(recordCount);
    }

    private static Optional<List<Optional<String>>> groupKey(PartitionSpec spec, DataFile file, List<IcebergColumnHandle> groupingColumns)
    {
        Map<Integer, Optional<String>> partitionKeys = getPartitionKeys(file.partition(), spec);
        ImmutableList.Builder<Optional<String>> key = ImmutableList.builder();
        for (IcebergColumnHandle column : groupingColumns) {
            Optional<String> value = partitionKeys.get(column.getId());
            // Grouping needs the value of every row, which only an identity partition field holds
            if (value == null) {
                return Optional.empty();
            }
            key.add(value);
        }
        return Optional.of(key.build());
    }

    /**
     * Identifies an evaluation by what decides its answer, leaving out the handle fields and names that do not.
     */
    record EvaluationKey(
            SchemaTableName table,
            OptionalLong snapshotId,
            TupleDomain<IcebergColumnHandle> enforcedPredicate,
            List<Integer> groupingColumnIds,
            List<AggregateKey> aggregates)
    {
        EvaluationKey
        {
            requireNonNull(table, "table is null");
            requireNonNull(snapshotId, "snapshotId is null");
            requireNonNull(enforcedPredicate, "enforcedPredicate is null");
            groupingColumnIds = ImmutableList.copyOf(requireNonNull(groupingColumnIds, "groupingColumnIds is null"));
            aggregates = ImmutableList.copyOf(requireNonNull(aggregates, "aggregates is null"));
        }
    }

    record AggregateKey(AggregateKind kind, OptionalInt fieldId, io.trino.spi.type.Type outputType)
    {
        AggregateKey
        {
            requireNonNull(kind, "kind is null");
            requireNonNull(fieldId, "fieldId is null");
            requireNonNull(outputType, "outputType is null");
        }
    }

    enum AggregateKind
    {
        COUNT_ALL,
        COUNT,
        MIN,
        MAX,
    }

    private record Aggregate(AggregateKind kind, Optional<NestedField> field, io.trino.spi.type.Type outputType)
    {
        Aggregate
        {
            requireNonNull(kind, "kind is null");
            requireNonNull(field, "field is null");
            requireNonNull(outputType, "outputType is null");
        }

        public AggregateKey key()
        {
            return new AggregateKey(kind, field.map(nestedField -> OptionalInt.of(nestedField.fieldId())).orElse(OptionalInt.empty()), outputType);
        }

        public String description()
        {
            return switch (kind) {
                case COUNT_ALL -> "count(*)";
                case COUNT -> "count(" + field.orElseThrow().name() + ")";
                case MIN -> "min(" + field.orElseThrow().name() + ")";
                case MAX -> "max(" + field.orElseThrow().name() + ")";
            };
        }

        public Accumulator newAccumulator()
        {
            return switch (kind) {
                case COUNT_ALL, COUNT -> new CountAccumulator(field);
                case MIN -> BoundAccumulator.min(field.orElseThrow());
                case MAX -> BoundAccumulator.max(field.orElseThrow());
            };
        }
    }

    private interface Accumulator
    {
        /**
         * Adds the rows of a file, or logs why and returns false when the file metrics cannot give an exact answer.
         */
        boolean add(DataFile file);

        Optional<String> result();
    }

    private static class CountAccumulator
            implements Accumulator
    {
        private final Optional<NestedField> field;
        private long count;

        public CountAccumulator(Optional<NestedField> field)
        {
            this(field, 0);
        }

        public CountAccumulator(Optional<NestedField> field, long count)
        {
            this.field = requireNonNull(field, "field is null");
            this.count = count;
        }

        @Override
        public boolean add(DataFile file)
        {
            long values = file.recordCount();
            if (field.isPresent()) {
                OptionalLong nonNullCount = nonNullCount(file, field.get().fieldId());
                if (nonNullCount.isEmpty()) {
                    return declineFile(file, "no valid null count for column " + field.get().name());
                }
                values = nonNullCount.orElseThrow();
            }
            // Decline instead of failing the query when the count does not fit in a bigint
            if (values > Long.MAX_VALUE - count) {
                return declineFile(file, "the count does not fit in a bigint");
            }
            count += values;
            return true;
        }

        @Override
        public Optional<String> result()
        {
            return Optional.of(Long.toString(count));
        }
    }

    private static class BoundAccumulator
            implements Accumulator
    {
        private final NestedField field;
        private final Function<DataFile, Map<Integer, ByteBuffer>> bounds;
        // Orders the values so the one to keep comes first
        private final Comparator<Object> comparator;
        @Nullable
        private Object value;

        public static BoundAccumulator min(NestedField field)
        {
            return new BoundAccumulator(field, DataFile::lowerBounds, Comparators.forType(field.type().asPrimitiveType()));
        }

        public static BoundAccumulator max(NestedField field)
        {
            return new BoundAccumulator(field, DataFile::upperBounds, Comparators.forType(field.type().asPrimitiveType()).reversed());
        }

        private BoundAccumulator(NestedField field, Function<DataFile, Map<Integer, ByteBuffer>> bounds, Comparator<Object> comparator)
        {
            this.field = requireNonNull(field, "field is null");
            this.bounds = requireNonNull(bounds, "bounds is null");
            this.comparator = requireNonNull(comparator, "comparator is null");
        }

        @Override
        public boolean add(DataFile file)
        {
            OptionalLong nonNullCount = nonNullCount(file, field.fieldId());
            if (nonNullCount.isEmpty()) {
                return declineFile(file, "no valid null count for column " + field.name());
            }
            if (nonNullCount.orElseThrow() == 0) {
                // Only nulls, which min and max ignore
                return true;
            }
            // ORC timestamp bounds have millisecond precision, and Avro files carry no column bounds
            if (file.format() != PARQUET) {
                return declineFile(file, "column bounds are used only from Parquet files");
            }
            Type type = field.type();
            ByteBuffer bound = metricValue(bounds.apply(file), field.fieldId());
            if (bound == null) {
                return declineFile(file, "no bound for column " + field.name());
            }
            if (!hasExpectedWidth(type, bound)) {
                return declineFile(file, "the bound for column " + field.name() + " was written before the column type was widened");
            }
            Object fileValue = fromByteBuffer(type, bound);
            if (isFloatingPoint(type)) {
                // Iceberg bounds exclude NaN, so require an explicit zero NaN count. Parquet writes a zero bound as -0.0 or 0.0
                // regardless of which zero the file holds.
                Long nanCount = metricValue(file.nanValueCounts(), field.fieldId());
                double doubleValue = ((Number) fileValue).doubleValue();
                if (nanCount == null || nanCount != 0 || isNaN(doubleValue)) {
                    return declineFile(file, "column " + field.name() + " may hold NaN");
                }
                if (doubleValue == 0) {
                    return declineFile(file, "the bound for column " + field.name() + " is zero, which does not say which zero the file holds");
                }
            }
            if (value == null || comparator.compare(fileValue, value) < 0) {
                value = fileValue;
            }
            return true;
        }

        @Override
        public Optional<String> result()
        {
            return Optional.ofNullable(value).map(Object::toString);
        }

        /**
         * Detects bounds written before an int to long or float to double promotion, which are narrower than the current type.
         */
        private static boolean hasExpectedWidth(Type type, ByteBuffer bound)
        {
            return switch (type.typeId()) {
                case BOOLEAN -> bound.remaining() == 1;
                case INTEGER, FLOAT, DATE -> bound.remaining() == Integer.BYTES;
                case LONG, DOUBLE, TIME, TIMESTAMP, TIMESTAMP_NANO -> bound.remaining() == Long.BYTES;
                // The scale of a decimal never changes, so a bound written for a smaller precision holds the same value
                case DECIMAL -> bound.hasRemaining();
                case STRING, UUID, FIXED, BINARY, STRUCT, LIST, MAP, VARIANT, UNKNOWN, GEOMETRY, GEOGRAPHY -> false;
            };
        }
    }

    private static <T> Optional<T> decline(IcebergTableHandle table, String reason)
    {
        log.debug("Declined aggregation pushdown for %s: %s", table.getSchemaTableName(), reason);
        return Optional.empty();
    }

    private static boolean declineFile(DataFile file, String reason)
    {
        // The file location is left out, since it holds partition values
        log.debug("Declined aggregation pushdown for a file of partition spec %s: %s", file.specId(), reason);
        return false;
    }

    private static OptionalLong nonNullCount(DataFile file, int fieldId)
    {
        Long nullCount = metricValue(file.nullValueCounts(), fieldId);
        if (nullCount == null || nullCount < 0 || nullCount > file.recordCount()) {
            return OptionalLong.empty();
        }
        return OptionalLong.of(file.recordCount() - nullCount);
    }

    @Nullable
    private static <T> T metricValue(@Nullable Map<Integer, T> map, int fieldId)
    {
        if (map == null) {
            return null;
        }
        return map.get(fieldId);
    }
}
