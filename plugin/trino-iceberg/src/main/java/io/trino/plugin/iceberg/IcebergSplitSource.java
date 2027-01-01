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
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterators;
import com.google.common.collect.Maps;
import com.google.common.collect.PeekingIterator;
import com.google.common.io.Closer;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.ListeningExecutorService;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.log.Logger;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.trino.cache.NonEvictableCache;
import io.trino.filesystem.cache.SplitAffinityProvider;
import io.trino.plugin.base.metrics.DurationTiming;
import io.trino.plugin.base.metrics.IntList;
import io.trino.plugin.base.metrics.LongCount;
import io.trino.plugin.iceberg.delete.DeleteFile;
import io.trino.plugin.iceberg.encryption.DeletionVectorDecryptionData;
import io.trino.plugin.iceberg.encryption.FileDecryptionData;
import io.trino.plugin.iceberg.encryption.ParquetFileDecryptionData;
import io.trino.plugin.iceberg.util.DataFileWithDeleteFiles;
import io.trino.spi.SplitWeight;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorExpressionEvaluator;
import io.trino.spi.connector.ConnectorExpressionEvaluator.EvaluationResult;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorSplit;
import io.trino.spi.connector.ConnectorSplitSource;
import io.trino.spi.connector.Constraint;
import io.trino.spi.connector.DynamicFilterSnapshot;
import io.trino.spi.expression.ConnectorExpression;
import io.trino.spi.expression.Constant;
import io.trino.spi.metrics.Metric;
import io.trino.spi.metrics.Metrics;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.NullableValue;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.predicate.ValueSet;
import io.trino.spi.type.TypeManager;
import jakarta.annotation.Nullable;
import org.apache.iceberg.BaseFileScanTask;
import org.apache.iceberg.CombinedScanTask;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.MergeableScanTask;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Scan;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SchemaParser;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.Table;
import org.apache.iceberg.encryption.EncryptedInputFile;
import org.apache.iceberg.encryption.EncryptionManager;
import org.apache.iceberg.encryption.NativeEncryptionInputFile;
import org.apache.iceberg.encryption.NativeEncryptionKeyMetadata;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.CloseableIterator;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.metrics.InMemoryMetricsReporter;
import org.apache.iceberg.metrics.ScanMetricsResult;
import org.apache.iceberg.metrics.ScanReport;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types.NestedField;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.function.Supplier;
import java.util.regex.Matcher;
import java.util.stream.Stream;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Suppliers.memoize;
import static com.google.common.base.Verify.verify;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.collect.Sets.intersection;
import static com.google.common.math.LongMath.saturatedAdd;
import static com.google.common.primitives.Ints.saturatedCast;
import static io.airlift.concurrent.MoreFutures.toCompletableFuture;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.cache.CacheUtils.uncheckedCacheGet;
import static io.trino.cache.SafeCaches.buildNonEvictableCache;
import static io.trino.plugin.iceberg.ExpressionConverter.isConvertibleToIcebergExpression;
import static io.trino.plugin.iceberg.ExpressionConverter.toIcebergExpression;
import static io.trino.plugin.iceberg.IcebergColumnHandle.lastUpdatedSequenceNumberColumnHandle;
import static io.trino.plugin.iceberg.IcebergErrorCode.ICEBERG_BAD_DATA;
import static io.trino.plugin.iceberg.IcebergExceptions.translateMetadataException;
import static io.trino.plugin.iceberg.IcebergSessionProperties.getDynamicFilteringWaitTimeout;
import static io.trino.plugin.iceberg.IcebergSessionProperties.getSplitSize;
import static io.trino.plugin.iceberg.IcebergTypes.convertIcebergValueToTrino;
import static io.trino.plugin.iceberg.IcebergUtil.getColumnHandle;
import static io.trino.plugin.iceberg.IcebergUtil.getFileModifiedTimeDomain;
import static io.trino.plugin.iceberg.IcebergUtil.getFileScanPartitionSpec;
import static io.trino.plugin.iceberg.IcebergUtil.getModificationTime;
import static io.trino.plugin.iceberg.IcebergUtil.getPartitionKeys;
import static io.trino.plugin.iceberg.IcebergUtil.getPartitionValues;
import static io.trino.plugin.iceberg.IcebergUtil.getPathDomain;
import static io.trino.plugin.iceberg.StructLikeWrapperWithFieldIdToIndex.createStructLikeWrapper;
import static io.trino.plugin.iceberg.TransformUtils.ICEBERG_BUCKET_PATTERN;
import static io.trino.plugin.iceberg.TypeConverter.toTrinoType;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.predicate.FloatingPointValueSet.nanValue;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DateTimeEncoding.packDateTimeWithZone;
import static io.trino.spi.type.TimeZoneKey.UTC_KEY;
import static io.trino.spi.type.TypeUtils.typeHasNaN;
import static io.trino.spi.type.TypeUtils.writeNativeValue;
import static java.lang.Integer.parseInt;
import static java.lang.Math.clamp;
import static java.lang.Math.max;
import static java.util.Collections.emptyIterator;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static org.apache.iceberg.FileContent.EQUALITY_DELETES;
import static org.apache.iceberg.FileContent.POSITION_DELETES;
import static org.apache.iceberg.FileFormat.PARQUET;
import static org.apache.iceberg.FileFormat.PUFFIN;
import static org.apache.iceberg.encryption.EncryptedFiles.encryptedInput;
import static org.apache.iceberg.expressions.Expressions.and;
import static org.apache.iceberg.types.Conversions.fromByteBuffer;
import static org.apache.iceberg.util.ByteBuffers.toByteArray;

public class IcebergSplitSource
        implements ConnectorSplitSource
{
    private static final Logger log = Logger.get(IcebergSplitSource.class);
    // Matches IN_PREDICATE_LIMIT in Iceberg InclusiveEvalVisitor and ManifestEvaluator, above which IN predicates do not prune by manifest summaries or file statistics
    private static final int ICEBERG_IN_PREDICATE_LIMIT = 200;
    // Values per bucket beyond which a bucket filter selects nearly every bucket
    private static final long BUCKETS_EXPLORATION_LIMIT_FACTOR = 4;
    // Number of values that is always cheap enough to expand a range into
    private static final long BUCKETS_EXPLORATION_GUARANTEED_LIMIT = 1000;

    private final IcebergFileSystemFactory fileSystemFactory;
    private final ConnectorSession session;
    private final IcebergTableHandle tableHandle;
    private final IcebergTableCredentials tableCredentials;
    private final FileIO fileIo;
    private final EncryptionManager encryptionManager;
    private final Scan<?, FileScanTask, CombinedScanTask> tableScan;
    private final OptionalLong maxScannedFileSizeInBytes;
    private final PartitionConstraintMatcher partitionConstraintMatcher;
    private final TypeManager typeManager;
    @GuardedBy("closer")
    private final Closer closer = Closer.create();
    @GuardedBy("closer")
    private boolean closed;
    @GuardedBy("closer")
    private ListenableFuture<List<ConnectorSplit>> currentBatchFuture;
    private final double minimumAssignedSplitWeight;
    private final Set<Integer> projectedBaseColumns;
    private final TupleDomain<IcebergColumnHandle> dataColumnPredicate;
    private final PartitionFieldPredicate partitionFieldPredicate;
    private final Domain pathDomain;
    private final Domain fileModifiedTimeDomain;
    private final Domain lastUpdatedSequenceNumberDomain;
    private final OptionalLong limit;
    private final Set<Integer> predicatedColumnIds;
    private final ListeningExecutorService executor;

    @GuardedBy("this")
    private TupleDomain<IcebergColumnHandle> pushedDownDynamicFilterPredicate;
    @GuardedBy("this")
    private CloseableIterable<FileScanTask> fileScanIterable;
    @GuardedBy("this")
    private long targetSplitSize;
    @GuardedBy("this")
    private boolean splitSizeOverridden;
    @GuardedBy("this")
    private CloseableIterator<FileScanTask> fileScanIterator;
    @GuardedBy("this")
    private Iterator<FileScanTaskWithContext> fileTasksIterator = emptyIterator();

    private final boolean recordScannedFiles;
    private final Map<Integer, PartitionSpec> specsById;
    private final int currentSpecId;
    @GuardedBy("this")
    private final ImmutableSet.Builder<DataFileWithDeleteFiles> scannedFiles = ImmutableSet.builder();
    @GuardedBy("this")
    @Nullable
    private Map<StructLikeWrapperWithFieldIdToIndex, Optional<FileScanTaskWithContext>> scannedFilesByPartition = new HashMap<>();
    @GuardedBy("this")
    private long outputRowsLowerBound;
    private final SplitAffinityProvider splitAffinityProvider;
    private final InMemoryMetricsReporter metricsReporter;
    private volatile boolean finished;

    public IcebergSplitSource(
            IcebergFileSystemFactory fileSystemFactory,
            ConnectorSession session,
            IcebergTableHandle tableHandle,
            Table icebergTable,
            Scan<?, FileScanTask, CombinedScanTask> tableScan,
            Optional<DataSize> maxScannedFileSize,
            Constraint constraint,
            TypeManager typeManager,
            boolean recordScannedFiles,
            double minimumAssignedSplitWeight,
            SplitAffinityProvider splitAffinityProvider,
            InMemoryMetricsReporter metricsReporter,
            ListeningExecutorService executor,
            Set<ColumnHandle> dynamicFilterColumns,
            ConnectorExpressionEvaluator evaluator)
    {
        this.fileSystemFactory = requireNonNull(fileSystemFactory, "fileSystemFactory is null");
        this.session = requireNonNull(session, "session is null");
        this.tableHandle = requireNonNull(tableHandle, "tableHandle is null");
        this.tableCredentials = IcebergTableCredentials.forFileIO(icebergTable.io());
        this.fileIo = requireNonNull(icebergTable.io(), "fileIo is null");
        this.encryptionManager = requireNonNull(icebergTable.encryption(), "encryptionManager is null");
        this.tableScan = requireNonNull(tableScan, "tableScan is null");
        this.maxScannedFileSizeInBytes = maxScannedFileSize.isPresent() ? OptionalLong.of(maxScannedFileSize.orElseThrow().toBytes()) : OptionalLong.empty();
        this.partitionConstraintMatcher = new PartitionConstraintMatcher(constraint, evaluator, session);
        this.typeManager = requireNonNull(typeManager, "typeManager is null");
        this.recordScannedFiles = recordScannedFiles;
        this.specsById = icebergTable.specs();
        this.currentSpecId = icebergTable.spec().specId();
        this.minimumAssignedSplitWeight = minimumAssignedSplitWeight;
        this.projectedBaseColumns = tableHandle.getProjectedColumns().stream()
                .map(IcebergColumnHandle::getBaseColumnId)
                .collect(toImmutableSet());
        this.dataColumnPredicate = tableHandle.getEnforcedPredicate().filter((column, _) -> !column.isMetadataColumn());
        this.partitionFieldPredicate = PartitionFieldPredicate.fromPredicate(tableHandle.getEnforcedPredicate());
        this.pathDomain = getPathDomain(tableHandle.getEnforcedPredicate());
        checkArgument(
                tableHandle.getUnenforcedPredicate().isAll() || tableHandle.getLimit().isEmpty(),
                "Cannot enforce LIMIT %s with unenforced predicate %s present",
                tableHandle.getLimit(),
                tableHandle.getUnenforcedPredicate());
        checkArgument(
                tableHandle.getVariantPredicates().isEmpty() || tableHandle.getLimit().isEmpty(),
                "Cannot enforce LIMIT %s with variant predicates %s present",
                tableHandle.getLimit(),
                tableHandle.getVariantPredicates());
        this.limit = tableHandle.getLimit();
        this.predicatedColumnIds = Stream.concat(
                        tableHandle.getUnenforcedPredicate().getDomains().orElse(ImmutableMap.of()).keySet().stream(),
                        dynamicFilterColumns.stream().map(IcebergColumnHandle.class::cast))
                // Metadata columns have no file statistics, and their ids may collide with data column ids
                .filter(column -> !column.isMetadataColumn())
                .map(IcebergColumnHandle::getId)
                .collect(toImmutableSet());
        this.fileModifiedTimeDomain = getFileModifiedTimeDomain(tableHandle.getEnforcedPredicate());
        this.lastUpdatedSequenceNumberDomain = tableHandle.getUnenforcedPredicate().getDomain(lastUpdatedSequenceNumberColumnHandle(), BIGINT);
        this.splitAffinityProvider = requireNonNull(splitAffinityProvider, "splitAffinityProvider is null");
        this.metricsReporter = requireNonNull(metricsReporter, "metricsReporter is null");
        this.executor = requireNonNull(executor, "executor is null");
    }

    @Override
    public CompletableFuture<List<ConnectorSplit>> getNextBatch(int maxSize, DynamicFilterSnapshot dynamicFilterSnapshot)
    {
        ListenableFuture<List<ConnectorSplit>> nextBatchFuture;
        synchronized (closer) {
            checkState(!closed, "already closed");
            checkState(currentBatchFuture == null || currentBatchFuture.isDone(), "previous batch future is not done");

            // Avoids blocking the calling (scheduler) thread when producing splits, allowing other split sources to
            // start loading splits in parallel to each other
            nextBatchFuture = executor.submit(() -> getNextBatchInternal(maxSize, dynamicFilterSnapshot));
            currentBatchFuture = nextBatchFuture;
        }

        return toCompletableFuture(nextBatchFuture).exceptionally(t -> {
            throw translateMetadataException(t, tableHandle.getSchemaTableName().toString());
        });
    }

    private synchronized List<ConnectorSplit> getNextBatchInternal(int maxSize, DynamicFilterSnapshot dynamicFilterSnapshot)
    {
        TupleDomain<IcebergColumnHandle> dynamicFilterPredicate = dynamicFilterSnapshot.currentPredicate()
                .transformKeys(IcebergColumnHandle.class::cast);

        if (fileScanIterable == null) {
            Set<Integer> partitionSourceColumnIds = specsById.values().stream()
                    .flatMap(spec -> spec.fields().stream())
                    .filter(partitionField -> !partitionField.transform().isVoid())
                    .map(PartitionField::sourceId)
                    .collect(toImmutableSet());
            TupleDomain<IcebergColumnHandle> convertibleDynamicFilterPredicate = dynamicFilterPredicate
                    .filter((columnHandle, domain) -> isConvertibleToIcebergExpression(domain) && !columnHandle.isMetadataColumn());
            // Iceberg matches each file's partition against value sets of any size
            TupleDomain<IcebergColumnHandle> partitionDynamicFilterPredicate = convertibleDynamicFilterPredicate
                    .filter((columnHandle, _) -> partitionSourceColumnIds.contains(columnHandle.getId()));
            // Other value sets above the Iceberg limit are pushed down as their span and matched exactly in processFileScanTask
            this.pushedDownDynamicFilterPredicate = convertibleDynamicFilterPredicate
                    .filter((columnHandle, _) -> !partitionSourceColumnIds.contains(columnHandle.getId()))
                    .simplify(ICEBERG_IN_PREDICATE_LIMIT)
                    .intersect(partitionDynamicFilterPredicate);

            TupleDomain<IcebergColumnHandle> effectivePredicate = TupleDomain.intersect(
                    ImmutableList.of(
                            dataColumnPredicate,
                            tableHandle.getUnenforcedPredicate().filter((column, _) -> !column.isMetadataColumn()),
                            pushedDownDynamicFilterPredicate));

            if (effectivePredicate.isNone()) {
                finish();
                return ImmutableList.of();
            }

            // The schema of the scan has the projected columns only
            Schema tableSchema = SchemaParser.fromJson(tableHandle.getTableSchemaJson());
            Expression filterExpression = toIcebergExpression(effectivePredicate, tableSchema);
            TupleDomain<IcebergColumnHandle> partitionDynamicFilterSpans = partitionDynamicFilterPredicate.simplify(ICEBERG_IN_PREDICATE_LIMIT);
            if (!partitionDynamicFilterSpans.equals(partitionDynamicFilterPredicate)) {
                // Spans of large partition value sets let Iceberg prune by manifest summaries and file statistics
                filterExpression = and(filterExpression, toIcebergExpression(partitionDynamicFilterSpans, tableSchema));
            }
            TupleDomain<IcebergColumnHandle> bucketColumnValues = getBucketColumnValues(effectivePredicate, specsById.values());
            if (!bucketColumnValues.isAll()) {
                // Iceberg prunes buckets by values of bucket source columns but not by their ranges
                filterExpression = and(filterExpression, toIcebergExpression(bucketColumnValues, tableSchema));
            }
            Scan scan = (Scan) tableScan.filter(filterExpression);
            // Use stats to populate fileStatisticsDomain if there are predicated columns. Otherwise, skip them.
            if (!predicatedColumnIds.isEmpty()) {
                Schema schema = tableScan.schema();
                scan = (Scan) scan.includeColumnStats(
                        predicatedColumnIds.stream()
                                .map(schema::findColumnName)
                                // Newly added column may not be found in current snapshot schema until new files are added
                                .filter(Objects::nonNull)
                                .collect(toImmutableList()));
            }

            synchronized (closer) {
                checkState(!closed, "split source is closed");
                this.fileScanIterable = closer.register(scan.planFiles());
                Optional<DataSize> sessionSplitSize = getSplitSize(session);
                // Row group merging is only enabled when the split size is explicitly configured.
                // If a writer set read.split.target-size on the table, they may rely on
                // Iceberg's default one-split-per-row-group behavior. Merging is a Trino-specific
                // behavior, so we only enable it when the user explicitly opts in.
                this.splitSizeOverridden = sessionSplitSize.isPresent();
                this.targetSplitSize = sessionSplitSize
                        .map(DataSize::toBytes)
                        .orElseGet(tableScan::targetSplitSize);
                this.fileScanIterator = closer.register(fileScanIterable.iterator());
                this.fileTasksIterator = emptyIterator();
            }
        }

        if (dynamicFilterPredicate.isNone()) {
            finish();
            return ImmutableList.of();
        }
        Domain fullLastUpdatedSequenceNumberDomain = lastUpdatedSequenceNumberDomain.intersect(
                dynamicFilterPredicate.getDomain(lastUpdatedSequenceNumberColumnHandle(), BIGINT));
        if (fullLastUpdatedSequenceNumberDomain.isNone()) {
            finish();
            return ImmutableList.of();
        }
        boolean needsDynamicFilterPruning = !dynamicFilterPredicate.isAll() && !dynamicFilterPredicate.equals(pushedDownDynamicFilterPredicate);
        DynamicFilterContext dynamicFilterContext = new DynamicFilterContext(
                dynamicFilterPredicate,
                pathDomain.intersect(getPathDomain(dynamicFilterPredicate)),
                fileModifiedTimeDomain.intersect(getFileModifiedTimeDomain(dynamicFilterPredicate)),
                fullLastUpdatedSequenceNumberDomain,
                needsDynamicFilterPruning);

        List<ConnectorSplit> splits = new ArrayList<>(maxSize);
        while (splits.size() < maxSize && (fileTasksIterator.hasNext() || fileScanIterator.hasNext())) {
            if (!fileTasksIterator.hasNext()) {
                if (limit.isPresent() && limit.orElseThrow() <= outputRowsLowerBound) {
                    finish();
                    break;
                }

                List<FileScanTaskWithContext> fileScanTasks = processFileScanTask(dynamicFilterContext);
                if (fileScanTasks.isEmpty()) {
                    continue;
                }

                fileTasksIterator = prepareFileTasksIterator(fileScanTasks);
                // In theory, .split() could produce empty iterator, so let's evaluate the outer loop condition again.
                continue;
            }
            splits.add(toIcebergSplit(fileTasksIterator.next()));
        }
        if (!fileScanIterator.hasNext() && !fileTasksIterator.hasNext()) {
            finish();
        }
        return splits;
    }

    // Expands ranges on bucket source columns into values, up to each column's values limit
    private static TupleDomain<IcebergColumnHandle> getBucketColumnValues(TupleDomain<IcebergColumnHandle> predicate, Collection<PartitionSpec> partitionSpecs)
    {
        Map<Integer, Integer> valuesLimits = new HashMap<>();
        for (PartitionSpec partitionSpec : partitionSpecs) {
            for (PartitionField partitionField : partitionSpec.fields()) {
                Matcher matcher = ICEBERG_BUCKET_PATTERN.matcher(partitionField.transform().toString());
                if (matcher.matches()) {
                    int valuesLimit = saturatedCast(max(parseInt(matcher.group(1)) * BUCKETS_EXPLORATION_LIMIT_FACTOR, BUCKETS_EXPLORATION_GUARANTEED_LIMIT));
                    valuesLimits.merge(partitionField.sourceId(), valuesLimit, Math::max);
                }
            }
        }
        return predicate.transformDomains((columnHandle, domain) -> {
            Integer valuesLimit = valuesLimits.get(columnHandle.getId());
            if (valuesLimit == null || domain.isNullableDiscreteSet()) {
                return Domain.all(domain.getType());
            }
            return domain.getValues().tryExpandRanges(valuesLimit)
                    .map(values -> Domain.create(ValueSet.copyOf(domain.getType(), values), domain.isNullAllowed()))
                    .orElseGet(() -> Domain.all(domain.getType()));
        });
    }

    private synchronized Iterator<FileScanTaskWithContext> prepareFileTasksIterator(List<FileScanTaskWithContext> fileScanTasks)
    {
        ImmutableList.Builder<FileScanTaskWithContext> scanTaskBuilder = ImmutableList.builder();
        for (FileScanTaskWithContext fileScanTaskWithDomain : fileScanTasks) {
            FileScanTask wholeFileTask = fileScanTaskWithDomain.fileScanTask();
            if (recordScannedFiles) {
                // Equality deletes can be either global (written with an unpartitioned spec) or partition-scoped
                // (written with a partitioned spec). Global equality deletes apply across all partitions and can only
                // be cleaned up when the whole table is optimized.
                // Equality and position deletes may apply to many files, however position deletes are always local to a partition
                // https://github.com/apache/iceberg/blob/70c506ebad2dfc6d61b99c05efd59e884282bfa6/core/src/main/java/org/apache/iceberg/deletes/DeleteGranularity.java#L61
                // OPTIMIZE supports only enforced predicates which select whole partitions, so if there is no path or fileModifiedTime predicate, then we can clean up deletes
                List<org.apache.iceberg.DeleteFile> fullyAppliedDeletes = wholeFileTask.deletes().stream()
                        .filter(deleteFile -> switch (deleteFile.content()) {
                            case POSITION_DELETES -> isUnconstrainedPathAndTimeDomain();
                            case EQUALITY_DELETES -> {
                                if (specsById.get(deleteFile.specId()).isUnpartitioned()) {
                                    yield tableHandle.getEnforcedPredicate().isAll();
                                }
                                yield isUnconstrainedPathAndTimeDomain();
                            }
                            case DATA, DATA_MANIFEST, DELETE_MANIFEST -> throw new IllegalStateException("Unexpected delete file: " + deleteFile);
                        })
                        .collect(toImmutableList());
                scannedFiles.add(new DataFileWithDeleteFiles(wholeFileTask.file(), fullyAppliedDeletes));
            }

            boolean fileHasNoDeletions = wholeFileTask.deletes().isEmpty();
            if (fileHasNoDeletions) {
                // There were no deletions, so we will produce splits covering the whole file
                outputRowsLowerBound = saturatedAdd(outputRowsLowerBound, wholeFileTask.file().recordCount());
            }

            if (fileHasNoDeletions && noDataColumnsProjected(wholeFileTask)) {
                scanTaskBuilder.add(fileScanTaskWithDomain);
            }
            else {
                scanTaskBuilder.addAll(fileScanTaskWithDomain.split(targetSplitSize, splitSizeOverridden));
            }
        }
        return scanTaskBuilder.build().iterator();
    }

    private boolean isUnconstrainedPathAndTimeDomain()
    {
        return pathDomain.isAll() && fileModifiedTimeDomain.isAll();
    }

    private synchronized List<FileScanTaskWithContext> processFileScanTask(DynamicFilterContext dynamicFilterContext)
    {
        FileScanTask wholeFileTask = fileScanIterator.next();
        boolean fileHasNoDeletions = wholeFileTask.deletes().isEmpty();
        if (pruneFileScanTask(wholeFileTask, fileHasNoDeletions, dynamicFilterContext)) {
            return ImmutableList.of();
        }
        FileScanTaskWithContext fileScanTaskWithDomain = createFileScanTaskWithContext(wholeFileTask, this.predicatedColumnIds);
        if (dynamicFilterContext.needsPruning() && !fileScanTaskWithDomain.fileStatisticsDomain().overlaps(dynamicFilterContext.predicate())) {
            return ImmutableList.of();
        }

        if (!recordScannedFiles || scannedFilesByPartition == null) {
            return ImmutableList.of(fileScanTaskWithDomain);
        }

        // Assess if the partition that wholeFileTask belongs to should be included for OPTIMIZE
        // If file was partitioned under an old spec, OPTIMIZE may be able to merge it with another file under new partitioning spec
        // We don't know which partition of new spec this file belongs to, so we include all files in OPTIMIZE
        PartitionSpec spec = getFileScanPartitionSpec(wholeFileTask, specsById);
        if (currentSpecId != spec.specId()) {
            Stream<FileScanTaskWithContext> allQueuedTasks = scannedFilesByPartition.values().stream()
                    .filter(Optional::isPresent)
                    .map(Optional::get);
            scannedFilesByPartition = null;
            return Stream.concat(allQueuedTasks, Stream.of(fileScanTaskWithDomain)).collect(toImmutableList());
        }
        StructLikeWrapperWithFieldIdToIndex structLikeWrapperWithFieldIdToIndex = createStructLikeWrapper(spec, wholeFileTask.file().partition());
        Optional<FileScanTaskWithContext> alreadyQueuedFileTask = scannedFilesByPartition.get(structLikeWrapperWithFieldIdToIndex);
        if (alreadyQueuedFileTask != null) {
            // Optional.empty() is a marker for partitions where we've seen enough files to avoid skipping them from OPTIMIZE
            if (alreadyQueuedFileTask.isEmpty()) {
                return ImmutableList.of(fileScanTaskWithDomain);
            }
            scannedFilesByPartition.put(structLikeWrapperWithFieldIdToIndex, Optional.empty());
            return ImmutableList.of(alreadyQueuedFileTask.get(), fileScanTaskWithDomain);
        }
        // If file has no deletions, and it's the only file seen so far for the partition
        // then we skip it from splits generation unless we encounter another file in the same partition
        if (fileHasNoDeletions) {
            scannedFilesByPartition.put(structLikeWrapperWithFieldIdToIndex, Optional.of(fileScanTaskWithDomain));
            return ImmutableList.of();
        }
        scannedFilesByPartition.put(structLikeWrapperWithFieldIdToIndex, Optional.empty());
        return ImmutableList.of(fileScanTaskWithDomain);
    }

    private synchronized boolean pruneFileScanTask(FileScanTask wholeFileTask, boolean fileHasNoDeletions, DynamicFilterContext dynamicFilterContext)
    {
        BaseFileScanTask fileScanTask = (BaseFileScanTask) wholeFileTask;
        if (fileHasNoDeletions &&
                maxScannedFileSizeInBytes.isPresent() &&
                fileScanTask.file().fileSizeInBytes() > maxScannedFileSizeInBytes.orElseThrow()) {
            return true;
        }

        PartitionSpec partitionSpec = getFileScanPartitionSpec(fileScanTask, specsById);
        if (!partitionFieldPredicate.isAll() && !partitionFieldPredicate.matches(partitionSpec, fileScanTask.partition())) {
            return true;
        }
        Domain fullPathDomain = dynamicFilterContext.fullPathDomain();
        if (!fullPathDomain.isAll() && !fullPathDomain.includesNullableValue(utf8Slice(fileScanTask.file().location()))) {
            return true;
        }
        Domain fullLastUpdatedSequenceNumberDomain = dynamicFilterContext.fullLastUpdatedSequenceNumberDomain();
        if (!fullLastUpdatedSequenceNumberDomain.isAll()) {
            Long dataSequenceNumber = fileScanTask.file().dataSequenceNumber();
            if (dataSequenceNumber != null) {
                Long fileSequenceNumber = fileScanTask.file().fileSequenceNumber();
                long upperBoundSequenceNumber = fileSequenceNumber != null ? max(dataSequenceNumber, fileSequenceNumber) : dataSequenceNumber;
                if (!canMatchSequenceNumberUpperBound(fullLastUpdatedSequenceNumberDomain, upperBoundSequenceNumber)) {
                    return true;
                }
            }
        }
        Domain fullFileModifiedTimeDomain = dynamicFilterContext.fullFileModifiedTimeDomain();
        if (!fullFileModifiedTimeDomain.isAll()) {
            long fileModifiedTime = getModificationTime(fileScanTask.file().location(), fileSystemFactory.create(session.getIdentity(), tableCredentials));
            if (!fullFileModifiedTimeDomain.includesNullableValue(packDateTimeWithZone(fileModifiedTime, UTC_KEY))) {
                return true;
            }
        }

        Schema fileSchema = fileScanTask.schema();
        Map<Integer, Optional<String>> partitionKeys = getPartitionKeys(fileScanTask.partition(), partitionSpec);

        Set<IcebergColumnHandle> identityPartitionColumns = partitionKeys.keySet().stream()
                .map(fieldId -> getColumnHandle(fileSchema.findField(fieldId), typeManager))
                .collect(toImmutableSet());

        Supplier<Map<ColumnHandle, NullableValue>> partitionValues = memoize(() -> getPartitionValues(identityPartitionColumns, partitionKeys));

        if (dynamicFilterContext.needsPruning() && !partitionMatchesPredicate(identityPartitionColumns, partitionValues, dynamicFilterContext.predicate())) {
            return true;
        }

        return !partitionConstraintMatcher.matches(identityPartitionColumns, partitionValues);
    }

    private static boolean canMatchSequenceNumberUpperBound(Domain domain, long upperBoundSequenceNumber)
    {
        if (domain.isAll()) {
            return true;
        }
        ValueSet values = domain.getValues();
        if (values.isNone()) {
            return false;
        }
        Range span = values.getRanges().getSpan();
        if (span.isLowUnbounded()) {
            return true;
        }
        long lowValue = (long) span.getLowBoundedValue();
        return span.isLowInclusive() ? upperBoundSequenceNumber >= lowValue : upperBoundSequenceNumber > lowValue;
    }

    // dynamic filter state shared by every file of one batch
    private record DynamicFilterContext(
            TupleDomain<IcebergColumnHandle> predicate,
            Domain fullPathDomain,
            Domain fullFileModifiedTimeDomain,
            Domain fullLastUpdatedSequenceNumberDomain,
            boolean needsPruning)
    {
        private DynamicFilterContext
        {
            requireNonNull(predicate, "predicate is null");
            requireNonNull(fullPathDomain, "fullPathDomain is null");
            requireNonNull(fullFileModifiedTimeDomain, "fullFileModifiedTimeDomain is null");
            requireNonNull(fullLastUpdatedSequenceNumberDomain, "fullLastUpdatedSequenceNumberDomain is null");
        }
    }

    private boolean noDataColumnsProjected(FileScanTask fileScanTask)
    {
        return getFileScanPartitionSpec(fileScanTask, specsById).fields().stream()
                .filter(partitionField -> partitionField.transform().isIdentity())
                .map(PartitionField::sourceId)
                .collect(toImmutableSet())
                .containsAll(projectedBaseColumns);
    }

    private synchronized void finish()
    {
        closeInternal(false);
        this.finished = true;
        this.fileScanIterable = CloseableIterable.empty();
        this.fileScanIterator = CloseableIterator.empty();
        this.fileTasksIterator = emptyIterator();
    }

    @Override
    public boolean isFinished()
    {
        return finished;
    }

    @Override
    public long getRequestedDynamicFilterWaitTimeoutMillis()
    {
        return getDynamicFilteringWaitTimeout(session).toMillis();
    }

    @Override
    public Optional<List<Object>> getTableExecuteSplitsInfo()
    {
        checkState(isFinished(), "Split source must be finished before TableExecuteSplitsInfo is read");
        if (!recordScannedFiles) {
            return Optional.empty();
        }
        long filesSkipped = 0;
        List<Object> splitsInfo;
        synchronized (this) {
            if (scannedFilesByPartition != null) {
                filesSkipped = scannedFilesByPartition.values().stream()
                        .filter(Optional::isPresent)
                        .count();
                scannedFilesByPartition = null;
            }
            splitsInfo = ImmutableList.copyOf(scannedFiles.build());
        }
        log.info("Generated %d splits, skipped %d files for OPTIMIZE", splitsInfo.size(), filesSkipped);
        return Optional.of(splitsInfo);
    }

    @Override
    public Metrics getMetrics()
    {
        ScanReport scanReport = metricsReporter.scanReport();
        if (scanReport == null) {
            return Metrics.EMPTY;
        }
        ScanMetricsResult scanMetrics = scanReport.scanMetrics();
        return new Metrics(ImmutableMap.<String, Metric<?>>builder()
                .put("scanPlanningDuration", new DurationTiming(Duration.succinctDuration(scanMetrics.totalPlanningDuration().totalDuration().toMillis(), MILLISECONDS)))
                .put("projectedFieldIds", new IntList(scanReport.projectedFieldIds()))
                .put("dataFiles", new LongCount(scanMetrics.resultDataFiles().value()))
                .put("dataFileSizeBytes", new LongCount(scanMetrics.totalFileSizeInBytes().value()))
                .put("deleteFileSizeBytes", new LongCount(scanMetrics.totalDeleteFileSizeInBytes().value()))
                .put("dataManifests", new LongCount(scanMetrics.scannedDataManifests().value()))
                .put("skippedDataManifests", new LongCount(scanMetrics.skippedDataManifests().value()))
                .put("deleteManifests", new LongCount(scanMetrics.scannedDeleteManifests().value()))
                .put("skippedDeleteManifests", new LongCount(scanMetrics.skippedDeleteManifests().value()))
                .put("equalityDeleteFiles", new LongCount(scanMetrics.equalityDeleteFiles().value()))
                .put("positionalDeleteFiles", new LongCount(scanMetrics.positionalDeleteFiles().value()))
                .put("deletionVectorFiles", new LongCount(scanMetrics.dvs().value()))
                .buildOrThrow());
    }

    @Override
    public void close()
    {
        closeInternal(true);
    }

    private void closeInternal(boolean interruptIfRunning)
    {
        synchronized (closer) {
            if (!closed) {
                closed = true;
                // don't cancel the current batch future during normal finishing cleanup
                if (interruptIfRunning && currentBatchFuture != null) {
                    currentBatchFuture.cancel(true);
                }
                // release the reference to the current future unconditionally to avoid OOMs
                currentBatchFuture = null;
                try {
                    closer.close();
                }
                catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            }
        }
    }

    private FileScanTaskWithContext createFileScanTaskWithContext(FileScanTask wholeFileTask, Set<Integer> predicatedColumnIds)
    {
        verify(predicatedColumnIds != null, "predicatedColumnIds is null");
        List<NestedField> predicatedFields = wholeFileTask.schema().columns().stream()
                .filter(field -> predicatedColumnIds.contains(field.fieldId()))
                .collect(toImmutableList());
        List<IcebergColumnHandle> predicatedColumns = predicatedFields.stream()
                .map(field -> getColumnHandle(field, typeManager))
                .collect(toImmutableList());
        List<DeleteFile> deleteFiles = wholeFileTask.deletes().stream()
                .peek(file -> verifyDeletionVectorReferencesDataFile(wholeFileTask, file))
                .map(file -> DeleteFile.fromIceberg(file, deleteFileDecryptionData(
                        file.format(),
                        file.location(),
                        file.fileSizeInBytes(),
                        file.keyMetadata(),
                        fileIo,
                        encryptionManager)))
                .collect(toImmutableList());
        return new FileScanTaskWithContext(
                wholeFileTask,
                createFileStatisticsDomain(
                        // Read the bounds as the type of these columns rather than of the scan. Changing the type of a column creates no snapshot,
                        // so until the next one the scan of the current snapshot keeps the older schema, while its tasks have the new one
                        predicatedFields.stream().collect(toImmutableMap(NestedField::fieldId, NestedField::type)),
                        wholeFileTask.file().lowerBounds(),
                        wholeFileTask.file().upperBounds(),
                        wholeFileTask.file().nullValueCounts(),
                        wholeFileTask.file().nanValueCounts(),
                        predicatedColumns),
                parquetFileDecryptionData(
                        wholeFileTask.file().format(),
                        wholeFileTask.file().location(),
                        wholeFileTask.file().fileSizeInBytes(),
                        wholeFileTask.file().keyMetadata(),
                        fileIo,
                        encryptionManager),
                deleteFiles);
    }

    private record FileScanTaskWithContext(
            FileScanTask fileScanTask,
            TupleDomain<IcebergColumnHandle> fileStatisticsDomain,
            Optional<ParquetFileDecryptionData> parquetFileDecryptionData,
            List<DeleteFile> deleteFiles)
    {
        Iterator<FileScanTaskWithContext> split(long targetSplitSize, boolean mergeAdjacent)
        {
            Iterator<FileScanTaskWithContext> splits = Iterators.transform(
                    fileScanTask().split(targetSplitSize).iterator(),
                    task -> new FileScanTaskWithContext(task, fileStatisticsDomain, parquetFileDecryptionData, deleteFiles));
            if (!mergeAdjacent) {
                return splits;
            }
            PeekingIterator<FileScanTaskWithContext> peekingSplits = Iterators.peekingIterator(splits);
            ImmutableList.Builder<FileScanTaskWithContext> merged = ImmutableList.builder();
            while (peekingSplits.hasNext()) {
                FileScanTaskWithContext current = peekingSplits.next();
                while (peekingSplits.hasNext() && canMerge(current, peekingSplits.peek(), targetSplitSize)) {
                    current = new FileScanTaskWithContext(
                            merge(current, peekingSplits.next()),
                            fileStatisticsDomain,
                            parquetFileDecryptionData,
                            deleteFiles);
                }
                merged.add(current);
            }
            return merged.build().iterator();
        }

        private static boolean canMerge(FileScanTaskWithContext current, FileScanTaskWithContext next, long targetSplitSize)
        {
            FileScanTask currentTask = current.fileScanTask();
            FileScanTask nextTask = next.fileScanTask();
            return currentTask instanceof MergeableScanTask<?> mergeable
                    && mergeable.canMerge(nextTask)
                    && currentTask.length() + nextTask.length() <= targetSplitSize;
        }

        @SuppressWarnings("unchecked")
        private static FileScanTask merge(FileScanTaskWithContext current, FileScanTaskWithContext next)
        {
            return ((MergeableScanTask<FileScanTask>) current.fileScanTask()).merge(next.fileScanTask());
        }
    }

    @VisibleForTesting
    public static Optional<FileDecryptionData> deleteFileDecryptionData(
            FileFormat fileFormat,
            String location,
            long fileSizeInBytes,
            @Nullable ByteBuffer keyMetadata,
            FileIO fileIo,
            EncryptionManager encryptionManager)
    {
        if (fileFormat == PUFFIN) {
            return nativeKeyMetadata(location, fileSizeInBytes, keyMetadata, fileIo, encryptionManager).map(nativeKeyMetadata -> {
                // Workers open deletion vectors with the file size, which must match the
                // encrypted length
                Long fileLength = nativeKeyMetadata.fileLength();
                if (fileLength == null || fileLength != fileSizeInBytes) {
                    throw new TrinoException(ICEBERG_BAD_DATA, "Encrypted file length in key metadata (%s) does not match file size (%s): %s".formatted(fileLength, fileSizeInBytes, location));
                }
                return new DeletionVectorDecryptionData(encryptionKey(nativeKeyMetadata), aadPrefix(nativeKeyMetadata), fileLength);
            });
        }
        return parquetFileDecryptionData(fileFormat, location, fileSizeInBytes, keyMetadata, fileIo, encryptionManager).map(FileDecryptionData.class::cast);
    }

    @VisibleForTesting
    public static Optional<ParquetFileDecryptionData> parquetFileDecryptionData(
            FileFormat fileFormat,
            String location,
            long fileSizeInBytes,
            @Nullable ByteBuffer keyMetadata,
            FileIO fileIo,
            EncryptionManager encryptionManager)
    {
        requireNonNull(fileFormat, "fileFormat is null");
        if (keyMetadata != null && fileFormat != PARQUET) {
            throw new TrinoException(NOT_SUPPORTED, "Reading encrypted non-Parquet file is not supported: " + location);
        }
        return nativeKeyMetadata(location, fileSizeInBytes, keyMetadata, fileIo, encryptionManager)
                .map(nativeKeyMetadata -> new ParquetFileDecryptionData(encryptionKey(nativeKeyMetadata), aadPrefix(nativeKeyMetadata)));
    }

    private static Optional<NativeEncryptionKeyMetadata> nativeKeyMetadata(
            String location,
            long fileSizeInBytes,
            @Nullable ByteBuffer keyMetadata,
            FileIO fileIo,
            EncryptionManager encryptionManager)
    {
        requireNonNull(location, "location is null");
        requireNonNull(fileIo, "fileIo is null");
        requireNonNull(encryptionManager, "encryptionManager is null");

        if (keyMetadata == null) {
            return Optional.empty();
        }

        EncryptedInputFile encryptedInputFile = encryptedInput(fileIo.newInputFile(location, fileSizeInBytes), keyMetadata.duplicate());
        InputFile inputFile = encryptionManager.decrypt(encryptedInputFile);

        if (!(inputFile instanceof NativeEncryptionInputFile nativeEncryptionInputFile)) {
            throw new TrinoException(NOT_SUPPORTED, "Reading file with non-native encryption is not supported: " + location);
        }
        return Optional.of(nativeEncryptionInputFile.keyMetadata());
    }

    private static byte[] encryptionKey(NativeEncryptionKeyMetadata nativeKeyMetadata)
    {
        return toByteArray(requireNonNull(nativeKeyMetadata.encryptionKey(), "native encryption key is null"));
    }

    private static byte[] aadPrefix(NativeEncryptionKeyMetadata nativeKeyMetadata)
    {
        return toByteArray(requireNonNull(nativeKeyMetadata.aadPrefix(), "native AAD prefix is null"));
    }

    @VisibleForTesting
    static TupleDomain<IcebergColumnHandle> createFileStatisticsDomain(
            Map<Integer, ? extends Type> fieldIdToType,
            @Nullable Map<Integer, ByteBuffer> lowerBounds,
            @Nullable Map<Integer, ByteBuffer> upperBounds,
            @Nullable Map<Integer, Long> nullValueCounts,
            @Nullable Map<Integer, Long> nanValueCounts,
            List<IcebergColumnHandle> predicatedColumns)
    {
        ImmutableMap.Builder<IcebergColumnHandle, Domain> domainBuilder = ImmutableMap.builder();
        for (IcebergColumnHandle column : predicatedColumns) {
            int fieldId = column.getId();
            boolean mayContainNulls;
            if (nullValueCounts == null) {
                mayContainNulls = true;
            }
            else {
                Long nullValueCount = nullValueCounts.get(fieldId);
                mayContainNulls = nullValueCount == null || nullValueCount > 0;
            }
            // The bounds of a variant are for its shredded fields
            if (!column.getType().isOrderable()) {
                domainBuilder.put(column, Domain.create(ValueSet.all(column.getType()), mayContainNulls));
                continue;
            }
            Long nanValueCount = nanValueCounts == null ? null : nanValueCounts.get(fieldId);
            boolean mayContainNaN = nanValueCount == null || nanValueCount > 0;
            Type type = fieldIdToType.get(fieldId);
            domainBuilder.put(
                    column,
                    domainForStatistics(
                            column,
                            type,
                            lowerBounds == null ? null : fromByteBuffer(type, lowerBounds.get(fieldId)),
                            upperBounds == null ? null : fromByteBuffer(type, upperBounds.get(fieldId)),
                            mayContainNulls,
                            mayContainNaN));
        }
        return TupleDomain.withColumnDomains(domainBuilder.buildOrThrow());
    }

    private static Domain domainForStatistics(
            IcebergColumnHandle columnHandle,
            Type statisticsIcebergType,
            @Nullable Object lowerBound,
            @Nullable Object upperBound,
            boolean mayContainNulls,
            boolean mayContainNaN)
    {
        io.trino.spi.type.Type type = columnHandle.getType();
        if (lowerBound == null && upperBound == null) {
            return Domain.create(ValueSet.all(type), mayContainNulls);
        }

        Range statisticsRange;
        if (lowerBound != null && upperBound != null) {
            statisticsRange = Range.range(
                    type,
                    convertIcebergValueToTrino(statisticsIcebergType, lowerBound),
                    true,
                    convertIcebergValueToTrino(statisticsIcebergType, upperBound),
                    true);
        }
        else if (upperBound != null) {
            statisticsRange = Range.lessThanOrEqual(type, convertIcebergValueToTrino(statisticsIcebergType, upperBound));
        }
        else {
            statisticsRange = Range.greaterThanOrEqual(type, convertIcebergValueToTrino(statisticsIcebergType, lowerBound));
        }
        ValueSet values = ValueSet.ofRanges(statisticsRange);
        // Iceberg bounds exclude NaN, so only an explicit zero count can rule it out.
        if (mayContainNaN && typeHasNaN(type)) {
            values = values.union(ValueSet.of(type, nanValue(type)));
        }
        return Domain.create(values, mayContainNulls);
    }

    private static class PartitionConstraintMatcher
    {
        private final NonEvictableCache<Map<ColumnHandle, NullableValue>, Boolean> partitionConstraintResults;
        private final ConnectorExpressionEvaluator.Prepared prepared;
        private final ConnectorExpression expression;
        private final Map<String, ColumnHandle> assignments;

        private PartitionConstraintMatcher(Constraint constraint, ConnectorExpressionEvaluator evaluator, ConnectorSession session)
        {
            verify(constraint.getSummary().isAll());
            this.expression = constraint.getExpression();
            this.assignments = constraint.getAssignments();
            this.prepared = evaluator.prepare(session, expression);
            this.partitionConstraintResults = buildNonEvictableCache(CacheBuilder.newBuilder().maximumSize(1000));
        }

        boolean matches(
                Set<IcebergColumnHandle> identityPartitionColumns,
                Supplier<Map<ColumnHandle, NullableValue>> partitionValuesSupplier)
        {
            if (Constant.TRUE.equals(expression)) {
                return true;
            }
            Set<String> arguments = prepared.getArguments();
            Set<ColumnHandle> expressionColumns = arguments.stream()
                    .map(assignments::get)
                    .collect(toImmutableSet());
            Set<ColumnHandle> relevantPartitionColumns = intersection(expressionColumns, identityPartitionColumns);
            if (relevantPartitionColumns.isEmpty()) {
                return true;
            }
            Map<ColumnHandle, NullableValue> partitionValues = partitionValuesSupplier.get();
            return uncheckedCacheGet(
                    partitionConstraintResults,
                    ImmutableMap.copyOf(Maps.filterKeys(partitionValues, relevantPartitionColumns::contains)),
                    () -> {
                        ImmutableMap.Builder<String, NullableValue> bindings = ImmutableMap.builder();
                        for (String argument : arguments) {
                            NullableValue value = partitionValues.get(assignments.get(argument));
                            if (value != null) {
                                bindings.put(argument, value);
                            }
                        }
                        return switch (prepared.tryEvaluate(bindings.buildOrThrow())) {
                            case EvaluationResult.Value(var value) -> Boolean.TRUE.equals(value);
                            case EvaluationResult.NoResult _ -> true;
                        };
                    });
        }
    }

    @VisibleForTesting
    static boolean partitionMatchesPredicate(
            Set<IcebergColumnHandle> identityPartitionColumns,
            Supplier<Map<ColumnHandle, NullableValue>> partitionValues,
            TupleDomain<IcebergColumnHandle> dynamicFilterPredicate)
    {
        if (dynamicFilterPredicate.isNone()) {
            return false;
        }
        Map<IcebergColumnHandle, Domain> domains = dynamicFilterPredicate.getDomains().orElseThrow();

        for (IcebergColumnHandle partitionColumn : identityPartitionColumns) {
            Domain allowedDomain = domains.get(partitionColumn);
            if (allowedDomain != null) {
                if (!allowedDomain.includesNullableValue(partitionValues.get().get(partitionColumn).getValue())) {
                    return false;
                }
            }
        }
        return true;
    }

    @GuardedBy("this")
    private IcebergSplit toIcebergSplit(FileScanTaskWithContext taskWithDomain)
    {
        FileScanTask task = taskWithDomain.fileScanTask();
        PartitionSpec partitionSpec = getFileScanPartitionSpec(task, specsById);

        Optional<String> affinityKey = splitAffinityProvider.getKey(task.file().location(), task.start(), task.length());
        return new IcebergSplit(
                task.file().location(),
                task.start(),
                task.length(),
                task.file().fileSizeInBytes(),
                task.file().recordCount(),
                IcebergFileFormat.fromIceberg(task.file().format()),
                partitionSpec.specId(),
                getPartitionBlockValues(task, partitionSpec, typeManager),
                taskWithDomain.deleteFiles(),
                SplitWeight.fromProportion(clamp(getSplitWeight(task), minimumAssignedSplitWeight, 1.0)),
                taskWithDomain.fileStatisticsDomain(),
                affinityKey,
                task.file().dataSequenceNumber() == null ? OptionalLong.empty() : OptionalLong.of(task.file().dataSequenceNumber()),
                task.file().firstRowId() == null ? OptionalLong.empty() : OptionalLong.of(task.file().firstRowId()),
                taskWithDomain.parquetFileDecryptionData());
    }

    private static List<Block> getPartitionBlockValues(FileScanTask task, PartitionSpec spec, TypeManager typeManager)
    {
        StructLike partition = task.file().partition();
        List<PartitionField> fields = spec.fields();

        ImmutableList.Builder<Block> partitionValues = ImmutableList.builder();
        for (int fieldIndex = 0; fieldIndex < fields.size(); fieldIndex++) {
            Type icebergType = spec.partitionType().field(fields.get(fieldIndex).fieldId()).type();
            Object partitionValue = convertIcebergValueToTrino(icebergType, partition.get(fieldIndex, Object.class));
            partitionValues.add(writeNativeValue(toTrinoType(icebergType, typeManager), partitionValue));
        }
        return partitionValues.build();
    }

    private static void verifyDeletionVectorReferencesDataFile(FileScanTask task, org.apache.iceberg.DeleteFile deleteFile)
    {
        if (deleteFile.format() != FileFormat.PUFFIN || deleteFile.contentOffset() == null || deleteFile.contentSizeInBytes() == null) {
            // not a DV blob
            return;
        }

        String referenced = deleteFile.referencedDataFile();
        verify(referenced != null, "Deletion vector is missing referencedDataFile: %s", deleteFile.location());

        verify(referenced.equals(task.file().location()),
                "Deletion vector referencedDataFile mismatch: referenced=%s dataFile=%s dv=%s",
                referenced,
                task.file().location(),
                deleteFile.location());
    }

    @GuardedBy("this")
    private double getSplitWeight(FileScanTask task)
    {
        double dataWeight = (double) task.length() / targetSplitSize;
        double weight = dataWeight;
        if (task.deletes().stream().anyMatch(deleteFile -> deleteFile.content() == POSITION_DELETES)) {
            // Presence of each data position is looked up in a combined bitmap of deleted positions
            weight += dataWeight;
        }

        long equalityDeletes = task.deletes().stream()
                .filter(deleteFile -> deleteFile.content() == EQUALITY_DELETES)
                .mapToLong(ContentFile::recordCount)
                .sum();
        // Every row is a separate equality predicate that must be applied to all data rows
        weight += equalityDeletes * dataWeight;
        return weight;
    }
}
