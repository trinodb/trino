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

import com.google.common.base.VerifyException;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.json.JsonCodec;
import io.airlift.log.Logger;
import io.airlift.slice.Slice;
import io.airlift.units.DataSize;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.geospatial.serde.JtsGeometrySerde;
import io.trino.parquet.writer.VariantShreddingMode;
import io.trino.plugin.hive.RollbackAction;
import io.trino.plugin.hive.SortedWriteStagingDirectory;
import io.trino.plugin.iceberg.PartitionTransforms.ColumnTransform;
import io.trino.spi.Page;
import io.trino.spi.PageIndexer;
import io.trino.spi.PageIndexerFactory;
import io.trino.spi.PageSorter;
import io.trino.spi.TrinoException;
import io.trino.spi.block.ArrayBlockBuilder;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.ColumnarMap;
import io.trino.spi.block.MapBlockBuilder;
import io.trino.spi.block.RowBlockBuilder;
import io.trino.spi.block.SqlMap;
import io.trino.spi.block.SqlRow;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.connector.ConnectorPageSink;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.disk.DiskSpaceManager;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.LongTimestamp;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeManager;
import io.trino.spi.type.VarbinaryType;
import io.trino.spi.type.VarcharType;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.MetricsConfig;
import org.apache.iceberg.MetricsModes;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.io.LocationProvider;
import org.apache.iceberg.transforms.Transform;
import org.apache.iceberg.types.Type.PrimitiveType;
import org.apache.iceberg.types.TypeUtil;
import org.apache.iceberg.types.Types;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.Function;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Verify.verify;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.slice.Slices.wrappedBuffer;
import static io.trino.geospatial.serde.JtsGeometrySerde.OGC_CRS84_SRID;
import static io.trino.geospatial.serde.JtsGeometrySerde.ewkbToWkb;
import static io.trino.geospatial.serde.JtsGeometrySerde.extractSrid;
import static io.trino.plugin.hive.FileWriter.allBlocked;
import static io.trino.plugin.iceberg.GeoSpatialUtils.isGeospatialType;
import static io.trino.plugin.iceberg.IcebergErrorCode.ICEBERG_INVALID_METADATA;
import static io.trino.plugin.iceberg.IcebergErrorCode.ICEBERG_TOO_MANY_OPEN_PARTITIONS;
import static io.trino.plugin.iceberg.IcebergFileFormat.ORC;
import static io.trino.plugin.iceberg.IcebergFileFormat.PARQUET;
import static io.trino.plugin.iceberg.IcebergSessionProperties.getOrcWriterValidatePercentage;
import static io.trino.plugin.iceberg.IcebergSessionProperties.isSortedWritingEnabled;
import static io.trino.plugin.iceberg.IcebergUtil.getTopLevelColumns;
import static io.trino.plugin.iceberg.PartitionTransforms.getColumnTransform;
import static io.trino.plugin.iceberg.UnknownTypes.checkWriteSupported;
import static io.trino.plugin.iceberg.UnknownTypes.containsUnknown;
import static io.trino.plugin.iceberg.UnknownTypes.removeUnknown;
import static io.trino.plugin.iceberg.util.Timestamps.getTimestampTzMicros;
import static io.trino.plugin.iceberg.util.Timestamps.getTimestampTzNanos;
import static io.trino.plugin.iceberg.util.Timestamps.timestampToNanos;
import static io.trino.plugin.iceberg.util.Timestamps.timestampTzToMicros;
import static io.trino.plugin.iceberg.util.Timestamps.timestampTzToNanos;
import static io.trino.spi.StandardErrorCode.CONSTRAINT_VIOLATION;
import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.spi.block.ColumnarArray.toColumnarArray;
import static io.trino.spi.block.ColumnarMap.toColumnarMap;
import static io.trino.spi.block.RowBlock.getNullSuppressedRowFieldsFromBlock;
import static io.trino.spi.block.RowBlock.getRowFieldsFromBlock;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.Decimals.readBigDecimal;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TimeType.TIME_MICROS;
import static io.trino.spi.type.TimestampType.TIMESTAMP_MICROS;
import static io.trino.spi.type.TimestampType.TIMESTAMP_NANOS;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MICROS;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_NANOS;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_MICROSECOND;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.UuidType.UUID;
import static io.trino.spi.type.UuidType.trinoUuidToJavaUuid;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static java.lang.String.format;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.CompletableFuture.completedFuture;
import static java.util.concurrent.CompletableFuture.failedFuture;
import static org.apache.iceberg.FileContent.DATA;
import static org.apache.iceberg.TableProperties.METRICS_MODE_COLUMN_CONF_PREFIX;
import static org.apache.iceberg.TableProperties.WRITE_TARGET_FILE_SIZE_BYTES;

public class IcebergPageSink
        implements ConnectorPageSink
{
    private static final Logger LOG = Logger.get(IcebergPageSink.class);

    private final int maxOpenWriters;
    private final Schema outputSchema;
    // Iceberg spec requires omitting unknown type fields from Parquet and ORC files
    private final Optional<UnknownTypes.Projection> projection;
    private final Schema writerSchema;
    private final PartitionSpec partitionSpec;
    private final LocationProvider locationProvider;
    private final IcebergFileNameProvider fileNameProvider;
    private final IcebergFileWriterFactory fileWriterFactory;
    private final TrinoFileSystem fileSystem;
    private final JsonCodec<CommitTaskData> jsonCodec;
    private final ConnectorSession session;
    private final IcebergFileFormat fileFormat;
    private final MetricsConfig metricsConfig;
    private final PagePartitioner pagePartitioner;
    private final long targetMaxFileSizeBytes;
    private final long idleWriterMinFileSize;
    private final Map<String, String> storageProperties;
    private final int sortOrderId;
    private final DataSize sortingFileWriterBufferSize;
    private final Integer sortingFileWriterMaxOpenFiles;
    private final TrinoFileSystem tempFileSystem;
    private final Location tempDirectory;
    private final Optional<Path> localTempDirectory;
    private final TypeManager typeManager;
    private final PageSorter pageSorter;
    private final IcebergWriterCloser writerCloser;
    private final Executor writerCommitExecutor;
    @GuardedBy("this")
    private boolean aborted;
    @GuardedBy("this")
    private boolean finishing;
    @GuardedBy("this")
    private int nextWriterToFinish;
    private final DiskSpaceManager diskSpaceManager;
    private final List<Type> columnTypes;
    private final List<Type> writerColumnTypes;
    // Per sort field: index path in the writer schema from root struct to the leaf field (e.g. [1, 0] for top.nested)
    private final List<List<Integer>> sortIndexPaths;
    private final List<TrinoSortField> writerSortFields;
    // Maps column index to top-level types that contain geometry
    private final Map<Integer, org.apache.iceberg.types.Type> columnsWithGeometry;
    private final Map<Integer, Consumer<Block>> fixedLengthChecks;

    private final List<WriteContext> writers = new ArrayList<>();
    private final Collection<Slice> commitTasks = new ArrayList<>();
    private final List<Boolean> activeWriters = new ArrayList<>();

    private final AtomicLong writtenBytes = new AtomicLong();
    private volatile long memoryUsage;
    private final AtomicLong validationCpuNanos = new AtomicLong();
    private long currentOpenWriters;

    public IcebergPageSink(
            Schema outputSchema,
            PartitionSpec partitionSpec,
            LocationProvider locationProvider,
            IcebergFileNameProvider fileNameProvider,
            IcebergFileWriterFactory fileWriterFactory,
            PageIndexerFactory pageIndexerFactory,
            TrinoFileSystem fileSystem,
            List<IcebergColumnHandle> partitionColumns,
            JsonCodec<CommitTaskData> jsonCodec,
            ConnectorSession session,
            IcebergFileFormat fileFormat,
            Map<String, String> storageProperties,
            int maxOpenWriters,
            List<TrinoSortField> sortFields,
            int sortOrderId,
            DataSize targetMaxFileSize,
            DataSize sortingFileWriterBufferSize,
            int sortingFileWriterMaxOpenFiles,
            Optional<String> sortedWritingLocalStagingPath,
            TypeManager typeManager,
            PageSorter pageSorter,
            DiskSpaceManager diskSpaceManager,
            Executor writerCloseExecutor,
            Executor writerCommitExecutor)
    {
        requireNonNull(partitionColumns, "partitionColumns is null");
        this.outputSchema = requireNonNull(outputSchema, "outputSchema is null");
        this.projection = containsUnknown(outputSchema.asStruct())
                ? Optional.of(new UnknownTypes.Projection(outputSchema.asStruct()))
                : Optional.empty();
        this.writerSchema = projection.isPresent() ? removeUnknown(outputSchema) : outputSchema;
        this.partitionSpec = requireNonNull(partitionSpec, "partitionSpec is null");
        this.locationProvider = requireNonNull(locationProvider, "locationProvider is null");
        this.fileNameProvider = requireNonNull(fileNameProvider, "fileNameProvider is null");
        this.fileWriterFactory = requireNonNull(fileWriterFactory, "fileWriterFactory is null");
        this.fileSystem = requireNonNull(fileSystem, "fileSystem is null");
        this.jsonCodec = requireNonNull(jsonCodec, "jsonCodec is null");
        this.session = requireNonNull(session, "session is null");
        this.fileFormat = requireNonNull(fileFormat, "fileFormat is null");
        this.metricsConfig = createMetricsConfig(requireNonNull(storageProperties, "storageProperties is null"), outputSchema, metricsSortOrder(outputSchema, sortFields));
        this.maxOpenWriters = maxOpenWriters;
        this.pagePartitioner = new PagePartitioner(pageIndexerFactory, toPartitionColumns(partitionColumns, partitionSpec, outputSchema));
        this.targetMaxFileSizeBytes = getTargetMaxFileSizeBytes(storageProperties, targetMaxFileSize);
        this.idleWriterMinFileSize = IcebergSessionProperties.getIdleWriterMinFileSize(session);
        this.storageProperties = requireNonNull(storageProperties, "storageProperties is null");
        this.sortingFileWriterBufferSize = requireNonNull(sortingFileWriterBufferSize, "sortingFileWriterBufferSize is null");
        this.sortingFileWriterMaxOpenFiles = sortingFileWriterMaxOpenFiles;
        this.typeManager = requireNonNull(typeManager, "typeManager is null");
        this.pageSorter = requireNonNull(pageSorter, "pageSorter is null");
        this.writerCommitExecutor = requireNonNull(writerCommitExecutor, "writerCommitExecutor is null");
        this.diskSpaceManager = requireNonNull(diskSpaceManager, "diskSpaceManager is null");
        this.columnTypes = getTopLevelColumns(outputSchema, typeManager).stream()
                .map(IcebergColumnHandle::getType)
                .collect(toImmutableList());
        this.writerColumnTypes = projection.isPresent()
                ? getTopLevelColumns(writerSchema, typeManager).stream()
                  .map(IcebergColumnHandle::getType)
                  .collect(toImmutableList())
                : columnTypes;

        // Build mapping of top-level columns that contain geospatial values
        ImmutableMap.Builder<Integer, org.apache.iceberg.types.Type> columnsWithGeometry = ImmutableMap.builder();
        ImmutableMap.Builder<Integer, Consumer<Block>> fixedLengthChecks = ImmutableMap.builder();
        List<Types.NestedField> columns = outputSchema.columns();
        for (int i = 0; i < columns.size(); i++) {
            Types.NestedField field = columns.get(i);
            if (containsGeospatial(field.type())) {
                columnsWithGeometry.put(i, field.type());
            }
            int channel = i;
            fixedLengthCheck(outputSchema, field).ifPresent(check -> fixedLengthChecks.put(channel, check));
        }
        this.columnsWithGeometry = columnsWithGeometry.buildOrThrow();
        this.fixedLengthChecks = fixedLengthChecks.buildOrThrow();

        if (isSortedWritingEnabled(session)) {
            ImmutableList.Builder<List<Integer>> sortIndexPaths = ImmutableList.builder();
            ImmutableList.Builder<TrinoSortField> writerSortFields = ImmutableList.builder();
            for (TrinoSortField sortField : sortFields) {
                if (outputSchema.findField(sortField.sourceColumnId()) == null) {
                    throw new TrinoException(ICEBERG_INVALID_METADATA, "Unable to find sort field source column in the table schema: " + sortField);
                }
                if (writerSchema.findField(sortField.sourceColumnId()) == null) {
                    // Unknown type values are always null, so sorting by them is a no-op
                    continue;
                }
                List<Integer> nestedFieldIds = getNestedFieldIds(writerSchema.asStruct(), sortField.sourceColumnId());
                sortIndexPaths.add(getIndexPathToField(writerSchema.asStruct(), nestedFieldIds));
                writerSortFields.add(sortField);
            }
            this.sortIndexPaths = sortIndexPaths.build();
            this.writerSortFields = writerSortFields.build();
            this.sortOrderId = sortOrderId;
        }
        else {
            this.sortIndexPaths = ImmutableList.of();
            this.writerSortFields = ImmutableList.of();
            this.sortOrderId = SortOrder.unsorted().orderId();
        }

        if (useSortedWriters() && sortedWritingLocalStagingPath.isPresent()) {
            SortedWriteStagingDirectory stagingDirectory = SortedWriteStagingDirectory.create(sortedWritingLocalStagingPath.get(), session.getIdentity().getUser(), fileSystem);
            this.tempFileSystem = stagingDirectory.fileSystem();
            this.tempDirectory = stagingDirectory.location();
            this.localTempDirectory = stagingDirectory.localPath();
        }
        else {
            this.tempFileSystem = fileSystem;
            this.tempDirectory = Location.of(locationProvider.newDataLocation("trino-tmp-files"));
            this.localTempDirectory = Optional.empty();
        }

        // Keep sorted writers and validated ORC writers on the driver thread so sort/merge/encode
        // and write-validation CPU stay counted against the query (ThreadMXBean returns -1 on virtual threads).
        // The same holds for Parquet writers that choose how variants are shredded: a small file is shredded and encoded
        // when it is closed. This takes much more memory than the buffered pages, so only one file does it at a time.
        // A sorted writer that waited for disk space at finish resumes on writerCommitExecutor, and its CPU time there is not charged to the query.
        requireNonNull(writerCloseExecutor, "writerCloseExecutor is null");
        Executor closeExecutor = useSortedWriters() || (fileFormat == ORC && getOrcWriterValidatePercentage(session) > 0.0) || choosesVariantShredding()
                ? directExecutor()
                : writerCloseExecutor;
        this.writerCloser = new IcebergWriterCloser(closeExecutor, this::commitWriter);
    }

    @Override
    public long getCompletedBytes()
    {
        return writtenBytes.get();
    }

    @Override
    public long getMemoryUsage()
    {
        return memoryUsage;
    }

    @Override
    public long getValidationCpuNanos()
    {
        return validationCpuNanos.get();
    }

    @Override
    public CompletableFuture<?> appendPage(Page page)
    {
        return writePage(page);
    }

    @Override
    public CompletableFuture<Collection<Slice>> finish()
    {
        return finishWriters();
    }

    // Closes the writers from the calling thread, or from writerCommitExecutor after a sorted writer waited for disk space.
    // CPU time spent on writerCommitExecutor is not charged to the query.
    private CompletableFuture<Collection<Slice>> finishWriters()
    {
        synchronized (this) {
            if (aborted) {
                return failedFuture(new CancellationException("Page sink aborted"));
            }
            finishing = true;
        }
        CompletableFuture<?> blocked;
        CompletableFuture<Collection<Slice>> result = completedFuture(ImmutableList.of());
        try {
            blocked = closeSortedWriters();
            if (blocked == NOT_BLOCKED) {
                result = writerCloser.finish(commitTasks, takeOpenWriters());
            }
        }
        catch (Throwable failure) {
            endFinishStep().ifPresent(openWriters -> abortAfterSinkAbort(openWriters, failure));
            if (failure instanceof CancellationException) {
                return failedFuture(failure);
            }
            throw failure;
        }
        Optional<List<WriteContext>> openWriters = endFinishStep();
        if (openWriters.isPresent()) {
            CancellationException cancellation = new CancellationException("Page sink aborted");
            abortAfterSinkAbort(openWriters.get(), cancellation);
            return failedFuture(cancellation);
        }
        if (blocked == NOT_BLOCKED) {
            return result;
        }
        // The step has ended, so an abort that arrives before the resumed step aborts every writer.
        // The resumed step prepares the writer again and closes it once it has nothing to wait for.
        return blocked.thenComposeAsync(_ -> finishWriters(), writerCommitExecutor);
    }

    // Returns NOT_BLOCKED once every sorted writer is closed, or the future of a writer that waits for disk space.
    // Each writer closes before the next is prepared, so one writer at a time holds space for its merge.
    private CompletableFuture<?> closeSortedWriters()
    {
        if (!useSortedWriters()) {
            return NOT_BLOCKED;
        }
        while (true) {
            int writerIndex;
            WriteContext writeContext;
            synchronized (this) {
                if (aborted) {
                    throw new CancellationException("Page sink aborted");
                }
                writerIndex = nextWriterToFinish;
                if (writerIndex >= writers.size()) {
                    return NOT_BLOCKED;
                }
                // An abort leaves this writer to the running finish step
                writeContext = writers.get(writerIndex);
            }
            if (writeContext != null) {
                IcebergFileWriter writer = writeContext.getWriter();
                long currentWritten = writer.getWrittenBytes();
                CompletableFuture<?> blocked = writer.prepareCommit();
                writtenBytes.addAndGet(writer.getWrittenBytes() - currentWritten);
                memoryUsage += writeContext.updateMemoryUsage(writer.getMemoryUsage());
                if (blocked != NOT_BLOCKED) {
                    return blocked;
                }
                if (isAborted()) {
                    throw new CancellationException("Page sink aborted");
                }
                closeWriter(writerIndex);
            }
            writerFinished();
        }
    }

    private synchronized List<WriteContext> takeOpenWriters()
    {
        if (aborted) {
            throw new CancellationException("Page sink aborted");
        }
        List<WriteContext> openWriters = new ArrayList<>();
        for (int writerIndex = 0; writerIndex < writers.size(); writerIndex++) {
            WriteContext writeContext = writers.get(writerIndex);
            if (writeContext != null) {
                writers.set(writerIndex, null);
                memoryUsage += writeContext.updateMemoryUsage(0);
                openWriters.add(writeContext);
            }
        }
        writers.clear();
        activeWriters.clear();
        currentOpenWriters = 0;
        return openWriters;
    }

    private synchronized void writerFinished()
    {
        nextWriterToFinish++;
    }

    private synchronized boolean isAborted()
    {
        return aborted;
    }

    // Ends a finish step. When the sink was aborted while the step ran, returns the open writers that the step still holds.
    private synchronized Optional<List<WriteContext>> endFinishStep()
    {
        finishing = false;
        if (!aborted) {
            return Optional.empty();
        }
        return Optional.of(detachOpenWriters());
    }

    @Override
    public void abort()
    {
        List<WriteContext> openWriters;
        synchronized (this) {
            aborted = true;
            // A running finish step aborts the writer that it holds once it sees the abort
            openWriters = detachOpenWriters();
        }
        writerCloser.abort(openWriters);
    }

    // Detaches the open writers, other than the sorted writer that a running finish step holds
    @GuardedBy("this")
    private List<WriteContext> detachOpenWriters()
    {
        List<WriteContext> openWriters = new ArrayList<>();
        for (int writerIndex = 0; writerIndex < writers.size(); writerIndex++) {
            WriteContext writeContext = writers.get(writerIndex);
            boolean heldByFinishStep = finishing && useSortedWriters() && writerIndex == nextWriterToFinish;
            if (writeContext != null && !heldByFinishStep) {
                writers.set(writerIndex, null);
                openWriters.add(writeContext);
            }
        }
        return openWriters;
    }

    // Aborts for a sink abort that has already returned, so the failure is logged as well as attached
    private void abortAfterSinkAbort(List<WriteContext> openWriters, Throwable failure)
    {
        try {
            writerCloser.abort(openWriters);
        }
        catch (RuntimeException abortFailure) {
            LOG.warn(abortFailure, "Failed to roll back the writers of an aborted page sink");
            failure.addSuppressed(abortFailure);
        }
    }

    // Returns a future that completes when the writers of the page can take more rows
    private CompletableFuture<?> writePage(Page page)
    {
        CompletableFuture<?> blocked = NOT_BLOCKED;
        fixedLengthChecks.forEach((channel, check) -> check.accept(page.getBlock(channel)));

        int[] writerIndexes = getWriterIndexes(page);

        // position count for each writer
        int[] sizes = new int[writers.size()];
        for (int index : writerIndexes) {
            sizes[index]++;
        }

        // record which positions are used by which writer
        int[][] writerPositions = new int[writers.size()][];
        int[] counts = new int[writers.size()];

        for (int position = 0; position < page.getPositionCount(); position++) {
            int index = writerIndexes[position];

            int count = counts[index];
            if (count == 0) {
                writerPositions[index] = new int[sizes[index]];
            }
            writerPositions[index][count] = position;
            counts[index]++;
        }

        // invoke the writers
        for (int index = 0; index < writerPositions.length; index++) {
            int[] positions = writerPositions[index];
            if (positions == null) {
                continue;
            }

            // if write is partitioned across multiple writers, filter page using dictionary blocks
            Page pageForWriter = page;
            if (positions.length != page.getPositionCount()) {
                verify(positions.length == counts[index]);
                pageForWriter = pageForWriter.getPositions(positions, 0, positions.length);
            }

            WriteContext writeContext = writers.get(index);
            verify(writeContext != null, "Expected writer at index %s", index);
            IcebergFileWriter writer = writeContext.getWriter();

            long currentWritten = writer.getWrittenBytes();

            // Transform geospatial columns: validate SRID and convert EWKB to WKB
            pageForWriter = transformGeometryColumnsForWrite(pageForWriter);
            if (projection.isPresent()) {
                pageForWriter = projection.orElseThrow().project(pageForWriter);
            }

            writer.appendRows(pageForWriter);
            blocked = allBlocked(blocked, writer.isBlocked());

            writtenBytes.addAndGet(writer.getWrittenBytes() - currentWritten);
            memoryUsage += writeContext.updateMemoryUsage(writer.getMemoryUsage());
            // Mark this writer as active (i.e. not idle)
            activeWriters.set(index, true);
        }

        return blocked;
    }

    /**
     * Transform geospatial columns for write: validate SRID and convert EWKB to WKB.
     * Returns the page with geospatial columns transformed, or the original page if no geospatial columns.
     */
    private Page transformGeometryColumnsForWrite(Page page)
    {
        if (columnsWithGeometry.isEmpty()) {
            return page;
        }

        Block[] blocks = new Block[page.getChannelCount()];
        for (int channel = 0; channel < page.getChannelCount(); channel++) {
            Block block = page.getBlock(channel);
            org.apache.iceberg.types.Type icebergType = columnsWithGeometry.get(channel);
            if (icebergType != null) {
                block = transformGeometryBlockForWrite(columnTypes.get(channel), icebergType, block, channel);
            }
            blocks[channel] = block;
        }
        return new Page(page.getPositionCount(), blocks);
    }

    // Trino writes a fixed column as varbinary, so a value can have a different length than the column
    private static Optional<Consumer<Block>> fixedLengthCheck(Schema schema, Types.NestedField field)
    {
        if (field.type() instanceof Types.FixedType fixedType) {
            String columnName = schema.findColumnName(field.fieldId());
            return Optional.of(block -> {
                VariableWidthBlock valueBlock = (VariableWidthBlock) block.getUnderlyingValueBlock();
                for (int position = 0; position < block.getPositionCount(); position++) {
                    if (block.isNull(position)) {
                        continue;
                    }
                    int length = valueBlock.getSliceLength(block.getUnderlyingValuePosition(position));
                    if (length != fixedType.length()) {
                        throw new TrinoException(CONSTRAINT_VIOLATION, format("Value of length %s not allowed for %s column: %s", length, fixedType, columnName));
                    }
                }
            });
        }
        if (!field.type().isNestedType()) {
            return Optional.empty();
        }
        List<Optional<Consumer<Block>>> checks = field.type().asNestedType().fields().stream()
                .map(nestedField -> fixedLengthCheck(schema, nestedField))
                .collect(toImmutableList());
        if (checks.stream().allMatch(Optional::isEmpty)) {
            return Optional.empty();
        }
        return Optional.of(block -> {
            List<Block> nestedBlocks = switch (field.type().typeId()) {
                case STRUCT -> getNullSuppressedRowFieldsFromBlock(block);
                case LIST -> ImmutableList.of(toColumnarArray(block).getElementsBlock());
                case MAP -> {
                    ColumnarMap map = toColumnarMap(block);
                    yield ImmutableList.of(map.getKeysBlock(), map.getValuesBlock());
                }
                default -> throw new VerifyException("Unexpected nested type: " + field.type());
            };
            for (int i = 0; i < checks.size(); i++) {
                Block nestedBlock = nestedBlocks.get(i);
                checks.get(i).ifPresent(check -> check.accept(nestedBlock));
            }
        });
    }

    private static boolean containsGeospatial(org.apache.iceberg.types.Type type)
    {
        return switch (type.typeId()) {
            case GEOMETRY, GEOGRAPHY -> true;
            case LIST -> containsGeospatial(type.asListType().elementType());
            case MAP -> containsGeospatial(type.asMapType().keyType()) || containsGeospatial(type.asMapType().valueType());
            case STRUCT -> type.asStructType().fields().stream().anyMatch(field -> containsGeospatial(field.type()));
            default -> false;
        };
    }

    private static Block transformGeometryBlockForWrite(Type trinoType, org.apache.iceberg.types.Type icebergType, Block block, int columnIndex)
    {
        BlockBuilder builder = trinoType.createBlockBuilder(null, block.getPositionCount());
        for (int position = 0; position < block.getPositionCount(); position++) {
            appendTransformedGeometryValueForWrite(trinoType, icebergType, block, position, builder, columnIndex);
        }
        return builder.build();
    }

    private static void appendTransformedGeometryValueForWrite(Type trinoType, org.apache.iceberg.types.Type icebergType, Block block, int position, BlockBuilder builder, int columnIndex)
    {
        if (block.isNull(position)) {
            builder.appendNull();
            return;
        }

        if (isGeospatialType(trinoType) && icebergType instanceof PrimitiveType primitiveType && isIcebergGeospatialType(primitiveType)) {
            Slice ewkb = trinoType.getSlice(block, position);
            int sourceSrid = extractSrid(ewkb);
            int targetSrid = getIcebergGeospatialSrid(primitiveType);

            if (sourceSrid == 0 && targetSrid != OGC_CRS84_SRID) {
                throw new TrinoException(
                        INVALID_FUNCTION_ARGUMENT,
                        "SRID mismatch: cannot write geospatial value with unknown SRID into column %d with SRID %d".formatted(columnIndex, targetSrid));
            }
            if (sourceSrid != 0 && sourceSrid != targetSrid) {
                throw new TrinoException(
                        INVALID_FUNCTION_ARGUMENT,
                        "SRID mismatch: cannot write geospatial value with SRID %d into column %d with SRID %d".formatted(sourceSrid, columnIndex, targetSrid));
            }

            // Strip SRID from EWKB to produce standard WKB for storage
            Slice wkb = ewkbToWkb(ewkb);
            VARBINARY.writeSlice(builder, wkb);
            return;
        }

        if (trinoType instanceof ArrayType arrayType && icebergType instanceof Types.ListType listType) {
            Block arrayBlock = arrayType.getObject(block, position);
            ((ArrayBlockBuilder) builder).buildEntry(elementBuilder -> {
                for (int i = 0; i < arrayBlock.getPositionCount(); i++) {
                    appendTransformedGeometryValueForWrite(arrayType.getElementType(), listType.elementType(), arrayBlock, i, elementBuilder, columnIndex);
                }
            });
            return;
        }

        if (trinoType instanceof MapType mapType && icebergType instanceof Types.MapType mapIcebergType) {
            SqlMap sqlMap = mapType.getObject(block, position);
            int rawOffset = sqlMap.getRawOffset();
            ((MapBlockBuilder) builder).buildEntry((keyBuilder, valueBuilder) -> {
                for (int i = 0; i < sqlMap.getSize(); i++) {
                    int rawPosition = rawOffset + i;
                    appendTransformedGeometryValueForWrite(mapType.getKeyType(), mapIcebergType.keyType(), sqlMap.getRawKeyBlock(), rawPosition, keyBuilder, columnIndex);
                    appendTransformedGeometryValueForWrite(mapType.getValueType(), mapIcebergType.valueType(), sqlMap.getRawValueBlock(), rawPosition, valueBuilder, columnIndex);
                }
            });
            return;
        }

        if (trinoType instanceof RowType rowType && icebergType instanceof Types.StructType structType) {
            SqlRow sqlRow = rowType.getObject(block, position);
            int rawIndex = sqlRow.getRawIndex();
            ((RowBlockBuilder) builder).buildEntry(fieldBuilders -> {
                for (int fieldIndex = 0; fieldIndex < rowType.getFields().size(); fieldIndex++) {
                    appendTransformedGeometryValueForWrite(
                            rowType.getFields().get(fieldIndex).getType(),
                            structType.fields().get(fieldIndex).type(),
                            sqlRow.getRawFieldBlock(fieldIndex),
                            rawIndex,
                            fieldBuilders.get(fieldIndex),
                            columnIndex);
                }
            });
            return;
        }

        builder.append(block.getUnderlyingValueBlock(), block.getUnderlyingValuePosition(position));
    }

    private static boolean isIcebergGeospatialType(PrimitiveType type)
    {
        return type instanceof Types.GeometryType || type instanceof Types.GeographyType;
    }

    private static int getIcebergGeospatialSrid(PrimitiveType type)
    {
        if (type instanceof Types.GeometryType geometryType) {
            String crs = geometryType.crs();
            return (crs == null) ? OGC_CRS84_SRID : JtsGeometrySerde.crsToSrid(crs);
        }
        if (type instanceof Types.GeographyType geographyType) {
            String crs = geographyType.crs();
            return (crs == null) ? OGC_CRS84_SRID : JtsGeometrySerde.crsToSrid(crs);
        }
        throw new IllegalArgumentException("Unsupported geospatial type: " + type);
    }

    private int[] getWriterIndexes(Page page)
    {
        int[] writerIndexes = pagePartitioner.partitionPage(page);

        // expand writers list to new size
        while (writers.size() <= pagePartitioner.getMaxIndex()) {
            writers.add(null);
            activeWriters.add(false);
        }

        // create missing writers
        for (int position = 0; position < page.getPositionCount(); position++) {
            int writerIndex = writerIndexes[position];
            WriteContext writer = writers.get(writerIndex);
            if (writer != null) {
                if (writer.getWrittenBytes() <= targetMaxFileSizeBytes) {
                    continue;
                }
                closeWriter(writerIndex);
            }

            Optional<PartitionData> partitionData = getPartitionData(pagePartitioner.getColumns(), page, position);
            String fileName = fileNameProvider.newFileName(session, DATA, fileFormat.toIceberg());
            String outputPath = partitionData
                    .map(partition -> locationProvider.newDataLocation(partitionSpec, partition, fileName))
                    .orElseGet(() -> locationProvider.newDataLocation(fileName));

            if (useSortedWriters()) {
                Location tempFilePrefix = tempDirectory.appendPath(fileNameProvider.newSortTempFilePrefix(session));
                WriteContext writerContext = createWriter(outputPath, partitionData);
                IcebergFileWriter sortedFileWriter = new IcebergSortingFileWriter(
                        tempFileSystem,
                        tempFilePrefix,
                        writerContext.getWriter(),
                        sortingFileWriterBufferSize,
                        sortingFileWriterMaxOpenFiles,
                        writerColumnTypes,
                        sortIndexPaths,
                        writerSortFields,
                        pageSorter,
                        typeManager.getTypeOperators(),
                        localTempDirectory,
                        diskSpaceManager);
                writer = new WriteContext(sortedFileWriter, outputPath, partitionData);
            }
            else {
                writer = createWriter(outputPath, partitionData);
            }

            writers.set(writerIndex, writer);
            currentOpenWriters++;
            memoryUsage += writer.updateMemoryUsage(writer.getWriter().getMemoryUsage());
        }
        verify(writers.size() == pagePartitioner.getMaxIndex() + 1);

        if (currentOpenWriters > maxOpenWriters) {
            throw new TrinoException(ICEBERG_TOO_MANY_OPEN_PARTITIONS, format("Exceeded limit of %s open writers for partitions: %s", maxOpenWriters, currentOpenWriters));
        }

        return writerIndexes;
    }

    @Override
    public void closeIdleWriters()
    {
        for (int writerIndex = 0; writerIndex < writers.size(); writerIndex++) {
            WriteContext writeContext = writers.get(writerIndex);
            if (activeWriters.get(writerIndex) || writeContext == null || writeContext.getWriter().getWrittenBytes() <= idleWriterMinFileSize) {
                activeWriters.set(writerIndex, false);
                continue;
            }
            LOG.debug("Closing writer %s with %s bytes written", writerIndex, writeContext.getWriter().getWrittenBytes());
            closeWriter(writerIndex);
        }
    }

    private boolean useSortedWriters()
    {
        return !sortIndexPaths.isEmpty();
    }

    private boolean choosesVariantShredding()
    {
        return fileFormat == PARQUET &&
                fileWriterFactory.getParquetVariantShreddingMode(session, storageProperties) == VariantShreddingMode.AUTO &&
                TypeUtil.find(outputSchema, org.apache.iceberg.types.Type::isVariantType) != null;
    }

    private void closeWriter(int writerIndex)
    {
        WriteContext writeContext = requireNonNull(writers.get(writerIndex), "writer is null");
        synchronized (this) {
            writers.set(writerIndex, null);
        }
        currentOpenWriters--;
        memoryUsage += writeContext.updateMemoryUsage(0);
        commitTasks.add(writerCloser.closeSynchronously(writeContext));
    }

    private CommittedWriter commitWriter(WriteContext writeContext)
    {
        IcebergFileWriter writer = writeContext.getWriter();
        long currentWritten = writer.getWrittenBytes();

        RollbackAction committedRollback = writer.commit();
        try {
            IcebergFileWriter.FileMetrics fileMetrics = writer.getFileMetrics();
            verifyNotNullConstraint(fileMetrics.metrics(), outputSchema);
            Slice commitTask = createCommitTask(writeContext, writer.getWrittenBytes(), fileMetrics);
            return new CommittedWriter(commitTask, committedRollback);
        }
        finally {
            validationCpuNanos.addAndGet(writer.getValidationCpuNanos());
            writtenBytes.addAndGet(writer.getWrittenBytes() - currentWritten);
        }
    }

    private Slice createCommitTask(WriteContext writeContext, long fileSizeInBytes, IcebergFileWriter.FileMetrics fileMetrics)
    {
        CommitTaskData task = new CommitTaskData(
                writeContext.getPath(),
                fileFormat,
                fileSizeInBytes,
                new MetricsWrapper(fileMetrics.metrics()),
                partitionSpec.specId(),
                writeContext.getPartitionData().map(PartitionData::toJson),
                DATA,
                Optional.empty(),
                fileMetrics.splitOffsets(),
                sortOrderId,
                Optional.empty());

        return wrappedBuffer(jsonCodec.toJsonBytes(task));
    }

    private static void verifyNotNullConstraint(Metrics metrics, Schema schema)
    {
        if (metrics.nullValueCounts() == null) {
            return;
        }

        for (Types.NestedField field : schema.columns()) {
            if (field.isRequired() && metrics.nullValueCounts().getOrDefault(field.fieldId(), 0L) > 0) {
                throw new TrinoException(CONSTRAINT_VIOLATION, "NULL value not allowed for NOT NULL column: " + field.name());
            }
        }
    }

    private WriteContext createWriter(String outputPath, Optional<PartitionData> partitionData)
    {
        if (projection.isPresent()) {
            checkWriteSupported(outputSchema);
        }
        IcebergFileWriter writer = fileWriterFactory.createDataFileWriter(
                fileSystem,
                Location.of(outputPath),
                writerSchema,
                session,
                fileFormat,
                metricsConfig,
                storageProperties);

        return new WriteContext(writer, outputPath, partitionData);
    }

    private Optional<PartitionData> getPartitionData(List<PartitionColumn> columns, Page page, int position)
    {
        if (columns.isEmpty()) {
            return Optional.empty();
        }

        Object[] values = new Object[columns.size()];
        for (int i = 0; i < columns.size(); i++) {
            PartitionColumn column = columns.get(i);
            Block block = PagePartitioner.getPartitionBlock(column, page);
            Type type = column.sourceType();
            org.apache.iceberg.types.Type icebergType = outputSchema.findType(column.field().sourceId());
            Object value = getIcebergValue(block, position, type);
            values[i] = applyTransform(column.field().transform(), icebergType, value);
        }
        return Optional.of(new PartitionData(values));
    }

    @SuppressWarnings("unchecked")
    private static Object applyTransform(Transform<?, ?> transform, org.apache.iceberg.types.Type icebergType, Object value)
    {
        return ((Transform<Object, Object>) transform).bind(icebergType).apply(value);
    }

    public static Object getIcebergValue(Block block, int position, Type type)
    {
        if (block.isNull(position)) {
            return null;
        }
        if (type.equals(BIGINT)) {
            return BIGINT.getLong(block, position);
        }
        if (type.equals(TINYINT)) {
            return (int) TINYINT.getByte(block, position);
        }
        if (type.equals(SMALLINT)) {
            return (int) SMALLINT.getShort(block, position);
        }
        if (type.equals(INTEGER)) {
            return INTEGER.getInt(block, position);
        }
        if (type.equals(DATE)) {
            return DATE.getInt(block, position);
        }
        if (type.equals(BOOLEAN)) {
            return BOOLEAN.getBoolean(block, position);
        }
        if (type instanceof DecimalType decimalType) {
            return readBigDecimal(decimalType, block, position);
        }
        if (type.equals(REAL)) {
            return REAL.getFloat(block, position);
        }
        if (type.equals(DOUBLE)) {
            return DOUBLE.getDouble(block, position);
        }
        if (type.equals(TIME_MICROS)) {
            return TIME_MICROS.getLong(block, position) / PICOSECONDS_PER_MICROSECOND;
        }
        if (type.equals(TIMESTAMP_MICROS)) {
            return TIMESTAMP_MICROS.getLong(block, position);
        }
        if (type.equals(TIMESTAMP_TZ_MICROS)) {
            return timestampTzToMicros(getTimestampTzMicros(block, position));
        }
        if (type.equals(TIMESTAMP_NANOS)) {
            return timestampToNanos((LongTimestamp) TIMESTAMP_NANOS.getObject(block, position));
        }
        if (type.equals(TIMESTAMP_TZ_NANOS)) {
            return timestampTzToNanos(getTimestampTzNanos(block, position));
        }
        if (type instanceof VarbinaryType varbinaryType) {
            return varbinaryType.getSlice(block, position).toByteBuffer();
        }
        if (type instanceof VarcharType varcharType) {
            return varcharType.getSlice(block, position).toStringUtf8();
        }
        if (type.equals(UUID)) {
            return trinoUuidToJavaUuid(UUID.getSlice(block, position));
        }
        throw new UnsupportedOperationException("Type not supported as partition column: " + type.getDisplayName());
    }

    // Required columns keep null counts because verifyNotNullConstraint reads them
    private static MetricsConfig createMetricsConfig(Map<String, String> storageProperties, Schema schema, SortOrder sortOrder)
    {
        MetricsConfig metricsConfig = MetricsConfig.from(storageProperties, schema, sortOrder);
        Map<String, String> requiredColumnModes = schema.columns().stream()
                .filter(Types.NestedField::isRequired)
                .filter(field -> metricsConfig.columnMode(field.name()).equals(MetricsModes.None.get()))
                .collect(toImmutableMap(field -> METRICS_MODE_COLUMN_CONF_PREFIX + field.name(), _ -> "counts"));
        if (requiredColumnModes.isEmpty()) {
            return metricsConfig;
        }
        return MetricsConfig.from(
                ImmutableMap.<String, String>builder()
                        .putAll(storageProperties)
                        .putAll(requiredColumnModes)
                        .buildKeepingLast(),
                schema,
                sortOrder);
    }

    private static SortOrder metricsSortOrder(Schema schema, List<TrinoSortField> sortFields)
    {
        SortOrder.Builder builder = SortOrder.builderFor(schema);
        sortFields.forEach(sortField -> builder.asc(schema.findColumnName(sortField.sourceColumnId())));
        return builder.build();
    }

    private static List<PartitionColumn> toPartitionColumns(List<IcebergColumnHandle> partitionColumns, PartitionSpec partitionSpec, Schema schema)
    {
        Map<Integer, Integer> idChannels = new HashMap<>();
        for (int i = 0; i < partitionColumns.size(); i++) {
            idChannels.put(partitionColumns.get(i).getId(), i);
        }

        return partitionSpec.fields().stream()
                .map(field -> getPartitionColumn(field, partitionColumns, schema.asStruct(), idChannels))
                .collect(toImmutableList());
    }

    private static PartitionColumn getPartitionColumn(PartitionField field, List<IcebergColumnHandle> partitionColumns, Types.StructType schema, Map<Integer, Integer> idChannels)
    {
        List<Integer> sourceChannels = getIndexPathToField(schema, getNestedFieldIds(schema, field.sourceId()));
        Type sourceType = partitionColumns.get(idChannels.get(field.sourceId())).getType();
        ColumnTransform transform = getColumnTransform(field, sourceType);
        return new PartitionColumn(field, sourceChannels, sourceType, transform.type(), transform.blockTransform());
    }

    private static List<Integer> getNestedFieldIds(Types.StructType schema, Integer sourceId)
    {
        Map<Integer, Integer> parentIndex = TypeUtil.indexParents(schema);
        Map<Integer, Types.NestedField> idIndex = TypeUtil.indexById(schema);
        ImmutableList.Builder<Integer> parentColumnsBuilder = ImmutableList.builder();

        parentColumnsBuilder.add(idIndex.get(sourceId).fieldId());
        Integer current = parentIndex.get(sourceId);

        while (current != null) {
            parentColumnsBuilder.add(idIndex.get(current).fieldId());
            current = parentIndex.get(current);
        }
        return parentColumnsBuilder.build().reverse();
    }

    private static List<Integer> getIndexPathToField(Types.StructType schema, List<Integer> nestedFieldIds)
    {
        ImmutableList.Builder<Integer> sourceIdsBuilder = ImmutableList.builder();
        Types.StructType current = schema;

        // Iterate over field names while finding position in schema
        for (int i = 0; i < nestedFieldIds.size(); i++) {
            int fieldId = nestedFieldIds.get(i);
            sourceIdsBuilder.add(findFieldPosFromSchema(fieldId, current));

            if (i + 1 < nestedFieldIds.size()) {
                checkState(current.field(fieldId).type().isStructType(), "Could not find field %s in schema", nestedFieldIds);
                current = current.field(fieldId).type().asStructType();
            }
        }
        return sourceIdsBuilder.build();
    }

    private static int findFieldPosFromSchema(int fieldId, Types.StructType struct)
    {
        for (int i = 0; i < struct.fields().size(); i++) {
            if (struct.fields().get(i).fieldId() == fieldId) {
                return i;
            }
        }
        throw new IllegalArgumentException("Could not find field " + fieldId + " in schema");
    }

    static long getTargetMaxFileSizeBytes(Map<String, String> storageProperties, DataSize targetMaxFileSize)
    {
        String tableProperty = storageProperties.get(WRITE_TARGET_FILE_SIZE_BYTES);
        if (tableProperty == null) {
            return targetMaxFileSize.toBytes();
        }
        try {
            return Long.parseLong(tableProperty);
        }
        catch (NumberFormatException e) {
            throw new TrinoException(ICEBERG_INVALID_METADATA, format("Invalid value for Iceberg table property %s: %s", WRITE_TARGET_FILE_SIZE_BYTES, tableProperty), e);
        }
    }

    record CommittedWriter(Slice commitTask, RollbackAction rollbackAction) {}

    static class WriteContext
    {
        private final IcebergFileWriter writer;
        private final String path;
        private final Optional<PartitionData> partitionData;
        private long trackedMemoryUsage;

        WriteContext(IcebergFileWriter writer, String path, Optional<PartitionData> partitionData)
        {
            this.writer = requireNonNull(writer, "writer is null");
            this.path = requireNonNull(path, "path is null");
            this.partitionData = requireNonNull(partitionData, "partitionData is null");
        }

        IcebergFileWriter getWriter()
        {
            return writer;
        }

        String getPath()
        {
            return path;
        }

        Optional<PartitionData> getPartitionData()
        {
            return partitionData;
        }

        long getWrittenBytes()
        {
            return writer.getWrittenBytes();
        }

        long updateMemoryUsage(long newMemoryUsage)
        {
            long delta = newMemoryUsage - trackedMemoryUsage;
            trackedMemoryUsage = newMemoryUsage;
            return delta;
        }

        void rollback()
        {
            writer.rollback();
        }
    }

    private static class PagePartitioner
    {
        private final PageIndexer pageIndexer;
        private final List<PartitionColumn> columns;

        public PagePartitioner(PageIndexerFactory pageIndexerFactory, List<PartitionColumn> columns)
        {
            this.pageIndexer = pageIndexerFactory.createPageIndexer(columns.stream()
                    .map(PartitionColumn::resultType)
                    .collect(toImmutableList()));
            this.columns = ImmutableList.copyOf(columns);
        }

        public int[] partitionPage(Page page)
        {
            Block[] blocks = new Block[columns.size()];
            for (int i = 0; i < columns.size(); i++) {
                PartitionColumn column = columns.get(i);
                Block block = getPartitionBlock(column, page);
                blocks[i] = column.blockTransform().apply(block);
            }
            Page transformed = new Page(page.getPositionCount(), blocks);

            return pageIndexer.indexPage(transformed);
        }

        private static Block getPartitionBlock(PartitionColumn column, Page page)
        {
            List<Integer> sourceChannels = column.sourceChannels();
            Block block = page.getBlock(sourceChannels.getFirst());
            for (int i = 1; i < sourceChannels.size(); i++) {
                block = getRowFieldsFromBlock(block).get(sourceChannels.get(i));
            }
            return block;
        }

        public int getMaxIndex()
        {
            return pageIndexer.getMaxIndex();
        }

        public List<PartitionColumn> getColumns()
        {
            return columns;
        }
    }

    private record PartitionColumn(PartitionField field, List<Integer> sourceChannels, Type sourceType, Type resultType, Function<Block, Block> blockTransform)
    {
        private PartitionColumn
        {
            requireNonNull(field, "field is null");
            sourceChannels = ImmutableList.copyOf(requireNonNull(sourceChannels, "sourceChannels is null"));
            requireNonNull(sourceType, "sourceType is null");
            requireNonNull(resultType, "resultType is null");
            requireNonNull(blockTransform, "blockTransform is null");
            checkState(!sourceChannels.isEmpty(), "sourceChannels is empty");
        }
    }
}
