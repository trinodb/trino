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
package io.trino.plugin.hive;

import com.google.common.collect.ImmutableList;
import com.google.common.primitives.Ints;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.json.JsonCodec;
import io.airlift.log.Logger;
import io.airlift.slice.Slice;
import io.trino.metastore.HiveType;
import io.trino.plugin.hive.HiveWritableTableHandle.BucketInfo;
import io.trino.plugin.hive.acid.AcidTransaction;
import io.trino.plugin.hive.util.HiveBucketing;
import io.trino.spi.Page;
import io.trino.spi.PageIndexer;
import io.trino.spi.PageIndexerFactory;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.block.IntArrayBlock;
import io.trino.spi.connector.ConnectorMergeSink;
import io.trino.spi.connector.ConnectorPageSink;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.type.Type;
import it.unimi.dsi.fastutil.objects.Object2IntMap;
import it.unimi.dsi.fastutil.objects.Object2IntOpenHashMap;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Verify.verify;
import static io.airlift.slice.Slices.wrappedBuffer;
import static io.trino.plugin.hive.FileWriter.allBlocked;
import static io.trino.plugin.hive.HiveErrorCode.HIVE_TOO_MANY_OPEN_PARTITIONS;
import static io.trino.plugin.hive.HiveErrorCode.HIVE_WRITER_CLOSE_ERROR;
import static io.trino.spi.type.IntegerType.INTEGER;
import static java.lang.String.format;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.CompletableFuture.completedFuture;
import static java.util.stream.Collectors.toList;

public class HivePageSink
        implements ConnectorPageSink, ConnectorMergeSink
{
    private static final Logger LOG = Logger.get(HivePageSink.class);

    private final HiveWriterFactory writerFactory;

    private final boolean isTransactional;
    private final int[] dataColumnInputIndex; // ordinal of columns (not counting sample weight column)
    private final int[] partitionColumnsInputIndex; // ordinal of columns (not counting sample weight column)

    private final int[] bucketColumns;
    private final HiveBucketFunction bucketFunction;

    private final HiveWriterPagePartitioner pagePartitioner;

    private final int maxOpenWriters;

    private final JsonCodec<PartitionUpdate> partitionUpdateCodec;

    private final List<HiveWriter> writers = new ArrayList<>();

    private final long targetMaxFileSize;
    private final long idleWriterMinFileSize;
    @GuardedBy("this")
    private final List<RollbackAction> closedWriterRollbackActions = new ArrayList<>();
    private final List<Slice> partitionUpdates = new ArrayList<>();
    private final List<Boolean> activeWriters = new ArrayList<>();

    private final boolean isMergeSink;
    private final Executor writerCommitExecutor;
    private final List<Slice> mergeResults = new ArrayList<>();
    @GuardedBy("this")
    private boolean aborted;
    @GuardedBy("this")
    private boolean finishing;
    @GuardedBy("this")
    private int nextWriterToFinish;
    private volatile long writtenBytes;
    private volatile long memoryUsage;
    private volatile long validationCpuNanos;
    private long currentOpenWriters;

    public HivePageSink(
            HiveWriterFactory writerFactory,
            List<HiveColumnHandle> inputColumns,
            AcidTransaction acidTransaction,
            Optional<BucketInfo> bucketInfo,
            PageIndexerFactory pageIndexerFactory,
            int maxOpenWriters,
            JsonCodec<PartitionUpdate> partitionUpdateCodec,
            ConnectorSession session,
            Executor writerCommitExecutor)
    {
        this.writerFactory = requireNonNull(writerFactory, "writerFactory is null");

        requireNonNull(inputColumns, "inputColumns is null");

        requireNonNull(pageIndexerFactory, "pageIndexerFactory is null");

        this.isTransactional = acidTransaction.isTransactional();
        this.maxOpenWriters = maxOpenWriters;
        this.partitionUpdateCodec = requireNonNull(partitionUpdateCodec, "partitionUpdateCodec is null");

        this.isMergeSink = acidTransaction.isMerge();
        this.writerCommitExecutor = requireNonNull(writerCommitExecutor, "writerCommitExecutor is null");
        requireNonNull(bucketInfo, "bucketInfo is null");
        this.pagePartitioner = new HiveWriterPagePartitioner(
                inputColumns,
                bucketInfo.isPresent(),
                pageIndexerFactory);

        // determine the input index of the partition columns and data columns
        // and determine the input index and type of bucketing columns
        ImmutableList.Builder<Integer> partitionColumns = ImmutableList.builder();
        ImmutableList.Builder<Integer> dataColumnsInputIndex = ImmutableList.builder();
        Object2IntMap<String> dataColumnNameToIdMap = new Object2IntOpenHashMap<>();
        Map<String, HiveType> dataColumnNameToTypeMap = new HashMap<>();
        for (int inputIndex = 0; inputIndex < inputColumns.size(); inputIndex++) {
            HiveColumnHandle column = inputColumns.get(inputIndex);
            if (column.isPartitionKey()) {
                partitionColumns.add(inputIndex);
            }
            else {
                dataColumnsInputIndex.add(inputIndex);
                dataColumnNameToIdMap.put(column.getName(), inputIndex);
                dataColumnNameToTypeMap.put(column.getName(), column.getHiveType());
            }
        }
        this.partitionColumnsInputIndex = Ints.toArray(partitionColumns.build());
        this.dataColumnInputIndex = Ints.toArray(dataColumnsInputIndex.build());

        if (bucketInfo.isPresent()) {
            HiveBucketing.BucketingVersion bucketingVersion = bucketInfo.get().bucketingVersion();
            int bucketCount = bucketInfo.get().bucketCount();
            bucketColumns = bucketInfo.get().bucketedBy().stream()
                    .mapToInt(dataColumnNameToIdMap::getInt)
                    .toArray();
            List<HiveType> bucketColumnTypes = bucketInfo.get().bucketedBy().stream()
                    .map(dataColumnNameToTypeMap::get)
                    .collect(toList());
            bucketFunction = new HiveBucketFunction(bucketingVersion, bucketCount, bucketColumnTypes);
        }
        else {
            bucketColumns = null;
            bucketFunction = null;
        }

        this.targetMaxFileSize = HiveSessionProperties.getTargetMaxFileSize(session).toBytes();
        this.idleWriterMinFileSize = HiveSessionProperties.getIdleWriterMinFileSize(session).toBytes();
    }

    @Override
    public long getCompletedBytes()
    {
        return writtenBytes;
    }

    @Override
    public long getMemoryUsage()
    {
        return memoryUsage;
    }

    @Override
    public long getValidationCpuNanos()
    {
        return validationCpuNanos;
    }

    @Override
    public CompletableFuture<Collection<Slice>> finish()
    {
        return finishWriters();
    }

    // Commits one writer at a time, on the calling thread or on writerCommitExecutor after a writer waited for disk space.
    // CPU time spent on writerCommitExecutor is not charged to the query.
    private CompletableFuture<Collection<Slice>> finishWriters()
    {
        synchronized (this) {
            if (aborted) {
                throw new CancellationException("Page sink aborted");
            }
            finishing = true;
        }
        CompletableFuture<?> blocked;
        Collection<Slice> fragments = ImmutableList.of();
        try {
            blocked = commitRemainingWriters();
            if (blocked == NOT_BLOCKED) {
                fragments = takeFragments();
            }
        }
        catch (Throwable failure) {
            endFinishStep().ifPresent(rollbackActions -> rollbackAfterAbort(rollbackActions, failure));
            throw failure;
        }
        Optional<List<RollbackAction>> rollbackActions = endFinishStep();
        if (rollbackActions.isPresent()) {
            CancellationException cancellation = new CancellationException("Page sink aborted");
            rollbackAfterAbort(rollbackActions.get(), cancellation);
            throw cancellation;
        }
        if (blocked == NOT_BLOCKED) {
            return completedFuture(fragments);
        }
        // The step has ended, so an abort that arrives before the resumed step rolls back every writer.
        // The resumed step prepares the writer again and commits it once it has nothing to wait for.
        return blocked.thenComposeAsync(_ -> finishWriters(), writerCommitExecutor);
    }

    // Returns NOT_BLOCKED once every writer is committed, or the future of a writer that waits for disk space
    private CompletableFuture<?> commitRemainingWriters()
    {
        while (true) {
            int writerIndex;
            HiveWriter writer;
            synchronized (this) {
                if (aborted) {
                    throw new CancellationException("Page sink aborted");
                }
                writerIndex = nextWriterToFinish;
                if (writerIndex >= writers.size()) {
                    return NOT_BLOCKED;
                }
                // An abort leaves this writer to the running finish step
                writer = writers.get(writerIndex);
            }
            if (writer != null) {
                long currentWritten = writer.getWrittenBytes();
                long currentMemory = writer.getMemoryUsage();
                CompletableFuture<?> blocked = writer.prepareCommit();
                writtenBytes += (writer.getWrittenBytes() - currentWritten);
                memoryUsage += (writer.getMemoryUsage() - currentMemory);
                if (blocked != NOT_BLOCKED) {
                    return blocked;
                }
                if (isAborted()) {
                    throw new CancellationException("Page sink aborted");
                }
                if (isMergeSink) {
                    commitMergeWriter(writer);
                }
                else {
                    closeWriter(writerIndex);
                }
            }
            writerFinished();
        }
    }

    private synchronized Collection<Slice> takeFragments()
    {
        if (isMergeSink) {
            writtenBytes = writers.stream()
                    .filter(Objects::nonNull)
                    .mapToLong(HiveWriter::getWrittenBytes)
                    .sum();
            return ImmutableList.copyOf(mergeResults);
        }
        writers.clear();
        return ImmutableList.copyOf(partitionUpdates);
    }

    private void commitMergeWriter(HiveWriter writer)
    {
        writer.commit();
        MergeFileWriter mergeFileWriter = (MergeFileWriter) writer.getFileWriter();
        PartitionUpdateAndMergeResults results = mergeFileWriter.getPartitionUpdateAndMergeResults(writer.getPartitionUpdate());
        mergeResults.add(wrappedBuffer(PartitionUpdateAndMergeResults.CODEC.toJsonBytes(results)));
    }

    private synchronized void writerFinished()
    {
        nextWriterToFinish++;
    }

    private synchronized boolean isAborted()
    {
        return aborted;
    }

    // Ends a finish step. When the sink was aborted while the step ran, returns the rollback of what the step still holds.
    private synchronized Optional<List<RollbackAction>> endFinishStep()
    {
        finishing = false;
        if (!aborted) {
            return Optional.empty();
        }
        return Optional.of(detachWriters());
    }

    @Override
    public void abort()
    {
        List<RollbackAction> rollbackActions;
        synchronized (this) {
            aborted = true;
            // A running finish step rolls back the writer that it holds once it sees the abort
            rollbackActions = detachWriters();
        }
        rollback(rollbackActions);
    }

    // Detaches the open writers and the rollback actions of the closed ones, other than the writer that a running finish step holds
    @GuardedBy("this")
    private List<RollbackAction> detachWriters()
    {
        List<RollbackAction> rollbackActions = new ArrayList<>();
        for (int writerIndex = 0; writerIndex < writers.size(); writerIndex++) {
            HiveWriter writer = writers.get(writerIndex);
            boolean heldByFinishStep = finishing && writerIndex == nextWriterToFinish;
            // writers can contain nulls if an exception is thrown when doAppend expands the writer list
            if (writer != null && !heldByFinishStep) {
                rollbackActions.add(writer::rollback);
                writers.set(writerIndex, null);
            }
        }
        rollbackActions.addAll(closedWriterRollbackActions);
        closedWriterRollbackActions.clear();
        return rollbackActions;
    }

    // Rolls back for an abort that has already returned, so the failure is logged as well as attached
    private static void rollbackAfterAbort(List<RollbackAction> rollbackActions, Throwable failure)
    {
        try {
            rollback(rollbackActions);
        }
        catch (RuntimeException rollbackFailure) {
            LOG.warn(rollbackFailure, "Failed to roll back the writers of an aborted page sink");
            failure.addSuppressed(rollbackFailure);
        }
    }

    private static void rollback(List<RollbackAction> rollbackActions)
    {
        RuntimeException rollbackException = null;
        for (RollbackAction rollbackAction : rollbackActions) {
            try {
                rollbackAction.run();
            }
            catch (Throwable t) {
                if (rollbackException == null) {
                    rollbackException = new TrinoException(HIVE_WRITER_CLOSE_ERROR, "Error rolling back write to Hive");
                }
                rollbackException.addSuppressed(t);
            }
        }
        if (rollbackException != null) {
            throw rollbackException;
        }
    }

    @Override
    public CompletableFuture<?> appendPage(Page page)
    {
        return writePage(page);
    }

    // Returns a future that completes when the writers of the page can take more rows
    private CompletableFuture<?> writePage(Page page)
    {
        CompletableFuture<?> blocked = NOT_BLOCKED;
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
            counts[index] = count + 1;
        }

        // invoke the writers
        Page dataPage = getDataPage(page);
        for (int index = 0; index < writerPositions.length; index++) {
            int[] positions = writerPositions[index];
            if (positions == null) {
                continue;
            }

            // If write is partitioned across multiple writers, filter page using dictionary blocks
            Page pageForWriter = dataPage;
            if (positions.length != dataPage.getPositionCount()) {
                verify(positions.length == counts[index]);
                pageForWriter = pageForWriter.getPositions(positions, 0, positions.length);
            }

            HiveWriter writer = writers.get(index);
            verify(writer != null, "Expected writer at index %s", index);

            long currentWritten = writer.getWrittenBytes();
            long currentMemory = writer.getMemoryUsage();

            writer.append(pageForWriter);
            blocked = allBlocked(blocked, writer.isBlocked());

            writtenBytes += (writer.getWrittenBytes() - currentWritten);
            memoryUsage += (writer.getMemoryUsage() - currentMemory);
            // Mark this writer as active (i.e. not idle)
            activeWriters.set(index, true);
        }

        return blocked;
    }

    private void closeWriter(int writerIndex)
    {
        HiveWriter writer = writers.get(writerIndex);
        if (writer == null) {
            return;
        }

        long currentWritten = writer.getWrittenBytes();
        long currentMemory = writer.getMemoryUsage();

        RollbackAction rollbackAction = writer.commit();
        synchronized (this) {
            closedWriterRollbackActions.add(rollbackAction);
            writers.set(writerIndex, null);
        }

        writtenBytes += (writer.getWrittenBytes() - currentWritten);
        memoryUsage -= currentMemory;
        validationCpuNanos += writer.getValidationCpuNanos();

        currentOpenWriters--;

        PartitionUpdate partitionUpdate = writer.getPartitionUpdate();
        partitionUpdates.add(wrappedBuffer(partitionUpdateCodec.toJsonBytes(partitionUpdate)));
    }

    @Override
    public void closeIdleWriters()
    {
        // For transactional tables we don't want to split output files because there is an explicit or implicit bucketing
        // and file names have no random component (e.g. bucket_00000)
        if (bucketFunction != null || isTransactional) {
            return;
        }

        for (int writerIndex = 0; writerIndex < writers.size(); writerIndex++) {
            HiveWriter writer = writers.get(writerIndex);
            if (activeWriters.get(writerIndex) || writer == null || writer.getWrittenBytes() <= idleWriterMinFileSize) {
                activeWriters.set(writerIndex, false);
                continue;
            }
            LOG.debug("Closing writer %s with %s bytes written", writerIndex, writer.getWrittenBytes());
            closeWriter(writerIndex);
        }
    }

    private int[] getWriterIndexes(Page page)
    {
        Page partitionColumns = extractColumns(page, partitionColumnsInputIndex);
        Block bucketBlock = buildBucketBlock(page);
        int[] writerIndexes = pagePartitioner.partitionPage(partitionColumns, bucketBlock);

        // expand writers list to new size
        while (writers.size() <= pagePartitioner.getMaxIndex()) {
            writers.add(null);
            activeWriters.add(false);
        }

        // create missing writers
        for (int position = 0; position < page.getPositionCount(); position++) {
            int writerIndex = writerIndexes[position];
            HiveWriter writer = writers.get(writerIndex);
            if (writer != null) {
                // if current file not too big continue with the current writer
                // for transactional tables we don't want to split output files because there is an explicit or implicit bucketing
                // and file names have no random component (e.g. bucket_00000)
                if (bucketFunction != null || isTransactional || writer.getWrittenBytes() <= targetMaxFileSize) {
                    continue;
                }
                // close current writer
                closeWriter(writerIndex);
            }

            OptionalInt bucketNumber = OptionalInt.empty();
            if (bucketBlock != null) {
                bucketNumber = OptionalInt.of(INTEGER.getInt(bucketBlock, position));
            }

            writer = writerFactory.createWriter(partitionColumns, position, bucketNumber);

            writers.set(writerIndex, writer);
            currentOpenWriters++;
            memoryUsage += writer.getMemoryUsage();
        }
        verify(writers.size() == pagePartitioner.getMaxIndex() + 1);

        if (currentOpenWriters > maxOpenWriters) {
            throw new TrinoException(HIVE_TOO_MANY_OPEN_PARTITIONS, format("Exceeded limit of %s open writers for partitions/buckets", maxOpenWriters));
        }

        return writerIndexes;
    }

    private Page getDataPage(Page page)
    {
        if (isMergeSink) {
            return page;
        }
        Block[] blocks = new Block[dataColumnInputIndex.length];
        for (int i = 0; i < dataColumnInputIndex.length; i++) {
            int dataColumn = dataColumnInputIndex[i];
            blocks[i] = page.getBlock(dataColumn);
        }
        return new Page(page.getPositionCount(), blocks);
    }

    private Block buildBucketBlock(Page page)
    {
        if (bucketFunction == null) {
            return null;
        }

        Page bucketColumnsPage = extractColumns(page, bucketColumns);
        int[] buckets = new int[page.getPositionCount()];
        bucketFunction.getBuckets(bucketColumnsPage, 0, page.getPositionCount(), buckets);
        return new IntArrayBlock(buckets.length, Optional.empty(), buckets);
    }

    private static Page extractColumns(Page page, int[] columns)
    {
        Block[] blocks = new Block[columns.length];
        for (int i = 0; i < columns.length; i++) {
            int dataColumn = columns[i];
            blocks[i] = page.getBlock(dataColumn);
        }
        return new Page(page.getPositionCount(), blocks);
    }

    @Override
    public void storeMergedRows(Page page)
    {
        checkArgument(isMergeSink, "isMergeSink is false");
        appendPage(page);
    }

    private static class HiveWriterPagePartitioner
    {
        private final PageIndexer pageIndexer;

        public HiveWriterPagePartitioner(
                List<HiveColumnHandle> inputColumns,
                boolean bucketed,
                PageIndexerFactory pageIndexerFactory)
        {
            requireNonNull(inputColumns, "inputColumns is null");
            requireNonNull(pageIndexerFactory, "pageIndexerFactory is null");

            List<Type> partitionColumnTypes = inputColumns.stream()
                    .filter(HiveColumnHandle::isPartitionKey)
                    .map(HiveColumnHandle::getType)
                    .collect(toList());

            if (bucketed) {
                partitionColumnTypes.add(INTEGER);
            }

            this.pageIndexer = pageIndexerFactory.createPageIndexer(partitionColumnTypes);
        }

        public int[] partitionPage(Page partitionColumns, Block bucketBlock)
        {
            if (bucketBlock != null) {
                Block[] blocks = new Block[partitionColumns.getChannelCount() + 1];
                for (int i = 0; i < partitionColumns.getChannelCount(); i++) {
                    blocks[i] = partitionColumns.getBlock(i);
                }
                blocks[blocks.length - 1] = bucketBlock;
                partitionColumns = new Page(partitionColumns.getPositionCount(), blocks);
            }
            return pageIndexer.indexPage(partitionColumns);
        }

        public int getMaxIndex()
        {
            return pageIndexer.getMaxIndex();
        }
    }
}
