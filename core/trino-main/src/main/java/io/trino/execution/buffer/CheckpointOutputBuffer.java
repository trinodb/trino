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
package io.trino.execution.buffer;

import com.google.common.collect.ImmutableList;
import com.google.common.primitives.ImmutableIntArray;
import com.google.common.util.concurrent.FutureCallback;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.slice.Slice;
import io.airlift.units.DataSize;
import io.trino.execution.StateMachine.StateChangeListener;
import io.trino.execution.TaskId;
import io.trino.execution.buffer.PipelinedOutputBuffers.OutputBufferId;
import io.trino.execution.v2.spill.SpillRunDescriptor;
import io.trino.execution.v2.spill.SpillRunHandle;
import io.trino.execution.v2.spill.SpillSegmentStore;
import io.trino.execution.v2.spill.SpillSegmentStore.SpilledSegment;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.SpillContext;
import io.trino.plugin.base.util.Lazy;
import jakarta.annotation.Nullable;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.stream.IntStream;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterables.getOnlyElement;
import static com.google.common.util.concurrent.Futures.immediateVoidFuture;
import static com.google.common.util.concurrent.Futures.nonCancellationPropagating;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.execution.buffer.PagesSerdeUtil.getSerializedPagePositionCount;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.util.Objects.requireNonNull;

/**
 * Writes the output of a task to durable storage, where tasks of a later stage read it after this task, and the node that ran it,
 * are gone. The buffer is only finished when all of the output is there. Until then nobody can read any of it, so a task that
 * fails leaves nothing behind that could be mistaken for its output.
 */
public class CheckpointOutputBuffer
        implements OutputBuffer
{
    // Smaller segments make more requests, and a longer list of segments. Larger ones keep more output in memory.
    private static final long MAX_TARGET_SEGMENT_BYTES = DataSize.of(16, MEGABYTE).toBytes();
    // Output that is produced faster than it can be stored would only fill the disks that other queries need
    private static final int MAX_UNPUBLISHED_SEGMENTS = 8;

    private final TaskId taskId;
    private final OutputBufferStateMachine stateMachine;
    private final CheckpointOutputBuffers outputBuffers;
    private final SpillSegmentStore store;
    private final SpillContext spillContext;
    private final Lazy<LocalMemoryContext> memoryContextSupplier;
    private final Executor executor;
    private final long maxMemoryBytes;
    private final long targetSegmentBytes;
    private final long maxUnpublishedBytes;

    // The pages that no write has taken yet, by partition
    @GuardedBy("this")
    private final List<List<Slice>> pendingPages;
    @GuardedBy("this")
    private long pendingBytes;
    @GuardedBy("this")
    private long writingBytes;
    // The segments that are written or published
    @GuardedBy("this")
    private int activeSegments;
    // The segments that are written, but not published
    @GuardedBy("this")
    private final Set<SpillRunHandle> unpublishedSegments = new HashSet<>();
    @GuardedBy("this")
    private long unpublishedBytes;
    @GuardedBy("this")
    private final List<CheckpointSegment> segments = new ArrayList<>();
    @GuardedBy("this")
    private boolean noMorePages;
    // Nothing is added to the checkpoint anymore, either because it is complete, or because nobody will read it
    @GuardedBy("this")
    private boolean closed;
    // What the producer waits for while the buffer is full
    @GuardedBy("this")
    @Nullable
    private SettableFuture<Void> notFull;

    private volatile long memoryBytes;
    private volatile long peakMemoryBytes;
    private volatile long totalPagesAdded;
    private volatile long totalRowsAdded;
    private volatile Optional<List<CheckpointSegment>> publishedSegments = Optional.empty();

    /**
     * @param maxBufferSize how much output can be in memory before the producer has to wait
     * @param executor handles the end of IO
     */
    public CheckpointOutputBuffer(
            TaskId taskId,
            OutputBufferStateMachine stateMachine,
            CheckpointOutputBuffers outputBuffers,
            DataSize maxBufferSize,
            SpillSegmentStore store,
            SpillContext spillContext,
            Lazy<LocalMemoryContext> memoryContextSupplier,
            Executor executor)
    {
        this.taskId = requireNonNull(taskId, "taskId is null");
        this.stateMachine = requireNonNull(stateMachine, "stateMachine is null");
        this.outputBuffers = requireNonNull(outputBuffers, "outputBuffers is null");
        this.store = requireNonNull(store, "store is null");
        this.spillContext = requireNonNull(spillContext, "spillContext is null");
        this.memoryContextSupplier = requireNonNull(memoryContextSupplier, "memoryContextSupplier is null");
        this.executor = requireNonNull(executor, "executor is null");
        this.maxMemoryBytes = maxBufferSize.toBytes();
        // One segment can fill while another one is written
        this.targetSegmentBytes = max(1, min(MAX_TARGET_SEGMENT_BYTES, maxMemoryBytes / 2));
        this.maxUnpublishedBytes = MAX_UNPUBLISHED_SEGMENTS * targetSegmentBytes;
        this.pendingPages = IntStream.range(0, outputBuffers.getPartitionCount())
                .mapToObj(_ -> new ArrayList<Slice>())
                .collect(toImmutableList());
        stateMachine.noMoreBuffers();
    }

    /**
     * The storage encrypts the pages by itself.
     */
    @Override
    public boolean usesExternalStorage()
    {
        return false;
    }

    @Override
    public OutputBufferInfo getInfo()
    {
        // The state must be read first, because the segments are known when it is finished
        BufferState state = stateMachine.getState();
        return new OutputBufferInfo(
                "CHECKPOINT",
                state,
                false,
                state.canAddPages(),
                memoryBytes,
                0,
                totalRowsAdded,
                totalPagesAdded,
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                publishedSegments);
    }

    @Override
    public OutputBufferInfo getSummarizedInfo()
    {
        return getInfo();
    }

    @Override
    public BufferState getState()
    {
        return stateMachine.getState();
    }

    @Override
    public double getUtilization()
    {
        return memoryBytes / (double) maxMemoryBytes;
    }

    @Override
    public OutputBufferStatus getStatus()
    {
        return OutputBufferStatus.builder(outputBuffers.getVersion()).build();
    }

    @Override
    public void addStateChangeListener(StateChangeListener<BufferState> stateChangeListener)
    {
        stateMachine.addStateChangeListener(stateChangeListener);
    }

    @Override
    public void setOutputBuffers(OutputBuffers newOutputBuffers)
    {
        outputBuffers.checkValidTransition(newOutputBuffers);
    }

    @Override
    public ListenableFuture<BufferResult> get(OutputBufferId bufferId, long token, DataSize maxSize)
    {
        throw new UnsupportedOperationException();
    }

    @Override
    public ListenableFuture<BufferResult> readAhead(OutputBufferId bufferId, long readerId, long sequenceId, long maxBytes)
    {
        throw new UnsupportedOperationException();
    }

    @Override
    public void acknowledge(OutputBufferId bufferId, long token)
    {
        throw new UnsupportedOperationException();
    }

    @Override
    public void destroy(OutputBufferId bufferId)
    {
        throw new UnsupportedOperationException();
    }

    @Override
    public synchronized ListenableFuture<Void> isFull()
    {
        if (closed || hasSpace()) {
            return immediateVoidFuture();
        }
        if (notFull == null) {
            notFull = SettableFuture.create();
        }
        return nonCancellationPropagating(notFull);
    }

    @GuardedBy("this")
    private boolean hasSpace()
    {
        return memoryBytes < maxMemoryBytes && unpublishedBytes < maxUnpublishedBytes;
    }

    @Override
    public void enqueue(List<Slice> pages)
    {
        enqueue(0, pages);
    }

    @Override
    public void enqueue(int partition, List<Slice> pages)
    {
        requireNonNull(pages, "pages is null");
        checkArgument(partition >= 0 && partition < outputBuffers.getPartitionCount(), "Invalid partition: %s", partition);
        // ignore pages after "no more pages" is set
        // this can happen with a limit query
        if (!stateMachine.getState().canAddPages()) {
            return;
        }

        long bytes = 0;
        long rows = 0;
        for (Slice page : pages) {
            bytes += page.length();
            rows += getSerializedPagePositionCount(page);
        }
        synchronized (this) {
            if (closed || noMorePages) {
                return;
            }
            totalPagesAdded += pages.size();
            totalRowsAdded += rows;
            pendingPages.get(partition).addAll(pages);
            pendingBytes += bytes;
            if (pendingBytes >= targetSegmentBytes) {
                writePendingPages();
            }
            updateMemoryUsage();
        }
    }

    @Override
    public void setNoMorePages()
    {
        if (!stateMachine.noMorePages()) {
            return;
        }
        synchronized (this) {
            if (closed) {
                return;
            }
            if (pendingBytes > 0) {
                writePendingPages();
            }
            noMorePages = true;
        }
        finishIfComplete();
    }

    /**
     * Writes one segment with the pages of all partitions. A segment for each partition would be tiny when there are many.
     */
    @GuardedBy("this")
    private void writePendingPages()
    {
        ImmutableList.Builder<Slice> pages = ImmutableList.builder();
        // the first page of each partition, and last the number of pages
        ImmutableIntArray.Builder partitionStarts = ImmutableIntArray.builder(pendingPages.size() + 1);
        int pageCount = 0;
        for (List<Slice> partitionPages : pendingPages) {
            partitionStarts.add(pageCount);
            pages.addAll(partitionPages);
            pageCount += partitionPages.size();
            partitionPages.clear();
        }
        partitionStarts.add(pageCount);
        List<Slice> segmentPages = pages.build();
        long bytes = pendingBytes;
        pendingBytes = 0;
        writingBytes += bytes;
        activeSegments++;
        Futures.addCallback(
                store.writeSegment(taskId, spillContext, () -> segmentPages),
                new FutureCallback<>()
                {
                    @Override
                    public void onSuccess(SpilledSegment segment)
                    {
                        try {
                            segmentWritten(segment, partitionStarts.build(), bytes);
                        }
                        catch (Throwable e) {
                            fail(e);
                        }
                    }

                    @Override
                    public void onFailure(Throwable failure)
                    {
                        fail(failure);
                    }
                },
                executor);
    }

    private void segmentWritten(SpilledSegment segment, ImmutableIntArray partitionStarts, long bytes)
    {
        SpillRunHandle handle = segment.handle();
        synchronized (this) {
            writingBytes -= bytes;
            if (closed) {
                store.deleteSegment(handle);
                return;
            }
            unpublishedSegments.add(handle);
            unpublishedBytes += bytes;
            updateMemoryUsage();
        }
        unblockProducer();
        List<Long> partitionOffsets = partitionStarts.asList().stream()
                .map(segment.pageOffsets()::get)
                .collect(toImmutableList());
        // Publish each segment right away, because what is not published counts as spill of this node
        Futures.addCallback(
                store.publishSegments(ImmutableList.of(handle)),
                new FutureCallback<>()
                {
                    @Override
                    public void onSuccess(List<SpillRunDescriptor> descriptors)
                    {
                        store.deleteSegment(handle);
                        segmentPublished(handle, new CheckpointSegment(getOnlyElement(descriptors), partitionOffsets), bytes);
                    }

                    @Override
                    public void onFailure(Throwable failure)
                    {
                        store.deleteSegment(handle);
                        fail(failure);
                    }
                },
                executor);
    }

    private void segmentPublished(SpillRunHandle handle, CheckpointSegment segment, long bytes)
    {
        synchronized (this) {
            if (closed) {
                deleteObjects(ImmutableList.of(segment));
                return;
            }
            unpublishedSegments.remove(handle);
            unpublishedBytes -= bytes;
            activeSegments--;
            segments.add(segment);
        }
        unblockProducer();
        finishIfComplete();
    }

    private void unblockProducer()
    {
        SettableFuture<Void> unblocked;
        synchronized (this) {
            if (notFull == null || !hasSpace()) {
                return;
            }
            unblocked = notFull;
            notFull = null;
        }
        unblocked.set(null);
    }

    private void finishIfComplete()
    {
        synchronized (this) {
            if (closed || !noMorePages || activeSegments > 0 || publishedSegments.isPresent()) {
                return;
            }
            publishedSegments = Optional.of(ImmutableList.copyOf(segments));
        }
        if (stateMachine.finish()) {
            synchronized (this) {
                // They belong to the coordinator now
                segments.clear();
            }
        }
        close();
    }

    private void fail(Throwable failure)
    {
        stateMachine.fail(failure);
        close();
    }

    private void deleteObjects(List<CheckpointSegment> segments)
    {
        store.deletePublishedObjects(segments.stream()
                .map(segment -> segment.getDescriptor().remoteKey())
                .collect(toImmutableList()));
    }

    @Override
    public void destroy()
    {
        // Without all output, the checkpoint is of no use
        abort();
    }

    @Override
    public void abort()
    {
        if (stateMachine.abort()) {
            close();
        }
    }

    private void close()
    {
        List<SpillRunHandle> unneededSegments;
        List<CheckpointSegment> unneededObjects;
        SettableFuture<Void> unblocked;
        synchronized (this) {
            if (closed) {
                return;
            }
            closed = true;
            unneededSegments = ImmutableList.copyOf(unpublishedSegments);
            unpublishedSegments.clear();
            unneededObjects = ImmutableList.copyOf(segments);
            segments.clear();
            pendingPages.forEach(List::clear);
            unblocked = notFull;
            notFull = null;
            memoryBytes = 0;
            LocalMemoryContext memoryContext = getMemoryContextOrNull();
            if (memoryContext != null) {
                memoryContext.close();
            }
        }
        // This also stops uploads that have not started, which would keep the next attempt waiting
        unneededSegments.forEach(store::deleteSegment);
        deleteObjects(unneededObjects);
        if (unblocked != null) {
            unblocked.set(null);
        }
    }

    @Override
    public long getPeakMemoryUsage()
    {
        return peakMemoryBytes;
    }

    @Override
    public Optional<Throwable> getFailureCause()
    {
        return stateMachine.getFailureCause();
    }

    @GuardedBy("this")
    private void updateMemoryUsage()
    {
        memoryBytes = pendingBytes + writingBytes;
        peakMemoryBytes = max(peakMemoryBytes, memoryBytes);
        LocalMemoryContext memoryContext = getMemoryContextOrNull();
        if (memoryContext != null) {
            memoryContext.setBytes(memoryBytes);
        }
    }

    @Nullable
    private LocalMemoryContext getMemoryContextOrNull()
    {
        try {
            return memoryContextSupplier.get();
        }
        catch (RuntimeException _) {
            // This is possible with races, e.g., a task is created and then immediately aborted,
            // so that the task context hasn't been created yet (as a result there's no memory context available).
            return null;
        }
    }
}
