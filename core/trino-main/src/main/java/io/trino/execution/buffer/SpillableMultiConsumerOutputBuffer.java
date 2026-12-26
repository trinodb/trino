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
import com.google.common.collect.ImmutableMap;
import com.google.common.primitives.ImmutableLongArray;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import com.google.errorprone.annotations.ThreadSafe;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.log.Logger;
import io.airlift.slice.Slice;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.trino.execution.StateMachine.StateChangeListener;
import io.trino.execution.TaskId;
import io.trino.execution.buffer.BufferPartition.ReleasedPages;
import io.trino.execution.buffer.BufferSegment.PageRange;
import io.trino.execution.buffer.ConsumerCursor.PendingRead;
import io.trino.execution.buffer.ConsumerCursor.SpilledRead;
import io.trino.execution.buffer.PipelinedOutputBuffers.BufferType;
import io.trino.execution.buffer.PipelinedOutputBuffers.OutputBufferId;
import io.trino.execution.v2.memory.DynamicQueryBudget;
import io.trino.execution.v2.memory.DynamicQueryBudget.OwnerHandle;
import io.trino.execution.v2.memory.MaintenanceHeadroom;
import io.trino.execution.v2.memory.MaintenanceHeadroom.Ticket;
import io.trino.execution.v2.memory.ReclaimPriority;
import io.trino.execution.v2.memory.SpillableOwner;
import io.trino.execution.v2.spill.SpillRunDescriptor;
import io.trino.execution.v2.spill.SpillRunHandle;
import io.trino.execution.v2.spill.SpillSegmentStore.SpilledSegment;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.plugin.base.metrics.DurationTiming;
import io.trino.plugin.base.metrics.LongCount;
import io.trino.plugin.base.metrics.TDigestHistogram;
import io.trino.plugin.base.util.Lazy;
import io.trino.plugin.base.util.UncheckedCloser;
import io.trino.spi.UncheckedCloseable;
import io.trino.spi.metrics.Metrics;
import jakarta.annotation.Nullable;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Queue;
import java.util.SequencedSet;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.stream.IntStream;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Verify.verify;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.util.concurrent.Futures.allAsList;
import static com.google.common.util.concurrent.Futures.immediateCancelledFuture;
import static com.google.common.util.concurrent.Futures.immediateFailedFuture;
import static com.google.common.util.concurrent.Futures.immediateFuture;
import static com.google.common.util.concurrent.Futures.nonCancellationPropagating;
import static com.google.common.util.concurrent.Futures.transform;
import static com.google.common.util.concurrent.Futures.transformAsync;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.concurrent.MoreFutures.addSuccessCallback;
import static io.airlift.concurrent.MoreFutures.getDone;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.execution.buffer.BufferResult.emptyResults;
import static io.trino.execution.buffer.BufferState.ABORTED;
import static io.trino.execution.buffer.BufferState.FAILED;
import static io.trino.execution.buffer.BufferState.FINISHED;
import static io.trino.execution.buffer.BufferState.FLUSHING;
import static io.trino.execution.buffer.BufferState.NO_MORE_BUFFERS;
import static io.trino.execution.buffer.OutputBufferInfo.BUFFER_FULL_TIME_METRIC_NAME;
import static io.trino.execution.buffer.OutputBufferInfo.MEMORY_READ_BYTES_METRIC_NAME;
import static io.trino.execution.buffer.OutputBufferInfo.SPILLED_BYTES_METRIC_NAME;
import static io.trino.execution.buffer.OutputBufferInfo.SPILLED_READ_BYTES_METRIC_NAME;
import static io.trino.execution.buffer.OutputBufferInfo.SPILLED_SEGMENTS_METRIC_NAME;
import static io.trino.execution.buffer.PagesSerdeUtil.getSerializedPagePositionCount;
import static io.trino.execution.buffer.PipelinedOutputBuffers.BROADCAST_PARTITION_ID;
import static io.trino.execution.buffer.PipelinedOutputBuffers.BufferType.ARBITRARY;
import static io.trino.execution.buffer.PipelinedOutputBuffers.BufferType.BROADCAST;
import static io.trino.execution.v2.memory.ReclaimPriority.ROUTINE;
import static java.lang.Math.floorMod;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.util.Comparator.comparingInt;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.NANOSECONDS;

/// An output buffer for several consumers that may wait for each other, such as
/// the build and the probe side of one join. The producer must not wait for any
/// of them then, so what a slow consumer has not read yet is spilled once the
/// buffer holds more than its limit in memory.
///
/// All consumers of a partition read the same pages, and clients see the
/// behavior of [ClientBuffer]. A page leaves memory as soon as all consumers have
/// acknowledged it, unless it is being written, so consumers that keep up cause no
/// spill unless memory runs out. Pages are spilled in a [BufferSegment], the oldest
/// first, and are read from memory until the segment is written. A spilled segment
/// is deleted when nobody needs its pages anymore. Until then, the size and
/// position of each page stay in memory and are charged. A broadcast buffer needs
/// every page until all consumers are known.
///
/// Reading spilled pages takes new memory, while a read from memory shares the
/// pages. The new memory has a limit of its own, which is as large as the one for
/// pages in memory, and reads wait in a queue until they fit. Pages that nobody
/// waits for anymore are dropped to make room, and read again later, so the queue
/// never depends on a consumer. Once a request takes pages, they are not charged
/// anymore, because a charge that only a consumer can release could block the
/// producer. A request can hold at most 4 MB of spilled pages, and as much from
/// memory as the client asked for, or one larger page in both cases.
///
/// The producer waits only while too much output is being written, or for the
/// memory pool, like every producer. In the second case the buffer spills
/// everything by itself, because memory revoking does not reach output buffers.
/// The query budget can also ask for the memory at any time, even when the task
/// has no drivers anymore.
///
/// The lock guards the partitions, segments and cursors, and nothing else is done
/// under it: a step under the lock collects its [Effects], and applies them after
/// leaving it. Memory is reserved before a page becomes visible, and released
/// after it is gone. The end of every read and write is handled on `executor`.
///
/// When the buffer ends in any way, it drops everything and its memory charge at
/// once. A read or write under way cannot be stopped, so it cleans up when it
/// ends. A write that has not started stores nothing.
@ThreadSafe
public class SpillableMultiConsumerOutputBuffer
        implements OutputBuffer
{
    private static final Logger log = Logger.get(SpillableMultiConsumerOutputBuffer.class);

    private static final long MAX_SPILLED_READ_BYTES = DataSize.of(4, MEGABYTE).toBytes();
    // what the store uses to write a segment, apart from a copy of one page
    private static final long MAX_WRITE_BUFFER_BYTES = DataSize.of(1, MEGABYTE).toBytes();

    private final TaskId taskId;
    private final long taskInstanceId;
    private final OutputBufferStateMachine stateMachine;
    private final BufferType type;
    private final long maxMemoryBytes;
    private final long targetSegmentBytes;
    private final long maxInFlightSpillBytes;
    private final OutputBufferMemoryManager memoryManager;
    private final Executor executor;
    private final Runnable notifyStatusChanged;
    private final OutputBufferSpill spill;

    // Registered with the first pages or request after the budget exists. A V2 task creates it, maybe after the last page.
    private final AtomicBoolean budgetOwnerRegistered = new AtomicBoolean();
    private final SettableFuture<OwnerHandle> budgetOwner = SettableFuture.create();

    private final List<BufferPartition> partitions;
    private final AtomicInteger nextPartition = new AtomicInteger();
    private final AtomicBoolean laggingReported = new AtomicBoolean();

    // These change only under the lock, and are read without it.
    private volatile PipelinedOutputBuffers outputBuffers;
    private final Map<OutputBufferId, ConsumerCursor> cursors = new ConcurrentHashMap<>();
    // Pages in memory that are not being written. A reclaim can free all of them.
    private final AtomicLong residentBytes = new AtomicLong();
    // pages that a consumer needs, in memory or spilled
    private final AtomicLong neededBytes = new AtomicLong();
    private final AtomicLong neededPages = new AtomicLong();
    private final AtomicLong inFlightSpillBytes = new AtomicLong();

    @GuardedBy("this")
    private boolean noMorePages;
    // The buffer has ended and holds nothing anymore.
    @GuardedBy("this")
    private boolean closed;
    // Oldest first. Only the last one takes more pages, when it is the active one.
    @GuardedBy("this")
    private final Queue<BufferSegment> residentSegments = new ArrayDeque<>();
    @GuardedBy("this")
    @Nullable
    private BufferSegment activeSegment;
    // the segments that are being written or are spilled, each with its write
    @GuardedBy("this")
    private final Map<BufferSegment, SegmentWrite> writtenSegments = new LinkedHashMap<>();
    // what the producer waits for while too much is being written
    @GuardedBy("this")
    @Nullable
    private SettableFuture<Void> spillBacklog;
    // changes together with spillBacklog, and is read without the lock
    private volatile BacklogTime backlogTime = new BacklogTime(0, OptionalLong.empty());
    // Memory ran out while something was being written, so everything has to be spilled when that has ended.
    @GuardedBy("this")
    private boolean spillAfterWrites;

    @GuardedBy("this")
    private final Queue<SpilledRead> queuedReads = new ArrayDeque<>();
    // finished reads whose pages no request has taken yet, the oldest first
    @GuardedBy("this")
    private final SequencedSet<SpilledRead> unclaimedReads = new LinkedHashSet<>();
    // the memory of reads under way, and of pages that no request has taken yet
    @GuardedBy("this")
    private long spilledReadBytes;

    @GuardedBy("this")
    private int activePublishes;
    // to delete when the last publish ends
    @GuardedBy("this")
    private final List<SpillRunHandle> unneededWhilePublishing = new ArrayList<>();

    private final LongAdder totalRowsAdded = new LongAdder();
    private final LongAdder totalPagesAdded = new LongAdder();
    private final LongAdder totalMemoryReadBytes = new LongAdder();
    private final LongAdder totalSpilledBytes = new LongAdder();
    private final LongAdder totalSpilledReadBytes = new LongAdder();
    private final LongAdder totalSpilledSegments = new LongAdder();

    /// @param outputBuffers all consumers of a partitioned buffer. A broadcast buffer gets its consumers from [#setOutputBuffers].
    /// @param maxBufferSize how much the buffer keeps in memory before it spills
    /// @param executor handles the end of IO, and completes the requests that waited for it
    public SpillableMultiConsumerOutputBuffer(
            TaskId taskId,
            long taskInstanceId,
            OutputBufferStateMachine stateMachine,
            PipelinedOutputBuffers outputBuffers,
            DataSize maxBufferSize,
            Lazy<LocalMemoryContext> memoryContextSupplier,
            Executor executor,
            Runnable notifyStatusChanged,
            OutputBufferSpill spill)
    {
        this.taskId = requireNonNull(taskId, "taskId is null");
        this.taskInstanceId = taskInstanceId;
        this.stateMachine = requireNonNull(stateMachine, "stateMachine is null");
        this.type = outputBuffers.getType();
        checkArgument(type != ARBITRARY, "Consumers of an ARBITRARY output buffer do not read the same pages");
        this.maxMemoryBytes = maxBufferSize.toBytes();
        this.executor = requireNonNull(executor, "executor is null");
        this.notifyStatusChanged = requireNonNull(notifyStatusChanged, "notifyStatusChanged is null");
        this.spill = requireNonNull(spill, "spill is null");
        // One segment can fill while another one is written.
        this.targetSegmentBytes = max(1, min(spill.targetSegmentSize().toBytes(), maxMemoryBytes / 2));
        this.maxInFlightSpillBytes = spill.maxInFlightSpillSize().toBytes();
        this.memoryManager = new OutputBufferMemoryManager(maxMemoryBytes, memoryContextSupplier, executor);
        memoryManager.setNoBlockOnFull();

        if (type == BROADCAST) {
            this.outputBuffers = PipelinedOutputBuffers.createInitial(BROADCAST);
            this.partitions = ImmutableList.of(new BufferPartition(BROADCAST_PARTITION_ID));
            return;
        }

        checkArgument(outputBuffers.isNoMoreBufferIds(), "Expected a final output buffer descriptor");
        this.outputBuffers = outputBuffers;
        int partitionCount = (int) outputBuffers.getBuffers().values().stream().distinct().count();
        this.partitions = IntStream.range(0, partitionCount)
                .mapToObj(BufferPartition::new)
                .collect(toImmutableList());
        outputBuffers.getBuffers().forEach((bufferId, partitionId) -> {
            checkArgument(partitionId >= 0 && partitionId < partitionCount, "Partitions are not consecutive: %s", outputBuffers.getBuffers());
            BufferPartition partition = partitions.get(partitionId);
            ConsumerCursor cursor = new ConsumerCursor(bufferId, partition);
            partition.consumers().add(cursor);
            cursors.put(bufferId, cursor);
        });
        stateMachine.noMoreBuffers();
        checkFlushComplete();
    }

    @Override
    public void addStateChangeListener(StateChangeListener<BufferState> stateChangeListener)
    {
        stateMachine.addStateChangeListener(stateChangeListener);
    }

    @Override
    public BufferState getState()
    {
        return stateMachine.getState();
    }

    @Override
    public Optional<Throwable> getFailureCause()
    {
        return stateMachine.getFailureCause();
    }

    /// How close the producer is to waiting for writes. The task runs fewer splits
    /// when this is high. Output that consumers have not read must not count,
    /// because the producer never waits for them.
    @Override
    public double getUtilization()
    {
        return inFlightSpillBytes.get() / (double) maxInFlightSpillBytes;
    }

    @Override
    public OutputBufferStatus getStatus()
    {
        // the same thresholds as in PartitionedOutputBuffer and BroadcastOutputBuffer
        double threshold = type == BROADCAST ? 0.5 : 1;
        // Schedulers start further consumers when much output is unread, also when it is spilled.
        double unreadOutput = neededBytes.get() / (double) maxMemoryBytes;
        return OutputBufferStatus.builder(outputBuffers.getVersion())
                .setOverutilized(unreadOutput > threshold && stateMachine.getState().canAddPages())
                .build();
    }

    /// Clients get all pages from this worker, also the spilled ones.
    @Override
    public boolean usesExternalStorage()
    {
        return false;
    }

    @Override
    public long getPeakMemoryUsage()
    {
        return memoryManager.getPeakMemoryUsage();
    }

    @Override
    public OutputBufferInfo getInfo()
    {
        //
        // NOTE: this code must be lock free so we do not hang for state machine updates
        //

        // always get the state first before any other stats
        BufferState state = stateMachine.getState();

        List<PipelinedBufferInfo> bufferInfos = cursors.values().stream()
                .map(ConsumerCursor::info)
                .sorted(comparingInt(info -> info.bufferId().id()))
                .collect(toImmutableList());
        long totalBufferedPages;
        if (type == BROADCAST) {
            totalBufferedPages = neededPages.get();
        }
        else {
            totalBufferedPages = bufferInfos.stream().mapToLong(PipelinedBufferInfo::bufferedPages).sum();
        }
        // The memory manager never reports a full buffer, so all of the buffer full time is waiting for writes.
        Metrics spillMetrics = new Metrics(ImmutableMap.of(
                BUFFER_FULL_TIME_METRIC_NAME, new DurationTiming(new Duration(backlogTime.nanos(), NANOSECONDS)),
                MEMORY_READ_BYTES_METRIC_NAME, new LongCount(totalMemoryReadBytes.sum()),
                SPILLED_BYTES_METRIC_NAME, new LongCount(totalSpilledBytes.sum()),
                SPILLED_READ_BYTES_METRIC_NAME, new LongCount(totalSpilledReadBytes.sum()),
                SPILLED_SEGMENTS_METRIC_NAME, new LongCount(totalSpilledSegments.sum())));
        return new OutputBufferInfo(
                type.name(),
                state,
                state.canAddBuffers(),
                state.canAddPages(),
                memoryManager.getBufferedBytes(),
                totalBufferedPages,
                totalRowsAdded.sum(),
                totalPagesAdded.sum(),
                Optional.of(bufferInfos),
                Optional.of(new TDigestHistogram(memoryManager.getUtilizationHistogram())),
                Optional.empty(),
                Optional.of(memoryManager.getMetrics().mergeWith(spillMetrics)));
    }

    @Override
    public OutputBufferInfo getSummarizedInfo()
    {
        //
        // NOTE: this code must be lock free so we do not hang for state machine updates
        //

        // always get the state first before any other stats
        BufferState state = stateMachine.getState();

        long totalBufferedPages;
        if (type == BROADCAST) {
            totalBufferedPages = neededPages.get();
        }
        else {
            totalBufferedPages = cursors.values().stream().mapToLong(cursor -> cursor.info().bufferedPages()).sum();
        }
        return new OutputBufferInfo(
                type.name(),
                state,
                state.canAddBuffers(),
                state.canAddPages(),
                memoryManager.getBufferedBytes(),
                totalBufferedPages,
                totalRowsAdded.sum(),
                totalPagesAdded.sum(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty());
    }

    @Override
    public void setOutputBuffers(OutputBuffers newOutputBuffers)
    {
        requireNonNull(newOutputBuffers, "newOutputBuffers is null");
        checkArgument(newOutputBuffers instanceof PipelinedOutputBuffers, "newOutputBuffers is expected to be an instance of PipelinedOutputBuffers");

        Effects effects = new Effects();
        synchronized (this) {
            // ignore buffers added after query finishes, which can happen when a query is canceled
            // also ignore old versions, which is normal
            if (stateMachine.getState().isTerminal() || outputBuffers.getVersion() >= newOutputBuffers.getVersion()) {
                return;
            }
            outputBuffers.checkValidTransition(newOutputBuffers);
            outputBuffers = (PipelinedOutputBuffers) newOutputBuffers;

            for (OutputBufferId bufferId : outputBuffers.getBuffers().keySet()) {
                if (!cursors.containsKey(bufferId)) {
                    addBroadcastCursor(bufferId);
                }
            }
            if (outputBuffers.isNoMoreBufferIds()) {
                checkState(
                        outputBuffers.getBuffers().keySet().containsAll(cursors.keySet()),
                        "Final output buffers %s does not contain all created buffer ids: %s",
                        outputBuffers.getBuffers().keySet(),
                        cursors.keySet());
                for (BufferPartition partition : partitions) {
                    releasePages(partition, effects);
                }
            }
        }
        effects.apply();

        if (outputBuffers.isNoMoreBufferIds()) {
            stateMachine.noMoreBuffers();
        }
        checkFlushComplete();
    }

    @GuardedBy("this")
    private ConsumerCursor getOrCreateCursor(OutputBufferId bufferId)
    {
        ConsumerCursor cursor = cursors.get(bufferId);
        if (cursor != null) {
            return cursor;
        }
        checkArgument(type == BROADCAST, "Unknown output buffer: %s", bufferId);

        // As in BroadcastOutputBuffer, a consumer can ask for pages before the coordinator has declared it, and also
        // after the buffer has ended.
        BufferState state = stateMachine.getState();
        checkState(state == ABORTED || state == FAILED || canAddConsumers(), "No more buffers already set");
        return addBroadcastCursor(bufferId);
    }

    @GuardedBy("this")
    private ConsumerCursor addBroadcastCursor(OutputBufferId bufferId)
    {
        BufferPartition partition = partitions.get(BROADCAST_PARTITION_ID);
        ConsumerCursor cursor = new ConsumerCursor(bufferId, partition);
        if (stateMachine.getState() == FINISHED) {
            cursor.destroy();
        }
        else if (!closed) {
            partition.consumers().add(cursor);
            if (noMorePages) {
                cursor.setNoMorePages();
            }
        }
        cursors.put(bufferId, cursor);
        return cursor;
    }

    @GuardedBy("this")
    private boolean canAddConsumers()
    {
        return type == BROADCAST && !outputBuffers.isNoMoreBufferIds();
    }

    @Override
    public ListenableFuture<Void> isFull()
    {
        if (inFlightSpillBytes.get() >= maxInFlightSpillBytes) {
            synchronized (this) {
                if (!closed && inFlightSpillBytes.get() >= maxInFlightSpillBytes) {
                    if (spillBacklog == null) {
                        spillBacklog = SettableFuture.create();
                        backlogTime = backlogTime.start();
                    }
                    return spillBacklog;
                }
            }
        }
        return memoryManager.getBufferBlockedFuture();
    }

    @GuardedBy("this")
    private void endBacklog(Effects effects)
    {
        if (spillBacklog != null) {
            effects.endedBacklog = spillBacklog;
            spillBacklog = null;
            backlogTime = backlogTime.end();
        }
    }

    /// Adds the pages to one partition. Each call takes the next partition.
    @Override
    public void enqueue(List<Slice> pages)
    {
        enqueue(floorMod(nextPartition.getAndIncrement(), partitions.size()), pages);
    }

    @Override
    public void enqueue(int partitionNumber, List<Slice> pages)
    {
        requireNonNull(pages, "pages is null");
        BufferPartition partition = partitions.get(partitionNumber);

        // ignore pages after "no more pages" is set
        // this can happen with a limit query
        if (!stateMachine.getState().canAddPages()) {
            return;
        }
        registerBudgetOwner();

        long bytesAdded = 0;
        for (Slice page : pages) {
            bytesAdded += page.getRetainedSize();
            totalRowsAdded.add(getSerializedPagePositionCount(page));
        }
        totalPagesAdded.add(pages.size());

        memoryManager.updateMemoryUsage(bytesAdded);
        Effects effects = new Effects();
        synchronized (this) {
            if (closed || noMorePages || (partition.consumers().isEmpty() && !canAddConsumers())) {
                effects.releasedBytes += bytesAdded;
            }
            else {
                addPages(partition, pages, bytesAdded, effects);
            }
        }
        effects.apply();
        spillExcess();

        // The first time that consumers lag, update the task status. This makes the scheduler send the remaining
        // consumers. Until then the buffer keeps every page.
        if (!laggingReported.get()
                && neededBytes.get() > maxMemoryBytes
                && stateMachine.getState().canAddBuffers()
                && laggingReported.compareAndSet(false, true)) {
            notifyStatusChanged.run();
        }
    }

    @GuardedBy("this")
    private void addPages(BufferPartition partition, List<Slice> pages, long bytes, Effects effects)
    {
        for (Slice page : pages) {
            if (activeSegment == null) {
                activeSegment = new BufferSegment();
                residentSegments.add(activeSegment);
            }
            partition.append(activeSegment, page);
            if (activeSegment.neededBytes() >= targetSegmentBytes) {
                activeSegment = null;
            }
        }
        residentBytes.addAndGet(bytes);
        neededBytes.addAndGet(bytes);
        neededPages.addAndGet(pages.size());
        for (ConsumerCursor cursor : partition.consumers()) {
            cursor.updateInfo();
            serveWaitingRequest(cursor, effects);
        }
    }

    @Override
    public ListenableFuture<BufferResult> get(OutputBufferId bufferId, long startingSequenceId, DataSize maxSize)
    {
        requireNonNull(bufferId, "bufferId is null");
        checkArgument(maxSize.toBytes() > 0, "maxSize must be at least 1 byte");

        if (!stateMachine.getState().isTerminal()) {
            registerBudgetOwner();
        }

        ListenableFuture<BufferResult> future;
        Effects effects = new Effects();
        synchronized (this) {
            ConsumerCursor cursor = getOrCreateCursor(bufferId);
            acknowledge(cursor, startingSequenceId, effects);

            // A client has one request at a time, so it has given up on the last one.
            abandonRequest(cursor, effects);
            future = read(cursor, new PendingRead(startingSequenceId, maxSize.toBytes(), OptionalLong.empty(), SettableFuture.create()), effects);
        }
        effects.apply();
        startReads();
        return future;
    }

    /// The retained size of the pages limits a batch. It is never smaller than their serialized size.
    @Override
    public ListenableFuture<BufferResult> readAhead(OutputBufferId bufferId, long readerId, long sequenceId, long maxBytes)
    {
        requireNonNull(bufferId, "bufferId is null");
        checkArgument(readerId >= 0, "Invalid reader id: %s", readerId);
        checkArgument(sequenceId >= 0, "Invalid sequence id: %s", sequenceId);
        checkArgument(maxBytes > 0, "maxBytes must be at least 1 byte");

        if (!stateMachine.getState().isTerminal()) {
            registerBudgetOwner();
        }

        ListenableFuture<BufferResult> future;
        Effects effects = new Effects();
        synchronized (this) {
            // As in ClientBuffer, a read that fails or is refused leaves the current one in place.
            ConsumerCursor cursor = getOrCreateCursor(bufferId);
            if (readerId < cursor.newestReaderId()) {
                return immediateCancelledFuture();
            }
            long nextSequence = cursor.partition().nextSequence();
            checkArgument(cursor.isDestroyed() || sequenceId <= nextSequence, "Invalid sequence id %s, the next page is %s", sequenceId, nextSequence);
            if (sequenceId < cursor.acknowledged()) {
                return immediateCancelledFuture();
            }
            cursor.setNewestReaderId(readerId);

            PendingRead oldRequest = cursor.pendingRead;
            if (oldRequest != null && oldRequest.isReadAhead() && oldRequest.readerId().orElseThrow() < readerId) {
                cancelRequest(cursor, effects);
            }
            else {
                abandonRequest(cursor, effects);
            }
            future = read(cursor, new PendingRead(sequenceId, maxBytes, OptionalLong.of(readerId), SettableFuture.create()), effects);
        }
        effects.apply();
        startReads();
        return future;
    }

    @GuardedBy("this")
    private ListenableFuture<BufferResult> read(ConsumerCursor cursor, PendingRead request, Effects effects)
    {
        Optional<BufferResult> result = tryRead(cursor, request, effects);
        if (result.isPresent()) {
            return immediateFuture(result.get());
        }
        cursor.pendingRead = request;
        return request.result();
    }

    @Override
    public void acknowledge(OutputBufferId bufferId, long sequenceId)
    {
        requireNonNull(bufferId, "bufferId is null");

        Effects effects = new Effects();
        synchronized (this) {
            acknowledge(getOrCreateCursor(bufferId), sequenceId, effects);
        }
        effects.apply();
        startReads();
    }

    @GuardedBy("this")
    private void acknowledge(ConsumerCursor cursor, long sequenceId, Effects effects)
    {
        checkArgument(sequenceId >= 0, "Invalid sequence id");
        if (closed || cursor.isDestroyed() || sequenceId <= cursor.acknowledged()) {
            return;
        }
        checkArgument(sequenceId <= cursor.partition().nextSequence(), "Invalid sequence id");
        cursor.acknowledge(sequenceId);
        // A request or a spilled read that starts before `sequenceId` is for pages that the client has. One that starts
        // there or later is for pages that it still needs, and stays.
        PendingRead request = cursor.pendingRead;
        if (request != null && request.sequence() < sequenceId) {
            if (request.isReadAhead()) {
                cancelRequest(cursor, effects);
            }
            else {
                abandonRequest(cursor, effects);
            }
        }
        if (cursor.spilledRead != null && cursor.spilledRead.sequence < sequenceId) {
            abandonSpilledRead(cursor, effects);
        }
        releasePages(cursor.partition(), effects);
    }

    @GuardedBy("this")
    private void abandonRequest(ConsumerCursor cursor, Effects effects)
    {
        PendingRead request = cursor.pendingRead;
        if (request != null) {
            cursor.pendingRead = null;
            effects.complete(request, emptyResults(taskInstanceId, request.sequence(), false));
        }
    }

    /// End a read ahead that a newer reader replaced, or whose pages the client has acknowledged.
    @GuardedBy("this")
    private void cancelRequest(ConsumerCursor cursor, Effects effects)
    {
        effects.cancel(cursor.pendingRead);
        cursor.pendingRead = null;
    }

    @GuardedBy("this")
    private void abandonSpilledRead(ConsumerCursor cursor, Effects effects)
    {
        SpilledRead read = cursor.spilledRead;
        if (read == null) {
            return;
        }
        cursor.spilledRead = null;
        if (unclaimedReads.remove(read)) {
            releaseReadMemory(read, read.chargedBytes, effects);
        }
        else {
            // A read under way is not queued anymore, and releases its memory when it ends.
            queuedReads.remove(read);
        }
    }

    /// Serve a request that waits for pages to arrive, now that some did or that no more will.
    @GuardedBy("this")
    private void serveWaitingRequest(ConsumerCursor cursor, Effects effects)
    {
        PendingRead request = cursor.pendingRead;
        if (request == null || cursor.spilledRead != null) {
            return;
        }
        if (request.result().isDone()) {
            // The client has given up on it.
            cursor.pendingRead = null;
            return;
        }
        Optional<BufferResult> result = tryRead(cursor, request, effects);
        if (result.isPresent()) {
            cursor.pendingRead = null;
            effects.complete(request, result.get());
        }
    }

    /// What a request gets. When it has to wait, this returns nothing, and makes
    /// sure that the pages are being read if they are spilled.
    @GuardedBy("this")
    private Optional<BufferResult> tryRead(ConsumerCursor cursor, PendingRead request, Effects effects)
    {
        long sequenceId = request.sequence();
        long maxBytes = request.maxBytes();
        if (sequenceId < cursor.acknowledged()) {
            // an old request, and the client has these pages
            return Optional.of(emptyResults(taskInstanceId, sequenceId, false));
        }
        // A plain request has acknowledged the pages before it, unless the buffer was destroyed or closed already.
        long position = request.isReadAhead() ? sequenceId : cursor.acknowledged();
        if (cursor.isComplete(position)) {
            return Optional.of(emptyResults(taskInstanceId, position, true));
        }
        if (closed) {
            // The task was aborted or has failed. Clients must not take this for the end of the output, so they wait.
            return Optional.empty();
        }
        verify(sequenceId == position, "Pages before the requested ones are not acknowledged");
        if (cursor.spilledRead != null && cursor.spilledRead.sequence != sequenceId) {
            // The client has moved on, or reads again what it has not acknowledged.
            abandonSpilledRead(cursor, effects);
        }
        if (sequenceId == cursor.partition().nextSequence()) {
            return Optional.empty();
        }

        SpilledRead read = cursor.spilledRead;
        if (read != null) {
            if (read.pages == null) {
                return Optional.empty();
            }
            cursor.spilledRead = null;
            unclaimedReads.remove(read);
            releaseReadMemory(read, read.chargedBytes, effects);
            return Optional.of(createResult(sequenceId, read.pages, maxBytes));
        }

        PageRange range = cursor.partition().rangesFrom(sequenceId).iterator().next();
        if (range.segment().spilled() != null) {
            cursor.spilledRead = new SpilledRead(cursor, range, sequenceId, range.batchEnd(sequenceId, min(maxBytes, MAX_SPILLED_READ_BYTES)));
            queuedReads.add(cursor.spilledRead);
            return Optional.empty();
        }
        return Optional.of(readFromMemory(cursor.partition(), sequenceId, maxBytes));
    }

    @GuardedBy("this")
    private BufferResult readFromMemory(BufferPartition partition, long sequenceId, long maxBytes)
    {
        List<Slice> pages = new ArrayList<>();
        long bytes = 0;
        long nextSequence = sequenceId;
        for (PageRange range : partition.rangesFrom(sequenceId)) {
            if (range.segment().spilled() != null || bytes >= maxBytes) {
                break;
            }
            pages.addAll(range.pagesFrom(nextSequence));
            bytes += range.bytes(nextSequence, range.endSequence());
            nextSequence = range.endSequence();
        }
        BufferResult result = createResult(sequenceId, pages, maxBytes);
        totalMemoryReadBytes.add(retainedBytes(result.serializedPages()));
        return result;
    }

    /// The first pages of these that fit, and at least one.
    private BufferResult createResult(long sequenceId, List<Slice> pages, long maxBytes)
    {
        int count = 0;
        long bytes = 0;
        for (Slice page : pages) {
            bytes += page.getRetainedSize();
            if (count > 0 && bytes > maxBytes) {
                break;
            }
            count++;
        }
        return new BufferResult(taskInstanceId, sequenceId, sequenceId + count, false, ImmutableList.copyOf(pages.subList(0, count)));
    }

    private static long retainedBytes(List<Slice> pages)
    {
        return pages.stream().mapToLong(Slice::getRetainedSize).sum();
    }

    @Override
    public void destroy(OutputBufferId bufferId)
    {
        requireNonNull(bufferId, "bufferId is null");

        Effects effects = new Effects();
        synchronized (this) {
            destroy(getOrCreateCursor(bufferId), effects);
        }
        effects.apply();
        startReads();
        checkFlushComplete();
    }

    @GuardedBy("this")
    private void destroy(ConsumerCursor cursor, Effects effects)
    {
        if (cursor.isDestroyed()) {
            return;
        }
        cursor.destroy();
        abandonSpilledRead(cursor, effects);
        if (cursor.pendingRead != null && cursor.pendingRead.isReadAhead()) {
            // As in ClientBuffer, a reader that is ahead learns that there is nothing more.
            serveWaitingRequest(cursor, effects);
        }
        abandonRequest(cursor, effects);
        cursor.partition().consumers().remove(cursor);
        releasePages(cursor.partition(), effects);
    }

    @Override
    public void setNoMorePages()
    {
        stateMachine.noMorePages();
        Effects effects = new Effects();
        synchronized (this) {
            // Pages are ignored after a failure or an abort, so no client may take this for the end of the output.
            if (!stateMachine.getState().isTerminal()) {
                noMorePages = true;
                for (ConsumerCursor cursor : cursors.values()) {
                    cursor.setNoMorePages();
                    serveWaitingRequest(cursor, effects);
                }
            }
        }
        effects.apply();
        checkFlushComplete();
    }

    private void checkFlushComplete()
    {
        BufferState state = stateMachine.getState();
        if (state != FLUSHING && state != NO_MORE_BUFFERS) {
            return;
        }
        if (cursors.values().stream().allMatch(cursor -> cursor.info().finished())) {
            destroy();
        }
    }

    @Override
    public void destroy()
    {
        // ignore destroy if the buffer already in a terminal state.
        if (stateMachine.finish()) {
            close(true);
        }
    }

    @Override
    public void abort()
    {
        // ignore abort if the buffer already in a terminal state.
        if (stateMachine.abort()) {
            close(false);
            // DO NOT destroy buffers or set no more pages.  The coordinator manages the teardown of failed queries.
        }
    }

    /// Output is lost, so the task has to fail.
    private void fail(Throwable cause)
    {
        if (!stateMachine.getState().isTerminal() && stateMachine.fail(cause)) {
            close(false);
        }
    }

    /// Drop everything. Only the buffer's end in the state machine comes before this.
    ///
    /// @param destroyConsumers whether clients see the end of the output. Otherwise they wait.
    private void close(boolean destroyConsumers)
    {
        Effects effects = new Effects();
        List<ListenableFuture<Ticket>> headroomRequests = new ArrayList<>();
        synchronized (this) {
            if (destroyConsumers) {
                for (ConsumerCursor cursor : cursors.values()) {
                    destroy(cursor, effects);
                }
            }
            closed = true;
            for (BufferPartition partition : partitions) {
                partition.clear();
            }
            for (ConsumerCursor cursor : cursors.values()) {
                cursor.spilledRead = null;
            }
            queuedReads.clear();
            unclaimedReads.clear();
            residentSegments.clear();
            activeSegment = null;
            for (SegmentWrite write : writtenSegments.values()) {
                SpilledSegment spilled = write.segment.spilled();
                if (spilled != null) {
                    deleteSegment(spilled.handle(), effects);
                }
                else {
                    // The write deletes what it has stored when it ends. That can take long, so it must not keep the pages.
                    write.pages = null;
                    write.segment.clear();
                    if (write.headroomRequest != null) {
                        headroomRequests.add(write.headroomRequest);
                    }
                }
            }
            writtenSegments.clear();
            residentBytes.set(0);
            neededBytes.set(0);
            neededPages.set(0);
            endBacklog(effects);
            spillAfterWrites = false;
            // Closing the memory manager releases all memory, also when the memory accounting of the task has ended.
            effects.releasedBytes = 0;
        }
        // Each step runs even if another one fails, the last one first.
        try (UncheckedCloser steps = UncheckedCloser.create()) {
            // Writes that still wait for headroom end now, so they do not hold back those of other buffers.
            headroomRequests.forEach(request -> steps.register(() -> request.cancel(false)));
            steps.register(() -> addSuccessCallback(budgetOwner, OwnerHandle::close));
            steps.register(memoryManager::close);
            steps.register(effects::apply);
        }
    }

    /// Release the pages that all consumers have acknowledged.
    @GuardedBy("this")
    private void releasePages(BufferPartition partition, Effects effects)
    {
        if (closed || canAddConsumers()) {
            return;
        }
        long firstNeeded = partition.consumers().stream()
                .mapToLong(ConsumerCursor::acknowledged)
                .min()
                .orElse(partition.nextSequence());
        for (ReleasedPages released : partition.release(firstNeeded)) {
            BufferSegment segment = released.segment();
            neededPages.addAndGet(-released.pageCount());
            neededBytes.addAndGet(-released.bytes());
            if (segment.isResident()) {
                residentBytes.addAndGet(-released.bytes());
                effects.releasedBytes += released.bytes();
                if (segment.neededBytes() == 0 && segment != activeSegment) {
                    residentSegments.remove(segment);
                }
            }
            else if (segment.neededBytes() == 0 && segment.spilled() != null) {
                writtenSegments.remove(segment);
                effects.releasedBytes += segment.indexBytes();
                deleteSegment(segment.spilled().handle(), effects);
            }
        }
    }

    @GuardedBy("this")
    private void deleteSegment(SpillRunHandle segment, Effects effects)
    {
        if (activePublishes > 0) {
            unneededWhilePublishing.add(segment);
        }
        else {
            effects.unneededSegments.add(segment);
        }
    }

    /// Spill what is over the limit, or everything while the memory pool is exhausted.
    private void spillExcess()
    {
        if (memoryManager.getBufferBlockedFuture().isDone()) {
            spillDownTo(maxMemoryBytes, false);
        }
        else {
            dropUnclaimedReads();
            spillDownTo(0, true);
        }
    }

    private void spillDownTo(long limit, boolean fillActiveSegment)
    {
        while (startWrite(limit, fillActiveSegment, ROUTINE).isPresent()) {
            // each write takes one segment
        }
    }

    /// Write the oldest segment, unless at most `limit` bytes are in memory apart from what is being written.
    ///
    /// While memory is exhausted, every page that arrives would become a segment.
    /// With `fillActiveSegment`, the active segment takes them while something else
    /// is being written, and everything is spilled when that has ended.
    private Optional<SegmentWrite> startWrite(long limit, boolean fillActiveSegment, ReclaimPriority priority)
    {
        if (residentBytes.get() <= limit) {
            return Optional.empty();
        }
        // The budget has to know that a spill is under way before its bytes stop being reclaimable. If it sees neither,
        // it fails the peers that wait for memory.
        UncheckedCloseable spillMark = spill.budget().get()
                .map(DynamicQueryBudget::beginSpill)
                .orElse(() -> {});
        SegmentWrite write;
        synchronized (this) {
            if (residentBytes.get() <= limit) {
                write = null;
            }
            else if (fillActiveSegment && residentSegments.element() == activeSegment && inFlightSpillBytes.get() > 0) {
                spillAfterWrites = true;
                write = null;
            }
            else {
                BufferSegment segment = residentSegments.remove();
                if (segment == activeSegment) {
                    activeSegment = null;
                }
                write = new SegmentWrite(segment, segment.neededBytes(), segment.startWrite(), spillMark);
                writtenSegments.put(segment, write);
                residentBytes.addAndGet(-write.bytes);
                inFlightSpillBytes.addAndGet(write.bytes);
            }
        }
        if (write == null) {
            spillMark.close();
            return Optional.empty();
        }

        MaintenanceHeadroom headroom = spill.headroom();
        if (headroom.maxTicketBytes() == 0) {
            writePages(write);
        }
        else {
            long ticketBytes = min(min(write.bytes, MAX_WRITE_BUFFER_BYTES) + write.largestPageBytes, headroom.maxTicketBytes());
            ListenableFuture<Ticket> request = headroom.acquire(ticketBytes, ticketBytes, priority);
            boolean ended;
            synchronized (this) {
                write.headroomRequest = request;
                ended = closed;
            }
            if (ended) {
                // The buffer ended before it could see the request.
                request.cancel(false);
            }
            // A request is canceled only after the buffer has ended, so this does not write without a ticket.
            request.addListener(
                    () -> {
                        if (!request.isCancelled()) {
                            write.ticket = getDone(request);
                        }
                        writePages(write);
                    },
                    directExecutor());
        }
        return Optional.of(write);
    }

    private void writePages(SegmentWrite write)
    {
        ListenableFuture<SpilledSegment> spilled;
        if (stateMachine.getState().isTerminal()) {
            // The buffer ended while the write waited for headroom.
            spilled = immediateFailedFuture(new CancellationException("Output buffer has ended"));
        }
        else {
            spilled = spill.store().writeSegment(taskId, spill.spillContext(), () -> pagesToWrite(write));
        }
        spilled.addListener(() -> finishWrite(write, spilled), executor);
    }

    /// The store asks for the pages when it starts to write. It gets all of them, also
    /// those that nobody needs anymore, because the ranges have their place among them.
    private synchronized List<Slice> pagesToWrite(SegmentWrite write)
    {
        if (closed || write.segment.neededBytes() == 0) {
            throw new CancellationException("Nobody needs the segment anymore");
        }
        return write.pages;
    }

    private void finishWrite(SegmentWrite write, ListenableFuture<SpilledSegment> future)
    {
        // Each step runs even if another one fails, the last one first.
        try (UncheckedCloser steps = UncheckedCloser.create()) {
            steps.register(write.spillMark);
            if (write.ticket != null) {
                steps.register(write.ticket);
            }
            SpilledSegment spilled = null;
            Throwable failure = null;
            try {
                spilled = getDone(future);
            }
            catch (Throwable e) {
                failure = e;
            }
            WriteEnd end = endWrite(write, spilled, failure);
            if (end.spillEverything()) {
                steps.register(() -> spillDownTo(0, false));
            }
            steps.register(() -> write.freedBytes.set(end.freedBytes()));
            if (end.outputLoss() != null) {
                steps.register(() -> fail(end.outputLoss()));
            }
            else if (failure != null && !(failure instanceof CancellationException)) {
                log.warn(failure, "Failed to spill output of task %s that nobody needs anymore", taskId);
            }
            steps.register(end.effects()::apply);
        }
    }

    private WriteEnd endWrite(SegmentWrite write, @Nullable SpilledSegment spilled, @Nullable Throwable failure)
    {
        Effects effects = new Effects();
        synchronized (this) {
            if (inFlightSpillBytes.addAndGet(-write.bytes) < maxInFlightSpillBytes) {
                endBacklog(effects);
            }
            write.pages = null;
            if (closed) {
                if (spilled != null) {
                    deleteSegment(spilled.handle(), effects);
                }
                return new WriteEnd(effects, write.bytes, null, false);
            }
            boolean needed = write.segment.neededBytes() > 0;
            // The buffer may have ended and still wait for the lock to drop everything. Then no output is lost.
            if (failure != null && needed && !stateMachine.getState().isTerminal()) {
                // The end of the buffer drops the segment.
                return new WriteEnd(effects, 0, failure, false);
            }

            if (spilled != null) {
                totalSpilledBytes.add(write.bytes);
                totalSpilledSegments.increment();
            }
            if (!needed) {
                writtenSegments.remove(write.segment);
                if (spilled != null) {
                    deleteSegment(spilled.handle(), effects);
                }
            }
            else if (spilled != null) {
                // Every write has to free memory, because that is what wakes a producer that waits for the memory pool.
                write.segment.finishWrite(spilled, write.bytes / 2);
            }
            long freedBytes = write.bytes - write.segment.indexBytes();
            effects.releasedBytes += freedBytes;
            // The memory manager does not block after any release, so it cannot tell whether memory is still exhausted.
            boolean spillEverything = spillAfterWrites && inFlightSpillBytes.get() == 0;
            if (spillEverything) {
                spillAfterWrites = false;
            }
            return new WriteEnd(effects, freedBytes, null, spillEverything);
        }
    }

    /// Start the reads that fit into the memory for spilled pages.
    private void startReads()
    {
        Optional<SpilledRead> read = admitNextRead();
        while (read.isPresent()) {
            startRead(read.get());
            read = admitNextRead();
        }
    }

    private Optional<SpilledRead> admitNextRead()
    {
        SpilledRead read;
        Effects effects = new Effects();
        synchronized (this) {
            read = queuedReads.peek();
            if (read != null) {
                // The store holds the stored bytes and the pages. A page that is read back is no larger than it was.
                long bytes = storedLength(read) + read.range.bytes(read.sequence, read.endSequence);
                while (!hasReadMemory(bytes) && !unclaimedReads.isEmpty()) {
                    abandonSpilledRead(unclaimedReads.getFirst().cursor, effects);
                }
                if (hasReadMemory(bytes)) {
                    queuedReads.remove();
                    read.chargedBytes = bytes;
                    spilledReadBytes += bytes;
                }
                else {
                    read = null;
                }
            }
        }
        effects.apply();
        return Optional.ofNullable(read);
    }

    /// A single read may have more than the limit, because it has at least one page.
    @GuardedBy("this")
    private boolean hasReadMemory(long bytes)
    {
        return spilledReadBytes == 0 || spilledReadBytes + bytes <= maxMemoryBytes;
    }

    private void startRead(SpilledRead read)
    {
        try {
            memoryManager.updateMemoryUsage(read.chargedBytes);
        }
        catch (RuntimeException e) {
            // The query is over its memory limit. There may be no driver that could fail the task.
            fail(e);
            return;
        }
        spillExcess();

        SpilledSegment segment = read.range.segment().spilled();
        ListenableFuture<List<Slice>> pages = spill.store().readPages(segment.handle(), storedOffset(read), storedLength(read));
        pages.addListener(() -> finishRead(read, pages), executor);
    }

    private static long storedOffset(SpilledRead read)
    {
        return read.range.segment().spilled().pageOffsets().get(read.range.segmentPage(read.sequence));
    }

    private static long storedLength(SpilledRead read)
    {
        return read.range.segment().spilled().pageOffsets().get(read.range.segmentPage(read.endSequence)) - storedOffset(read);
    }

    private void finishRead(SpilledRead read, ListenableFuture<List<Slice>> future)
    {
        List<Slice> pages = null;
        Throwable failure = null;
        try {
            pages = getDone(future);
        }
        catch (Throwable e) {
            failure = e;
        }

        boolean needed;
        Effects effects = new Effects();
        synchronized (this) {
            needed = !closed && read.cursor.spilledRead == read;
            if (needed && pages != null) {
                long bytes = retainedBytes(pages);
                totalSpilledReadBytes.add(bytes);
                releaseReadMemory(read, read.chargedBytes - bytes, effects);
                read.pages = pages;
                unclaimedReads.add(read);
                offerSpilledPages(read.cursor, effects);
            }
            else {
                // Nobody needs the pages, or they are lost.
                releaseReadMemory(read, read.chargedBytes, effects);
            }
        }
        effects.apply();
        if (needed && failure != null) {
            fail(failure);
        }
        startReads();
    }

    /// Give the pages of a finished read to the request that waits for them. If it
    /// was canceled, they stay for the next one, which asks for the same pages.
    @GuardedBy("this")
    private void offerSpilledPages(ConsumerCursor cursor, Effects effects)
    {
        PendingRead request = cursor.pendingRead;
        cursor.pendingRead = null;
        if (request != null && !request.result().isDone()) {
            effects.complete(request, tryRead(cursor, request, effects).orElseThrow());
        }
    }

    @GuardedBy("this")
    private void releaseReadMemory(SpilledRead read, long bytes, Effects effects)
    {
        read.chargedBytes -= bytes;
        spilledReadBytes -= bytes;
        effects.releasedBytes += bytes;
    }

    /// Drop pages whose request has gone. The next one makes the buffer read them again.
    private void dropUnclaimedReads()
    {
        Effects effects = new Effects();
        synchronized (this) {
            while (!unclaimedReads.isEmpty()) {
                abandonSpilledRead(unclaimedReads.getFirst().cursor, effects);
            }
        }
        effects.apply();
    }

    private void registerBudgetOwner()
    {
        if (budgetOwnerRegistered.get()) {
            return;
        }
        Optional<DynamicQueryBudget> budget = spill.budget().get();
        if (budget.isEmpty() || !budgetOwnerRegistered.compareAndSet(false, true)) {
            return;
        }
        SpillableOwner owner = new SpillableOwner()
        {
            @Override
            public long reclaimableBytes()
            {
                return residentBytes.get();
            }

            @Override
            public long reclaim(long targetBytes)
            {
                throw new UnsupportedOperationException("The buffer has no driver, and reclaims when it is signaled");
            }
        };
        // The signal can come at any time, also before registerOwner returns, and under a lock of the memory accounting.
        budgetOwner.set(budget.get().registerOwner(
                owner,
                (targetBytes, priority) -> executor.execute(() -> reclaim(targetBytes, priority))));
    }

    private void reclaim(long targetBytes, ReclaimPriority priority)
    {
        dropUnclaimedReads();
        List<ListenableFuture<Long>> freed = new ArrayList<>();
        long writtenBytes = 0;
        while (writtenBytes < targetBytes) {
            Optional<SegmentWrite> write = startWrite(0, false, priority);
            if (write.isEmpty()) {
                break;
            }
            writtenBytes += write.get().bytes;
            freed.add(write.get().freedBytes);
        }
        // Every signal needs an answer, also when nothing was left to free.
        addSuccessCallback(allAsList(freed), bytes ->
                addSuccessCallback(budgetOwner, owner ->
                        owner.reclaimFinished(bytes.stream().mapToLong(Long::longValue).sum())));
    }

    /// Hand the output that consumers still need to other workers. This writes
    /// what is in memory, and publishes all segments. Until that has ended, no
    /// segment is deleted. The buffer keeps serving its consumers, and keeps its
    /// segments. Call this only after [#setNoMorePages()]. It fails when the buffer
    /// ends before everything is written, also when it ends because all consumers
    /// are done.
    public ListenableFuture<List<PublishedSegment>> publishSegments()
    {
        synchronized (this) {
            checkState(noMorePages, "The output is not complete");
            activePublishes++;
        }
        spillDownTo(0, false);
        ListenableFuture<List<Long>> written;
        synchronized (this) {
            written = allAsList(writtenSegments.values().stream()
                    .map(write -> write.freedBytes)
                    .collect(toImmutableList()));
        }
        ListenableFuture<List<PublishedSegment>> published = transformAsync(written, _ -> publishWrittenSegments(), executor);
        published.addListener(this::endPublish, directExecutor());
        return nonCancellationPropagating(published);
    }

    private ListenableFuture<List<PublishedSegment>> publishWrittenSegments()
    {
        ImmutableList.Builder<SpillRunHandle> handles = ImmutableList.builder();
        ImmutableList.Builder<ImmutableLongArray> pageOffsets = ImmutableList.builder();
        ImmutableList.Builder<List<PartitionPages>> partitionPages = ImmutableList.builder();
        synchronized (this) {
            BufferState state = stateMachine.getState();
            checkState(!state.isTerminal(), "Output buffer is %s", state);
            for (BufferSegment segment : writtenSegments.keySet()) {
                handles.add(segment.spilled().handle());
                pageOffsets.add(segment.spilled().pageOffsets());
                partitionPages.add(segment.ranges().stream()
                        .map(range -> new PartitionPages(range.partition(), range.firstSequence(), range.firstPage(), range.pageCount()))
                        .collect(toImmutableList()));
            }
        }
        List<ImmutableLongArray> offsets = pageOffsets.build();
        List<List<PartitionPages>> pages = partitionPages.build();
        return transform(
                spill.store().publishSegments(handles.build()),
                descriptors -> IntStream.range(0, descriptors.size())
                        .mapToObj(i -> new PublishedSegment(descriptors.get(i), offsets.get(i), pages.get(i)))
                        .collect(toImmutableList()),
                directExecutor());
    }

    private void endPublish()
    {
        Effects effects = new Effects();
        synchronized (this) {
            activePublishes--;
            if (activePublishes == 0) {
                effects.unneededSegments.addAll(unneededWhilePublishing);
                unneededWhilePublishing.clear();
            }
        }
        effects.apply();
    }

    /// A segment that another worker can attach.
    ///
    /// @param pageOffsets where each page starts, and last where the segment ends
    /// @param partitions the pages of each partition, in the order they have in the segment
    public record PublishedSegment(SpillRunDescriptor descriptor, ImmutableLongArray pageOffsets, List<PartitionPages> partitions)
    {
        public PublishedSegment
        {
            requireNonNull(descriptor, "descriptor is null");
            requireNonNull(pageOffsets, "pageOffsets is null");
            partitions = ImmutableList.copyOf(partitions);
        }
    }

    /// Consecutive pages of a partition. The first ones may be pages that all consumers have.
    ///
    /// @param firstSequence the sequence id of the first page
    /// @param firstPage the index of the first page in the segment
    public record PartitionPages(int partition, long firstSequence, int firstPage, int pageCount) {}

    private static final class SegmentWrite
    {
        private final BufferSegment segment;
        private final long bytes;
        private final long largestPageBytes;
        private final UncheckedCloseable spillMark;
        // How much memory the write has freed, which is nothing if output was lost. Set when it has ended.
        private final SettableFuture<Long> freedBytes = SettableFuture.create();
        // Null once the write or the buffer has ended. The lock of the buffer guards this.
        @Nullable
        private List<Slice> pages;
        // The lock of the buffer guards this.
        @Nullable
        private ListenableFuture<Ticket> headroomRequest;
        @Nullable
        private volatile Ticket ticket;

        private SegmentWrite(BufferSegment segment, long bytes, List<Slice> pages, UncheckedCloseable spillMark)
        {
            this.segment = requireNonNull(segment, "segment is null");
            this.bytes = bytes;
            this.pages = requireNonNull(pages, "pages is null");
            this.largestPageBytes = pages.stream().mapToLong(Slice::getRetainedSize).max().orElseThrow();
            this.spillMark = requireNonNull(spillMark, "spillMark is null");
        }
    }

    /// How a write ended.
    ///
    /// @param outputLoss why pages are lost that a consumer needs, which fails the buffer
    /// @param spillEverything whether pages waited for this, because memory ran out
    private record WriteEnd(Effects effects, long freedBytes, @Nullable Throwable outputLoss, boolean spillEverything) {}

    /// How long the producer has waited for writes.
    private record BacklogTime(long endedNanos, OptionalLong startNanos)
    {
        public BacklogTime start()
        {
            return new BacklogTime(endedNanos, OptionalLong.of(System.nanoTime()));
        }

        public BacklogTime end()
        {
            return new BacklogTime(nanos(), OptionalLong.empty());
        }

        public long nanos()
        {
            if (startNanos.isEmpty()) {
                return endedNanos;
            }
            return endedNanos + (System.nanoTime() - startNanos.orElseThrow());
        }
    }

    /// What a step under the lock leaves to do after it.
    private final class Effects
    {
        private final List<UncheckedCloseable> results = new ArrayList<>();
        private final List<SpillRunHandle> unneededSegments = new ArrayList<>();
        @Nullable
        private SettableFuture<Void> endedBacklog;
        private long releasedBytes;

        public void complete(PendingRead request, BufferResult result)
        {
            results.add(() -> request.result().set(result));
        }

        public void cancel(PendingRead request)
        {
            results.add(() -> request.result().cancel(false));
        }

        public void apply()
        {
            // Each step runs even if another one fails, the last one first. So the memory is free before anyone wakes up.
            try (UncheckedCloser steps = UncheckedCloser.create()) {
                results.forEach(steps::register);
                unneededSegments.forEach(segment -> steps.register(() -> spill.store().deleteSegment(segment)));
                if (endedBacklog != null) {
                    steps.register(() -> endedBacklog.set(null));
                }
                if (releasedBytes != 0) {
                    steps.register(() -> memoryManager.updateMemoryUsage(-releasedBytes));
                }
            }
        }
    }
}
