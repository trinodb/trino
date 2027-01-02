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
import com.google.common.collect.ImmutableSet;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.slice.Slice;
import io.airlift.units.DataSize;
import io.trino.exchange.ExchangeManagerRegistry;
import io.trino.execution.StateMachine.StateChangeListener;
import io.trino.execution.TaskId;
import io.trino.execution.buffer.PipelinedOutputBuffers.OutputBufferId;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.SpillContext;
import io.trino.plugin.base.util.Lazy;
import io.trino.spi.exchange.ExchangeManager;
import io.trino.spi.exchange.ExchangeSink;
import io.trino.spi.exchange.ExchangeSinkInstanceHandle;
import jakarta.annotation.Nullable;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.function.Function;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.Comparators.min;
import static com.google.common.util.concurrent.Futures.immediateFuture;
import static io.trino.execution.buffer.BufferResult.emptyResults;
import static io.trino.execution.buffer.BufferState.FINISHED;
import static io.trino.execution.buffer.PipelinedOutputBuffers.BufferType.ARBITRARY;
import static io.trino.execution.buffer.PipelinedOutputBuffers.BufferType.UNDECIDED;
import static java.util.Objects.requireNonNull;

public class LazyOutputBuffer
        implements OutputBuffer
{
    private final TaskId taskId;
    private final OutputBufferStateMachine stateMachine;
    private final long taskInstanceId;
    private final DataSize maxBufferSize;
    private final DataSize maxBroadcastBufferSize;
    private final Lazy<LocalMemoryContext> memoryContextSupplier;
    private final Executor executor;
    private final Runnable notifyStatusChanged;
    private final ExchangeManagerRegistry exchangeManagerRegistry;
    private final Optional<OutputBufferSpill> spill;
    private final SpillContext checkpointSpillContext;

    // Note: this is a write once field, so an unsynchronized volatile read that returns a non-null value is safe, but if a null value is observed instead
    // a subsequent synchronized read is required to ensure only one thread does the initialization
    private volatile OutputBuffer delegate;

    // Set once, before the delegate exists, and kept after the coordinator chooses the type
    @Nullable
    private volatile UndecidedOutput undecidedOutput;

    @GuardedBy("this")
    private final Set<OutputBufferId> destroyedBuffers = new HashSet<>();
    // abandoned buffers already destroyed in the delegate
    private final Set<OutputBufferId> abandonedBuffers = ConcurrentHashMap.newKeySet();

    @GuardedBy("this")
    private final List<PendingRead> pendingReads = new ArrayList<>();

    public LazyOutputBuffer(
            TaskId taskId,
            long taskInstanceId,
            Executor executor,
            DataSize maxBufferSize,
            DataSize maxBroadcastBufferSize,
            Lazy<LocalMemoryContext> memoryContextSupplier,
            Runnable notifyStatusChanged,
            ExchangeManagerRegistry exchangeManagerRegistry,
            Optional<OutputBufferSpill> spill,
            SpillContext checkpointSpillContext)
    {
        this.taskInstanceId = taskInstanceId;
        this.executor = requireNonNull(executor, "executor is null");
        this.taskId = requireNonNull(taskId, "taskId is null");
        stateMachine = new OutputBufferStateMachine(taskId, executor);
        this.maxBufferSize = requireNonNull(maxBufferSize, "maxBufferSize is null");
        this.maxBroadcastBufferSize = requireNonNull(maxBroadcastBufferSize, "maxBroadcastBufferSize is null");
        checkArgument(maxBufferSize.toBytes() > 0, "maxBufferSize must be at least 1");
        this.memoryContextSupplier = requireNonNull(memoryContextSupplier, "memoryContextSupplier is null");
        this.notifyStatusChanged = requireNonNull(notifyStatusChanged, "notifyStatusChanged is null");
        this.exchangeManagerRegistry = requireNonNull(exchangeManagerRegistry, "exchangeManagerRegistry is null");
        this.spill = requireNonNull(spill, "spill is null");
        this.checkpointSpillContext = requireNonNull(checkpointSpillContext, "checkpointSpillContext is null");
    }

    @Override
    public boolean usesExternalStorage()
    {
        // An undecided output becomes a broadcast or partitioned buffer, which are in memory
        if (undecidedOutput != null) {
            return false;
        }
        OutputBuffer outputBuffer = getDelegateOutputBufferOrFail();
        return outputBuffer.usesExternalStorage();
    }

    @Override
    public Optional<UndecidedOutput> getUndecidedOutput()
    {
        return Optional.ofNullable(undecidedOutput);
    }

    @Override
    public void addStateChangeListener(StateChangeListener<BufferState> stateChangeListener)
    {
        stateMachine.addStateChangeListener(stateChangeListener);
    }

    @Override
    public double getUtilization()
    {
        OutputBuffer outputBuffer = getDelegateOutputBuffer();

        if (outputBuffer == null) {
            // until output buffer is initialized, it is "full"
            // an undecided task buffers its own output, so the empty buffer must not slow it down
            return undecidedOutput == null ? 1.0 : 0.0;
        }
        return outputBuffer.getUtilization();
    }

    @Override
    public OutputBufferStatus getStatus()
    {
        OutputBuffer outputBuffer = getDelegateOutputBuffer();
        if (outputBuffer == null) {
            return OutputBufferStatus.initial();
        }
        return outputBuffer.getStatus();
    }

    @Override
    public OutputBufferInfo getInfo()
    {
        OutputBuffer outputBuffer = getDelegateOutputBuffer();

        if (outputBuffer == null) {
            return getUninitializedInfo();
        }
        return outputBuffer.getInfo();
    }

    @Override
    public OutputBufferInfo getSummarizedInfo()
    {
        OutputBuffer outputBuffer = getDelegateOutputBuffer();

        if (outputBuffer == null) {
            return getUninitializedInfo();
        }
        return outputBuffer.getSummarizedInfo();
    }

    private OutputBufferInfo getUninitializedInfo()
    {
        //
        // NOTE: this code must be lock free to avoid hanging state machine updates
        //
        BufferState state = stateMachine.getState();

        return new OutputBufferInfo(
                undecidedOutput == null ? "UNINITIALIZED" : UNDECIDED.name(),
                state,
                state.canAddBuffers(),
                state.canAddPages(),
                0,
                0,
                0,
                0,
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty());
    }

    @Override
    public BufferState getState()
    {
        return stateMachine.getState();
    }

    @Override
    public void setOutputBuffers(OutputBuffers newOutputBuffers)
    {
        Set<OutputBufferId> destroyedBuffers = ImmutableSet.of();
        List<PendingRead> pendingReads = ImmutableList.of();
        OutputBuffer outputBuffer = delegate;
        if (outputBuffer == null) {
            synchronized (this) {
                outputBuffer = delegate;
                if (outputBuffer == null) {
                    // ignore set output if buffer was already destroyed or failed
                    if (stateMachine.getState().isTerminal()) {
                        return;
                    }
                    if (newOutputBuffers instanceof PipelinedOutputBuffers undecidedBuffers && undecidedBuffers.getType() == UNDECIDED) {
                        if (undecidedOutput == null) {
                            undecidedOutput = new UndecidedOutput(undecidedBuffers.getBroadcastLimit().orElseThrow(), notifyStatusChanged);
                        }
                        return;
                    }
                    checkState(
                            undecidedOutput == null || (newOutputBuffers instanceof PipelinedOutputBuffers chosen && chosen.getType() != ARBITRARY),
                            "An undecided output can only become a broadcast or partitioned buffer");
                    if (newOutputBuffers instanceof PipelinedOutputBuffers outputBuffers) {
                        outputBuffer = createPipelinedOutputBuffer(outputBuffers);
                    }
                    else if (newOutputBuffers instanceof SpoolingOutputBuffers outputBuffers) {
                        ExchangeSinkInstanceHandle exchangeSinkInstanceHandle = outputBuffers.getExchangeSinkInstanceHandle();
                        ExchangeManager exchangeManager = exchangeManagerRegistry.getExchangeManager();
                        ExchangeSink exchangeSink = exchangeManager.createSink(exchangeSinkInstanceHandle);
                        outputBuffer = new SpoolingExchangeOutputBuffer(stateMachine, outputBuffers, exchangeSink, memoryContextSupplier);
                    }
                    else if (newOutputBuffers instanceof CheckpointOutputBuffers outputBuffers) {
                        outputBuffer = new CheckpointOutputBuffer(taskId, stateMachine, outputBuffers, maxBufferSize, exchangeManagerRegistry.getCheckpointStore(), checkpointSpillContext, memoryContextSupplier, executor);
                    }
                    else {
                        throw new IllegalArgumentException("Unexpected output buffers type: " + newOutputBuffers.getClass());
                    }

                    // process pending aborts and reads outside of synchronized lock
                    destroyedBuffers = ImmutableSet.copyOf(this.destroyedBuffers);
                    this.destroyedBuffers.clear();
                    pendingReads = ImmutableList.copyOf(this.pendingReads);
                    this.pendingReads.clear();
                    // Must be assigned last to avoid a race condition with unsynchronized readers
                    delegate = outputBuffer;
                }
            }
        }

        outputBuffer.setOutputBuffers(newOutputBuffers);
        if (newOutputBuffers instanceof PipelinedOutputBuffers pipelinedOutputBuffers) {
            // no consumer will read these buffers, so release their pages
            for (OutputBufferId bufferId : pipelinedOutputBuffers.getAbandonedBufferIds()) {
                if (abandonedBuffers.add(bufferId)) {
                    outputBuffer.destroy(bufferId);
                }
            }
        }

        // process pending aborts and reads outside of synchronized lock
        destroyedBuffers.forEach(outputBuffer::destroy);
        for (PendingRead pendingRead : pendingReads) {
            pendingRead.process(outputBuffer);
        }

        // The waiting drivers write as soon as they see the type, so the buffer must be ready
        if (undecidedOutput != null && newOutputBuffers instanceof PipelinedOutputBuffers outputBuffers && outputBuffers.getType() != UNDECIDED) {
            undecidedOutput.decide(Optional.of(outputBuffers.getType()));
        }
    }

    private OutputBuffer createPipelinedOutputBuffer(PipelinedOutputBuffers outputBuffers)
    {
        // A producer that must not wait for its consumers has to spill what they have not read.
        if (outputBuffers.isNoBlockOnFull() && outputBuffers.getType() != ARBITRARY && spill.isPresent()) {
            return new SpillableMultiConsumerOutputBuffer(taskId, taskInstanceId, stateMachine, outputBuffers, maxBufferSize, memoryContextSupplier, executor, notifyStatusChanged, spill.get());
        }
        // The rows of an undecided output are already there, so they can fill the buffer before a join reads them
        DataSize broadcastBufferSize = undecidedOutput == null ? maxBroadcastBufferSize : min(maxBroadcastBufferSize, undecidedOutput.getMaxBroadcastBufferSize());
        return switch (outputBuffers.getType()) {
            case PARTITIONED -> new PartitionedOutputBuffer(taskInstanceId, stateMachine, outputBuffers, maxBufferSize, memoryContextSupplier, executor);
            case BROADCAST -> new BroadcastOutputBuffer(taskInstanceId, stateMachine, broadcastBufferSize, memoryContextSupplier, executor, notifyStatusChanged);
            case ARBITRARY -> new ArbitraryOutputBuffer(taskInstanceId, stateMachine, maxBufferSize, memoryContextSupplier, executor);
            case UNDECIDED -> throw new IllegalStateException("Undecided output has no buffer");
        };
    }

    @Override
    public ListenableFuture<BufferResult> get(OutputBufferId bufferId, long token, DataSize maxSize)
    {
        requireNonNull(bufferId, "bufferId is null");
        requireNonNull(maxSize, "maxSize is null");
        return read(outputBuffer -> outputBuffer.get(bufferId, token, maxSize));
    }

    @Override
    public ListenableFuture<BufferResult> readAhead(OutputBufferId bufferId, long readerId, long sequenceId, long maxBytes)
    {
        requireNonNull(bufferId, "bufferId is null");
        checkArgument(maxBytes > 0, "maxBytes must be at least 1 byte");
        return read(outputBuffer -> outputBuffer.readAhead(bufferId, readerId, sequenceId, maxBytes));
    }

    private ListenableFuture<BufferResult> read(Function<OutputBuffer, ListenableFuture<BufferResult>> read)
    {
        OutputBuffer outputBuffer = delegate;
        if (outputBuffer == null) {
            synchronized (this) {
                if (delegate == null) {
                    if (stateMachine.getState().isTerminal()) {
                        // only set complete when finished, otherwise
                        boolean complete = stateMachine.getState() == FINISHED;
                        return immediateFuture(emptyResults(taskInstanceId, 0, complete));
                    }

                    PendingRead pendingRead = new PendingRead(read);
                    pendingReads.add(pendingRead);
                    return pendingRead.getFutureResult();
                }
                outputBuffer = delegate;
            }
        }
        return read.apply(outputBuffer);
    }

    @Override
    public void acknowledge(OutputBufferId bufferId, long token)
    {
        OutputBuffer outputBuffer = getDelegateOutputBufferOrFail();
        outputBuffer.acknowledge(bufferId, token);
    }

    @Override
    public void destroy(OutputBufferId bufferId)
    {
        OutputBuffer outputBuffer = delegate;
        if (outputBuffer == null) {
            synchronized (this) {
                if (delegate == null) {
                    destroyedBuffers.add(bufferId);
                    // Normally, we should free any pending readers for this buffer,
                    // but we assume that the real buffer will be created quickly.
                    return;
                }
                outputBuffer = delegate;
            }
        }
        outputBuffer.destroy(bufferId);
    }

    @Override
    public ListenableFuture<Void> isFull()
    {
        OutputBuffer outputBuffer = getDelegateOutputBufferOrFail();
        return outputBuffer.isFull();
    }

    @Override
    public void enqueue(List<Slice> pages)
    {
        OutputBuffer outputBuffer = getDelegateOutputBufferOrFail();
        outputBuffer.enqueue(pages);
    }

    @Override
    public void enqueue(int partition, List<Slice> pages)
    {
        OutputBuffer outputBuffer = getDelegateOutputBufferOrFail();
        outputBuffer.enqueue(partition, pages);
    }

    @Override
    public void setNoMorePages()
    {
        // An undecided task that is canceled ends its drivers without ever having a buffer
        if (undecidedOutput != null && getDelegateOutputBuffer() == null && stateMachine.getState().isTerminal()) {
            return;
        }
        OutputBuffer outputBuffer = getDelegateOutputBufferOrFail();
        outputBuffer.setNoMorePages();
    }

    @Override
    public void destroy()
    {
        try {
            destroyDelegate();
        }
        finally {
            releaseUndecidedOutput();
        }
    }

    private void destroyDelegate()
    {
        List<PendingRead> pendingReads = ImmutableList.of();
        OutputBuffer outputBuffer = delegate;
        if (outputBuffer == null) {
            synchronized (this) {
                if (delegate == null) {
                    // ignore destroy if the buffer already in a terminal state.
                    if (!stateMachine.finish()) {
                        return;
                    }

                    pendingReads = ImmutableList.copyOf(this.pendingReads);
                    this.pendingReads.clear();
                }
                outputBuffer = delegate;
            }
        }

        // if there is no output buffer, free the pending reads
        if (outputBuffer == null) {
            for (PendingRead pendingRead : pendingReads) {
                pendingRead.getFutureResult().set(emptyResults(taskInstanceId, 0, true));
            }
            return;
        }

        outputBuffer.destroy();
    }

    @Override
    public void abort()
    {
        try {
            abortDelegate();
        }
        finally {
            releaseUndecidedOutput();
        }
    }

    private void releaseUndecidedOutput()
    {
        // No effect after the type was chosen
        if (undecidedOutput != null) {
            undecidedOutput.decide(Optional.empty());
        }
    }

    private void abortDelegate()
    {
        List<PendingRead> pendingReads = ImmutableList.of();
        OutputBuffer outputBuffer = delegate;
        if (outputBuffer == null) {
            synchronized (this) {
                if (delegate == null) {
                    // ignore abort if the buffer already in a terminal state.
                    if (!stateMachine.abort()) {
                        return;
                    }

                    pendingReads = ImmutableList.copyOf(this.pendingReads);
                    this.pendingReads.clear();
                }
                outputBuffer = delegate;
            }
        }

        // if there is no output buffer, send an empty result without buffer completed signaled
        if (outputBuffer == null) {
            for (PendingRead pendingRead : pendingReads) {
                pendingRead.getFutureResult().set(emptyResults(taskInstanceId, 0, false));
            }
            return;
        }

        outputBuffer.abort();
    }

    @Override
    public long getPeakMemoryUsage()
    {
        OutputBuffer outputBuffer = getDelegateOutputBuffer();

        if (outputBuffer != null) {
            return outputBuffer.getPeakMemoryUsage();
        }
        return 0;
    }

    @Override
    public Optional<Throwable> getFailureCause()
    {
        return stateMachine.getFailureCause();
    }

    @Nullable
    private OutputBuffer getDelegateOutputBuffer()
    {
        OutputBuffer outputBuffer = delegate;
        if (outputBuffer == null) {
            synchronized (this) {
                outputBuffer = delegate;
            }
        }
        return outputBuffer;
    }

    private OutputBuffer getDelegateOutputBufferOrFail()
    {
        OutputBuffer outputBuffer = getDelegateOutputBuffer();
        checkState(outputBuffer != null, "Buffer has not been initialized");
        return outputBuffer;
    }

    private static class PendingRead
    {
        private final Function<OutputBuffer, ListenableFuture<BufferResult>> read;

        private final SettableFuture<BufferResult> futureResult = SettableFuture.create();

        public PendingRead(Function<OutputBuffer, ListenableFuture<BufferResult>> read)
        {
            this.read = requireNonNull(read, "read is null");
        }

        public SettableFuture<BufferResult> getFutureResult()
        {
            return futureResult;
        }

        public void process(OutputBuffer delegate)
        {
            if (futureResult.isDone()) {
                return;
            }

            try {
                ListenableFuture<BufferResult> result = read.apply(delegate);
                futureResult.setFuture(result);
            }
            catch (Exception e) {
                futureResult.setException(e);
            }
        }
    }
}
