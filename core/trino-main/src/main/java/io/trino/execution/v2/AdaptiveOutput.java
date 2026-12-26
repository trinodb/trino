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
package io.trino.execution.v2;

import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.units.DataSize;
import io.trino.execution.buffer.PipelinedOutputBuffers.BufferType;
import io.trino.execution.buffer.UndecidedOutput;
import io.trino.execution.v2.memory.DynamicQueryBudget;
import io.trino.execution.v2.spill.SpillStorage;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.TaskContext;
import io.trino.spi.Page;
import io.trino.spi.type.Type;
import io.trino.sql.planner.plan.PlanNodeId;
import jakarta.annotation.Nullable;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.function.Function;

import static com.google.common.base.Preconditions.checkState;
import static io.trino.execution.v2.HashJoin.minSpillWriteBytes;
import static java.lang.Math.addExact;
import static java.lang.Math.min;
import static java.util.Objects.requireNonNull;

// The output of a task that starts before the coordinator chooses between broadcasting and
// partitioning it. Until then the writers add owned pages in the output layout, which the one
// drain driver of the task spills when memory runs out. After the choice the drain driver writes
// those pages to the chosen sink, and the writers write there directly. No page is added after
// the choice, so the drain driver sees all of them. Without spill the writers first wait until
// the drain driver has sent those pages and closed its sink, because their own sinks could need
// the memory of both. Every change to the charge happens under the monitor, which no thread holds
// across a wait.
final class AdaptiveOutput
{
    record BufferedPage(Page page, long retainedBytes)
    {
        BufferedPage
        {
            requireNonNull(page, "page is null");
        }
    }

    private final TaskContext task;
    private final UndecidedOutput undecided;
    private final ListenableFuture<Optional<BufferType>> decision;
    private final List<Type> types;
    // Creates the sinks of the chosen type, which read the output layout
    private final Function<BufferType, EndpointFactory<Sink>> sinks;
    // Null when the query cannot spill
    @Nullable
    private final SpillStorage spillStorage;
    // Without spill, left free of buffered pages, because the drain needs it to send them
    private final long drainReserve;
    // The join and the probe start while the rows are still here, so the pages that cannot spill,
    // here and in a broadcast buffer, each leave them most of the memory
    private final long maxUnspillableBytes;
    // Task-scoped, since the pages outlive their writers
    private final LocalMemoryContext memory;
    private final SettableFuture<Void> drainStarted = SettableFuture.create();
    private final SettableFuture<Void> drained = SettableFuture.create();
    @GuardedBy("this")
    private final ArrayDeque<BufferedPage> pages = new ArrayDeque<>();
    // Pages with a row too large to spill
    @GuardedBy("this")
    private final ArrayDeque<BufferedPage> unspillable = new ArrayDeque<>();
    @GuardedBy("this")
    private long unspillableBytes;
    // The charge of the pages the drain driver took to spill
    @GuardedBy("this")
    private long spilling;
    // Completes when a writer needs memory that a spill can free
    @GuardedBy("this")
    private SettableFuture<Void> spillRequested = SettableFuture.create();
    // Completes when the next spill ends
    @GuardedBy("this")
    private SettableFuture<Void> spilled = SettableFuture.create();
    @GuardedBy("this")
    @Nullable
    private EndpointFactory<Sink> chosen;
    // The writers' pipelines count as one writer until they can start no more drivers
    @GuardedBy("this")
    private int writers = 1;
    @GuardedBy("this")
    private boolean writerFailed;
    // The drain pipeline counts as one drain until its driver exists
    @GuardedBy("this")
    private int drains = 1;
    // The charge of the pages, read by the query budget on any thread
    private volatile long reclaimable;

    AdaptiveOutput(
            TaskContext task,
            UndecidedOutput undecided,
            List<Type> types,
            Function<BufferType, EndpointFactory<Sink>> sinks,
            Optional<SpillStorage> spillStorage,
            long drainReserve)
    {
        this.task = requireNonNull(task, "task is null");
        this.undecided = requireNonNull(undecided, "undecided is null");
        this.decision = undecided.getDecision();
        this.types = requireNonNull(types, "types is null");
        this.sinks = requireNonNull(sinks, "sinks is null");
        SpillRuntime spillRuntime = SpillRuntime.forTask(task);
        this.spillStorage = spillStorage.filter(storage -> spillRuntime.canSpill(minSpillWriteBytes(storage))).orElse(null);
        this.drainReserve = this.spillStorage == null ? drainReserve : 0;
        this.maxUnspillableBytes = task.getQueryContext().getDynamicQueryBudget().orElseThrow().hardCapBytes() / 4;
        undecided.setMaxBroadcastBufferSize(DataSize.ofBytes(maxUnspillableBytes));
        this.memory = task.aggregateUserMemoryContext().newLocalMemoryContext(AdaptiveOutput.class.getSimpleName());
    }

    EndpointFactory<Sink> writerFactory(int operatorId, PlanNodeId planNodeId, int[] outputChannels)
    {
        return new EndpointFactory<>(
                operatorId,
                planNodeId,
                AdaptiveOutputSink.class.getSimpleName(),
                context -> {
                    synchronized (this) {
                        writers++;
                    }
                    return new AdaptiveOutputSink(this, context, outputChannels);
                },
                () -> writerLeft(true));
    }

    EndpointFactory<Source> drainSourceFactory(PlanNodeId planNodeId)
    {
        return new EndpointFactory<>(0, planNodeId, AdaptiveOutputDrain.class.getSimpleName(), context -> new AdaptiveOutputDrain(this, context));
    }

    EndpointFactory<Sink> drainSinkFactory(PlanNodeId planNodeId)
    {
        return new EndpointFactory<>(
                1,
                planNodeId,
                ChosenOutputSink.class.getSimpleName(),
                context -> {
                    synchronized (this) {
                        drains++;
                    }
                    return new ChosenOutputSink(this, context, _ -> drainLeft(), () -> drained.set(null));
                },
                this::drainLeft);
    }

    ListenableFuture<Optional<BufferType>> decision()
    {
        return decision;
    }

    boolean isDecided()
    {
        return decision.isDone();
    }

    List<Type> types()
    {
        return types;
    }

    @Nullable
    SpillStorage spillStorage()
    {
        return spillStorage;
    }

    ListenableFuture<Void> drainStarted()
    {
        return drainStarted;
    }

    void setDrainStarted()
    {
        drainStarted.set(null);
    }

    ListenableFuture<Void> drained()
    {
        return drained;
    }

    // Reserve memory for a page a writer is copying, without waiting
    synchronized boolean tryReserve(long bytes)
    {
        if (drainReserve > 0) {
            DynamicQueryBudget budget = task.getQueryContext().getDynamicQueryBudget().orElseThrow();
            if (addExact(memory.getBytes(), bytes) > maxUnspillableBytes
                    || addExact(budget.usedBytes(), addExact(bytes, drainReserve)) > min(budget.budgetBytes(), budget.hardCapBytes())) {
                return false;
            }
        }
        // A single page can be larger than this, and its writer cannot know that it will not spill
        if (unspillableBytes > 0 && addExact(unspillableBytes, bytes) > maxUnspillableBytes) {
            return false;
        }
        return memory.trySetBytes(addExact(memory.getBytes(), bytes));
    }

    synchronized void free(long bytes)
    {
        memory.addBytes(-bytes);
    }

    // Take over a page and the writer's reservation for it, or return false after the choice
    boolean add(Page page, long retainedBytes, long reservedBytes)
    {
        synchronized (this) {
            if (isDecided()) {
                return false;
            }
            pages.add(new BufferedPage(page, retainedBytes));
            reclaimable += retainedBytes;
            free(reservedBytes - retainedBytes);
        }
        undecided.addBufferedBytes(page.getSizeInBytes());
        return true;
    }

    // Ask the drain driver to spill. Returns a future that completes when memory was freed,
    // or null when no page can spill.
    @Nullable
    ListenableFuture<Void> requestSpill()
    {
        SettableFuture<Void> request;
        SettableFuture<Void> freed;
        synchronized (this) {
            if (spillStorage == null || (pages.isEmpty() && spilling == 0)) {
                return null;
            }
            request = spillRequested;
            freed = spilled;
        }
        request.set(null);
        return freed;
    }

    void setCannotBufferMore()
    {
        undecided.setCannotBufferMore();
    }

    synchronized ListenableFuture<Void> spillRequested()
    {
        return spillRequested;
    }

    long reclaimableBytes()
    {
        return reclaimable;
    }

    // Take every page to spill it. They stay charged until the spill ends.
    synchronized List<BufferedPage> takeForSpill()
    {
        List<BufferedPage> taken = new ArrayList<>(pages);
        pages.clear();
        spilling = reclaimable;
        reclaimable = 0;
        return taken;
    }

    // Keep a page taken for a spill in memory, because nothing can fund writing it
    synchronized void keepInMemory(BufferedPage page)
    {
        spilling -= page.retainedBytes();
        unspillableBytes += page.retainedBytes();
        unspillable.add(page);
    }

    // Returns the bytes freed
    long spillEnded()
    {
        SettableFuture<Void> request;
        SettableFuture<Void> freed;
        long bytes;
        synchronized (this) {
            bytes = spilling;
            spilling = 0;
            free(bytes);
            request = spillRequested;
            spillRequested = SettableFuture.create();
            freed = spilled;
            spilled = SettableFuture.create();
        }
        // A reclaim can spill while the drain driver waits for a request, so make it wait for the next one
        request.set(null);
        freed.set(null);
        return bytes;
    }

    // The next page to send. The caller frees its charge once the chosen sink has it.
    @Nullable
    synchronized BufferedPage pollPage()
    {
        BufferedPage page = pages.poll();
        if (page != null) {
            reclaimable -= page.retainedBytes();
        }
        return page;
    }

    // The next page to send that could not spill. The caller frees its charge, as for any page.
    @Nullable
    synchronized BufferedPage pollUnspillablePage()
    {
        BufferedPage page = unspillable.poll();
        if (page != null) {
            unspillableBytes -= page.retainedBytes();
        }
        return page;
    }

    // Also frees the pages of a spill that failed, before the budget learns that the spill ended.
    // Otherwise the budget would fail the query for its memory and hide the spill's own error.
    synchronized void discardPages()
    {
        pages.clear();
        unspillable.clear();
        free(addExact(unspillableBytes, addExact(reclaimable, spilling)));
        unspillableBytes = 0;
        reclaimable = 0;
        spilling = 0;
    }

    // Bind a sink of the chosen type, before the caller leaves this output
    synchronized Sink createChosenSink(ExecutionContext context)
    {
        checkState(writers + drains > 0, "Output is closed");
        if (chosen == null) {
            chosen = sinks.apply(decision.resultNow().orElseThrow());
        }
        return chosen.create(context);
    }

    // A writer that wrote all its rows completes the output only together with every other writer,
    // and once every split is known
    void writerLeft(boolean finished)
    {
        boolean inputFinished;
        synchronized (this) {
            checkState(writers > 0, "Every writer has left");
            writers--;
            writerFailed |= !finished;
            inputFinished = writers == 0 && !writerFailed;
        }
        // Canceling the task also closes pipelines whose splits never ran
        if (inputFinished && !task.isTerminatingOrDone()) {
            undecided.setInputFinished();
        }
        closeIfUnused();
    }

    private void drainLeft()
    {
        synchronized (this) {
            checkState(drains > 0, "Every drain has left");
            drains--;
        }
        closeIfUnused();
    }

    // The partitioners flush when the last sink that uses them returns its own, so close the
    // factory when no more sinks can be created
    private void closeIfUnused()
    {
        EndpointFactory<Sink> unused;
        synchronized (this) {
            if (writers + drains > 0) {
                return;
            }
            discardPages();
            memory.close();
            unused = chosen;
        }
        if (unused != null) {
            unused.close();
        }
    }
}
