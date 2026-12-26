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

import com.google.common.collect.ImmutableList;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.trino.execution.v2.HashJoinOperator.ProbeRun;
import io.trino.execution.v2.HashJoinOperator.SavedRow;
import io.trino.execution.v2.memory.MaintenanceHeadroom;
import io.trino.execution.v2.spill.SpillRunHandle;
import io.trino.execution.v2.spill.SpillRunMetrics;
import io.trino.execution.v2.spill.SpillRunWriter;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.plugin.base.util.UncheckedCloseable;
import io.trino.spi.PageBuilder;
import io.trino.spi.block.Block;
import io.trino.spi.type.Type;
import jakarta.annotation.Nullable;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.locks.ReentrantLock;
import java.util.stream.Stream;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.util.concurrent.Futures.immediateVoidFuture;
import static io.trino.execution.SplitRunner.BlockedReason.OPERATOR;
import static io.trino.execution.v2.HashJoin.MAX_SPILL_WRITE_BYTES;
import static io.trino.execution.v2.HashJoin.MIN_SPILL_WRITE_BYTES;
import static io.trino.execution.v2.HashJoinOperator.MAX_PROBE_BUFFER_BYTES;
import static java.lang.Math.addExact;
import static java.lang.Math.min;
import static java.util.Objects.requireNonNull;

/// The probe rows of spilled partitions that every probe of a branch-replay join diverts, up to
/// a bounded buffer the task charges. Whichever driver fills the buffer, or a reclaim of any
/// probe or of the replay while it waits, writes it to one run on its own driver: a run writer
/// waits for IO through the context of the driver that created it. The lock is a leaf: no wait,
/// checkpoint, headroom acquire, spill IO or monitor of the join runs under it.
final class ProbeSpillPool
{
    private final HashJoin join;
    private final ReentrantLock lock = new ReentrantLock();
    private final LocalMemoryContext memory;
    private final List<Type> runTypes;
    @GuardedBy("lock")
    private final PageBuilder[] partitionBuilders;
    @GuardedBy("lock")
    private long bufferedBytes;
    // Rows a flush in flight on some driver detached, charged until the flush frees them
    @GuardedBy("lock")
    private long detachingBytes;
    // Probe rows that were mid-chain when their partition was evicted, from any probe
    @GuardedBy("lock")
    private final List<List<SavedRow>> savedRows;
    @GuardedBy("lock")
    private long savedBytes;
    @GuardedBy("lock")
    private final List<ProbeRun> probeRuns = new ArrayList<>();
    @GuardedBy("lock")
    private final boolean[] hasRows;
    @GuardedBy("lock")
    private int activeProbes;
    @GuardedBy("lock")
    private boolean replayOwnerActive;
    // No replay reads the rows any more
    @GuardedBy("lock")
    private boolean discarded;
    // A failed flush dropped diverted rows
    @GuardedBy("lock")
    private boolean lost;
    @GuardedBy("lock")
    private boolean closed;
    // Completes once no flush is in flight
    @GuardedBy("lock")
    @Nullable
    private SettableFuture<Void> drained;
    // The buffered charge a flush would release now, read by the query budget on any thread
    private volatile long reclaimable;
    private volatile boolean hasDiverted;

    ProbeSpillPool(HashJoin join, LocalMemoryContext memory, List<Type> runTypes)
    {
        this.join = requireNonNull(join, "join is null");
        this.partitionBuilders = new PageBuilder[join.partitionCount];
        this.savedRows = Stream.<List<SavedRow>>generate(ArrayList::new).limit(join.partitionCount).collect(toImmutableList());
        this.hasRows = new boolean[join.partitionCount];
        this.memory = requireNonNull(memory, "memory is null");
        this.runTypes = ImmutableList.copyOf(runTypes);
    }

    long reclaimableBytes()
    {
        return reclaimable;
    }

    /// Whether any probe diverted or saved a row
    boolean hasDiverted()
    {
        return hasDiverted;
    }

    // Buffers the rows grouped by partition, flushing the buffer when it is full or the
    // query refuses its growth. A chunk that does not fit even an empty buffer streams the
    // rest of the rows straight to a run.
    void divert(ExecutionContext context, OperatorMemory spillMemory, SpillRunMetrics metrics, Batch input, int[] runChannels, int[] grouped, int[] offsets, int[] groupSizes)
    {
        int count = input.positionCount();
        Block[] sourceBlocks = input.blocks(runChannels);
        long batchLogicalBytes = HashJoinOperator.logicalBytes(sourceBlocks);
        int maxChunkRows = HashJoinOperator.maxChunkRows(batchLogicalBytes, count);
        hasDiverted = true;
        for (int partition = 0; partition < groupSizes.length; partition++) {
            int offset = offsets[partition];
            int remaining = groupSizes[partition];
            boolean flushed = false;
            while (remaining > 0) {
                int length = min(remaining, maxChunkRows);
                long estimatedAdded = HashJoinOperator.estimatedChunkBytes(batchLogicalBytes, length, count);
                Admission admission = estimatedAdded > MAX_PROBE_BUFFER_BYTES
                        ? Admission.DIRECT
                        : append(partition, sourceBlocks, grouped, offset, length, estimatedAdded, flushed);
                switch (admission) {
                    case DISCARDED -> {
                        return;
                    }
                    case DIRECT -> {
                        flushDirectly(context, spillMemory, metrics, input, runChannels, grouped, offsets, groupSizes, partition, offset, remaining, maxChunkRows);
                        return;
                    }
                    case REFUSED -> {
                        flush(context, spillMemory, metrics, false);
                        flushed = true;
                        continue;
                    }
                    case FULL -> flush(context, spillMemory, metrics, false);
                    case APPENDED -> {}
                }
                flushed = false;
                offset += length;
                remaining -= length;
            }
        }
    }

    private Admission append(int partition, Block[] sourceBlocks, int[] grouped, int offset, int length, long estimatedAdded, boolean flushed)
    {
        lock.lock();
        try {
            if (discarded) {
                return Admission.DISCARDED;
            }
            if (bufferedBytes > 0 && estimatedAdded > MAX_PROBE_BUFFER_BYTES - bufferedBytes) {
                return flushed ? Admission.DIRECT : Admission.REFUSED;
            }
            long reservedTotal = addExact(memory.getBytes(), estimatedAdded);
            if (!memory.trySetBytes(reservedTotal)) {
                return bufferedBytes == 0 || flushed ? Admission.DIRECT : Admission.REFUSED;
            }
            bufferedBytes = addExact(bufferedBytes, HashJoinOperator.appendToPartition(partitionBuilders, partition, runTypes, sourceBlocks, grouped, offset, length));
            long actualTotal = addExact(addExact(bufferedBytes, detachingBytes), savedBytes);
            boolean exceededBudget = actualTotal > reservedTotal && !memory.trySetBytes(actualTotal);
            updateCharge();
            return bufferedBytes >= MAX_PROBE_BUFFER_BYTES || exceededBudget ? Admission.FULL : Admission.APPENDED;
        }
        finally {
            lock.unlock();
        }
    }

    ListenableFuture<Void> save(int partition, SavedRow row)
    {
        lock.lock();
        try {
            hasDiverted = true;
            if (discarded || closed) {
                return immediateVoidFuture();
            }
            savedRows.get(partition).add(row);
            savedBytes = addExact(savedBytes, row.bytes());
            reclaimable = bufferedBytes;
            return memory.setBytes(addExact(addExact(bufferedBytes, detachingBytes), savedBytes));
        }
        finally {
            lock.unlock();
        }
    }

    // Writes the buffered rows to one run on the caller's driver. The query budget counts the
    // flush in flight from before the rows leave the buffer until their charge is gone.
    // Returns the charge released.
    long flush(ExecutionContext context, OperatorMemory spillMemory, SpillRunMetrics metrics, boolean reclaim)
    {
        UncheckedCloseable mark = context.spillRuntime().beginSpill();
        try {
            PageBuilder[] detached;
            long bytes;
            lock.lock();
            try {
                if (discarded || bufferedBytes == 0) {
                    return 0;
                }
                detached = partitionBuilders.clone();
                Arrays.fill(partitionBuilders, null);
                bytes = bufferedBytes;
                detachingBytes = addExact(detachingBytes, bytes);
                bufferedBytes = 0;
                updateCharge();
            }
            finally {
                lock.unlock();
            }
            ProbeRun written = null;
            try {
                long startNanos = System.nanoTime();
                long[] offsets = new long[join.partitionCount + 1];
                try (MaintenanceHeadroom.Ticket ticket = spillMemory.acquireHeadroom(MIN_SPILL_WRITE_BYTES, MAX_SPILL_WRITE_BYTES);
                        SpillRunWriter writer = join.spillStorage.createRun(context.queryId(), runTypes, ticket.bytes(), context)) {
                    int presentPartitions = HashJoinOperator.appendBuffered(writer, detached, offsets, context);
                    SpillRunHandle run = writer.seal();
                    join.registerRun(run);
                    recordRun(context, metrics, run, startNanos, reclaim);
                    // Free the rows before the ticket that funded writing them
                    written = new ProbeRun(run, offsets, presentPartitions);
                    finishDetach(bytes, written);
                }
            }
            finally {
                if (written == null) {
                    finishDetach(bytes, null);
                }
            }
            return bytes;
        }
        finally {
            // After the detached charge is gone
            mark.close();
        }
    }

    // Streams diverted rows from the borrowed input to one run without growing query memory
    private void flushDirectly(
            ExecutionContext context,
            OperatorMemory spillMemory,
            SpillRunMetrics metrics,
            Batch input,
            int[] runChannels,
            int[] grouped,
            int[] offsets,
            int[] groupSizes,
            int startPartition,
            int startOffset,
            int startRemaining,
            int maxChunkRows)
    {
        boolean written = false;
        try {
            spillMemory.spill(() -> {
                long startNanos = System.nanoTime();
                long[] runOffsets = new long[join.partitionCount + 1];
                try (MaintenanceHeadroom.Ticket ticket = spillMemory.acquireHeadroom(MIN_SPILL_WRITE_BYTES, MAX_SPILL_WRITE_BYTES);
                        SpillRunWriter writer = join.spillStorage.createRun(context.queryId(), runTypes, ticket.bytes(), context)) {
                    int presentPartitions = HashJoinOperator.appendDiverted(
                            writer, runOffsets, input, runChannels, grouped, offsets, groupSizes, startPartition, startOffset, startRemaining, maxChunkRows, context);
                    SpillRunHandle run = writer.seal();
                    join.registerRun(run);
                    recordRun(context, metrics, run, startNanos, false);
                    finishDetach(0, new ProbeRun(run, runOffsets, presentPartitions));
                }
            });
            written = true;
        }
        finally {
            if (!written) {
                finishDetach(0, null);
            }
        }
    }

    private static void recordRun(ExecutionContext context, SpillRunMetrics metrics, SpillRunHandle run, long startNanos, boolean reclaim)
    {
        metrics.recordSpillSince(startNanos, run);
        if (reclaim) {
            metrics.recordReclaim(context.control().reclaimPriority());
        }
        context.setLatestMetrics(metrics.getMetrics());
    }

    // A flush ended: its run holds the detached rows, or, without one, they are lost
    private void finishDetach(long bytes, @Nullable ProbeRun run)
    {
        SettableFuture<Void> done = null;
        lock.lock();
        try {
            if (run == null) {
                lost = true;
            }
            else if (!discarded) {
                probeRuns.add(run);
                run.markPartitions(hasRows);
            }
            detachingBytes -= bytes;
            updateCharge();
            if (detachingBytes == 0) {
                done = drained;
                drained = null;
            }
            closeWhenDrained();
        }
        finally {
            lock.unlock();
        }
        if (done != null) {
            done.set(null);
        }
    }

    void enterProbe()
    {
        lock.lock();
        try {
            activeProbes++;
        }
        finally {
            lock.unlock();
        }
    }

    // A probe reached the end of its input. While no replay can reclaim the buffer, the last
    // probe to leave flushes it, so no buffered row is left without a driver that can write it.
    void leaveProbe(ExecutionContext context, OperatorMemory spillMemory, SpillRunMetrics metrics)
    {
        boolean flush;
        lock.lock();
        try {
            activeProbes--;
            flush = !replayOwnerActive && activeProbes == 0 && bufferedBytes > 0;
        }
        finally {
            lock.unlock();
        }
        if (flush) {
            flush(context, spillMemory, metrics, false);
        }
    }

    void leaveProbeOnClose()
    {
        lock.lock();
        try {
            activeProbes--;
        }
        finally {
            lock.unlock();
        }
    }

    void setReplayOwnerActive(boolean active)
    {
        lock.lock();
        try {
            replayOwnerActive = active;
        }
        finally {
            lock.unlock();
        }
    }

    // Waits for every flush in flight, which adds its run only once its detach ends
    void awaitDrained(ExecutionContext context)
    {
        while (true) {
            SettableFuture<Void> wait;
            lock.lock();
            try {
                checkState(!lost, "Probe spill pool lost diverted rows");
                if (detachingBytes == 0) {
                    return;
                }
                if (drained == null) {
                    drained = SettableFuture.create();
                }
                wait = drained;
            }
            finally {
                lock.unlock();
            }
            context.await(wait, OPERATOR);
        }
    }

    boolean hasPartitionWork(int partition)
    {
        lock.lock();
        try {
            return hasRows[partition] || !savedRows.get(partition).isEmpty();
        }
        finally {
            lock.unlock();
        }
    }

    // The sealed runs, for the replay to join and delete. Call once no probe diverts.
    List<ProbeRun> takeRuns()
    {
        lock.lock();
        try {
            List<ProbeRun> runs = new ArrayList<>(probeRuns);
            probeRuns.clear();
            return runs;
        }
        finally {
            lock.unlock();
        }
    }

    List<SavedRow> takeSavedRows(int partition)
    {
        lock.lock();
        try {
            List<SavedRow> rows = ImmutableList.copyOf(savedRows.get(partition));
            savedRows.get(partition).clear();
            return rows;
        }
        finally {
            lock.unlock();
        }
    }

    void releaseSaved(SavedRow row)
    {
        lock.lock();
        try {
            if (!discarded) {
                savedBytes -= row.bytes();
                updateCharge();
            }
        }
        finally {
            lock.unlock();
        }
    }

    // No replay reads the rows. A flush in flight frees its rows itself.
    void discard()
    {
        lock.lock();
        try {
            if (discarded) {
                return;
            }
            discarded = true;
            Arrays.fill(partitionBuilders, null);
            bufferedBytes = 0;
            savedRows.forEach(List::clear);
            savedBytes = 0;
            updateCharge();
            closeWhenDrained();
        }
        finally {
            lock.unlock();
        }
    }

    @GuardedBy("lock")
    private void updateCharge()
    {
        if (closed) {
            return;
        }
        reclaimable = discarded ? 0 : bufferedBytes;
        memory.setBytes(addExact(addExact(bufferedBytes, detachingBytes), savedBytes));
    }

    @GuardedBy("lock")
    private void closeWhenDrained()
    {
        if (discarded && !closed && detachingBytes == 0) {
            closed = true;
            reclaimable = 0;
            memory.close();
        }
    }

    private enum Admission
    {
        APPENDED,
        // The buffer reached its cap
        FULL,
        // The buffer must be flushed before the rows fit
        REFUSED,
        // The rows go straight to a run
        DIRECT,
        DISCARDED,
    }
}
