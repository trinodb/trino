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
import io.trino.execution.v2.join.JoinRowFormat;
import io.trino.execution.v2.join.JoinSlabRunCodec;
import io.trino.execution.v2.join.UnchainedJoinTable;
import io.trino.execution.v2.memory.MaintenanceHeadroom;
import io.trino.execution.v2.spill.SlabRunWriter;
import io.trino.execution.v2.spill.SpillRunHandle;
import io.trino.execution.v2.spill.SpillRunMetrics;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.plugin.base.util.UncheckedCloseable;
import io.trino.spi.Page;
import jakarta.annotation.Nullable;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.locks.ReentrantLock;

import static com.google.common.base.Preconditions.checkState;
import static io.trino.execution.SplitRunner.BlockedReason.OPERATOR;
import static java.lang.Math.addExact;
import static java.util.Objects.requireNonNull;

// One partition of a staged build: a builder that every producer shares, behind its own lock.
// Every change to the partition's charge happens under the lock, which no thread holds across a
// wait, a checkpoint, maintenance headroom, shard work or the join's monitor. The charge is what
// the builder retains, what producers reserved for rows they have not added yet, and what
// detached rows hold until their spill frees them.
final class StagingPartition
{
    private final HashJoin join;
    private final ReentrantLock lock = new ReentrantLock();
    // Task-scoped, since producers can stage before the finalizer starts. Lent with the table.
    private final LocalMemoryContext memory;
    @GuardedBy("lock")
    private final UnchainedJoinTable.Builder builder;
    // Sealed runs of the partition. Once one exists, the finalizer writes the remaining rows to runs.
    @GuardedBy("lock")
    private final List<SpillRunHandle> runs = new ArrayList<>();
    // The row layout of the runs
    @GuardedBy("lock")
    @Nullable
    private JoinRowFormat runFormat;
    @GuardedBy("lock")
    private long precharged;
    @GuardedBy("lock")
    private long detaching;
    // Completes once no detached rows remain
    @GuardedBy("lock")
    @Nullable
    private SettableFuture<Void> drained;
    // The finalizer holds the builder, so no reclaim spills it
    @GuardedBy("lock")
    private boolean finalizing;
    // No probe reads the partition, so producers skip it
    @GuardedBy("lock")
    private boolean discarded;
    // A failed spill dropped staged rows
    @GuardedBy("lock")
    private boolean lost;
    // The memory moved to the join with the table
    @GuardedBy("lock")
    private boolean lent;
    @GuardedBy("lock")
    private boolean closed;
    // The charge any staging driver can reclaim now, read by the query budget on any thread
    volatile long sharedReclaimable;
    // The charge this partition's finalizer reports, including while reserveLookup() holds the builder
    volatile long finalizerReclaimable;

    StagingPartition(HashJoin join, LocalMemoryContext memory)
    {
        this.join = requireNonNull(join, "join is null");
        this.builder = join.newBuilder();
        this.memory = requireNonNull(memory, "memory is null");
    }

    // Copy a producer's rows of this partition into the builder, reserving what they add first.
    // The producer's scratch plans the copy under the lock, against the builder as it is then.
    // A refused producer spills the partition on its own driver once, then reserves the rows
    // anyway and waits for the grant, topping up when the builder changed while it waited. A
    // plan that grew the scratch keeps the rows' reservation while the producer charges the
    // scratch outside the lock, and plans again. With tryOnly, returns BUSY at once while
    // another driver holds the lock.
    StageResult stage(Page page, @Nullable long[] hashes, int hashOffset, HashBuildStagingSink producer, boolean tryOnly)
    {
        if (tryOnly) {
            if (!lock.tryLock()) {
                return StageResult.BUSY;
            }
        }
        else {
            lock.lock();
        }
        // This call's share of the reservation for rows not added yet
        long held = 0;
        boolean spilled = false;
        try {
            while (true) {
                ListenableFuture<Void> grant = null;
                long scratchBytes = 0;
                try {
                    if (discarded) {
                        return StageResult.DISCARDED;
                    }
                    long needed = builder.bytesToAdd(page, producer.stagingScratch, hashes != null) - held;
                    boolean reserved = needed <= 0 || memory.trySetBytes(addExact(memory.getBytes(), needed));
                    if (reserved && !producer.scratchGrew()) {
                        precharged -= held;
                        held = 0;
                        if (page.getPositionCount() > 0) {
                            // Expose only this partition's own rows plus this page's committed delta
                            // while addPage copies under lock; exclude peer precharged and detaching bytes
                            long copying = memory.getBytes() - precharged - detaching;
                            sharedReclaimable = copying;
                            finalizerReclaimable = copying;
                        }
                        try {
                            if (hashes != null) {
                                builder.addPage(page, hashes, hashOffset, producer.stagingScratch);
                            }
                            else {
                                builder.addPage(page, producer.stagingScratch);
                            }
                        }
                        finally {
                            // The reservation bounded the copy. Charge what the builder retains.
                            updateCharge();
                        }
                        return StageResult.STAGED;
                    }
                    if (reserved) {
                        if (needed > 0) {
                            precharged += needed;
                            held += needed;
                        }
                        scratchBytes = producer.stagingScratch.retainedSizeInBytes();
                    }
                    else if (!producer.spilling || spilled || builder.rowCount() == 0) {
                        precharged += needed;
                        held += needed;
                        grant = memory.addBytes(needed);
                    }
                }
                finally {
                    lock.unlock();
                }
                if (grant != null) {
                    producer.awaitGrant(grant);
                }
                else if (scratchBytes > 0 && (!producer.spilling || spilled)) {
                    // As a build driver does, the scratch is charged after the rows' reservation
                    producer.scratch.reserve(scratchBytes);
                }
                else if (scratchBytes == 0 || !producer.scratch.tryReserve(scratchBytes)) {
                    spilled = true;
                    producer.releaseStagingScratch();
                    spill(producer.context, producer.memory, producer.metrics, SpillCaller.PRODUCER);
                }
                lock.lock();
            }
        }
        finally {
            producer.stagingScratch.clearPage();
            if (held > 0) {
                // Return an unused reservation, also when the producer unwinds while it waits
                lock.lock();
                try {
                    precharged -= held;
                    updateCharge();
                    closeWhenDrained();
                }
                finally {
                    lock.unlock();
                }
            }
        }
    }

    // Write the staged rows to a new run. The query budget counts a reclaim in flight from
    // before the rows leave the builder until their charge is gone, so a peer past the hard cap
    // waits rather than failing. A reclaim skips a partition its finalizer holds, and a
    // finalizer spills only its own. Returns the charge released.
    long spill(ExecutionContext context, OperatorMemory spillMemory, SpillRunMetrics metrics, SpillCaller caller)
    {
        UncheckedCloseable mark = context.spillRuntime().beginSpill();
        try {
            JoinRowFormat format;
            UnchainedJoinTable.StagedRows rows;
            long bytes;
            long dropped;
            lock.lock();
            try {
                if (discarded || finalizing != (caller == SpillCaller.FINALIZER) || builder.rowCount() == 0) {
                    return 0;
                }
                long charged = memory.getBytes();
                format = builder.format();
                rows = builder.detach();
                bytes = rows.retainedSizeInBytes();
                detaching = addExact(detaching, bytes);
                updateCharge();
                // A finalizer's reservation beyond the staged rows goes at once
                dropped = charged - memory.getBytes();
            }
            finally {
                lock.unlock();
            }
            boolean freed = false;
            try {
                long startNanos = System.nanoTime();
                try (MaintenanceHeadroom.Ticket ticket = join.acquireSpillWriteHeadroom(spillMemory);
                        SlabRunWriter writer = SlabRunWriter.create(join.spillStorage, join.spillWriterBufferBytes(ticket), context)) {
                    JoinSlabRunCodec.Header header = JoinSlabRunCodec.writeStaging(writer, rows);
                    SpillRunHandle run = writer.seal();
                    join.registerRun(run);
                    metrics.recordSpillSince(startNanos, run);
                    if (caller == SpillCaller.RECLAIM) {
                        metrics.recordReclaim(context.control().reclaimPriority());
                    }
                    context.setLatestMetrics(metrics.getMetrics());
                    // Free the rows before the ticket that funded writing them
                    freed = true;
                    freeDetached(rows, bytes, run, format.withWidePointer(header.widePointer()));
                }
            }
            finally {
                if (!freed) {
                    freeDetached(rows, bytes, null, null);
                }
            }
            return dropped + bytes;
        }
        finally {
            // After the detached charge is gone
            mark.close();
        }
    }

    private void freeDetached(UnchainedJoinTable.StagedRows rows, long bytes, @Nullable SpillRunHandle run, @Nullable JoinRowFormat format)
    {
        rows.release();
        SettableFuture<Void> done = null;
        lock.lock();
        try {
            if (run == null) {
                lost = true;
            }
            else {
                runs.add(run);
                // Every run shares the overflow layout the first staged page fixed. The pointer
                // width is per run, so a reload takes it from each run's header.
                runFormat = format;
            }
            detaching -= bytes;
            updateCharge();
            if (detaching == 0) {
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

    // No probe reads the partition. A finalizer that holds the builder releases it itself.
    void discard()
    {
        lock.lock();
        try {
            if (discarded || lent) {
                return;
            }
            discarded = true;
            sharedReclaimable = 0;
            finalizerReclaimable = 0;
            if (!finalizing) {
                builder.clear();
                updateCharge();
                closeWhenDrained();
            }
        }
        finally {
            lock.unlock();
        }
    }

    // Once staging is done, the finalizer takes the builder after any spill of the partition in
    // flight on another driver, so it sees every run. Null once no probe reads the partition.
    // With keepReclaimable, this partition's own finalizer keeps reporting its bytes while
    // reserveLookup() holds the builder, so a concurrent reservation waits instead of failing.
    @Nullable
    UnchainedJoinTable.Builder take(ExecutionContext context, boolean keepReclaimable)
    {
        while (true) {
            SettableFuture<Void> wait;
            lock.lock();
            try {
                // Probes would read a partition without the rows a failed spill dropped
                checkState(!lost || join.lookupReaders.getFreeFuture().isDone(), "Build partition lost staged rows");
                if (discarded || lost) {
                    return null;
                }
                // A spill in flight on another driver adds its run only once its detach ends. Taking
                // the builder before then would lend the partition without that run.
                if (detaching == 0) {
                    finalizing = true;
                    sharedReclaimable = 0;
                    finalizerReclaimable = keepReclaimable && builder.rowCount() > 0 ? memory.getBytes() : 0;
                    return builder;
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

    // Until the first probe asks for the lookup, the query budget can spill the built partition
    void offer()
    {
        lock.lock();
        try {
            finalizing = false;
            long bytes = discarded ? 0 : memory.getBytes();
            finalizerReclaimable = bytes;
            sharedReclaimable = bytes;
        }
        finally {
            lock.unlock();
        }
    }

    // The finalizer ends without lending the partition
    void release()
    {
        lock.lock();
        try {
            if (lent) {
                return;
            }
            finalizing = false;
            discarded = true;
            builder.clear();
            updateCharge();
            closeWhenDrained();
        }
        finally {
            lock.unlock();
        }
    }

    LocalMemoryContext lend()
    {
        lock.lock();
        try {
            checkState(finalizing && !closed, "Partition is not finalizing");
            lent = true;
            finalizing = false;
            sharedReclaimable = 0;
            finalizerReclaimable = 0;
            return memory;
        }
        finally {
            lock.unlock();
        }
    }

    // A discarded partition, which no probe reads, takes no charge
    boolean trySetBytes(long bytes)
    {
        lock.lock();
        try {
            if (discarded || !memory.trySetBytes(bytes)) {
                return false;
            }
            if (finalizing && finalizerReclaimable > 0) {
                finalizerReclaimable = bytes;
            }
            return true;
        }
        finally {
            lock.unlock();
        }
    }

    // Null once the partition is discarded, so no probe reads it and it takes no charge
    @Nullable
    ListenableFuture<Void> reserve(long bytes)
    {
        lock.lock();
        try {
            return discarded ? null : memory.setBytes(bytes);
        }
        finally {
            lock.unlock();
        }
    }

    ListenableFuture<Void> setBytes(long bytes)
    {
        lock.lock();
        try {
            return memory.setBytes(bytes);
        }
        finally {
            lock.unlock();
        }
    }

    List<SpillRunHandle> runs()
    {
        lock.lock();
        try {
            return ImmutableList.copyOf(runs);
        }
        finally {
            lock.unlock();
        }
    }

    @Nullable
    JoinRowFormat runFormat()
    {
        lock.lock();
        try {
            return runFormat;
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
        long retained = builder.retainedSizeInBytes();
        memory.setBytes(addExact(addExact(retained, precharged), detaching));
        long rowsBytes = discarded || builder.rowCount() == 0 ? 0 : retained;
        sharedReclaimable = finalizing ? 0 : rowsBytes;
        if (!finalizing || rowsBytes == 0) {
            finalizerReclaimable = rowsBytes;
        }
    }

    @GuardedBy("lock")
    private void closeWhenDrained()
    {
        if (discarded && !lent && !finalizing && !closed && precharged == 0 && detaching == 0) {
            closed = true;
            sharedReclaimable = 0;
            finalizerReclaimable = 0;
            memory.close();
        }
    }

    enum SpillCaller
    {
        // A producer the query refused memory for its rows
        PRODUCER,
        RECLAIM,
        FINALIZER,
    }

    enum StageResult
    {
        STAGED,
        BUSY,
        DISCARDED,
    }
}
