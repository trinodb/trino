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
import io.trino.execution.v2.JoinDomainCollector.Shard;
import io.trino.execution.v2.join.JoinRowFormat;
import io.trino.execution.v2.join.JoinSlabRunCodec;
import io.trino.execution.v2.join.StagingScratch;
import io.trino.execution.v2.join.UnchainedJoinTable;
import io.trino.execution.v2.memory.MaintenanceHeadroom;
import io.trino.execution.v2.memory.SpillableOwner;
import io.trino.execution.v2.spill.SlabRunWriter;
import io.trino.execution.v2.spill.SpillRunHandle;
import io.trino.execution.v2.spill.SpillRunMetrics;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.plugin.base.util.UncheckedCloseable;
import io.trino.spi.Page;
import jakarta.annotation.Nullable;

import java.util.ArrayList;
import java.util.List;
import java.util.OptionalInt;
import java.util.concurrent.atomic.AtomicReference;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.util.concurrent.Futures.nonCancellationPropagating;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.concurrent.MoreFutures.whenAnyComplete;
import static io.trino.SystemSessionProperties.isJoinShortCircuitEnabled;
import static io.trino.execution.SplitRunner.BlockedReason.MEMORY;
import static io.trino.execution.SplitRunner.BlockedReason.OPERATOR;
import static io.trino.execution.v2.HashJoin.MAX_SPILL_WRITE_BYTES;
import static io.trino.execution.v2.HashJoin.MIN_SPILL_WRITE_BYTES;
import static java.lang.Math.addExact;
import static java.util.Objects.requireNonNull;

final class HashBuilderSink
        implements Sink
{
    private final HashJoin join;
    private final ExecutionContext context;
    private int partition;
    private LocalMemoryContext memory;
    @Nullable
    private LocalMemoryContext scratchMemory;
    private final StagingScratch stagingScratch = new StagingScratch();
    // Only an idle builder may be released by the last probe while this
    // driver is blocked on its source. During use the driver takes it.
    private final AtomicReference<UnchainedJoinTable.Builder> idleBuilder = new AtomicReference<>();
    // Sealed runs of this partition. Once one exists, every row of the partition goes to runs.
    private final List<SpillRunHandle> runs = new ArrayList<>();
    // The row layout of the runs
    @Nullable
    private JoinRowFormat runFormat;
    private final SpillRunMetrics metrics = new SpillRunMetrics();
    // With spill storage, when the query spills at its budget rather than failing
    private boolean spilling;
    // Acquires headroom to write runs, when spilling
    @Nullable
    private OperatorMemory spillMemory;
    // The charge of the builder while it holds rows, read by the query budget on any thread.
    // Kept non-zero while emit/stage/reserveLookup run (mirroring HashAggregationOperator's
    // accumulating pattern) so peer reservations park and signal instead of failing at the cap.
    private volatile long reclaimable;
    // Registered as the driver is created, before the build factory can close
    @Nullable
    private final Shard shard;
    private boolean finished;
    private boolean hasRows;
    private boolean lent;

    HashBuilderSink(HashJoin join, ExecutionContext context)
    {
        this.join = requireNonNull(join, "join is null");
        this.context = context;
        this.shard = join.collector.map(present -> present.shard(context)).orElse(null);
    }

    @Override
    public void start(OptionalInt localPartition)
    {
        int count = join.partitionCount;
        checkArgument(count == 1 || localPartition.isPresent(), "Missing local build partition");
        partition = localPartition.orElse(0);
        checkArgument(partition >= 0 && partition < count, "Invalid build partition %s", partition);
        // A query that fails at its budget, or whose headroom cannot fund the smallest spill write,
        // waits for memory and fails at the limit, as without storage
        spilling = join.spillStorage != null && !context.spillRuntime().failAtBudget() &&
                context.spillRuntime().maxHeadroomTicketBytes() >= MIN_SPILL_WRITE_BYTES;
        if (spilling) {
            spillMemory = OperatorMemory.create(context);
        }
        if (isJoinShortCircuitEnabled(context.session())) {
            context.control().stopWhen(join.stopBuild);
            context.checkpoint();
        }
        if (shard != null) {
            context.waitForMemory();
            if (join.probes.getFreeFuture().isDone()) {
                return;
            }
        }

        memory = context.newSharedMemoryContext(HashBuilderSink.class.getSimpleName());
        scratchMemory = context.newLocalMemoryContext(StagingScratch.class.getSimpleName());
        // An empty builder reserves nothing: it holds only its fixed partition counts, which
        // its retained size leaves out
        idleBuilder.set(join.newBuilder());
        if (shard != null) {
            join.probes.getFreeFuture().addListener(this::discardIdleBuilder, directExecutor());
        }
        if (spilling) {
            // Until the partition lends its lookup, the query budget can ask it to spill its idle builder
            spillMemory.registerOwner(new SpillableOwner()
            {
                @Override
                public long reclaimableBytes()
                {
                    return reclaimable;
                }

                @Override
                public long reclaim(long targetBytes)
                {
                    return spillIdleBuilder();
                }
            });
        }
    }

    @Override
    public boolean emit(Batch input)
    {
        awaitShardGrowth();
        if (input.positionCount() > 0 && idleBuilder.get() != null) {
            if (shard != null && join.probes.getFreeFuture().isDone()) {
                discardIdleBuilder();
            }
            else {
                // Load lazy columns while any resident builder stays reclaimable in case decoding
                // or detaching columns triggers a memory wait (as in HashAggregationOperator).
                Page page = join.storedColumns(input);
                UnchainedJoinTable.Builder builder = idleBuilder.getAndSet(null);
                if (builder != null) {
                    if (stage(builder, page)) {
                        idleBuilder.set(builder);
                        if (spilling) {
                            // Service any reclaim signaled while stage() held the builder
                            context.checkpoint();
                        }
                    }
                    else {
                        // No probe reads the partition, so its rows go only to the shard
                        reclaimable = 0;
                        releaseStagingScratch();
                        memory.close();
                        memory = null;
                        if (spillMemory != null) {
                            spillMemory.close();
                        }
                    }
                }
            }
        }
        if (shard != null) {
            shard.add(input, context::waitForMemory);
            if (join.probes.getFreeFuture().isDone()) {
                discardIdleBuilder();
            }
        }
        return true;
    }

    // Copy the rows into the builder's slabs, reserving what they add first. A refused
    // reservation writes the staged rows out to make room, or waits when the partition cannot
    // spill. Returns false, with nothing copied, once no probe will read the partition.
    private boolean stage(UnchainedJoinTable.Builder builder, Page page)
    {
        if (shard != null && join.probes.getFreeFuture().isDone()) {
            return false;
        }
        try {
            long total = addExact(builder.retainedSizeInBytes(), builder.bytesToAdd(page, stagingScratch));
            if ((total > memory.getBytes() && (!spilling || !memory.trySetBytes(total)))
                    || !tryUpdateScratchMemory()) {
                if (spilling) {
                    spill(builder, false);
                    total = addExact(builder.retainedSizeInBytes(), builder.bytesToAdd(page, stagingScratch));
                }
                awaitGrant(memory.setBytes(total));
                if (shard != null && join.probes.getFreeFuture().isDone()) {
                    return false;
                }
                updateScratchMemory();
            }
            if (spilling && page.getPositionCount() > 0) {
                // Expose the committed page's reservation as reclaimable while addPage copies it
                // so a peer reserving during page 1 (or right after a spill) waits for checkpoint()
                reclaimable = memory.getBytes();
            }
            builder.addPage(page, stagingScratch);
            updateScratchMemory();
            if (!hasRows) {
                hasRows = true;
                join.firstRowStaged();
            }
            // The reservation bounded the copy. Charge what the builder retains.
            memory.setBytes(builder.retainedSizeInBytes());
            if (spilling) {
                reclaimable = builder.rowCount() == 0 ? 0 : memory.getBytes();
            }
            return true;
        }
        finally {
            stagingScratch.clearPage();
        }
    }

    private boolean tryUpdateScratchMemory()
    {
        long bytes = stagingScratch.retainedSizeInBytes();
        if (scratchMemory == null || bytes == scratchMemory.getBytes()) {
            return true;
        }
        if (spilling) {
            return scratchMemory.trySetBytes(bytes);
        }
        scratchMemory.setBytes(bytes);
        return true;
    }

    private void updateScratchMemory()
    {
        long bytes = stagingScratch.retainedSizeInBytes();
        if (scratchMemory != null && bytes != scratchMemory.getBytes()) {
            scratchMemory.setBytes(bytes);
        }
    }

    private void releaseStagingScratch()
    {
        stagingScratch.reset();
        if (scratchMemory != null && scratchMemory.getBytes() > 0) {
            scratchMemory.setBytes(0);
        }
    }

    // Write the staged rows to a new run and empty the builder. The ticket funds only the
    // writer, so nothing else happens while it is open. The query budget counts the spill as a
    // reclaim in flight, so a peer past the hard cap waits until the spill ends rather than
    // failing at once. The metrics count a reclaim only when the budget asked for the memory.
    private void spill(UnchainedJoinTable.Builder builder, boolean reclaim)
    {
        releaseStagingScratch();
        if (builder.rowCount() == 0) {
            reclaimable = 0;
            memory.setBytes(builder.retainedSizeInBytes());
            return;
        }
        var queryId = context.queryId();
        spillMemory.spill(() -> {
            long startNanos = System.nanoTime();
            try (MaintenanceHeadroom.Ticket ticket = spillMemory.acquireHeadroom(MIN_SPILL_WRITE_BYTES, MAX_SPILL_WRITE_BYTES);
                    SlabRunWriter writer = SlabRunWriter.create(join.spillStorage, queryId, ticket.bytes(), context)) {
                JoinRowFormat format = builder.format();
                UnchainedJoinTable.StagedRows rows = builder.detach();
                JoinSlabRunCodec.Header header;
                SpillRunHandle run;
                try {
                    header = JoinSlabRunCodec.writeStaging(writer, rows);
                    run = writer.seal();
                }
                finally {
                    rows.release();
                }
                join.registerRun(run);
                runs.add(run);
                // Every run shares the overflow layout the first staged page fixed. The pointer
                // width is per run: a run written after a switch to wide pointers is wide, and the
                // emptied builder starts narrow again, so a reload takes it from each run's header.
                runFormat = format.withWidePointer(header.widePointer());
                metrics.recordSpillSince(startNanos, run);
                if (reclaim) {
                    metrics.recordReclaim(context.control().reclaimPriority());
                }
                context.setLatestMetrics(metrics.getMetrics());
                // Drop the page hashes and lower the charge before the ticket that funded the write closes
                builder.clear();
                reclaimable = 0;
                memory.setBytes(builder.retainedSizeInBytes());
            }
        });
    }

    // The query budget asks for memory back. Only an idle builder can go, since no suspended
    // frame reads it. All of it spills, whatever the target, and from then on the partition
    // is spilled, as when its own growth is refused. Returns the charge released.
    private long spillIdleBuilder()
    {
        UnchainedJoinTable.Builder builder = idleBuilder.getAndSet(null);
        if (builder == null) {
            return 0;
        }
        long charged = memory.getBytes();
        try {
            spill(builder, true);
        }
        finally {
            idleBuilder.set(builder);
        }
        if (shard != null && join.probes.getFreeFuture().isDone()) {
            discardIdleBuilder();
        }
        return charged - memory.getBytes();
    }

    private void discardIdleBuilder()
    {
        if (idleBuilder.getAndSet(null) != null) {
            reclaimable = 0;
            memory.close();
        }
    }

    // Await the shard's growth after returning the borrowed page, before adding
    // more values or publishing even the last partition.
    private void awaitShardGrowth()
    {
        if (shard != null) {
            context.waitForMemory();
        }
    }

    private void awaitGrant(ListenableFuture<Void> grant)
    {
        if (shard != null && !grant.isDone()) {
            context.await(whenAnyComplete(ImmutableList.of(grant, join.probes.getFreeFuture())), MEMORY);
            return;
        }
        context.await(grant, MEMORY);
    }

    @Override
    public void finish()
    {
        awaitShardGrowth();
        if (shard != null) {
            shard.finish();
        }
        releaseStagingScratch();
        if (spilling) {
            context.checkpoint();
        }
        UnchainedJoinTable.Builder builder = reserveLookup();
        if (builder != null && spilling && !join.outer && builder.rowCount() > 0) {
            lendWhenAsked(builder);
            return;
        }
        boolean empty;
        if (builder != null && spilling && join.outer && builder.rowCount() > 0) {
            // Service any reclaim signaled while reserveLookup held the builder before committing to lend
            reclaimable = memory.getBytes();
            idleBuilder.set(builder);
            context.checkpoint();
            try (UncheckedCloseable handoff = context.spillRuntime().beginSpill()) {
                builder = idleBuilder.getAndSet(null);
                reclaimable = 0;
                if (builder == null) {
                    if (memory != null) {
                        memory.close();
                        memory = null;
                    }
                    spillMemory.close();
                    empty = false;
                }
                else if (builder.rowCount() == 0) {
                    spillMemory.close();
                    handoff.close();
                    if (!awaitReservation(builder.finalizePeakBytes(join.outer))) {
                        if (memory != null) {
                            memory.close();
                            memory = null;
                        }
                        empty = false;
                    }
                    else {
                        empty = lend(builder);
                    }
                }
                else {
                    spillMemory.close();
                    empty = lend(builder);
                }
            }
        }
        else {
            reclaimable = 0;
            if (builder == null && memory != null) {
                // Release build bytes before closing spillMemory so any peer parked during reserveLookup wakes
                memory.close();
                memory = null;
            }
            empty = builder != null && lend(builder);
            if (spillMemory != null) {
                // A lent partition is not reclaimable: every probe may read its lookup
                spillMemory.close();
            }
        }
        join.partitionLent(partition, ImmutableList.copyOf(runs), runFormat);
        join.partitionFinished(empty);
        finished = true;
    }

    // Until the first probe asks for the lookup, the query budget can still spill a resident
    // partition, and the probes then replay it like any spilled partition. The outer source
    // of a FULL join reads the resident partitions, so those lend at once.
    private void lendWhenAsked(UnchainedJoinTable.Builder builder)
    {
        reclaimable = memory.getBytes();
        idleBuilder.set(builder);
        // Service any reclaim signaled while reserveLookup held the builder before offering the lookup
        context.checkpoint();
        // Built, with rows resident or in runs. Until the partition is lent, a failure abandons the build.
        join.partitionFinished(false);
        context.await(nonCancellationPropagating(whenAnyComplete(ImmutableList.of(join.firstLookup, join.probes.getFreeFuture(), join.stopBuild))), OPERATOR);
        // Hold an active spill mark across the handoff from build-side reclaimability to mid-probe
        // eviction so a concurrent reservation waits instead of failing while the table builds.
        try (UncheckedCloseable handoff = context.spillRuntime().beginSpill()) {
            // Reclaims run only on this driver, so none can spill the builder once it is taken
            builder = idleBuilder.getAndSet(null);
            reclaimable = 0;
            spillMemory.close();
            if (builder == null || join.probes.getFreeFuture().isDone() || join.stopBuild.isDone()) {
                // No probe reads the partition. The join deletes any runs a reclaim wrote.
                memory.close();
                finished = true;
                return;
            }
            // A reclaimed partition reserves its empty table, unless every probe closes meanwhile
            if (builder.rowCount() == 0) {
                handoff.close();
                if (!awaitReservation(builder.finalizePeakBytes(join.outer))) {
                    memory.close();
                    finished = true;
                    return;
                }
                lend(builder);
            }
            else {
                lend(builder);
            }
        }
        join.partitionLent(partition, ImmutableList.copyOf(runs), runFormat);
        finished = true;
    }

    // Settle whether the partition stays resident or spills, and reserve the peak of its build.
    // Returns the builder, or null when no probe will read it.
    @Nullable
    private UnchainedJoinTable.Builder reserveLookup()
    {
        UnchainedJoinTable.Builder builder = idleBuilder.getAndSet(null);
        if (builder == null) {
            return null;
        }
        if (spilling && (!runs.isEmpty() || !memory.trySetBytes(builder.finalizePeakBytes(join.outer)))) {
            // A spilled partition writes out its remaining rows and lends an empty table
            spill(builder, false);
        }
        if (!awaitReservation(builder.finalizePeakBytes(join.outer))) {
            return null;
        }
        return builder;
    }

    // False once no probe will read the partition
    private boolean awaitReservation(long bytes)
    {
        awaitGrant(memory.setBytes(bytes));
        return !join.probes.getFreeFuture().isDone();
    }

    // Build the table within the reserved peak, then charge the table alone. A FULL join's
    // table tracks its matched rows. Returns whether the partition is empty, with no rows in
    // runs either.
    private boolean lend(UnchainedJoinTable.Builder builder)
    {
        join.createFilter(context.session().toConnectorSession());
        UnchainedJoinTable table = builder.build(join.outer);
        long bytes = table.retainedSizeInBytes();
        memory.setBytes(bytes);
        int positions = table.rowCount();
        try {
            context.checkpoint();
        }
        catch (Throwable failure) {
            table.release();
            throw failure;
        }
        LocalMemoryContext partitionMemory = memory;
        memory = null;
        lent = true;
        join.lend(partition, table, partitionMemory, bytes);
        context.recordOutput(bytes, positions);
        return positions == 0 && runs.isEmpty();
    }

    @Override
    public void close()
    {
        idleBuilder.set(null);
        reclaimable = 0;
        try {
            if (!finished) {
                boolean probesFinished = join.stopBuild.isDone() && isJoinShortCircuitEnabled(context.session()) && !context.driverContext().isTerminatingOrDone();
                join.abandonBuild(probesFinished);
            }
        }
        finally {
            if (shard != null) {
                shard.close();
            }
            if (!lent && memory != null) {
                memory.close();
            }
            stagingScratch.reset();
            if (scratchMemory != null) {
                scratchMemory.close();
            }
            if (spillMemory != null) {
                spillMemory.close();
            }
        }
    }
}
