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
import io.trino.execution.v2.HashBuildStagingSink.PartitionShard;
import io.trino.execution.v2.join.UnchainedJoinTable;
import io.trino.execution.v2.spill.SpillRunMetrics;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.plugin.base.util.UncheckedCloseable;
import jakarta.annotation.Nullable;

import java.util.OptionalInt;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.util.concurrent.Futures.nonCancellationPropagating;
import static io.airlift.concurrent.MoreFutures.whenAnyComplete;
import static io.trino.SystemSessionProperties.isJoinShortCircuitEnabled;
import static io.trino.execution.SplitRunner.BlockedReason.MEMORY;
import static io.trino.execution.SplitRunner.BlockedReason.OPERATOR;
import static io.trino.execution.v2.HashJoin.MIN_SPILL_WRITE_BYTES;
import static java.util.Objects.requireNonNull;

// Builds and lends one partition of a staged build once every producer has finished
final class HashBuildFinalizer
        implements Sink
{
    private final HashJoin join;
    private final ExecutionContext context;
    private final SpillRunMetrics metrics = new SpillRunMetrics();
    private int partition;
    @Nullable
    private StagingPartition staged;
    // With spill storage, when the query spills at its budget rather than failing
    private boolean spilling;
    @Nullable
    private OperatorMemory spillMemory;
    private boolean finished;
    private boolean lent;

    HashBuildFinalizer(HashJoin join, ExecutionContext context)
    {
        this.join = requireNonNull(join, "join is null");
        this.context = context;
    }

    @Override
    public void start(OptionalInt localPartition)
    {
        partition = localPartition.orElseThrow();
        staged = join.staging[partition];
        spilling = join.spillStorage != null && !context.spillRuntime().failAtBudget() &&
                context.spillRuntime().maxHeadroomTicketBytes() >= MIN_SPILL_WRITE_BYTES;
        if (spilling) {
            spillMemory = OperatorMemory.create(context);
            // Until the partition lends, the query budget can spill any staged partition through this driver
            spillMemory.registerOwner(join.stagingOwner(partition, context, spillMemory, metrics));
        }
        join.finalizerStarted();
        if (isJoinShortCircuitEnabled(context.session())) {
            context.control().stopWhen(join.stopBuild);
            context.checkpoint();
        }
    }

    @Override
    public boolean emit(Batch input)
    {
        throw new IllegalStateException("A finalizer reads no rows");
    }

    @Override
    public void finish()
    {
        if (join.isAbandoned()) {
            finished = true;
            return;
        }
        PartitionShard[] shards = join.partitionShards;
        if (shards != null) {
            PartitionShard shard = shards[partition];
            try {
                shard.finish();
            }
            finally {
                shard.closeFromOwner();
            }
            if (join.isAbandoned()) {
                finished = true;
                return;
            }
        }
        UnchainedJoinTable.Builder builder = reserveLookup();
        if (builder != null && spilling && !join.outer && builder.rowCount() > 0) {
            lendWhenAsked();
            return;
        }
        boolean empty;
        if (builder != null && spilling && join.outer && builder.rowCount() > 0) {
            // Service any reclaim signaled while reserveLookup held the builder before committing to lend
            staged.offer();
            context.checkpoint();
            try (UncheckedCloseable handoff = context.spillRuntime().beginSpill()) {
                builder = staged.take(context, false);
                if (builder == null) {
                    staged.release();
                    spillMemory.close();
                    empty = false;
                }
                else if (builder.rowCount() == 0) {
                    spillMemory.close();
                    handoff.close();
                    if (!awaitReservation(builder.finalizePeakBytes(join.outer))) {
                        staged.release();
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
            if (builder == null) {
                // Release staged bytes before closing spillMemory so any peer parked during reserveLookup wakes
                staged.release();
            }
            empty = builder != null && lend(builder);
            if (spillMemory != null) {
                // A lent partition is not reclaimable: every probe may read its lookup
                spillMemory.close();
            }
        }
        join.partitionLent(partition, staged.runs(), staged.runFormat());
        join.partitionFinished(empty);
        finished = true;
    }

    // Settle whether the partition stays resident or spills, and reserve the peak of its build.
    // Returns the builder, or null when no probe will read it.
    @Nullable
    private UnchainedJoinTable.Builder reserveLookup()
    {
        UnchainedJoinTable.Builder builder = staged.take(context, true);
        if (builder == null) {
            return null;
        }
        if (spilling && (!staged.runs().isEmpty() || !staged.trySetBytes(builder.finalizePeakBytes(join.outer)))) {
            // A spilled partition writes out its remaining rows and lends an empty table
            staged.spill(context, spillMemory, metrics, false, true);
        }
        if (!awaitReservation(builder.finalizePeakBytes(join.outer))) {
            return null;
        }
        return builder;
    }

    // Until the first probe asks for the lookup, the query budget can still spill the resident
    // partition through any staging driver, and the probes then replay it like any spilled
    // partition. The outer source of a FULL join reads the resident partitions, so those lend at once.
    private void lendWhenAsked()
    {
        staged.offer();
        // Service any reclaim signaled while reserveLookup held the builder before offering the lookup
        context.checkpoint();
        // Built, with rows resident or in runs. Until the partition is lent, a failure abandons the build.
        join.partitionFinished(false);
        context.await(nonCancellationPropagating(whenAnyComplete(ImmutableList.of(join.firstLookup, join.probes.getFreeFuture(), join.stopBuild))), OPERATOR);
        // Hold an active spill mark across the handoff from staged reclaimability to mid-probe
        // eviction so a concurrent reservation waits instead of failing while the table builds.
        try (UncheckedCloseable handoff = context.spillRuntime().beginSpill()) {
            UnchainedJoinTable.Builder builder = staged.take(context, false);
            // A partition taken back is not reclaimable through the finalizer
            spillMemory.close();
            if (builder == null || join.probes.getFreeFuture().isDone() || join.stopBuild.isDone()) {
                // No probe reads the partition. The join deletes any runs a reclaim wrote.
                staged.release();
                finished = true;
                return;
            }
            // A reclaimed partition reserves its empty table, unless every probe closes meanwhile
            if (builder.rowCount() == 0) {
                handoff.close();
                if (!awaitReservation(builder.finalizePeakBytes(join.outer))) {
                    staged.release();
                    finished = true;
                    return;
                }
                lend(builder);
            }
            else {
                lend(builder);
            }
        }
        join.partitionLent(partition, staged.runs(), staged.runFormat());
        finished = true;
    }

    // False once no probe will read the partition, also when the build was abandoned
    private boolean awaitReservation(long bytes)
    {
        ListenableFuture<Void> grant = staged.reserve(bytes);
        if (grant == null) {
            return false;
        }
        context.await(whenAnyComplete(ImmutableList.of(grant, join.probes.getFreeFuture(), join.stopBuild)), MEMORY);
        return !join.probes.getFreeFuture().isDone() && !join.stopBuild.isDone();
    }

    // Build the table within the reserved peak, then charge the table alone. A FULL join's
    // table tracks its matched rows. Returns whether the partition is empty, with no rows in
    // runs either.
    private boolean lend(UnchainedJoinTable.Builder builder)
    {
        join.createFilter(context.session().toConnectorSession());
        UnchainedJoinTable table = builder.build(join.outer);
        long bytes = table.retainedSizeInBytes();
        staged.setBytes(bytes);
        int positions = table.rowCount();
        try {
            context.checkpoint();
        }
        catch (Throwable failure) {
            table.release();
            throw failure;
        }
        LocalMemoryContext partitionMemory = staged.lend();
        lent = true;
        join.lend(partition, table, partitionMemory, bytes);
        context.recordOutput(bytes, positions);
        return positions == 0 && staged.runs().isEmpty();
    }

    @Override
    public void close()
    {
        try {
            if (!finished) {
                boolean probesFinished = join.stopBuild.isDone() && isJoinShortCircuitEnabled(context.session()) && !context.driverContext().isTerminatingOrDone();
                join.abandonBuild(probesFinished);
            }
        }
        finally {
            if (staged != null && !lent) {
                staged.release();
            }
            if (spillMemory != null) {
                spillMemory.close();
            }
        }
    }

    // Claims one partition of a staged build for its finalizer, and ends its input once staging is done
    static final class FinalizerSource
            implements Source
    {
        private final HashJoin join;
        private final ExecutionContext context;
        private final int partition;

        FinalizerSource(HashJoin join, ExecutionContext context)
        {
            this.join = requireNonNull(join, "join is null");
            this.context = context;
            synchronized (join) {
                checkState(join.staging != null, "Build is not staged");
                checkState(join.finalizerSources < join.partitionCount, "Too many finalizer drivers");
                partition = join.finalizerSources++;
            }
        }

        @Override
        public OptionalInt localPartition()
        {
            return OptionalInt.of(partition);
        }

        @Override
        public void produce(OperatorOutput output)
        {
            // An abandoned build ends staging too
            context.await(nonCancellationPropagating(join.stagingDone), OPERATOR);
        }
    }
}
