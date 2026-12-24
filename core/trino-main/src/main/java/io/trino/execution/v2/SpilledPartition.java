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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.trino.execution.v2.OperatorMemory.Allocation;
import io.trino.execution.v2.join.JoinRowFormat;
import io.trino.execution.v2.join.UnchainedJoinTable;
import io.trino.execution.v2.spill.SpillRunHandle;
import io.trino.execution.v2.spill.SpillRunMetrics;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.plugin.base.util.UncheckedCloser;
import jakarta.annotation.Nullable;

import java.util.List;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.util.concurrent.Futures.nonCancellationPropagating;
import static io.trino.execution.SplitRunner.BlockedReason.OPERATOR;
import static java.util.Objects.requireNonNull;

/// A build partition whose rows are all in spill runs. Once every probe has
/// published its runs, the probes replay the spilled partitions one at a
/// time, in order: the first to reach one loads it, each joins its own rows
/// against it, and the last to release it frees it. Rows stay in the probe
/// that read them, which keeps the partitioning of the probe's stream.
final class SpilledPartition
{
    private final HashJoin join;
    private final int partition;
    private final SpilledRuns buildRuns;
    @Nullable
    private final SpilledPartition previous;
    private final SettableFuture<Void> done = SettableFuture.create();
    // Set while a probe loads the partition
    @GuardedBy("this")
    @Nullable
    private SettableFuture<Void> loading;
    @GuardedBy("this")
    @Nullable
    private UnchainedJoinTable table;
    @GuardedBy("this")
    private int loadedRouteBits = -1;
    // Task memory, since the probe that frees the partition need not be the one that loaded it
    @GuardedBy("this")
    @Nullable
    private LocalMemoryContext memory;
    @GuardedBy("this")
    private int released;
    // A participant left without joining its rows, so the unmatched build rows are unknown
    @GuardedBy("this")
    private boolean abandoned;

    SpilledPartition(HashJoin join, int partition, SpilledRuns buildRuns, @Nullable SpilledPartition previous)
    {
        this.join = requireNonNull(join, "join is null");
        this.partition = partition;
        this.buildRuns = requireNonNull(buildRuns, "buildRuns is null");
        this.previous = previous;
    }

    public int partition()
    {
        return partition;
    }

    /// A view of this partition's table, loading it if no other probe has.
    /// The read buffer is the caller's, and the caller's metrics count the load.
    public HashJoinTables acquire(ExecutionContext context, Allocation readBuffer, SpillRunMetrics metrics)
    {
        // Only one partition is in memory at a time
        if (previous != null) {
            context.await(nonCancellationPropagating(previous.done), OPERATOR);
        }
        while (true) {
            ListenableFuture<Void> loaded;
            synchronized (this) {
                checkState(!done.isDone(), "Partition %s is already replayed", partition);
                if (table != null) {
                    return view();
                }
                loaded = loading;
                if (loaded == null) {
                    loading = SettableFuture.create();
                }
            }
            if (loaded == null) {
                load(context, readBuffer, metrics);
            }
            else {
                context.await(nonCancellationPropagating(loaded), OPERATOR);
            }
        }
    }

    // A failed load leaves the partition for another probe to load
    private void load(ExecutionContext context, Allocation readBuffer, SpillRunMetrics metrics)
    {
        LocalMemoryContext partitionMemory = context.newSharedMemoryContext(SpilledPartition.class.getSimpleName());
        UnchainedJoinTable loaded = null;
        try {
            loaded = join.loadLookup(buildRuns, context, partitionMemory, readBuffer, metrics);
        }
        finally {
            SettableFuture<Void> waiters;
            synchronized (this) {
                waiters = loading;
                loading = null;
                if (loaded != null) {
                    table = loaded;
                    loadedRouteBits = loaded.routeBits();
                    memory = partitionMemory;
                }
            }
            if (loaded == null) {
                partitionMemory.close();
            }
            waiters.set(null);
        }
    }

    synchronized boolean release(int participants, boolean joined)
    {
        checkState(!done.isDone(), "Partition %s is already replayed", partition);
        if (!joined) {
            abandoned = true;
        }
        released++;
        return released == participants;
    }

    /// Whether every participant joined its rows against the partition, so that
    /// its unmatched build rows are known. Call after the last release.
    public synchronized boolean allJoined()
    {
        return !abandoned;
    }

    /// For a FULL join, the build rows no probe matched. Call after the last release.
    public synchronized HashJoinTables unmatchedBuildRows()
    {
        checkState(table != null, "Partition %s is not loaded", partition);
        return view();
    }

    @GuardedBy("this")
    private HashJoinTables view()
    {
        UnchainedJoinTable[] view = new UnchainedJoinTable[join.partitionCount];
        view[partition] = table;
        return join.tables(view, false, partition);
    }

    @VisibleForTesting
    synchronized int loadedRouteBits()
    {
        return loadedRouteBits;
    }

    /// Free the partition and delete its runs, after its last release
    public void complete()
    {
        LocalMemoryContext partitionMemory;
        UnchainedJoinTable released;
        synchronized (this) {
            partitionMemory = memory;
            memory = null;
            released = table;
            table = null;
        }
        if (released != null) {
            released.release();
        }
        // The closer frees the memory first, then deletes the runs. A failed delete does not stop the others.
        try (UncheckedCloser closer = UncheckedCloser.create()) {
            for (SpillRunHandle run : buildRuns.runs()) {
                closer.register(() -> join.deleteRun(run));
            }
            if (partitionMemory != null) {
                closer.register(partitionMemory::close);
            }
        }
        finally {
            done.set(null);
        }
    }

    // A spilled partition's runs, and the row format of the last. The staging runs a build spilled
    // share their overflow layout, and a reload takes each run's pointer width from its header. A
    // partition evicted mid-probe has one finalized run, written in its table's format.
    record SpilledRuns(List<SpillRunHandle> runs, JoinRowFormat format, boolean finalized)
    {
        SpilledRuns
        {
            runs = ImmutableList.copyOf(runs);
            requireNonNull(format, "format is null");
            checkArgument(!finalized || runs.size() == 1, "A finalized partition has one run: %s", runs);
        }

        static SpilledRuns staging(List<SpillRunHandle> runs, JoinRowFormat format)
        {
            return new SpilledRuns(runs, format, false);
        }

        static SpilledRuns finalized(SpillRunHandle run, JoinRowFormat format)
        {
            return new SpilledRuns(ImmutableList.of(run), format, true);
        }
    }
}
