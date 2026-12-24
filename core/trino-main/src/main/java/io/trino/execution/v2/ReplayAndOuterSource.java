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

import io.trino.execution.v2.HashJoin.ProbeLayout;
import io.trino.execution.v2.HashJoinOperator.ProbeRun;
import io.trino.execution.v2.HashJoinOperator.Prober;
import io.trino.execution.v2.HashJoinOperator.SavedRow;
import io.trino.execution.v2.memory.SpillableOwner;
import io.trino.execution.v2.spill.SpillRunMetrics;
import io.trino.plugin.base.util.UncheckedCloser;

import java.util.List;

import static com.google.common.base.Preconditions.checkState;
import static io.trino.execution.SplitRunner.BlockedReason.OPERATOR;
import static java.util.Objects.requireNonNull;

/// The one driver of a branch-replay join's replay branch. Once every probe has left, it joins
/// the rows the probes diverted, one spilled partition at a time, and, for a RIGHT or FULL join, emits
/// the build rows no probe matched, as the outer source would. The operators above the join
/// run on its output.
final class ReplayAndOuterSource
        implements Source
{
    private final HashJoin join;
    private final ExecutionContext context;
    private final OperatorMemory memory;
    private final Prober prober;
    private final ProbeSpillPool pool;
    private final SpillRunMetrics metrics = new SpillRunMetrics();
    // The replay has started, so the pool takes no more rows and no reclaim flushes it
    private volatile boolean replaying;
    private boolean closed;

    ReplayAndOuterSource(HashJoin join, ExecutionContext context, ProbeLayout layout, ProbeSpillPool pool)
    {
        this.join = requireNonNull(join, "join is null");
        this.context = requireNonNull(context, "context is null");
        this.pool = requireNonNull(pool, "pool is null");
        memory = OperatorMemory.create(context);
        prober = new Prober(context, memory, join, layout.joinType(), layout.keySlots(), layout.loadChannels(), layout.outputChannels(), layout.types(), join.outputTypes);
    }

    @Override
    public void produce(OperatorOutput output)
    {
        checkState(!closed, "Replay source is closed");
        awaitProbes();
        if (join.outer) {
            // As for the outer source, a probe that stopped early leaves an incomplete set
            // of matched build rows, and nothing downstream reads the rows then
            if (join.incompleteProbe) {
                return;
            }
            context.await(join.ready, OPERATOR);
            context.await(join.lent, OPERATOR);
        }
        else if (!pool.hasDiverted()) {
            return;
        }
        // Free every buffered probe row before the first partition loads
        pool.awaitDrained(context);
        pool.flush(context, memory, metrics, false);
        List<ProbeRun> runs = pool.takeRuns();
        if (join.outer) {
            // Spilled probe rows route only to spilled partitions and every live probe has
            // closed, so resident match marks are final. Drain and destroy resident tables
            // before loading any spilled partition.
            boolean keepGoing;
            try {
                keepGoing = prober.emitUnmatched(join.lentTables(), output);
            }
            finally {
                join.destroyTables();
            }
            if (!keepGoing) {
                prober.release();
                return;
            }
        }
        // TODO: Replay the spilled partitions on several drivers. This one joins every diverted row and runs the operators above the join.
        for (SpilledPartition partition : join.spilledPartitions()) {
            int partitionId = partition.partition();
            if (!join.outer && !pool.hasPartitionWork(partitionId)) {
                partition.complete();
                continue;
            }
            HashJoinTables view = partition.acquire(context, prober.readBuffer, metrics);
            try {
                if (!replay(partitionId, view, runs, output) || (join.outer && !prober.emitUnmatched(partition.unmatchedBuildRows(), output))) {
                    return;
                }
            }
            finally {
                partition.complete();
                context.setLatestMetrics(metrics.getMetrics());
            }
        }
        prober.release();
    }

    // While the probes run, the query budget can flush the pool through this driver too
    private void awaitProbes()
    {
        ReclaimGroup.Member reclaimer = memory.joinReclaimers(pool.reclaimers());
        memory.registerOwner(new SpillableOwner()
        {
            @Override
            public long reclaimableBytes()
            {
                return replaying ? 0 : reclaimer.share(pool.reclaimableBytes());
            }

            @Override
            public long reclaim(long targetBytes)
            {
                return replaying ? 0 : pool.flush(context, memory, metrics, true);
            }
        });
        pool.setReplayOwnerActive(true);
        try {
            context.await(join.probesPublished(), OPERATOR);
            if (join.outer) {
                // Every probe has marked the build rows it matched
                context.await(join.probeOperators.getFreeFuture(), OPERATOR);
            }
        }
        finally {
            replaying = true;
            reclaimer.close();
            pool.setReplayOwnerActive(false);
        }
    }

    private boolean replay(int partition, HashJoinTables view, List<ProbeRun> runs, OperatorOutput output)
    {
        for (SavedRow saved : pool.takeSavedRows(partition)) {
            try {
                if (!prober.replaySavedRow(saved, view, output)) {
                    return false;
                }
            }
            finally {
                pool.releaseSaved(saved);
            }
        }
        return prober.replayRuns(runs, partition, view, output, metrics);
    }

    @Override
    public void close()
    {
        if (closed) {
            return;
        }
        closed = true;
        prober.reset();
        // The closer closes in reverse: drop the pool's rows, free this driver's memory, then release the join
        try (UncheckedCloser closer = UncheckedCloser.create()) {
            closer.register(join.lookupReaders::release);
            closer.register(memory);
            closer.register(pool::discard);
        }
    }
}
