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

import io.trino.execution.v2.HashJoinTables.UnmatchedScan;
import io.trino.execution.v2.OperatorMemory.Allocation;
import io.trino.execution.v2.scheduler.DriverScheduler.DownstreamFinishedException;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.type.Type;

import java.util.List;
import java.util.concurrent.CancellationException;

import static com.google.common.base.Preconditions.checkState;
import static io.trino.execution.SplitRunner.BlockedReason.OPERATOR;
import static java.util.Objects.requireNonNull;

final class LookupOuterSource
        implements Source
{
    private final HashJoin join;
    private final ExecutionContext context;
    private final OperatorMemory memory;
    private final Allocation activePage;
    private final Allocation unmatchedRows;
    private final PageBuilder pageBuilder;
    private final int buildColumns;
    private final Batch.Column[] probeNulls;
    private final int[] outputLayout;
    private boolean closed;

    LookupOuterSource(HashJoin join, ExecutionContext context, List<Type> probeOutputTypes)
    {
        this.join = requireNonNull(join, "join is null");
        this.context = context;
        memory = OperatorMemory.create(context);
        activePage = memory.allocate("active page");
        unmatchedRows = memory.allocate("unmatched rows");
        List<Type> buildOutputTypes = join.outputTypes;
        pageBuilder = new PageBuilder(buildOutputTypes);
        buildColumns = buildOutputTypes.size();
        int probeColumns = probeOutputTypes.size();
        probeNulls = new Batch.Column[probeColumns];
        for (int i = 0; i < probeColumns; i++) {
            probeNulls[i] = Batch.Column.nullRun(probeOutputTypes.get(i));
        }
        outputLayout = new int[probeColumns + buildColumns];
        for (int i = 0; i < probeColumns; i++) {
            outputLayout[i] = buildColumns + i;
        }
        for (int i = 0; i < buildColumns; i++) {
            outputLayout[probeColumns + i] = i;
        }
    }

    @Override
    public void produce(OperatorOutput output)
    {
        checkState(!closed, "Outer source is closed");
        try {
            // Wait until every probe has finished live input against resident tables.
            // With spill enabled, spilled probe rows route only to spilled partitions, so
            // resident match marks are final once probesPublished completes; draining and
            // destroying resident tables here leaves 0 B resident during replay.
            context.await(join.spillStorage != null ? join.probesPublished() : join.probeOperators.getFreeFuture(), OPERATOR);
            if (join.incompleteProbe) {
                return;
            }
            context.await(join.ready, OPERATOR);
            context.await(join.lent, OPERATOR);
            unmatchedRows.reserve(UnmatchedScan.retainedBytes());
            UnmatchedScan scan = join.lentTables().unmatchedScan();

            boolean finished = false;
            while (!finished) {
                context.checkpoint();
                finished = !scan.appendTo(pageBuilder);
                if (pageBuilder.isEmpty()) {
                    return;
                }
                Page buildPage = pageBuilder.build();
                pageBuilder.reset();
                if (!emit(output, buildPage)) {
                    return;
                }
            }
        }
        catch (Throwable failure) {
            if (join.spillStorage != null && !(failure instanceof CancellationException) && !(failure instanceof DownstreamFinishedException)) {
                join.finishOuterDrain(failure);
            }
            throw failure;
        }
        finally {
            if (join.spillStorage != null) {
                join.finishOuterDrain(null);
            }
        }
    }

    private boolean emit(OperatorOutput output, Page buildPage)
    {
        activePage.set(buildPage.getRetainedSizeInBytes());
        if (context.isWaitingForMemory()) {
            output.flush();
        }
        context.waitForMemory();
        Batch batch = probeNulls.length == 0
                ? Batch.stable(buildPage)
                : Batch.stable(buildPage).project(buildColumns, outputLayout, probeNulls);
        try {
            return output.emitFinal(batch);
        }
        finally {
            batch.release();
            activePage.set(0);
        }
    }

    @Override
    public void close()
    {
        if (!closed) {
            closed = true;
            try {
                if (join.spillStorage != null) {
                    join.finishOuterDrain(null);
                }
                memory.close();
            }
            finally {
                join.probes.release();
            }
        }
    }
}
