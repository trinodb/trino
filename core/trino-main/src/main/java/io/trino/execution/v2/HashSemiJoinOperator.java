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
import io.trino.operator.ChannelSet;
import io.trino.operator.ReferenceCount;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import jakarta.annotation.Nullable;

import static io.airlift.concurrent.MoreFutures.getDone;
import static io.trino.execution.SplitRunner.BlockedReason.OPERATOR;
import static io.trino.operator.HashSemiJoinOperator.probe;
import static java.util.Objects.requireNonNull;

final class HashSemiJoinOperator
        implements Operator
{
    private final ExecutionContext context;
    private final OperatorMemory memory;
    private ListenableFuture<ChannelSet> build;
    private final int probeChannel;
    private final ReferenceCount references;
    // Present when other tasks can take this join's probe rows
    @Nullable
    private final SemiJoinSalting salting;

    HashSemiJoinOperator(ExecutionContext context, ListenableFuture<ChannelSet> build, int probeChannel, ReferenceCount references, @Nullable SemiJoinSalting salting)
    {
        this.context = requireNonNull(context, "context is null");
        this.build = requireNonNull(build, "build is null");
        this.probeChannel = probeChannel;
        this.references = requireNonNull(references, "references is null");
        this.salting = salting;
        memory = OperatorMemory.create(context);
        references.retain();
    }

    @Override
    public boolean isPassThrough()
    {
        return true;
    }

    @Override
    public boolean process(Batch input, OperatorOutput output)
    {
        if (input.positionCount() == 0) {
            return true;
        }
        // The producer owns the input throughout this call, including the build wait.
        context.await(build, OPERATOR);
        ChannelSet set = getDone(build);

        // Only the key is read. The other columns stay borrowed and unloaded,
        // and only the match column and any new page belong to this operator.
        Block keys = input.block(probeChannel);
        Block matches = probe(keys, set);
        if (salting != null) {
            matches = salting.addMatches(keys, matches);
        }
        Page stable = input.stablePage();
        long ownedBytes = matches.getRetainedSizeInBytes();
        if (stable != null) {
            ownedBytes += Page.getInstanceSizeInBytes(input.channelCount() + 1);
        }
        try (var _ = memory.charge(ownedBytes)) {
            if (stable != null) {
                // Preserve the legacy page handoff without copying or charging
                // input blocks. Its consumer may keep the appended column.
                return output.emitPage(stable.appendColumn(matches));
            }
            return output.emitFinal(input.append(Batch.Column.fixed(matches)));
        }
    }

    @Override
    public void close()
    {
        try {
            if (build != null) {
                build = null;
                references.release();
            }
        }
        finally {
            memory.close();
        }
    }
}
