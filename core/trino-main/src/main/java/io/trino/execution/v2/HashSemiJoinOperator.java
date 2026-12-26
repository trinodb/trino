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

import static io.airlift.concurrent.MoreFutures.getFutureValue;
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

    HashSemiJoinOperator(ExecutionContext context, ListenableFuture<ChannelSet> build, int probeChannel, ReferenceCount references)
    {
        this.context = requireNonNull(context, "context is null");
        this.build = requireNonNull(build, "build is null");
        this.probeChannel = probeChannel;
        this.references = requireNonNull(references, "references is null");
        memory = OperatorMemory.create(context);
        references.retain();
    }

    @Override
    public boolean process(Batch input, OperatorOutput output)
    {
        // The producer owns the input throughout this call, including the build wait.
        if (!build.isDone()) {
            context.await(build, OPERATOR);
        }
        ChannelSet set = getFutureValue(build);
        if (input.positionCount() == 0) {
            return true;
        }

        // Only the key is read. The other columns stay borrowed and unloaded,
        // and only the match column and any new page belong to this operator.
        Block matches = probe(new Page(input.block(probeChannel)), 0, set).getBlock(1);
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
