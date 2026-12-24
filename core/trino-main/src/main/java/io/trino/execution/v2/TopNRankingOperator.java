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
import com.google.common.primitives.Ints;
import io.trino.operator.FlatHashStrategyCompiler;
import io.trino.operator.GroupByHash;
import io.trino.operator.GroupedTopNBuilder;
import io.trino.operator.GroupedTopNRankBuilder;
import io.trino.operator.GroupedTopNRowNumberBuilder;
import io.trino.operator.NoChannelGroupByHash;
import io.trino.operator.PageOrdering;
import io.trino.operator.SimplePageWithPositionEqualsAndHash;
import io.trino.operator.UpdateMemory;
import io.trino.operator.Work;
import io.trino.spi.Page;
import io.trino.spi.type.Type;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.TopNRankingNode.RankingType;
import io.trino.type.BlockTypeOperators;
import jakarta.annotation.Nullable;

import java.util.List;
import java.util.function.Function;
import java.util.stream.IntStream;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.SystemSessionProperties.getMaxPartialTopNMemory;
import static io.trino.operator.GroupByHash.createGroupByHash;
import static java.lang.Math.addExact;
import static java.util.Objects.requireNonNull;

public final class TopNRankingOperator
        implements Operator
{
    /// For global ranking (RANK or ROW_NUMBER), each partial driver can retain its own
    /// candidates. A single final driver must rank all candidates together.
    public static OperatorFactory createOperatorFactory(
            int operatorId,
            PlanNodeId planNodeId,
            RankingType rankingType,
            List<Type> types,
            List<Integer> partitionChannels,
            List<Integer> sortChannels,
            int maxRankingPerPartition,
            boolean partial,
            FlatHashStrategyCompiler hashStrategyCompiler,
            PageOrdering ordering,
            BlockTypeOperators blockTypeOperators)
    {
        checkArgument(!sortChannels.isEmpty(), "No sort keys");
        checkArgument(maxRankingPerPartition > 0, "maxRankingPerPartition must be positive");
        requireNonNull(hashStrategyCompiler, "hashStrategyCompiler is null");
        requireNonNull(ordering, "ordering is null");
        requireNonNull(blockTypeOperators, "blockTypeOperators is null");

        List<Type> sourceTypes = ImmutableList.copyOf(types);
        List<Type> partitionTypes = partitionChannels.stream().map(sourceTypes::get).collect(toImmutableList());
        int[] partitions = Ints.toArray(partitionChannels);
        int[] channels = IntStream.range(0, sourceTypes.size()).toArray();
        Function<GroupByHash, GroupedTopNBuilder> createBuilder = switch (rankingType) {
            case ROW_NUMBER -> hash -> new GroupedTopNRowNumberBuilder(sourceTypes, ordering, maxRankingPerPartition, !partial, partitions, hash);
            case RANK -> {
                List<Type> sortTypes = sortChannels.stream().map(sourceTypes::get).collect(toImmutableList());
                var peers = new SimplePageWithPositionEqualsAndHash(sortTypes, sortChannels, blockTypeOperators);
                yield hash -> new GroupedTopNRankBuilder(sourceTypes, ordering, peers, maxRankingPerPartition, !partial, partitions, hash);
            }
            case DENSE_RANK -> throw new IllegalArgumentException("DENSE_RANK is not supported");
        };
        return new OperatorFactory(operatorId, planNodeId, TopNRankingOperator.class.getSimpleName(), context ->
                new TopNRankingOperator(context, channels, partial, updateMemory -> createBuilder.apply(
                        partitionTypes.isEmpty()
                                ? new NoChannelGroupByHash()
                                : createGroupByHash(context.session(), partitionTypes, false, 1000, hashStrategyCompiler, updateMemory))));
    }

    private final ExecutionContext context;
    private final OperatorMemory memory;
    private final OperatorMemory.Allocation storage;
    private final int[] channels;
    private final boolean partial;
    private final long maxPartialBytes;
    private final Function<UpdateMemory, GroupedTopNBuilder> builderFactory;

    @Nullable
    private GroupedTopNBuilder builder;
    private long pendingPageBytes;

    private TopNRankingOperator(ExecutionContext context, int[] channels, boolean partial, Function<UpdateMemory, GroupedTopNBuilder> builderFactory)
    {
        this.context = context;
        memory = OperatorMemory.create(context);
        storage = memory.allocate("TopNRanking");
        this.channels = channels;
        this.partial = partial;
        maxPartialBytes = partial ? getMaxPartialTopNMemory(context.session()).toBytes() : 0;
        this.builderFactory = builderFactory;
    }

    @Override
    public long inputDemand(long downstream)
    {
        // Even the last input row can displace a ranked candidate.
        return Long.MAX_VALUE;
    }

    @Override
    public boolean process(Batch input, OperatorOutput output)
    {
        if (input.positionCount() == 0) {
            return true;
        }
        if (builder == null) {
            builder = builderFactory.apply(this::updateMemory);
        }
        Page stable = input.stablePage();
        if (stable != null) {
            // Give compaction a private page shell without copying its blocks.
            addInput(stable.getColumns(channels), 0);
        }
        else {
            // GroupByHash can retain input dictionaries across pages, so detach
            // borrowed batches once under our memory reservation before processing.
            // TODO: Copy only the rows that enter the heap, as TopNOperator does. GroupedTopNRankBuilder needs a
            //  path for borrowed pages, and the partition's GroupByHash must learn from
            //  UpdateMemory.isInputBorrowed() not to retain dictionaries.
            Batch.CopiedPage copied = input.retainFinalCopy(storage, builder.getEstimatedSizeInBytes());
            addInput(copied.page(), copied.retainedBytes());
        }
        updateMemory();
        context.waitForMemory();
        return maxPartialBytes <= 0 || storage.bytes() < maxPartialBytes || flush(output);
    }

    private void addInput(Page page, long pendingBytes)
    {
        pendingPageBytes = pendingBytes;
        try {
            // Drop the work's group ids before flushing.
            Work<?> work = builder.processPage(page);
            while (!work.process()) {
                context.waitForMemory();
            }
        }
        finally {
            pendingPageBytes = 0;
        }
    }

    private boolean updateMemory()
    {
        storage.set(addExact(builder.getEstimatedSizeInBytes(), pendingPageBytes));
        // A partial can finish the current page and release the old hash table
        // before waiting. A final resumes the same work after a growth wait.
        return partial || !context.isWaitingForMemory();
    }

    @Override
    public void finish(OperatorOutput output)
    {
        if (builder != null) {
            flush(output);
        }
    }

    private boolean flush(OperatorOutput output)
    {
        try {
            var pages = builder.buildResult();
            updateMemory();
            context.waitForMemory();
            while (true) {
                context.checkpoint();
                if (!pages.hasNext()) {
                    return true;
                }
                Page page = pages.next();
                // Draining a group releases rows and can grow the result buffers.
                updateMemory();
                if (!context.emitOwned(output, page)) {
                    return false;
                }
            }
        }
        finally {
            releaseBuilder();
        }
    }

    private void releaseBuilder()
    {
        builder = null;
        pendingPageBytes = 0;
        storage.release();
    }

    @Override
    public void close()
    {
        builder = null;
        pendingPageBytes = 0;
        memory.close();
    }
}
