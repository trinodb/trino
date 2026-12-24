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
package io.trino.operator.aggregation.builder;

import com.google.common.collect.ImmutableList;
import com.google.common.primitives.Ints;
import com.google.common.util.concurrent.ListenableFuture;
import io.airlift.units.DataSize;
import io.trino.Session;
import io.trino.array.IntBigArray;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.AggregationMetrics;
import io.trino.operator.FlatHashStrategyCompiler;
import io.trino.operator.GroupByHash;
import io.trino.operator.MeasuredGroupByHashWork;
import io.trino.operator.OperatorContext;
import io.trino.operator.TransformWork;
import io.trino.operator.UpdateMemory;
import io.trino.operator.Work;
import io.trino.operator.WorkProcessor;
import io.trino.operator.WorkProcessor.ProcessState;
import io.trino.operator.aggregation.Aggregator;
import io.trino.operator.aggregation.AggregatorFactory;
import io.trino.operator.aggregation.GroupedAggregator;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.type.Type;
import io.trino.sql.planner.plan.AggregationNode.Step;
import it.unimi.dsi.fastutil.ints.AbstractIntIterator;
import it.unimi.dsi.fastutil.ints.IntIterator;
import it.unimi.dsi.fastutil.ints.IntIterators;
import jakarta.annotation.Nullable;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.function.LongToIntFunction;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkElementIndex;
import static io.airlift.slice.SizeOf.sizeOfByteArray;
import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static io.trino.operator.GroupByHash.createGroupByHash;
import static io.trino.spi.type.BigintType.BIGINT;
import static java.util.Objects.requireNonNull;

public class InMemoryHashAggregationBuilder
        implements HashAggregationBuilder
{
    private final int[] groupByChannels;
    private final GroupByHash groupByHash;
    private final List<Type> groupByOutputTypes;
    private final List<GroupedAggregator> groupedAggregators;
    private final boolean partial;
    private final OptionalLong maxPartialMemory;
    private final UpdateMemory updateMemory;
    @Nullable
    private final LocalMemoryContext compactionMemory;
    private final AggregationMetrics aggregationMetrics;

    private boolean full;

    public InMemoryHashAggregationBuilder(
            List<AggregatorFactory> aggregatorFactories,
            Step step,
            int expectedGroups,
            List<Type> groupByTypes,
            List<Integer> groupByChannels,
            boolean spillable,
            OperatorContext operatorContext,
            Optional<DataSize> maxPartialMemory,
            FlatHashStrategyCompiler hashStrategyCompiler,
            UpdateMemory updateMemory,
            AggregationMetrics aggregationMetrics)
    {
        this(aggregatorFactories,
                step,
                expectedGroups,
                groupByTypes,
                groupByChannels,
                spillable,
                operatorContext,
                maxPartialMemory,
                Optional.empty(),
                hashStrategyCompiler,
                updateMemory,
                aggregationMetrics);
    }

    public InMemoryHashAggregationBuilder(
            List<AggregatorFactory> aggregatorFactories,
            Step step,
            int expectedGroups,
            List<Type> groupByTypes,
            List<Integer> groupByChannels,
            boolean spillable,
            OperatorContext operatorContext,
            Optional<DataSize> maxPartialMemory,
            Optional<Integer> unspillIntermediateChannelOffset,
            FlatHashStrategyCompiler hashStrategyCompiler,
            UpdateMemory updateMemory,
            AggregationMetrics aggregationMetrics)
    {
        this(aggregatorFactories,
                step,
                expectedGroups,
                groupByTypes,
                groupByChannels,
                spillable,
                operatorContext.getSession(),
                maxPartialMemory,
                unspillIntermediateChannelOffset,
                hashStrategyCompiler,
                updateMemory,
                aggregationMetrics,
                operatorContext.newLocalUserMemoryContext(InMemoryHashAggregationBuilder.class.getSimpleName()));
    }

    /**
     * A builder without an operator context does not compact its aggregation states between pages.
     */
    public InMemoryHashAggregationBuilder(
            List<AggregatorFactory> aggregatorFactories,
            Step step,
            int expectedGroups,
            List<Type> groupByTypes,
            List<Integer> groupByChannels,
            boolean spillable,
            Session session,
            Optional<DataSize> maxPartialMemory,
            Optional<Integer> unspillIntermediateChannelOffset,
            FlatHashStrategyCompiler hashStrategyCompiler,
            UpdateMemory updateMemory,
            AggregationMetrics aggregationMetrics)
    {
        this(aggregatorFactories,
                step,
                expectedGroups,
                groupByTypes,
                groupByChannels,
                spillable,
                session,
                maxPartialMemory,
                unspillIntermediateChannelOffset,
                hashStrategyCompiler,
                updateMemory,
                aggregationMetrics,
                null);
    }

    private InMemoryHashAggregationBuilder(
            List<AggregatorFactory> aggregatorFactories,
            Step step,
            int expectedGroups,
            List<Type> groupByTypes,
            List<Integer> groupByChannels,
            boolean spillable,
            Session session,
            Optional<DataSize> maxPartialMemory,
            Optional<Integer> unspillIntermediateChannelOffset,
            FlatHashStrategyCompiler hashStrategyCompiler,
            UpdateMemory updateMemory,
            AggregationMetrics aggregationMetrics,
            @Nullable LocalMemoryContext compactionMemory)
    {
        this.groupByOutputTypes = ImmutableList.copyOf(groupByTypes);
        this.groupByChannels = Ints.toArray(groupByChannels);

        this.groupByHash = createGroupByHash(
                session,
                groupByTypes,
                spillable,
                expectedGroups,
                hashStrategyCompiler,
                updateMemory);
        this.partial = step.isOutputPartial();
        this.maxPartialMemory = maxPartialMemory.map(dataSize -> OptionalLong.of(dataSize.toBytes())).orElseGet(OptionalLong::empty);
        this.updateMemory = requireNonNull(updateMemory, "updateMemory is null");

        // wrapper each function with an aggregator
        requireNonNull(aggregatorFactories, "aggregatorFactories is null");
        ImmutableList.Builder<GroupedAggregator> builder = ImmutableList.builderWithExpectedSize(aggregatorFactories.size());
        for (int i = 0; i < aggregatorFactories.size(); i++) {
            AggregatorFactory accumulatorFactory = aggregatorFactories.get(i);
            if (unspillIntermediateChannelOffset.isPresent()) {
                builder.add(accumulatorFactory.createUnspillGroupedAggregator(step, unspillIntermediateChannelOffset.get() + i, aggregationMetrics));
            }
            else {
                builder.add(accumulatorFactory.createGroupedAggregator(aggregationMetrics));
            }
        }
        groupedAggregators = builder.build();
        this.aggregationMetrics = requireNonNull(aggregationMetrics, "aggregationMetrics is null");
        this.compactionMemory = compactionMemory;
    }

    @Override
    public void close()
    {
        if (compactionMemory != null) {
            compactionMemory.close();
        }
    }

    @Override
    public Work<?> processPage(Page page)
    {
        if (groupedAggregators.isEmpty()) {
            return new MeasuredGroupByHashWork<>(groupByHash.addPage(page.getColumns(groupByChannels)), aggregationMetrics);
        }

        if (compactionMemory != null) {
            // The previous page's state is still charged while each aggregation reserves its temporary space.
            for (GroupedAggregator aggregator : groupedAggregators) {
                aggregator.compactIfNecessary(compactionMemory);
            }
        }

        return new TransformWork<>(
                new MeasuredGroupByHashWork<>(groupByHash.getGroupIds(page.getColumns(groupByChannels)), aggregationMetrics),
                groupByIdBlock -> {
                    int groupCount = groupByHash.getGroupCount();
                    for (GroupedAggregator groupedAggregator : groupedAggregators) {
                        groupedAggregator.processPage(groupCount, groupByIdBlock, page);
                    }
                    // we do not need any output from TransformWork for this case
                    return null;
                });
    }

    @Override
    public void updateMemory()
    {
        updateMemory.update();
    }

    @Override
    public boolean isFull()
    {
        return full;
    }

    @Override
    public ListenableFuture<Void> startMemoryRevoke()
    {
        throw new UnsupportedOperationException("startMemoryRevoke not supported for InMemoryHashAggregationBuilder");
    }

    @Override
    public void finishMemoryRevoke()
    {
        throw new UnsupportedOperationException("finishMemoryRevoke not supported for InMemoryHashAggregationBuilder");
    }

    public long getSizeInMemory()
    {
        long sizeInMemory = groupByHash.getEstimatedSize();
        for (GroupedAggregator groupedAggregator : groupedAggregators) {
            sizeInMemory += groupedAggregator.getEstimatedSize();
        }

        // a flush does not free the dictionary look-back, since the next page with that dictionary rebuilds it
        updateIsFull(sizeInMemory - groupByHash.getDictionaryLookBackSizeInBytes());
        return sizeInMemory;
    }

    private void updateIsFull(long sizeInMemory)
    {
        if (!partial || maxPartialMemory.isEmpty()) {
            return;
        }

        full = sizeInMemory > maxPartialMemory.orElseThrow();
    }

    /**
     * building hash sorted results requires memory for sorting group IDs.
     * This method returns size of that memory requirement.
     */
    public long getGroupIdsSortingSize()
    {
        return getGroupCount() * Integer.BYTES;
    }

    /**
     * Bucketed spill orders group IDs into buckets in two O(N) counting-sort
     * passes using a byte bucket tag and int group-ID array (~5 B/group).
     */
    public long getGroupIdsBucketingSize()
    {
        int groupCount = groupByHash.getGroupCount();
        return sizeOfByteArray(groupCount) + sizeOfIntArray(groupCount);
    }

    public void setSpillOutput()
    {
        for (GroupedAggregator groupedAggregator : groupedAggregators) {
            groupedAggregator.setSpillOutput();
        }
    }

    public int getKeyChannels()
    {
        return groupByChannels.length;
    }

    public long getGroupCount()
    {
        return groupByHash.getGroupCount();
    }

    @Override
    public WorkProcessor<Page> buildResult()
    {
        return buildResult(false);
    }

    public WorkProcessor<Page> buildResultWithSizedBigintTail()
    {
        return buildResult(true);
    }

    private WorkProcessor<Page> buildResult(boolean sizeBigintTail)
    {
        groupByHash.startReleasingOutput();
        for (GroupedAggregator groupedAggregator : groupedAggregators) {
            groupedAggregator.prepareFinal(updateMemory);
        }
        // Always update the current memory usage after calling GroupedAggregator#prepareFinal(), since it can increase
        // memory consumption significantly in some situations. This also captures any memory usage reduction the
        // groupByHash may have initiated for releasing output
        updateMemory();
        // Only incrementally release memory while producing output for final aggregations, since partial aggregations
        // have a fixed memory limit and can be expected to fully flush and release their output quickly
        boolean releaseMemoryOnOutput = !partial;
        IntIterator groupIds = consecutiveGroupIds();
        List<Type> types = buildTypes();
        if (sizeBigintTail && types.stream().allMatch(BIGINT::equals)) {
            return WorkProcessor.create(new WorkProcessor.Process<>()
            {
                private PageBuilder pageBuilder = new PageBuilder(types);
                private int remaining = groupByHash.getGroupCount();

                @Override
                public ProcessState<Page> process()
                {
                    if (remaining == 0) {
                        return ProcessState.finished();
                    }
                    // BIGINT charges the same number of bytes even for nulls. A shorter
                    // remainder therefore fits on the last page without changing any split.
                    if (remaining < pageBuilder.getPositionCount()) {
                        pageBuilder = new PageBuilder(remaining, types);
                    }
                    Page page = buildPage(groupIds, pageBuilder, false, releaseMemoryOnOutput);
                    remaining -= page.getPositionCount();
                    return ProcessState.ofResult(page);
                }
            });
        }
        return buildResult(groupIds, new PageBuilder(types), false, releaseMemoryOnOutput);
    }

    public WorkProcessor<Page> buildSpillResult()
    {
        return buildResult(hashSortedGroupIds(), new PageBuilder(buildSpillTypes()), true, false);
    }

    /**
     * Partition group IDs into {@code bucketCount} buckets in two O(N) counting-sort
     * passes using {@code bucketSelector} over each group's raw hash, so callers can
     * emit each bucket's pages contiguously into one run.
     */
    public BucketedSpillResult buildBucketedSpillResult(int bucketCount, LongToIntFunction bucketSelector)
    {
        checkArgument(bucketCount > 0 && bucketCount <= Byte.MAX_VALUE, "bucketCount out of range: %s", bucketCount);
        requireNonNull(bucketSelector, "bucketSelector is null");

        int groupCount = groupByHash.getGroupCount();
        byte[] buckets = new byte[groupCount];
        int[] offsets = new int[bucketCount + 1];
        boolean[] bucketAllSameHash = new boolean[bucketCount];
        long[] bucketSingleHash = new long[bucketCount];
        for (int groupId = 0; groupId < groupCount; groupId++) {
            long rawHash = groupByHash.getRawHash(groupId);
            int bucket = bucketSelector.applyAsInt(rawHash);
            checkElementIndex(bucket, bucketCount, "bucket");
            buckets[groupId] = (byte) bucket;
            int count = offsets[bucket + 1]++;
            if (count == 0) {
                bucketAllSameHash[bucket] = true;
                bucketSingleHash[bucket] = rawHash;
            }
            else if (bucketAllSameHash[bucket] && bucketSingleHash[bucket] != rawHash) {
                bucketAllSameHash[bucket] = false;
            }
        }
        for (int bucket = 1; bucket < offsets.length; bucket++) {
            offsets[bucket] += offsets[bucket - 1];
        }
        int[] bucketStarts = offsets.clone();
        int[] order = new int[groupCount];
        for (int groupId = 0; groupId < groupCount; groupId++) {
            order[offsets[buckets[groupId]]++] = groupId;
        }
        return new BucketedSpillResult(bucketCount, bucketStarts, order, bucketAllSameHash, bucketSingleHash);
    }

    public final class BucketedSpillResult
    {
        private final int bucketCount;
        private final int[] bucketStarts;
        private final int[] order;
        private final boolean[] bucketAllSameHash;
        private final long[] bucketSingleHash;
        private final PageBuilder pageBuilder;

        private BucketedSpillResult(
                int bucketCount,
                int[] bucketStarts,
                int[] order,
                boolean[] bucketAllSameHash,
                long[] bucketSingleHash)
        {
            this.bucketCount = bucketCount;
            this.bucketStarts = bucketStarts;
            this.order = order;
            this.bucketAllSameHash = bucketAllSameHash;
            this.bucketSingleHash = bucketSingleHash;
            this.pageBuilder = new PageBuilder(buildSpillTypes());
        }

        public int bucketRowCount(int bucket)
        {
            checkElementIndex(bucket, bucketCount, "bucket");
            return bucketStarts[bucket + 1] - bucketStarts[bucket];
        }

        public boolean isBucketAllSameHash(int bucket)
        {
            checkElementIndex(bucket, bucketCount, "bucket");
            return bucketAllSameHash[bucket];
        }

        public long bucketSingleHash(int bucket)
        {
            checkElementIndex(bucket, bucketCount, "bucket");
            return bucketSingleHash[bucket];
        }

        public WorkProcessor<Page> bucketPages(int bucket)
        {
            checkElementIndex(bucket, bucketCount, "bucket");
            int start = bucketStarts[bucket];
            int end = bucketStarts[bucket + 1];
            IntIterator groupIds = new AbstractIntIterator()
            {
                private int index = start;

                @Override
                public boolean hasNext()
                {
                    return index < end;
                }

                @Override
                public int nextInt()
                {
                    return order[index++];
                }
            };
            return buildResult(groupIds, pageBuilder, true, false);
        }
    }

    public List<Type> buildSpillTypes()
    {
        ArrayList<Type> types = new ArrayList<>(groupByOutputTypes);
        for (GroupedAggregator groupedAggregator : groupedAggregators) {
            types.add(groupedAggregator.getSpillType());
        }
        // raw hash
        types.add(BIGINT);
        return types;
    }

    public int getCapacity()
    {
        return groupByHash.getCapacity();
    }

    private WorkProcessor<Page> buildResult(IntIterator groupIds, PageBuilder pageBuilder, boolean appendRawHash, boolean releaseMemoryOnOutput)
    {
        return WorkProcessor.create(() -> {
            if (!groupIds.hasNext()) {
                return ProcessState.finished();
            }
            return ProcessState.ofResult(buildPage(groupIds, pageBuilder, appendRawHash, releaseMemoryOnOutput));
        });
    }

    private Page buildPage(IntIterator groupIds, PageBuilder pageBuilder, boolean appendRawHash, boolean releaseMemoryOnOutput)
    {
        int rawHashIndex = groupByChannels.length + groupedAggregators.size();
        pageBuilder.reset();

        while (!pageBuilder.isFull() && groupIds.hasNext()) {
            int groupId = groupIds.nextInt();

            groupByHash.appendValuesTo(groupId, pageBuilder);

            pageBuilder.declarePosition();
            for (int i = 0; i < groupedAggregators.size(); i++) {
                GroupedAggregator groupedAggregator = groupedAggregators.get(i);
                BlockBuilder output = pageBuilder.getBlockBuilder(groupByChannels.length + i);
                groupedAggregator.evaluate(groupId, output);
            }

            if (appendRawHash) {
                BIGINT.writeLong(pageBuilder.getBlockBuilder(rawHashIndex), groupByHash.getRawHash(groupId));
            }
        }

        // Update memory usage after producing each page of output
        if (releaseMemoryOnOutput) {
            updateMemory();
        }

        return pageBuilder.build();
    }

    public List<Type> buildTypes()
    {
        ArrayList<Type> types = new ArrayList<>(groupByOutputTypes);
        for (GroupedAggregator groupedAggregator : groupedAggregators) {
            types.add(groupedAggregator.getType());
        }
        return types;
    }

    private IntIterator consecutiveGroupIds()
    {
        return IntIterators.fromTo(0, groupByHash.getGroupCount());
    }

    private IntIterator hashSortedGroupIds()
    {
        IntBigArray groupIds = new IntBigArray();
        groupIds.ensureCapacity(groupByHash.getGroupCount());
        for (int i = 0; i < groupByHash.getGroupCount(); i++) {
            groupIds.set(i, i);
        }

        groupIds.sort(0, groupByHash.getGroupCount(), (leftGroupId, rightGroupId) ->
                Long.compare(groupByHash.getRawHash(leftGroupId), groupByHash.getRawHash(rightGroupId)));

        return new AbstractIntIterator()
        {
            private final int totalPositions = groupByHash.getGroupCount();
            private int position;

            @Override
            public boolean hasNext()
            {
                return position < totalPositions;
            }

            @Override
            public int nextInt()
            {
                return groupIds.get(position++);
            }
        };
    }

    /**
     * Builds the output of a global aggregation that received no input: one row per global
     * grouping set. Every group-by channel is null except {@code groupIdChannel}, which must be
     * present when there are group-by types and holds the grouping set's ID. With no global
     * grouping sets, returns an empty page.
     */
    public static Page buildGlobalAggregationOutput(
            List<Type> groupByTypes,
            List<Integer> globalAggregationGroupIds,
            OptionalInt groupIdChannel,
            List<AggregatorFactory> aggregatorFactories,
            AggregationMetrics aggregationMetrics)
    {
        // global aggregation output page will only be constructed once,
        // so a new PageBuilder is constructed (instead of using PageBuilder.reset)
        PageBuilder output = new PageBuilder(globalAggregationGroupIds.size(), toTypes(groupByTypes, aggregatorFactories));

        for (int groupId : globalAggregationGroupIds) {
            output.declarePosition();
            int channel = 0;

            while (channel < groupByTypes.size()) {
                if (channel == groupIdChannel.orElseThrow()) {
                    BIGINT.writeLong(output.getBlockBuilder(channel), groupId);
                }
                else {
                    output.getBlockBuilder(channel).appendNull();
                }
                channel++;
            }

            for (AggregatorFactory aggregatorFactory : aggregatorFactories) {
                Aggregator aggregator = aggregatorFactory.createAggregator(aggregationMetrics);
                aggregator.prepareFinal(UpdateMemory.NOOP);
                aggregator.evaluate(output.getBlockBuilder(channel));
                channel++;
            }
        }

        return output.build();
    }

    public static List<Type> toTypes(List<? extends Type> groupByType, List<AggregatorFactory> factories)
    {
        ImmutableList.Builder<Type> types = ImmutableList.builderWithExpectedSize(groupByType.size() + factories.size());
        types.addAll(groupByType);
        for (AggregatorFactory factory : factories) {
            types.add(factory.getOutputType());
        }
        return types.build();
    }
}
