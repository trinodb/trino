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
import com.google.common.collect.ImmutableSet;
import com.google.common.primitives.Ints;
import io.airlift.units.DataSize;
import io.trino.execution.v2.memory.DynamicQueryBudget;
import io.trino.execution.v2.memory.MaintenanceHeadroom;
import io.trino.execution.v2.memory.SpillableOwner;
import io.trino.execution.v2.spill.SortedRunMerger;
import io.trino.execution.v2.spill.SpillRunHandle;
import io.trino.execution.v2.spill.SpillRunMetrics;
import io.trino.execution.v2.spill.SpillRunReader;
import io.trino.execution.v2.spill.SpillRunWriter;
import io.trino.execution.v2.spill.SpillStorage;
import io.trino.memory.context.CoarseGrainLocalMemoryContext;
import io.trino.operator.AggregationMetrics;
import io.trino.operator.FlatHashStrategyCompiler;
import io.trino.operator.UpdateMemory;
import io.trino.operator.Work;
import io.trino.operator.WorkProcessor;
import io.trino.operator.aggregation.AggregatorFactory;
import io.trino.operator.aggregation.GroupedAggregator;
import io.trino.operator.aggregation.builder.InMemoryHashAggregationBuilder;
import io.trino.operator.aggregation.builder.InMemoryHashAggregationBuilder.BucketedSpillResult;
import io.trino.operator.aggregation.partial.PartialAggregationController;
import io.trino.plugin.base.util.UncheckedCloser;
import io.trino.spi.Page;
import io.trino.spi.QueryId;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.Type;
import io.trino.sql.planner.plan.AggregationNode.Step;
import io.trino.sql.planner.plan.PlanNodeId;
import jakarta.annotation.Nullable;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import java.util.function.IntUnaryOperator;
import java.util.stream.IntStream;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Verify.verify;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.math.LongMath.saturatedAdd;
import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static io.trino.spi.block.PageBuilderStatus.DEFAULT_MAX_PAGE_SIZE_IN_BYTES;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.util.MoreLists.mappedCopy;
import static java.util.Objects.requireNonNull;

public final class HashAggregationOperator
        implements Operator, UpdateMemory
{
    private static final int SPILL_BUCKET_BITS = 4;
    private static final int SPILL_BUCKET_COUNT = 1 << SPILL_BUCKET_BITS;
    private static final int MAX_BUCKET_LEVEL = (Long.SIZE / SPILL_BUCKET_BITS) - 1;

    private static final long MEMORY_GRANULARITY = CoarseGrainLocalMemoryContext.DEFAULT_GRANULARITY;
    private static final long MAX_HELD_GROUP_IDS_BYTES = MEMORY_GRANULARITY;
    private static final long MIN_WRITER_BUFFER_BYTES = 64 * 1024;
    private static final long PREFERRED_WRITER_BUFFER_BYTES = 1024 * 1024;
    private static final long MIN_READER_BUFFER_BYTES = 8 * 1024;
    private static final long MAX_READER_BUFFER_BYTES = 512 * 1024;
    private static final long MIN_DECODED_PAGE_BYTES = 64 * 1024;
    private static final long SINGLE_READER_OVERHEAD_BYTES = MAX_READER_BUFFER_BYTES + DEFAULT_MAX_PAGE_SIZE_IN_BYTES;
    private static final long MIN_REAGG_BUILDER_BYTES = 256 * 1024;
    private static final long TIGHT_BUDGET_EXPECTED_GROUPS_THRESHOLD = 16 * 1024 * 1024;
    private static final int POST_SPILL_EXPECTED_GROUPS_CAP = 1024;
    private static final int REAGG_BUILDER_EXPECTED_GROUPS_CAP = 16_384;

    public static OperatorFactory createOperatorFactory(
            int operatorId,
            PlanNodeId planNodeId,
            List<Type> groupByTypes,
            List<Integer> groupByChannels,
            Set<Integer> defaultGroupIds,
            OptionalInt groupIdChannel,
            Step step,
            List<AggregatorFactory> aggregatorFactories,
            int expectedGroups,
            DataSize maxPartialMemory,
            FlatHashStrategyCompiler hashStrategyCompiler)
    {
        return createOperatorFactory(
                operatorId,
                planNodeId,
                groupByTypes,
                groupByChannels,
                defaultGroupIds,
                groupIdChannel,
                step,
                aggregatorFactories,
                expectedGroups,
                maxPartialMemory,
                hashStrategyCompiler,
                null,
                Optional.empty());
    }

    public static OperatorFactory createOperatorFactory(
            int operatorId,
            PlanNodeId planNodeId,
            List<Type> groupByTypes,
            List<Integer> groupByChannels,
            Set<Integer> defaultGroupIds,
            OptionalInt groupIdChannel,
            Step step,
            List<AggregatorFactory> aggregatorFactories,
            int expectedGroups,
            DataSize maxPartialMemory,
            FlatHashStrategyCompiler hashStrategyCompiler,
            @Nullable SpillStorage spillStorage,
            Optional<PartialAggregationController> partialAggregationController)
    {
        return createOperatorFactory(
                operatorId,
                planNodeId,
                groupByTypes,
                groupByChannels,
                defaultGroupIds,
                groupIdChannel,
                step,
                aggregatorFactories,
                expectedGroups,
                maxPartialMemory,
                hashStrategyCompiler,
                spillStorage,
                partialAggregationController,
                false);
    }

    /**
     * The planner binds grouped aggregations for the same step.
     * Accumulators must consume raw values and serialized states synchronously
     * without retaining input blocks or slices (including through combine) unless
     * {@code detachBorrowedInput} is enabled to copy borrowed reader columns first.
     * For SINGLE and FINAL, one driver must receive the entire group.
     * Grouping keys precede the ordinary intermediate or final channels.
     * With no aggregators, the builder emits just the distinct keys.
     * Supply global grouping set IDs only for steps requiring default output.
     * The group ID channel is its index among the output grouping keys.
     */
    public static OperatorFactory createOperatorFactory(
            int operatorId,
            PlanNodeId planNodeId,
            List<Type> groupByTypes,
            List<Integer> groupByChannels,
            Set<Integer> defaultGroupIds,
            OptionalInt groupIdChannel,
            Step step,
            List<AggregatorFactory> aggregatorFactories,
            int expectedGroups,
            DataSize maxPartialMemory,
            FlatHashStrategyCompiler hashStrategyCompiler,
            @Nullable SpillStorage spillStorage,
            Optional<PartialAggregationController> partialAggregationController,
            boolean detachBorrowedInput)
    {
        requireNonNull(step, "step is null");
        checkArgument(!groupByTypes.isEmpty(), "No grouping keys");
        checkArgument(groupByTypes.size() == groupByChannels.size(), "Grouping types and channels do not match");
        checkArgument(expectedGroups > 0, "expectedGroups must be positive");
        requireNonNull(hashStrategyCompiler, "hashStrategyCompiler is null");
        requireNonNull(partialAggregationController, "partialAggregationController is null");

        List<Type> keyTypes = ImmutableList.copyOf(groupByTypes);
        int[] groupByInputChannels = Ints.toArray(groupByChannels);
        // Bind a dense page for the shared builder. Load each key, argument and
        // mask once, without requesting unrelated columns from the batch.
        Map<Integer, Integer> channels = new LinkedHashMap<>();
        IntUnaryOperator remap = channel -> channels.computeIfAbsent(channel, _ -> channels.size());
        List<Integer> keyChannels = mappedCopy(groupByChannels, remap::applyAsInt);
        List<AggregatorFactory> factories = mappedCopy(aggregatorFactories, factory -> factory.mapInputChannels(remap));
        int[] inputs = Ints.toArray(channels.keySet());
        int[] keyDenseChannels = Ints.toArray(keyChannels);
        boolean detach = detachBorrowedInput && !factories.isEmpty();
        boolean partial = step.isOutputPartial();
        checkArgument(partialAggregationController.isEmpty() || partial, "Partial aggregation controller requires partial output");
        PartialAggregationController controller = partialAggregationController.orElse(null);
        long maxPartialMemoryBytes = partial ? maxPartialMemory.toBytes() : 0L;
        Optional<DataSize> limit = partial ? Optional.of(maxPartialMemory) : Optional.empty();
        boolean allSpillable = factories.stream().allMatch(AggregatorFactory::isSpillable);
        List<Integer> mergeKeyChannels = IntStream.range(0, keyTypes.size()).boxed().collect(toImmutableList());
        Function<AggregationMetrics, Page> defaultOutput;
        if (defaultGroupIds.isEmpty()) {
            defaultOutput = null;
        }
        else {
            checkArgument(step.isOutputPartial() || step == Step.SINGLE, "Default groups require partial or single output");
            checkArgument(groupIdChannel.isPresent(), "Missing group ID channel");
            int channel = groupIdChannel.orElseThrow();
            checkArgument(channel >= 0 && channel < keyTypes.size() && keyTypes.get(channel) instanceof BigintType, "Group ID must be a BIGINT grouping key");
            List<Integer> ids = ImmutableList.copyOf(defaultGroupIds);
            defaultOutput = metrics -> InMemoryHashAggregationBuilder.buildGlobalAggregationOutput(keyTypes, ids, groupIdChannel, factories, metrics);
        }
        AtomicInteger activeOperators = new AtomicInteger();
        AtomicLong partialFactoryBytes = new AtomicLong();
        return new OperatorFactory(operatorId, planNodeId, HashAggregationOperator.class.getSimpleName(), context ->
                new HashAggregationOperator(
                        context,
                        inputs,
                        groupByInputChannels,
                        keyDenseChannels,
                        !factories.isEmpty(),
                        detach,
                        partial,
                        step,
                        keyTypes,
                        mergeKeyChannels,
                        factories,
                        expectedGroups,
                        hashStrategyCompiler,
                        allSpillable,
                        spillStorage,
                        controller,
                        maxPartialMemoryBytes,
                        activeOperators,
                        partialFactoryBytes,
                        defaultOutput,
                        (updateMemory, metrics, initialGroups, spillable) -> new InMemoryHashAggregationBuilder(
                                factories,
                                step,
                                initialGroups,
                                keyTypes,
                                keyChannels,
                                spillable,
                                context.session(),
                                limit,
                                Optional.empty(),
                                hashStrategyCompiler,
                                updateMemory,
                                metrics)));
    }

    public static OperatorFactory createOperatorFactory(
            int operatorId,
            PlanNodeId planNodeId,
            List<Type> groupByTypes,
            List<Integer> groupByChannels,
            Step step,
            List<AggregatorFactory> aggregatorFactories,
            int expectedGroups,
            DataSize maxPartialMemory,
            FlatHashStrategyCompiler hashStrategyCompiler)
    {
        return createOperatorFactory(
                operatorId,
                planNodeId,
                groupByTypes,
                groupByChannels,
                ImmutableSet.of(),
                OptionalInt.empty(),
                step,
                aggregatorFactories,
                expectedGroups,
                maxPartialMemory,
                hashStrategyCompiler);
    }

    public static OperatorFactory createOperatorFactory(
            int operatorId,
            PlanNodeId planNodeId,
            List<Type> groupByTypes,
            List<Integer> groupByChannels,
            Step step,
            List<AggregatorFactory> aggregatorFactories,
            int expectedGroups,
            DataSize maxPartialMemory,
            FlatHashStrategyCompiler hashStrategyCompiler,
            @Nullable SpillStorage spillStorage)
    {
        return createOperatorFactory(
                operatorId,
                planNodeId,
                groupByTypes,
                groupByChannels,
                ImmutableSet.of(),
                OptionalInt.empty(),
                step,
                aggregatorFactories,
                expectedGroups,
                maxPartialMemory,
                hashStrategyCompiler,
                spillStorage,
                Optional.empty());
    }

    @FunctionalInterface
    private interface BuilderFactory
    {
        InMemoryHashAggregationBuilder create(UpdateMemory updateMemory, AggregationMetrics metrics, int expectedGroups, boolean spillable);
    }

    private record BucketedRun(
            SpillRunHandle handle,
            long[] bucketOffsets,
            long[] bucketUncompressedBytes,
            long[] bucketRowCounts,
            boolean[] bucketAllSameHash,
            long[] bucketSingleHash)
    {
        long rangeDiskBytes(int startBucket, int endBucketInclusive)
        {
            return bucketOffsets[endBucketInclusive + 1] - bucketOffsets[startBucket];
        }

        long rangeUncompressedBytes(int startBucket, int endBucketInclusive)
        {
            long total = 0;
            for (int bucket = startBucket; bucket <= endBucketInclusive; bucket++) {
                total += bucketUncompressedBytes[bucket];
            }
            return total;
        }
    }

    private enum BatchOutcome
    {
        COMPLETED,
        OVERFLOWED,
        PAUSED,
        STOPPED,
    }

    private final ExecutionContext context;
    private final int[] inputs;
    private final int[] groupByInputChannels;
    private final int[] keyDenseChannels;
    private final boolean needsGroupIds;
    private final boolean detachBorrowedInput;
    private final boolean partial;
    private final Step step;
    private final List<Type> keyTypes;
    private final boolean bigintKey;
    private final List<Integer> mergeKeyChannels;
    private final List<AggregatorFactory> aggregatorFactories;
    private final int expectedGroups;
    private final FlatHashStrategyCompiler hashStrategyCompiler;
    @Nullable
    private final SpillStorage spillStorage;
    @Nullable
    private final PartialAggregationController partialAggregationController;
    private final long maxPartialMemoryBytes;
    private final AtomicInteger activeOperators;
    private final AtomicLong partialFactoryBytes;
    private final BuilderFactory builderFactory;
    private final OperatorMemory memory;
    private final OperatorMemory.Allocation state;
    private final AggregationMetrics metrics = new AggregationMetrics();
    private final SpillRunMetrics spillMetrics = new SpillRunMetrics();
    @Nullable
    private final DynamicQueryBudget budget;
    private final boolean budgetSpillMode;
    private final boolean canSpill;
    private final List<BucketedRun> spilledRuns = new ArrayList<>();
    private final Set<SpillRunHandle> liveRuns = new LinkedHashSet<>();

    @Nullable
    private Function<AggregationMetrics, Page> defaultOutput;
    @Nullable
    private InMemoryHashAggregationBuilder builder;
    @Nullable
    private Iterator<Page> outputPages;
    @Nullable
    private List<Type> spillTypes;
    private boolean spillOrFlushAfterBatch;
    private boolean builderSpillOutputSet;
    // Held across batches on the primary input builder up to one 64 KiB step
    // (cleared on flush, spill, finish, and close) so per-batch reserve/set pairs
    // do not bounce the parent memory context while keeping per-driver over-report
    // under 128 KiB. Larger batches reserve and release their excess scratch within
    // the batch. Finish/recursion re-aggregation builders do not hold this scratch.
    private long groupIdsScratchBytes;
    // Output flush headroom high-water-marked across batches on the primary spillable
    // input builder (cleared on flush, spill, finish, and close) so repeated batches
    // do not reserve and release DEFAULT_MAX_PAGE_SIZE_IN_BYTES on every call.
    private long flushHeadroomBytes;
    // Group-id bytes currently included inside builder.getSizeInMemory() while
    // builder.processPage runs, so update() does not double-charge them during rehash.
    private long inFlightGroupIdsBytes;
    // Detached input copy bytes held for the duration of one general-path processPage call.
    private long inFlightDetachedPageBytes;
    private long trackedPartialBytes;
    private long aggregationInputBytesProcessed;
    private long aggregationInputRowsProcessed;
    // Read by the query budget on any thread; maintained on the driver thread.
    private volatile long reclaimableBytes;
    // A reclaim frees nothing while accumulating a batch, spilling, or draining finish.
    // reclaimableBytes stays non-zero during accumulating so peer drivers hitting the cap
    // signal this driver and wait rather than failing while processPage runs; the pending
    // reclaim is serviced at the checkpoint immediately after accumulating completes.
    private boolean accumulating;
    private boolean spilling;
    private boolean finishing;
    private boolean closed;

    @Nullable
    private InMemoryHashAggregationBuilder activeReAggBuilder;
    @Nullable
    private Iterator<Page> activeReAggOutputPages;
    private long activeReaderOverheadBytes;
    private boolean reAggOverflowAfterSlice;

    private HashAggregationOperator(
            ExecutionContext context,
            int[] inputs,
            int[] groupByInputChannels,
            int[] keyDenseChannels,
            boolean needsGroupIds,
            boolean detachBorrowedInput,
            boolean partial,
            Step step,
            List<Type> keyTypes,
            List<Integer> mergeKeyChannels,
            List<AggregatorFactory> aggregatorFactories,
            int expectedGroups,
            FlatHashStrategyCompiler hashStrategyCompiler,
            boolean allSpillable,
            @Nullable SpillStorage spillStorage,
            @Nullable PartialAggregationController partialAggregationController,
            long maxPartialMemoryBytes,
            AtomicInteger activeOperators,
            AtomicLong partialFactoryBytes,
            @Nullable Function<AggregationMetrics, Page> defaultOutput,
            BuilderFactory builderFactory)
    {
        this.context = context;
        this.inputs = inputs;
        this.groupByInputChannels = groupByInputChannels;
        this.keyDenseChannels = keyDenseChannels;
        this.needsGroupIds = needsGroupIds;
        this.detachBorrowedInput = detachBorrowedInput;
        this.partial = partial;
        this.step = step;
        this.keyTypes = keyTypes;
        this.bigintKey = keyTypes.size() == 1 && keyTypes.getFirst().equals(BIGINT);
        this.mergeKeyChannels = mergeKeyChannels;
        this.aggregatorFactories = aggregatorFactories;
        this.expectedGroups = expectedGroups;
        this.hashStrategyCompiler = hashStrategyCompiler;
        this.spillStorage = spillStorage;
        this.partialAggregationController = partialAggregationController;
        this.maxPartialMemoryBytes = maxPartialMemoryBytes;
        this.activeOperators = activeOperators;
        this.partialFactoryBytes = partialFactoryBytes;
        this.defaultOutput = defaultOutput;
        this.builderFactory = builderFactory;
        memory = OperatorMemory.create(context);
        state = memory.allocateCoarse(HashAggregationOperator.class.getSimpleName(), MEMORY_GRANULARITY);
        budget = context.dynamicQueryBudget().orElse(null);
        budgetSpillMode = !context.spillRuntime().failAtBudget();
        // Spill only when a headroom ticket can fund a merge pass (SortedRunMerger.MIN_PASS_BYTES,
        // about 5 MiB); with a smaller ticket the operator does not spill.
        canSpill = !partial
                && budgetSpillMode
                && allSpillable
                && spillStorage != null
                && memory.maxHeadroomTicketBytes() >= SortedRunMerger.MIN_PASS_BYTES;
        if (canSpill) {
            memory.registerOwner(new SpillableOwner()
            {
                @Override
                public long reclaimableBytes()
                {
                    return reclaimableBytes;
                }

                @Override
                public long reclaim(long targetBytes)
                {
                    if (accumulating || spilling || finishing || builder == null || builder.getGroupCount() == 0) {
                        return 0;
                    }
                    return spillCurrentBuilder(true);
                }
            });
        }
        activeOperators.incrementAndGet();
    }

    @Override
    public long inputDemand(long downstream)
    {
        return Long.MAX_VALUE;
    }

    @Override
    public boolean process(Batch input, OperatorOutput output)
    {
        if (input.positionCount() == 0) {
            return true;
        }
        if (builder == null && isPartialAggregationDisabled()) {
            return bypassBatch(input, output);
        }
        if (canSpill || (partial && budgetSpillMode)) {
            return processSpillable(input, output);
        }
        if (builder == null) {
            // A flush can drop the builder before finish. Only an entirely
            // empty input produces default groups.
            defaultOutput = null;
            builder = builderFactory.create(this, metrics, expectedGroups, false);
            state.reserve(builder.getSizeInMemory());
        }

        accumulate(input);
        // Accumulator and variable-width key growth are measured after the batch.
        // Keep the group-id scratch high-water mark charged across batches until
        // flush, spill, or finish releases it so per-batch reserve/set pairs do not bounce.
        state.set(saturatedAdd(builder.getSizeInMemory(), groupIdsScratchBytes));
        context.waitForMemory();
        return !builder.isFull() || flush(output, false);
    }

    private boolean processSpillable(Batch input, OperatorOutput output)
    {
        int positions = input.positionCount();
        if (builder != null && builder.getGroupCount() > 0) {
            long projected = projectedBatchBytes(positions);
            if (partial && exceedsPartialBudgetShare(projected)) {
                if (!flush(output, true)) {
                    return false;
                }
            }
            else {
                if (!state.tryReserve(projected)) {
                    if (partial) {
                        if (!flush(output, true)) {
                            return false;
                        }
                    }
                    else {
                        spillCurrentBuilder(false);
                    }
                }
                else {
                    flushHeadroomBytes = Math.max(flushHeadroomBytes, flushHeadroom());
                    if (canSpill) {
                        updateReclaimable();
                    }
                    else {
                        updatePartialFactoryBytes(state.bytes());
                    }
                }
            }
        }

        if (builder == null && isPartialAggregationDisabled()) {
            return bypassBatch(input, output);
        }

        // Load lazy columns while any resident FINAL/SINGLE builder stays reclaimable
        // in case decoding or detaching columns triggers a memory wait.
        Page page;
        long detachedBytes = 0;
        if (!detachBorrowedInput) {
            page = new Page(positions, input.blocks(inputs));
        }
        else {
            Page stable = input.stablePage();
            if (stable != null) {
                page = stable.getColumns(inputs);
            }
            else {
                Batch.CopiedPage copied = detachBorrowed(input);
                page = copied.page();
                detachedBytes = copied.retainedBytes();
            }
        }

        if (builder == null) {
            // A flush or spill can drop the builder before finish. Only an
            // entirely empty input produces default groups.
            defaultOutput = null;
            // Match stock SpillableHashAggregationBuilder: cache hashes on spillable builders
            // from the first table so spilling avoids key re-hashing while bucketing runs.
            // Non-spillable and PARTIAL builders pass false and keep exact stock memory.
            builder = builderFactory.create(this, metrics, initialGroupCount(), canSpill);
            state.reserve(saturatedAdd(builder.getSizeInMemory(), detachedBytes));
            updatePartialFactoryBytes(state.bytes());
        }

        accumulating = true;
        spillOrFlushAfterBatch = false;
        inFlightDetachedPageBytes = detachedBytes;
        try {
            long batchGroupIdsBytes = needsGroupIds ? sizeOfIntArray(positions) : 0;
            if (needsGroupIds) {
                groupIdsScratchBytes = Math.max(groupIdsScratchBytes, Math.min(batchGroupIdsBytes, MAX_HELD_GROUP_IDS_BYTES));
                long target = saturatedAdd(saturatedAdd(builder.getSizeInMemory(), Math.max(groupIdsScratchBytes, batchGroupIdsBytes)), Math.max(flushHeadroomBytes, detachedBytes));
                if (!state.tryReserve(target)) {
                    spillOrFlushAfterBatch = true;
                }
                else {
                    updatePartialFactoryBytes(state.bytes());
                }
            }

            // Only the hash algorithm yields. Its rehash estimate includes the
            // in-flight group ids. Resume the same work before returning the input.
            inFlightGroupIdsBytes = batchGroupIdsBytes;
            Work<?> work = builder.processPage(page);
            while (!work.process()) {
                context.waitForMemory();
            }
            if (partialAggregationController != null) {
                aggregationInputBytesProcessed += page.getSizeInBytes();
                aggregationInputRowsProcessed += page.getPositionCount();
            }
        }
        finally {
            inFlightGroupIdsBytes = 0;
            inFlightDetachedPageBytes = 0;
            accumulating = false;
        }

        long liveBytes = liveBuilderAndScratchBytes();
        long measured = saturatedAdd(liveBytes, flushHeadroomBytes);
        boolean budgetHit = spillOrFlushAfterBatch || !tryReserveOrShrink(measured);
        updatePartialFactoryBytes(state.bytes());
        spillOrFlushAfterBatch = false;
        if (partial) {
            if (budgetHit || exceedsPartialBudgetShare(liveBytes)) {
                return flush(output, true);
            }
            return !builder.isFull() || flush(output, false);
        }
        if (budgetHit) {
            spillCurrentBuilder(false);
        }
        else {
            updateReclaimable();
            context.checkpoint();
        }
        return true;
    }

    private boolean exceedsPartialBudgetShare(long projectedBytes)
    {
        long queryBudget = availableQueryBudgetBytes();
        if (queryBudget == Long.MAX_VALUE) {
            return false;
        }
        if (context.spillRuntime().isPaused()) {
            return true;
        }
        if (budget == null) {
            return false;
        }
        long used = budget.usedBytes();
        long growth = Math.max(0L, projectedBytes - state.bytes());
        if (saturatedAdd(used, growth) < queryBudget / 2) {
            return false;
        }
        // Never flush a partial table smaller than one downstream output page (1 MiB,
        // matching PagePartitioner's per-partition buffer) while the query still has at
        // least that much remaining budget, because flushing tiny builders grows memory
        // in downstream partitioners and output buffers.
        long floor = Math.min(DEFAULT_MAX_PAGE_SIZE_IN_BYTES, Math.max(0L, queryBudget - used));
        if (projectedBytes < floor) {
            return false;
        }
        // Evaluate pressure live with no permanent latch. Leave 25% safety headroom above
        // non-PARTIAL query usage (scans, exchanges, sinks, and FINAL operators) while
        // capping total PARTIAL memory per factory at 3/8 of the query budget (limiting
        // cold-start overshoot before downstream exchanges fill), then divide the available
        // PARTIAL budget across active drivers of this factory. Comparing both the per-driver
        // share and the factory total bounds concurrent rehashes and early-ramp overshoot.
        long factoryBytes = partialFactoryBytes.get();
        long otherBytes = Math.max(0L, used - factoryBytes);
        long headroom = queryBudget / 4;
        long factoryBudget = Math.min((queryBudget / 8) * 3, Math.max(0L, queryBudget - headroom - otherBytes));
        long share = factoryBudget / Math.max(1, activeOperators.get());
        return projectedBytes >= share || saturatedAdd(factoryBytes, growth) >= factoryBudget;
    }

    private void updatePartialFactoryBytes(long currentBytes)
    {
        if (!partial) {
            return;
        }
        long delta = currentBytes - trackedPartialBytes;
        if (delta != 0) {
            partialFactoryBytes.addAndGet(delta);
            trackedPartialBytes = currentBytes;
        }
    }

    private int initialGroupCount()
    {
        if (!spilledRuns.isEmpty() || availableQueryBudgetBytes() < TIGHT_BUDGET_EXPECTED_GROUPS_THRESHOLD) {
            return Math.min(expectedGroups, POST_SPILL_EXPECTED_GROUPS_CAP);
        }
        return expectedGroups;
    }

    private void updateReclaimable()
    {
        if (!canSpill) {
            return;
        }
        reclaimableBytes = (!spilling && !finishing && builder != null && builder.getGroupCount() > 0)
                ? state.bytes()
                : 0;
    }

    private long flushHeadroom()
    {
        return (!partial || detachBorrowedInput) ? DEFAULT_MAX_PAGE_SIZE_IN_BYTES : 0;
    }

    private long projectedBatchBytes(int positions)
    {
        long current = builder.getSizeInMemory();
        long groupIdsBytes = needsGroupIds ? Math.max(groupIdsScratchBytes, sizeOfIntArray(positions)) : 0;
        long rehashHeadroom = rehashHeadroomBytes(builder, positions);
        return saturatedAdd(saturatedAdd(current, groupIdsBytes), saturatedAdd(rehashHeadroom, flushHeadroom()));
    }

    private long rehashHeadroomBytes(InMemoryHashAggregationBuilder target, int positions)
    {
        // BigintGroupByHash rehashes at 3/4 fill (values + groupIds + valuesByGroupId);
        // FlatHash rehashes at 15/16 fill (control + groupIdsByHash).
        int fillShift = bigintKey ? 2 : 4;
        long capacity = target.getCapacity();
        long requiredGroups = (long) target.getGroupCount() + positions;
        if (requiredGroups < capacity - (capacity >> fillShift)) {
            return 0;
        }
        long next = capacity << 1;
        while (next - (next >> fillShift) <= requiredGroups) {
            next <<= 1;
        }
        return bigintKey ? next * 12 + (next - (next >> 2)) * 8 : next * 5;
    }

    private boolean tryReserveOrShrink(long bytes)
    {
        if (bytes <= state.bytes()) {
            state.set(bytes);
            return true;
        }
        return state.tryReserve(bytes);
    }

    private long liveBuilderAndScratchBytes()
    {
        return builder == null ? 0 : saturatedAdd(builder.getSizeInMemory(), groupIdsScratchBytes);
    }

    private Batch.CopiedPage detachBorrowed(Batch input)
    {
        return input.project(inputs).retainFinal(bytes -> {
            long target = saturatedAdd(liveBuilderAndScratchBytes(), Math.max(flushHeadroomBytes, bytes));
            state.setAndWait(target);
            long afterWait = saturatedAdd(liveBuilderAndScratchBytes(), Math.max(flushHeadroomBytes, bytes));
            if (state.bytes() < afterWait) {
                state.setAndWait(afterWait);
            }
            updatePartialFactoryBytes(state.bytes());
        });
    }

    // Completed hash work still references the group ids. Let it go out of
    // scope before dropping their charge and potentially waiting in a flush.
    private void accumulate(Batch input)
    {
        int positions = input.positionCount();
        Page page;
        long detachedBytes = 0;
        if (!detachBorrowedInput) {
            page = new Page(positions, input.blocks(inputs));
        }
        else {
            Page stable = input.stablePage();
            if (stable != null) {
                page = stable.getColumns(inputs);
            }
            else {
                Batch.CopiedPage copied = detachBorrowed(input);
                page = copied.page();
                detachedBytes = copied.retainedBytes();
            }
        }
        long batchGroupIdsBytes = needsGroupIds ? sizeOfIntArray(positions) : 0;
        if (needsGroupIds) {
            groupIdsScratchBytes = Math.max(groupIdsScratchBytes, Math.min(batchGroupIdsBytes, MAX_HELD_GROUP_IDS_BYTES));
            state.reserve(saturatedAdd(saturatedAdd(builder.getSizeInMemory(), Math.max(groupIdsScratchBytes, batchGroupIdsBytes)), detachedBytes));
        }

        // Only the hash algorithm yields. Its rehash estimate includes the
        // in-flight group ids. Resume the same work before returning the input.
        inFlightGroupIdsBytes = batchGroupIdsBytes;
        inFlightDetachedPageBytes = detachedBytes;
        try {
            Work<?> work = builder.processPage(page);
            while (!work.process()) {
                context.waitForMemory();
            }
            if (partialAggregationController != null) {
                aggregationInputBytesProcessed += page.getSizeInBytes();
                aggregationInputRowsProcessed += page.getPositionCount();
            }
        }
        finally {
            inFlightGroupIdsBytes = 0;
            inFlightDetachedPageBytes = 0;
        }
    }

    private boolean isPartialAggregationDisabled()
    {
        return partialAggregationController != null && partialAggregationController.isPartialAggregationDisabled();
    }

    private boolean bypassBatch(Batch input, OperatorOutput output)
    {
        // Only an entirely empty input produces default global-grouping-set rows.
        defaultOutput = null;
        int positions = input.positionCount();
        Page stable = input.stablePage();
        int keyCount = groupByInputChannels.length;
        int aggCount = aggregatorFactories.size();
        Page densePage;
        boolean detachedBypassCopy = false;
        long inputBytes;
        Block[] aggBlocks = new Block[aggCount];
        long generatedBytes = 0;
        try {
            if (stable != null) {
                densePage = stable.getColumns(inputs);
            }
            else if (detachBorrowedInput && aggCount > 0) {
                detachedBypassCopy = true;
                densePage = input.project(inputs).retainFinal(bytes -> {
                    state.setAndWait(bytes);
                    updatePartialFactoryBytes(state.bytes());
                }).page();
            }
            else {
                densePage = new Page(positions, input.blocks(inputs));
            }
            inputBytes = densePage.getSizeInBytes();
            if (aggCount > 0) {
                int[] groupIds = new int[positions];
                for (int position = 0; position < positions; position++) {
                    groupIds[position] = position;
                }
                for (int i = 0; i < aggCount; i++) {
                    GroupedAggregator aggregator = aggregatorFactories.get(i).createGroupedAggregator(metrics);
                    aggregator.processPage(positions, groupIds, densePage);
                    BlockBuilder outputBuilder = aggregator.getType().createBlockBuilder(null, positions);
                    for (int position = 0; position < positions; position++) {
                        aggregator.evaluate(position, outputBuilder);
                    }
                    Block block = outputBuilder.build();
                    aggBlocks[i] = block;
                    generatedBytes += block.getRetainedSizeInBytes();
                }
            }
        }
        finally {
            if (detachedBypassCopy) {
                state.release();
                updatePartialFactoryBytes(0);
            }
        }

        boolean more;
        if (stable != null || detachedBypassCopy) {
            Block[] outputBlocks = new Block[keyCount + aggCount];
            long keyBytes = 0;
            for (int i = 0; i < keyCount; i++) {
                Block block = stable != null ? stable.getBlock(groupByInputChannels[i]) : densePage.getBlock(keyDenseChannels[i]);
                outputBlocks[i] = block;
                if (detachedBypassCopy) {
                    keyBytes = saturatedAdd(keyBytes, block.getRetainedSizeInBytes());
                }
            }
            System.arraycopy(aggBlocks, 0, outputBlocks, keyCount, aggCount);
            long ownedBytes = saturatedAdd(Page.getInstanceSizeInBytes(outputBlocks.length), saturatedAdd(keyBytes, generatedBytes));
            more = context.emitOwned(output, new Page(positions, outputBlocks), ownedBytes);
        }
        else {
            int[] layout = new int[keyCount + aggCount];
            System.arraycopy(groupByInputChannels, 0, layout, 0, keyCount);
            int appended = input.channelCount();
            Batch result = input;
            for (int i = 0; i < aggCount; i++) {
                result = result.append(Batch.Column.fixed(aggBlocks[i]));
                layout[keyCount + i] = appended++;
            }
            result = result.project(layout);
            if (generatedBytes == 0) {
                context.checkpoint();
                more = output.emitFinal(result);
            }
            else {
                try (var _ = memory.charge(generatedBytes)) {
                    more = output.emitFinal(result);
                }
            }
        }

        metrics.recordInputRowsProcessedWithPartialAggregationDisabled(positions);
        requireNonNull(partialAggregationController, "partialAggregationController is null")
                .onFlush(inputBytes, positions, OptionalLong.empty());
        return more;
    }

    @Override
    public boolean isInputBorrowed()
    {
        return true;
    }

    @Override
    public boolean update()
    {
        // buildResult updates memory during prepareFinal. Once iteration starts,
        // the in-memory builder reports releases inside next(), while the iterator
        // still retains the previous page. Replace the combined charge on return.
        if (outputPages != null) {
            return true;
        }
        long extraScratchBytes = Math.max(0L, groupIdsScratchBytes - inFlightGroupIdsBytes);
        long needed = saturatedAdd(saturatedAdd(builder.getSizeInMemory(), extraScratchBytes), Math.max(flushHeadroomBytes, inFlightDetachedPageBytes));
        if ((canSpill || (partial && budgetSpillMode)) && !finishing) {
            if (!tryReserveOrShrink(needed)) {
                spillOrFlushAfterBatch = true;
            }
            updatePartialFactoryBytes(state.bytes());
            return true;
        }
        if (finishing && canSpill && needed < state.bytes()) {
            return !context.isWaitingForMemory();
        }
        state.set(needed);
        // A bounded partial must be able to finish the rehash and release the
        // old index. Wait on the remaining reservation at the batch boundary.
        return partial || !context.isWaitingForMemory();
    }

    @Override
    public void finish(OperatorOutput output)
    {
        groupIdsScratchBytes = 0;
        flushHeadroomBytes = 0;
        if (canSpill && (!spilledRuns.isEmpty() || shouldSpillBeforeFinish())) {
            if (builder != null) {
                if (builder.getGroupCount() > 0) {
                    spillCurrentBuilder(false);
                }
                else {
                    closeBuilder();
                    state.release();
                }
            }
            finishing = true;
            reclaimableBytes = 0;
            finishSpilled(output);
            return;
        }
        finishing = true;
        reclaimableBytes = 0;
        if (builder != null) {
            flush(output, false);
        }
        else if (defaultOutput != null) {
            Page page = defaultOutput.apply(metrics);
            defaultOutput = null;
            context.emitOwned(output, page);
        }
    }

    private boolean shouldSpillBeforeFinish()
    {
        if (!canSpill || builder == null || builder.getGroupCount() == 0) {
            return false;
        }
        if (builderSpillOutputSet || context.spillRuntime().isPaused()) {
            return true;
        }
        long builderBytes = builder.getSizeInMemory();
        // Bound output-page headroom by table size. When the table plus bounded output fits
        // within a single-run reader budget (1.5 MiB), drain in memory even above finalPhaseBudgetShare():
        // spilling would hold reader buffers, a decoded page, a re-agg builder and output,
        // which is no smaller than draining directly.
        long outputReserve = Math.min(2L * DEFAULT_MAX_PAGE_SIZE_IN_BYTES, Math.max(MIN_WRITER_BUFFER_BYTES, builderBytes));
        long required = saturatedAdd(builderBytes, outputReserve);
        if (required <= SINGLE_READER_OVERHEAD_BYTES) {
            return false;
        }
        if (required > finalPhaseBudgetShare()) {
            return true;
        }
        return !state.tryReserve(required);
    }

    private long spillCurrentBuilder(boolean reclaim)
    {
        if (builder == null || builder.getGroupCount() == 0) {
            closeBuilder();
            long freed = state.bytes();
            state.release();
            reclaimableBytes = 0;
            return freed;
        }
        spilling = true;
        try {
            return memory.spill(() -> {
                reclaimableBytes = 0;
                long freed = state.bytes();
                BucketedRun run = spillBuilderToRun(requireNonNull(builder, "builder is null"), 0, true, reclaim, 0L);
                spilledRuns.add(run);
                return freed;
            });
        }
        finally {
            spilling = false;
            updateReclaimable();
        }
    }

    private BucketedRun spillReAggBuilderToRun(int bucketLevel, long postSpillStateBytes)
    {
        InMemoryHashAggregationBuilder source = requireNonNull(activeReAggBuilder, "activeReAggBuilder is null");
        BucketedRun[] created = new BucketedRun[1];
        memory.spill(() -> {
            created[0] = spillBuilderToRun(source, bucketLevel, false, false, postSpillStateBytes);
        });
        return requireNonNull(created[0], "spilled run is null");
    }

    private BucketedRun spillBuilderToRun(
            InMemoryHashAggregationBuilder sourceBuilder,
            int bucketLevel,
            boolean inputSpill,
            boolean reclaim,
            long postSpillStateBytes)
    {
        requireNonNull(spillStorage, "spillStorage is null");
        if (spillTypes == null) {
            spillTypes = ImmutableList.copyOf(sourceBuilder.buildSpillTypes());
        }
        // 5 B/group bucketing scratch is funded by the headroom ticket up to maxHeadroomTicketBytes;
        // any excess above maxHeadroomTicketBytes is an uncharged transient (matching the prior 4 B/group sort scratch).
        long bucketingBytes = sourceBuilder.getGroupIdsBucketingSize();
        long overheadBytes = saturatedAdd(bucketingBytes, DEFAULT_MAX_PAGE_SIZE_IN_BYTES);
        long maxTicket = memory.maxHeadroomTicketBytes();
        long minBytes = Math.min(saturatedAdd(MIN_WRITER_BUFFER_BYTES, overheadBytes), maxTicket);
        long preferredBytes = Math.min(Math.max(minBytes, saturatedAdd(PREFERRED_WRITER_BUFFER_BYTES, overheadBytes)), maxTicket);
        QueryId queryId = context.queryId();

        long startNanos = System.nanoTime();
        BucketedRun run;
        try (MaintenanceHeadroom.Ticket ticket = memory.acquireHeadroom(minBytes, preferredBytes)) {
            long writerBufferBytes = Math.max(MIN_WRITER_BUFFER_BYTES, Math.min(PREFERRED_WRITER_BUFFER_BYTES, ticket.bytes() - overheadBytes));
            long[] bucketOffsets = new long[SPILL_BUCKET_COUNT + 1];
            long[] bucketUncompressedBytes = new long[SPILL_BUCKET_COUNT];
            long[] bucketRowCounts = new long[SPILL_BUCKET_COUNT];
            boolean[] bucketAllSameHash = new boolean[SPILL_BUCKET_COUNT];
            long[] bucketSingleHash = new long[SPILL_BUCKET_COUNT];
            SpillRunHandle handle;
            try (SpillRunWriter writer = spillStorage.createRun(queryId, spillTypes, writerBufferBytes, context)) {
                if (inputSpill) {
                    builderSpillOutputSet = true;
                }
                sourceBuilder.setSpillOutput();
                BucketedSpillResult bucketed = sourceBuilder.buildBucketedSpillResult(
                        SPILL_BUCKET_COUNT,
                        rawHash -> bucketForHash(rawHash, bucketLevel));
                for (int bucket = 0; bucket < SPILL_BUCKET_COUNT; bucket++) {
                    bucketOffsets[bucket] = writer.writtenDiskBytes();
                    bucketRowCounts[bucket] = bucketed.bucketRowCount(bucket);
                    bucketAllSameHash[bucket] = bucketed.isBucketAllSameHash(bucket);
                    bucketSingleHash[bucket] = bucketed.bucketSingleHash(bucket);
                    if (bucketRowCounts[bucket] == 0) {
                        continue;
                    }
                    long uncompressed = 0;
                    WorkProcessor<Page> pages = bucketed.bucketPages(bucket);
                    while (true) {
                        if (!pages.process()) {
                            verify(!pages.isBlocked(), "Spill result processor blocked unexpectedly");
                            context.checkpoint();
                            continue;
                        }
                        if (pages.isFinished()) {
                            break;
                        }
                        Page page = pages.getResult();
                        uncompressed += page.getSizeInBytes();
                        writer.append(page);
                        context.checkpoint();
                    }
                    bucketUncompressedBytes[bucket] = uncompressed;
                }
                bucketOffsets[SPILL_BUCKET_COUNT] = writer.writtenDiskBytes();
                handle = writer.seal();
            }
            verify(bucketOffsets[SPILL_BUCKET_COUNT] == handle.diskBytes(),
                    "Bucket end offset %s does not match run disk bytes %s",
                    bucketOffsets[SPILL_BUCKET_COUNT],
                    handle.diskBytes());
            liveRuns.add(handle);
            run = new BucketedRun(handle, bucketOffsets, bucketUncompressedBytes, bucketRowCounts, bucketAllSameHash, bucketSingleHash);
            if (inputSpill) {
                spillMetrics.recordSpillSince(startNanos, handle);
                if (reclaim) {
                    spillMetrics.recordReclaim(context.control().reclaimPriority());
                }
                closeBuilder();
                state.release();
            }
            else {
                spillMetrics.recordRunWritten(handle);
                closeReAggBuilder();
                // Only shrink state (never grow query memory while holding headroom).
                state.set(Math.min(state.bytes(), postSpillStateBytes));
            }
            context.setLatestMetrics(metrics.getMetrics().mergeWith(spillMetrics.getMetrics()));
        }
        return run;
    }

    private void finishSpilled(OperatorOutput output)
    {
        verify(builder == null, "builder must be spilled or closed before finishSpilled");
        List<BucketedRun> level0Runs = ImmutableList.copyOf(spilledRuns);
        spilledRuns.clear();

        long level0UncompressedBytes = 0;
        for (BucketedRun run : level0Runs) {
            level0UncompressedBytes += run.handle().uncompressedBytes();
        }
        long unspillStartNanos = System.nanoTime();
        try {
            reAggregateLevel(level0Runs, 0, output);
            spillMetrics.recordUnspillSince(unspillStartNanos, level0UncompressedBytes);
            context.setLatestMetrics(metrics.getMetrics().mergeWith(spillMetrics.getMetrics()));
        }
        finally {
            closeReAggBuilder();
            activeReaderOverheadBytes = 0;
            deleteBucketedRuns(level0Runs);
            deleteAllLiveRuns();
            state.release();
        }
    }

    private boolean reAggregateLevel(List<BucketedRun> runs, int level, OperatorOutput output)
    {
        try {
            long[] bucketRows = new long[SPILL_BUCKET_COUNT];
            long[] bucketUncompressed = new long[SPILL_BUCKET_COUNT];
            boolean[] bucketUnsplittable = new boolean[SPILL_BUCKET_COUNT];
            for (int bucket = 0; bucket < SPILL_BUCKET_COUNT; bucket++) {
                boolean allSameHash = true;
                boolean hasHash = false;
                long commonHash = 0;
                for (BucketedRun run : runs) {
                    long rows = run.bucketRowCounts()[bucket];
                    if (rows == 0) {
                        continue;
                    }
                    bucketRows[bucket] += rows;
                    bucketUncompressed[bucket] += run.bucketUncompressedBytes()[bucket];
                    if (!run.bucketAllSameHash()[bucket]) {
                        allSameHash = false;
                    }
                    else if (!hasHash) {
                        hasHash = true;
                        commonHash = run.bucketSingleHash()[bucket];
                    }
                    else if (commonHash != run.bucketSingleHash()[bucket]) {
                        allSameHash = false;
                    }
                }
                bucketUnsplittable[bucket] = level >= MAX_BUCKET_LEVEL || (hasHash && allSameHash);
            }

            int bucket = 0;
            while (bucket < SPILL_BUCKET_COUNT) {
                if (bucketRows[bucket] == 0) {
                    bucket++;
                    continue;
                }
                if (context.spillRuntime().isPaused()) {
                    awaitBudgetGrowth();
                    continue;
                }
                long finalShare = finalPhaseBudgetShare();
                long maxReaderBuffer = maxReaderBufferBytes(finalShare);
                long firstBucketReaderOverhead = maxRangeReaderOverhead(runs, bucket, bucket, maxReaderBuffer);
                long reAggLimit = computeReAggBuilderLimit(firstBucketReaderOverhead, finalShare);

                int endBucket = selectMultiBucketRange(runs, bucket, bucketRows, bucketUncompressed, finalShare, maxReaderBuffer, reAggLimit);
                if (endBucket > bucket) {
                    BatchOutcome outcome = tryLoadAndEmitMultiBucket(runs, bucket, endBucket, bucketRows, finalShare, maxReaderBuffer, output);
                    if (outcome == BatchOutcome.STOPPED) {
                        return false;
                    }
                    if (outcome == BatchOutcome.PAUSED) {
                        awaitBudgetGrowth();
                        continue;
                    }
                    if (outcome == BatchOutcome.COMPLETED) {
                        bucket = endBucket + 1;
                        continue;
                    }
                    // Multi-bucket load overflowed: fall back to loading these buckets one at a time (0 extra writes).
                    for (int single = bucket; single <= endBucket; single++) {
                        if (bucketRows[single] == 0) {
                            continue;
                        }
                        if (!processSingleBucket(runs, level, single, bucketRows[single], bucketUnsplittable[single], output)) {
                            return false;
                        }
                    }
                    bucket = endBucket + 1;
                }
                else {
                    if (!processSingleBucket(runs, level, bucket, bucketRows[bucket], bucketUnsplittable[bucket], output)) {
                        return false;
                    }
                    bucket++;
                }
            }
            return true;
        }
        finally {
            // Parent-level runs stay intact until all of this level's sub-buckets complete.
            deleteBucketedRuns(runs);
        }
    }

    private int selectMultiBucketRange(
            List<BucketedRun> runs,
            int startBucket,
            long[] bucketRows,
            long[] bucketUncompressed,
            long finalShare,
            long maxReaderBuffer,
            long firstBucketLimit)
    {
        int endBucket = startBucket;
        long packedEstimate = estimateBucketResidentBytes(bucketUncompressed[startBucket], bucketRows[startBucket]);
        while (endBucket + 1 < SPILL_BUCKET_COUNT) {
            int next = endBucket + 1;
            if (bucketRows[next] == 0) {
                endBucket = next;
                continue;
            }
            long nextEstimate = estimateBucketResidentBytes(bucketUncompressed[next], bucketRows[next]);
            long candidateEstimate = saturatedAdd(packedEstimate, nextEstimate);
            if (candidateEstimate > (firstBucketLimit / 4) * 3) {
                break;
            }
            long candidateReaderOverhead = maxRangeReaderOverhead(runs, startBucket, next, maxReaderBuffer);
            long candidateLimit = computeReAggBuilderLimit(candidateReaderOverhead, finalShare);
            if (candidateEstimate > (candidateLimit / 4) * 3) {
                break;
            }
            packedEstimate = candidateEstimate;
            endBucket = next;
        }
        while (endBucket > startBucket && bucketRows[endBucket] == 0) {
            endBucket--;
        }
        return endBucket;
    }

    private BatchOutcome tryLoadAndEmitMultiBucket(
            List<BucketedRun> runs,
            int startBucket,
            int endBucket,
            long[] bucketRows,
            long finalShare,
            long maxReaderBuffer,
            OperatorOutput output)
    {
        requireNonNull(spillStorage, "spillStorage is null");
        List<Type> runTypes = requireNonNull(spillTypes, "spillTypes is null");
        long maxReaderOverhead = maxRangeReaderOverhead(runs, startBucket, endBucket, maxReaderBuffer);
        long reAggLimit = computeReAggBuilderLimit(maxReaderOverhead, finalShare);
        long totalRows = 0;
        for (int bucket = startBucket; bucket <= endBucket; bucket++) {
            totalRows += bucketRows[bucket];
        }
        int expectedHint = reAggExpectedGroupsHint(totalRows, reAggLimit);
        long targetSliceBytes = Math.max(MIN_WRITER_BUFFER_BYTES, reAggLimit / 2);

        try {
            activeReAggBuilder = createReAggBuilder(expectedHint, true, reAggLimit);
            for (BucketedRun run : runs) {
                long rangeDisk = run.rangeDiskBytes(startBucket, endBucket);
                if (rangeDisk == 0) {
                    continue;
                }
                if (context.spillRuntime().isPaused()) {
                    return BatchOutcome.PAUSED;
                }
                long rangeUncompressed = run.rangeUncompressedBytes(startBucket, endBucket);
                long readerBuf = readerBufferBytes(rangeDisk, maxReaderBuffer);
                long readerOverhead = rangeReaderOverheadBytes(rangeDisk, rangeUncompressed, maxReaderBuffer);
                long shareLimit = saturatedAdd(readerOverhead, reAggLimit);
                activeReaderOverheadBytes = readerOverhead;

                long needed = saturatedAdd(readerOverhead, activeReAggBuilder.getSizeInMemory());
                if (needed > shareLimit) {
                    return BatchOutcome.OVERFLOWED;
                }
                if (!reserveReAggMemory(needed)) {
                    return BatchOutcome.PAUSED;
                }

                SpillRunReader reader = spillStorage.openRunRange(
                        run.handle(),
                        runTypes,
                        run.bucketOffsets()[startBucket],
                        rangeDisk,
                        readerBuf,
                        context);
                try {
                    for (Page page = reader.nextPage(); page != null; page = reader.nextPage()) {
                        context.checkpoint();
                        if (context.spillRuntime().isPaused()) {
                            return BatchOutcome.PAUSED;
                        }
                        int positions = page.getPositionCount();
                        if (positions == 0) {
                            continue;
                        }
                        long pageBytes = page.getSizeInBytes();
                        int maxSlicePositions = pageBytes <= targetSliceBytes
                                ? positions
                                : Math.max(1, (int) ((long) positions * targetSliceBytes / pageBytes));
                        int offset = 0;
                        while (offset < positions) {
                            if (context.spillRuntime().isPaused()) {
                                return BatchOutcome.PAUSED;
                            }
                            int sliceEnd = offset + Math.min(positions - offset, maxSlicePositions);
                            Page slice = offset == 0 && sliceEnd == positions ? page : page.getRegion(offset, sliceEnd - offset);
                            if (slice.getPositionCount() > 1 && slice.getSizeInBytes() > targetSliceBytes) {
                                sliceEnd = offset + 1;
                                slice = page.getRegion(offset, 1);
                            }

                            long projected = projectedReAggSliceBytes(activeReAggBuilder, slice, readerOverhead);
                            if (projected > shareLimit) {
                                return BatchOutcome.OVERFLOWED;
                            }
                            if (!reserveReAggMemory(projected)) {
                                return BatchOutcome.PAUSED;
                            }

                            reAggOverflowAfterSlice = false;
                            Work<?> work = activeReAggBuilder.processPage(slice);
                            while (!work.process()) {
                                context.waitForMemory();
                            }
                            if (context.spillRuntime().isPaused()) {
                                return BatchOutcome.PAUSED;
                            }
                            long actual = saturatedAdd(readerOverhead, activeReAggBuilder.getSizeInMemory());
                            if (reAggOverflowAfterSlice || actual > shareLimit) {
                                return BatchOutcome.OVERFLOWED;
                            }
                            state.set(actual);
                            context.waitForMemory();
                            offset = sliceEnd;
                        }
                    }
                }
                finally {
                    try {
                        reader.close();
                    }
                    finally {
                        spillMetrics.recordDiskBytesRead(reader.readDiskBytes());
                    }
                }
                activeReaderOverheadBytes = 0;
            }

            if (context.spillRuntime().isPaused()) {
                return BatchOutcome.PAUSED;
            }
            // Entire multi-bucket batch loaded without overflowing -> emit and drain.
            if (activeReAggBuilder != null && activeReAggBuilder.getGroupCount() > 0) {
                state.set(activeReAggBuilder.getSizeInMemory());
                if (!emitReAggBuilder(output)) {
                    return BatchOutcome.STOPPED;
                }
            }
            return BatchOutcome.COMPLETED;
        }
        finally {
            closeReAggBuilder();
            activeReaderOverheadBytes = 0;
            state.release();
        }
    }

    private boolean processSingleBucket(
            List<BucketedRun> runs,
            int level,
            int bucket,
            long totalBucketRows,
            boolean bucketHashUnsplittable,
            OperatorOutput output)
    {
        requireNonNull(spillStorage, "spillStorage is null");
        List<Type> runTypes = requireNonNull(spillTypes, "spillTypes is null");
        boolean canRecurse = level < MAX_BUCKET_LEVEL && !bucketHashUnsplittable;

        while (true) {
            if (context.spillRuntime().isPaused()) {
                awaitBudgetGrowth();
                continue;
            }
            long finalShare = finalPhaseBudgetShare();
            long maxReaderBuffer = maxReaderBufferBytes(finalShare);
            long maxReaderOverhead = maxRangeReaderOverhead(runs, bucket, bucket, maxReaderBuffer);
            long reAggLimit = computeReAggBuilderLimit(maxReaderOverhead, finalShare);
            int expectedHint = reAggExpectedGroupsHint(totalBucketRows, reAggLimit);
            long targetSliceBytes = Math.max(MIN_WRITER_BUFFER_BYTES, reAggLimit / 2);

            List<BucketedRun> childRuns = new ArrayList<>();
            boolean paused = false;
            try {
                for (BucketedRun run : runs) {
                    long rangeDisk = run.rangeDiskBytes(bucket, bucket);
                    if (rangeDisk == 0) {
                        continue;
                    }
                    if (context.spillRuntime().isPaused()) {
                        paused = true;
                        break;
                    }
                    long rangeUncompressed = run.rangeUncompressedBytes(bucket, bucket);
                    long readerBuf = readerBufferBytes(rangeDisk, maxReaderBuffer);
                    long readerOverhead = rangeReaderOverheadBytes(rangeDisk, rangeUncompressed, maxReaderBuffer);
                    long shareLimit = saturatedAdd(readerOverhead, reAggLimit);
                    activeReaderOverheadBytes = readerOverhead;

                    long neededForReader = saturatedAdd(readerOverhead, activeReAggBuilder != null ? activeReAggBuilder.getSizeInMemory() : 0L);
                    if (activeReAggBuilder != null && activeReAggBuilder.getGroupCount() >= 1 && canRecurse && neededForReader > shareLimit) {
                        childRuns.add(spillReAggBuilderToRun(level + 1, readerOverhead));
                        if (context.spillRuntime().isPaused()) {
                            paused = true;
                            break;
                        }
                        neededForReader = readerOverhead;
                    }
                    if (!reserveReAggMemory(neededForReader)) {
                        paused = true;
                        break;
                    }

                    SpillRunReader reader = spillStorage.openRunRange(
                            run.handle(),
                            runTypes,
                            run.bucketOffsets()[bucket],
                            rangeDisk,
                            readerBuf,
                            context);
                    try {
                        for (Page page = reader.nextPage(); page != null; page = reader.nextPage()) {
                            context.checkpoint();
                            if (context.spillRuntime().isPaused()) {
                                paused = true;
                                break;
                            }
                            int positions = page.getPositionCount();
                            if (positions == 0) {
                                continue;
                            }
                            long pageBytes = page.getSizeInBytes();
                            int maxSlicePositions = pageBytes <= targetSliceBytes
                                    ? positions
                                    : Math.max(1, (int) ((long) positions * targetSliceBytes / pageBytes));
                            int offset = 0;
                            while (offset < positions) {
                                if (context.spillRuntime().isPaused()) {
                                    paused = true;
                                    break;
                                }
                                int sliceEnd = offset + Math.min(positions - offset, maxSlicePositions);
                                Page slice = offset == 0 && sliceEnd == positions ? page : page.getRegion(offset, sliceEnd - offset);
                                if (slice.getPositionCount() > 1 && slice.getSizeInBytes() > targetSliceBytes) {
                                    sliceEnd = offset + 1;
                                    slice = page.getRegion(offset, 1);
                                }

                                if (activeReAggBuilder != null
                                        && activeReAggBuilder.getGroupCount() >= 1
                                        && canRecurse
                                        && projectedReAggSliceBytes(activeReAggBuilder, slice, readerOverhead) > shareLimit) {
                                    childRuns.add(spillReAggBuilderToRun(level + 1, readerOverhead));
                                    if (context.spillRuntime().isPaused()) {
                                        paused = true;
                                        break;
                                    }
                                }

                                if (activeReAggBuilder == null) {
                                    activeReAggBuilder = createReAggBuilder(expectedHint, canRecurse, reAggLimit);
                                    if (!reserveReAggMemory(saturatedAdd(readerOverhead, activeReAggBuilder.getSizeInMemory()))) {
                                        paused = true;
                                        break;
                                    }
                                }

                                long projected = projectedReAggSliceBytes(activeReAggBuilder, slice, readerOverhead);
                                long reserveTarget = (!canRecurse || (activeReAggBuilder.getGroupCount() <= 1 && slice.getPositionCount() == 1))
                                        ? projected
                                        : Math.min(projected, shareLimit);
                                if (!reserveReAggMemory(reserveTarget)) {
                                    paused = true;
                                    break;
                                }

                                reAggOverflowAfterSlice = false;
                                Work<?> work = activeReAggBuilder.processPage(slice);
                                while (!work.process()) {
                                    context.waitForMemory();
                                }
                                if (context.spillRuntime().isPaused()) {
                                    paused = true;
                                    break;
                                }
                                long actual = saturatedAdd(readerOverhead, activeReAggBuilder.getSizeInMemory());
                                if (canRecurse
                                        && activeReAggBuilder.getGroupCount() >= 1
                                        && (reAggOverflowAfterSlice || actual > shareLimit)) {
                                    if (activeReAggBuilder.getGroupCount() == 1 && actual > state.bytes()) {
                                        state.set(actual);
                                        context.waitForMemory();
                                        if (context.spillRuntime().isPaused()) {
                                            paused = true;
                                            break;
                                        }
                                    }
                                    else if (actual > state.bytes()) {
                                        state.tryReserve(actual);
                                    }
                                    childRuns.add(spillReAggBuilderToRun(level + 1, readerOverhead));
                                    if (context.spillRuntime().isPaused()) {
                                        paused = true;
                                        break;
                                    }
                                }
                                else {
                                    state.set(actual);
                                    context.waitForMemory();
                                }
                                offset = sliceEnd;
                            }
                            if (paused) {
                                break;
                            }
                        }
                    }
                    finally {
                        try {
                            reader.close();
                        }
                        finally {
                            spillMetrics.recordDiskBytesRead(reader.readDiskBytes());
                        }
                    }
                    activeReaderOverheadBytes = 0;
                    if (paused) {
                        break;
                    }
                }

                if (!paused && context.spillRuntime().isPaused()) {
                    paused = true;
                }
                if (paused) {
                    // Restart invariant: drop reAggBuilder, delete only the partial level-(L+1) runs
                    // this unit was producing, release query memory to 0, await budget growth, and restart.
                    closeReAggBuilder();
                    activeReaderOverheadBytes = 0;
                    deleteBucketedRuns(childRuns);
                    childRuns.clear();
                    state.release();
                    awaitBudgetGrowth();
                    continue;
                }

                if (!childRuns.isEmpty()) {
                    if (activeReAggBuilder != null && activeReAggBuilder.getGroupCount() > 0) {
                        childRuns.add(spillReAggBuilderToRun(level + 1, 0L));
                    }
                    else {
                        closeReAggBuilder();
                        state.release();
                    }
                    spillMetrics.recordRecursionPass(level + 1);
                    context.setLatestMetrics(metrics.getMetrics().mergeWith(spillMetrics.getMetrics()));
                    List<BucketedRun> toRecurse = ImmutableList.copyOf(childRuns);
                    childRuns.clear();
                    return reAggregateLevel(toRecurse, level + 1, output);
                }

                // Loaded completely without overflowing -> emit and drain (pause during emit keeps draining).
                boolean emittedAll = true;
                if (activeReAggBuilder != null && activeReAggBuilder.getGroupCount() > 0) {
                    state.set(activeReAggBuilder.getSizeInMemory());
                    emittedAll = emitReAggBuilder(output);
                }
                return emittedAll;
            }
            finally {
                closeReAggBuilder();
                activeReaderOverheadBytes = 0;
                deleteBucketedRuns(childRuns);
                state.release();
            }
        }
    }

    private boolean reserveReAggMemory(long needed)
    {
        if (context.spillRuntime().isPaused()) {
            return false;
        }
        if (needed <= state.bytes() || state.tryReserve(needed)) {
            return true;
        }
        if (context.spillRuntime().isPaused()) {
            return false;
        }
        // Within finalPhaseBudgetShare() (transient peer contention) or unsplittable: wait for memory /
        // reclaim peers, failing with ExceededMemoryLimitException if past hardCap.
        state.reserve(needed);
        return !context.spillRuntime().isPaused();
    }

    private boolean emitReAggBuilder(OperatorOutput output)
    {
        Iterator<Page> pages = requireNonNull(activeReAggBuilder, "activeReAggBuilder is null").buildResultWithSizedBigintTail().iterator();
        activeReAggOutputPages = pages;
        try {
            context.waitForMemory();
            long remaining = activeReAggBuilder.getGroupCount();
            while (remaining > 0) {
                context.checkpoint();
                Page page = pages.next();
                remaining -= page.getPositionCount();
                long bytes = page.getRetainedSizeInBytes();
                if (remaining == 0) {
                    closeReAggBuilder();
                }
                else {
                    bytes += activeReAggBuilder.getSizeInMemory();
                }
                state.set(bytes);
                context.waitForMemory();
                if (!output.emitPage(page)) {
                    return false;
                }
            }
            return true;
        }
        finally {
            closeReAggBuilder();
        }
    }

    private InMemoryHashAggregationBuilder createReAggBuilder(
            int expectedGroupCount,
            boolean allowOverflow,
            long reAggLimit)
    {
        UpdateMemory reAggUpdateMemory = () -> {
            if (activeReAggBuilder == null || activeReAggOutputPages != null) {
                return true;
            }
            long builderBytes = activeReAggBuilder.getSizeInMemory();
            long needed = saturatedAdd(activeReaderOverheadBytes, builderBytes);
            if (allowOverflow && activeReAggBuilder.getGroupCount() >= 1 && builderBytes > reAggLimit) {
                // Never lower state below what the builder holds; grow at most, then overflow.
                if (needed > state.bytes()) {
                    state.tryReserve(needed);
                }
                reAggOverflowAfterSlice = true;
                return true;
            }
            if (context.spillRuntime().isPaused()) {
                return true;
            }
            state.set(needed);
            return !context.isWaitingForMemory();
        };
        return new InMemoryHashAggregationBuilder(
                aggregatorFactories,
                Step.partialInput(step),
                Math.max(1, expectedGroupCount),
                keyTypes,
                mergeKeyChannels,
                false,
                context.session(),
                Optional.empty(),
                Optional.of(keyTypes.size()),
                hashStrategyCompiler,
                reAggUpdateMemory,
                metrics);
    }

    private long projectedReAggSliceBytes(InMemoryHashAggregationBuilder reAggBuilder, Page slice, long readerOverhead)
    {
        long current = reAggBuilder.getSizeInMemory();
        int positions = slice.getPositionCount();
        long groupIdsBytes = needsGroupIds ? sizeOfIntArray(positions) : 0;
        long sliceBytes = slice.getSizeInBytes();
        long rehashHeadroom = rehashHeadroomBytes(reAggBuilder, positions);
        return saturatedAdd(readerOverhead, saturatedAdd(saturatedAdd(current, sliceBytes), saturatedAdd(groupIdsBytes, rehashHeadroom)));
    }

    private static long maxReaderBufferBytes(long finalShare)
    {
        return Math.max(MIN_READER_BUFFER_BYTES, Math.min(MAX_READER_BUFFER_BYTES, finalShare / 4));
    }

    private static long readerBufferBytes(long rangeDiskBytes, long maxBufferBytes)
    {
        if (rangeDiskBytes <= 0) {
            return 0;
        }
        if (rangeDiskBytes >= maxBufferBytes / 2) {
            return maxBufferBytes;
        }
        return Math.max(MIN_READER_BUFFER_BYTES, rangeDiskBytes * 2);
    }

    private static long rangeReaderOverheadBytes(long rangeDiskBytes, long rangeUncompressedBytes, long maxBufferBytes)
    {
        if (rangeDiskBytes <= 0) {
            return 0;
        }
        long decodedPageBytes = Math.min(DEFAULT_MAX_PAGE_SIZE_IN_BYTES, Math.max(MIN_DECODED_PAGE_BYTES, rangeUncompressedBytes));
        return readerBufferBytes(rangeDiskBytes, maxBufferBytes) + decodedPageBytes;
    }

    private static long maxRangeReaderOverhead(List<BucketedRun> runs, int startBucket, int endBucket, long maxBufferBytes)
    {
        long maxOverhead = 0;
        for (BucketedRun run : runs) {
            long rangeDisk = run.rangeDiskBytes(startBucket, endBucket);
            if (rangeDisk > 0) {
                long overhead = rangeReaderOverheadBytes(rangeDisk, run.rangeUncompressedBytes(startBucket, endBucket), maxBufferBytes);
                if (overhead > maxOverhead) {
                    maxOverhead = overhead;
                }
            }
        }
        return maxOverhead;
    }

    private static long estimateBucketResidentBytes(long uncompressedBytes, long rowCount)
    {
        return Math.max(saturatedAdd(uncompressedBytes, uncompressedBytes), rowCount * 64L);
    }

    private static int reAggExpectedGroupsHint(long totalRows, long reAggLimit)
    {
        int cap = (int) Math.min(REAGG_BUILDER_EXPECTED_GROUPS_CAP, Math.max(16L, reAggLimit / 256L));
        return (int) Math.min(cap, Math.max(1L, totalRows));
    }

    /**
     * Maximum memory budget for the re-aggregation builder during finish.
     * Above a share of ~2 MiB, both load (builder + single reader) and emit (builder + output pages)
     * stay within {@code finalShare}. Below ~2 MiB, the builder floors at 256 KiB alongside up to
     * ~1.5 MiB of single-reader overhead (dominated by a 1 MiB decoded page), so a finishing driver
     * can exceed its share by up to ~1.8 MiB (the same minimum-floor class as {@code MIN_PASS_BYTES}).
     */
    private static long computeReAggBuilderLimit(long maxReaderOverheadBytes, long finalShare)
    {
        long emitMargin = Math.min(2L * DEFAULT_MAX_PAGE_SIZE_IN_BYTES, finalShare / 2);
        long nonBuilderReserve = Math.max(maxReaderOverheadBytes, emitMargin);
        long room = finalShare - nonBuilderReserve;
        if (room <= MIN_REAGG_BUILDER_BYTES) {
            return MIN_REAGG_BUILDER_BYTES;
        }
        return room;
    }

    private static long mixHash(long rawHash)
    {
        long h = rawHash;
        h ^= h >>> 33;
        h *= 0xFF51AFD7ED558CCDL;
        h ^= h >>> 33;
        h *= 0xC4CEB9FE1A85EC53L;
        h ^= h >>> 33;
        return h;
    }

    @VisibleForTesting
    static int bucketForHash(long rawHash, int level)
    {
        int shift = Long.SIZE - (level + 1) * SPILL_BUCKET_BITS;
        return (int) ((mixHash(rawHash) >>> shift) & (SPILL_BUCKET_COUNT - 1));
    }

    private void deleteBucketedRuns(List<BucketedRun> runs)
    {
        if (spillStorage == null || runs.isEmpty()) {
            return;
        }
        try (UncheckedCloser closer = UncheckedCloser.create()) {
            for (BucketedRun run : runs) {
                SpillRunHandle handle = run.handle();
                if (liveRuns.remove(handle)) {
                    closer.register(() -> spillStorage.deleteRun(handle));
                }
            }
        }
    }

    private void deleteAllLiveRuns()
    {
        if (spillStorage == null || liveRuns.isEmpty()) {
            return;
        }
        List<SpillRunHandle> remaining = ImmutableList.copyOf(liveRuns);
        liveRuns.clear();
        try (UncheckedCloser closer = UncheckedCloser.create()) {
            for (SpillRunHandle handle : remaining) {
                closer.register(() -> spillStorage.deleteRun(handle));
            }
        }
    }

    private void awaitBudgetGrowth()
    {
        context.awaitBudgetGrowth(context.spillRuntime().whenAllowedToGrow());
    }

    private long finalPhaseBudgetShare()
    {
        // Only called when canSpill is true, which requires a live DynamicQueryBudget.
        return SortedRunMerger.finalPhaseShareBytes(requireNonNull(budget, "budget is null"), Math.max(1, activeOperators.get()));
    }

    private long availableQueryBudgetBytes()
    {
        if (budget == null) {
            return Long.MAX_VALUE;
        }
        return Math.min(budget.budgetBytes(), budget.hardCapBytes());
    }

    private boolean flush(OperatorOutput output, boolean budgetTriggered)
    {
        groupIdsScratchBytes = 0;
        flushHeadroomBytes = 0;
        long builderBytes = builder.getSizeInMemory();
        long groupCount = builder.getGroupCount();
        long inputBytes = aggregationInputBytesProcessed;
        long inputRows = aggregationInputRowsProcessed;
        aggregationInputBytesProcessed = 0;
        aggregationInputRowsProcessed = 0;
        try {
            outputPages = builder.buildResultWithSizedBigintTail().iterator();
            if (!budgetTriggered && !(partial && budgetSpillMode)) {
                context.waitForMemory();
            }
            // Unsorted in-memory output has exactly one row per group.
            // Calling hasNext to find the last page would build another page.
            long remaining = builder.getGroupCount();
            while (remaining > 0) {
                context.checkpoint();
                Page page = outputPages.next();
                remaining -= page.getPositionCount();
                long bytes = page.getRetainedSizeInBytes();
                if (remaining == 0) {
                    closeBuilder();
                }
                else {
                    bytes += builder.getSizeInMemory();
                }
                // A single replacement avoids both a transient double charge
                // and waking memory waiters with space the page still needs.
                // PARTIAL drains its resident table without disk IO (releaseMemoryOnOutput
                // is false), so leaving up to ~1 output page transiently uncharged avoids
                // failing or deadlocking a drain under a tight budget.
                if (budgetTriggered || (partial && budgetSpillMode)) {
                    tryReserveOrShrink(bytes);
                    updatePartialFactoryBytes(state.bytes());
                }
                else {
                    state.set(bytes);
                    context.waitForMemory();
                }
                if (!output.emitPage(page)) {
                    return false;
                }
            }
            return true;
        }
        finally {
            // Feed budget-triggered flushes to the controller once the table reached at least
            // half an output page (or maxPartialMemory if smaller), so tight-cap non-reducing
            // aggregations still bypass while tiny emergency cap-wall flushes stay isolated.
            if (partialAggregationController != null
                    && inputRows > 0
                    && (!budgetTriggered || builderBytes >= Math.min(DEFAULT_MAX_PAGE_SIZE_IN_BYTES / 2, maxPartialMemoryBytes))) {
                partialAggregationController.onFlush(
                        inputBytes,
                        inputRows,
                        OptionalLong.of(groupCount));
            }
            closeBuilder();
            state.release();
            updatePartialFactoryBytes(0);
        }
    }

    private void closeBuilder()
    {
        outputPages = null;
        builderSpillOutputSet = false;
        groupIdsScratchBytes = 0;
        flushHeadroomBytes = 0;
        inFlightGroupIdsBytes = 0;
        inFlightDetachedPageBytes = 0;
        aggregationInputBytesProcessed = 0;
        aggregationInputRowsProcessed = 0;
        if (builder != null) {
            builder.close();
            builder = null;
        }
    }

    private void closeReAggBuilder()
    {
        activeReAggOutputPages = null;
        if (activeReAggBuilder != null) {
            activeReAggBuilder.close();
            activeReAggBuilder = null;
        }
    }

    @VisibleForTesting
    boolean isBuilderReleased()
    {
        return builder == null && outputPages == null;
    }

    @VisibleForTesting
    long builderBytes()
    {
        return builder == null ? 0 : builder.getSizeInMemory();
    }

    @VisibleForTesting
    void verifyReleased()
    {
        memory.verifyReleased();
    }

    @Override
    public void close()
    {
        if (!closed) {
            closed = true;
            activeOperators.decrementAndGet();
        }
        updatePartialFactoryBytes(0);
        reclaimableBytes = 0;
        try (UncheckedCloser closer = UncheckedCloser.create()) {
            closer.register(memory);
            if (spillStorage != null && !liveRuns.isEmpty()) {
                for (SpillRunHandle run : liveRuns) {
                    closer.register(() -> spillStorage.deleteRun(run));
                }
            }
            closer.register(this::closeReAggBuilder);
            closer.register(this::closeBuilder);
        }
        finally {
            liveRuns.clear();
            spilledRuns.clear();
        }
        context.setLatestMetrics(metrics.getMetrics().mergeWith(spillMetrics.getMetrics()));
    }
}
