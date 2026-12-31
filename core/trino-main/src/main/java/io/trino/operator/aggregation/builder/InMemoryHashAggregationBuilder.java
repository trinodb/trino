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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.common.primitives.Ints;
import com.google.common.util.concurrent.ListenableFuture;
import io.airlift.units.DataSize;
import io.trino.Session;
import io.trino.array.IntBigArray;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.AggregationMetrics;
import io.trino.operator.CompletedWork;
import io.trino.operator.FlatHashStrategyCompiler;
import io.trino.operator.GroupByHash;
import io.trino.operator.MeasuredGroupByHashWork;
import io.trino.operator.OperatorContext;
import io.trino.operator.TransformWork;
import io.trino.operator.UpdateMemory;
import io.trino.operator.Work;
import io.trino.operator.WorkProcessor;
import io.trino.operator.WorkProcessor.ProcessState;
import io.trino.operator.aggregation.AccumulatorFactory.RawInputFunction;
import io.trino.operator.aggregation.Aggregator;
import io.trino.operator.aggregation.AggregatorFactory;
import io.trino.operator.aggregation.GroupedAggregator;
import io.trino.operator.aggregation.GroupedAggregator.PageInput;
import io.trino.operator.aggregation.builder.FusedAggregationCompiler.Member;
import io.trino.operator.aggregation.state.FlatAggregationStateLayout;
import io.trino.operator.aggregation.state.FlatAggregationStateLayout.StatePlacement;
import io.trino.operator.aggregation.state.FlatStateFactory;
import io.trino.operator.aggregation.state.FlatStateRows;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.function.GroupedAccumulatorState;
import io.trino.spi.type.Type;
import io.trino.sql.planner.plan.AggregationNode.Step;
import it.unimi.dsi.fastutil.ints.AbstractIntIterator;
import it.unimi.dsi.fastutil.ints.IntIterator;
import jakarta.annotation.Nullable;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.function.LongToIntFunction;
import java.util.stream.IntStream;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkElementIndex;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterators.limit;
import static io.airlift.slice.SizeOf.sizeOfByteArray;
import static io.trino.SystemSessionProperties.isFlatAggregationStateEnabled;
import static io.trino.SystemSessionProperties.isFusedAggregationUpdateEnabled;
import static io.trino.operator.GroupByHash.createGroupByHash;
import static io.trino.spi.block.PageBuilderStatus.DEFAULT_MAX_PAGE_SIZE_IN_BYTES;
import static io.trino.spi.type.BigintType.BIGINT;
import static java.lang.Math.ceilDiv;
import static java.lang.Math.clamp;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.nio.ByteOrder.LITTLE_ENDIAN;
import static java.util.Collections.nCopies;
import static java.util.Objects.checkFromIndexSize;
import static java.util.Objects.requireNonNull;

public class InMemoryHashAggregationBuilder
        implements HashAggregationBuilder
{
    // flat state rows up to this size still fit in L2 on Graviton and current x86
    @VisibleForTesting
    public static final long MAX_CACHED_STATE_ROWS_BYTES = 1024 * 1024;
    // shorter strips spend more on calls per aggregation, longer ones push wide rows out of cache
    @VisibleForTesting
    public static final int STATE_ROWS_STRIP_POSITIONS = 512;
    // most groups written to a page at a time
    private static final int MAX_OUTPUT_RANGE_GROUPS = 256;

    private final int[] groupByChannels;
    private final GroupByHash groupByHash;
    private final List<Type> groupByOutputTypes;
    private final List<GroupedAggregator> groupedAggregators;
    // shared by the aggregators whose states it holds, so it is accounted here once
    private final Optional<FlatStateRows> stateRows;
    private final List<GroupedAggregator> flatStateAggregators;
    // the index of each flat state aggregator in the aggregators
    private final List<Integer> flatStateAggregatorIndexes;
    // Adds the input of flat state aggregations in generated loops, for pages that can fuse. Several aggregations use it
    // while the flat state rows fit in cache, and a single one always.
    private final Optional<FusedAggregationUpdate> fusedUpdate;
    private final List<GroupedAggregator> perFieldStateAggregators;
    private final boolean partial;
    private final OptionalLong maxPartialMemory;
    // once this many groups exist, rows of any other group are skipped
    private final OptionalInt groupLimit;
    private final UpdateMemory updateMemory;
    @Nullable
    private final LocalMemoryContext compactionMemory;
    private final AggregationMetrics aggregationMetrics;

    private boolean full;
    private long fusedPageCount;

    public InMemoryHashAggregationBuilder(
            List<AggregatorFactory> aggregatorFactories,
            Step step,
            int expectedGroups,
            List<Type> groupByTypes,
            List<Integer> groupByChannels,
            boolean spillable,
            OperatorContext operatorContext,
            Optional<DataSize> maxPartialMemory,
            OptionalInt groupLimit,
            FlatHashStrategyCompiler hashStrategyCompiler,
            FusedAggregationCompiler fusedAggregationCompiler,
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
                groupLimit,
                Optional.empty(),
                hashStrategyCompiler,
                fusedAggregationCompiler,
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
            OptionalInt groupLimit,
            Optional<Integer> unspillIntermediateChannelOffset,
            FlatHashStrategyCompiler hashStrategyCompiler,
            FusedAggregationCompiler fusedAggregationCompiler,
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
                groupLimit,
                unspillIntermediateChannelOffset,
                hashStrategyCompiler,
                fusedAggregationCompiler,
                updateMemory,
                aggregationMetrics,
                isFlatAggregationStateEnabled(operatorContext.getSession()),
                operatorContext.newLocalUserMemoryContext(InMemoryHashAggregationBuilder.class.getSimpleName()));
    }

    /**
     * A builder without an operator context does not compact its aggregation states between pages.
     * TODO Let the caller supply the memory for compaction, so a state that keeps a view of one value does not hold its whole page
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
                OptionalInt.empty(),
                unspillIntermediateChannelOffset,
                hashStrategyCompiler,
                null,
                updateMemory,
                aggregationMetrics,
                // TODO(#33039): V2 does not use flat aggregation state yet; its memory accounting tests assume per-aggregation state
                false,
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
            OptionalInt groupLimit,
            Optional<Integer> unspillIntermediateChannelOffset,
            FlatHashStrategyCompiler hashStrategyCompiler,
            @Nullable FusedAggregationCompiler fusedAggregationCompiler,
            UpdateMemory updateMemory,
            AggregationMetrics aggregationMetrics,
            boolean flatAggregationStateEnabled,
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
        this.groupLimit = requireNonNull(groupLimit, "groupLimit is null");
        checkArgument(groupLimit.isEmpty() || (!partial && groupLimit.orElseThrow() > 0), "group limit must be positive and is only valid for a single or final aggregation");
        this.updateMemory = requireNonNull(updateMemory, "updateMemory is null");

        // wrapper each function with an aggregator
        requireNonNull(aggregatorFactories, "aggregatorFactories is null");
        // raw input only: unspilled and intermediate input is combined, which the update does not fuse
        boolean fuseUpdates = flatAggregationStateEnabled && step.isInputRaw() && unspillIntermediateChannelOffset.isEmpty() && isFusedAggregationUpdateEnabled(session);
        FlatStates flatStates = createFlatStates(aggregatorFactories, flatAggregationStateEnabled, fuseUpdates);
        this.stateRows = flatStates.rows();
        ImmutableList.Builder<GroupedAggregator> builder = ImmutableList.builderWithExpectedSize(aggregatorFactories.size());
        ImmutableList.Builder<GroupedAggregator> flatStateAggregators = ImmutableList.builder();
        ImmutableList.Builder<Integer> flatStateAggregatorIndexes = ImmutableList.builder();
        ImmutableList.Builder<GroupedAggregator> perFieldStateAggregators = ImmutableList.builder();
        for (int i = 0; i < aggregatorFactories.size(); i++) {
            AggregatorFactory accumulatorFactory = aggregatorFactories.get(i);
            Optional<List<GroupedAccumulatorState>> states = flatStates.states().get(i);
            GroupedAggregator aggregator;
            if (unspillIntermediateChannelOffset.isPresent()) {
                aggregator = accumulatorFactory.createUnspillGroupedAggregator(step, unspillIntermediateChannelOffset.get() + i, aggregationMetrics, states);
            }
            else {
                aggregator = accumulatorFactory.createGroupedAggregator(aggregationMetrics, states);
            }
            builder.add(aggregator);
            if (states.isPresent()) {
                flatStateAggregators.add(aggregator);
                flatStateAggregatorIndexes.add(i);
            }
            else {
                perFieldStateAggregators.add(aggregator);
            }
        }
        groupedAggregators = builder.build();
        this.flatStateAggregators = flatStateAggregators.build();
        this.flatStateAggregatorIndexes = flatStateAggregatorIndexes.build();
        this.perFieldStateAggregators = perFieldStateAggregators.build();

        if (fuseUpdates) {
            this.fusedUpdate = createFusedUpdate(fusedAggregationCompiler, aggregatorFactories, flatStates, this.flatStateAggregatorIndexes);
        }
        else {
            this.fusedUpdate = Optional.empty();
        }
        this.aggregationMetrics = requireNonNull(aggregationMetrics, "aggregationMetrics is null");
        this.compactionMemory = compactionMemory;
    }

    /**
     * Places the states of every aggregation that has flat state factories in one flat row per
     * group, if they {@link #shouldUseFlatState should use flat state}.
     */
    private static FlatStates createFlatStates(List<AggregatorFactory> aggregatorFactories, boolean flatAggregationStateEnabled, boolean fuseUpdates)
    {
        FlatStates perField = new FlatStates(Optional.empty(), nCopies(aggregatorFactories.size(), Optional.empty()), nCopies(aggregatorFactories.size(), Optional.empty()));
        if (!flatAggregationStateEnabled) {
            return perField;
        }

        List<Optional<List<FlatStateFactory<?>>>> flatStateFactories = aggregatorFactories.stream()
                .map(AggregatorFactory::getFlatStateFactories)
                .collect(toImmutableList());
        if (!shouldUseFlatState(aggregatorFactories, flatStateFactories, fuseUpdates)) {
            return perField;
        }
        Optional<FlatAggregationStateLayout> optionalLayout = FlatAggregationStateLayout.create(flatStateFactories.stream()
                .flatMap(Optional::stream)
                .flatMap(List::stream)
                .collect(toImmutableList()));
        if (optionalLayout.isEmpty()) {
            return perField;
        }
        FlatAggregationStateLayout layout = optionalLayout.get();

        FlatStateRows rows = layout.createRows();
        Iterator<GroupedAccumulatorState> flatStates = layout.createStates(rows).iterator();
        Iterator<StatePlacement> flatPlacements = layout.placements().iterator();
        ImmutableList.Builder<Optional<List<GroupedAccumulatorState>>> states = ImmutableList.builderWithExpectedSize(aggregatorFactories.size());
        ImmutableList.Builder<Optional<List<StatePlacement>>> placements = ImmutableList.builderWithExpectedSize(aggregatorFactories.size());
        for (Optional<List<FlatStateFactory<?>>> factories : flatStateFactories) {
            if (factories.isEmpty()) {
                states.add(Optional.empty());
                placements.add(Optional.empty());
            }
            else {
                states.add(Optional.of(ImmutableList.copyOf(limit(flatStates, factories.get().size()))));
                placements.add(Optional.of(ImmutableList.copyOf(limit(flatPlacements, factories.get().size()))));
            }
        }
        return new FlatStates(Optional.of(rows), states.build(), placements.build());
    }

    /**
     * Returns whether to keep the states of the aggregations that have flat state factories in flat rows. Several
     * aggregations gain from sharing a row. A single one uses flat rows only for the generated loop of the fused update,
     * if it {@link #gainsFromFusingAlone gains from it}. Otherwise it keeps its own state, as a count, a max, or a sum
     * with a filter does, and any single aggregation when the update is not fused.
     */
    private static boolean shouldUseFlatState(List<AggregatorFactory> aggregatorFactories, List<Optional<List<FlatStateFactory<?>>>> flatStateFactories, boolean fuseUpdates)
    {
        long flatAggregationCount = flatStateFactories.stream().filter(Optional::isPresent).count();
        if (flatAggregationCount > 1) {
            return true;
        }
        if (flatAggregationCount == 0 || !fuseUpdates) {
            return false;
        }
        int index = IntStream.range(0, flatStateFactories.size())
                .filter(i -> flatStateFactories.get(i).isPresent())
                .findFirst()
                .orElseThrow();
        List<FlatStateFactory<?>> stateFactories = flatStateFactories.get(index).orElseThrow();
        return isFusable(aggregatorFactories.get(index), stateFactories)
                && gainsFromFusingAlone(aggregatorFactories.get(index), stateFactories);
    }

    /**
     * Returns whether the generated loop of the fused update pays off for a {@link #isFusable fusable} aggregation that
     * shares it with no other one. The aggregation gains on its own only if its states have more than one field, which the
     * loop reads and writes at constant offsets from the row, and if it has no filter, since the loop runs only on pages
     * where the aggregation selects every position.
     */
    private static boolean gainsFromFusingAlone(AggregatorFactory aggregatorFactory, List<FlatStateFactory<?>> stateFactories)
    {
        return !aggregatorFactory.hasMaskChannel()
                && stateFactories.stream().mapToInt(FlatStateFactory::rowFieldCount).sum() > 1;
    }

    /**
     * Returns whether generated loops can add the raw input of an aggregation over flat states: its input function adds
     * input without the accumulator, and its states have views. {@code InOut} states, such as those of min and max, have
     * no views, and neither have conditionally updated states, such as those of count_if and bool_and.
     */
    private static boolean isFusable(AggregatorFactory aggregatorFactory, List<FlatStateFactory<?>> stateFactories)
    {
        return aggregatorFactory.getRawInputFunction().isPresent()
                && stateFactories.stream().allMatch(FlatStateFactory::hasViews);
    }

    /**
     * Returns the update that adds the raw input of the {@link #isFusable fusable} aggregations over
     * flat states, or empty if there are none or the only one does not
     * {@link #gainsFromFusingAlone gain on its own}. Fusing pays off by updating several aggregations
     * of a row together, and by updating the fields of a state at constant offsets. The other
     * aggregations add their input on their own.
     */
    private static Optional<FusedAggregationUpdate> createFusedUpdate(
            FusedAggregationCompiler compiler,
            List<AggregatorFactory> aggregatorFactories,
            FlatStates flatStates,
            List<Integer> flatStateAggregatorIndexes)
    {
        // the members, as indexes of the page inputs the update fuses
        ImmutableList.Builder<Integer> memberIndexes = ImmutableList.builder();
        ImmutableList.Builder<List<GroupedAccumulatorState>> owners = ImmutableList.builder();
        ImmutableList.Builder<Member> members = ImmutableList.builder();
        for (int input = 0; input < flatStateAggregatorIndexes.size(); input++) {
            int index = flatStateAggregatorIndexes.get(input);
            AggregatorFactory aggregatorFactory = aggregatorFactories.get(index);
            if (isFusable(aggregatorFactory, aggregatorFactory.getFlatStateFactories().orElseThrow())) {
                RawInputFunction inputFunction = aggregatorFactory.getRawInputFunction().orElseThrow();
                memberIndexes.add(input);
                owners.add(flatStates.states().get(index).orElseThrow());
                members.add(new Member(inputFunction.aggregation(), inputFunction.function(), flatStates.placements().get(index).orElseThrow()));
            }
        }
        List<Integer> fusable = memberIndexes.build();
        if (fusable.isEmpty()) {
            return Optional.empty();
        }
        if (fusable.size() == 1) {
            AggregatorFactory aggregatorFactory = aggregatorFactories.get(flatStateAggregatorIndexes.get(fusable.getFirst()));
            if (!gainsFromFusingAlone(aggregatorFactory, aggregatorFactory.getFlatStateFactories().orElseThrow())) {
                return Optional.empty();
            }
        }
        FlatStateRows rows = flatStates.rows().orElseThrow();
        return Optional.of(new FusedAggregationUpdate(compiler, rows, flatStateAggregatorIndexes.size(), fusable, members.build(), owners.build()));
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
        if (compactionMemory != null) {
            // The previous page's state is still charged while each aggregation reserves its temporary space.
            for (GroupedAggregator aggregator : groupedAggregators) {
                aggregator.compactIfNecessary(compactionMemory);
            }
        }

        // The limit is checked once per page, so the page that reaches it may add more groups than the limit, which the downstream limit trims
        if (groupLimit.isPresent() && groupByHash.getGroupCount() >= groupLimit.orElseThrow()) {
            processPageForExistingGroups(page);
            return new CompletedWork<>();
        }

        if (groupedAggregators.isEmpty()) {
            return new MeasuredGroupByHashWork<>(groupByHash.addPage(page.getColumns(groupByChannels)), aggregationMetrics);
        }

        return new TransformWork<>(
                new MeasuredGroupByHashWork<>(groupByHash.getGroupIds(page.getColumns(groupByChannels)), aggregationMetrics),
                groupIds -> {
                    updateAggregators(groupIds, page);
                    // we do not need any output from TransformWork for this case
                    return null;
                });
    }

    private void updateAggregators(int[] groupIds, Page page)
    {
        int groupCount = groupByHash.getGroupCount();
        for (GroupedAggregator groupedAggregator : perFieldStateAggregators) {
            groupedAggregator.processPage(groupCount, groupIds, page);
        }
        processFlatStatePage(groupCount, groupIds, page);
    }

    /**
     * Updates the flat state rows strip by strip: every aggregation adds a strip of positions before
     * any moves on to the next, so the rows of the strip's groups are still in cache for each of them.
     * While the rows fit in cache, the page is one strip, and the fused update adds it together for
     * the aggregations that select every position (see {@link FusedAggregationUpdate}). For ten mixed
     * aggregations over 4,000 groups, three of them over columns with nulls, fused updates took
     * 11 to 16% less time than separate updates while the rows fit in cache, and were slower than
     * strips once the rows outgrew it. If only one aggregation has flat state, its page stays one strip
     * for the fused update even then, because no other aggregation could reuse the cached rows of a
     * strip.
     */
    private void processFlatStatePage(int groupCount, int[] groupIds, Page page)
    {
        if (flatStateAggregators.isEmpty()) {
            return;
        }
        PageInput[] inputs = new PageInput[flatStateAggregators.size()];
        for (int i = 0; i < inputs.length; i++) {
            inputs[i] = flatStateAggregators.get(i).prepareInput(groupCount, page);
        }
        int positionCount = page.getPositionCount();
        // For several aggregations, strips pay off only once the rows no longer fit in cache, and fused updates only
        // while they do. The rows already include this page's new groups, since preparing the inputs grew them.
        int stripPositions = positionCount;
        if (inputs.length > 1 && stateRows.orElseThrow().retainedSizeInBytes() > MAX_CACHED_STATE_ROWS_BYTES) {
            stripPositions = STATE_ROWS_STRIP_POSITIONS;
        }
        else if (fusedUpdate.isPresent() && fusedUpdate.get().canFuse(inputs)) {
            Optional<PageInput[]> fusedInputs = fusedUpdate.get().fuse(inputs, positionCount);
            if (fusedInputs.isPresent()) {
                inputs = fusedInputs.get();
                fusedPageCount++;
            }
        }
        long start = System.nanoTime();
        for (int fromPosition = 0; fromPosition < positionCount; fromPosition += stripPositions) {
            int toPosition = min(fromPosition + stripPositions, positionCount);
            for (PageInput input : inputs) {
                input.addPositions(groupIds, fromPosition, toPosition);
            }
        }
        aggregationMetrics.recordAccumulatorUpdateTimeSince(start);
    }

    private void processPageForExistingGroups(Page page)
    {
        if (groupedAggregators.isEmpty()) {
            return;
        }

        long start = System.nanoTime();
        int[] groupIds = groupByHash.getExistingGroupIds(page.getColumns(groupByChannels));
        aggregationMetrics.recordGroupByHashUpdateTimeSince(start);
        // Compact the matched rows to the front. The positions are allocated only once a skipped row precedes or follows a match,
        // so a page where every row or no row matches allocates nothing.
        int[] positions = null;
        int matchCount = 0;
        for (int position = 0; position < groupIds.length; position++) {
            boolean match = groupIds[position] >= 0;
            if (!match && matchCount == 0) {
                continue;
            }
            if (positions == null && (!match || matchCount != position)) {
                positions = new int[groupIds.length];
                for (int i = 0; i < matchCount; i++) {
                    positions[i] = i;
                }
            }
            if (match) {
                if (positions != null) {
                    positions[matchCount] = position;
                    groupIds[matchCount] = groupIds[position];
                }
                matchCount++;
            }
        }
        if (matchCount == 0) {
            return;
        }
        if (positions != null) {
            page = page.copyPositions(positions, 0, matchCount);
            groupIds = Arrays.copyOf(groupIds, matchCount);
        }

        updateAggregators(groupIds, page);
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
        if (stateRows.isPresent()) {
            sizeInMemory += stateRows.get().retainedSizeInBytes();
        }
        if (fusedUpdate.isPresent()) {
            sizeInMemory += fusedUpdate.get().getRetainedSizeInBytes();
        }

        // a flush would free the dictionary look-back only until later pages with that dictionary rebuild it
        updateIsFull(sizeInMemory - groupByHash.getDictionaryLookBackSizeInBytes());
        return sizeInMemory;
    }

    /**
     * The most of {@link #getSizeInMemory()} that is still held once the output has started.
     */
    public long getOutputSizeInMemory()
    {
        return getSizeInMemory() - groupByHash.getInputOnlySizeInBytes();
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
     * The memory that {@link #buildBucketedSpillResult} needs to find the groups of
     * each bucket: one byte for each group.
     */
    public static long getBucketingSize(int groupCount)
    {
        return sizeOfByteArray(bucketTagsLength(groupCount));
    }

    // Tags are read eight at a time
    private static int bucketTagsLength(int groupCount)
    {
        return ceilDiv(groupCount, Long.BYTES) * Long.BYTES;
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
        return WorkProcessor.create(new ConsecutiveGroupsResult(new PageBuilder(buildTypes()), releaseMemoryOnOutput, sizeBigintTail));
    }

    public WorkProcessor<Page> buildSpillResult()
    {
        return buildOrderedResult(hashSortedGroupIds(), new PageBuilder(buildSpillTypes()), true);
    }

    /**
     * Partition {@code groupCount} group IDs from {@code firstGroupId} on into {@code bucketCount}
     * buckets using {@code bucketSelector} over each group's raw hash, so callers can emit each
     * bucket's pages contiguously into one run.
     */
    public BucketedSpillResult buildBucketedSpillResult(int firstGroupId, int groupCount, int bucketCount, LongToIntFunction bucketSelector)
    {
        checkFromIndexSize(firstGroupId, groupCount, groupByHash.getGroupCount());
        checkArgument(bucketCount > 0 && bucketCount <= Byte.MAX_VALUE, "bucketCount out of range: %s", bucketCount);
        requireNonNull(bucketSelector, "bucketSelector is null");

        byte[] bucketTags = new byte[bucketTagsLength(groupCount)];
        int[] bucketRowCounts = new int[bucketCount];
        boolean[] bucketAllSameHash = new boolean[bucketCount];
        long[] bucketSingleHash = new long[bucketCount];
        for (int index = 0; index < groupCount; index++) {
            long rawHash = groupByHash.getRawHash(firstGroupId + index);
            int bucket = bucketSelector.applyAsInt(rawHash);
            checkElementIndex(bucket, bucketCount, "bucket");
            bucketTags[index] = (byte) bucket;
            int count = bucketRowCounts[bucket]++;
            if (count == 0) {
                bucketAllSameHash[bucket] = true;
                bucketSingleHash[bucket] = rawHash;
            }
            else if (bucketAllSameHash[bucket] && bucketSingleHash[bucket] != rawHash) {
                bucketAllSameHash[bucket] = false;
            }
        }
        return new BucketedSpillResult(firstGroupId, bucketTags, bucketRowCounts, bucketAllSameHash, bucketSingleHash);
    }

    public final class BucketedSpillResult
    {
        private final int firstGroupId;
        private final byte[] bucketTags;
        private final int[] bucketRowCounts;
        private final boolean[] bucketAllSameHash;
        private final long[] bucketSingleHash;
        private final PageBuilder pageBuilder;

        private BucketedSpillResult(
                int firstGroupId,
                byte[] bucketTags,
                int[] bucketRowCounts,
                boolean[] bucketAllSameHash,
                long[] bucketSingleHash)
        {
            this.firstGroupId = firstGroupId;
            this.bucketTags = bucketTags;
            this.bucketRowCounts = bucketRowCounts;
            this.bucketAllSameHash = bucketAllSameHash;
            this.bucketSingleHash = bucketSingleHash;
            this.pageBuilder = new PageBuilder(spillTypes());
        }

        /**
         * The grouping keys and states. Unlike {@link #buildSpillTypes()} there is no raw hash,
         * because the pages are already grouped by bucket.
         */
        public List<Type> spillTypes()
        {
            return ImmutableList.<Type>builder()
                    .addAll(groupByOutputTypes)
                    .addAll(groupedAggregators.stream().map(GroupedAggregator::getSpillType).iterator())
                    .build();
        }

        public int bucketRowCount(int bucket)
        {
            return bucketRowCounts[bucket];
        }

        public boolean isBucketAllSameHash(int bucket)
        {
            return bucketAllSameHash[bucket];
        }

        public long bucketSingleHash(int bucket)
        {
            return bucketSingleHash[bucket];
        }

        public WorkProcessor<Page> bucketPages(int bucket)
        {
            return buildOrderedResult(new BucketGroupIds(firstGroupId, bucketTags, bucket, bucketRowCounts[bucket]), pageBuilder, false);
        }
    }

    /**
     * The group IDs of one bucket, in order.
     */
    private static final class BucketGroupIds
            extends AbstractIntIterator
    {
        private static final VarHandle LONG_HANDLE = MethodHandles.byteArrayViewVarHandle(long[].class, LITTLE_ENDIAN);
        private static final long LOW_BITS = 0x7F_7F_7F_7F_7F_7F_7F_7FL;

        private final int firstGroupId;
        private final byte[] bucketTags;
        private final long repeatedBucket;
        private int remaining;
        private int nextVector;
        // The high bit of each byte that is a group of the bucket, among the eight before nextVector
        private long matches;

        private BucketGroupIds(int firstGroupId, byte[] bucketTags, int bucket, int rowCount)
        {
            this.firstGroupId = firstGroupId;
            this.bucketTags = bucketTags;
            this.repeatedBucket = bucket * 0x01_01_01_01_01_01_01_01L;
            this.remaining = rowCount;
        }

        // The padding after the last tag can match too, but only once no group remains
        @Override
        public boolean hasNext()
        {
            return remaining > 0;
        }

        @Override
        public int nextInt()
        {
            while (matches == 0) {
                matches = matchBucket((long) LONG_HANDLE.get(bucketTags, nextVector));
                nextVector += Long.BYTES;
            }
            int index = nextVector - Long.BYTES + (Long.numberOfTrailingZeros(matches) >>> 3);
            matches &= matches - 1;
            remaining--;
            return firstGroupId + index;
        }

        // Exact for every byte, because no carry leaves a byte
        private long matchBucket(long tags)
        {
            long difference = tags ^ repeatedBucket;
            return ~(((difference & LOW_BITS) + LOW_BITS) | difference | LOW_BITS);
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

    @VisibleForTesting
    public Optional<FlatStateRows> getStateRows()
    {
        return stateRows;
    }

    /**
     * Returns the aggregations whose raw input the fused update can add together, as indexes of
     * the aggregators, one list per batch.
     */
    @VisibleForTesting
    public List<List<Integer>> getFusedBatches()
    {
        return fusedUpdate.map(FusedAggregationUpdate::batches).orElse(ImmutableList.of()).stream()
                .map(batch -> batch.stream()
                        .map(flatStateAggregatorIndexes::get)
                        .collect(toImmutableList()))
                .collect(toImmutableList());
    }

    /**
     * Returns the number of pages on which the fused update ran the loop of at least one batch.
     */
    @VisibleForTesting
    public long getFusedPageCount()
    {
        return fusedPageCount;
    }

    @VisibleForTesting
    public List<GroupedAggregator> getGroupedAggregators()
    {
        return groupedAggregators;
    }

    public int getCapacity()
    {
        return groupByHash.getCapacity();
    }

    /**
     * See {@link GroupByHash#getMaxGrowthSizeInBytes}. The states of the aggregations are not included.
     */
    public long getMaxHashGrowthSizeInBytes(int newGroups)
    {
        return groupByHash.getMaxGrowthSizeInBytes(newGroups);
    }

    /**
     * Writes the groups in the order of their ids, a range of groups at a time: the keys of the range, then its results
     * of each aggregation. Keys and results that vary in size, such as strings and arrays, can grow from a few bytes to
     * megabytes within a range, so they are written first, and the range ends at the group that fills the page. The
     * variable width data of a page exceeds the limit by no more than that of one group.
     */
    private class ConsecutiveGroupsResult
            implements WorkProcessor.Process<Page>
    {
        private final boolean releaseMemoryOnOutput;
        // whether to size the builder of the last page for the groups left, when every column is a bigint
        private final boolean sizeTail;
        private final int groupCount = groupByHash.getGroupCount();
        private final int[] variableWidthAggregatorIndexes;
        private final int[] fixedWidthAggregatorIndexes;
        // if both the keys and any results vary in size, each key is written with the results of its group
        private final boolean writeKeysWithResults;

        private PageBuilder pageBuilder;
        private int nextGroupId;

        public ConsecutiveGroupsResult(PageBuilder pageBuilder, boolean releaseMemoryOnOutput, boolean sizeBigintTail)
        {
            this.pageBuilder = requireNonNull(pageBuilder, "pageBuilder is null");
            this.releaseMemoryOnOutput = releaseMemoryOnOutput;
            this.sizeTail = sizeBigintTail && buildTypes().stream().allMatch(BIGINT::equals);
            this.variableWidthAggregatorIndexes = IntStream.range(0, groupedAggregators.size())
                    .filter(i -> groupedAggregators.get(i).getType().isFlatVariableWidth())
                    .toArray();
            this.fixedWidthAggregatorIndexes = IntStream.range(0, groupedAggregators.size())
                    .filter(i -> !groupedAggregators.get(i).getType().isFlatVariableWidth())
                    .toArray();
            this.writeKeysWithResults = variableWidthAggregatorIndexes.length > 0 && groupByOutputTypes.stream().anyMatch(Type::isFlatVariableWidth);
        }

        @Override
        public ProcessState<Page> process()
        {
            if (nextGroupId == groupCount) {
                return ProcessState.finished();
            }

            // BIGINT charges the same number of bytes even for nulls. A shorter
            // remainder therefore fits on the last page without changing any split.
            if (sizeTail && groupCount - nextGroupId < pageBuilder.getPositionCount()) {
                pageBuilder = new PageBuilder(groupCount - nextGroupId, buildTypes());
            }
            pageBuilder.reset();

            while (!pageBuilder.isFull() && nextGroupId < groupCount) {
                int count = min(calculateRangeSize(pageBuilder), groupCount - nextGroupId);
                if (variableWidthAggregatorIndexes.length > 0) {
                    count = appendVariableWidthResults(count);
                }
                if (!writeKeysWithResults) {
                    // variable width keys can end the range early
                    count = groupByHash.appendValuesTo(nextGroupId, count, pageBuilder);
                }
                for (int i : fixedWidthAggregatorIndexes) {
                    groupedAggregators.get(i).evaluate(nextGroupId, count, pageBuilder.getBlockBuilder(groupByChannels.length + i));
                }
                pageBuilder.declarePositions(count);
                nextGroupId += count;
            }

            // Update memory usage after producing each page of output
            if (releaseMemoryOnOutput) {
                updateMemory();
            }

            return ProcessState.ofResult(pageBuilder.build());
        }

        /**
         * Writes the variable width results, with the keys if they vary in size too, a group at a time. Returns the number of
         * groups written, which is less than {@code maxCount} if they fill the page.
         */
        private int appendVariableWidthResults(int maxCount)
        {
            int count = 0;
            while (count < maxCount && !pageBuilder.isFull()) {
                int groupId = nextGroupId + count;
                if (writeKeysWithResults) {
                    groupByHash.appendValuesTo(groupId, pageBuilder);
                }
                for (int i : variableWidthAggregatorIndexes) {
                    groupedAggregators.get(i).evaluate(groupId, pageBuilder.getBlockBuilder(groupByChannels.length + i));
                }
                count++;
            }
            return count;
        }
    }

    /**
     * The number of groups to add next to a page that is not full: at most half of what fits if they are as large as the
     * groups already in the page, so that a page of similar groups ends at the group that fills it.
     */
    private static int calculateRangeSize(PageBuilder pageBuilder)
    {
        if (pageBuilder.isEmpty()) {
            return 1;
        }
        long sizeInBytes = pageBuilder.getSizeInBytes();
        long averageGroupBytes = max(1, sizeInBytes / pageBuilder.getPositionCount());
        return clamp((DEFAULT_MAX_PAGE_SIZE_IN_BYTES - sizeInBytes) / 2 / averageGroupBytes, 1, MAX_OUTPUT_RANGE_GROUPS);
    }

    private WorkProcessor<Page> buildOrderedResult(IntIterator groupIds, PageBuilder pageBuilder, boolean appendRawHash)
    {
        BlockBuilder[] aggregationOutputs = new BlockBuilder[groupedAggregators.size()];
        int rawHashIndex = groupByChannels.length + groupedAggregators.size();
        return WorkProcessor.create(() -> {
            if (!groupIds.hasNext()) {
                return ProcessState.finished();
            }

            pageBuilder.reset();
            for (int i = 0; i < aggregationOutputs.length; i++) {
                aggregationOutputs[i] = pageBuilder.getBlockBuilder(groupByChannels.length + i);
            }
            BlockBuilder rawHashOutput = appendRawHash ? pageBuilder.getBlockBuilder(rawHashIndex) : null;

            while (!pageBuilder.isFull() && groupIds.hasNext()) {
                int groupId = groupIds.nextInt();

                groupByHash.appendValuesTo(groupId, pageBuilder);

                pageBuilder.declarePosition();
                for (int i = 0; i < aggregationOutputs.length; i++) {
                    groupedAggregators.get(i).evaluate(groupId, aggregationOutputs[i]);
                }

                if (appendRawHash) {
                    BIGINT.writeLong(rawHashOutput, groupByHash.getRawHash(groupId));
                }
            }

            return ProcessState.ofResult(pageBuilder.build());
        });
    }

    public List<Type> buildTypes()
    {
        ArrayList<Type> types = new ArrayList<>(groupByOutputTypes);
        for (GroupedAggregator groupedAggregator : groupedAggregators) {
            types.add(groupedAggregator.getType());
        }
        return types;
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
                Aggregator aggregator = aggregatorFactory.createAggregator();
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

    // the flat states of each aggregation, and where they are in the row
    private record FlatStates(Optional<FlatStateRows> rows, List<Optional<List<GroupedAccumulatorState>>> states, List<Optional<List<StatePlacement>>> placements)
    {
        private FlatStates
        {
            requireNonNull(rows, "rows is null");
            states = ImmutableList.copyOf(requireNonNull(states, "states is null"));
            placements = ImmutableList.copyOf(requireNonNull(placements, "placements is null"));
        }
    }
}
