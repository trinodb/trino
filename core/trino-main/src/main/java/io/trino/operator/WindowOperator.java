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
package io.trino.operator;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;
import com.google.common.collect.PeekingIterator;
import com.google.common.primitives.Ints;
import com.google.common.util.concurrent.ListenableFuture;
import io.airlift.stats.TDigest;
import io.trino.memory.context.CoarseGrainLocalMemoryContext;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.FlatSortCodecCompiler.CompiledSort;
import io.trino.operator.WorkProcessor.ProcessState;
import io.trino.operator.WorkProcessor.Transformation;
import io.trino.operator.WorkProcessor.TransformationState;
import io.trino.operator.window.FrameInfo;
import io.trino.operator.window.MappedWindowFunction;
import io.trino.operator.window.MemoryTrackingWindowFunction;
import io.trino.operator.window.Partitioner;
import io.trino.operator.window.PartitionerSupplier;
import io.trino.operator.window.PatternRecognitionPartitioner;
import io.trino.operator.window.WindowPartition;
import io.trino.plugin.base.metrics.TDigestHistogram;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.connector.SortOrder;
import io.trino.spi.function.WindowFunction;
import io.trino.spi.metrics.Metric;
import io.trino.spi.metrics.Metrics;
import io.trino.spi.type.FixedWidthType;
import io.trino.spi.type.Type;
import io.trino.spi.type.VariableWidthType;
import io.trino.spiller.Spiller;
import io.trino.spiller.SpillerFactory;
import io.trino.sql.gen.OrderingCompiler;
import io.trino.sql.planner.plan.PlanNodeId;
import jakarta.annotation.Nullable;

import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.stream.Collectors;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkPositionIndex;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Verify.verify;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterables.concat;
import static com.google.common.collect.Iterators.peekingIterator;
import static com.google.common.util.concurrent.Futures.immediateVoidFuture;
import static io.airlift.concurrent.MoreFutures.asVoid;
import static io.airlift.concurrent.MoreFutures.checkSuccess;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.memory.context.CoarseGrainLocalMemoryContext.DEFAULT_GRANULARITY;
import static io.trino.operator.FlatSortRowLayout.SHORT_STRING_MAX_LENGTH;
import static io.trino.operator.PositionSearcher.findEndPosition;
import static io.trino.operator.WorkProcessor.TransformationState.needsMoreData;
import static io.trino.spi.connector.SortOrder.ASC_NULLS_LAST;
import static io.trino.sql.planner.plan.FrameBoundType.FOLLOWING;
import static io.trino.sql.planner.plan.FrameBoundType.PRECEDING;
import static io.trino.sql.planner.plan.WindowFrameType.RANGE;
import static io.trino.util.MergeSortedPages.mergeSortedPages;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.util.Collections.nCopies;
import static java.util.Objects.requireNonNull;

public class WindowOperator
        implements Operator
{
    private static final int MAX_BATCH_ROWS = 128;

    public static class WindowOperatorFactory
            implements OperatorFactory
    {
        private final int operatorId;
        private final PlanNodeId planNodeId;
        private final List<Type> sourceTypes;
        private final List<Integer> outputChannels;
        private final List<WindowFunctionDefinition> windowFunctionDefinitions;
        private final List<Integer> partitionChannels;
        private final List<Integer> preGroupedChannels;
        private final List<Integer> sortChannels;
        private final List<SortOrder> sortOrder;
        private final int preSortedChannelPrefix;
        private final int expectedPositions;
        private boolean closed;
        private final PagesIndex.Factory pagesIndexFactory;
        private final boolean spillEnabled;
        private final SpillerFactory spillerFactory;
        private final OrderingCompiler orderingCompiler;
        private final List<Type> measureTypes;
        private final PartitionerSupplier partitionerSupplier;
        // null when the rows are sorted with a pages index
        @Nullable
        private final CompiledSort flatSort;

        public WindowOperatorFactory(
                int operatorId,
                PlanNodeId planNodeId,
                List<? extends Type> sourceTypes,
                List<Integer> outputChannels,
                List<WindowFunctionDefinition> windowFunctionDefinitions,
                List<Integer> partitionChannels,
                List<Integer> preGroupedChannels,
                List<Integer> sortChannels,
                List<SortOrder> sortOrder,
                int preSortedChannelPrefix,
                int expectedPositions,
                PagesIndex.Factory pagesIndexFactory,
                boolean spillEnabled,
                SpillerFactory spillerFactory,
                OrderingCompiler orderingCompiler,
                List<Type> measureTypes,
                PartitionerSupplier partitionerSupplier,
                boolean flatSortBufferEnabled,
                FlatSortCodecCompiler flatSortCodecCompiler)
        {
            this(operatorId,
                    planNodeId,
                    sourceTypes,
                    outputChannels,
                    windowFunctionDefinitions,
                    partitionChannels,
                    preGroupedChannels,
                    sortChannels,
                    sortOrder,
                    preSortedChannelPrefix,
                    expectedPositions,
                    pagesIndexFactory,
                    spillEnabled,
                    spillerFactory,
                    orderingCompiler,
                    measureTypes,
                    partitionerSupplier,
                    planFlatSort(flatSortBufferEnabled, flatSortCodecCompiler, sourceTypes, partitionChannels, preGroupedChannels, sortChannels, sortOrder, preSortedChannelPrefix, spillEnabled));
        }

        private WindowOperatorFactory(
                int operatorId,
                PlanNodeId planNodeId,
                List<? extends Type> sourceTypes,
                List<Integer> outputChannels,
                List<WindowFunctionDefinition> windowFunctionDefinitions,
                List<Integer> partitionChannels,
                List<Integer> preGroupedChannels,
                List<Integer> sortChannels,
                List<SortOrder> sortOrder,
                int preSortedChannelPrefix,
                int expectedPositions,
                PagesIndex.Factory pagesIndexFactory,
                boolean spillEnabled,
                SpillerFactory spillerFactory,
                OrderingCompiler orderingCompiler,
                List<Type> measureTypes,
                PartitionerSupplier partitionerSupplier,
                @Nullable CompiledSort flatSort)
        {
            requireNonNull(sourceTypes, "sourceTypes is null");
            requireNonNull(planNodeId, "planNodeId is null");
            requireNonNull(outputChannels, "outputChannels is null");
            requireNonNull(windowFunctionDefinitions, "windowFunctionDefinitions is null");
            requireNonNull(partitionChannels, "partitionChannels is null");
            requireNonNull(preGroupedChannels, "preGroupedChannels is null");
            checkArgument(partitionChannels.containsAll(preGroupedChannels), "preGroupedChannels must be a subset of partitionChannels");
            requireNonNull(sortChannels, "sortChannels is null");
            requireNonNull(sortOrder, "sortOrder is null");
            requireNonNull(pagesIndexFactory, "pagesIndexFactory is null");
            requireNonNull(spillerFactory, "spillerFactory is null");
            requireNonNull(orderingCompiler, "orderingCompiler is null");
            checkArgument(sortChannels.size() == sortOrder.size(), "Must have same number of sort channels as sort orders");
            checkArgument(preSortedChannelPrefix <= sortChannels.size(), "Cannot have more pre-sorted channels than specified sorted channels");
            checkArgument(preSortedChannelPrefix == 0 || ImmutableSet.copyOf(preGroupedChannels).equals(ImmutableSet.copyOf(partitionChannels)), "preSortedChannelPrefix can only be greater than zero if all partition channels are pre-grouped");
            requireNonNull(measureTypes, "measureTypes is null");
            requireNonNull(partitionerSupplier, "partitionerSupplier is null");

            this.pagesIndexFactory = pagesIndexFactory;
            this.operatorId = operatorId;
            this.planNodeId = planNodeId;
            this.sourceTypes = ImmutableList.copyOf(sourceTypes);
            this.outputChannels = ImmutableList.copyOf(outputChannels);
            this.windowFunctionDefinitions = ImmutableList.copyOf(windowFunctionDefinitions);
            this.partitionChannels = ImmutableList.copyOf(partitionChannels);
            this.preGroupedChannels = ImmutableList.copyOf(preGroupedChannels);
            this.sortChannels = ImmutableList.copyOf(sortChannels);
            this.sortOrder = ImmutableList.copyOf(sortOrder);
            this.preSortedChannelPrefix = preSortedChannelPrefix;
            this.expectedPositions = expectedPositions;
            this.spillEnabled = spillEnabled;
            this.spillerFactory = spillerFactory;
            this.orderingCompiler = orderingCompiler;
            this.measureTypes = measureTypes;
            this.partitionerSupplier = partitionerSupplier;
            this.flatSort = flatSort;
        }

        /**
         * The flat sort of the rows by partition and then by sort order, or null when it is disabled, the input is
         * already partly or fully grouped or ordered, there is nothing to sort by, or it does not support the sort
         * specification. It is also null for a window without partition channels when spill is disabled: the input is then
         * one partition, and holding both the flat rows and their sorted copy could fail a query that otherwise fits in
         * memory.
         */
        @Nullable
        private static CompiledSort planFlatSort(
                boolean flatSortBufferEnabled,
                FlatSortCodecCompiler flatSortCodecCompiler,
                List<? extends Type> sourceTypes,
                List<Integer> partitionChannels,
                List<Integer> preGroupedChannels,
                List<Integer> sortChannels,
                List<SortOrder> sortOrder,
                int preSortedChannelPrefix,
                boolean spillEnabled)
        {
            if (!flatSortBufferEnabled || !preGroupedChannels.isEmpty() || preSortedChannelPrefix > 0) {
                return null;
            }
            if (partitionChannels.isEmpty() && (sortChannels.isEmpty() || !spillEnabled)) {
                return null;
            }
            return flatSortCodecCompiler.compile(
                            ImmutableList.copyOf(sourceTypes),
                            ImmutableList.copyOf(concat(partitionChannels, sortChannels)),
                            ImmutableList.copyOf(concat(nCopies(partitionChannels.size(), ASC_NULLS_LAST), sortOrder)))
                    .orElse(null);
        }

        @Override
        public Operator createOperator(DriverContext driverContext)
        {
            checkState(!closed, "Factory is already closed");

            OperatorContext operatorContext = driverContext.addOperatorContext(operatorId, planNodeId, WindowOperator.class.getSimpleName());
            return new WindowOperator(
                    operatorContext,
                    sourceTypes,
                    outputChannels,
                    windowFunctionDefinitions,
                    partitionChannels,
                    preGroupedChannels,
                    sortChannels,
                    sortOrder,
                    preSortedChannelPrefix,
                    expectedPositions,
                    pagesIndexFactory,
                    spillEnabled,
                    spillerFactory,
                    orderingCompiler,
                    measureTypes,
                    partitionerSupplier.get(operatorContext.aggregateUserMemoryContext()),
                    flatSort);
        }

        @Override
        public void noMoreOperators()
        {
            closed = true;
        }

        @Override
        public OperatorFactory duplicate()
        {
            return new WindowOperatorFactory(
                    operatorId,
                    planNodeId,
                    sourceTypes,
                    outputChannels,
                    windowFunctionDefinitions,
                    partitionChannels,
                    preGroupedChannels,
                    sortChannels,
                    sortOrder,
                    preSortedChannelPrefix,
                    expectedPositions,
                    pagesIndexFactory,
                    spillEnabled,
                    spillerFactory,
                    orderingCompiler,
                    measureTypes,
                    partitionerSupplier,
                    flatSort);
        }
    }

    private final OperatorContext operatorContext;
    private final List<Type> outputTypes;
    private final int[] outputChannels;
    private final List<MappedWindowFunction> windowFunctions;
    private final List<MemoryTrackingWindowFunction> memoryTrackingFunctions;
    private final LocalMemoryContext windowFunctionsMemoryContext;
    private final List<FrameInfo> frames;
    private final TDigest indexSizes = new TDigest();
    private final TDigest indexRows = new TDigest();
    private final TDigest partitionRows = new TDigest();
    private long indexCount;

    // not present when the rows are sorted with a pages index and spill is disabled
    private final Optional<SpillableTransformation> spillableTransformation;

    private final WorkProcessor<Page> outputPages;
    private final PageBuffer pageBuffer = new PageBuffer();

    private final Partitioner partitioner;

    WindowOperator(
            OperatorContext operatorContext,
            List<Type> sourceTypes,
            List<Integer> outputChannels,
            List<WindowFunctionDefinition> windowFunctionDefinitions,
            List<Integer> partitionChannels,
            List<Integer> preGroupedChannels,
            List<Integer> sortChannels,
            List<SortOrder> sortOrder,
            int preSortedChannelPrefix,
            int expectedPositions,
            PagesIndex.Factory pagesIndexFactory,
            boolean spillEnabled,
            SpillerFactory spillerFactory,
            OrderingCompiler orderingCompiler,
            List<Type> measureTypes,
            Partitioner partitioner,
            @Nullable CompiledSort flatSort)
    {
        requireNonNull(operatorContext, "operatorContext is null");
        requireNonNull(outputChannels, "outputChannels is null");
        requireNonNull(windowFunctionDefinitions, "windowFunctionDefinitions is null");
        checkArgument(
                windowFunctionDefinitions.stream().allMatch(definition -> definition.getFrameInfo().isPresent()) ||
                        windowFunctionDefinitions.stream().allMatch(definition -> definition.getFrameInfo().isEmpty()),
                "FrameInfo must be equally present or empty for all window functions");
        requireNonNull(partitionChannels, "partitionChannels is null");
        requireNonNull(preGroupedChannels, "preGroupedChannels is null");
        checkArgument(partitionChannels.containsAll(preGroupedChannels), "preGroupedChannels must be a subset of partitionChannels");
        requireNonNull(sortChannels, "sortChannels is null");
        requireNonNull(sortOrder, "sortOrder is null");
        requireNonNull(pagesIndexFactory, "pagesIndexFactory is null");
        requireNonNull(spillerFactory, "spillerFactory is null");
        checkArgument(sortChannels.size() == sortOrder.size(), "Must have same number of sort channels as sort orders");
        checkArgument(preSortedChannelPrefix <= sortChannels.size(), "Cannot have more pre-sorted channels than specified sorted channels");
        checkArgument(preSortedChannelPrefix == 0 || ImmutableSet.copyOf(preGroupedChannels).equals(ImmutableSet.copyOf(partitionChannels)), "preSortedChannelPrefix can only be greater than zero if all partition channels are pre-grouped");
        requireNonNull(measureTypes, "measureTypes is null");
        requireNonNull(partitioner, "partitioner is null");
        checkArgument(
                windowFunctionDefinitions.stream().noneMatch(definition -> definition.getFrameInfo().isEmpty()) || partitioner instanceof PatternRecognitionPartitioner,
                "Missing FrameInfo for a window function outside pattern recognition context");

        this.operatorContext = operatorContext;
        this.outputChannels = Ints.toArray(outputChannels);
        this.windowFunctions = windowFunctionDefinitions.stream()
                .map(WindowFunctionDefinition::createWindowFunction)
                .collect(toImmutableList());
        this.memoryTrackingFunctions = windowFunctions.stream()
                .map(MappedWindowFunction::getMemoryTrackingFunction)
                .flatMap(Optional::stream)
                .collect(toImmutableList());
        this.windowFunctionsMemoryContext = new CoarseGrainLocalMemoryContext(operatorContext.aggregateUserMemoryContext().newLocalMemoryContext(WindowFunction.class.getSimpleName()), DEFAULT_GRANULARITY);
        for (MemoryTrackingWindowFunction function : memoryTrackingFunctions) {
            function.setMemoryUpdater(this::updateWindowFunctionsMemoryUsage);
        }
        if (windowFunctionDefinitions.stream().anyMatch(definition -> definition.getFrameInfo().isPresent())) {
            this.frames = windowFunctionDefinitions.stream()
                    .map(functionDefinition -> functionDefinition.getFrameInfo().get())
                    .collect(toImmutableList());
        }
        else {
            this.frames = ImmutableList.of();
        }

        ImmutableList.Builder<Type> outputTypes = ImmutableList.builder();
        outputTypes.addAll(outputChannels.stream()
                .map(sourceTypes::get)
                .collect(Collectors.toList()));
        outputTypes.addAll(measureTypes);
        outputTypes.addAll(windowFunctionDefinitions.stream()
                .map(WindowFunctionDefinition::getType)
                .collect(Collectors.toList()));
        this.outputTypes = outputTypes.build();

        List<Integer> unGroupedPartitionChannels = partitionChannels.stream()
                .filter(channel -> !preGroupedChannels.contains(channel))
                .collect(toImmutableList());
        List<Integer> preSortedChannels = sortChannels.stream()
                .limit(preSortedChannelPrefix)
                .collect(toImmutableList());

        List<Integer> unGroupedOrderChannels = ImmutableList.copyOf(concat(unGroupedPartitionChannels, sortChannels));
        List<SortOrder> unGroupedOrdering = ImmutableList.copyOf(concat(nCopies(unGroupedPartitionChannels.size(), ASC_NULLS_LAST), sortOrder));

        List<Integer> orderChannels;
        List<SortOrder> ordering;
        if (preSortedChannelPrefix > 0) {
            // This already implies that set(preGroupedChannels) == set(partitionChannels) (enforced with checkArgument)
            orderChannels = ImmutableList.copyOf(Iterables.skip(sortChannels, preSortedChannelPrefix));
            ordering = ImmutableList.copyOf(Iterables.skip(sortOrder, preSortedChannelPrefix));
        }
        else {
            // Otherwise, we need to sort by the unGroupedPartitionChannels and all original sort channels
            orderChannels = unGroupedOrderChannels;
            ordering = unGroupedOrdering;
        }

        PagesIndexWithHashStrategies inMemoryPagesIndexWithHashStrategies = new PagesIndexWithHashStrategies(
                pagesIndexFactory,
                sourceTypes,
                expectedPositions,
                preGroupedChannels,
                unGroupedPartitionChannels,
                preSortedChannels,
                sortChannels,
                windowFunctionDefinitions);

        if (flatSort != null) {
            // without pre-grouped channels, the order channels are the partition channels and then the sort channels
            this.spillableTransformation = Optional.of(new FlatSortPagesToPagesIndexes(
                    flatSort,
                    new SortedPagesToPagesIndexes(inMemoryPagesIndexWithHashStrategies, partitionChannels),
                    unGroupedOrderChannels,
                    unGroupedOrdering,
                    spillEnabled,
                    spillerFactory,
                    orderingCompiler));
            this.outputPages = pageBuffer.pages()
                    .flatTransform(spillableTransformation.get())
                    .flatMap(this::pagesIndexToWindowPartitions)
                    .transform(new WindowPartitionsToOutputPages());
        }
        else if (spillEnabled) {
            PagesIndexWithHashStrategies mergedPagesIndexWithHashStrategies = new PagesIndexWithHashStrategies(
                    pagesIndexFactory,
                    sourceTypes,
                    expectedPositions,
                    // merged pages are grouped on all partition channels
                    partitionChannels,
                    ImmutableList.of(),
                    // merged pages are pre sorted on all sort channels
                    sortChannels,
                    sortChannels,
                    windowFunctionDefinitions);

            List<Type> unGroupedOrderTypes = unGroupedOrderChannels.stream()
                    .map(sourceTypes::get)
                    .collect(toImmutableList());
            this.spillableTransformation = Optional.of(new SpillablePagesToPagesIndexes(
                    inMemoryPagesIndexWithHashStrategies,
                    mergedPagesIndexWithHashStrategies,
                    sourceTypes,
                    orderChannels,
                    ordering,
                    spillerFactory,
                    orderingCompiler.compilePageWithPositionComparator(unGroupedOrderTypes, unGroupedOrderChannels, unGroupedOrdering)));

            this.outputPages = pageBuffer.pages()
                    .flatTransform(spillableTransformation.get())
                    .flatMap(this::pagesIndexToWindowPartitions)
                    .transform(new WindowPartitionsToOutputPages());
        }
        else {
            this.spillableTransformation = Optional.empty();
            this.outputPages = pageBuffer.pages()
                    .transform(new PagesToPagesIndexes(inMemoryPagesIndexWithHashStrategies, orderChannels, ordering))
                    .flatMap(this::pagesIndexToWindowPartitions)
                    .transform(new WindowPartitionsToOutputPages());
        }

        this.partitioner = partitioner;
    }

    @Override
    public OperatorContext getOperatorContext()
    {
        return operatorContext;
    }

    @Override
    public void finish()
    {
        pageBuffer.finish();
    }

    @Override
    public boolean isFinished()
    {
        return outputPages.isFinished();
    }

    @Override
    public ListenableFuture<Void> isBlocked()
    {
        // We can block e.g. because of self-triggered spill
        if (outputPages.isBlocked()) {
            return outputPages.getBlockedFuture();
        }

        return NOT_BLOCKED;
    }

    @Override
    public boolean needsInput()
    {
        return pageBuffer.isEmpty() && !pageBuffer.isFinished();
    }

    @Override
    public void addInput(Page page)
    {
        pageBuffer.add(page);
    }

    @Override
    public Page getOutput()
    {
        if (!outputPages.process()) {
            return null;
        }

        if (outputPages.isFinished()) {
            return null;
        }

        return outputPages.getResult();
    }

    @Override
    public ListenableFuture<Void> startMemoryRevoke()
    {
        return spillableTransformation.get().spill();
    }

    @Override
    public void finishMemoryRevoke()
    {
        spillableTransformation.get().finishRevokeMemory();
    }

    private void updateWindowFunctionsMemoryUsage()
    {
        if (memoryTrackingFunctions.isEmpty()) {
            return;
        }
        long bytes = 0;
        for (MemoryTrackingWindowFunction function : memoryTrackingFunctions) {
            bytes += function.getEstimatedSize();
        }
        windowFunctionsMemoryContext.setBytes(bytes);
    }

    private static class PagesIndexWithHashStrategies
    {
        final PagesIndex pagesIndex;
        final PagesHashStrategy preGroupedPartitionHashStrategy;
        final PagesHashStrategy unGroupedPartitionHashStrategy;
        final PagesHashStrategy preSortedPartitionHashStrategy;
        final PagesHashStrategy peerGroupHashStrategy;
        final int[] preGroupedPartitionChannels;
        final Map<FrameBoundKey, PagesIndexComparator> frameBoundComparators;

        PagesIndexWithHashStrategies(
                PagesIndex.Factory pagesIndexFactory,
                List<Type> sourceTypes,
                int expectedPositions,
                List<Integer> preGroupedPartitionChannels,
                List<Integer> unGroupedPartitionChannels,
                List<Integer> preSortedChannels,
                List<Integer> sortChannels,
                List<WindowFunctionDefinition> windowFunctionDefinitions)
        {
            this.pagesIndex = pagesIndexFactory.newPagesIndex(sourceTypes, expectedPositions);
            this.preGroupedPartitionHashStrategy = pagesIndex.createPagesHashStrategy(preGroupedPartitionChannels);
            this.unGroupedPartitionHashStrategy = pagesIndex.createPagesHashStrategy(unGroupedPartitionChannels);
            this.preSortedPartitionHashStrategy = pagesIndex.createPagesHashStrategy(preSortedChannels);
            this.peerGroupHashStrategy = pagesIndex.createPagesHashStrategy(sortChannels);
            this.preGroupedPartitionChannels = Ints.toArray(preGroupedPartitionChannels);
            this.frameBoundComparators = createFrameBoundComparators(pagesIndex, windowFunctionDefinitions);
        }
    }

    /**
     * Create comparators necessary for seeking frame start or frame end for window functions with frame type RANGE.
     * Whenever a frame bound is specified as RANGE X PRECEDING or RANGE X FOLLOWING,
     * a dedicated comparator is created to compare sort key values with expected frame bound values.
     */
    public static Map<FrameBoundKey, PagesIndexComparator> createFrameBoundComparators(PagesIndex pagesIndex, List<WindowFunctionDefinition> windowFunctionDefinitions)
    {
        ImmutableMap.Builder<FrameBoundKey, PagesIndexComparator> builder = ImmutableMap.builder();

        for (int i = 0; i < windowFunctionDefinitions.size(); i++) {
            Optional<FrameInfo> frame = windowFunctionDefinitions.get(i).getFrameInfo();
            if (frame.isPresent() && frame.get().getType() == RANGE) {
                FrameInfo frameInfo = frame.get();
                if (frameInfo.getStartType() == PRECEDING || frameInfo.getStartType() == FOLLOWING) {
                    PagesIndexComparator comparator = pagesIndex.createChannelComparator(frameInfo.getSortKeyChannelForStartComparison(), frameInfo.getStartChannel());
                    builder.put(new FrameBoundKey(i, FrameBoundKey.Type.START), comparator);
                }
                if (frameInfo.getEndType() == PRECEDING || frameInfo.getEndType() == FOLLOWING) {
                    PagesIndexComparator comparator = pagesIndex.createChannelComparator(frameInfo.getSortKeyChannelForEndComparison(), frameInfo.getEndChannel());
                    builder.put(new FrameBoundKey(i, FrameBoundKey.Type.END), comparator);
                }
            }
        }

        return builder.buildOrThrow();
    }

    public static class FrameBoundKey
    {
        private final int functionIndex;
        private final Type type;

        public enum Type
        {
            START,
            END,
        }

        public FrameBoundKey(int functionIndex, Type type)
        {
            this.functionIndex = functionIndex;
            this.type = requireNonNull(type, "type is null");
        }

        @Override
        public boolean equals(Object o)
        {
            if (this == o) {
                return true;
            }
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            FrameBoundKey that = (FrameBoundKey) o;
            return functionIndex == that.functionIndex &&
                    type == that.type;
        }

        @Override
        public int hashCode()
        {
            return Objects.hash(functionIndex, type);
        }
    }

    private class PagesToPagesIndexes
            implements Transformation<Page, PagesIndexWithHashStrategies>
    {
        final PagesIndexWithHashStrategies pagesIndexWithHashStrategies;
        @Nullable
        final PagesIndexOrdering pagesIndexOrdering; // null when ordering channels is empty
        final LocalMemoryContext memoryContext;

        boolean resetPagesIndex;
        int pendingInputPosition;

        PagesToPagesIndexes(
                PagesIndexWithHashStrategies pagesIndexWithHashStrategies,
                List<Integer> orderChannels,
                List<SortOrder> ordering)
        {
            this.pagesIndexWithHashStrategies = pagesIndexWithHashStrategies;
            if (orderChannels.isEmpty()) {
                pagesIndexOrdering = null;
            }
            else {
                pagesIndexOrdering = pagesIndexWithHashStrategies.pagesIndex.createPagesIndexComparator(orderChannels, ordering);
            }
            this.memoryContext = operatorContext.aggregateUserMemoryContext().newLocalMemoryContext(PagesToPagesIndexes.class.getSimpleName());
        }

        @Override
        public TransformationState<PagesIndexWithHashStrategies> process(Page pendingInput)
        {
            if (resetPagesIndex) {
                pagesIndexWithHashStrategies.pagesIndex.clear();
                updateMemoryUsage();
                resetPagesIndex = false;
            }

            boolean finishing = pendingInput == null;
            if (finishing && pagesIndexWithHashStrategies.pagesIndex.getPositionCount() == 0) {
                memoryContext.close();
                return TransformationState.finished();
            }

            if (!finishing) {
                pendingInputPosition = updatePagesIndex(pagesIndexWithHashStrategies, pendingInput, pendingInputPosition, Optional.empty());
                updateMemoryUsage();
            }

            // If we have unused input or are finishing, then we have buffered a full group
            if (finishing || pendingInputPosition < pendingInput.getPositionCount()) {
                sortPagesIndexIfNecessary(pagesIndexWithHashStrategies.pagesIndex, pagesIndexWithHashStrategies.preSortedPartitionHashStrategy, pagesIndexOrdering, memoryContext);
                resetPagesIndex = true;
                return TransformationState.ofResult(pagesIndexWithHashStrategies, false);
            }

            pendingInputPosition = 0;
            return TransformationState.needsMoreData();
        }

        void updateMemoryUsage()
        {
            memoryContext.setBytes(pagesIndexWithHashStrategies.pagesIndex.getEstimatedSize().toBytes());
        }
    }

    private WorkProcessor<WindowPartition> pagesIndexToWindowPartitions(PagesIndexWithHashStrategies pagesIndexWithHashStrategies)
    {
        PagesIndex pagesIndex = pagesIndexWithHashStrategies.pagesIndex;

        // pagesIndex contains the full grouped & sorted data for one or more partitions

        indexCount++;
        indexSizes.add(pagesIndex.getEstimatedSize().toBytes());
        indexRows.add(pagesIndex.getPositionCount());

        return WorkProcessor.create(new WorkProcessor.Process<>()
        {
            int partitionStart;

            @Override
            public ProcessState<WindowPartition> process()
            {
                if (partitionStart == pagesIndex.getPositionCount()) {
                    for (MemoryTrackingWindowFunction function : memoryTrackingFunctions) {
                        function.release();
                    }
                    updateWindowFunctionsMemoryUsage();
                    return ProcessState.finished();
                }

                int partitionEnd = findGroupEnd(pagesIndex, pagesIndexWithHashStrategies.unGroupedPartitionHashStrategy, partitionStart);

                WindowPartition partition = partitioner.createPartition(
                        pagesIndex,
                        partitionStart,
                        partitionEnd,
                        outputChannels,
                        windowFunctions,
                        frames,
                        pagesIndexWithHashStrategies.peerGroupHashStrategy,
                        pagesIndexWithHashStrategies.frameBoundComparators,
                        operatorContext.aggregateUserMemoryContext());

                partitionRows.add(partitionEnd - partitionStart);
                partitionStart = partitionEnd;
                return ProcessState.ofResult(partition);
            }
        });
    }

    private class WindowPartitionsToOutputPages
            implements Transformation<WindowPartition, Page>
    {
        final PageBuilder pageBuilder;
        final int maxBatchRows;

        WindowPartitionsToOutputPages()
        {
            pageBuilder = new PageBuilder(outputTypes);
            boolean fixedWidthResults = outputTypes.subList(outputChannels.length, outputTypes.size()).stream()
                    .allMatch(FixedWidthType.class::isInstance);
            // The size of a variable width result is not known before it is computed, so check the page after each row.
            // Fixed width values are not counted, because one batch of them exceeds the page size only by a little.
            maxBatchRows = fixedWidthResults ? MAX_BATCH_ROWS : 1;
        }

        @Override
        public TransformationState<Page> process(WindowPartition partition)
        {
            boolean finishing = partition == null;
            if (finishing) {
                if (pageBuilder.isEmpty()) {
                    return TransformationState.finished();
                }

                // Output the remaining page if we have anything buffered
                Page page = pageBuilder.build();
                pageBuilder.reset();
                return TransformationState.ofResult(page, false);
            }

            while (!pageBuilder.isFull() && partition.hasNext()) {
                partition.processNextRows(pageBuilder, min(maxBatchRows, Integer.MAX_VALUE - pageBuilder.getPositionCount()));
            }
            updateWindowFunctionsMemoryUsage();
            if (!pageBuilder.isFull()) {
                return needsMoreData();
            }

            Page page = pageBuilder.build();
            pageBuilder.reset();
            return TransformationState.ofResult(page, !partition.hasNext());
        }
    }

    private interface SpillableTransformation
            extends Transformation<Page, WorkProcessor<PagesIndexWithHashStrategies>>
    {
        ListenableFuture<Void> spill();

        void finishRevokeMemory();

        void close();
    }

    private class SpillablePagesToPagesIndexes
            implements SpillableTransformation
    {
        final PagesIndexWithHashStrategies inMemoryPagesIndexWithHashStrategies;
        final PagesIndexWithHashStrategies mergedPagesIndexWithHashStrategies;
        @Nullable
        final PagesIndexOrdering inMemoryPagesIndexOrdering; // null when ordering channels is empty
        final List<Type> sourceTypes;
        final LocalMemoryContext localRevocableMemoryContext;
        final LocalMemoryContext localUserMemoryContext;
        final SpillerFactory spillerFactory;
        final PageWithPositionComparator pageWithPositionComparator;

        boolean spillingWhenConvertingRevocableMemory;
        boolean resetPagesIndex;
        int pendingInputPosition;

        Optional<Page> currentSpillGroupRowPage;
        Optional<Spiller> spiller;
        // Spill can be trigger by Driver, by us or both. `spillInProgress` is not empty when spill was triggered but not `finishMemoryRevoke()` yet
        Optional<ListenableFuture<Void>> spillInProgress = Optional.empty();

        SpillablePagesToPagesIndexes(
                PagesIndexWithHashStrategies inMemoryPagesIndexWithHashStrategies,
                PagesIndexWithHashStrategies mergedPagesIndexWithHashStrategies,
                List<Type> sourceTypes,
                List<Integer> orderChannels,
                List<SortOrder> ordering,
                SpillerFactory spillerFactory,
                PageWithPositionComparator pageWithPositionComparator)
        {
            this.inMemoryPagesIndexWithHashStrategies = inMemoryPagesIndexWithHashStrategies;
            this.mergedPagesIndexWithHashStrategies = mergedPagesIndexWithHashStrategies;
            this.sourceTypes = sourceTypes;
            if (orderChannels.isEmpty()) {
                this.inMemoryPagesIndexOrdering = null;
            }
            else {
                this.inMemoryPagesIndexOrdering = inMemoryPagesIndexWithHashStrategies.pagesIndex.createPagesIndexComparator(orderChannels, ordering);
            }
            this.localUserMemoryContext = operatorContext.aggregateUserMemoryContext().newLocalMemoryContext(SpillablePagesToPagesIndexes.class.getSimpleName());
            this.localRevocableMemoryContext = operatorContext.aggregateRevocableMemoryContext().newLocalMemoryContext(SpillablePagesToPagesIndexes.class.getSimpleName());
            this.spillerFactory = spillerFactory;
            this.pageWithPositionComparator = pageWithPositionComparator;

            this.currentSpillGroupRowPage = Optional.empty();
            this.spiller = Optional.empty();
        }

        @Override
        public TransformationState<WorkProcessor<PagesIndexWithHashStrategies>> process(Page pendingInput)
        {
            if (spillingWhenConvertingRevocableMemory) {
                // Spill could already be finished by Driver (via WindowOperator#finishMemoryRevoke), but finishRevokeMemory will take care of that
                finishRevokeMemory();
                spillingWhenConvertingRevocableMemory = false;
                return fullGroupBuffered();
            }

            if (resetPagesIndex) {
                inMemoryPagesIndexWithHashStrategies.pagesIndex.clear();
                currentSpillGroupRowPage = Optional.empty();

                closeSpiller();

                updateMemoryUsage(false);
                resetPagesIndex = false;
            }

            boolean finishing = pendingInput == null;
            if (finishing && inMemoryPagesIndexWithHashStrategies.pagesIndex.getPositionCount() == 0 && spiller.isEmpty()) {
                localRevocableMemoryContext.close();
                localUserMemoryContext.close();
                return TransformationState.finished();
            }

            if (!finishing) {
                pendingInputPosition = updatePagesIndex(inMemoryPagesIndexWithHashStrategies, pendingInput, pendingInputPosition, currentSpillGroupRowPage);
            }

            // If we have unused input or are finishing, then we have buffered a full group
            if (finishing || pendingInputPosition < pendingInput.getPositionCount()) {
                return fullGroupBuffered();
            }

            updateMemoryUsage(true);
            pendingInputPosition = 0;
            return needsMoreData();
        }

        void closeSpiller()
        {
            spiller.ifPresent(Spiller::close);
            spiller = Optional.empty();
        }

        @Override
        public void close()
        {
            inMemoryPagesIndexWithHashStrategies.pagesIndex.clear();
            mergedPagesIndexWithHashStrategies.pagesIndex.clear();
            closeSpiller();
        }

        TransformationState<WorkProcessor<PagesIndexWithHashStrategies>> fullGroupBuffered()
        {
            // Convert revocable memory to user memory as inMemoryPagesIndexWithHashStrategies holds on to memory so we no longer can revoke
            if (localRevocableMemoryContext.getBytes() > 0) {
                if (spiller.isEmpty()) {
                    // No spill happened, try to build result from memory. Revocable memory needs to be converted to user memory as producing output stage is no longer revocable.
                    long currentRevocableBytes = localRevocableMemoryContext.getBytes();
                    localRevocableMemoryContext.setBytes(0);
                    if (!localUserMemoryContext.trySetBytes(localUserMemoryContext.getBytes() + currentRevocableBytes)) {
                        // TODO: this might fail (even though we have just released memory), but we don't
                        // have a proper way to atomically convert memory reservations
                        localRevocableMemoryContext.setBytes(currentRevocableBytes);
                        spillingWhenConvertingRevocableMemory = true;
                        return TransformationState.blocked(spill());
                    }
                }
                else {
                    // Spill happened previously - spill current in-memory data
                    spillingWhenConvertingRevocableMemory = true;
                    return TransformationState.blocked(spill());
                }
            }

            sortPagesIndexIfNecessary(inMemoryPagesIndexWithHashStrategies.pagesIndex, inMemoryPagesIndexWithHashStrategies.preSortedPartitionHashStrategy, inMemoryPagesIndexOrdering, localUserMemoryContext);
            resetPagesIndex = true;
            return TransformationState.ofResult(unspill(), false);
        }

        @Override
        public ListenableFuture<Void> spill()
        {
            if (spillInProgress.isPresent()) {
                // Spill can be triggered first in SpillablePagesToPagesIndexes#process(..) and then by Driver (via WindowOperator#startMemoryRevoke)
                return spillInProgress.get();
            }

            if (localRevocableMemoryContext.getBytes() == 0) {
                // This must be stale revoke request
                spillInProgress = Optional.of(immediateVoidFuture());
                return spillInProgress.get();
            }

            if (spiller.isEmpty()) {
                spiller = Optional.of(spillerFactory.create(
                        sourceTypes,
                        operatorContext.getSpillContext(),
                        operatorContext.newAggregateUserMemoryContext()));
            }

            verify(inMemoryPagesIndexWithHashStrategies.pagesIndex.getPositionCount() > 0);
            sortPagesIndexIfNecessary(inMemoryPagesIndexWithHashStrategies.pagesIndex, inMemoryPagesIndexWithHashStrategies.preSortedPartitionHashStrategy, inMemoryPagesIndexOrdering, localUserMemoryContext);
            PeekingIterator<Page> sortedPages = peekingIterator(inMemoryPagesIndexWithHashStrategies.pagesIndex.getSortedPages());
            Page anyPage = sortedPages.peek();
            verify(anyPage.getPositionCount() != 0, "PagesIndex.getSortedPages returned an empty page");
            currentSpillGroupRowPage = Optional.of(anyPage.getSingleValuePage(/* any */ 0));
            spillInProgress = Optional.of(asVoid(spiller.get().spill(sortedPages)));

            return spillInProgress.get();
        }

        @Override
        public void finishRevokeMemory()
        {
            if (spillInProgress.isEmpty()) {
                // Same spill iteration can be finished first by Driver (via WindowOperator#finishMemoryRevoke) and then by SpillablePagesToPagesIndexes#process(..)
                return;
            }

            checkSuccess(spillInProgress.get(), "spilling failed");
            spillInProgress = Optional.empty();

            // No memory to reclaim
            if (localRevocableMemoryContext.getBytes() == 0) {
                return;
            }

            inMemoryPagesIndexWithHashStrategies.pagesIndex.clear();
            updateMemoryUsage(false);
        }

        WorkProcessor<PagesIndexWithHashStrategies> unspill()
        {
            if (spiller.isEmpty()) {
                return WorkProcessor.fromIterable(ImmutableList.of(inMemoryPagesIndexWithHashStrategies));
            }

            List<WorkProcessor<Page>> sortedStreams = ImmutableList.<WorkProcessor<Page>>builder()
                    .addAll(spiller.get().getSpills().stream()
                            .map(WorkProcessor::fromIterator)
                            .collect(toImmutableList()))
                    .add(WorkProcessor.fromIterator(inMemoryPagesIndexWithHashStrategies.pagesIndex.getSortedPages()))
                    .build();

            WorkProcessor<Page> mergedPages = mergeSortedPages(
                    sortedStreams,
                    pageWithPositionComparator,
                    sourceTypes,
                    OptionalLong.empty(),
                    operatorContext.aggregateUserMemoryContext(),
                    operatorContext.getDriverContext().getYieldSignal());

            return mergedPages.transform(new PagesToPagesIndexes(mergedPagesIndexWithHashStrategies, ImmutableList.of(), ImmutableList.of()));
        }

        void updateMemoryUsage(boolean revocablePagesIndex)
        {
            long pagesIndexBytes = inMemoryPagesIndexWithHashStrategies.pagesIndex.getEstimatedSize().toBytes();
            if (revocablePagesIndex) {
                verify(inMemoryPagesIndexWithHashStrategies.pagesIndex.getPositionCount() > 0);
                localUserMemoryContext.setBytes(0);
                localRevocableMemoryContext.setBytes(pagesIndexBytes);
            }
            else {
                localRevocableMemoryContext.setBytes(0L);
                localUserMemoryContext.setBytes(pagesIndexBytes);
            }
        }
    }

    /**
     * Sorts the input by partition and sort order with a {@link FlatSortBuffer}, spilling sorted runs of it when its
     * memory is revoked, and reads the sorted rows into a pages index that holds whole partitions.
     */
    private class FlatSortPagesToPagesIndexes
            implements SpillableTransformation
    {
        final CompiledSort flatSort;
        final SortedPagesToPagesIndexes sortedPagesToPagesIndexes;
        final List<Type> sourceTypes;
        final List<Integer> orderChannels;
        final List<SortOrder> ordering;
        final boolean spillEnabled;
        final SpillerFactory spillerFactory;
        final OrderingCompiler orderingCompiler;
        // the user memory is accounted for by the sorted pages to pages indexes
        final LocalMemoryContext localRevocableMemoryContext;

        FlatSortBuffer flatSortBuffer;
        boolean spillingWhenConvertingRevocableMemory;
        boolean sorted;

        Optional<Spiller> spiller = Optional.empty();
        // Spill can be triggered by Driver, by us or both. `spillInProgress` is not empty when spill was triggered but not `finishMemoryRevoke()` yet
        Optional<ListenableFuture<Void>> spillInProgress = Optional.empty();

        FlatSortPagesToPagesIndexes(
                CompiledSort flatSort,
                SortedPagesToPagesIndexes sortedPagesToPagesIndexes,
                List<Integer> orderChannels,
                List<SortOrder> ordering,
                boolean spillEnabled,
                SpillerFactory spillerFactory,
                OrderingCompiler orderingCompiler)
        {
            this.flatSort = flatSort;
            this.sortedPagesToPagesIndexes = sortedPagesToPagesIndexes;
            this.sourceTypes = flatSort.rowLayout().types();
            this.orderChannels = orderChannels;
            this.ordering = ordering;
            this.spillEnabled = spillEnabled;
            this.spillerFactory = spillerFactory;
            this.orderingCompiler = orderingCompiler;
            this.localRevocableMemoryContext = operatorContext.aggregateRevocableMemoryContext().newLocalMemoryContext(FlatSortPagesToPagesIndexes.class.getSimpleName());
            this.flatSortBuffer = new FlatSortBuffer(flatSort);
        }

        @Override
        public TransformationState<WorkProcessor<PagesIndexWithHashStrategies>> process(Page pendingInput)
        {
            if (spillingWhenConvertingRevocableMemory) {
                // Spill could already be finished by Driver (via WindowOperator#finishMemoryRevoke), but finishRevokeMemory will take care of that
                finishRevokeMemory();
                spillingWhenConvertingRevocableMemory = false;
                return toPagesIndexes(mergeSpilledPages());
            }

            if (sorted) {
                // the partitions of all the sorted rows are processed
                close();
                return TransformationState.finished();
            }

            if (pendingInput != null) {
                // the buffer copies the rows, so the page is not retained
                // TODO: avoid expanding dictionary and run-length encoded values into each row: a window, unlike ORDER BY,
                // can run without a remote exchange that already flattens them
                flatSortBuffer.addPage(pendingInput);
                updateMemoryUsage();
                return needsMoreData();
            }

            if (flatSortBuffer.positionCount() == 0 && spiller.isEmpty()) {
                close();
                return TransformationState.finished();
            }

            if (localRevocableMemoryContext.getBytes() > 0 && (spiller.isPresent() || !tryConvertRevocableMemory())) {
                // Spill happened previously, or the sorted rows cannot be read from memory - spill current in-memory data
                spillingWhenConvertingRevocableMemory = true;
                return TransformationState.blocked(spill());
            }

            if (spiller.isPresent()) {
                return toPagesIndexes(mergeSpilledPages());
            }
            return toPagesIndexes(sortInMemory());
        }

        TransformationState<WorkProcessor<PagesIndexWithHashStrategies>> toPagesIndexes(WorkProcessor<Page> sortedPages)
        {
            sorted = true;
            return TransformationState.ofResult(sortedPages.transform(sortedPagesToPagesIndexes), false);
        }

        /**
         * Reserves the rows, which are no longer revocable once they are sorted for output, as user memory. The sort
         * cannot run in less working memory, and the rows stay in the buffer while a copy of them is gathered into the
         * pages index, so the larger of the two is reserved with them and the empty pages index.
         */
        boolean tryConvertRevocableMemory()
        {
            long rowBytes = localRevocableMemoryContext.getBytes();
            localRevocableMemoryContext.setBytes(0);
            // TODO: reserve only what the largest partition needs instead of a copy of all rows, so that inputs with small
            // partitions do not spill once they exceed about half the memory limit
            if (sortedPagesToPagesIndexes.tryReserveMemory(rowBytes + max(flatSortBuffer.maxSortScratchBytes(), estimateCopyBytes(rowBytes)))) {
                return true;
            }
            // TODO: this might fail (even though we have just released memory), but we don't
            // have a proper way to atomically convert memory reservations
            localRevocableMemoryContext.setBytes(rowBytes);
            return false;
        }

        WorkProcessor<Page> sortInMemory()
        {
            sortedPagesToPagesIndexes.sortRows(flatSortBuffer, spillEnabled);
            long rowBytes = flatSortBuffer.retainedSizeInBytes();
            // without spill there is nothing to fall back to, so the copy is not reserved
            sortedPagesToPagesIndexes.setSourceMemory(rowBytes, spillEnabled ? estimateCopyBytes(rowBytes) : 0);

            Iterator<Page> sortedPages = flatSortBuffer.sortedPages();
            return WorkProcessor.create(new WorkProcessor.Process<Page>()
            {
                int remainingPositions = flatSortBuffer.positionCount();

                @Override
                public ProcessState<Page> process()
                {
                    if (remainingPositions == 0) {
                        sortedPagesToPagesIndexes.releaseReservation();
                        return ProcessState.finished();
                    }
                    Page page = sortedPages.next();
                    remainingPositions -= page.getPositionCount();
                    if (remainingPositions == 0) {
                        // the sorted pages are copies, so the rows are not needed while the last partitions are processed
                        flatSortBuffer.release();
                    }
                    sortedPagesToPagesIndexes.setSourceAndPendingPageMemory(remainingPositions == 0 ? 0 : rowBytes, page);
                    return ProcessState.ofResult(page);
                }
            }).yielding(operatorContext.getDriverContext().getYieldSignal()::isSet);
        }

        /**
         * Estimates the memory of a compact copy of the rows in blocks. A copy is mostly smaller than the rows, which also
         * have sort entries, but a block stores the bytes of a short string outside its slot, and the blocks of each page
         * have headers. The estimate can be low for short strings and sparse nulls in arrays and maps, and for variants.
         */
        long estimateCopyBytes(long rowBytes)
        {
            // the fields of a row type are columns of their own
            List<FlatSortRowLayout.Column> columns = flatSort.rowLayout().columns();
            long variableWidthColumns = columns.stream().filter(column -> column.type() instanceof VariableWidthType).count();
            return rowBytes + flatSortBuffer.positionCount() * (columns.size() + variableWidthColumns * SHORT_STRING_MAX_LENGTH);
        }

        WorkProcessor<Page> mergeSpilledPages()
        {
            List<WorkProcessor<Page>> sortedStreams = spiller.orElseThrow().getSpills().stream()
                    .map(WorkProcessor::fromIterator)
                    .collect(toImmutableList());
            if (sortedStreams.size() == 1) {
                return sortedStreams.getFirst().yielding(operatorContext.getDriverContext().getYieldSignal()::isSet);
            }

            List<Type> orderTypes = orderChannels.stream()
                    .map(sourceTypes::get)
                    .collect(toImmutableList());

            return mergeSortedPages(
                    sortedStreams,
                    orderingCompiler.compilePageWithPositionComparator(orderTypes, orderChannels, ordering),
                    sourceTypes,
                    OptionalLong.empty(),
                    operatorContext.aggregateUserMemoryContext(),
                    operatorContext.getDriverContext().getYieldSignal());
        }

        @Override
        public ListenableFuture<Void> spill()
        {
            if (spillInProgress.isPresent()) {
                // Spill can be triggered first in FlatSortPagesToPagesIndexes#process(..) and then by Driver (via WindowOperator#startMemoryRevoke)
                return spillInProgress.get();
            }

            if (localRevocableMemoryContext.getBytes() == 0) {
                // This must be stale revoke request
                spillInProgress = Optional.of(immediateVoidFuture());
                return spillInProgress.get();
            }

            if (spiller.isEmpty()) {
                spiller = Optional.of(spillerFactory.create(
                        sourceTypes,
                        operatorContext.getSpillContext(),
                        operatorContext.newAggregateUserMemoryContext()));
            }

            verify(flatSortBuffer.positionCount() > 0);
            // the working memory is freed before the sort returns, and the user memory limit, which a revoke can run close
            // to, does not apply to revocable memory
            flatSortBuffer.sort(localRevocableMemoryContext);
            spillInProgress = Optional.of(asVoid(spiller.get().spill(flatSortBuffer.sortedPages())));

            return spillInProgress.get();
        }

        @Override
        public void finishRevokeMemory()
        {
            if (spillInProgress.isEmpty()) {
                // Same spill iteration can be finished first by Driver (via WindowOperator#finishMemoryRevoke) and then by FlatSortPagesToPagesIndexes#process(..)
                return;
            }

            checkSuccess(spillInProgress.get(), "spilling failed");
            spillInProgress = Optional.empty();

            // No memory to reclaim
            if (localRevocableMemoryContext.getBytes() == 0) {
                return;
            }

            // a sorted buffer cannot take more rows
            flatSortBuffer.release();
            flatSortBuffer = new FlatSortBuffer(flatSort);
            updateMemoryUsage();
        }

        void updateMemoryUsage()
        {
            long bufferBytes = flatSortBuffer.retainedSizeInBytes();
            if (spillEnabled && flatSortBuffer.positionCount() > 0) {
                sortedPagesToPagesIndexes.setUnsortedRowsMemory(0);
                localRevocableMemoryContext.setBytes(bufferBytes);
            }
            else {
                localRevocableMemoryContext.setBytes(0);
                sortedPagesToPagesIndexes.setUnsortedRowsMemory(bufferBytes);
            }
        }

        @Override
        public void close()
        {
            sortedPagesToPagesIndexes.close();
            flatSortBuffer.release();
            localRevocableMemoryContext.close();
            spiller.ifPresent(Spiller::close);
            spiller = Optional.empty();
        }
    }

    /**
     * Reads pages sorted by partition into a pages index that holds only whole partitions: a page is cut at the start of
     * its last partition, which can continue in the next page, and that partition starts the next index.
     * <p>
     * One memory context, which only this class updates, holds the memory of the rows that the pages are gathered from, of
     * a gathered page that is not in the index yet, and of the index. With spill enabled, it holds at least the memory
     * reserved for the rows and a copy of them until the last page is in the index: another driver could take memory that
     * is released earlier, and this operator can no longer spill when it needs it again.
     */
    private class SortedPagesToPagesIndexes
            implements Transformation<Page, PagesIndexWithHashStrategies>
    {
        // has no pre-grouped channels, so its ungrouped channels are the partition channels
        final PagesIndexWithHashStrategies pagesIndexWithHashStrategies;
        final int[] partitionChannels;
        final LocalMemoryContext memoryContext;

        // the least memory to hold until the last page is in the index, or 0 when nothing is reserved
        long reservedBytes;
        // memory of the rows that the sorted pages are gathered from
        long sourceBytes;
        // memory of the gathered page that is not in the pages index yet
        long pendingPageBytes;
        boolean resetPagesIndex;
        int pendingInputPosition;

        SortedPagesToPagesIndexes(PagesIndexWithHashStrategies pagesIndexWithHashStrategies, List<Integer> partitionChannels)
        {
            this.pagesIndexWithHashStrategies = pagesIndexWithHashStrategies;
            this.partitionChannels = Ints.toArray(partitionChannels);
            this.memoryContext = operatorContext.aggregateUserMemoryContext().newLocalMemoryContext(SortedPagesToPagesIndexes.class.getSimpleName());
        }

        @Override
        public TransformationState<PagesIndexWithHashStrategies> process(Page pendingInput)
        {
            PagesIndex pagesIndex = pagesIndexWithHashStrategies.pagesIndex;
            if (resetPagesIndex) {
                // the memory is updated when the next rows are added, or closed when there are none
                pagesIndex.clear();
                resetPagesIndex = false;
            }

            if (pendingInput == null) {
                if (pagesIndex.getPositionCount() == 0) {
                    memoryContext.close();
                    return TransformationState.finished();
                }
                return wholePartitionsBuffered();
            }

            if (pendingInputPosition == 0) {
                Page partitionPage = pendingInput.getColumns(partitionChannels);
                int lastPartitionStart = findLastGroupStart(partitionPage, pagesIndexWithHashStrategies.unGroupedPartitionHashStrategy);
                if (lastPartitionStart > 0) {
                    addRows(pendingInput, 0, lastPartitionStart);
                    pendingInputPosition = lastPartitionStart;
                    return wholePartitionsBuffered();
                }
                // the page is all one partition, and so are the rows the previous page left in the index
                if (pagesIndex.getPositionCount() > 0 && !pagesIndex.positionIdenticalToRow(pagesIndexWithHashStrategies.unGroupedPartitionHashStrategy, 0, 0, partitionPage)) {
                    return wholePartitionsBuffered();
                }
            }

            addRows(pendingInput, pendingInputPosition, pendingInput.getPositionCount());
            pendingInputPosition = 0;
            return needsMoreData();
        }

        TransformationState<PagesIndexWithHashStrategies> wholePartitionsBuffered()
        {
            resetPagesIndex = true;
            return TransformationState.ofResult(pagesIndexWithHashStrategies, false);
        }

        void addRows(Page page, int startPosition, int endPosition)
        {
            // the region retains the whole page
            pagesIndexWithHashStrategies.pagesIndex.addPage(page.getRegion(startPosition, endPosition - startPosition));
            pendingPageBytes = 0;
            updateMemoryUsage();
        }

        /**
         * Sets the memory of the rows while they are added to the sort, or 0 while they are revocable.
         */
        void setUnsortedRowsMemory(long unsortedRowsBytes)
        {
            memoryContext.setBytes(unsortedRowsBytes);
        }

        /**
         * Reserves memory for the rows and for sorting and copying them, on top of the empty pages index.
         */
        boolean tryReserveMemory(long bytes)
        {
            return memoryContext.trySetBytes(bytes + pagesIndexBytes());
        }

        void sortRows(FlatSortBuffer flatSortBuffer, boolean memoryReserved)
        {
            LocalMemoryContext scratchMemoryContext = memoryContext;
            if (memoryReserved) {
                // the reservation holds the sort's working memory, so the sort charges it to a context of its own
                scratchMemoryContext = newSimpleAggregatedMemoryContext().newLocalMemoryContext(SortedPagesToPagesIndexes.class.getSimpleName());
            }
            flatSortBuffer.sort(scratchMemoryContext);
        }

        void setSourceMemory(long sourceBytes, long reservedCopyBytes)
        {
            this.sourceBytes = sourceBytes;
            reservedBytes = reservedCopyBytes == 0 ? 0 : sourceBytes + reservedCopyBytes + pagesIndexBytes();
            updateMemoryUsage();
        }

        void setSourceAndPendingPageMemory(long sourceBytes, Page pendingPage)
        {
            this.sourceBytes = sourceBytes;
            pendingPageBytes = min(pendingPage.getSizeInBytes(), pendingPage.getRetainedSizeInBytes());
            updateMemoryUsage();
        }

        void releaseReservation()
        {
            reservedBytes = 0;
            updateMemoryUsage();
        }

        void updateMemoryUsage()
        {
            if (!memoryContext.trySetBytes(memoryBytes())) {
                // the sorted pages can retain much more than their rows
                pagesIndexWithHashStrategies.pagesIndex.compact();
                memoryContext.setBytes(memoryBytes());
            }
        }

        long memoryBytes()
        {
            return max(reservedBytes, sourceBytes + pendingPageBytes + pagesIndexBytes());
        }

        long pagesIndexBytes()
        {
            return pagesIndexWithHashStrategies.pagesIndex.getEstimatedSize().toBytes();
        }

        void close()
        {
            pagesIndexWithHashStrategies.pagesIndex.clear();
            memoryContext.close();
        }
    }

    private int updatePagesIndex(PagesIndexWithHashStrategies pagesIndexWithHashStrategies, Page page, int startPosition, Optional<Page> currentSpillGroupRowPage)
    {
        checkArgument(page.getPositionCount() > startPosition);

        // TODO: Fix pagesHashStrategy to allow specifying channels for comparison, it currently requires us to rearrange the right side blocks in consecutive channel order
        Page preGroupedPage = page.getColumns(pagesIndexWithHashStrategies.preGroupedPartitionChannels);

        PagesIndex pagesIndex = pagesIndexWithHashStrategies.pagesIndex;
        PagesHashStrategy preGroupedPartitionHashStrategy = pagesIndexWithHashStrategies.preGroupedPartitionHashStrategy;
        if (currentSpillGroupRowPage.isPresent()) {
            if (!preGroupedPartitionHashStrategy.rowIdenticalToRow(0, currentSpillGroupRowPage.get().getColumns(pagesIndexWithHashStrategies.preGroupedPartitionChannels), startPosition, preGroupedPage)) {
                return startPosition;
            }
        }

        if (pagesIndex.getPositionCount() == 0 || pagesIndex.positionIdenticalToRow(preGroupedPartitionHashStrategy, 0, startPosition, preGroupedPage)) {
            // Find the position where the pre-grouped columns change
            int groupEnd = findGroupEnd(preGroupedPage, preGroupedPartitionHashStrategy, startPosition);

            // Add the section of the page that contains values for the current group
            pagesIndex.addPage(page.getRegion(startPosition, groupEnd - startPosition));

            if (page.getPositionCount() - groupEnd > 0) {
                // Save the remaining page, which may contain multiple partitions
                return groupEnd;
            }
            // Page fully consumed
            return page.getPositionCount();
        }
        // We had previous results buffered, but the remaining page starts with new group values
        return startPosition;
    }

    private static void sortPagesIndexIfNecessary(PagesIndex pagesIndex, PagesHashStrategy preSortedPartitionHashStrategy, @Nullable PagesIndexOrdering pagesIndexOrdering, LocalMemoryContext memoryContext)
    {
        if (pagesIndex.getPositionCount() > 1 && pagesIndexOrdering != null) {
            pagesIndex.sortPresortedGroups(pagesIndexOrdering, preSortedPartitionHashStrategy, memoryContext);
        }
    }

    // Assumes input grouped on relevant pagesHashStrategy columns
    private static int findGroupEnd(Page page, PagesHashStrategy pagesHashStrategy, int startPosition)
    {
        checkArgument(page.getPositionCount() > 0, "Must have at least one position");
        checkPositionIndex(startPosition, page.getPositionCount(), "startPosition out of bounds");

        return findEndPosition(startPosition, page.getPositionCount(), (firstPosition, secondPosition) -> pagesHashStrategy.rowIdenticalToRow(firstPosition, page, secondPosition, page));
    }

    // Assumes input grouped on relevant pagesHashStrategy columns
    private static int findLastGroupStart(Page page, PagesHashStrategy pagesHashStrategy)
    {
        int lastPosition = page.getPositionCount() - 1;
        if (pagesHashStrategy.rowIdenticalToRow(0, page, lastPosition, page)) {
            return 0;
        }
        // search the positions in reverse, so the last group is the first one
        int reversedGroupEnd = findEndPosition(0, page.getPositionCount(), (firstPosition, secondPosition) -> pagesHashStrategy.rowIdenticalToRow(lastPosition - firstPosition, page, lastPosition - secondPosition, page));
        return page.getPositionCount() - reversedGroupEnd;
    }

    // Assumes input grouped on relevant pagesHashStrategy columns
    private static int findGroupEnd(PagesIndex pagesIndex, PagesHashStrategy pagesHashStrategy, int startPosition)
    {
        checkArgument(pagesIndex.getPositionCount() > 0, "Must have at least one position");
        checkPositionIndex(startPosition, pagesIndex.getPositionCount(), "startPosition out of bounds");

        return findEndPosition(startPosition, pagesIndex.getPositionCount(), (firstPosition, secondPosition) -> pagesIndex.positionIdenticalToPosition(pagesHashStrategy, firstPosition, secondPosition));
    }

    @Override
    public void close()
    {
        // Drivers that built no index report nothing, so the count of each distribution leaves them out
        if (indexCount > 0) {
            ImmutableMap.Builder<String, Metric<?>> metrics = ImmutableMap.builder();
            metrics.put("Index size distribution (bytes)", new TDigestHistogram(indexSizes));
            metrics.put("Index rows distribution", new TDigestHistogram(indexRows));
            metrics.put("Indexes per driver distribution", TDigestHistogram.fromValue(indexCount));
            // A driver that fails before its first partition has an index but no partitions
            if (partitionRows.getCount() > 0) {
                metrics.put("Partition rows distribution", new TDigestHistogram(partitionRows));
            }
            operatorContext.setLatestMetrics(new Metrics(metrics.buildOrThrow()));
        }
        spillableTransformation.ifPresent(SpillableTransformation::close);
    }

    @VisibleForTesting
    boolean usesFlatSortBuffer()
    {
        return spillableTransformation.filter(FlatSortPagesToPagesIndexes.class::isInstance).isPresent();
    }
}
