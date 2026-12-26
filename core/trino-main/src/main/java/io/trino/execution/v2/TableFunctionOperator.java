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
import com.google.common.collect.ImmutableMap;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import io.trino.connector.CatalogHandle;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.PagesHashStrategy;
import io.trino.operator.PagesIndex;
import io.trino.operator.WorkProcessor;
import io.trino.operator.function.EmptyTableFunctionPartition;
import io.trino.operator.function.RegularTableFunctionPartition;
import io.trino.operator.function.RegularTableFunctionPartition.PassThroughColumnSpecification;
import io.trino.plugin.base.util.UncheckedCloser;
import io.trino.spi.Page;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.SortOrder;
import io.trino.spi.function.table.ConnectorTableFunctionHandle;
import io.trino.spi.function.table.TableFunctionDataProcessor;
import io.trino.spi.function.table.TableFunctionProcessorProvider;
import io.trino.spi.type.Type;
import io.trino.sql.planner.plan.PlanNodeId;
import jakarta.annotation.Nullable;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Supplier;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.trino.execution.SplitRunner.BlockedReason.OPERATOR;
import static io.trino.execution.v2.IndexedPages.compactExcessSlack;
import static io.trino.execution.v2.IndexedPages.sharedLeafBytes;
import static io.trino.operator.PositionSearcher.findEndPosition;
import static java.lang.Math.addExact;
import static java.util.Objects.requireNonNull;

/// Buffers and partitions table-argument input into a {@link PagesIndex} and
/// drives stock's {@link RegularTableFunctionPartition} and
/// {@link EmptyTableFunctionPartition} over V2's synchronous operator protocol.
public final class TableFunctionOperator
        implements Operator
{
    public static OperatorFactory createOperatorFactory(
            int operatorId,
            PlanNodeId planNodeId,
            TableFunctionProcessorProvider tableFunctionProvider,
            CatalogHandle catalogHandle,
            ConnectorTableFunctionHandle functionHandle,
            int properChannelsCount,
            int passThroughSourcesCount,
            List<List<Integer>> requiredChannels,
            Optional<Map<Integer, Integer>> markerChannels,
            List<PassThroughColumnSpecification> passThroughSpecifications,
            boolean pruneWhenEmpty,
            List<Integer> partitionChannels,
            List<Integer> sortChannels,
            List<SortOrder> sortOrders,
            List<Type> sourceTypes,
            int expectedPositions,
            PagesIndex.Factory pagesIndexFactory)
    {
        requireNonNull(planNodeId, "planNodeId is null");
        requireNonNull(tableFunctionProvider, "tableFunctionProvider is null");
        requireNonNull(catalogHandle, "catalogHandle is null");
        requireNonNull(functionHandle, "functionHandle is null");
        checkArgument(properChannelsCount >= 0, "properChannelsCount is negative");
        checkArgument(passThroughSourcesCount >= 0, "passThroughSourcesCount is negative");
        requireNonNull(requiredChannels, "requiredChannels is null");
        requireNonNull(markerChannels, "markerChannels is null");
        requireNonNull(passThroughSpecifications, "passThroughSpecifications is null");
        requireNonNull(partitionChannels, "partitionChannels is null");
        requireNonNull(sortChannels, "sortChannels is null");
        requireNonNull(sortOrders, "sortOrders is null");
        checkArgument(sortChannels.size() == sortOrders.size(), "Mismatched sort channels and orders");
        requireNonNull(sourceTypes, "sourceTypes is null");
        requireNonNull(pagesIndexFactory, "pagesIndexFactory is null");

        List<Type> types = ImmutableList.copyOf(sourceTypes);
        List<Integer> partitions = ImmutableList.copyOf(partitionChannels);
        List<PassThroughColumnSpecification> passThrough = ImmutableList.copyOf(passThroughSpecifications);
        List<Type> passThroughTypes = passThrough.stream()
                .map(spec -> types.get(spec.inputChannel()))
                .collect(toImmutableList());
        Config config = new Config(
                tableFunctionProvider,
                catalogHandle,
                functionHandle,
                properChannelsCount,
                passThroughSourcesCount,
                requiredChannels.stream().map(ImmutableList::copyOf).collect(toImmutableList()),
                markerChannels.map(ImmutableMap::copyOf),
                passThrough,
                passThroughTypes,
                pruneWhenEmpty,
                partitions,
                WindowOperator.sortKeyChannels(partitions, sortChannels),
                WindowOperator.sortKeyOrders(partitions, sortOrders),
                () -> pagesIndexFactory.newPagesIndex(types, expectedPositions));
        return new OperatorFactory(
                operatorId,
                planNodeId,
                TableFunctionOperator.class.getSimpleName(),
                context -> new TableFunctionOperator(context, config));
    }

    private record Config(
            TableFunctionProcessorProvider tableFunctionProvider,
            CatalogHandle catalogHandle,
            ConnectorTableFunctionHandle functionHandle,
            int properChannelsCount,
            int passThroughSourcesCount,
            List<List<Integer>> requiredChannels,
            Optional<Map<Integer, Integer>> markerChannels,
            List<PassThroughColumnSpecification> passThroughSpecifications,
            List<Type> passThroughTypes,
            boolean pruneWhenEmpty,
            List<Integer> partitionChannels,
            List<Integer> sortKeyChannels,
            List<SortOrder> sortKeyOrders,
            Supplier<PagesIndex> indexFactory) {}

    private final ExecutionContext context;
    private final Config config;
    private final ConnectorSession session;
    private final OperatorMemory memory;
    private final OperatorMemory.Allocation storage;
    private final LocalMemoryContext processorMemory;
    private final AggregatedMemoryContext partitionMemoryRoot;

    @Nullable
    private PagesIndex index;
    private long sharedLeafOverlap;
    @Nullable
    private TableFunctionDataProcessor activeProcessor;
    @Nullable
    private AggregatedMemoryContext activePartitionMemory;
    private boolean closed;

    private TableFunctionOperator(ExecutionContext context, Config config)
    {
        this.context = requireNonNull(context, "context is null");
        this.config = config;
        this.session = context.session().toConnectorSession(config.catalogHandle());
        this.memory = OperatorMemory.create(context);
        this.storage = memory.allocate("TableFunction");
        this.processorMemory = context.newLocalMemoryContext(TableFunctionOperator.class.getSimpleName() + "-TableFunctionDataProcessor");
        this.partitionMemoryRoot = context.newAggregatedMemoryContext();
    }

    @Override
    public long inputDemand(long downstream)
    {
        // Table function partitions must be buffered before sorting and evaluation.
        return Long.MAX_VALUE;
    }

    @Override
    public boolean process(Batch input, OperatorOutput output)
    {
        if (input.positionCount() == 0) {
            return true;
        }
        if (index == null) {
            index = config.indexFactory().get();
        }

        Page stable = input.stablePage();
        if (stable != null) {
            index.addPage(compactExcessSlack(stable));
            chargeIndex();
            return true;
        }

        Batch.CopiedPage copied = input.retainFinal(bytes -> storage.setAndWait(addExact(retainedBytes(), bytes)));
        Page page = copied.page();
        index.addPage(page);
        sharedLeafOverlap = addExact(sharedLeafOverlap, sharedLeafBytes(index, page, copied.retainedBytes()));
        chargeIndex();
        return true;
    }

    @Override
    public void finish(OperatorOutput output)
    {
        Throwable failure = null;
        try {
            if (index == null || index.getPositionCount() == 0) {
                if (!config.pruneWhenEmpty()) {
                    evaluateEmpty(output);
                }
                return;
            }

            if (index.getPositionCount() > 1 && !config.sortKeyChannels().isEmpty()) {
                index.sort(config.sortKeyChannels(), config.sortKeyOrders(), context.localMemoryContext());
                context.checkpoint();
            }

            int totalPositions = index.getPositionCount();
            if (config.partitionChannels().isEmpty()) {
                evaluatePartition(0, totalPositions, output);
                return;
            }

            PagesHashStrategy partitionStrategy = index.createPagesHashStrategy(config.partitionChannels());
            int start = 0;
            while (start < totalPositions) {
                context.checkpoint();
                int partitionEnd = findEndPosition(
                        start,
                        totalPositions,
                        (left, right) -> index.positionIdenticalToPosition(partitionStrategy, left, right));
                if (!evaluatePartition(start, partitionEnd, output)) {
                    return;
                }
                start = partitionEnd;
            }
        }
        catch (Throwable t) {
            failure = t;
            throw t;
        }
        finally {
            cleanupFinish(failure);
        }
    }

    private void cleanupFinish(@Nullable Throwable failure)
    {
        try (UncheckedCloser closer = UncheckedCloser.create()) {
            closer.register(this::dropIndex);
            closer.register(this::closePartition);
        }
        catch (Throwable closeFailure) {
            if (failure != null) {
                failure.addSuppressed(closeFailure);
                return;
            }
            throw closeFailure;
        }
    }

    @Override
    public void close()
    {
        if (closed) {
            return;
        }
        closed = true;
        try (UncheckedCloser closer = UncheckedCloser.create()) {
            closer.register(memory);
            closer.register(processorMemory::close);
            closer.register(partitionMemoryRoot::close);
            closer.register(this::dropIndex);
            closer.register(this::closePartition);
        }
    }

    private void evaluateEmpty(OperatorOutput output)
    {
        Throwable failure = null;
        try {
            TableFunctionDataProcessor processor = openProcessor();
            EmptyTableFunctionPartition partition = new EmptyTableFunctionPartition(
                    processor,
                    config.properChannelsCount(),
                    config.passThroughSourcesCount(),
                    config.passThroughTypes());
            drive(partition.toOutputPages(), output);
        }
        catch (Throwable t) {
            failure = t;
            throw t;
        }
        finally {
            closePartition(failure);
        }
    }

    private boolean evaluatePartition(int partitionStart, int partitionEnd, OperatorOutput output)
    {
        // One grandchild context per partition ensures RegularTableFunctionPartition's
        // local context is force-freed on any early stop, cancel, or exception.
        AggregatedMemoryContext partitionMemory = partitionMemoryRoot.newAggregatedMemoryContext();
        activePartitionMemory = partitionMemory;
        Throwable failure = null;
        try {
            TableFunctionDataProcessor processor = openProcessor();
            RegularTableFunctionPartition partition = new RegularTableFunctionPartition(
                    index,
                    partitionStart,
                    partitionEnd,
                    processor,
                    config.properChannelsCount(),
                    config.passThroughSourcesCount(),
                    config.requiredChannels(),
                    config.markerChannels(),
                    config.passThroughSpecifications(),
                    partitionMemory);
            return drive(partition.toOutputPages(), output);
        }
        catch (Throwable t) {
            failure = t;
            throw t;
        }
        finally {
            closePartition(failure);
        }
    }

    private boolean drive(WorkProcessor<Page> pages, OperatorOutput output)
    {
        while (true) {
            context.checkpoint();
            boolean ready = pages.process();
            context.waitForMemory();
            if (ready) {
                if (pages.isFinished()) {
                    return true;
                }
                Page page = pages.getResult();
                if (page.getPositionCount() > 0 && !context.emitOwned(output, page)) {
                    return false;
                }
            }
            else if (pages.isBlocked()) {
                // Wake-only wait matches stock WorkProcessorUtils so an exceptionally completed
                // processor future re-polls process() instead of propagating the raw future cause.
                // OperatorOutput.flush() is source-only in OperatorChain, so Operators cannot flush here.
                ListenableFuture<Void> blocked = pages.getBlockedFuture();
                if (!blocked.isDone()) {
                    SettableFuture<Void> wake = SettableFuture.create();
                    blocked.addListener(() -> wake.set(null), directExecutor());
                    context.await(wake, OPERATOR);
                }
            }
        }
    }

    private TableFunctionDataProcessor openProcessor()
    {
        TableFunctionDataProcessor processor = config.tableFunctionProvider().getDataProcessor(session, config.functionHandle(), processorMemory::setBytes);
        activeProcessor = processor;
        return processor;
    }

    private void closePartition(@Nullable Throwable failure)
    {
        try {
            closePartition();
        }
        catch (Throwable closeFailure) {
            if (failure != null) {
                failure.addSuppressed(closeFailure);
                return;
            }
            throw closeFailure;
        }
    }

    private void closePartition()
    {
        TableFunctionDataProcessor processor = activeProcessor;
        activeProcessor = null;
        AggregatedMemoryContext partitionMemory = activePartitionMemory;
        activePartitionMemory = null;
        try (UncheckedCloser closer = UncheckedCloser.create()) {
            if (partitionMemory != null) {
                closer.register(partitionMemory::close);
            }
            if (processor != null) {
                closer.register(() -> processorMemory.setBytes(0));
                closer.register(() -> closeProcessor(processor));
            }
        }
    }

    private static void closeProcessor(TableFunctionDataProcessor processor)
    {
        try {
            processor.close();
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private void chargeIndex()
    {
        long bytes = retainedBytes();
        if (bytes <= storage.bytes()) {
            storage.set(bytes);
            context.waitForMemory();
        }
        else {
            storage.reserve(bytes);
        }
    }

    private long retainedBytes()
    {
        return index == null ? 0 : index.getEstimatedSize().toBytes() - sharedLeafOverlap;
    }

    private void dropIndex()
    {
        index = null;
        sharedLeafOverlap = 0;
        storage.release();
    }
}
