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

import com.google.common.collect.ImmutableList;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.trino.Session;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.metadata.Split;
import io.trino.metadata.TableHandle;
import io.trino.operator.WorkProcessor.ProcessState;
import io.trino.operator.WorkProcessor.TransformationState;
import io.trino.operator.project.PageProcessor;
import io.trino.operator.project.PageProcessorMetrics;
import io.trino.spi.Page;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorTableCredentials;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.connector.EmptyPageSource;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.metrics.Metrics;
import io.trino.spi.type.Type;
import io.trino.split.EmptySplit;
import io.trino.split.PageSourceProvider;
import io.trino.split.PageSourceProviderFactory;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintDynamicFilter;
import jakarta.annotation.Nullable;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.LongConsumer;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.concurrent.MoreFutures.toListenableFuture;
import static io.trino.SystemSessionProperties.isSourcePagesValidationEnabled;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.operator.WorkProcessor.TransformationState.finished;
import static io.trino.operator.WorkProcessor.TransformationState.ofResult;
import static io.trino.operator.project.MergePages.mergePages;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.NANOSECONDS;

public class ScanFilterAndProjectOperator
        implements WorkProcessorSourceOperator
{
    private final PageSourceProvider pageSourceProvider;
    private final WorkProcessor<Page> pages;
    private final PageProcessorMetrics pageProcessorMetrics = new PageProcessorMetrics();

    @Nullable
    private ConnectorPageSource pageSource;

    private long processedPositions;
    private long processedBytes;
    private long physicalBytes;
    private long physicalPositions;
    private long readTimeNanos;
    private long dynamicFilterSplitsProcessed;
    private Metrics metrics = Metrics.EMPTY;
    private boolean released;

    private ScanFilterAndProjectOperator(
            OperatorContext operatorContext,
            DriverYieldSignal yieldSignal,
            WorkProcessor<Split> split,
            PageSourceProvider pageSourceProvider,
            PageProcessor pageProcessor,
            TableHandle table,
            Optional<ConnectorTableCredentials> tableCredentials,
            List<ColumnHandle> columns,
            DynamicFilter dynamicFilter,
            List<Type> types,
            DataSize minOutputPageSize,
            int minOutputPageRowCount)
    {
        this.pageSourceProvider = requireNonNull(pageSourceProvider, "pageSourceProvider is null");
        pages = split.flatTransform(
                new SplitToPages(
                        operatorContext.getSession(),
                        yieldSignal,
                        pageSourceProvider,
                        pageProcessor,
                        table,
                        tableCredentials,
                        columns,
                        dynamicFilter,
                        types,
                        operatorContext.aggregateUserMemoryContext(),
                        minOutputPageSize,
                        minOutputPageRowCount));
    }

    @Override
    public DataSize getPhysicalInputDataSize()
    {
        return DataSize.ofBytes(physicalBytes);
    }

    @Override
    public long getPhysicalInputPositions()
    {
        return physicalPositions;
    }

    @Override
    public DataSize getInputDataSize()
    {
        return DataSize.ofBytes(processedBytes);
    }

    @Override
    public long getInputPositions()
    {
        return processedPositions;
    }

    @Override
    public Duration getReadTime()
    {
        return new Duration(readTimeNanos, NANOSECONDS);
    }

    @Override
    public long getDynamicFilterSplitsProcessed()
    {
        return dynamicFilterSplitsProcessed;
    }

    @Override
    public Metrics getConnectorMetrics()
    {
        return metrics;
    }

    @Override
    public Metrics getMetrics()
    {
        return pageProcessorMetrics.getMetrics();
    }

    @Override
    public WorkProcessor<Page> getOutputPages()
    {
        return pages;
    }

    @Override
    public void close()
    {
        try {
            if (pageSource != null) {
                pageSource.close();
                metrics = pageSource.getMetrics();
            }
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        finally {
            if (!released) {
                released = true;
                pageSourceProvider.release();
            }
        }
    }

    private class SplitToPages
            implements WorkProcessor.Transformation<Split, WorkProcessor<Page>>
    {
        final Session session;
        final DriverYieldSignal yieldSignal;
        final PageSourceProvider pageSourceProvider;
        final PageProcessor pageProcessor;
        final TableHandle table;
        final Optional<ConnectorTableCredentials> tableCredentials;
        final List<ColumnHandle> columns;
        final DynamicFilter dynamicFilter;
        final List<Type> types;
        final LocalMemoryContext pageSourceMemoryContext;
        final LocalMemoryContext memoryContext;
        final AggregatedMemoryContext localAggregatedMemoryContext;
        final LocalMemoryContext outputMemoryContext;
        final DataSize minOutputPageSize;
        final int minOutputPageRowCount;

        SplitToPages(
                Session session,
                DriverYieldSignal yieldSignal,
                PageSourceProvider pageSourceProvider,
                PageProcessor pageProcessor,
                TableHandle table,
                Optional<ConnectorTableCredentials> tableCredentials,
                List<ColumnHandle> columns,
                DynamicFilter dynamicFilter,
                List<Type> types,
                AggregatedMemoryContext aggregatedMemoryContext,
                DataSize minOutputPageSize,
                int minOutputPageRowCount)
        {
            this.session = requireNonNull(session, "session is null");
            this.yieldSignal = requireNonNull(yieldSignal, "yieldSignal is null");
            this.pageSourceProvider = requireNonNull(pageSourceProvider, "pageSourceProvider is null");
            this.pageProcessor = requireNonNull(pageProcessor, "pageProcessor is null");
            this.table = requireNonNull(table, "table is null");
            this.tableCredentials = requireNonNull(tableCredentials, "tableCredentials is null");
            this.columns = ImmutableList.copyOf(requireNonNull(columns, "columns is null"));
            this.dynamicFilter = requireNonNull(dynamicFilter, "dynamicFilter is null");
            this.types = ImmutableList.copyOf(requireNonNull(types, "types is null"));
            this.pageSourceMemoryContext = aggregatedMemoryContext.newLocalMemoryContext(ScanFilterAndProjectOperator.class.getSimpleName() + "-ConnectorPageSource");
            this.memoryContext = aggregatedMemoryContext.newLocalMemoryContext(ScanFilterAndProjectOperator.class.getSimpleName());
            this.localAggregatedMemoryContext = newSimpleAggregatedMemoryContext();
            this.outputMemoryContext = localAggregatedMemoryContext.newLocalMemoryContext(ScanFilterAndProjectOperator.class.getSimpleName());
            this.minOutputPageSize = requireNonNull(minOutputPageSize, "minOutputPageSize is null");
            this.minOutputPageRowCount = minOutputPageRowCount;
        }

        @Override
        public TransformationState<WorkProcessor<Page>> process(Split split)
        {
            if (split == null) {
                memoryContext.close();
                return finished();
            }

            checkState(pageSource == null, "Table scan split already set");

            if (!dynamicFilter.getCurrentPredicate().isAll()) {
                dynamicFilterSplitsProcessed++;
            }

            ConnectorPageSource source;
            if (split.getConnectorSplit() instanceof EmptySplit) {
                source = new EmptyPageSource();
            }
            else {
                source = pageSourceProvider.createPageSource(session, split, table, tableCredentials, columns, dynamicFilter, pageSourceMemoryContext::setBytes);
            }

            pageSource = source;
            return ofResult(processPageSource());
        }

        WorkProcessor<Page> processPageSource()
        {
            ConnectorSession connectorSession = session.toConnectorSession();
            return WorkProcessor
                    .create(new ConnectorPageSourceToPages())
                    .yielding(yieldSignal::isSet)
                    .flatMap(page -> {
                        WorkProcessor<Page> workProcessor = pageProcessor.createWorkProcessor(
                                connectorSession,
                                outputMemoryContext,
                                pageProcessorMetrics,
                                page);
                        // Note this is monitoring the original source page not the result page
                        return workProcessor.withProcessStateMonitor(new ProcessedBytesMonitor(page, bytes -> processedBytes += bytes));
                    })
                    .transformProcessor(processor -> mergePages(types, minOutputPageSize.toBytes(), minOutputPageRowCount, processor, localAggregatedMemoryContext))
                    .blocking(() -> memoryContext.setBytes(localAggregatedMemoryContext.getBytes()));
        }
    }

    static class ProcessedBytesMonitor
            implements Consumer<ProcessState<Page>>
    {
        private final SourcePage page;
        private final LongConsumer processedBytesConsumer;
        private long localProcessedBytes;

        public ProcessedBytesMonitor(SourcePage page, LongConsumer processedBytesConsumer)
        {
            this.page = requireNonNull(page, "page is null");
            this.processedBytesConsumer = requireNonNull(processedBytesConsumer, "processedBytesConsumer is null");
            localProcessedBytes = page.getSizeInBytes();
            processedBytesConsumer.accept(localProcessedBytes);
        }

        @Override
        public void accept(ProcessState<Page> state)
        {
            update();
        }

        void update()
        {
            long newProcessedBytes = page.getSizeInBytes();
            processedBytesConsumer.accept(newProcessedBytes - localProcessedBytes);
            localProcessedBytes = newProcessedBytes;
        }
    }

    private class ConnectorPageSourceToPages
            implements WorkProcessor.Process<SourcePage>
    {
        @Override
        public ProcessState<SourcePage> process()
        {
            if (pageSource.isFinished()) {
                return ProcessState.finished();
            }

            CompletableFuture<?> isBlocked = pageSource.isBlocked();
            if (!isBlocked.isDone()) {
                return ProcessState.blocked(asVoid(toListenableFuture(isBlocked)));
            }

            SourcePage page = pageSource.getNextSourcePage();

            // update operator stats
            processedPositions += page == null ? 0 : page.getPositionCount();
            physicalBytes = pageSource.getCompletedBytes();
            physicalPositions = pageSource.getCompletedPositions().orElse(processedPositions);
            readTimeNanos = pageSource.getReadTimeNanos();
            metrics = pageSource.getMetrics();

            if (page == null) {
                if (pageSource.isFinished()) {
                    return ProcessState.finished();
                }
                return ProcessState.yielded();
            }

            return ProcessState.ofResult(page);
        }
    }

    private static <T> ListenableFuture<Void> asVoid(ListenableFuture<T> future)
    {
        return Futures.transform(future, _ -> null, directExecutor());
    }

    public static class ScanFilterAndProjectOperatorFactory
            implements SourceOperatorFactory, WorkProcessorSourceOperatorFactory
    {
        private final int operatorId;
        private final PlanNodeId planNodeId;
        private final Function<DynamicFilter, PageProcessor> pageProcessor;
        private final PlanNodeId sourceId;
        private final PageSourceProvider pageSourceProvider;
        private final TableHandle table;
        private final Optional<ConnectorTableCredentials> tableCredentials;
        private final List<ColumnHandle> columns;
        private volatile DynamicFilter dynamicFilter;
        private final List<Type> types;
        private final List<OptionalInt> inputChannels;
        private final List<Optional<Type>> inputTypes;
        private final DataSize minOutputPageSize;
        private final int minOutputPageRowCount;
        private boolean closed;

        public ScanFilterAndProjectOperatorFactory(
                int operatorId,
                PlanNodeId planNodeId,
                PlanNodeId sourceId,
                PageSourceProviderFactory pageSourceProvider,
                Function<DynamicFilter, PageProcessor> pageProcessor,
                TableHandle table,
                Optional<ConnectorTableCredentials> tableCredentials,
                List<ColumnHandle> columns,
                DynamicFilter dynamicFilter,
                List<Type> types,
                DataSize minOutputPageSize,
                int minOutputPageRowCount,
                AggregatedMemoryContext pageSourceProviderMemoryContext)
        {
            this(operatorId,
                    planNodeId,
                    sourceId,
                    pageSourceProvider,
                    pageProcessor,
                    table,
                    tableCredentials,
                    columns,
                    dynamicFilter,
                    types,
                    types.stream().map(_ -> OptionalInt.empty()).collect(toImmutableList()),
                    types.stream().map(_ -> Optional.<Type>empty()).toList(),
                    minOutputPageSize,
                    minOutputPageRowCount,
                    pageSourceProviderMemoryContext);
        }

        public ScanFilterAndProjectOperatorFactory(
                int operatorId,
                PlanNodeId planNodeId,
                PlanNodeId sourceId,
                PageSourceProviderFactory pageSourceProvider,
                Function<DynamicFilter, PageProcessor> pageProcessor,
                TableHandle table,
                Optional<ConnectorTableCredentials> tableCredentials,
                List<ColumnHandle> columns,
                DynamicFilter dynamicFilter,
                List<Type> types,
                List<OptionalInt> inputChannels,
                List<Optional<Type>> inputTypes,
                DataSize minOutputPageSize,
                int minOutputPageRowCount,
                AggregatedMemoryContext pageSourceProviderMemoryContext)
        {
            this.operatorId = operatorId;
            this.planNodeId = requireNonNull(planNodeId, "planNodeId is null");
            this.pageProcessor = requireNonNull(pageProcessor, "pageProcessor is null");
            this.sourceId = requireNonNull(sourceId, "sourceId is null");
            this.table = requireNonNull(table, "table is null");
            this.tableCredentials = requireNonNull(tableCredentials, "tableCredentials is null");
            this.columns = ImmutableList.copyOf(requireNonNull(columns, "columns is null"));
            this.dynamicFilter = dynamicFilter;
            this.types = requireNonNull(types, "types is null");
            this.inputChannels = ImmutableList.copyOf(requireNonNull(inputChannels, "inputChannels is null"));
            this.inputTypes = ImmutableList.copyOf(requireNonNull(inputTypes, "inputTypes is null"));
            checkState(inputChannels.size() == inputTypes.size(), "inputChannels and inputTypes have different sizes");
            this.minOutputPageSize = requireNonNull(minOutputPageSize, "minOutputPageSize is null");
            this.minOutputPageRowCount = minOutputPageRowCount;
            this.pageSourceProvider = pageSourceProvider.createPageSourceProvider(table.catalogHandle(), pageSourceProviderMemoryContext);
        }

        @Override
        public int getOperatorId()
        {
            return operatorId;
        }

        @Override
        public PlanNodeId getSourceId()
        {
            return sourceId;
        }

        @Override
        public PlanNodeId getPlanNodeId()
        {
            return planNodeId;
        }

        @Override
        public String getOperatorType()
        {
            return ScanFilterAndProjectOperator.class.getSimpleName();
        }

        @Override
        public SourceOperator createOperator(DriverContext driverContext)
        {
            checkState(!closed, "Factory is already closed");
            OperatorContext operatorContext = driverContext.addOperatorContext(operatorId, planNodeId, Optional.of(sourceId), getOperatorType());

            WorkProcessorSourceOperatorAdapter operator = new WorkProcessorSourceOperatorAdapter(operatorContext, this);

            if (isSourcePagesValidationEnabled(operatorContext.getSession())) {
                return new OutputValidatingSourceOperator(
                        operator,
                        types,
                        () -> "ScanFilterAndProjectOperator(%s); taskId=%s; operatorId=%s".formatted(table, operatorContext.getDriverContext().getTaskId(), operatorContext.getOperatorId()));
            }
            return operator;
        }

        @Override
        public void propagateRuntimeConstraint(
                RuntimeConstraintRequest request,
                Consumer<RuntimeConstraintRequest> input,
                RuntimeConstraintWiringContext context)
        {
            if (!request.channelsMatch(channel -> channel < inputChannels.size() && inputChannels.get(channel).isPresent()) || request.isCollection() || request.isComparisonDemand()) {
                context.stop(getOperatorType(), request);
                return;
            }
            if (request.isTuple()) {
                // a tuple maps as a unit, so every lane must be an unconverted scan column; a plain reference keeps its type
                if (request.channels().stream().anyMatch(channel -> inputTypes.get(channel).filter(type -> !type.equals(types.get(channel))).isPresent() || inputChannels.get(channel).orElseThrow() >= columns.size())) {
                    context.stop(getOperatorType(), request);
                    return;
                }
                RuntimeConstraintRequest scanRequest = request.mapChannels(channel -> inputChannels.get(channel).orElseThrow());
                context.bindScan(sourceId, scanRequest.channels().stream().map(columns::get).toList(), scanRequest);
                return;
            }
            int inputChannel = inputChannels.get(request.channel()).orElseThrow();
            if (inputChannel >= columns.size()) {
                context.stop(getOperatorType(), request);
                return;
            }
            RuntimeConstraintRequest scanRequest = inputTypes.get(request.channel())
                    .map(type -> request.withChannelAndTargetType(inputChannel, type))
                    .orElseGet(() -> request.withChannel(inputChannel));
            context.bindScan(sourceId, columns.get(inputChannel), context.mapConstraint(getOperatorType(), request, scanRequest));
        }

        @Override
        public void completeRuntimeConstraintWiring(RuntimeConstraintWiringContext context)
        {
            context.completeScan(sourceId, columns, dynamicFilter -> this.dynamicFilter = RuntimeConstraintDynamicFilter.combine(this.dynamicFilter, dynamicFilter));
        }

        @Override
        public WorkProcessorSourceOperator create(
                OperatorContext operatorContext,
                DriverYieldSignal yieldSignal,
                WorkProcessor<Split> split)
        {
            ScanFilterAndProjectOperator operator = new ScanFilterAndProjectOperator(
                    operatorContext,
                    yieldSignal,
                    split,
                    pageSourceProvider,
                    pageProcessor.apply(dynamicFilter),
                    table,
                    tableCredentials,
                    columns,
                    dynamicFilter,
                    types,
                    minOutputPageSize,
                    minOutputPageRowCount);
            pageSourceProvider.retain();
            return operator;
        }

        @Override
        public void noMoreOperators()
        {
            if (closed) {
                return;
            }
            closed = true;
            pageSourceProvider.release();
        }
    }
}
