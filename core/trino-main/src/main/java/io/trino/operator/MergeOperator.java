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
import com.google.common.io.Closer;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import io.airlift.slice.Slice;
import io.trino.exchange.DirectExchangeInput;
import io.trino.exchange.ExchangeEncryptionKey;
import io.trino.execution.buffer.PageDeserializer;
import io.trino.execution.buffer.PagesSerdeFactory;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.metadata.Split;
import io.trino.spi.Page;
import io.trino.spi.connector.SortOrder;
import io.trino.spi.exchange.ExchangeId;
import io.trino.spi.type.Type;
import io.trino.split.RemoteSplit;
import io.trino.sql.gen.OrderingCompiler;
import io.trino.sql.planner.plan.PlanFragmentId;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.util.Ciphers;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.function.Consumer;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Verify.verify;
import static io.trino.util.MergeSortedPages.mergeSortedPages;
import static io.trino.util.MoreLists.mappedCopy;
import static java.lang.String.format;
import static java.util.Objects.requireNonNull;

public class MergeOperator
        implements SourceOperator
{
    public static class MergeOperatorFactory
            implements SourceOperatorFactory
    {
        private final int operatorId;
        private final PlanNodeId sourceId;
        private final DirectExchangeClientSupplier directExchangeClientSupplier;
        private final PagesSerdeFactory serdeFactory;
        private final List<Integer> outputChannels;
        private final List<Type> outputTypes;
        private final List<Type> sortTypes;
        private final List<Integer> sortChannels;
        private final List<SortOrder> sortOrder;
        private final OrderingCompiler orderingCompiler;
        private final OptionalLong limit;
        private final List<PlanFragmentId> sourceFragmentIds;
        private boolean closed;

        public MergeOperatorFactory(
                int operatorId,
                PlanNodeId sourceId,
                DirectExchangeClientSupplier directExchangeClientSupplier,
                PagesSerdeFactory serdeFactory,
                OrderingCompiler orderingCompiler,
                List<Type> types,
                List<Integer> outputChannels,
                List<Integer> sortChannels,
                List<SortOrder> sortOrder,
                OptionalLong limit)
        {
            this(operatorId, sourceId, directExchangeClientSupplier, serdeFactory, orderingCompiler, types, outputChannels, sortChannels, sortOrder, limit, ImmutableList.of());
        }

        public MergeOperatorFactory(
                int operatorId,
                PlanNodeId sourceId,
                DirectExchangeClientSupplier directExchangeClientSupplier,
                PagesSerdeFactory serdeFactory,
                OrderingCompiler orderingCompiler,
                List<Type> types,
                List<Integer> outputChannels,
                List<Integer> sortChannels,
                List<SortOrder> sortOrder,
                OptionalLong limit,
                List<PlanFragmentId> sourceFragmentIds)
        {
            this.operatorId = operatorId;
            this.sourceId = requireNonNull(sourceId, "sourceId is null");
            this.directExchangeClientSupplier = requireNonNull(directExchangeClientSupplier, "directExchangeClientSupplier is null");
            this.serdeFactory = requireNonNull(serdeFactory, "serdeFactory is null");
            this.outputChannels = requireNonNull(outputChannels, "outputChannels is null");
            requireNonNull(types, "types is null");
            this.outputTypes = mappedCopy(outputChannels, types::get);
            this.sortTypes = mappedCopy(sortChannels, types::get);
            this.sortChannels = requireNonNull(sortChannels, "sortChannels is null");
            this.sortOrder = requireNonNull(sortOrder, "sortOrder is null");
            this.orderingCompiler = requireNonNull(orderingCompiler, "orderingCompiler is null");
            this.limit = requireNonNull(limit, "limit is null");
            this.sourceFragmentIds = ImmutableList.copyOf(requireNonNull(sourceFragmentIds, "sourceFragmentIds is null"));
        }

        @Override
        public PlanNodeId getSourceId()
        {
            return sourceId;
        }

        @Override
        public SourceOperator createOperator(DriverContext driverContext)
        {
            checkState(!closed, "Factory is already closed");
            OperatorContext operatorContext = driverContext.addOperatorContext(operatorId, sourceId, MergeOperator.class.getSimpleName());
            Optional<Slice> effectiveKey = ExchangeEncryptionKey.keyForDirectExchange(driverContext.getSession());
            return new MergeOperator(
                    operatorContext,
                    sourceId,
                    directExchangeClientSupplier,
                    serdeFactory.createDeserializer(effectiveKey.map(Ciphers::deserializeAesEncryptionKey)),
                    orderingCompiler.compilePageWithPositionComparator(sortTypes, sortChannels, sortOrder),
                    outputChannels,
                    outputTypes,
                    limit);
        }

        @Override
        public void noMoreOperators()
        {
            closed = true;
        }

        @Override
        public void propagateRuntimeConstraint(
                RuntimeConstraintRequest request,
                Consumer<RuntimeConstraintRequest> input,
                RuntimeConstraintWiringContext context)
        {
            if (!request.channelsMatch(channel -> channel < outputChannels.size()) || sourceFragmentIds.isEmpty()) {
                context.stop(this, request);
                return;
            }
            context.bindRemoteSource(sourceFragmentIds, request.mapChannels(outputChannels::get));
        }
    }

    private final OperatorContext operatorContext;
    private final PlanNodeId sourceId;
    private final DirectExchangeClientSupplier directExchangeClientSupplier;
    private final PageDeserializer deserializer;
    private final PageWithPositionComparator comparator;
    private final List<Integer> outputChannels;
    private final List<Type> outputTypes;
    private final OptionalLong limit;

    private final SettableFuture<Void> blockedOnSplits = SettableFuture.create();

    private final List<WorkProcessor<Page>> pageProducers = new ArrayList<>();
    private final Closer closer = Closer.create();
    private final LocalMemoryContext memoryContext;

    private WorkProcessor<Page> mergedPages;
    private boolean closed;

    public MergeOperator(
            OperatorContext operatorContext,
            PlanNodeId sourceId,
            DirectExchangeClientSupplier directExchangeClientSupplier,
            PageDeserializer deserializer,
            PageWithPositionComparator comparator,
            List<Integer> outputChannels,
            List<Type> outputTypes,
            OptionalLong limit)
    {
        this.operatorContext = requireNonNull(operatorContext, "operatorContext is null");
        this.sourceId = requireNonNull(sourceId, "sourceId is null");
        this.directExchangeClientSupplier = requireNonNull(directExchangeClientSupplier, "directExchangeClientSupplier is null");
        this.deserializer = requireNonNull(deserializer, "deserializer is null");
        this.comparator = requireNonNull(comparator, "comparator is null");
        this.outputChannels = requireNonNull(outputChannels, "outputChannels is null");
        this.outputTypes = requireNonNull(outputTypes, "outputTypes is null");
        this.limit = requireNonNull(limit, "limit is null");

        memoryContext = operatorContext.newLocalUserMemoryContext(MergeOperator.class.getSimpleName());
        memoryContext.setBytes(deserializer.getRetainedSizeInBytes());
        closer.register(memoryContext::close);
    }

    @Override
    public PlanNodeId getSourceId()
    {
        return sourceId;
    }

    @Override
    public void addSplit(Split split)
    {
        requireNonNull(split, "split is null");
        checkArgument(split.getConnectorSplit() instanceof RemoteSplit, "split is not a remote split");
        checkState(!blockedOnSplits.isDone(), "noMoreSplits has been called already");

        TaskContext taskContext = operatorContext.getDriverContext().getPipelineContext().getTaskContext();
        DirectExchangeClient client = closer.register(directExchangeClientSupplier.get(
                taskContext.getTaskId().queryId(),
                new ExchangeId(format("direct-exchange-merge-%s-%s", taskContext.getTaskId().stageId().id(), sourceId)),
                taskContext.getSession().getQuerySpan(),
                operatorContext.localUserMemoryContext(),
                taskContext::sourceTaskFailed,
                RetryPolicy.NONE));
        RemoteSplit remoteSplit = (RemoteSplit) split.getConnectorSplit();
        // Only fault tolerant execution mode is expected to execute external exchanges.
        // MergeOperator is used for distributed sort only and it is not compatible (and disabled) with fault tolerant execution mode.
        DirectExchangeInput exchangeInput = (DirectExchangeInput) remoteSplit.getExchangeInput();
        client.addLocation(exchangeInput.getTaskId(), URI.create(exchangeInput.getLocation()), exchangeInput.getNodeInstanceId());
        client.noMoreLocations();
        pageProducers.add(client.pages()
                .map(serializedPage -> {
                    Page page = deserializer.deserialize(serializedPage);
                    memoryContext.setBytes(deserializer.getRetainedSizeInBytes());
                    operatorContext.recordNetworkInput(serializedPage.length(), page.getPositionCount());
                    return page;
                }));
    }

    @Override
    public void noMoreSplits()
    {
        mergedPages = mergeSortedPages(
                pageProducers,
                comparator,
                outputChannels,
                outputTypes,
                limit,
                operatorContext.aggregateUserMemoryContext(),
                operatorContext.getDriverContext().getYieldSignal());
        pageProducers.clear();
        blockedOnSplits.set(null);
    }

    @Override
    public OperatorContext getOperatorContext()
    {
        return operatorContext;
    }

    @Override
    public void finish()
    {
        close();
    }

    @Override
    public boolean isFinished()
    {
        return closed || (mergedPages != null && mergedPages.isFinished());
    }

    @Override
    public ListenableFuture<Void> isBlocked()
    {
        if (!blockedOnSplits.isDone()) {
            return blockedOnSplits;
        }

        if (mergedPages.isBlocked()) {
            return mergedPages.getBlockedFuture();
        }

        return NOT_BLOCKED;
    }

    @Override
    public boolean needsInput()
    {
        return false;
    }

    @Override
    public void addInput(Page page)
    {
        throw new UnsupportedOperationException(getClass().getName() + " cannot take input");
    }

    @Override
    public Page getOutput()
    {
        if (closed || mergedPages == null || !mergedPages.process() || mergedPages.isFinished()) {
            return null;
        }

        Page page = mergedPages.getResult();
        operatorContext.recordProcessedInput(page.getSizeInBytes(), page.getPositionCount());
        if (limit.isPresent() && operatorContext.getInputPositions() == limit.orElseThrow()) {
            // Complete the merge on handoff so the driver can close its inputs under backpressure.
            verify(mergedPages.process() && mergedPages.isFinished());
        }
        return page;
    }

    @Override
    public void close()
    {
        try {
            closer.close();
            closed = true;
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
