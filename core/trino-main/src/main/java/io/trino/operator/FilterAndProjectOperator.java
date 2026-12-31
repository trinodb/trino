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
import com.google.common.util.concurrent.ListenableFuture;
import io.airlift.units.DataSize;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.project.PageProcessor;
import io.trino.operator.project.PageProcessorMetrics;
import io.trino.spi.Page;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.metrics.Metrics;
import io.trino.spi.type.Type;
import io.trino.sql.planner.plan.PlanNodeId;

import java.util.List;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.function.Consumer;
import java.util.function.Supplier;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.operator.WorkProcessorOperatorAdapter.createAdapterOperatorFactory;
import static io.trino.operator.project.MergePages.mergePages;
import static java.util.Objects.requireNonNull;

public class FilterAndProjectOperator
        implements WorkProcessorOperator
{
    private final WorkProcessor<Page> pages;
    private final PageProcessorMetrics metrics = new PageProcessorMetrics();

    private FilterAndProjectOperator(
            OperatorContext operatorContext,
            WorkProcessor<Page> sourcePages,
            PageProcessor pageProcessor,
            List<Type> types,
            DataSize minOutputPageSize,
            int minOutputPageRowCount,
            OptionalLong downstreamLimit)
    {
        LocalMemoryContext operatorMemoryContext = operatorContext.newLocalUserMemoryContext(FilterAndProjectOperator.class.getSimpleName());
        AggregatedMemoryContext localAggregatedMemoryContext = newSimpleAggregatedMemoryContext();
        LocalMemoryContext outputMemoryContext = localAggregatedMemoryContext.newLocalMemoryContext(FilterAndProjectOperator.class.getSimpleName());
        ConnectorSession connectorSession = operatorContext.getSession().toConnectorSession();

        this.pages = sourcePages
                .flatMap(page -> pageProcessor.createWorkProcessor(
                        connectorSession,
                        outputMemoryContext,
                        metrics,
                        SourcePage.create(page)))
                .transformProcessor(processor -> mergePages(types, minOutputPageSize.toBytes(), minOutputPageRowCount, downstreamLimit, processor, localAggregatedMemoryContext))
                .blocking(() -> operatorMemoryContext.setBytes(localAggregatedMemoryContext.getBytes()));
    }

    @Override
    public WorkProcessor<Page> getOutputPages()
    {
        return pages;
    }

    @Override
    public Metrics getMetrics()
    {
        return metrics.getMetrics();
    }

    public static OperatorFactory createOperatorFactory(
            int operatorId,
            PlanNodeId planNodeId,
            Supplier<PageProcessor> processor,
            List<Type> types,
            DataSize minOutputPageSize,
            int minOutputPageRowCount,
            OptionalLong downstreamLimit)
    {
        return createOperatorFactory(
                operatorId,
                planNodeId,
                processor,
                types,
                types.stream().map(_ -> OptionalInt.empty()).collect(toImmutableList()),
                minOutputPageSize,
                minOutputPageRowCount,
                downstreamLimit);
    }

    /// `inputChannels` gives, for each output channel that is a plain reference to an input channel, that input channel,
    /// through which runtime constraint requests on the output reach the operator's input.
    public static OperatorFactory createOperatorFactory(
            int operatorId,
            PlanNodeId planNodeId,
            Supplier<PageProcessor> processor,
            List<Type> types,
            List<OptionalInt> inputChannels,
            DataSize minOutputPageSize,
            int minOutputPageRowCount,
            OptionalLong downstreamLimit)
    {
        return createAdapterOperatorFactory(new Factory(
                operatorId,
                planNodeId,
                processor,
                types,
                inputChannels,
                minOutputPageSize,
                minOutputPageRowCount,
                downstreamLimit));
    }

    private static class Factory
            implements WorkProcessorOperatorFactory
    {
        private final int operatorId;
        private final PlanNodeId planNodeId;
        private final Supplier<PageProcessor> processor;
        private final List<Type> types;
        private final List<OptionalInt> inputChannels;
        private final DataSize minOutputPageSize;
        private final int minOutputPageRowCount;
        private final OptionalLong downstreamLimit;
        private boolean closed;

        private Factory(
                int operatorId,
                PlanNodeId planNodeId,
                Supplier<PageProcessor> processor,
                List<Type> types,
                List<OptionalInt> inputChannels,
                DataSize minOutputPageSize,
                int minOutputPageRowCount,
                OptionalLong downstreamLimit)
        {
            this.operatorId = operatorId;
            this.planNodeId = requireNonNull(planNodeId, "planNodeId is null");
            this.processor = requireNonNull(processor, "processor is null");
            this.types = ImmutableList.copyOf(requireNonNull(types, "types is null"));
            this.inputChannels = ImmutableList.copyOf(requireNonNull(inputChannels, "inputChannels is null"));
            checkArgument(inputChannels.size() == types.size(), "inputChannels and types have different sizes");
            this.minOutputPageSize = requireNonNull(minOutputPageSize, "minOutputPageSize is null");
            this.minOutputPageRowCount = minOutputPageRowCount;
            this.downstreamLimit = requireNonNull(downstreamLimit, "downstreamLimit is null");
        }

        @Override
        public WorkProcessorOperator create(OperatorContext operatorContext, WorkProcessor<Page> sourcePages, ListenableFuture<Void> sourcePagesFinished)
        {
            checkState(!closed, "Factory is already closed");
            return new FilterAndProjectOperator(
                    operatorContext,
                    sourcePages,
                    processor.get(),
                    types,
                    minOutputPageSize,
                    minOutputPageRowCount,
                    downstreamLimit);
        }

        @Override
        public void propagateRuntimeConstraint(RuntimeConstraintRequest request, Consumer<RuntimeConstraintRequest> input, RuntimeConstraintWiringContext context)
        {
            // a filter only drops rows, so a lane maps through a plain reference, which keeps its value and type; a tuple
            // maps as a unit, so one computed lane stops the whole request
            if (!request.channelsMatch(channel -> channel < inputChannels.size() && inputChannels.get(channel).isPresent())) {
                context.stop(getOperatorType(), request);
                return;
            }
            input.accept(request.mapChannels(channel -> inputChannels.get(channel).orElseThrow()));
        }

        @Override
        public int getOperatorId()
        {
            return operatorId;
        }

        @Override
        public PlanNodeId getPlanNodeId()
        {
            return planNodeId;
        }

        @Override
        public String getOperatorType()
        {
            return FilterAndProjectOperator.class.getSimpleName();
        }

        @Override
        public void close()
        {
            closed = true;
        }

        @Override
        public WorkProcessorOperatorFactory duplicate()
        {
            return new Factory(operatorId, planNodeId, processor, types, inputChannels, minOutputPageSize, minOutputPageRowCount, downstreamLimit);
        }
    }
}
