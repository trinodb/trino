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
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.trino.operator.WorkProcessor.TransformationState;
import io.trino.spi.Page;
import io.trino.spi.connector.SortOrder;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintId;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintWiringReport.CollectedConstraint;

import java.util.List;
import java.util.Optional;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static io.trino.operator.RuntimeConstraintRequest.topNConstraintId;
import static io.trino.operator.WorkProcessorOperatorAdapter.createAdapterOperatorFactory;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.planner.runtimeconstraint.RuntimeConstraintKind.ORDERING_BOUND;
import static java.util.Objects.requireNonNull;

/**
 * Returns the top N rows from the source sorted according to the specified ordering in the keyChannelIndex channel.
 */
public class TopNOperator
        implements WorkProcessorOperator
{
    public static OperatorFactory createOperatorFactory(
            int operatorId,
            PlanNodeId planNodeId,
            List<? extends Type> types,
            int n,
            PageWithPositionComparator comparator)
    {
        return createOperatorFactory(operatorId, planNodeId, types, n, comparator, Optional.empty());
    }

    public static OperatorFactory createOperatorFactory(
            int operatorId,
            PlanNodeId planNodeId,
            List<? extends Type> types,
            int n,
            PageWithPositionComparator comparator,
            Optional<RuntimeBoundProducer> runtimeBoundProducer)
    {
        return createAdapterOperatorFactory(new Factory(operatorId, planNodeId, types, n, comparator, runtimeBoundProducer));
    }

    /**
     * The operators publish a bound on {@code sortKeyChannel}, the first sort key, as an {@code ORDERING_BOUND}
     * runtime constraint on their input. See {@link TopNRuntimeBound}.
     */
    public record RuntimeBoundProducer(int sortKeyChannel, Type sortKeyType, SortOrder sortOrder, TypeOperators typeOperators)
    {
        public RuntimeBoundProducer
        {
            checkArgument(sortKeyChannel >= 0, "sortKeyChannel is negative");
            requireNonNull(sortKeyType, "sortKeyType is null");
            checkArgument(TopNRuntimeBound.isSupportedType(sortKeyType), "Unsupported type: %s", sortKeyType);
            requireNonNull(sortOrder, "sortOrder is null");
            requireNonNull(typeOperators, "typeOperators is null");
        }
    }

    private static class Factory
            implements WorkProcessorOperatorFactory
    {
        private final int operatorId;
        private final PlanNodeId planNodeId;
        private final List<Type> sourceTypes;
        private final int n;
        private final PageWithPositionComparator comparator;
        private final Optional<RuntimeBoundProducer> runtimeBoundProducer;
        private final RuntimeConstraintId runtimeBoundId;
        private boolean closed;
        @GuardedBy("this")
        private boolean runtimeBoundRegistered;
        @GuardedBy("this")
        private TopNRuntimeBound runtimeBound;

        private Factory(
                int operatorId,
                PlanNodeId planNodeId,
                List<? extends Type> types,
                int n,
                PageWithPositionComparator comparator,
                Optional<RuntimeBoundProducer> runtimeBoundProducer)
        {
            this.operatorId = operatorId;
            this.planNodeId = requireNonNull(planNodeId, "planNodeId is null");
            this.sourceTypes = ImmutableList.copyOf(requireNonNull(types, "types is null"));
            this.n = n;
            this.comparator = requireNonNull(comparator, "comparator is null");
            this.runtimeBoundProducer = requireNonNull(runtimeBoundProducer, "runtimeBoundProducer is null")
                    .filter(_ -> n > 0);
            this.runtimeBoundId = topNConstraintId(planNodeId);
        }

        @Override
        public WorkProcessorOperator create(
                OperatorContext operatorContext,
                WorkProcessor<Page> sourcePages,
                ListenableFuture<Void> sourcePagesFinished)
        {
            checkState(!closed, "Factory is already closed");
            return new TopNOperator(
                    operatorContext,
                    sourcePages,
                    sourceTypes,
                    n,
                    comparator,
                    runtimeBound(operatorContext));
        }

        private synchronized Optional<RuntimeBoundUpdater> runtimeBound(OperatorContext operatorContext)
        {
            if (!runtimeBoundRegistered) {
                return Optional.empty();
            }
            RuntimeBoundProducer producer = runtimeBoundProducer.orElseThrow();
            if (runtimeBound == null) {
                TaskRuntimeConstraintManager manager = operatorContext.getDriverContext().getPipelineContext().getTaskContext().getRuntimeConstraintManager();
                runtimeBound = new TopNRuntimeBound(
                        producer.sortKeyType(),
                        producer.sortOrder(),
                        producer.typeOperators(),
                        payload -> manager.addContribution(planNodeId, payload));
            }
            return Optional.of(new RuntimeBoundUpdater(runtimeBound, producer.sortKeyChannel()));
        }

        @Override
        public List<RuntimeConstraintRequest> getInputRuntimeConstraints()
        {
            return runtimeBoundProducer
                    .map(producer -> ImmutableList.of(new RuntimeConstraintRequest(runtimeBoundId, producer.sortKeyChannel())))
                    .orElse(ImmutableList.of());
        }

        @Override
        public synchronized void completeRuntimeConstraintWiring(RuntimeConstraintWiringContext context)
        {
            if (runtimeBoundRegistered || runtimeBoundProducer.isEmpty()) {
                return;
            }
            context.registerSource(
                    planNodeId,
                    ImmutableList.of(new CollectedConstraint(runtimeBoundId, ORDERING_BOUND, EQUAL, false, 0)),
                    ImmutableList.of(runtimeBoundProducer.get().sortKeyType()));
            runtimeBoundRegistered = true;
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
            return TopNOperator.class.getSimpleName();
        }

        @Override
        public void close()
        {
            closed = true;
        }

        @Override
        public Factory duplicate()
        {
            return new Factory(operatorId, planNodeId, sourceTypes, n, comparator, runtimeBoundProducer);
        }
    }

    private record RuntimeBoundUpdater(TopNRuntimeBound runtimeBound, int sortKeyChannel)
    {
        private RuntimeBoundUpdater
        {
            requireNonNull(runtimeBound, "runtimeBound is null");
        }

        public void update(Page page, int position)
        {
            runtimeBound.update(page.getBlock(sortKeyChannel), position);
        }
    }

    private final WorkProcessor<Page> pages;

    private TopNOperator(
            OperatorContext operatorContext,
            WorkProcessor<Page> sourcePages,
            List<Type> types,
            int n,
            PageWithPositionComparator comparator,
            Optional<RuntimeBoundUpdater> runtimeBound)
    {
        if (n == 0) {
            pages = WorkProcessor.of();
        }
        else {
            pages = sourcePages.transform(
                    new TopNPages(
                            new TopNProcessor(
                                    operatorContext.aggregateUserMemoryContext(),
                                    types,
                                    n,
                                    comparator),
                            runtimeBound));
        }
    }

    @Override
    public WorkProcessor<Page> getOutputPages()
    {
        return pages;
    }

    private static final class TopNPages
            implements WorkProcessor.Transformation<Page, Page>
    {
        private final TopNProcessor topNProcessor;
        private final Optional<RuntimeBoundUpdater> runtimeBound;
        private boolean inputFinished;

        private TopNPages(TopNProcessor topNProcessor, Optional<RuntimeBoundUpdater> runtimeBound)
        {
            this.topNProcessor = requireNonNull(topNProcessor, "topNProcessor is null");
            this.runtimeBound = requireNonNull(runtimeBound, "runtimeBound is null");
        }

        @Override
        public TransformationState<Page> process(Page inputPage)
        {
            if (inputPage != null) {
                topNProcessor.addInput(inputPage);
                runtimeBound.ifPresent(bound -> {
                    topNProcessor.consumeBoundaryRow(bound::update);
                    bound.runtimeBound().publishIfDue();
                });
                return TransformationState.needsMoreData();
            }

            if (!inputFinished) {
                inputFinished = true;
                runtimeBound.ifPresent(bound -> bound.runtimeBound().finish());
            }

            // no more input, return results
            Page page = null;
            while (page == null && !topNProcessor.noMoreOutput()) {
                page = topNProcessor.getOutput();
            }

            if (page != null) {
                return TransformationState.ofResult(page, false);
            }

            return TransformationState.finished();
        }
    }
}
