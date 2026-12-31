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
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.SetBuilderOperator.SetSupplier;
import io.trino.operator.WorkProcessor.TransformationState;
import io.trino.operator.join.JoinBridgeManager;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.type.Type;
import io.trino.sql.planner.plan.PlanNodeId;
import jakarta.annotation.Nullable;

import java.util.List;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.concurrent.MoreFutures.checkSuccess;
import static io.airlift.concurrent.MoreFutures.getFutureValue;
import static io.trino.operator.WorkProcessor.TransformationState.blocked;
import static io.trino.operator.WorkProcessor.TransformationState.finished;
import static io.trino.operator.WorkProcessor.TransformationState.ofResult;
import static io.trino.operator.WorkProcessorOperatorAdapter.createAdapterOperatorFactory;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static java.util.Objects.requireNonNull;

public class HashSemiJoinOperator
        implements WorkProcessorOperator
{
    /// With `bloomFilter` the semi join, whose output a filter requires to be true, requests the Bloom filter of its build
    /// keys for the partitioner of its probe side.
    public static OperatorFactory createOperatorFactory(
            int operatorId,
            PlanNodeId planNodeId,
            JoinBridgeManager<SetSupplier> setSupplierManager,
            List<? extends Type> probeTypes,
            int probeJoinChannel,
            boolean bloomFilter)
    {
        return createAdapterOperatorFactory(new Factory(operatorId, planNodeId, setSupplierManager, probeTypes, probeJoinChannel, bloomFilter));
    }

    private static class Factory
            implements WorkProcessorOperatorFactory
    {
        private final int operatorId;
        private final PlanNodeId planNodeId;
        private final JoinBridgeManager<SetSupplier> setSupplierManager;
        private final List<Type> probeTypes;
        private final int probeJoinChannel;
        private final boolean bloomFilter;
        private boolean closed;

        private Factory(int operatorId, PlanNodeId planNodeId, JoinBridgeManager<SetSupplier> setSupplierManager, List<? extends Type> probeTypes, int probeJoinChannel, boolean bloomFilter)
        {
            this.operatorId = operatorId;
            this.planNodeId = requireNonNull(planNodeId, "planNodeId is null");
            this.setSupplierManager = requireNonNull(setSupplierManager, "setSupplierManager is null");
            this.probeTypes = ImmutableList.copyOf(probeTypes);
            checkArgument(probeJoinChannel >= 0, "probeJoinChannel is negative");
            this.probeJoinChannel = probeJoinChannel;
            this.bloomFilter = bloomFilter;
            setSupplierManager.incrementProbeFactoryCount();
        }

        @Override
        public WorkProcessorOperator create(OperatorContext operatorContext, WorkProcessor<Page> sourcePages, ListenableFuture<Void> sourcePagesFinished)
        {
            checkState(!closed, "Factory is already closed");
            SetSupplier setSupplier = setSupplierManager.getJoinBridge();
            setSupplierManager.probeOperatorCreated();
            return new HashSemiJoinOperator(operatorContext, sourcePages, setSupplier, probeJoinChannel, setSupplierManager::probeOperatorClosed);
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
            return HashSemiJoinOperator.class.getSimpleName();
        }

        @Override
        public List<RuntimeConstraintRequest> getInputRuntimeConstraints()
        {
            if (!bloomFilter) {
                return ImmutableList.of();
            }
            return ImmutableList.of(RuntimeConstraintRequest.bloomFilter(planNodeId, ImmutableList.of(probeJoinChannel)));
        }

        @Override
        public void close()
        {
            checkState(!closed, "Factory is already closed");
            closed = true;
            setSupplierManager.probeOperatorFactoryClosed();
        }

        @Override
        public Factory duplicate()
        {
            return new Factory(operatorId, planNodeId, setSupplierManager, probeTypes, probeJoinChannel, bloomFilter);
        }
    }

    private final WorkProcessor<Page> pages;
    private final Runnable afterClose;
    private boolean closed;

    private HashSemiJoinOperator(OperatorContext operatorContext, WorkProcessor<Page> sourcePages, SetSupplier setSupplier, int probeJoinChannel, Runnable afterClose)
    {
        pages = sourcePages
                .transform(new SemiJoinPages(
                        setSupplier,
                        probeJoinChannel,
                        operatorContext.aggregateUserMemoryContext()));
        this.afterClose = requireNonNull(afterClose, "afterClose is null");
    }

    @Override
    public WorkProcessor<Page> getOutputPages()
    {
        return pages;
    }

    @Override
    public void close()
    {
        // release this probe's reference to the set only once, since the set is reference counted
        if (closed) {
            return;
        }
        closed = true;
        afterClose.run();
    }

    private static class SemiJoinPages
            implements WorkProcessor.Transformation<Page, Page>
    {
        private final int probeJoinChannel;
        private final ListenableFuture<ChannelSet> channelSetFuture;
        private final LocalMemoryContext localMemoryContext;

        @Nullable
        private ChannelSet channelSet;

        public SemiJoinPages(SetSupplier channelSetFuture, int probeJoinChannel, AggregatedMemoryContext aggregatedMemoryContext)
        {
            checkArgument(probeJoinChannel >= 0, "probeJoinChannel is negative");

            this.channelSetFuture = channelSetFuture.getChannelSet();
            this.probeJoinChannel = probeJoinChannel;
            this.localMemoryContext = aggregatedMemoryContext.newLocalMemoryContext(SemiJoinPages.class.getSimpleName());
        }

        @Override
        public TransformationState<Page> process(Page inputPage)
        {
            if (inputPage == null) {
                return finished();
            }

            if (channelSet == null) {
                if (!channelSetFuture.isDone()) {
                    localMemoryContext.setBytes(inputPage.getRetainedSizeInBytes());
                    return blocked(asVoid(channelSetFuture));
                }
                checkSuccess(channelSetFuture, "ChannelSet building failed");
                channelSet = getFutureValue(channelSetFuture);
                localMemoryContext.setBytes(0);
            }
            // add the new boolean column to the page
            return ofResult(inputPage.appendColumn(probe(inputPage.getBlock(probeJoinChannel), requireNonNull(channelSet, "channelSet is null"))));
        }
    }

    public static Block probe(Block keys, ChannelSet channelSet)
    {
        // create the block builder for the new boolean column
        // we know the exact size required for the block
        BlockBuilder blockBuilder = BOOLEAN.createFixedSizeBlockBuilder(keys.getPositionCount());

        Block probeBlock = keys.copyRegion(0, keys.getPositionCount());
        boolean probeMayHaveNull = probeBlock.mayHaveNull();

        for (int position = 0; position < probeBlock.getPositionCount(); position++) {
            if (probeMayHaveNull && probeBlock.isNull(position)) {
                if (channelSet.isEmpty()) {
                    BOOLEAN.writeBoolean(blockBuilder, false);
                }
                else {
                    blockBuilder.appendNull();
                }
            }
            else {
                boolean contains = channelSet.contains(probeBlock, position);
                if (!contains && channelSet.containsNull()) {
                    blockBuilder.appendNull();
                }
                else {
                    BOOLEAN.writeBoolean(blockBuilder, contains);
                }
            }
        }
        return blockBuilder.build();
    }

    private static <T> ListenableFuture<Void> asVoid(ListenableFuture<T> future)
    {
        return Futures.transform(future, _ -> null, directExecutor());
    }
}
