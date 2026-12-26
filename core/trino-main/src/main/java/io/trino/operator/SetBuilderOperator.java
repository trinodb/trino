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

import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import com.google.errorprone.annotations.ThreadSafe;
import io.trino.operator.ChannelSet.ChannelSetBuilder;
import io.trino.operator.join.JoinBridge;
import io.trino.operator.join.JoinBridgeManager;
import io.trino.operator.join.OuterPositionIterator;
import io.trino.spi.Page;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.gen.JoinCompiler;
import io.trino.sql.planner.plan.PlanNodeId;
import jakarta.annotation.Nullable;

import java.util.Optional;
import java.util.concurrent.Future;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.util.concurrent.Futures.transform;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static java.util.Objects.requireNonNull;

@ThreadSafe
public class SetBuilderOperator
        implements Operator
{
    public static class SetSupplier
            implements JoinBridge
    {
        private final Type type;
        private final SettableFuture<ChannelSet> channelSetFuture = SettableFuture.create();
        private final SettableFuture<Void> channelSetNoLongerNeeded = SettableFuture.create();

        public SetSupplier(Type type)
        {
            this.type = requireNonNull(type, "type is null");
        }

        public Type getType()
        {
            return type;
        }

        public ListenableFuture<ChannelSet> getChannelSet()
        {
            return channelSetFuture;
        }

        ListenableFuture<Void> setChannelSet(ChannelSet channelSet)
        {
            boolean wasSet = channelSetFuture.set(requireNonNull(channelSet, "channelSet is null"));
            checkState(wasSet, "ChannelSet already set");
            return channelSetNoLongerNeeded;
        }

        @Override
        public OuterPositionIterator getOuterPositionIterator()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void destroy()
        {
            // Let the SetBuilderOperator declare that it's finished.
            channelSetNoLongerNeeded.set(null);
        }

        @Override
        public ListenableFuture<Void> whenBuildFinishes()
        {
            return transform(channelSetFuture, _ -> null, directExecutor());
        }
    }

    public static class SetBuilderOperatorFactory
            implements OperatorFactory
    {
        private final int operatorId;
        private final PlanNodeId planNodeId;
        private final JoinBridgeManager<SetSupplier> setSupplierManager;
        private final int setChannel;
        private final int expectedPositions;
        private boolean closed;
        private final JoinCompiler joinCompiler;
        private final TypeOperators typeOperators;
        private final Optional<BloomFilterBuildSource> bloomFilterSource;
        private int operatorCount;

        public SetBuilderOperatorFactory(
                int operatorId,
                PlanNodeId planNodeId,
                JoinBridgeManager<SetSupplier> setSupplierManager,
                int setChannel,
                int expectedPositions,
                JoinCompiler joinCompiler,
                TypeOperators typeOperators)
        {
            this(operatorId, planNodeId, setSupplierManager, setChannel, expectedPositions, joinCompiler, typeOperators, Optional.empty());
        }

        /// With a `bloomFilterSource` the build also contributes the Bloom filter of its keys for the probe side's
        /// partitioner.
        public SetBuilderOperatorFactory(
                int operatorId,
                PlanNodeId planNodeId,
                JoinBridgeManager<SetSupplier> setSupplierManager,
                int setChannel,
                int expectedPositions,
                JoinCompiler joinCompiler,
                TypeOperators typeOperators,
                Optional<BloomFilterBuildSource> bloomFilterSource)
        {
            this.operatorId = operatorId;
            this.planNodeId = requireNonNull(planNodeId, "planNodeId is null");
            checkArgument(setChannel >= 0, "setChannel is negative");
            this.setSupplierManager = requireNonNull(setSupplierManager, "setSupplierManager is null");
            this.setChannel = setChannel;
            this.expectedPositions = expectedPositions;
            this.joinCompiler = requireNonNull(joinCompiler, "joinCompiler is null");
            this.typeOperators = requireNonNull(typeOperators, "blockTypeOperators is null");
            this.bloomFilterSource = requireNonNull(bloomFilterSource, "bloomFilterSource is null");
        }

        @Override
        public Operator createOperator(DriverContext driverContext)
        {
            checkState(!closed, "Factory is already closed");
            OperatorContext operatorContext = driverContext.addOperatorContext(operatorId, planNodeId, SetBuilderOperator.class.getSimpleName());
            SetSupplier setSupplier = setSupplierManager.getJoinBridge();
            operatorCount++;
            BloomFilterBuildSource.Collector bloomFilterCollector = bloomFilterSource
                    .map(source -> source.createCollector(operatorContext))
                    .orElse(null);
            return new SetBuilderOperator(operatorContext, setSupplier, setChannel, typeOperators, bloomFilterCollector);
        }

        @Override
        public void noMoreOperators()
        {
            closed = true;
            bloomFilterSource.ifPresent(source -> source.noMoreCollectors(operatorCount));
        }

        @Override
        public void completeRuntimeConstraintWiring(RuntimeConstraintWiringContext context)
        {
            bloomFilterSource.ifPresent(source -> source.completeWiring(context));
        }

        @Override
        public OperatorFactory duplicate()
        {
            checkState(bloomFilterSource.isEmpty(), "a set build with a Bloom filter cannot be duplicated");
            return new SetBuilderOperatorFactory(operatorId, planNodeId, setSupplierManager, setChannel, expectedPositions, joinCompiler, typeOperators);
        }
    }

    private final OperatorContext operatorContext;
    private final SetSupplier setSupplier;
    private final int setChannel;

    private final ChannelSetBuilder channelSetBuilder;
    @Nullable
    private final BloomFilterBuildSource.Collector bloomFilterCollector;

    // Initially, probeDoneWithSet is not present.
    // Once finish is called, probeDoneWithSet will be set to a future that completes when the set is no longer needed by the probe side.
    // When the set is no longer needed, the isFinished method on this operator will return true.
    // Until then, the operator keeps the memory reservation for the set.
    private Optional<ListenableFuture<Void>> probeDoneWithSet = Optional.empty();

    private SetBuilderOperator(
            OperatorContext operatorContext,
            SetSupplier setSupplier,
            int setChannel,
            TypeOperators typeOperators,
            @Nullable BloomFilterBuildSource.Collector bloomFilterCollector)
    {
        this.operatorContext = requireNonNull(operatorContext, "operatorContext is null");
        this.setSupplier = requireNonNull(setSupplier, "setSupplier is null");

        this.setChannel = setChannel;

        // Set builder has a single channel which goes in channel 0, if hash is present, add a hashBlock to channel 1
        this.channelSetBuilder = new ChannelSetBuilder(
                setSupplier.getType(),
                requireNonNull(typeOperators, "typeOperators is null"),
                operatorContext.localUserMemoryContext());
        this.bloomFilterCollector = bloomFilterCollector;
    }

    @Override
    public OperatorContext getOperatorContext()
    {
        return operatorContext;
    }

    @Override
    public void finish()
    {
        if (probeDoneWithSet.isPresent()) {
            return;
        }
        if (bloomFilterCollector != null) {
            bloomFilterCollector.finish();
        }

        ChannelSet channelSet = channelSetBuilder.build();
        probeDoneWithSet = Optional.of(setSupplier.setChannelSet(channelSet));
        operatorContext.recordOutput(channelSet.getEstimatedSizeInBytes(), channelSet.size());
    }

    @Override
    public boolean isFinished()
    {
        return probeDoneWithSet.map(Future::isDone).orElse(false);
    }

    @Override
    public ListenableFuture<Void> isBlocked()
    {
        return probeDoneWithSet.orElse(NOT_BLOCKED);
    }

    @Override
    public boolean needsInput()
    {
        // Since SetBuilderOperator doesn't produce any output, the getOutput()
        // method may never be called.
        return probeDoneWithSet.isEmpty();
    }

    @Override
    public void addInput(Page page)
    {
        requireNonNull(page, "page is null");
        checkState(probeDoneWithSet.isEmpty(), "Operator is already finishing");
        if (bloomFilterCollector != null) {
            bloomFilterCollector.addInput(page);
        }

        channelSetBuilder.addAll(page.getBlock(setChannel));
    }

    @Override
    public Page getOutput()
    {
        return null;
    }

    @Override
    public void close()
    {
        if (bloomFilterCollector != null) {
            bloomFilterCollector.close();
        }
    }
}
