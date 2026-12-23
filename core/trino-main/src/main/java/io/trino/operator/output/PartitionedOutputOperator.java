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
package io.trino.operator.output;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.google.common.util.concurrent.ListenableFuture;
import io.airlift.slice.Slice;
import io.airlift.units.DataSize;
import io.trino.execution.buffer.OutputBuffer;
import io.trino.execution.buffer.PagesSerdeFactory;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.DriverContext;
import io.trino.operator.Operator;
import io.trino.operator.OperatorContext;
import io.trino.operator.OperatorFactory;
import io.trino.operator.OperatorInfo;
import io.trino.operator.OutputFactory;
import io.trino.operator.PartitionFunction;
import io.trino.spi.Mergeable;
import io.trino.spi.Page;
import io.trino.spi.predicate.NullableValue;
import io.trino.spi.type.Type;
import io.trino.sql.planner.plan.PlanNodeId;

import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import java.util.function.Supplier;

import static com.google.common.base.MoreObjects.toStringHelper;
import static com.google.common.base.Preconditions.checkState;
import static java.util.Objects.requireNonNull;

public class PartitionedOutputOperator
        implements Operator
{
    public static class PartitionedOutputFactory
            implements OutputFactory
    {
        private final PartitionFunction partitionFunction;
        private final List<Integer> partitionChannels;
        private final List<Optional<NullableValue>> partitionConstants;
        private final OutputBuffer outputBuffer;
        private final boolean replicatesAnyRow;
        private final OptionalInt nullChannel;
        private final DataSize maxMemory;
        private final PositionsAppenderFactory positionsAppenderFactory;
        private final Optional<Slice> exchangeEncryptionKey;
        private final AggregatedMemoryContext memoryContext;
        private final int pagePartitionerPoolSize;
        private final Optional<SkewedPartitionRebalancer> skewedPartitionRebalancer;

        public PartitionedOutputFactory(
                PartitionFunction partitionFunction,
                List<Integer> partitionChannels,
                List<Optional<NullableValue>> partitionConstants,
                boolean replicatesAnyRow,
                OptionalInt nullChannel,
                OutputBuffer outputBuffer,
                DataSize maxMemory,
                PositionsAppenderFactory positionsAppenderFactory,
                Optional<Slice> exchangeEncryptionKey,
                AggregatedMemoryContext memoryContext,
                int pagePartitionerPoolSize,
                Optional<SkewedPartitionRebalancer> skewedPartitionRebalancer)
        {
            this.partitionFunction = requireNonNull(partitionFunction, "partitionFunction is null");
            this.partitionChannels = requireNonNull(partitionChannels, "partitionChannels is null");
            this.partitionConstants = requireNonNull(partitionConstants, "partitionConstants is null");
            this.replicatesAnyRow = replicatesAnyRow;
            this.nullChannel = requireNonNull(nullChannel, "nullChannel is null");
            this.outputBuffer = requireNonNull(outputBuffer, "outputBuffer is null");
            this.maxMemory = requireNonNull(maxMemory, "maxMemory is null");
            this.positionsAppenderFactory = requireNonNull(positionsAppenderFactory, "positionsAppenderFactory is null");
            this.exchangeEncryptionKey = requireNonNull(exchangeEncryptionKey, "exchangeEncryptionKey is null");
            this.memoryContext = requireNonNull(memoryContext, "memoryContext is null");
            this.pagePartitionerPoolSize = pagePartitionerPoolSize;
            this.skewedPartitionRebalancer = requireNonNull(skewedPartitionRebalancer, "skewedPartitionRebalancer is null");
        }

        @Override
        public OperatorFactory createOutputOperator(
                int operatorId,
                PlanNodeId planNodeId,
                List<Type> types,
                Function<Page, Page> pagePreprocessor,
                PagesSerdeFactory serdeFactory)
        {
            return new PartitionedOutputOperatorFactory(
                    operatorId,
                    planNodeId,
                    types,
                    pagePreprocessor,
                    partitionFunction,
                    partitionChannels,
                    partitionConstants,
                    replicatesAnyRow,
                    nullChannel,
                    outputBuffer,
                    serdeFactory,
                    maxMemory,
                    positionsAppenderFactory,
                    exchangeEncryptionKey,
                    memoryContext,
                    pagePartitionerPoolSize,
                    skewedPartitionRebalancer);
        }
    }

    public static class PartitionedOutputOperatorFactory
            implements OperatorFactory
    {
        private final int operatorId;
        private final PlanNodeId planNodeId;
        private final List<Type> sourceTypes;
        private final Function<Page, Page> pagePreprocessor;
        private final PartitionFunction partitionFunction;
        private final List<Integer> partitionChannels;
        private final List<Optional<NullableValue>> partitionConstants;
        private final boolean replicatesAnyRow;
        private final OptionalInt nullChannel;
        private final OutputBuffer outputBuffer;
        private final PagesSerdeFactory serdeFactory;
        private final DataSize maxMemory;
        private final PositionsAppenderFactory positionsAppenderFactory;
        private final Optional<Slice> exchangeEncryptionKey;
        private final AggregatedMemoryContext memoryContext;
        private final int pagePartitionerPoolSize;
        private final Optional<SkewedPartitionRebalancer> skewedPartitionRebalancer;
        private final PeakTrackingMemoryContext pagePartitionersMemoryContext;
        private final Supplier<PartitionedOutputInfo> infoSupplier;
        private final PagePartitionerPool pagePartitionerPool;

        public PartitionedOutputOperatorFactory(
                int operatorId,
                PlanNodeId planNodeId,
                List<Type> sourceTypes,
                Function<Page, Page> pagePreprocessor,
                PartitionFunction partitionFunction,
                List<Integer> partitionChannels,
                List<Optional<NullableValue>> partitionConstants,
                boolean replicatesAnyRow,
                OptionalInt nullChannel,
                OutputBuffer outputBuffer,
                PagesSerdeFactory serdeFactory,
                DataSize maxMemory,
                PositionsAppenderFactory positionsAppenderFactory,
                Optional<Slice> exchangeEncryptionKey,
                AggregatedMemoryContext memoryContext,
                int pagePartitionerPoolSize,
                Optional<SkewedPartitionRebalancer> skewedPartitionRebalancer)
        {
            this.operatorId = operatorId;
            this.planNodeId = requireNonNull(planNodeId, "planNodeId is null");
            this.sourceTypes = requireNonNull(sourceTypes, "sourceTypes is null");
            this.pagePreprocessor = requireNonNull(pagePreprocessor, "pagePreprocessor is null");
            this.partitionFunction = requireNonNull(partitionFunction, "partitionFunction is null");
            this.partitionChannels = requireNonNull(partitionChannels, "partitionChannels is null");
            this.partitionConstants = requireNonNull(partitionConstants, "partitionConstants is null");
            this.replicatesAnyRow = replicatesAnyRow;
            this.nullChannel = requireNonNull(nullChannel, "nullChannel is null");
            this.outputBuffer = requireNonNull(outputBuffer, "outputBuffer is null");
            this.serdeFactory = requireNonNull(serdeFactory, "serdeFactory is null");
            this.maxMemory = requireNonNull(maxMemory, "maxMemory is null");
            this.positionsAppenderFactory = requireNonNull(positionsAppenderFactory, "positionsAppenderFactory is null");
            this.exchangeEncryptionKey = requireNonNull(exchangeEncryptionKey, "exchangeEncryptionKey is null");
            this.memoryContext = requireNonNull(memoryContext, "memoryContext is null");
            this.pagePartitionerPoolSize = pagePartitionerPoolSize;
            this.skewedPartitionRebalancer = requireNonNull(skewedPartitionRebalancer, "skewedPartitionRebalancer is null");
            this.pagePartitionersMemoryContext = new PeakTrackingMemoryContext(memoryContext);
            this.infoSupplier = createInfoSupplier(outputBuffer, pagePartitionersMemoryContext);
            this.pagePartitionerPool = new PagePartitionerPool(
                    pagePartitionerPoolSize,
                    () -> {
                        boolean partitionProcessRleAndDictionaryBlocks = true;
                        PartitionFunction function = partitionFunction;
                        if (skewedPartitionRebalancer.isPresent()) {
                            function = new SkewedPartitionFunction(partitionFunction, skewedPartitionRebalancer.get());
                            // Partition flattened Rle and Dictionary blocks since if they are scaled then we want to
                            // round-robin the entire block to increase the writing parallelism across tasks/workers.
                            partitionProcessRleAndDictionaryBlocks = false;
                        }
                        return new PagePartitioner(
                                function,
                                partitionChannels,
                                partitionConstants,
                                replicatesAnyRow,
                                nullChannel,
                                outputBuffer,
                                serdeFactory,
                                sourceTypes,
                                maxMemory,
                                positionsAppenderFactory,
                                exchangeEncryptionKey,
                                pagePartitionersMemoryContext,
                                partitionProcessRleAndDictionaryBlocks);
                    });
        }

        @Override
        public Operator createOperator(DriverContext driverContext)
        {
            OperatorContext operatorContext = driverContext.addOperatorContext(operatorId, planNodeId, PartitionedOutputOperator.class.getSimpleName());
            // all instances of this operator in the pipeline share the output buffer and the page partitioners, so their info,
            // and the serializer metrics of the pages the pool writes when it closes, are reported once for the pipeline
            operatorContext.setPipelineOperatorInfoSupplier(infoSupplier);
            operatorContext.setPipelineOperatorMetricsSupplier(pagePartitionerPool::getCloseMetrics);
            return new PartitionedOutputOperator(
                    operatorContext,
                    pagePreprocessor,
                    outputBuffer,
                    pagePartitionerPool,
                    skewedPartitionRebalancer);
        }

        @Override
        public void noMoreOperators()
        {
            pagePartitionerPool.close();
        }

        @Override
        public OperatorFactory duplicate()
        {
            return new PartitionedOutputOperatorFactory(
                    operatorId,
                    planNodeId,
                    sourceTypes,
                    pagePreprocessor,
                    partitionFunction,
                    partitionChannels,
                    partitionConstants,
                    replicatesAnyRow,
                    nullChannel,
                    outputBuffer,
                    serdeFactory,
                    maxMemory,
                    positionsAppenderFactory,
                    exchangeEncryptionKey,
                    memoryContext,
                    pagePartitionerPoolSize,
                    skewedPartitionRebalancer);
        }
    }

    private final OperatorContext operatorContext;
    private final Function<Page, Page> pagePreprocessor;
    private final PagePartitionerPool pagePartitionerPool;
    private final PagePartitioner pagePartitioner;
    private final Optional<SkewedPartitionRebalancer> skewedPartitionRebalancer;
    // outputBuffer is used only to block the operator from finishing if the outputBuffer is full
    private final OutputBuffer outputBuffer;
    private ListenableFuture<Void> isBlocked = NOT_BLOCKED;
    private boolean finished;

    public PartitionedOutputOperator(
            OperatorContext operatorContext,
            Function<Page, Page> pagePreprocessor,
            OutputBuffer outputBuffer,
            PagePartitionerPool pagePartitionerPool,
            Optional<SkewedPartitionRebalancer> skewedPartitionRebalancer)
    {
        this.operatorContext = requireNonNull(operatorContext, "operatorContext is null");
        this.pagePreprocessor = requireNonNull(pagePreprocessor, "pagePreprocessor is null");
        this.pagePartitionerPool = requireNonNull(pagePartitionerPool, "pagePartitionerPool is null");
        this.outputBuffer = requireNonNull(outputBuffer, "outputBuffer is null");
        this.pagePartitioner = requireNonNull(pagePartitionerPool.poll(), "pagePartitioner is null");
        this.skewedPartitionRebalancer = requireNonNull(skewedPartitionRebalancer, "skewedPartitionRebalancer is null");
    }

    @Override
    public OperatorContext getOperatorContext()
    {
        return operatorContext;
    }

    @Override
    public void finish()
    {
        if (finished) {
            return;
        }
        finished = true;
        operatorContext.setLatestMetrics(pagePartitionerPool.release(pagePartitioner, operatorContext));
    }

    @Override
    public boolean isFinished()
    {
        return finished && isBlocked().isDone();
    }

    @Override
    public void close()
            throws Exception
    {
        // make sure the operator is finished and partitionFunction released
        finish();
    }

    @Override
    public ListenableFuture<Void> isBlocked()
    {
        // Avoid re-synchronizing on the output buffer when operator is already blocked
        if (isBlocked.isDone()) {
            isBlocked = outputBuffer.isFull();
            if (isBlocked.isDone()) {
                isBlocked = NOT_BLOCKED;
            }
        }
        return isBlocked;
    }

    @Override
    public boolean needsInput()
    {
        return !finished && isBlocked().isDone();
    }

    @Override
    public void addInput(Page page)
    {
        requireNonNull(page, "page is null");
        checkState(!finished);

        if (page.getPositionCount() == 0) {
            return;
        }

        page = pagePreprocessor.apply(page);
        pagePartitioner.partitionPage(page, operatorContext);

        // Rebalance skewed partitions in the case of scale writer hash partitioning
        if (skewedPartitionRebalancer.isPresent()) {
            SkewedPartitionRebalancer rebalancer = skewedPartitionRebalancer.get();

            // Update data processed and partitionRowCount state
            rebalancer.addDataProcessed(page.getSizeInBytes());
            ((SkewedPartitionFunction) pagePartitioner.getPartitionFunction()).flushPartitionRowCountToRebalancer();

            // Rebalance only when output buffer is full. This resembles that the downstream writing stage is slow, and
            // we could rebalance partitions to increase the concurrency at downstream stage.
            if (!outputBuffer.isFull().isDone()) {
                rebalancer.rebalance();
            }
        }
        operatorContext.setLatestMetrics(pagePartitioner.getMetrics());
    }

    @Override
    public Page getOutput()
    {
        return null;
    }

    private static Supplier<PartitionedOutputInfo> createInfoSupplier(OutputBuffer outputBuffer, PeakTrackingMemoryContext pagePartitionersMemoryContext)
    {
        return () -> {
            // an allocation raises the current memory before the peak, so the peak is reported as at least the current memory read before it
            long pagePartitionersMemoryUsage = pagePartitionersMemoryContext.getBytes();
            long pagePartitionersPeakMemoryUsage = Math.max(pagePartitionersMemoryContext.getPeakBytes(), pagePartitionersMemoryUsage);
            return new PartitionedOutputInfo(outputBuffer.getPeakMemoryUsage(), pagePartitionersMemoryUsage, pagePartitionersPeakMemoryUsage);
        };
    }

    public static class PartitionedOutputInfo
            implements Mergeable<PartitionedOutputInfo>, OperatorInfo
    {
        private final long outputBufferPeakMemoryUsage;
        private final long pagePartitionersMemoryUsage;
        private final long pagePartitionersPeakMemoryUsage;

        @JsonCreator
        public PartitionedOutputInfo(
                @JsonProperty("outputBufferPeakMemoryUsage") long outputBufferPeakMemoryUsage,
                @JsonProperty("pagePartitionersMemoryUsage") long pagePartitionersMemoryUsage,
                @JsonProperty("pagePartitionersPeakMemoryUsage") long pagePartitionersPeakMemoryUsage)
        {
            this.outputBufferPeakMemoryUsage = outputBufferPeakMemoryUsage;
            this.pagePartitionersMemoryUsage = pagePartitionersMemoryUsage;
            this.pagePartitionersPeakMemoryUsage = pagePartitionersPeakMemoryUsage;
        }

        @JsonProperty
        public long getOutputBufferPeakMemoryUsage()
        {
            return outputBufferPeakMemoryUsage;
        }

        /**
         * Memory in bytes of the page partitioners of the pipeline, in use or pooled. The task is charged for this memory, not the operators.
         */
        @JsonProperty
        public long getPagePartitionersMemoryUsage()
        {
            return pagePartitionersMemoryUsage;
        }

        @JsonProperty
        public long getPagePartitionersPeakMemoryUsage()
        {
            return pagePartitionersPeakMemoryUsage;
        }

        @Override
        public PartitionedOutputInfo mergeWith(PartitionedOutputInfo other)
        {
            // each task has its own output buffer and page partitioners: the current memory adds up because the tasks' partitioners
            // are in use at the same time, but only the largest peak is known to have been reached
            return new PartitionedOutputInfo(
                    Math.max(outputBufferPeakMemoryUsage, other.outputBufferPeakMemoryUsage),
                    pagePartitionersMemoryUsage + other.pagePartitionersMemoryUsage,
                    Math.max(pagePartitionersPeakMemoryUsage, other.pagePartitionersPeakMemoryUsage));
        }

        @Override
        public boolean isFinal()
        {
            return true;
        }

        @Override
        public String toString()
        {
            return toStringHelper(this)
                    .add("outputBufferPeakMemoryUsage", outputBufferPeakMemoryUsage)
                    .add("pagePartitionersMemoryUsage", pagePartitionersMemoryUsage)
                    .add("pagePartitionersPeakMemoryUsage", pagePartitionersPeakMemoryUsage)
                    .toString();
        }
    }

    /**
     * Tracks the current and peak memory of the page partitioners of one pool. The peak rises when an allocation takes
     * the memory above it, without a lock, since the partitioners allocate on every page.
     */
    private static class PeakTrackingMemoryContext
            implements AggregatedMemoryContext
    {
        private final AggregatedMemoryContext parent;
        private final AtomicLong totalBytes = new AtomicLong();
        private final AtomicLong peakTotalBytes = new AtomicLong();

        public PeakTrackingMemoryContext(AggregatedMemoryContext parent)
        {
            this.parent = requireNonNull(parent, "parent is null");
        }

        @Override
        public AggregatedMemoryContext newAggregatedMemoryContext()
        {
            throw new UnsupportedOperationException("Page partitioners allocate only local memory contexts");
        }

        @Override
        public LocalMemoryContext newLocalMemoryContext(String allocationTag)
        {
            return new PeakTrackingLocalMemoryContext(parent.newLocalMemoryContext(allocationTag));
        }

        @Override
        public long getBytes()
        {
            return totalBytes.get();
        }

        public long getPeakBytes()
        {
            return peakTotalBytes.get();
        }

        @Override
        public void close()
        {
            throw new UnsupportedOperationException("Page partitioners close only their local memory contexts");
        }

        private void recordChange(long delta)
        {
            if (delta == 0) {
                return;
            }
            long total = totalBytes.addAndGet(delta);
            if (delta > 0 && total > peakTotalBytes.get()) {
                peakTotalBytes.accumulateAndGet(total, Math::max);
            }
        }

        // each page partitioner owns its context, and the pool lends the partitioner to one driver at a time
        private class PeakTrackingLocalMemoryContext
                implements LocalMemoryContext
        {
            private final LocalMemoryContext delegate;
            private long bytes;

            public PeakTrackingLocalMemoryContext(LocalMemoryContext delegate)
            {
                this.delegate = requireNonNull(delegate, "delegate is null");
            }

            @Override
            public long getBytes()
            {
                return bytes;
            }

            @Override
            public ListenableFuture<Void> setBytes(long bytes)
            {
                ListenableFuture<Void> blocked = delegate.setBytes(bytes);
                recordChange(bytes - this.bytes);
                this.bytes = bytes;
                return blocked;
            }

            @Override
            public ListenableFuture<Void> addBytes(long delta)
            {
                return setBytes(bytes + delta);
            }

            @Override
            public boolean trySetBytes(long bytes)
            {
                if (!delegate.trySetBytes(bytes)) {
                    return false;
                }
                recordChange(bytes - this.bytes);
                this.bytes = bytes;
                return true;
            }

            @Override
            public void close()
            {
                delegate.close();
                recordChange(-bytes);
                bytes = 0;
            }
        }
    }
}
