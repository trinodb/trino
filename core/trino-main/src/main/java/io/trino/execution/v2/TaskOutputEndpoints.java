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

import com.google.common.collect.ImmutableSet;
import com.google.common.util.concurrent.ListenableFuture;
import io.airlift.slice.Slice;
import io.airlift.units.DataSize;
import io.trino.Session;
import io.trino.exchange.ExchangeEncryptionKey;
import io.trino.execution.TaskManagerConfig;
import io.trino.execution.buffer.OutputBuffer;
import io.trino.execution.buffer.PagesSerdeFactory;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.PartitionFunction;
import io.trino.operator.TaskContext;
import io.trino.operator.output.PagePartitioner;
import io.trino.operator.output.PagePartitionerPool;
import io.trino.operator.output.PartitionArguments;
import io.trino.operator.output.PositionsAppenderFactory;
import io.trino.operator.output.SkewedPartitionFunction;
import io.trino.operator.output.SkewedPartitionRebalancer;
import io.trino.spi.Page;
import io.trino.spi.type.Type;
import io.trino.sql.planner.LocalExecutionPlanner;
import io.trino.sql.planner.MergePartitioningHandle;
import io.trino.sql.planner.PartitionFunctionProvider;
import io.trino.sql.planner.PartitioningHandle;
import io.trino.sql.planner.PartitioningScheme;
import io.trino.sql.planner.PlanFragment;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.type.BlockTypeOperators;
import io.trino.util.Ciphers;

import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Future;
import java.util.function.Function;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.util.concurrent.Futures.immediateVoidFuture;
import static io.trino.SystemSessionProperties.getPagePartitioningBufferPoolSize;
import static io.trino.SystemSessionProperties.getSkewedPartitionMinDataProcessedRebalanceThreshold;
import static io.trino.SystemSessionProperties.getWriterScalingMinDataProcessed;
import static io.trino.operator.output.SkewedPartitionRebalancer.createPartitionFunction;
import static io.trino.operator.output.SkewedPartitionRebalancer.getTaskCount;
import static io.trino.server.protocol.spooling.SpooledMetadataBlockSerde.SPOOLING_METADATA_TYPE;
import static io.trino.sql.planner.LocalExecutionPlanner.getPartitionedWriterCountBasedOnMemory;
import static io.trino.sql.planner.SystemPartitioningHandle.COORDINATOR_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_ARBITRARY_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_BROADCAST_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_HASH_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.SCALED_WRITER_HASH_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.SCALED_WRITER_ROUND_ROBIN_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.SINGLE_DISTRIBUTION;
import static java.lang.Math.ceil;
import static java.util.Objects.requireNonNull;

/**
 * Binds the sink that writes a fragment's output to the task output buffer.
 */
public final class TaskOutputEndpoints
{
    // The output buffer routes pages for these, so each driver only serializes its pages
    private static final Set<PartitioningHandle> BUFFER_ROUTED = ImmutableSet.of(
            SINGLE_DISTRIBUTION,
            COORDINATOR_DISTRIBUTION,
            FIXED_BROADCAST_DISTRIBUTION,
            FIXED_ARBITRARY_DISTRIBUTION,
            SCALED_WRITER_ROUND_ROBIN_DISTRIBUTION);

    private final PartitionFunctionProvider partitionFunctionProvider;
    private final PositionsAppenderFactory positionsAppenderFactory;
    private final DataSize maxPartitioningBufferSize;

    public TaskOutputEndpoints(PartitionFunctionProvider partitionFunctionProvider, BlockTypeOperators blockTypeOperators, TaskManagerConfig taskManagerConfig)
    {
        this.partitionFunctionProvider = requireNonNull(partitionFunctionProvider, "partitionFunctionProvider is null");
        this.positionsAppenderFactory = new PositionsAppenderFactory(blockTypeOperators);
        this.maxPartitioningBufferSize = taskManagerConfig.getMaxPagePartitioningBufferSize();
    }

    /**
     * A connector partitioning routes with the connector's bucket function, a merge routes each
     * change by its operation to the connector's insert or update layout, and scaled writers
     * rebalance skewed partitions, as on the stock engine.
     */
    public static Optional<String> unsupportedReason(PlanFragment fragment)
    {
        PartitioningScheme scheme = fragment.getOutputPartitioningScheme();
        PartitioningHandle handle = scheme.getPartitioning().getHandle();
        if (BUFFER_ROUTED.contains(handle)) {
            return Optional.empty();
        }
        if (!handle.equals(FIXED_HASH_DISTRIBUTION) && !handle.equals(SCALED_WRITER_HASH_DISTRIBUTION) && handle.getCatalogHandle().isEmpty() &&
                !(handle.getConnectorHandle() instanceof MergePartitioningHandle)) {
            return Optional.of("Unsupported output partitioning: " + handle);
        }
        if (scheme.getBucketToPartition().isEmpty()) {
            return Optional.of("Missing output bucket mapping");
        }
        return Optional.empty();
    }

    /**
     * Bind the output of a supported fragment once per task. The preprocessor selects the
     * output layout from the pipeline channels, and may repeat a channel. Use the serde
     * factory the exchange readers use, so both agree on compression.
     */
    public EndpointFactory<Sink> sink(
            int operatorId,
            TaskContext taskContext,
            PlanFragment fragment,
            Function<Page, Page> pagePreprocessor,
            PagesSerdeFactory serdeFactory,
            OutputBuffer outputBuffer)
    {
        return sink(operatorId, taskContext, fragment, pagePreprocessor, Optional.empty(), serdeFactory, outputBuffer);
    }

    /**
     * The output channels name the preprocessor's selection, so a batch pipeline
     * loads only the columns it publishes.
     */
    public EndpointFactory<Sink> sink(
            int operatorId,
            TaskContext taskContext,
            PlanFragment fragment,
            Function<Page, Page> pagePreprocessor,
            List<Integer> outputChannels,
            PagesSerdeFactory serdeFactory,
            OutputBuffer outputBuffer)
    {
        return sink(operatorId, taskContext, fragment, pagePreprocessor, Optional.of(outputChannels), serdeFactory, outputBuffer);
    }

    /**
     * Bind the root output of a query whose client reads spooled segments. The pipeline ends in
     * the rows describing the segments rather than the fragment's output layout, so the sink
     * checks and sends those rows as stock does. Each row stands for a whole segment, so the
     * sink publishes it as it arrives rather than holding it back to fill a page.
     */
    public static EndpointFactory<Sink> spooledSink(
            int operatorId,
            TaskContext taskContext,
            PlanFragment fragment,
            PagesSerdeFactory serdeFactory,
            OutputBuffer outputBuffer)
    {
        PartitioningHandle handle = fragment.getOutputPartitioningScheme().getPartitioning().getHandle();
        checkArgument(BUFFER_ROUTED.contains(handle), "Unsupported spooled output partitioning: %s", handle);
        return TaskOutputSink.createFactory(
                operatorId,
                fragment.getRoot().getId(),
                outputBuffer,
                LocalExecutionPlanner::validateSpooledLayoutProcessor,
                Optional.empty(),
                List.of(SPOOLING_METADATA_TYPE),
                serdeFactory,
                ExchangeEncryptionKey.keyFor(taskContext.getSession(), outputBuffer).map(Ciphers::deserializeAesEncryptionKey),
                false);
    }

    private EndpointFactory<Sink> sink(
            int operatorId,
            TaskContext taskContext,
            PlanFragment fragment,
            Function<Page, Page> pagePreprocessor,
            Optional<List<Integer>> outputChannels,
            PagesSerdeFactory serdeFactory,
            OutputBuffer outputBuffer)
    {
        unsupportedReason(fragment).ifPresent(reason -> {
            throw new IllegalArgumentException(reason);
        });
        Session session = taskContext.getSession();
        PlanNodeId planNodeId = fragment.getRoot().getId();
        PartitioningScheme scheme = fragment.getOutputPartitioningScheme();
        Optional<Slice> encryptionKey = ExchangeEncryptionKey.keyFor(session, outputBuffer);
        List<Type> outputTypes = scheme.getOutputLayout().stream()
                .map(Symbol::type)
                .collect(toImmutableList());
        outputChannels.ifPresent(channels -> checkArgument(
                channels.size() == outputTypes.size(),
                "Expected %s output channels, but got %s",
                outputTypes.size(),
                channels.size()));
        if (BUFFER_ROUTED.contains(scheme.getPartitioning().getHandle())) {
            return TaskOutputSink.createFactory(
                    operatorId,
                    planNodeId,
                    outputBuffer,
                    pagePreprocessor,
                    outputChannels,
                    outputTypes,
                    serdeFactory,
                    encryptionKey.map(Ciphers::deserializeAesEncryptionKey));
        }

        // Partitioning arguments refer to the output layout, after the preprocessor
        PartitionArguments arguments = PartitionArguments.create(scheme);
        PartitionFunction partitionFunction;
        Optional<SkewedPartitionRebalancer> rebalancer;
        if (fragment.getOutputSkewedBucketCount().isPresent()) {
            // Scaled writers spread a skewed partition over more writer tasks, as on the stock engine,
            // using at most half the writers of each task
            partitionFunction = createPartitionFunction(session, partitionFunctionProvider, scheme.getPartitioning().getHandle(), fragment.getOutputSkewedBucketCount().orElseThrow(), arguments.types());
            rebalancer = Optional.of(new SkewedPartitionRebalancer(
                    partitionFunction.partitionCount(),
                    getTaskCount(scheme),
                    (int) ceil(0.5 * getPartitionedWriterCountBasedOnMemory(session)),
                    getWriterScalingMinDataProcessed(session).toBytes(),
                    getSkewedPartitionMinDataProcessedRebalanceThreshold(session).toBytes()));
        }
        else {
            partitionFunction = partitionFunctionProvider.getPartitionFunction(
                    session,
                    scheme.getPartitioning().getHandle(),
                    arguments.types(),
                    scheme.getBucketToPartition().orElseThrow());
            rebalancer = Optional.empty();
        }

        // Partitioners outlive drivers in the pool, so the task holds their memory.
        // PagePartitioner discards the future returned by setBytes, so track the pool's
        // reservation future here for PartitionedOutputSink to park on.
        // TODO: Temporary glue for the V1 PagePartitioner. Drop PartitionerMemory once the
        //  partitioner charges V2 memory and waits for it.
        PartitionerMemory memoryContext = new PartitionerMemory(taskContext.newAggregateMemoryContext());
        PagePartitionerPool partitioners = new PagePartitionerPool(
                getPagePartitioningBufferPoolSize(session),
                () -> new PagePartitioner(
                        rebalancer.<PartitionFunction>map(skewed -> new SkewedPartitionFunction(partitionFunction, skewed)).orElse(partitionFunction),
                        arguments.channels(),
                        arguments.constants(),
                        scheme.isReplicateNullsAndAny(),
                        arguments.nullChannel(),
                        outputBuffer,
                        serdeFactory,
                        outputTypes,
                        maxPartitioningBufferSize,
                        positionsAppenderFactory,
                        encryptionKey,
                        memoryContext,
                        // A scaled partition spreads every row, never a whole run-length or dictionary block
                        rebalancer.isEmpty()));
        // Lent dictionaries stay in the partitions like their buffered rows, so the same size bounds them
        return PartitionedOutputSink.createFactory(operatorId, planNodeId, outputBuffer, pagePreprocessor, outputChannels, partitioners, memoryContext::getMemoryFuture, maxPartitioningBufferSize, rebalancer);
    }

    private static final class PartitionerMemory
            implements AggregatedMemoryContext
    {
        private final AggregatedMemoryContext delegate;
        private final MemoryFutureTracker tracker;

        private PartitionerMemory(AggregatedMemoryContext delegate)
        {
            this(delegate, new MemoryFutureTracker());
        }

        private PartitionerMemory(AggregatedMemoryContext delegate, MemoryFutureTracker tracker)
        {
            this.delegate = requireNonNull(delegate, "delegate is null");
            this.tracker = requireNonNull(tracker, "tracker is null");
        }

        ListenableFuture<Void> getMemoryFuture()
        {
            return tracker.getMemoryFuture();
        }

        @Override
        public AggregatedMemoryContext newAggregatedMemoryContext()
        {
            return new PartitionerMemory(delegate.newAggregatedMemoryContext(), tracker);
        }

        @Override
        public LocalMemoryContext newLocalMemoryContext(String allocationTag)
        {
            return new TrackedLocalMemoryContext(delegate.newLocalMemoryContext(allocationTag), tracker);
        }

        @Override
        public long getBytes()
        {
            return delegate.getBytes();
        }

        @Override
        public void waitForMemory()
        {
            delegate.waitForMemory();
        }

        @Override
        public void close()
        {
            delegate.close();
        }
    }

    private static final class MemoryFutureTracker
    {
        private static final ListenableFuture<Void> NOT_BLOCKED = immediateVoidFuture();

        private volatile ListenableFuture<Void> memoryFuture = NOT_BLOCKED;

        // TODO: Temporary, with PartitionerMemory: keeps the futures PagePartitioner drops
        void record(ListenableFuture<Void> future)
        {
            if (future.state() == Future.State.SUCCESS) {
                return;
            }
            synchronized (this) {
                if (memoryFuture.state() != Future.State.FAILED) {
                    memoryFuture = future;
                }
            }
        }

        ListenableFuture<Void> getMemoryFuture()
        {
            ListenableFuture<Void> future = memoryFuture;
            if (future.state() == Future.State.SUCCESS) {
                return NOT_BLOCKED;
            }
            return future;
        }
    }

    private static final class TrackedLocalMemoryContext
            implements LocalMemoryContext
    {
        private final LocalMemoryContext delegate;
        private final MemoryFutureTracker tracker;

        private TrackedLocalMemoryContext(LocalMemoryContext delegate, MemoryFutureTracker tracker)
        {
            this.delegate = requireNonNull(delegate, "delegate is null");
            this.tracker = requireNonNull(tracker, "tracker is null");
        }

        @Override
        public long getBytes()
        {
            return delegate.getBytes();
        }

        @Override
        public ListenableFuture<Void> setBytes(long bytes)
        {
            ListenableFuture<Void> future = delegate.setBytes(bytes);
            tracker.record(future);
            return future;
        }

        @Override
        public ListenableFuture<Void> addBytes(long delta)
        {
            ListenableFuture<Void> future = delegate.addBytes(delta);
            tracker.record(future);
            return future;
        }

        @Override
        public boolean trySetBytes(long bytes)
        {
            return delegate.trySetBytes(bytes);
        }

        @Override
        public void close()
        {
            delegate.close();
        }
    }
}
