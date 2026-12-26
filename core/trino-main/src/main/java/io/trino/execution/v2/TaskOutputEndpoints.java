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
import com.google.common.collect.ImmutableSet;
import com.google.common.util.concurrent.ListenableFuture;
import io.airlift.slice.Slice;
import io.airlift.units.DataSize;
import io.trino.Session;
import io.trino.exchange.ExchangeEncryptionKey;
import io.trino.execution.TaskManagerConfig;
import io.trino.execution.buffer.OutputBuffer;
import io.trino.execution.buffer.PagesSerdeFactory;
import io.trino.execution.v2.spill.SpillStorage;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.PartitionFunction;
import io.trino.operator.TaskContext;
import io.trino.operator.output.OutputPartitionFunction;
import io.trino.operator.output.PagePartitioner;
import io.trino.operator.output.PagePartitionerPool;
import io.trino.operator.output.PartitionArguments;
import io.trino.operator.output.PartitionedOutputOperator.PartitionedOutputInfo;
import io.trino.operator.output.PartitionedOutputOperator.PeakTrackingMemoryContext;
import io.trino.operator.output.PositionsAppenderFactory;
import io.trino.operator.output.SaltingPartitionFunction;
import io.trino.operator.output.SkewedPartitionFunction;
import io.trino.operator.output.SkewedPartitionRebalancer;
import io.trino.spi.Page;
import io.trino.spi.block.BlockEncodingSerde;
import io.trino.spi.type.Type;
import io.trino.sql.planner.LocalExecutionPlanner;
import io.trino.sql.planner.MergePartitioningHandle;
import io.trino.sql.planner.PartitionFunctionProvider;
import io.trino.sql.planner.Partitioning;
import io.trino.sql.planner.PartitioningHandle;
import io.trino.sql.planner.PartitioningScheme;
import io.trino.sql.planner.PlanFragment;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.type.BlockTypeOperators;
import io.trino.util.Ciphers;

import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.concurrent.Future;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.IntStream;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.util.concurrent.Futures.immediateVoidFuture;
import static io.trino.SystemSessionProperties.getPagePartitioningBufferPoolSize;
import static io.trino.execution.buffer.PipelinedOutputBuffers.BufferType.BROADCAST;
import static io.trino.server.protocol.spooling.SpooledMetadataBlockSerde.SPOOLING_METADATA_TYPE;
import static io.trino.sql.planner.SystemPartitioningHandle.COORDINATOR_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_ARBITRARY_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_BROADCAST_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_HASH_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.SCALED_WRITER_HASH_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.SCALED_WRITER_ROUND_ROBIN_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.SINGLE_DISTRIBUTION;
import static java.lang.Math.max;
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
    private final BlockTypeOperators blockTypeOperators;
    private final BlockEncodingSerde blockEncodingSerde;
    private final PositionsAppenderFactory positionsAppenderFactory;
    private final DataSize maxPartitioningBufferSize;
    private final DataSize maxOutputBufferSize;

    public TaskOutputEndpoints(PartitionFunctionProvider partitionFunctionProvider, BlockTypeOperators blockTypeOperators, BlockEncodingSerde blockEncodingSerde, TaskManagerConfig taskManagerConfig)
    {
        this.partitionFunctionProvider = requireNonNull(partitionFunctionProvider, "partitionFunctionProvider is null");
        this.blockTypeOperators = requireNonNull(blockTypeOperators, "blockTypeOperators is null");
        this.blockEncodingSerde = requireNonNull(blockEncodingSerde, "blockEncodingSerde is null");
        this.positionsAppenderFactory = new PositionsAppenderFactory();
        this.maxPartitioningBufferSize = taskManagerConfig.getMaxPagePartitioningBufferSize();
        this.maxOutputBufferSize = taskManagerConfig.getSinkMaxBufferSize();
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

    /**
     * Bind the output of a task that starts before the coordinator chooses between broadcasting
     * and partitioning it. The fragment carries the partitioned output. A broadcast sends every
     * row of the same layout to every consumer, so it needs nothing else from the partitioning.
     */
    AdaptiveOutput adaptiveOutput(
            TaskContext taskContext,
            PlanFragment fragment,
            PagesSerdeFactory serdeFactory,
            Optional<SpillStorage> spillStorage,
            OutputBuffer outputBuffer)
    {
        PartitioningScheme partitioned = fragment.getOutputPartitioningScheme();
        PartitioningHandle handle = partitioned.getPartitioning().getHandle();
        checkArgument(!BUFFER_ROUTED.contains(handle) && fragment.getOutputSkewedBucketCount().isEmpty() && !fragment.isSampleOutputKeys(), "Undecided output cannot be partitioned: %s", handle);
        PartitioningScheme broadcast = new PartitioningScheme(Partitioning.create(FIXED_BROADCAST_DISTRIBUTION, ImmutableList.of()), partitioned.getOutputLayout());
        List<Integer> channels = IntStream.range(0, partitioned.getOutputLayout().size()).boxed().collect(toImmutableList());
        return new AdaptiveOutput(
                taskContext,
                outputBuffer.getUndecidedOutput().orElseThrow(),
                partitioned.getOutputTypes(),
                type -> sink(
                        // The sinks of the pipelines create these, and report the statistics under their own ids
                        0,
                        taskContext,
                        fragment.getRoot().getId(),
                        type == BROADCAST ? broadcast : partitioned,
                        OptionalInt.empty(),
                        false,
                        Function.identity(),
                        channels,
                        serdeFactory,
                        outputBuffer),
                spillStorage,
                maxPartitioningBufferSize.toBytes() + maxOutputBufferSize.toBytes());
    }

    /**
     * Bind the output of a supported fragment once per task. The preprocessor selects the
     * output layout from the pipeline channels, and may repeat a channel. The output channels
     * name its selection, so a batch pipeline loads only the columns it publishes. Use the
     * serde factory the exchange readers use, so both agree on compression.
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
        unsupportedReason(fragment).ifPresent(reason -> {
            throw new IllegalArgumentException(reason);
        });
        return sink(
                operatorId,
                taskContext,
                fragment.getRoot().getId(),
                fragment.getOutputPartitioningScheme(),
                fragment.getOutputSkewedBucketCount(),
                fragment.isSampleOutputKeys(),
                pagePreprocessor,
                outputChannels,
                serdeFactory,
                outputBuffer);
    }

    private EndpointFactory<Sink> sink(
            int operatorId,
            TaskContext taskContext,
            PlanNodeId planNodeId,
            PartitioningScheme scheme,
            OptionalInt skewedBucketCount,
            boolean sampleOutputKeys,
            Function<Page, Page> pagePreprocessor,
            List<Integer> outputChannels,
            PagesSerdeFactory serdeFactory,
            OutputBuffer outputBuffer)
    {
        Session session = taskContext.getSession();
        Optional<Slice> encryptionKey = ExchangeEncryptionKey.keyFor(session, outputBuffer);
        List<Type> outputTypes = scheme.getOutputLayout().stream()
                .map(Symbol::type)
                .collect(toImmutableList());
        checkArgument(
                outputChannels.size() == outputTypes.size(),
                "Expected %s output channels, but got %s",
                outputTypes.size(),
                outputChannels.size());
        if (BUFFER_ROUTED.contains(scheme.getPartitioning().getHandle())) {
            return TaskOutputSink.createFactory(
                    operatorId,
                    planNodeId,
                    outputBuffer,
                    pagePreprocessor,
                    Optional.of(outputChannels),
                    outputTypes,
                    serdeFactory,
                    encryptionKey.map(Ciphers::deserializeAesEncryptionKey));
        }

        // Partitioning arguments refer to the output layout, after the preprocessor
        PartitionArguments arguments = PartitionArguments.create(scheme);
        OutputPartitionFunction output = OutputPartitionFunction.create(session, partitionFunctionProvider, scheme, skewedBucketCount, arguments.types());
        PartitionFunction partitionFunction = output.partitionFunction();
        Optional<SkewedPartitionRebalancer> rebalancer = output.rebalancer();
        Supplier<PartitionFunction> partitionerFunctions;
        if (rebalancer.isPresent()) {
            partitionerFunctions = () -> new SkewedPartitionFunction(partitionFunction, rebalancer.get());
        }
        else if (sampleOutputKeys) {
            var salting = new SaltingPartitionFunction.Factory(arguments.types(), blockTypeOperators, blockEncodingSerde, taskContext.getHotKeyTracker());
            partitionerFunctions = () -> salting.create(partitionFunction);
        }
        else {
            partitionerFunctions = () -> partitionFunction;
        }

        // Partitioners outlive drivers in the pool, so the task holds their memory.
        // PagePartitioner discards the future returned by setBytes, so track the pool's
        // reservation future here for PartitionedOutputSink to park on.
        // TODO: Temporary glue for the V1 PagePartitioner. Drop PartitionerMemory once the
        //  partitioner charges V2 memory and waits for it.
        PeakTrackingMemoryContext trackedMemory = new PeakTrackingMemoryContext(taskContext.newAggregateMemoryContext());
        PartitionerMemory memoryContext = new PartitionerMemory(trackedMemory);
        PagePartitionerPool partitioners = new PagePartitionerPool(
                getPagePartitioningBufferPoolSize(session),
                () -> new PagePartitioner(
                        partitionerFunctions.get(),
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
        Supplier<PartitionedOutputInfo> infoSupplier = () -> {
            // An allocation raises the current memory before the peak, so read the current memory first
            long partitionerBytes = trackedMemory.getBytes();
            return new PartitionedOutputInfo(outputBuffer.getPeakMemoryUsage(), partitionerBytes, max(partitionerBytes, trackedMemory.getPeakBytes()));
        };
        // Lent dictionaries stay in the partitions like their buffered rows, so the same size bounds them
        return PartitionedOutputSink.createFactory(operatorId, planNodeId, outputBuffer, pagePreprocessor, outputChannels, partitioners, memoryContext::getMemoryFuture, maxPartitioningBufferSize, rebalancer, infoSupplier);
    }

    private static final class PartitionerMemory
            implements AggregatedMemoryContext
    {
        private final AggregatedMemoryContext delegate;
        private final PartitionerUsage usage = new PartitionerUsage();

        private PartitionerMemory(AggregatedMemoryContext delegate)
        {
            this.delegate = requireNonNull(delegate, "delegate is null");
        }

        ListenableFuture<Void> getMemoryFuture()
        {
            return usage.getMemoryFuture();
        }

        @Override
        public AggregatedMemoryContext newAggregatedMemoryContext()
        {
            throw new UnsupportedOperationException("Page partitioners allocate only local memory contexts");
        }

        @Override
        public LocalMemoryContext newLocalMemoryContext(String allocationTag)
        {
            return new TrackedLocalMemoryContext(delegate.newLocalMemoryContext(allocationTag), usage);
        }

        @Override
        public long getBytes()
        {
            return delegate.getBytes();
        }

        @Override
        public void waitForMemory()
        {
            throw new UnsupportedOperationException("The output sink waits for the memory of page partitioners");
        }

        @Override
        public void close()
        {
            throw new UnsupportedOperationException("Page partitioners close only their local memory contexts");
        }
    }

    private static final class PartitionerUsage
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
        private final PartitionerUsage usage;

        private TrackedLocalMemoryContext(LocalMemoryContext delegate, PartitionerUsage usage)
        {
            this.delegate = requireNonNull(delegate, "delegate is null");
            this.usage = requireNonNull(usage, "usage is null");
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
            usage.record(future);
            return future;
        }

        @Override
        public ListenableFuture<Void> addBytes(long delta)
        {
            return setBytes(delegate.getBytes() + delta);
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
