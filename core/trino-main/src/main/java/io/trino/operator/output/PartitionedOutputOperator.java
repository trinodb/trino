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
import com.google.common.annotations.VisibleForTesting;
import com.google.common.util.concurrent.ListenableFuture;
import io.airlift.slice.Slice;
import io.airlift.units.DataSize;
import io.trino.execution.buffer.OutputBuffer;
import io.trino.execution.buffer.PagesSerdeFactory;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.DriverContext;
import io.trino.operator.NullSafeHashCompiler;
import io.trino.operator.Operator;
import io.trino.operator.OperatorContext;
import io.trino.operator.OperatorFactory;
import io.trino.operator.OperatorInfo;
import io.trino.operator.OutputFactory;
import io.trino.operator.PartitionFunction;
import io.trino.operator.RuntimeConstraintRequest;
import io.trino.operator.RuntimeConstraintWiringContext;
import io.trino.operator.output.PartitionedOutputBloomFilter.State;
import io.trino.spi.Mergeable;
import io.trino.spi.Page;
import io.trino.spi.metrics.Metrics;
import io.trino.spi.predicate.NullableValue;
import io.trino.spi.type.Type;
import io.trino.sql.planner.plan.PlanNodeId;
import jakarta.annotation.Nullable;

import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;

import static com.google.common.base.MoreObjects.toStringHelper;
import static com.google.common.base.Preconditions.checkArgument;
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
        private final Optional<SaltingPartitionFunction.Factory> saltingPartitionFunctionFactory;
        private final NullSafeHashCompiler hashCompiler;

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
                Optional<SkewedPartitionRebalancer> skewedPartitionRebalancer,
                Optional<SaltingPartitionFunction.Factory> saltingPartitionFunctionFactory,
                NullSafeHashCompiler hashCompiler)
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
            this.saltingPartitionFunctionFactory = requireNonNull(saltingPartitionFunctionFactory, "saltingPartitionFunctionFactory is null");
            this.hashCompiler = requireNonNull(hashCompiler, "hashCompiler is null");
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
                    skewedPartitionRebalancer,
                    saltingPartitionFunctionFactory,
                    hashCompiler);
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
        private final Optional<SaltingPartitionFunction.Factory> saltingPartitionFunctionFactory;
        private final NullSafeHashCompiler hashCompiler;
        private final PeakTrackingMemoryContext pagePartitionersMemoryContext;
        private final Supplier<PartitionedOutputInfo> infoSupplier;
        private final PagePartitionerPool pagePartitionerPool;
        private final PartitionedOutputBloomFilter bloomFilter;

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
                Optional<SkewedPartitionRebalancer> skewedPartitionRebalancer,
                Optional<SaltingPartitionFunction.Factory> saltingPartitionFunctionFactory,
                NullSafeHashCompiler hashCompiler)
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
            this.saltingPartitionFunctionFactory = requireNonNull(saltingPartitionFunctionFactory, "saltingPartitionFunctionFactory is null");
            checkArgument(skewedPartitionRebalancer.isEmpty() || saltingPartitionFunctionFactory.isEmpty(), "Output keys cannot be salted when skewed partitions are rebalanced");
            this.hashCompiler = requireNonNull(hashCompiler, "hashCompiler is null");
            this.bloomFilter = new PartitionedOutputBloomFilter(
                    sourceTypes,
                    partitionFunction,
                    partitionChannels,
                    partitionConstants,
                    replicatesAnyRow,
                    nullChannel,
                    skewedPartitionRebalancer.isPresent(),
                    saltingPartitionFunctionFactory.isPresent(),
                    hashCompiler);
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
                        else if (saltingPartitionFunctionFactory.isPresent()) {
                            function = saltingPartitionFunctionFactory.get().create(partitionFunction);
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
            PartitionedOutputOperator operator = new PartitionedOutputOperator(
                    operatorContext,
                    pagePreprocessor,
                    outputBuffer,
                    pagePartitionerPool,
                    skewedPartitionRebalancer,
                    bloomFilter);
            bloomFilter.operatorCreated();
            return operator;
        }

        /// Consumes the request of the join this output's partitioning serves for the Bloom filter of its build keys. The
        /// output is the end of the request's route, whether or not it binds the filter.
        @Override
        public void propagateRuntimeConstraint(RuntimeConstraintRequest request, Consumer<RuntimeConstraintRequest> input, RuntimeConstraintWiringContext context)
        {
            if (!bloomFilter.bind(request, context)) {
                context.stop(request);
            }
        }

        @VisibleForTesting
        PartitionedOutputBloomFilter getBloomFilter()
        {
            return bloomFilter;
        }

        @Override
        public void noMoreOperators()
        {
            bloomFilter.noMoreOperators();
            pagePartitionerPool.close();
        }

        @Override
        public OperatorFactory duplicate()
        {
            // The duplicate, such as the output of a right or full join's outer rows, binds and waits for the filter on its
            // own, so a task waits for the filter at most once per output factory: once, plus once per outer join in the
            // fragment, and never once per split.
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
                    skewedPartitionRebalancer,
                    saltingPartitionFunctionFactory,
                    hashCompiler);
        }
    }

    private final OperatorContext operatorContext;
    private final Function<Page, Page> pagePreprocessor;
    private final PagePartitionerPool pagePartitionerPool;
    private final PagePartitioner pagePartitioner;
    private final Optional<SkewedPartitionRebalancer> skewedPartitionRebalancer;
    // outputBuffer is used only to block the operator from finishing if the outputBuffer is full
    private final OutputBuffer outputBuffer;
    private final PartitionedOutputBloomFilter bloomFilter;
    private final BloomFilterStats bloomStats = new BloomFilterStats();
    private ListenableFuture<Void> isBlocked = NOT_BLOCKED;
    private boolean finishing;
    private boolean finished;
    private boolean closed;
    // the task's window for the Bloom filter while the operator waits in it
    @Nullable
    private BloomWait bloomWait;
    private long bloomWaitStartNanos;
    // the page the operator took when it started waiting, held and charged to the operator until the window ends
    @Nullable
    private Page pendingPage;

    private PartitionedOutputOperator(
            OperatorContext operatorContext,
            Function<Page, Page> pagePreprocessor,
            OutputBuffer outputBuffer,
            PagePartitionerPool pagePartitionerPool,
            Optional<SkewedPartitionRebalancer> skewedPartitionRebalancer,
            PartitionedOutputBloomFilter bloomFilter)
    {
        this.operatorContext = requireNonNull(operatorContext, "operatorContext is null");
        this.pagePreprocessor = requireNonNull(pagePreprocessor, "pagePreprocessor is null");
        this.pagePartitionerPool = requireNonNull(pagePartitionerPool, "pagePartitionerPool is null");
        this.outputBuffer = requireNonNull(outputBuffer, "outputBuffer is null");
        this.pagePartitioner = requireNonNull(pagePartitionerPool.poll(), "pagePartitioner is null");
        this.skewedPartitionRebalancer = requireNonNull(skewedPartitionRebalancer, "skewedPartitionRebalancer is null");
        this.bloomFilter = requireNonNull(bloomFilter, "bloomFilter is null");
    }

    @Override
    public OperatorContext getOperatorContext()
    {
        return operatorContext;
    }

    @Override
    public void finish()
    {
        finishing = true;
        if (finished) {
            return;
        }
        // An operator that holds a page keeps waiting for the filter after its input ends, so the page of a split that
        // ends with its first page is filtered too. The driver calls finish again once the window ended.
        if (bloomWait != null) {
            if (!bloomWait.future().isDone()) {
                return;
            }
            endBloomWait();
        }
        finished = true;
        // the pool may close the partitioner or keep it idle, so the operator adds the rows its split tested to the task's
        // counts first, and reports a partition they stop
        pagePartitioner.publishBloomCounts(bloomStats);
        operatorContext.setLatestMetrics(withBloomFilterMetrics(pagePartitionerPool.release(pagePartitioner, operatorContext)));
    }

    @Override
    public boolean isFinished()
    {
        return finished && isOutputBlocked().isDone();
    }

    @Override
    public void close()
            throws Exception
    {
        if (closed) {
            return;
        }
        closed = true;
        // a closed operator sends nothing more, so it drops the page it holds and stops waiting
        pendingPage = null;
        try {
            endBloomWait();
            // make sure the operator is finished and partitionFunction released
            finish();
        }
        finally {
            bloomFilter.operatorClosed();
        }
    }

    @Override
    public ListenableFuture<Void> isBlocked()
    {
        if (bloomWait != null) {
            ListenableFuture<Void> blocked = bloomWait.future();
            if (!blocked.isDone()) {
                return blocked;
            }
            endBloomWait();
        }
        return isOutputBlocked();
    }

    /// Stops waiting for the Bloom filter, and partitions the page the operator held: filtered when the filter arrived in
    /// the window, and unfiltered otherwise.
    private void endBloomWait()
    {
        BloomWait wait = bloomWait;
        if (wait == null) {
            return;
        }
        bloomWait = null;
        bloomStats.recordWait(System.nanoTime() - bloomWaitStartNanos, wait.claimTimeout());
        Page page = pendingPage;
        pendingPage = null;
        operatorContext.localUserMemoryContext().setBytes(0);
        if (page != null) {
            partitionPageWithBloomFilter(page);
        }
    }

    private ListenableFuture<Void> isOutputBlocked()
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
        return !finishing && isBlocked().isDone();
    }

    @Override
    public void addInput(Page page)
    {
        requireNonNull(page, "page is null");
        checkState(!finishing);

        if (page.getPositionCount() == 0) {
            return;
        }

        page = pagePreprocessor.apply(page);
        // without an active Bloom filter the operator partitions exactly as an output without a Bloom request does
        if (bloomFilter.isActive()) {
            addInputWithBloomFilter(page);
            return;
        }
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

    private void addInputWithBloomFilter(Page page)
    {
        if (bloomFilter.filter() == null) {
            // The task's first page after binding starts its window, and each operator holds the page it took until the
            // window ends: a task with no rows holds nothing back, and once the window ended no operator waits again.
            BloomWait wait = bloomFilter.openWait(operatorContext.getDriverContext().getTimeoutExecutor());
            if (wait != null) {
                bloomWait = wait;
                bloomWaitStartNanos = System.nanoTime();
                pendingPage = page;
                // every output driver of the task may hold a page for the whole window, so the page is charged while held
                operatorContext.localUserMemoryContext().setBytes(page.getRetainedSizeInBytes());
                return;
            }
        }
        partitionPageWithBloomFilter(page);
    }

    /// Partitions a page of an output that bound a Bloom filter, which never rebalances skewed partitions. The Bloom
    /// metrics change with every page, so the operator reports them when it finishes rather than per page.
    private void partitionPageWithBloomFilter(Page page)
    {
        // the filter is installed after the binding, so a driver that sees the filter sees the binding
        AppliedBloomFilter filter = bloomFilter.filter();
        if (filter != null) {
            pagePartitioner.partitionPage(page, bloomFilter.binding(), filter, bloomStats, operatorContext);
        }
        else {
            pagePartitioner.partitionPage(page, operatorContext);
        }
        operatorContext.setLatestMetrics(pagePartitioner.getMetrics());
    }

    private Metrics withBloomFilterMetrics(Metrics metrics)
    {
        // read the state once: a request can reach the output while its drivers run
        State state = bloomFilter.state();
        if (state == null) {
            return metrics;
        }
        return metrics.mergeWith(bloomStats.getMetrics(state, bloomFilter.filterBytes()));
    }

    /// The metrics of the Bloom filter a partitioned output applies, among the operator's metrics.
    public static Metrics bloomFilterMetrics(Metrics operatorMetrics)
    {
        return BloomFilterStats.filterMetrics(operatorMetrics);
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
    public static class PeakTrackingMemoryContext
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
