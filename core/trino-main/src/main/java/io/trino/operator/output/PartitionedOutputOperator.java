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
import io.trino.operator.output.BloomWaitPolicy.BloomWait;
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
import java.util.function.Consumer;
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
        private final NullSafeHashCompiler hashCompiler;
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
            this.hashCompiler = requireNonNull(hashCompiler, "hashCompiler is null");
            this.bloomFilter = new PartitionedOutputBloomFilter(
                    sourceTypes,
                    partitionFunction,
                    partitionChannels,
                    partitionConstants,
                    replicatesAnyRow,
                    nullChannel,
                    skewedPartitionRebalancer.isPresent(),
                    hashCompiler);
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
                                memoryContext,
                                partitionProcessRleAndDictionaryBlocks);
                    });
        }

        @Override
        public Operator createOperator(DriverContext driverContext)
        {
            OperatorContext operatorContext = driverContext.addOperatorContext(operatorId, planNodeId, PartitionedOutputOperator.class.getSimpleName());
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
        /// output is the end of a producer output request's route, whether or not it binds the filter.
        @Override
        public void propagateRuntimeConstraint(RuntimeConstraintRequest request, Consumer<RuntimeConstraintRequest> input, RuntimeConstraintWiringContext context)
        {
            if (!request.isProducerOutputScoped() || !bloomFilter.bind(request, context)) {
                context.stop(this, request);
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
    // the page the operator took when it started waiting, held until the window ends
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
        operatorContext.setInfoSupplier(new PartitionedOutputInfoSupplier(outputBuffer));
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
        PartitionedOutputBloomFilter.State state = bloomFilter.state();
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

    public static class PartitionedOutputInfoSupplier
            implements Supplier<PartitionedOutputInfo>
    {
        private final OutputBuffer outputBuffer;

        PartitionedOutputInfoSupplier(OutputBuffer outputBuffer)
        {
            this.outputBuffer = requireNonNull(outputBuffer, "outputBuffer is null");
        }

        @Override
        public PartitionedOutputInfo get()
        {
            // note that outputBuffer.getPeakMemoryUsage() will produce peak across many operators
            // this is suboptimal but hard to fix properly
            return new PartitionedOutputInfo(outputBuffer.getPeakMemoryUsage());
        }
    }

    public static class PartitionedOutputInfo
            implements Mergeable<PartitionedOutputInfo>, OperatorInfo
    {
        private final long outputBufferPeakMemoryUsage;

        @JsonCreator
        public PartitionedOutputInfo(@JsonProperty("outputBufferPeakMemoryUsage") long outputBufferPeakMemoryUsage)
        {
            this.outputBufferPeakMemoryUsage = outputBufferPeakMemoryUsage;
        }

        @JsonProperty
        public long getOutputBufferPeakMemoryUsage()
        {
            return outputBufferPeakMemoryUsage;
        }

        @Override
        public PartitionedOutputInfo mergeWith(PartitionedOutputInfo other)
        {
            return new PartitionedOutputInfo(Math.max(outputBufferPeakMemoryUsage, other.outputBufferPeakMemoryUsage));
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
                    .toString();
        }
    }
}
