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
package io.trino.operator.exchange;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.common.primitives.Ints;
import com.google.errorprone.annotations.ThreadSafe;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.slice.XxHash64;
import io.airlift.units.DataSize;
import io.trino.Session;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.operator.HashGenerator;
import io.trino.operator.NullSafeHashCompiler;
import io.trino.operator.PartitionFunction;
import io.trino.operator.output.SkewedPartitionRebalancer;
import io.trino.spi.Page;
import io.trino.spi.type.Type;
import io.trino.sql.planner.MergePartitioningHandle;
import io.trino.sql.planner.PartitionFunctionProvider;
import io.trino.sql.planner.PartitioningHandle;
import io.trino.sql.planner.SystemPartitioningHandle;

import java.io.Closeable;
import java.util.HashSet;
import java.util.List;
import java.util.OptionalInt;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.IntStream;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.SystemSessionProperties.getQueryMaxMemoryPerNode;
import static io.trino.SystemSessionProperties.getSkewedPartitionMinDataProcessedRebalanceThreshold;
import static io.trino.SystemSessionProperties.getTaskScaleWritersMaxWriterMemoryPercentage;
import static io.trino.SystemSessionProperties.isDictionaryAggregationEnabled;
import static io.trino.operator.InterpretedHashGenerator.createChannelsHashGenerator;
import static io.trino.operator.exchange.LocalExchangeMemoryManager.DEFAULT_REPORT_STEP_BYTES;
import static io.trino.operator.exchange.LocalExchangeSink.finishedLocalExchangeSink;
import static io.trino.sql.planner.PartitioningHandle.isScaledWriterHashDistribution;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_ARBITRARY_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_BROADCAST_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_HASH_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_PASSTHROUGH_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.SCALED_WRITER_ROUND_ROBIN_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.SINGLE_DISTRIBUTION;
import static java.util.Objects.requireNonNull;
import static java.util.function.Function.identity;

@ThreadSafe
public class LocalExchange
{
    public static final int SCALE_WRITERS_MAX_PARTITIONS_PER_WRITER = 128;

    /**
     * The hash table that reads the raw partition hashes a hash partitioned exchange appends to
     * each page as a trailing BIGINT channel. Where the hash table does not read the hashes of a
     * page, the exchange appends a null instead of gathering them.
     */
    public enum HashCarry
    {
        NONE,
        // reads the hash of every row
        JOIN_BUILD,
        // does not read the hashes when every key is run-length encoded, nor, with dictionary
        // aggregation enabled, when the only key is a dictionary
        AGGREGATION,
    }

    private final HashCarry hashCarry;
    private final Supplier<LocalExchanger> exchangerSupplier;

    private final List<LocalExchangeSource> sources;
    private final AtomicInteger openSourcesCount;

    private final LocalExchangeMemoryReservation memoryReservation;

    @GuardedBy("this")
    private boolean allSourcesFinished;

    @GuardedBy("this")
    private boolean noMoreSinkFactories;

    @GuardedBy("this")
    private final Set<LocalExchangeSinkFactory> openSinkFactories = new HashSet<>();

    @GuardedBy("this")
    private final Set<LocalExchangeSink> sinks = new HashSet<>();

    @GuardedBy("this")
    private int nextSourceIndex;

    public LocalExchange(
            PartitionFunctionProvider partitionFunctionProvider,
            Session session,
            int defaultConcurrency,
            PartitioningHandle partitioning,
            OptionalInt bucketCount,
            List<Integer> partitionChannels,
            List<Type> partitionChannelTypes,
            DataSize maxBufferedBytes,
            AggregatedMemoryContext memoryContext,
            NullSafeHashCompiler hashCompiler,
            DataSize writerScalingMinDataProcessed,
            Supplier<Long> totalMemoryUsed)
    {
        this(partitionFunctionProvider,
                session,
                defaultConcurrency,
                partitioning,
                bucketCount,
                partitionChannels,
                partitionChannelTypes,
                HashCarry.NONE,
                maxBufferedBytes,
                memoryContext,
                hashCompiler,
                writerScalingMinDataProcessed,
                totalMemoryUsed);
    }

    public LocalExchange(
            PartitionFunctionProvider partitionFunctionProvider,
            Session session,
            int defaultConcurrency,
            PartitioningHandle partitioning,
            OptionalInt bucketCount,
            List<Integer> partitionChannels,
            List<Type> partitionChannelTypes,
            HashCarry hashCarry,
            DataSize maxBufferedBytes,
            AggregatedMemoryContext memoryContext,
            NullSafeHashCompiler hashCompiler,
            DataSize writerScalingMinDataProcessed,
            Supplier<Long> totalMemoryUsed)
    {
        this.hashCarry = requireNonNull(hashCarry, "hashCarry is null");
        checkArgument(hashCarry == HashCarry.NONE || partitioning.equals(FIXED_HASH_DISTRIBUTION), "Only a hash partitioned exchange can carry the partition hashes: %s", partitioning);
        // the aggregation groups a single dictionary key by its dictionary, without the row hashes
        boolean skipSingleKeyDictionary = hashCarry == HashCarry.AGGREGATION && partitionChannels.size() == 1 && isDictionaryAggregationEnabled(session);
        int bufferCount = computeBufferCount(partitioning, defaultConcurrency, partitionChannels);
        openSourcesCount = new AtomicInteger(bufferCount);
        memoryReservation = new LocalExchangeMemoryReservation(memoryContext.newLocalMemoryContext(LocalExchange.class.getSimpleName()));

        if (partitioning.equals(SINGLE_DISTRIBUTION) || partitioning.equals(FIXED_ARBITRARY_DISTRIBUTION)) {
            LocalExchangeMemoryManager memoryManager = new LocalExchangeMemoryManager(maxBufferedBytes.toBytes(), memoryReservation);
            sources = IntStream.range(0, bufferCount)
                    .mapToObj(_ -> new LocalExchangeSource(memoryManager, this::sourceFinished))
                    .collect(toImmutableList());
            exchangerSupplier = () -> new RandomExchanger(asPageConsumers(sources), memoryManager);
        }
        else if (partitioning.equals(FIXED_PASSTHROUGH_DISTRIBUTION)) {
            // split the report step so all managers together report at most two steps above the buffered bytes
            List<LocalExchangeMemoryManager> memoryManagers = IntStream.range(0, bufferCount)
                    .mapToObj(_ -> new LocalExchangeMemoryManager(maxBufferedBytes.toBytes() / bufferCount, memoryReservation, DEFAULT_REPORT_STEP_BYTES / bufferCount))
                    .collect(toImmutableList());
            sources = memoryManagers.stream()
                    .map(memoryManager -> new LocalExchangeSource(memoryManager, this::sourceFinished))
                    .collect(toImmutableList());
            AtomicInteger nextSource = new AtomicInteger();
            exchangerSupplier = () -> {
                int currentSource = nextSource.getAndIncrement();
                checkState(currentSource < sources.size(), "no more sources");
                return new PassthroughExchanger(sources.get(currentSource), memoryManagers.get(currentSource));
            };
        }
        else if (partitioning.equals(SCALED_WRITER_ROUND_ROBIN_DISTRIBUTION)) {
            LocalExchangeMemoryManager memoryManager = new LocalExchangeMemoryManager(maxBufferedBytes.toBytes(), memoryReservation);
            sources = IntStream.range(0, bufferCount)
                    .mapToObj(_ -> new LocalExchangeSource(memoryManager, this::sourceFinished))
                    .collect(toImmutableList());
            AtomicLong dataProcessed = new AtomicLong(0);
            exchangerSupplier = () -> new ScaleWriterExchanger(
                    asPageConsumers(sources),
                    memoryManager,
                    maxBufferedBytes.toBytes(),
                    dataProcessed,
                    writerScalingMinDataProcessed,
                    totalMemoryUsed,
                    getQueryMaxMemoryPerNode(session).toBytes());
        }
        else if (isScaledWriterHashDistribution(partitioning)) {
            int partitionCount = bufferCount * SCALE_WRITERS_MAX_PARTITIONS_PER_WRITER;
            SkewedPartitionRebalancer skewedPartitionRebalancer = new SkewedPartitionRebalancer(
                    partitionCount,
                    bufferCount,
                    1,
                    writerScalingMinDataProcessed.toBytes(),
                    getSkewedPartitionMinDataProcessedRebalanceThreshold(session).toBytes());
            LocalExchangeMemoryManager memoryManager = new LocalExchangeMemoryManager(maxBufferedBytes.toBytes(), memoryReservation);
            sources = IntStream.range(0, bufferCount)
                    .mapToObj(_ -> new LocalExchangeSource(memoryManager, this::sourceFinished))
                    .collect(toImmutableList());

            exchangerSupplier = () -> {
                PartitionFunction partitionFunction = createPartitionFunction(
                        partitionFunctionProvider,
                        session,
                        bucketCount,
                        partitioning,
                        hashCompiler,
                        partitionCount,
                        partitionChannels,
                        partitionChannelTypes);
                return new ScaleWriterPartitioningExchanger(
                        asPageConsumers(sources),
                        memoryManager,
                        maxBufferedBytes.toBytes(),
                        createPartitionPagePreparer(partitioning, partitionChannels),
                        partitionFunction,
                        partitionCount,
                        skewedPartitionRebalancer,
                        totalMemoryUsed,
                        getQueryMaxMemoryPerNode(session).toBytes(),
                        getTaskScaleWritersMaxWriterMemoryPercentage(session));
            };
        }
        else if (partitioning.equals(FIXED_HASH_DISTRIBUTION) || partitioning.getCatalogHandle().isPresent() ||
                (partitioning.getConnectorHandle() instanceof MergePartitioningHandle)) {
            LocalExchangeMemoryManager memoryManager = new LocalExchangeMemoryManager(maxBufferedBytes.toBytes(), memoryReservation);
            sources = IntStream.range(0, bufferCount)
                    .mapToObj(_ -> new LocalExchangeSource(memoryManager, this::sourceFinished))
                    .collect(toImmutableList());
            exchangerSupplier = () -> {
                PartitionFunction partitionFunction = createPartitionFunction(
                        partitionFunctionProvider,
                        session,
                        bucketCount,
                        partitioning,
                        hashCompiler,
                        bufferCount,
                        partitionChannels,
                        partitionChannelTypes);
                return new PartitioningExchanger(
                        asPageConsumers(sources),
                        memoryManager,
                        createPartitionPagePreparer(partitioning, partitionChannels),
                        partitionFunction,
                        hashCarry,
                        skipSingleKeyDictionary,
                        Ints.toArray(partitionChannels));
            };
        }
        else {
            throw new IllegalArgumentException("Unsupported local exchange partitioning " + partitioning);
        }
    }

    public int getBufferCount()
    {
        return sources.size();
    }

    @VisibleForTesting
    public HashCarry getHashCarry()
    {
        return hashCarry;
    }

    public synchronized LocalExchangeSinkFactory createSinkFactory()
    {
        checkState(!noMoreSinkFactories, "No more sink factories already set");
        LocalExchangeSinkFactory newFactory = new LocalExchangeSinkFactory(this);
        openSinkFactories.add(newFactory);
        return newFactory;
    }

    public synchronized LocalExchangeSource getNextSource()
    {
        checkState(nextSourceIndex < sources.size(), "All operators already created");
        LocalExchangeSource result = sources.get(nextSourceIndex);
        nextSourceIndex++;
        return result;
    }

    /**
     * Closes the sources that were not handed out, since no operator will read them.
     */
    public void closeUnusedSources()
    {
        checkNotHoldsLock(this);

        List<LocalExchangeSource> unusedSources;
        synchronized (this) {
            unusedSources = sources.subList(nextSourceIndex, sources.size());
            nextSourceIndex = sources.size();
        }
        unusedSources.forEach(LocalExchangeSource::close);
    }

    private static Function<Page, Page> createPartitionPagePreparer(PartitioningHandle partitioning, List<Integer> partitionChannels)
    {
        Function<Page, Page> partitionPagePreparer;
        if (partitioning.getConnectorHandle() instanceof SystemPartitioningHandle) {
            partitionPagePreparer = identity();
        }
        else {
            int[] partitionChannelsArray = Ints.toArray(partitionChannels);
            partitionPagePreparer = page -> page.getColumns(partitionChannelsArray);
        }
        return partitionPagePreparer;
    }

    private static PartitionFunction createPartitionFunction(
            PartitionFunctionProvider partitionFunctionProvider,
            Session session,
            OptionalInt optionalBucketCount,
            PartitioningHandle partitioningHandle,
            NullSafeHashCompiler hashCompiler,
            int partitionCount,
            List<Integer> partitionChannels,
            List<Type> partitionChannelTypes)
    {
        checkArgument(Integer.bitCount(partitionCount) == 1, "partitionCount must be a power of 2");

        if (partitioningHandle.getConnectorHandle() instanceof SystemPartitioningHandle) {
            HashGenerator hashGenerator = createChannelsHashGenerator(partitionChannelTypes, Ints.toArray(partitionChannels), hashCompiler);
            return new LocalPartitionGenerator(hashGenerator, partitionCount);
        }

        // Distribute buckets assigned to this node among threads.
        // The same bucket function (with the same bucket count) as for node
        // partitioning must be used. This way rows within a single bucket
        // will be being processed by single thread.
        int bucketCount = optionalBucketCount.orElseThrow(() -> new IllegalArgumentException("Bucket count must be set before non-system partition function can be created"));
        int[] bucketToPartition = new int[bucketCount];

        for (int bucket = 0; bucket < bucketCount; bucket++) {
            // mix the bucket bits so we don't use the same bucket number used to distribute between stages
            int hashedBucket = (int) XxHash64.hash(Long.reverse(bucket));
            bucketToPartition[bucket] = hashedBucket & (partitionCount - 1);
        }

        return partitionFunctionProvider.getPartitionFunction(session, partitioningHandle, partitionChannelTypes, bucketToPartition);
    }

    private void sourceFinished()
    {
        checkNotHoldsLock(this);

        if (openSourcesCount.decrementAndGet() != 0) {
            return;
        }

        // all sources are finished, so finish the sinks
        List<LocalExchangeSink> openSinks;
        synchronized (this) {
            allSourcesFinished = true;

            openSinks = ImmutableList.copyOf(sinks);
            sinks.clear();
        }

        // finished sources hold no pages
        memoryReservation.close();

        // since all sources are finished there is no reason to allow new pages to be added
        // this can happen with a limit query
        openSinks.forEach(LocalExchangeSink::finish);
        checkAllSinksComplete();
    }

    private LocalExchangeSink createSink(LocalExchangeSinkFactory factory)
    {
        checkNotHoldsLock(this);

        synchronized (this) {
            checkState(openSinkFactories.contains(factory), "Factory is already closed");

            if (allSourcesFinished) {
                // all sources have completed so return a sink that is already finished
                return finishedLocalExchangeSink();
            }

            // Note: exchanger can be stateful so create a new one for each sink
            LocalExchanger exchanger = exchangerSupplier.get();
            LocalExchangeSink sink = new LocalExchangeSink(exchanger, this::sinkFinished);
            sinks.add(sink);
            return sink;
        }
    }

    private void sinkFinished(LocalExchangeSink sink)
    {
        checkNotHoldsLock(this);

        synchronized (this) {
            sinks.remove(sink);
        }
        checkAllSinksComplete();
    }

    private void noMoreSinkFactories()
    {
        checkNotHoldsLock(this);

        synchronized (this) {
            noMoreSinkFactories = true;
        }
        checkAllSinksComplete();
    }

    private void sinkFactoryClosed(LocalExchangeSinkFactory sinkFactory)
    {
        checkNotHoldsLock(this);

        synchronized (this) {
            openSinkFactories.remove(sinkFactory);
        }
        checkAllSinksComplete();
    }

    private void checkAllSinksComplete()
    {
        checkNotHoldsLock(this);

        synchronized (this) {
            if (!noMoreSinkFactories || !openSinkFactories.isEmpty() || !sinks.isEmpty()) {
                return;
            }
        }

        sources.forEach(LocalExchangeSource::finish);
    }

    @VisibleForTesting
    LocalExchangeSource getSource(int partitionIndex)
    {
        return sources.get(partitionIndex);
    }

    private static void checkNotHoldsLock(Object lock)
    {
        checkState(!Thread.holdsLock(lock), "Cannot execute this method while holding a lock");
    }

    private static int computeBufferCount(PartitioningHandle partitioning, int defaultConcurrency, List<Integer> partitionChannels)
    {
        int bufferCount;
        if (partitioning.equals(SINGLE_DISTRIBUTION)) {
            bufferCount = 1;
            checkArgument(partitionChannels.isEmpty(), "Gather exchange must not have partition channels");
        }
        else if (partitioning.equals(FIXED_BROADCAST_DISTRIBUTION)) {
            bufferCount = defaultConcurrency;
            checkArgument(partitionChannels.isEmpty(), "Broadcast exchange must not have partition channels");
        }
        else if (partitioning.equals(FIXED_ARBITRARY_DISTRIBUTION)) {
            bufferCount = defaultConcurrency;
            checkArgument(partitionChannels.isEmpty(), "Arbitrary exchange must not have partition channels");
        }
        else if (partitioning.equals(FIXED_PASSTHROUGH_DISTRIBUTION)) {
            bufferCount = defaultConcurrency;
            checkArgument(partitionChannels.isEmpty(), "Passthrough exchange must not have partition channels");
        }
        else if (partitioning.equals(SCALED_WRITER_ROUND_ROBIN_DISTRIBUTION)) {
            // Even when scale writers is enabled, the buffer count or the number of drivers will remain constant.
            // However, only some of them are actively doing the work.
            bufferCount = defaultConcurrency;
            checkArgument(partitionChannels.isEmpty(), "Scaled writer exchange must not have partition channels");
        }
        else if (isScaledWriterHashDistribution(partitioning)) {
            // Even when scale writers is enabled, the buffer count or the number of drivers will remain constant.
            // However, only some of them might be actively doing the work.
            bufferCount = defaultConcurrency;
        }
        else if (partitioning.equals(FIXED_HASH_DISTRIBUTION) || partitioning.getCatalogHandle().isPresent() ||
                (partitioning.getConnectorHandle() instanceof MergePartitioningHandle)) {
            // partitioned exchange
            bufferCount = defaultConcurrency;
        }
        else {
            throw new IllegalArgumentException("Unsupported local exchange partitioning " + partitioning);
        }
        return bufferCount;
    }

    private static List<Consumer<Page>> asPageConsumers(List<LocalExchangeSource> sources)
    {
        return sources.stream()
                .map(buffer -> (Consumer<Page>) buffer::addPage)
                .collect(toImmutableList());
    }

    // Sink factory is entirely a pass thought to LocalExchange.
    // This class only exists as a separate entity to deal with the complex lifecycle caused
    // by operator factories (e.g., duplicate and noMoreSinkFactories).
    @ThreadSafe
    public static class LocalExchangeSinkFactory
            implements Closeable
    {
        private final LocalExchange exchange;

        private LocalExchangeSinkFactory(LocalExchange exchange)
        {
            this.exchange = requireNonNull(exchange, "exchange is null");
        }

        public LocalExchangeSink createSink()
        {
            return exchange.createSink(this);
        }

        public LocalExchangeSinkFactory duplicate()
        {
            return exchange.createSinkFactory();
        }

        @Override
        public void close()
        {
            exchange.sinkFactoryClosed(this);
        }

        public void noMoreSinkFactories()
        {
            exchange.noMoreSinkFactories();
        }
    }
}
