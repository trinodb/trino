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

import com.google.common.collect.ImmutableList;
import com.google.common.util.concurrent.ListenableFuture;
import io.airlift.units.DataSize;
import io.trino.SequencePageBuilder;
import io.trino.Session;
import io.trino.block.BlockAssertions;
import io.trino.connector.CatalogHandle;
import io.trino.memory.MemoryPool;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.FlatHashStrategyCompiler;
import io.trino.operator.NullSafeHashCompiler;
import io.trino.operator.TaskContext;
import io.trino.operator.exchange.LocalExchange.HashCarry;
import io.trino.operator.exchange.LocalExchange.LocalExchangeSinkFactory;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.connector.BucketFunction;
import io.trino.spi.connector.ConnectorBucketNodeMap;
import io.trino.spi.connector.ConnectorNodePartitioningProvider;
import io.trino.spi.connector.ConnectorPartitioningHandle;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorTransactionHandle;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.planner.PartitionFunctionProvider;
import io.trino.sql.planner.PartitioningHandle;
import io.trino.testing.TestingTaskContext;
import io.trino.testing.TestingTransactionHandle;
import io.trino.testing.services.junit.SequentialMethods;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.Supplier;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.slice.Slices.utf8Slice;
import static io.airlift.units.DataSize.Unit.GIGABYTE;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.SystemSessionProperties.DICTIONARY_AGGREGATION;
import static io.trino.SystemSessionProperties.QUERY_MAX_MEMORY_PER_NODE;
import static io.trino.SystemSessionProperties.SKEWED_PARTITION_MIN_DATA_PROCESSED_REBALANCE_THRESHOLD;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.operator.InterpretedHashGenerator.createChannelsHashGenerator;
import static io.trino.operator.PageAssertions.assertPageEquals;
import static io.trino.spi.connector.ConnectorBucketNodeMap.createBucketNodeMap;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_ARBITRARY_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_HASH_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_PASSTHROUGH_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.SCALED_WRITER_HASH_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.SCALED_WRITER_ROUND_ROBIN_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.SINGLE_DISTRIBUTION;
import static io.trino.testing.TestingHandles.TEST_CATALOG_HANDLE;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static java.util.stream.IntStream.range;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_METHOD;

@TestInstance(PER_METHOD)
@SequentialMethods
public class TestLocalExchange
{
    private static final List<Type> TYPES = ImmutableList.of(BIGINT);
    private static final DataSize RETAINED_PAGE_SIZE = DataSize.ofBytes(createPage(42).getRetainedSizeInBytes());
    private static final DataSize PAGE_SIZE = DataSize.ofBytes(createPage(42).getSizeInBytes());
    private static final DataSize LOCAL_EXCHANGE_MAX_BUFFERED_BYTES = DataSize.of(32, MEGABYTE);
    private static final NullSafeHashCompiler HASH_COMPILER = new NullSafeHashCompiler(new TypeOperators());
    private static final Session SESSION = testSessionBuilder().build();
    private static final DataSize WRITER_SCALING_MIN_DATA_PROCESSED = DataSize.of(32, MEGABYTE);
    private static final Supplier<Long> TOTAL_MEMORY_USED = () -> 0L;
    private static final OptionalInt BUCKET_COUNT = OptionalInt.of(8);

    private final ConcurrentMap<CatalogHandle, ConnectorNodePartitioningProvider> partitionManagers = new ConcurrentHashMap<>();
    private PartitionFunctionProvider functionProvider;
    private final PartitioningHandle customScalingPartitioningHandle = getCustomScalingPartitioningHandle();
    private ScheduledExecutorService scheduledExecutor;

    @BeforeEach
    public void setUp()
    {
        functionProvider = new PartitionFunctionProvider(
                new NullSafeHashCompiler(new TypeOperators()),
                catalogHandle -> {
                    ConnectorNodePartitioningProvider result = partitionManagers.get(catalogHandle);
                    checkArgument(result != null, "No partition manager for catalog handle: %s", catalogHandle);
                    return result;
                });
        scheduledExecutor = newSingleThreadScheduledExecutor(daemonThreadsNamed(getClass().getSimpleName() + "-scheduledExecutor-%s"));
    }

    @AfterEach
    public void tearDown()
    {
        scheduledExecutor.shutdownNow();
        scheduledExecutor = null;
    }

    @Test
    public void testGatherSingleWriter()
    {
        LocalExchange localExchange = new LocalExchange(
                functionProvider,
                SESSION,
                8,
                SINGLE_DISTRIBUTION,
                BUCKET_COUNT,
                ImmutableList.of(),
                ImmutableList.of(),
                DataSize.ofBytes(retainedSizeOfPages(99)),
                newSimpleAggregatedMemoryContext(),
                HASH_COMPILER,
                WRITER_SCALING_MIN_DATA_PROCESSED,
                TOTAL_MEMORY_USED);

        run(localExchange, exchange -> {
            assertThat(exchange.getBufferCount()).isEqualTo(1);
            assertExchangeTotalBufferedBytes(exchange, 0);

            LocalExchangeSinkFactory sinkFactory = exchange.createSinkFactory();
            sinkFactory.noMoreSinkFactories();

            LocalExchangeSource source = exchange.getNextSource();
            assertSource(source, 0);

            LocalExchangeSink sink = sinkFactory.createSink();
            sinkFactory.close();

            assertSinkCanWrite(sink);
            assertSource(source, 0);

            // add the first page which should cause the reader to unblock
            ListenableFuture<Void> readFuture = source.waitForReading();
            assertThat(readFuture.isDone()).isFalse();
            sink.addPage(createPage(0));
            assertThat(readFuture.isDone()).isTrue();
            assertExchangeTotalBufferedBytes(exchange, 1);

            assertSource(source, 1);

            sink.addPage(createPage(1));
            assertSource(source, 2);
            assertExchangeTotalBufferedBytes(exchange, 2);

            assertRemovePage(source, createPage(0));
            assertSource(source, 1);
            assertExchangeTotalBufferedBytes(exchange, 1);

            assertRemovePage(source, createPage(1));
            assertSource(source, 0);
            assertExchangeTotalBufferedBytes(exchange, 0);

            sink.addPage(createPage(2));
            sink.addPage(createPage(3));
            assertSource(source, 2);
            assertExchangeTotalBufferedBytes(exchange, 2);

            sink.finish();
            assertSinkFinished(sink);

            assertSource(source, 2);

            assertRemovePage(source, createPage(2));
            assertSource(source, 1);
            assertSinkFinished(sink);
            assertExchangeTotalBufferedBytes(exchange, 1);

            assertRemovePage(source, createPage(3));
            assertSourceFinished(source);
            assertExchangeTotalBufferedBytes(exchange, 0);
        });
    }

    @Test
    public void testRandom()
    {
        LocalExchange localExchange = new LocalExchange(
                functionProvider,
                SESSION,
                2,
                FIXED_ARBITRARY_DISTRIBUTION,
                BUCKET_COUNT,
                ImmutableList.of(),
                ImmutableList.of(),
                LOCAL_EXCHANGE_MAX_BUFFERED_BYTES,
                newSimpleAggregatedMemoryContext(),
                HASH_COMPILER,
                WRITER_SCALING_MIN_DATA_PROCESSED,
                TOTAL_MEMORY_USED);

        run(localExchange, exchange -> {
            assertThat(exchange.getBufferCount()).isEqualTo(2);
            assertExchangeTotalBufferedBytes(exchange, 0);

            LocalExchangeSinkFactory sinkFactory = exchange.createSinkFactory();
            sinkFactory.noMoreSinkFactories();
            LocalExchangeSink sink = sinkFactory.createSink();
            assertSinkCanWrite(sink);
            sinkFactory.close();

            LocalExchangeSource sourceA = exchange.getNextSource();
            assertSource(sourceA, 0);

            LocalExchangeSource sourceB = exchange.getNextSource();
            assertSource(sourceB, 0);

            for (int i = 0; i < 100; i++) {
                Page page = createPage(0);
                sink.addPage(page);
                assertExchangeTotalBufferedBytes(exchange, i + 1);

                LocalExchangeBufferInfo bufferInfoA = sourceA.getBufferInfo();
                LocalExchangeBufferInfo bufferInfoB = sourceB.getBufferInfo();
                assertThat(bufferInfoA.getBufferedBytes() + bufferInfoB.getBufferedBytes()).isEqualTo(retainedSizeOfPages(i + 1));
                assertThat(bufferInfoA.getBufferedPages() + bufferInfoB.getBufferedPages()).isEqualTo(i + 1);
            }

            // we should get ~50 pages per source, but we should get at least some pages in each buffer
            assertThat(sourceA.getBufferInfo().getBufferedPages() > 0).isTrue();
            assertThat(sourceB.getBufferInfo().getBufferedPages() > 0).isTrue();
            assertExchangeTotalBufferedBytes(exchange, 100);
        });
    }

    @Test
    public void testScaleWriter()
    {
        LocalExchange localExchange = new LocalExchange(
                functionProvider,
                SESSION,
                3,
                SCALED_WRITER_ROUND_ROBIN_DISTRIBUTION,
                BUCKET_COUNT,
                ImmutableList.of(),
                ImmutableList.of(),
                DataSize.ofBytes(retainedSizeOfPages(4)),
                newSimpleAggregatedMemoryContext(),
                HASH_COMPILER,
                DataSize.ofBytes(sizeOfPages(2)),
                TOTAL_MEMORY_USED);

        run(localExchange, exchange -> {
            assertThat(exchange.getBufferCount()).isEqualTo(3);
            assertExchangeTotalBufferedBytes(exchange, 0);

            LocalExchangeSinkFactory sinkFactory = exchange.createSinkFactory();
            sinkFactory.noMoreSinkFactories();
            LocalExchangeSink sink = sinkFactory.createSink();
            assertSinkCanWrite(sink);
            sinkFactory.close();

            LocalExchangeSource sourceA = exchange.getNextSource();
            assertSource(sourceA, 0);

            LocalExchangeSource sourceB = exchange.getNextSource();
            assertSource(sourceB, 0);

            LocalExchangeSource sourceC = exchange.getNextSource();
            assertSource(sourceC, 0);

            sink.addPage(createPage(0));
            sink.addPage(createPage(0));
            assertThat(sourceA.getBufferInfo().getBufferedPages()).isEqualTo(2);
            assertThat(sourceB.getBufferInfo().getBufferedPages()).isEqualTo(0);
            assertThat(sourceC.getBufferInfo().getBufferedPages()).isEqualTo(0);

            // writer min output size and buffered data size limits are exceeded, so we should see pages in sourceB
            sink.addPage(createPage(0));
            assertThat(sourceA.getBufferInfo().getBufferedPages()).isEqualTo(2);
            assertThat(sourceB.getBufferInfo().getBufferedPages()).isEqualTo(1);
            assertThat(sourceC.getBufferInfo().getBufferedPages()).isEqualTo(0);

            assertRemovePage(sourceA, createPage(0));
            assertRemovePage(sourceA, createPage(0));

            // writer min output size and buffered data size limits are exceeded again,
            sink.addPage(createPage(0));
            sink.addPage(createPage(0));
            sink.addPage(createPage(0));
            assertThat(sourceA.getBufferInfo().getBufferedPages()).isEqualTo(1);
            assertThat(sourceB.getBufferInfo().getBufferedPages()).isEqualTo(2);
            assertThat(sourceC.getBufferInfo().getBufferedPages()).isEqualTo(1);
        });
    }

    @Test
    public void testNoWriterScalingWhenOnlyBufferSizeLimitIsExceeded()
    {
        LocalExchange localExchange = new LocalExchange(
                functionProvider,
                SESSION,
                3,
                SCALED_WRITER_ROUND_ROBIN_DISTRIBUTION,
                BUCKET_COUNT,
                ImmutableList.of(),
                ImmutableList.of(),
                DataSize.ofBytes(retainedSizeOfPages(4)),
                newSimpleAggregatedMemoryContext(),
                HASH_COMPILER,
                DataSize.ofBytes(sizeOfPages(10)),
                TOTAL_MEMORY_USED);

        run(localExchange, exchange -> {
            assertThat(exchange.getBufferCount()).isEqualTo(3);
            assertExchangeTotalBufferedBytes(exchange, 0);

            LocalExchangeSinkFactory sinkFactory = exchange.createSinkFactory();
            sinkFactory.noMoreSinkFactories();
            LocalExchangeSink sink = sinkFactory.createSink();
            assertSinkCanWrite(sink);
            sinkFactory.close();

            LocalExchangeSource sourceA = exchange.getNextSource();
            assertSource(sourceA, 0);

            LocalExchangeSource sourceB = exchange.getNextSource();
            assertSource(sourceB, 0);

            LocalExchangeSource sourceC = exchange.getNextSource();
            assertSource(sourceC, 0);

            range(0, 6).forEach(_ -> sink.addPage(createPage(0)));
            assertThat(sourceA.getBufferInfo().getBufferedPages()).isEqualTo(6);
            assertThat(sourceB.getBufferInfo().getBufferedPages()).isEqualTo(0);
            assertThat(sourceC.getBufferInfo().getBufferedPages()).isEqualTo(0);
        });
    }

    @Test
    public void testScalingWithTwoDifferentPartitions()
    {
        testScalingWithTwoDifferentPartitions(customScalingPartitioningHandle);
        testScalingWithTwoDifferentPartitions(SCALED_WRITER_HASH_DISTRIBUTION);
    }

    private void testScalingWithTwoDifferentPartitions(PartitioningHandle partitioningHandle)
    {
        LocalExchange localExchange = new LocalExchange(
                functionProvider,
                testSessionBuilder()
                        .setSystemProperty(SKEWED_PARTITION_MIN_DATA_PROCESSED_REBALANCE_THRESHOLD, "20kB")
                        .setSystemProperty(QUERY_MAX_MEMORY_PER_NODE, "256MB")
                        .build(),
                4,
                partitioningHandle,
                BUCKET_COUNT,
                ImmutableList.of(0),
                TYPES,
                DataSize.ofBytes(retainedSizeOfPages(2)),
                newSimpleAggregatedMemoryContext(),
                HASH_COMPILER,
                DataSize.of(10, KILOBYTE),
                TOTAL_MEMORY_USED);

        run(localExchange, exchange -> {
            assertThat(exchange.getBufferCount()).isEqualTo(4);
            assertExchangeTotalBufferedBytes(exchange, 0);

            LocalExchangeSinkFactory sinkFactory = exchange.createSinkFactory();
            sinkFactory.noMoreSinkFactories();
            LocalExchangeSink sink = sinkFactory.createSink();
            assertSinkCanWrite(sink);
            sinkFactory.close();

            LocalExchangeSource sourceA = exchange.getNextSource();
            assertSource(sourceA, 0);

            LocalExchangeSource sourceB = exchange.getNextSource();
            assertSource(sourceB, 0);

            LocalExchangeSource sourceC = exchange.getNextSource();
            assertSource(sourceC, 0);

            LocalExchangeSource sourceD = exchange.getNextSource();
            assertSource(sourceD, 0);

            sink.addPage(createSingleValuePage(0, 1000));
            sink.addPage(createSingleValuePage(0, 1000));
            sink.addPage(createSingleValuePage(1, 2));
            sink.addPage(createSingleValuePage(1, 2));

            // Two partitions are assigned to two different writers
            assertSource(sourceA, 2);
            assertSource(sourceB, 0);
            assertSource(sourceC, 0);
            assertSource(sourceD, 2);

            sink.addPage(createSingleValuePage(0, 1000));
            sink.addPage(createSingleValuePage(0, 1000));
            sink.addPage(createSingleValuePage(0, 1000));
            sink.addPage(createSingleValuePage(0, 1000));

            // partition 0 is assigned to writer B after scaling.
            assertSource(sourceA, 2);
            assertSource(sourceB, 2);
            assertSource(sourceC, 0);
            assertSource(sourceD, 4);

            sink.addPage(createSingleValuePage(0, 1000));
            sink.addPage(createSingleValuePage(0, 1000));
            sink.addPage(createSingleValuePage(0, 1000));
            sink.addPage(createSingleValuePage(0, 1000));

            // partition 0 is assigned to writer A after scaling.
            assertSource(sourceA, 3);
            assertSource(sourceB, 4);
            assertSource(sourceC, 0);
            assertSource(sourceD, 5);

            sink.addPage(createSingleValuePage(0, 1000));
            sink.addPage(createSingleValuePage(0, 1000));
            sink.addPage(createSingleValuePage(0, 1000));
            sink.addPage(createSingleValuePage(0, 1000));

            // partition 0 is assigned to writer C after scaling.
            assertSource(sourceA, 4);
            assertSource(sourceB, 5);
            assertSource(sourceC, 1);
            assertSource(sourceD, 6);

            sink.addPage(createSingleValuePage(1, 10000));
            sink.addPage(createSingleValuePage(1, 10000));
            sink.addPage(createSingleValuePage(1, 10000));
            sink.addPage(createSingleValuePage(1, 10000));

            // partition 1 is assigned to writer B after scaling.
            assertSource(sourceA, 5);
            assertSource(sourceB, 8);
            assertSource(sourceC, 1);
            assertSource(sourceD, 6);

            sink.addPage(createSingleValuePage(1, 10000));
            sink.addPage(createSingleValuePage(1, 10000));
            sink.addPage(createSingleValuePage(1, 10000));
            sink.addPage(createSingleValuePage(1, 10000));

            // partition 1 is assigned to writer C and D after scaling.
            assertSource(sourceA, 6);
            assertSource(sourceB, 9);
            assertSource(sourceC, 2);
            assertSource(sourceD, 7);
        });
    }

    @Test
    public void testScaledWriterRoundRobinExchangerWhenTotalMemoryUsedIsGreaterThanLimit()
    {
        AtomicLong totalMemoryUsed = new AtomicLong();
        LocalExchange localExchange = new LocalExchange(
                functionProvider,
                testSessionBuilder()
                        .setSystemProperty(QUERY_MAX_MEMORY_PER_NODE, "11MB")
                        .build(),
                3,
                SCALED_WRITER_ROUND_ROBIN_DISTRIBUTION,
                BUCKET_COUNT,
                ImmutableList.of(),
                ImmutableList.of(),
                DataSize.ofBytes(retainedSizeOfPages(4)),
                newSimpleAggregatedMemoryContext(),
                HASH_COMPILER,
                DataSize.ofBytes(sizeOfPages(2)),
                totalMemoryUsed::get);

        run(localExchange, exchange -> {
            assertThat(exchange.getBufferCount()).isEqualTo(3);
            assertExchangeTotalBufferedBytes(exchange, 0);

            LocalExchangeSinkFactory sinkFactory = exchange.createSinkFactory();
            sinkFactory.noMoreSinkFactories();
            LocalExchangeSink sink = sinkFactory.createSink();
            assertSinkCanWrite(sink);
            sinkFactory.close();

            LocalExchangeSource sourceA = exchange.getNextSource();
            assertSource(sourceA, 0);

            LocalExchangeSource sourceB = exchange.getNextSource();
            assertSource(sourceB, 0);

            LocalExchangeSource sourceC = exchange.getNextSource();
            assertSource(sourceC, 0);

            totalMemoryUsed.set(DataSize.of(11, MEGABYTE).toBytes());

            range(0, 6).forEach(_ -> sink.addPage(createPage(0)));
            assertThat(sourceA.getBufferInfo().getBufferedPages()).isEqualTo(6);
            assertThat(sourceB.getBufferInfo().getBufferedPages()).isEqualTo(0);
            assertThat(sourceC.getBufferInfo().getBufferedPages()).isEqualTo(0);
        });
    }

    @Test
    public void testNoWriterScalingWhenOnlyWriterScalingMinDataProcessedLimitIsExceeded()
    {
        LocalExchange localExchange = new LocalExchange(
                functionProvider,
                SESSION,
                3,
                SCALED_WRITER_ROUND_ROBIN_DISTRIBUTION,
                BUCKET_COUNT,
                ImmutableList.of(),
                ImmutableList.of(),
                DataSize.ofBytes(retainedSizeOfPages(20)),
                newSimpleAggregatedMemoryContext(),
                HASH_COMPILER,
                DataSize.ofBytes(sizeOfPages(2)),
                TOTAL_MEMORY_USED);

        run(localExchange, exchange -> {
            assertThat(exchange.getBufferCount()).isEqualTo(3);
            assertExchangeTotalBufferedBytes(exchange, 0);

            LocalExchangeSinkFactory sinkFactory = exchange.createSinkFactory();
            sinkFactory.noMoreSinkFactories();
            LocalExchangeSink sink = sinkFactory.createSink();
            assertSinkCanWrite(sink);
            sinkFactory.close();

            AtomicLong physicalWrittenBytesA = new AtomicLong(0);
            LocalExchangeSource sourceA = exchange.getNextSource();
            assertSource(sourceA, 0);

            LocalExchangeSource sourceB = exchange.getNextSource();
            assertSource(sourceB, 0);

            LocalExchangeSource sourceC = exchange.getNextSource();
            assertSource(sourceC, 0);

            range(0, 8).forEach(_ -> sink.addPage(createPage(0)));
            physicalWrittenBytesA.set(retainedSizeOfPages(8));
            sink.addPage(createPage(0));
            assertThat(sourceA.getBufferInfo().getBufferedPages()).isEqualTo(9);
            assertThat(sourceB.getBufferInfo().getBufferedPages()).isEqualTo(0);
            assertThat(sourceC.getBufferInfo().getBufferedPages()).isEqualTo(0);
        });
    }

    @Test
    public void testScalingForSkewedWriters()
    {
        testScalingForSkewedWriters(customScalingPartitioningHandle);
        testScalingForSkewedWriters(SCALED_WRITER_HASH_DISTRIBUTION);
    }

    private void testScalingForSkewedWriters(PartitioningHandle partitioningHandle)
    {
        LocalExchange localExchange = new LocalExchange(
                functionProvider,
                testSessionBuilder()
                        .setSystemProperty(SKEWED_PARTITION_MIN_DATA_PROCESSED_REBALANCE_THRESHOLD, "20kB")
                        .build(),
                4,
                partitioningHandle,
                BUCKET_COUNT,
                ImmutableList.of(0),
                TYPES,
                DataSize.ofBytes(retainedSizeOfPages(2)),
                newSimpleAggregatedMemoryContext(),
                HASH_COMPILER,
                DataSize.of(10, KILOBYTE),
                TOTAL_MEMORY_USED);

        run(localExchange, exchange -> {
            assertThat(exchange.getBufferCount()).isEqualTo(4);
            assertExchangeTotalBufferedBytes(exchange, 0);

            LocalExchangeSinkFactory sinkFactory = exchange.createSinkFactory();
            sinkFactory.noMoreSinkFactories();
            LocalExchangeSink sink = sinkFactory.createSink();
            assertSinkCanWrite(sink);
            sinkFactory.close();

            LocalExchangeSource sourceA = exchange.getNextSource();
            assertSource(sourceA, 0);

            LocalExchangeSource sourceB = exchange.getNextSource();
            assertSource(sourceB, 0);

            LocalExchangeSource sourceC = exchange.getNextSource();
            assertSource(sourceC, 0);

            LocalExchangeSource sourceD = exchange.getNextSource();
            assertSource(sourceD, 0);

            sink.addPage(createSingleValuePage(0, 1000));
            sink.addPage(createSingleValuePage(0, 1000));
            sink.addPage(createSingleValuePage(1, 2));
            sink.addPage(createSingleValuePage(1, 2));

            // Two partitions are assigned to two different writers
            assertSource(sourceA, 2);
            assertSource(sourceB, 0);
            assertSource(sourceC, 0);
            assertSource(sourceD, 2);

            sink.addPage(createSingleValuePage(0, 1000));
            sink.addPage(createSingleValuePage(0, 1000));
            sink.addPage(createSingleValuePage(0, 1000));
            sink.addPage(createSingleValuePage(0, 1000));

            // Since writerD is skewed, scaling will happen for partition in writerD to writerB
            assertSource(sourceA, 2);
            assertSource(sourceB, 2);
            assertSource(sourceC, 0);
            assertSource(sourceD, 4);

            sink.addPage(createSingleValuePage(0, 1000));
            sink.addPage(createSingleValuePage(0, 1000));
            sink.addPage(createSingleValuePage(0, 1000));
            sink.addPage(createSingleValuePage(0, 1000));

            // Still there is a skewness across writers since writerA and writerC aren't writing any data.
            // Hence, scaling will happen for partition in writerD and writerB to writerC.
            assertSource(sourceA, 3);
            assertSource(sourceB, 4);
            assertSource(sourceC, 0);
            assertSource(sourceD, 5);

            sink.addPage(createSingleValuePage(0, 1000));
            sink.addPage(createSingleValuePage(0, 1000));
            sink.addPage(createSingleValuePage(0, 1000));
            sink.addPage(createSingleValuePage(0, 1000));
            sink.addPage(createSingleValuePage(0, 1000));
            sink.addPage(createSingleValuePage(0, 1000));

            // Still there is a skewness across writers since writerA isn't writing any data.
            // Hence, scaling will happen for partition in writerD and writerB to writerA.
            assertSource(sourceA, 5);
            assertSource(sourceB, 5);
            assertSource(sourceC, 2);
            assertSource(sourceD, 6);
        });
    }

    @Test
    public void testNoScalingWhenDataWrittenIsLessThanMinFileSize()
    {
        testNoScalingWhenDataWrittenIsLessThanMinFileSize(customScalingPartitioningHandle);
        testNoScalingWhenDataWrittenIsLessThanMinFileSize(SCALED_WRITER_HASH_DISTRIBUTION);
    }

    private void testNoScalingWhenDataWrittenIsLessThanMinFileSize(PartitioningHandle partitioningHandle)
    {
        LocalExchange localExchange = new LocalExchange(
                functionProvider,
                testSessionBuilder()
                        .setSystemProperty(SKEWED_PARTITION_MIN_DATA_PROCESSED_REBALANCE_THRESHOLD, "20kB")
                        .build(),
                4,
                partitioningHandle,
                BUCKET_COUNT,
                ImmutableList.of(0),
                TYPES,
                DataSize.ofBytes(retainedSizeOfPages(2)),
                newSimpleAggregatedMemoryContext(),
                HASH_COMPILER,
                DataSize.of(50, MEGABYTE),
                TOTAL_MEMORY_USED);

        run(localExchange, exchange -> {
            assertThat(exchange.getBufferCount()).isEqualTo(4);
            assertExchangeTotalBufferedBytes(exchange, 0);

            LocalExchangeSinkFactory sinkFactory = exchange.createSinkFactory();
            sinkFactory.noMoreSinkFactories();
            LocalExchangeSink sink = sinkFactory.createSink();
            assertSinkCanWrite(sink);
            sinkFactory.close();

            LocalExchangeSource sourceA = exchange.getNextSource();
            assertSource(sourceA, 0);

            LocalExchangeSource sourceB = exchange.getNextSource();
            assertSource(sourceB, 0);

            LocalExchangeSource sourceC = exchange.getNextSource();
            assertSource(sourceC, 0);

            LocalExchangeSource sourceD = exchange.getNextSource();
            assertSource(sourceD, 0);

            sink.addPage(createSingleValuePage(0, 1000));
            sink.addPage(createSingleValuePage(0, 1000));
            sink.addPage(createSingleValuePage(1, 2));
            sink.addPage(createSingleValuePage(1, 2));

            // Two partitions are assigned to two different writers
            assertSource(sourceA, 2);
            assertSource(sourceB, 0);
            assertSource(sourceC, 0);
            assertSource(sourceD, 2);

            sink.addPage(createSingleValuePage(0, 1000));
            sink.addPage(createSingleValuePage(0, 1000));
            sink.addPage(createSingleValuePage(0, 1000));
            sink.addPage(createSingleValuePage(0, 1000));

            // No scaling since data written is less than 100 MBs
            assertSource(sourceA, 2);
            assertSource(sourceB, 0);
            assertSource(sourceC, 0);
            assertSource(sourceD, 6);
        });
    }

    @Test
    public void testNoScalingWhenBufferUtilizationIsLessThanLimit()
    {
        testNoScalingWhenBufferUtilizationIsLessThanLimit(customScalingPartitioningHandle);
        testNoScalingWhenBufferUtilizationIsLessThanLimit(SCALED_WRITER_HASH_DISTRIBUTION);
    }

    private void testNoScalingWhenBufferUtilizationIsLessThanLimit(PartitioningHandle partitioningHandle)
    {
        LocalExchange localExchange = new LocalExchange(
                functionProvider,
                testSessionBuilder()
                        .setSystemProperty(SKEWED_PARTITION_MIN_DATA_PROCESSED_REBALANCE_THRESHOLD, "20kB")
                        .build(),
                4,
                partitioningHandle,
                BUCKET_COUNT,
                ImmutableList.of(0),
                TYPES,
                DataSize.of(50, MEGABYTE),
                newSimpleAggregatedMemoryContext(),
                HASH_COMPILER,
                DataSize.of(10, KILOBYTE),
                TOTAL_MEMORY_USED);

        run(localExchange, exchange -> {
            assertThat(exchange.getBufferCount()).isEqualTo(4);
            assertExchangeTotalBufferedBytes(exchange, 0);

            LocalExchangeSinkFactory sinkFactory = exchange.createSinkFactory();
            sinkFactory.noMoreSinkFactories();
            LocalExchangeSink sink = sinkFactory.createSink();
            assertSinkCanWrite(sink);
            sinkFactory.close();

            LocalExchangeSource sourceA = exchange.getNextSource();
            assertSource(sourceA, 0);

            LocalExchangeSource sourceB = exchange.getNextSource();
            assertSource(sourceB, 0);

            LocalExchangeSource sourceC = exchange.getNextSource();
            assertSource(sourceC, 0);

            LocalExchangeSource sourceD = exchange.getNextSource();
            assertSource(sourceD, 0);

            sink.addPage(createSingleValuePage(0, 1000));
            sink.addPage(createSingleValuePage(0, 1000));
            sink.addPage(createSingleValuePage(1, 2));
            sink.addPage(createSingleValuePage(1, 2));

            // Two partitions are assigned to two different writers
            assertSource(sourceA, 2);
            assertSource(sourceB, 0);
            assertSource(sourceC, 0);
            assertSource(sourceD, 2);

            sink.addPage(createSingleValuePage(0, 1000));
            sink.addPage(createSingleValuePage(0, 1000));
            sink.addPage(createSingleValuePage(0, 1000));
            sink.addPage(createSingleValuePage(0, 1000));

            // No scaling since buffer utilization is less than 50%
            assertSource(sourceA, 2);
            assertSource(sourceB, 0);
            assertSource(sourceC, 0);
            assertSource(sourceD, 6);
        });
    }

    @Test
    public void testNoScalingWhenTotalMemoryUsedIsGreaterThanLimit()
    {
        testNoScalingWhenTotalMemoryUsedIsGreaterThanLimit(customScalingPartitioningHandle);
        testNoScalingWhenTotalMemoryUsedIsGreaterThanLimit(SCALED_WRITER_HASH_DISTRIBUTION);
    }

    private void testNoScalingWhenTotalMemoryUsedIsGreaterThanLimit(PartitioningHandle partitioningHandle)
    {
        AtomicLong totalMemoryUsed = new AtomicLong();
        LocalExchange localExchange = new LocalExchange(
                functionProvider,
                testSessionBuilder()
                        .setSystemProperty(SKEWED_PARTITION_MIN_DATA_PROCESSED_REBALANCE_THRESHOLD, "20kB")
                        .setSystemProperty(QUERY_MAX_MEMORY_PER_NODE, "20MB")
                        .build(),
                4,
                partitioningHandle,
                BUCKET_COUNT,
                ImmutableList.of(0),
                TYPES,
                DataSize.ofBytes(retainedSizeOfPages(2)),
                newSimpleAggregatedMemoryContext(),
                HASH_COMPILER,
                DataSize.of(10, KILOBYTE),
                totalMemoryUsed::get);

        run(localExchange, exchange -> {
            assertThat(exchange.getBufferCount()).isEqualTo(4);
            assertExchangeTotalBufferedBytes(exchange, 0);

            LocalExchangeSinkFactory sinkFactory = exchange.createSinkFactory();
            sinkFactory.noMoreSinkFactories();
            LocalExchangeSink sink = sinkFactory.createSink();
            assertSinkCanWrite(sink);
            sinkFactory.close();

            LocalExchangeSource sourceA = exchange.getNextSource();
            assertSource(sourceA, 0);

            LocalExchangeSource sourceB = exchange.getNextSource();
            assertSource(sourceB, 0);

            LocalExchangeSource sourceC = exchange.getNextSource();
            assertSource(sourceC, 0);

            LocalExchangeSource sourceD = exchange.getNextSource();
            assertSource(sourceD, 0);

            sink.addPage(createSingleValuePage(0, 1000));
            sink.addPage(createSingleValuePage(0, 1000));
            sink.addPage(createSingleValuePage(1, 2));
            sink.addPage(createSingleValuePage(1, 2));

            // Two partitions are assigned to two different writers
            assertSource(sourceA, 2);
            assertSource(sourceB, 0);
            assertSource(sourceC, 0);
            assertSource(sourceD, 2);

            totalMemoryUsed.set(DataSize.of(5, MEGABYTE).toBytes());

            sink.addPage(createSingleValuePage(0, 1000));
            sink.addPage(createSingleValuePage(0, 1000));
            sink.addPage(createSingleValuePage(0, 1000));
            sink.addPage(createSingleValuePage(0, 1000));

            // Scaling since total memory used is less than 14 MBs (20 MBs * 70%)
            assertSource(sourceA, 2);
            assertSource(sourceB, 2);
            assertSource(sourceC, 0);
            assertSource(sourceD, 4);

            totalMemoryUsed.set(DataSize.of(15, MEGABYTE).toBytes());

            sink.addPage(createSingleValuePage(0, 1000));
            sink.addPage(createSingleValuePage(0, 1000));
            sink.addPage(createSingleValuePage(0, 1000));
            sink.addPage(createSingleValuePage(0, 1000));

            // No scaling since total memory used is greater than 10 MBs
            assertSource(sourceA, 2);
            assertSource(sourceB, 4);
            assertSource(sourceC, 0);
            assertSource(sourceD, 6);
        });
    }

    @Test
    public void testDoNotUpdateScalingStateWhenMemoryIsAboveLimit()
    {
        testDoNotUpdateScalingStateWhenMemoryIsAboveLimit(customScalingPartitioningHandle);
        testDoNotUpdateScalingStateWhenMemoryIsAboveLimit(SCALED_WRITER_HASH_DISTRIBUTION);
    }

    private void testDoNotUpdateScalingStateWhenMemoryIsAboveLimit(PartitioningHandle partitioningHandle)
    {
        AtomicLong totalMemoryUsed = new AtomicLong();
        LocalExchange localExchange = new LocalExchange(
                functionProvider,
                testSessionBuilder()
                        .setSystemProperty(SKEWED_PARTITION_MIN_DATA_PROCESSED_REBALANCE_THRESHOLD, "20kB")
                        .setSystemProperty(QUERY_MAX_MEMORY_PER_NODE, "20MB")
                        .build(),
                4,
                partitioningHandle,
                BUCKET_COUNT,
                ImmutableList.of(0),
                TYPES,
                DataSize.ofBytes(retainedSizeOfPages(2)),
                newSimpleAggregatedMemoryContext(),
                HASH_COMPILER,
                DataSize.of(10, KILOBYTE),
                totalMemoryUsed::get);

        run(localExchange, exchange -> {
            assertThat(exchange.getBufferCount()).isEqualTo(4);
            assertExchangeTotalBufferedBytes(exchange, 0);

            LocalExchangeSinkFactory sinkFactory = exchange.createSinkFactory();
            sinkFactory.noMoreSinkFactories();
            LocalExchangeSink sink = sinkFactory.createSink();
            assertSinkCanWrite(sink);
            sinkFactory.close();

            LocalExchangeSource sourceA = exchange.getNextSource();
            assertSource(sourceA, 0);

            LocalExchangeSource sourceB = exchange.getNextSource();
            assertSource(sourceB, 0);

            LocalExchangeSource sourceC = exchange.getNextSource();
            assertSource(sourceC, 0);

            LocalExchangeSource sourceD = exchange.getNextSource();
            assertSource(sourceD, 0);

            sink.addPage(createSingleValuePage(0, 1000));
            sink.addPage(createSingleValuePage(0, 1000));
            sink.addPage(createSingleValuePage(1, 2));
            sink.addPage(createSingleValuePage(1, 2));

            // Two partitions are assigned to two different writers
            assertSource(sourceA, 2);
            assertSource(sourceB, 0);
            assertSource(sourceC, 0);
            assertSource(sourceD, 2);

            totalMemoryUsed.set(DataSize.of(5, MEGABYTE).toBytes());

            sink.addPage(createSingleValuePage(0, 1000));
            sink.addPage(createSingleValuePage(0, 1000));
            sink.addPage(createSingleValuePage(0, 1000));
            sink.addPage(createSingleValuePage(0, 1000));

            // Scaling since total memory used is less than 14 MBs (20 MBs * 70%)
            assertSource(sourceA, 2);
            assertSource(sourceB, 2);
            assertSource(sourceC, 0);
            assertSource(sourceD, 4);

            totalMemoryUsed.set(DataSize.of(15, MEGABYTE).toBytes());

            sink.addPage(createSingleValuePage(0, 1000));
            sink.addPage(createSingleValuePage(0, 1000));
            sink.addPage(createSingleValuePage(0, 1000));
            sink.addPage(createSingleValuePage(0, 1000));

            // No scaling since total memory used is greater than 14 MBs (20 MBs * 70%)
            assertSource(sourceA, 2);
            assertSource(sourceB, 4);
            assertSource(sourceC, 0);
            assertSource(sourceD, 6);

            // Memory reduced due to closing of some writers
            totalMemoryUsed.set(DataSize.of(13, MEGABYTE).toBytes());

            sink.addPage(createSingleValuePage(0, 10));
            sink.addPage(createSingleValuePage(0, 10));
            sink.addPage(createSingleValuePage(0, 10));
            sink.addPage(createSingleValuePage(0, 10));
            // No scaling since not enough data has been processed, and we are not considering data written
            // when memory utilization is above the limit.
            assertSource(sourceA, 3);
            assertSource(sourceB, 6);
            assertSource(sourceC, 0);
            assertSource(sourceD, 7);
        });
    }

    @Test
    public void testNoScalingWhenNoWriterSkewness()
    {
        LocalExchange localExchange = new LocalExchange(
                functionProvider,
                testSessionBuilder()
                        .setSystemProperty(SKEWED_PARTITION_MIN_DATA_PROCESSED_REBALANCE_THRESHOLD, "20kB")
                        .build(),
                2,
                SCALED_WRITER_HASH_DISTRIBUTION,
                BUCKET_COUNT,
                ImmutableList.of(0),
                TYPES,
                DataSize.ofBytes(retainedSizeOfPages(2)),
                newSimpleAggregatedMemoryContext(),
                HASH_COMPILER,
                DataSize.of(50, KILOBYTE),
                TOTAL_MEMORY_USED);

        run(localExchange, exchange -> {
            assertThat(exchange.getBufferCount()).isEqualTo(2);
            assertExchangeTotalBufferedBytes(exchange, 0);

            LocalExchangeSinkFactory sinkFactory = exchange.createSinkFactory();
            sinkFactory.noMoreSinkFactories();
            LocalExchangeSink sink = sinkFactory.createSink();
            assertSinkCanWrite(sink);
            sinkFactory.close();

            LocalExchangeSource sourceA = exchange.getNextSource();
            assertSource(sourceA, 0);

            LocalExchangeSource sourceB = exchange.getNextSource();
            assertSource(sourceB, 0);

            sink.addPage(createSingleValuePage(0, 1000));
            sink.addPage(createSingleValuePage(1, 1000));

            // Two partitions are assigned to two different writers
            assertSource(sourceA, 1);
            assertSource(sourceB, 1);

            sink.addPage(createSingleValuePage(0, 1000));
            sink.addPage(createSingleValuePage(1, 1000));

            // No scaling since there is no skewness
            assertSource(sourceA, 2);
            assertSource(sourceB, 2);
        });
    }

    @Test
    public void testPassthrough()
    {
        LocalExchange localExchange = new LocalExchange(
                functionProvider,
                SESSION,
                2,
                FIXED_PASSTHROUGH_DISTRIBUTION,
                BUCKET_COUNT,
                ImmutableList.of(),
                ImmutableList.of(),
                DataSize.ofBytes(retainedSizeOfPages(1)),
                newSimpleAggregatedMemoryContext(),
                HASH_COMPILER,
                WRITER_SCALING_MIN_DATA_PROCESSED,
                TOTAL_MEMORY_USED);

        run(localExchange, exchange -> {
            assertThat(exchange.getBufferCount()).isEqualTo(2);
            assertExchangeTotalBufferedBytes(exchange, 0);

            LocalExchangeSinkFactory sinkFactory = exchange.createSinkFactory();
            sinkFactory.noMoreSinkFactories();
            LocalExchangeSink sinkA = sinkFactory.createSink();
            LocalExchangeSink sinkB = sinkFactory.createSink();
            assertSinkCanWrite(sinkA);
            assertSinkCanWrite(sinkB);
            sinkFactory.close();

            LocalExchangeSource sourceA = exchange.getNextSource();
            assertSource(sourceA, 0);

            LocalExchangeSource sourceB = exchange.getNextSource();
            assertSource(sourceB, 0);

            sinkA.addPage(createPage(0));
            assertSource(sourceA, 1);
            assertSource(sourceB, 0);
            assertSinkWriteBlocked(sinkA);

            assertSinkCanWrite(sinkB);
            sinkB.addPage(createPage(1));
            assertSource(sourceA, 1);
            assertSource(sourceB, 1);
            assertSinkWriteBlocked(sinkA);

            assertExchangeTotalBufferedBytes(exchange, 2);

            assertRemovePage(sourceA, createPage(0));
            assertSource(sourceA, 0);
            assertSinkCanWrite(sinkA);
            assertSinkWriteBlocked(sinkB);
            assertExchangeTotalBufferedBytes(exchange, 1);

            sinkA.finish();
            assertSinkFinished(sinkA);
            assertSource(sourceB, 1);

            sourceA.finish();
            sourceB.finish();
            assertRemovePage(sourceB, createPage(1));
            assertSourceFinished(sourceA);
            assertSourceFinished(sourceB);

            assertSinkFinished(sinkB);
            assertExchangeTotalBufferedBytes(exchange, 0);
        });
    }

    @Test
    public void testPartition()
    {
        LocalExchange localExchange = new LocalExchange(
                functionProvider,
                SESSION,
                2,
                FIXED_HASH_DISTRIBUTION,
                BUCKET_COUNT,
                ImmutableList.of(0),
                TYPES,
                LOCAL_EXCHANGE_MAX_BUFFERED_BYTES,
                newSimpleAggregatedMemoryContext(),
                HASH_COMPILER,
                WRITER_SCALING_MIN_DATA_PROCESSED,
                TOTAL_MEMORY_USED);

        run(localExchange, exchange -> {
            assertThat(exchange.getBufferCount()).isEqualTo(2);
            assertExchangeTotalBufferedBytes(exchange, 0);

            LocalExchangeSinkFactory sinkFactory = exchange.createSinkFactory();
            sinkFactory.noMoreSinkFactories();
            LocalExchangeSink sink = sinkFactory.createSink();
            assertSinkCanWrite(sink);
            sinkFactory.close();

            LocalExchangeSource sourceA = exchange.getNextSource();
            assertSource(sourceA, 0);

            LocalExchangeSource sourceB = exchange.getNextSource();
            assertSource(sourceB, 0);

            sink.addPage(createPage(0));

            assertSource(sourceA, 1);
            assertSource(sourceB, 1);
            assertThat(sourceA.getBufferInfo().getBufferedBytes() + sourceB.getBufferInfo().getBufferedBytes() >= retainedSizeOfPages(1)).isTrue();

            sink.addPage(createPage(0));

            assertSource(sourceA, 2);
            assertSource(sourceB, 2);
            assertThat(sourceA.getBufferInfo().getBufferedBytes() + sourceB.getBufferInfo().getBufferedBytes() >= retainedSizeOfPages(2)).isTrue();

            assertPartitionedRemovePage(sourceA, 0, 2);
            assertSource(sourceA, 1);
            assertSource(sourceB, 2);

            assertPartitionedRemovePage(sourceA, 0, 2);
            assertSource(sourceA, 0);
            assertSource(sourceB, 2);

            sink.finish();
            assertSinkFinished(sink);
            assertSourceFinished(sourceA);
            assertSource(sourceB, 2);

            assertPartitionedRemovePage(sourceB, 1, 2);
            assertSourceFinished(sourceA);
            assertSource(sourceB, 1);

            assertPartitionedRemovePage(sourceB, 1, 2);
            assertSourceFinished(sourceA);
            assertSourceFinished(sourceB);
            assertExchangeTotalBufferedBytes(exchange, 0);
        });
    }

    @Test
    public void testPartitionCarriesHashes()
    {
        List<Type> types = ImmutableList.of(BIGINT, VARCHAR, BIGINT);
        // rows with nulls and dictionary rows are split between the buffers, and each single value page goes whole to one
        List<Page> pages = ImmutableList.of(
                new Page(
                        BlockAssertions.createLongSequenceBlock(0, 6),
                        BlockAssertions.createStringsBlock("a", null, "b", "c", null, "a"),
                        BlockAssertions.createLongsBlock(1L, 2L, null, 4L, null, 1L)),
                new Page(
                        BlockAssertions.createLongSequenceBlock(0, 6),
                        DictionaryBlock.create(6, BlockAssertions.createStringsBlock("x", "y", null), new int[] {0, 1, 2, 0, 1, 2}),
                        BlockAssertions.createLongSequenceBlock(10, 16)),
                new Page(
                        BlockAssertions.createLongSequenceBlock(0, 4),
                        RunLengthEncodedBlock.create(VARCHAR, utf8Slice("p"), 4),
                        RunLengthEncodedBlock.create(BIGINT, 7L, 4)),
                new Page(
                        BlockAssertions.createLongSequenceBlock(0, 4),
                        RunLengthEncodedBlock.create(VARCHAR, utf8Slice("q"), 4),
                        RunLengthEncodedBlock.create(BIGINT, 8L, 4)));

        List<Page> outputPages = exchangeCarryingHashes(SESSION, 4, types, ImmutableList.of(1, 2), HashCarry.JOIN_BUILD, pages);

        assertThat(outputPages.stream().mapToInt(Page::getPositionCount).sum()).isEqualTo(20);
        for (Page page : outputPages) {
            assertCarriedHashes(types, new int[] {1, 2}, page);
        }
    }

    @Test
    public void testPartitionSkipsHashesAggregationDoesNotRead()
    {
        List<Type> types = ImmutableList.of(BIGINT, VARCHAR, BIGINT);
        Page dictionaryPage = new Page(
                BlockAssertions.createLongSequenceBlock(0, 4),
                DictionaryBlock.create(4, BlockAssertions.createStringsBlock("x", "y", "z"), new int[] {0, 1, 2, 1}),
                DictionaryBlock.create(4, BlockAssertions.createLongsBlock(5L, 6L), new int[] {0, 1, 1, 0}));
        Page runLengthEncodedPage = new Page(
                BlockAssertions.createLongSequenceBlock(0, 4),
                RunLengthEncodedBlock.create(VARCHAR, utf8Slice("p"), 4),
                RunLengthEncodedBlock.create(BIGINT, 7L, 4));
        Page flatPage = new Page(
                BlockAssertions.createLongSequenceBlock(0, 4),
                BlockAssertions.createStringsBlock("a", "b", "c", "d"),
                BlockAssertions.createLongSequenceBlock(0, 4));
        List<Page> pages = ImmutableList.of(dictionaryPage, runLengthEncodedPage, flatPage);

        // a single buffer gets each page whole, so the pages keep their encodings
        // with dictionary aggregation, the aggregation processes a single dictionary key by its dictionary, without the row hashes
        Session dictionaryAggregation = Session.builder(SESSION)
                .setSystemProperty(DICTIONARY_AGGREGATION, "true")
                .build();
        List<Page> singleKeyPages = exchangeCarryingHashes(dictionaryAggregation, 1, types, ImmutableList.of(1), HashCarry.AGGREGATION, pages);
        assertThat(singleKeyPages).hasSize(3);
        assertHashesSkipped(types, singleKeyPages.get(0));
        assertHashesSkipped(types, singleKeyPages.get(1));
        assertCarriedHashes(types, new int[] {1}, singleKeyPages.get(2));

        // without dictionary aggregation, it hashes the rows of a single dictionary key
        List<Page> rowHashedSingleKeyPages = exchangeCarryingHashes(SESSION, 1, types, ImmutableList.of(1), HashCarry.AGGREGATION, pages);
        assertThat(rowHashedSingleKeyPages).hasSize(3);
        assertCarriedHashes(types, new int[] {1}, rowHashedSingleKeyPages.get(0));
        assertHashesSkipped(types, rowHashedSingleKeyPages.get(1));
        assertCarriedHashes(types, new int[] {1}, rowHashedSingleKeyPages.get(2));

        // and, even with dictionary aggregation, the rows of several dictionary keys
        List<Page> multipleKeyPages = exchangeCarryingHashes(dictionaryAggregation, 1, types, ImmutableList.of(1, 2), HashCarry.AGGREGATION, pages);
        assertThat(multipleKeyPages).hasSize(3);
        assertCarriedHashes(types, new int[] {1, 2}, multipleKeyPages.get(0));
        assertHashesSkipped(types, multipleKeyPages.get(1));
        assertCarriedHashes(types, new int[] {1, 2}, multipleKeyPages.get(2));
    }

    private List<Page> exchangeCarryingHashes(Session session, int concurrency, List<Type> types, List<Integer> partitionChannels, HashCarry hashCarry, List<Page> pages)
    {
        LocalExchange localExchange = new LocalExchange(
                functionProvider,
                session,
                concurrency,
                FIXED_HASH_DISTRIBUTION,
                BUCKET_COUNT,
                partitionChannels,
                partitionChannels.stream()
                        .map(types::get)
                        .collect(toImmutableList()),
                hashCarry,
                LOCAL_EXCHANGE_MAX_BUFFERED_BYTES,
                newSimpleAggregatedMemoryContext(),
                HASH_COMPILER,
                WRITER_SCALING_MIN_DATA_PROCESSED,
                TOTAL_MEMORY_USED);

        LocalExchangeSinkFactory sinkFactory = localExchange.createSinkFactory();
        sinkFactory.noMoreSinkFactories();
        LocalExchangeSink sink = sinkFactory.createSink();
        sinkFactory.close();
        List<LocalExchangeSource> sources = range(0, localExchange.getBufferCount())
                .mapToObj(_ -> localExchange.getNextSource())
                .collect(toImmutableList());

        // queue every page before reading any, so pages sharing the hashes of a reused array would show it
        pages.forEach(sink::addPage);
        sink.finish();

        ImmutableList.Builder<Page> outputPages = ImmutableList.builder();
        for (LocalExchangeSource source : sources) {
            for (Page page = source.removePage(); page != null; page = source.removePage()) {
                outputPages.add(page);
            }
            assertSourceFinished(source);
        }
        return outputPages.build();
    }

    private static void assertCarriedHashes(List<Type> types, int[] keyChannels, Page page)
    {
        assertThat(page.getChannelCount()).isEqualTo(types.size() + 1);
        Block hashBlock = page.getBlock(types.size());
        assertThat(hashBlock).isInstanceOf(LongArrayBlock.class);

        int positionCount = page.getPositionCount();
        List<Type> keyTypes = Arrays.stream(keyChannels)
                .mapToObj(types::get)
                .collect(toImmutableList());
        Block[] keyBlocks = Arrays.stream(keyChannels)
                .mapToObj(page::getBlock)
                .toArray(Block[]::new);

        // the aggregation hashes every row, and the join build every row without a null key
        long[] aggregationHashes = new long[positionCount];
        new FlatHashStrategyCompiler(new TypeOperators(), HASH_COMPILER).getInterpretedHashGenerator(keyTypes)
                .hashBlocksBatched(keyBlocks, aggregationHashes, 0, positionCount);
        int[] nonNullPositions = range(0, positionCount)
                .filter(position -> Arrays.stream(keyBlocks).noneMatch(block -> block.isNull(position)))
                .toArray();
        long[] joinHashes = new long[positionCount];
        createChannelsHashGenerator(keyTypes, keyChannels, HASH_COMPILER).hashNonNulls(page, nonNullPositions, joinHashes);

        for (int position = 0; position < positionCount; position++) {
            assertThat(BIGINT.getLong(hashBlock, position)).isEqualTo(aggregationHashes[position]);
        }
        for (int position : nonNullPositions) {
            assertThat(BIGINT.getLong(hashBlock, position)).isEqualTo(joinHashes[position]);
        }
    }

    private static void assertHashesSkipped(List<Type> types, Page page)
    {
        assertThat(page.getChannelCount()).isEqualTo(types.size() + 1);
        Block hashBlock = page.getBlock(types.size());
        assertThat(hashBlock.getPositionCount()).isEqualTo(page.getPositionCount());
        assertThat(hashBlock.isNull(0)).isTrue();
    }

    @Test
    public void testPartitionCustomPartitioning()
    {
        ConnectorPartitioningHandle connectorPartitioningHandle = new ConnectorPartitioningHandle() {};
        ConnectorNodePartitioningProvider connectorNodePartitioningProvider = new ConnectorNodePartitioningProvider()
        {
            @Override
            public Optional<ConnectorBucketNodeMap> getBucketNodeMapping(ConnectorTransactionHandle transactionHandle, ConnectorSession session, ConnectorPartitioningHandle partitioningHandle)
            {
                return Optional.of(createBucketNodeMap(2));
            }

            @Override
            public BucketFunction getBucketFunction(ConnectorTransactionHandle transactionHandle, ConnectorSession session, ConnectorPartitioningHandle partitioningHandle, List<Type> partitionChannelTypes, int bucketCount)
            {
                return (page, position) -> {
                    long rowValue = BIGINT.getLong(page.getBlock(0), position);
                    if (rowValue == 42) {
                        return 0;
                    }
                    return 1;
                };
            }
        };
        List<Type> types = ImmutableList.of(VARCHAR, BIGINT);
        partitionManagers.put(
                TEST_CATALOG_HANDLE,
                connectorNodePartitioningProvider);
        PartitioningHandle partitioningHandle = new PartitioningHandle(
                Optional.of(TEST_CATALOG_HANDLE),
                Optional.of(TestingTransactionHandle.create()),
                connectorPartitioningHandle);
        LocalExchange localExchange = new LocalExchange(
                functionProvider,
                SESSION,
                2,
                partitioningHandle,
                BUCKET_COUNT,
                ImmutableList.of(1),
                ImmutableList.of(BIGINT),
                LOCAL_EXCHANGE_MAX_BUFFERED_BYTES,
                newSimpleAggregatedMemoryContext(),
                HASH_COMPILER,
                WRITER_SCALING_MIN_DATA_PROCESSED,
                TOTAL_MEMORY_USED);

        run(localExchange, exchange -> {
            assertThat(exchange.getBufferCount()).isEqualTo(2);
            assertExchangeTotalBufferedBytes(exchange, 0);

            LocalExchangeSinkFactory sinkFactory = exchange.createSinkFactory();
            sinkFactory.noMoreSinkFactories();
            LocalExchangeSink sink = sinkFactory.createSink();
            assertSinkCanWrite(sink);
            sinkFactory.close();

            LocalExchangeSource sourceB = exchange.getNextSource();
            assertSource(sourceB, 0);

            LocalExchangeSource sourceA = exchange.getNextSource();
            assertSource(sourceA, 0);

            Page pageA = SequencePageBuilder.createSequencePage(types, 1, 100, 42);
            sink.addPage(pageA);

            assertSource(sourceA, 1);
            assertSource(sourceB, 0);

            assertRemovePage(types, sourceA, pageA);
            assertSource(sourceA, 0);

            Page pageB = SequencePageBuilder.createSequencePage(types, 100, 100, 43);
            sink.addPage(pageB);

            assertSource(sourceA, 0);
            assertSource(sourceB, 1);

            assertRemovePage(types, sourceB, pageB);
            assertSource(sourceB, 0);
        });
    }

    @Test
    public void writeUnblockWhenAllReadersFinish()
    {
        LocalExchange localExchange = new LocalExchange(
                functionProvider,
                SESSION,
                2,
                FIXED_ARBITRARY_DISTRIBUTION,
                BUCKET_COUNT,
                ImmutableList.of(),
                ImmutableList.of(),
                LOCAL_EXCHANGE_MAX_BUFFERED_BYTES,
                newSimpleAggregatedMemoryContext(),
                HASH_COMPILER,
                WRITER_SCALING_MIN_DATA_PROCESSED,
                TOTAL_MEMORY_USED);

        run(localExchange, exchange -> {
            assertThat(exchange.getBufferCount()).isEqualTo(2);
            assertExchangeTotalBufferedBytes(exchange, 0);

            LocalExchangeSinkFactory sinkFactory = exchange.createSinkFactory();
            sinkFactory.noMoreSinkFactories();
            LocalExchangeSink sinkA = sinkFactory.createSink();
            assertSinkCanWrite(sinkA);
            LocalExchangeSink sinkB = sinkFactory.createSink();
            assertSinkCanWrite(sinkB);
            sinkFactory.close();

            LocalExchangeSource sourceA = exchange.getNextSource();
            assertSource(sourceA, 0);

            LocalExchangeSource sourceB = exchange.getNextSource();
            assertSource(sourceB, 0);

            sourceA.finish();
            assertSourceFinished(sourceA);

            assertSinkCanWrite(sinkA);
            assertSinkCanWrite(sinkB);

            sourceB.finish();
            assertSourceFinished(sourceB);

            assertSinkFinished(sinkA);
            assertSinkFinished(sinkB);
        });
    }

    @Test
    public void writeUnblockWhenAllReadersFinishAndPagesConsumed()
    {
        LocalExchange localExchange = new LocalExchange(
                functionProvider,
                SESSION,
                2,
                FIXED_PASSTHROUGH_DISTRIBUTION,
                BUCKET_COUNT,
                ImmutableList.of(),
                ImmutableList.of(),
                DataSize.ofBytes(2),
                newSimpleAggregatedMemoryContext(),
                HASH_COMPILER,
                WRITER_SCALING_MIN_DATA_PROCESSED,
                TOTAL_MEMORY_USED);

        run(localExchange, exchange -> {
            assertThat(exchange.getBufferCount()).isEqualTo(2);
            assertExchangeTotalBufferedBytes(exchange, 0);

            LocalExchangeSinkFactory sinkFactory = exchange.createSinkFactory();
            sinkFactory.noMoreSinkFactories();
            LocalExchangeSink sinkA = sinkFactory.createSink();
            assertSinkCanWrite(sinkA);
            ListenableFuture<Void> sinkAFinished = sinkA.isFinished();
            assertThat(sinkAFinished.isDone()).isFalse();

            LocalExchangeSink sinkB = sinkFactory.createSink();
            assertSinkCanWrite(sinkB);
            ListenableFuture<Void> sinkBFinished = sinkB.isFinished();
            assertThat(sinkBFinished.isDone()).isFalse();

            sinkFactory.close();

            LocalExchangeSource sourceA = exchange.getNextSource();
            assertSource(sourceA, 0);

            LocalExchangeSource sourceB = exchange.getNextSource();
            assertSource(sourceB, 0);

            sinkA.addPage(createPage(0));
            ListenableFuture<Void> sinkAFuture = assertSinkWriteBlocked(sinkA);
            sinkB.addPage(createPage(0));
            ListenableFuture<Void> sinkBFuture = assertSinkWriteBlocked(sinkB);

            assertSource(sourceA, 1);
            assertSource(sourceB, 1);
            assertExchangeTotalBufferedBytes(exchange, 2);

            sourceA.finish();
            assertSource(sourceA, 1);
            assertRemovePage(sourceA, createPage(0));
            assertSourceFinished(sourceA);
            assertExchangeTotalBufferedBytes(exchange, 1);

            assertSource(sourceB, 1);
            assertSinkWriteBlocked(sinkB);

            sourceB.finish();
            assertSource(sourceB, 1);
            assertRemovePage(sourceB, createPage(0));
            assertSourceFinished(sourceB);
            assertExchangeTotalBufferedBytes(exchange, 0);

            assertThat(sinkAFuture.isDone()).isTrue();
            assertThat(sinkBFuture.isDone()).isTrue();
            assertThat(sinkAFinished.isDone()).isTrue();
            assertThat(sinkBFinished.isDone()).isTrue();

            assertSinkFinished(sinkA);
            assertSinkFinished(sinkB);
        });
    }

    @Test
    public void testBufferedPagesReservedInMemoryPool()
    {
        TaskContext taskContext = createTaskContext(DataSize.of(1, GIGABYTE));
        MemoryPool memoryPool = taskContext.getQueryContext().getMemoryPool();
        LocalExchange localExchange = new LocalExchange(
                functionProvider,
                SESSION,
                2,
                FIXED_PASSTHROUGH_DISTRIBUTION,
                BUCKET_COUNT,
                ImmutableList.of(),
                ImmutableList.of(),
                LOCAL_EXCHANGE_MAX_BUFFERED_BYTES,
                taskContext.aggregateUserMemoryContext(),
                HASH_COMPILER,
                WRITER_SCALING_MIN_DATA_PROCESSED,
                TOTAL_MEMORY_USED);

        run(localExchange, exchange -> {
            LocalExchangeSinkFactory sinkFactory = exchange.createSinkFactory();
            sinkFactory.noMoreSinkFactories();
            LocalExchangeSink sinkA = sinkFactory.createSink();
            LocalExchangeSink sinkB = sinkFactory.createSink();
            sinkFactory.close();

            LocalExchangeSource sourceA = exchange.getNextSource();
            LocalExchangeSource sourceB = exchange.getNextSource();

            for (int i = 0; i < 10; i++) {
                sinkA.addPage(createSingleValuePage(i, 100_000));
                sinkB.addPage(createSingleValuePage(i, 100_000));
                assertMemoryPoolReservation(memoryPool, exchange);
            }
            assertThat(memoryPool.getReservedBytes()).isGreaterThan(DataSize.of(10, MEGABYTE).toBytes());

            for (int i = 0; i < 10; i++) {
                assertThat(sourceA.removePage()).isNotNull();
                assertThat(sourceB.removePage()).isNotNull();
                assertMemoryPoolReservation(memoryPool, exchange);
            }

            sinkA.finish();
            sinkB.finish();
            assertSourceFinished(sourceA);
            assertSourceFinished(sourceB);
            assertThat(memoryPool.getReservedBytes()).isEqualTo(0);
        });
    }

    @Test
    public void testSinkBlockedWhenMemoryPoolIsFull()
    {
        DataSize memoryPoolSize = DataSize.of(8, MEGABYTE);
        TaskContext taskContext = createTaskContext(memoryPoolSize);
        MemoryPool memoryPool = taskContext.getQueryContext().getMemoryPool();
        LocalMemoryContext otherMemoryContext = taskContext.aggregateUserMemoryContext().newLocalMemoryContext("other");
        LocalExchange localExchange = new LocalExchange(
                functionProvider,
                SESSION,
                1,
                SINGLE_DISTRIBUTION,
                BUCKET_COUNT,
                ImmutableList.of(),
                ImmutableList.of(),
                LOCAL_EXCHANGE_MAX_BUFFERED_BYTES,
                taskContext.aggregateUserMemoryContext(),
                HASH_COMPILER,
                WRITER_SCALING_MIN_DATA_PROCESSED,
                TOTAL_MEMORY_USED);

        run(localExchange, exchange -> {
            LocalExchangeSinkFactory sinkFactory = exchange.createSinkFactory();
            sinkFactory.noMoreSinkFactories();
            LocalExchangeSink sink = sinkFactory.createSink();
            sinkFactory.close();
            LocalExchangeSource source = exchange.getNextSource();

            assertThat(otherMemoryContext.setBytes(memoryPoolSize.toBytes()).isDone()).isFalse();
            assertSinkCanWrite(sink);

            sink.addPage(createPage(0));
            ListenableFuture<Void> writeFuture = assertSinkWriteBlocked(sink);

            // reading pages does not unblock the sink while the pool is full
            assertRemovePage(source, createPage(0));
            assertSinkWriteBlocked(sink);

            otherMemoryContext.setBytes(0);
            assertThat(writeFuture.isDone()).isTrue();
            assertSinkCanWrite(sink);

            sink.finish();
            assertSourceFinished(source);
            assertThat(memoryPool.getReservedBytes()).isEqualTo(0);
        });
    }

    @Test
    public void testSinkStaysBlockedOnMemoryPoolAfterDrainingBelowExchangeCap()
    {
        DataSize memoryPoolSize = DataSize.of(8, MEGABYTE);
        TaskContext taskContext = createTaskContext(memoryPoolSize);
        MemoryPool memoryPool = taskContext.getQueryContext().getMemoryPool();
        LocalMemoryContext otherMemoryContext = taskContext.aggregateUserMemoryContext().newLocalMemoryContext("other");
        LocalExchange localExchange = new LocalExchange(
                functionProvider,
                SESSION,
                1,
                SINGLE_DISTRIBUTION,
                BUCKET_COUNT,
                ImmutableList.of(),
                ImmutableList.of(),
                DataSize.ofBytes(retainedSizeOfPages(2)),
                taskContext.aggregateUserMemoryContext(),
                HASH_COMPILER,
                WRITER_SCALING_MIN_DATA_PROCESSED,
                TOTAL_MEMORY_USED);

        run(localExchange, exchange -> {
            LocalExchangeSinkFactory sinkFactory = exchange.createSinkFactory();
            sinkFactory.noMoreSinkFactories();
            LocalExchangeSink sink = sinkFactory.createSink();
            sinkFactory.close();
            LocalExchangeSource source = exchange.getNextSource();

            assertThat(otherMemoryContext.setBytes(memoryPoolSize.toBytes()).isDone()).isFalse();

            sink.addPage(createPage(0));
            sink.addPage(createPage(1));
            sink.addPage(createPage(2));
            assertExchangeTotalBufferedBytes(exchange, 3);
            ListenableFuture<Void> writeFuture = assertSinkWriteBlocked(sink);

            // draining below the exchange cap does not unblock the sink while the pool is full
            assertRemovePage(source, createPage(0));
            assertRemovePage(source, createPage(1));
            assertRemovePage(source, createPage(2));
            assertExchangeTotalBufferedBytes(exchange, 0);
            assertThat(writeFuture.isDone()).isTrue();
            assertSinkWriteBlocked(sink);

            otherMemoryContext.setBytes(0);
            assertSinkCanWrite(sink);

            sink.finish();
            assertSourceFinished(source);
            assertThat(memoryPool.getReservedBytes()).isEqualTo(0);
        });
    }

    @Test
    public void testCloseUnusedSourcesReleasesMemory()
    {
        TaskContext taskContext = createTaskContext(DataSize.of(1, GIGABYTE));
        MemoryPool memoryPool = taskContext.getQueryContext().getMemoryPool();
        LocalExchange localExchange = new LocalExchange(
                functionProvider,
                SESSION,
                2,
                FIXED_PASSTHROUGH_DISTRIBUTION,
                BUCKET_COUNT,
                ImmutableList.of(),
                ImmutableList.of(),
                LOCAL_EXCHANGE_MAX_BUFFERED_BYTES,
                taskContext.aggregateUserMemoryContext(),
                HASH_COMPILER,
                WRITER_SCALING_MIN_DATA_PROCESSED,
                TOTAL_MEMORY_USED);

        run(localExchange, exchange -> {
            LocalExchangeSinkFactory sinkFactory = exchange.createSinkFactory();
            sinkFactory.noMoreSinkFactories();
            LocalExchangeSink sinkA = sinkFactory.createSink();
            LocalExchangeSink sinkB = sinkFactory.createSink();
            sinkFactory.close();

            sinkA.addPage(createPage(0));
            sinkB.addPage(createPage(1));
            assertExchangeTotalBufferedBytes(exchange, 2);
            assertMemoryPoolReservation(memoryPool, exchange);

            LocalExchangeSource sourceA = exchange.getNextSource();
            exchange.closeUnusedSources();
            assertSource(sourceA, 1);
            assertSourceFinished(exchange.getSource(1));
            assertSinkCanWrite(sinkA);
            assertThat(memoryPool.getReservedBytes()).isGreaterThan(0);

            sourceA.finish();
            assertRemovePage(sourceA, createPage(0));
            assertSourceFinished(sourceA);
            assertSinkFinished(sinkA);
            assertSinkFinished(sinkB);
            assertThat(memoryPool.getReservedBytes()).isEqualTo(0);
        });
    }

    @Test
    public void testDuplicateSourceCloseDoesNotPrematurelyFinishSinks()
    {
        LocalExchange localExchange = new LocalExchange(
                functionProvider,
                SESSION,
                4,
                FIXED_HASH_DISTRIBUTION,
                BUCKET_COUNT,
                ImmutableList.of(0),
                TYPES,
                LOCAL_EXCHANGE_MAX_BUFFERED_BYTES,
                newSimpleAggregatedMemoryContext(),
                HASH_COMPILER,
                WRITER_SCALING_MIN_DATA_PROCESSED,
                TOTAL_MEMORY_USED);

        run(localExchange, exchange -> {
            LocalExchangeSinkFactory sinkFactory = exchange.createSinkFactory();
            sinkFactory.noMoreSinkFactories();
            LocalExchangeSink sink = sinkFactory.createSink();
            sinkFactory.close();

            LocalExchangeSource sourceA = exchange.getNextSource();
            LocalExchangeSource sourceB = exchange.getNextSource();
            LocalExchangeSource sourceC = exchange.getNextSource();
            LocalExchangeSource sourceD = exchange.getNextSource();

            // Finish and close sourceA multiple times; must only count once toward openSourcesCount
            sourceA.finish();
            sourceA.close();
            sourceA.close();
            assertSinkCanWrite(sink);

            sourceB.finish();
            sourceB.close();
            sourceC.finish();
            sourceC.close();
            assertSinkCanWrite(sink);

            sourceD.finish();
            sourceD.close();
            assertSinkFinished(sink);
        });
    }

    private TaskContext createTaskContext(DataSize memoryPoolSize)
    {
        return TestingTaskContext.builder(directExecutor(), scheduledExecutor, SESSION)
                .setMemoryPoolSize(memoryPoolSize)
                .build();
    }

    private static void assertMemoryPoolReservation(MemoryPool memoryPool, LocalExchange exchange)
    {
        long bufferedBytes = 0;
        for (int i = 0; i < exchange.getBufferCount(); i++) {
            bufferedBytes += exchange.getSource(i).getBufferInfo().getBufferedBytes();
        }
        // managers report up to two steps above the buffered bytes
        assertThat(memoryPool.getReservedBytes()).isBetween(bufferedBytes, bufferedBytes + 2 * LocalExchangeMemoryManager.DEFAULT_REPORT_STEP_BYTES);
    }

    private PartitioningHandle getCustomScalingPartitioningHandle()
    {
        ConnectorPartitioningHandle connectorPartitioningHandle = new ConnectorPartitioningHandle() {};
        ConnectorNodePartitioningProvider connectorNodePartitioningProvider = new ConnectorNodePartitioningProvider()
        {
            @Override
            public Optional<ConnectorBucketNodeMap> getBucketNodeMapping(ConnectorTransactionHandle transactionHandle, ConnectorSession session, ConnectorPartitioningHandle partitioningHandle)
            {
                return Optional.of(createBucketNodeMap(4));
            }

            @Override
            public BucketFunction getBucketFunction(ConnectorTransactionHandle transactionHandle, ConnectorSession session, ConnectorPartitioningHandle partitioningHandle, List<Type> partitionChannelTypes, int bucketCount)
            {
                return (page, position) -> {
                    long rowValue = BIGINT.getLong(page.getBlock(0), position);
                    if (rowValue == 0) {
                        return 2;
                    }
                    return 1;
                };
            }
        };
        partitionManagers.put(
                TEST_CATALOG_HANDLE,
                connectorNodePartitioningProvider);
        return new PartitioningHandle(
                Optional.of(TEST_CATALOG_HANDLE),
                Optional.of(TestingTransactionHandle.create()),
                connectorPartitioningHandle,
                true);
    }

    private void run(LocalExchange localExchange, Consumer<LocalExchange> test)
    {
        test.accept(localExchange);
    }

    private static void assertSource(LocalExchangeSource source, int pageCount)
    {
        LocalExchangeBufferInfo bufferInfo = source.getBufferInfo();
        assertThat(bufferInfo.getBufferedPages()).isEqualTo(pageCount);
        assertThat(source.isFinished()).isFalse();
        if (pageCount == 0) {
            assertThat(source.waitForReading().isDone()).isFalse();
            assertThat(source.removePage()).isNull();
            assertThat(source.waitForReading().isDone()).isFalse();
            assertThat(source.isFinished()).isFalse();
            assertThat(bufferInfo.getBufferedBytes()).isEqualTo(0);
        }
        else {
            assertThat(source.waitForReading().isDone()).isTrue();
            assertThat(bufferInfo.getBufferedBytes() > 0).isTrue();
        }
    }

    private static void assertSourceFinished(LocalExchangeSource source)
    {
        assertThat(source.isFinished()).isTrue();
        LocalExchangeBufferInfo bufferInfo = source.getBufferInfo();
        assertThat(bufferInfo.getBufferedPages()).isEqualTo(0);
        assertThat(bufferInfo.getBufferedBytes()).isEqualTo(0);

        assertThat(source.waitForReading().isDone()).isTrue();
        assertThat(source.removePage()).isNull();
        assertThat(source.waitForReading().isDone()).isTrue();

        assertThat(source.isFinished()).isTrue();
    }

    private static void assertRemovePage(LocalExchangeSource source, Page expectedPage)
    {
        assertRemovePage(TYPES, source, expectedPage);
    }

    private static void assertRemovePage(List<Type> types, LocalExchangeSource source, Page expectedPage)
    {
        assertThat(source.waitForReading().isDone()).isTrue();
        Page actualPage = source.removePage();
        assertPageEquals(types, actualPage, expectedPage);
    }

    private static void assertPartitionedRemovePage(LocalExchangeSource source, int partition, int partitionCount)
    {
        assertThat(source.waitForReading().isDone()).isTrue();
        Page page = source.removePage();
        assertThat(page).isNotNull();

        LocalPartitionGenerator partitionGenerator = new LocalPartitionGenerator(createChannelsHashGenerator(TYPES, new int[] {0}, HASH_COMPILER), partitionCount);
        for (int position = 0; position < page.getPositionCount(); position++) {
            assertThat(partitionGenerator.getPartition(page, position)).isEqualTo(partition);
        }
    }

    private static void assertSinkCanWrite(LocalExchangeSink sink)
    {
        assertThat(sink.isFinished().isDone()).isFalse();
        assertThat(sink.waitForWriting().isDone()).isTrue();
    }

    private static ListenableFuture<Void> assertSinkWriteBlocked(LocalExchangeSink sink)
    {
        assertThat(sink.isFinished().isDone()).isFalse();
        ListenableFuture<Void> writeFuture = sink.waitForWriting();
        assertThat(writeFuture.isDone()).isFalse();
        return writeFuture;
    }

    private static void assertSinkFinished(LocalExchangeSink sink)
    {
        assertThat(sink.isFinished().isDone()).isTrue();
        assertThat(sink.waitForWriting().isDone()).isTrue();

        // this will be ignored
        sink.addPage(createPage(0));
        assertThat(sink.isFinished().isDone()).isTrue();
        assertThat(sink.waitForWriting().isDone()).isTrue();
    }

    private static void assertExchangeTotalBufferedBytes(LocalExchange exchange, int pageCount)
    {
        long bufferedBytes = 0;
        for (int i = 0; i < exchange.getBufferCount(); i++) {
            bufferedBytes += exchange.getSource(i).getBufferInfo().getBufferedBytes();
        }
        assertThat(bufferedBytes).isEqualTo(retainedSizeOfPages(pageCount));
    }

    private static Page createPage(int i)
    {
        return SequencePageBuilder.createSequencePage(TYPES, 100, i);
    }

    private static Page createSingleValuePage(int value, int length)
    {
        List<Long> values = range(0, length).mapToObj(_ -> (long) value).collect(toImmutableList());
        Block block = BlockAssertions.createLongsBlock(values);
        return new Page(block);
    }

    private static long sizeOfPages(int count)
    {
        return PAGE_SIZE.toBytes() * count;
    }

    public static long retainedSizeOfPages(int count)
    {
        return RETAINED_PAGE_SIZE.toBytes() * count;
    }
}
