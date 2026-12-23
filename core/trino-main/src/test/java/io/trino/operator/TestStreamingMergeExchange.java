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
import com.google.common.collect.ImmutableMap;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.configuration.secrets.SecretsResolver;
import io.airlift.http.client.HttpClientConfig;
import io.airlift.http.client.testing.TestingHttpClient;
import io.airlift.node.NodeInfo;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.airlift.tracing.Tracing;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.trace.Span;
import io.trino.FeaturesConfig;
import io.trino.exchange.DirectExchangeInput;
import io.trino.exchange.ExchangeManagerConfig;
import io.trino.exchange.ExchangeManagerRegistry;
import io.trino.execution.StageId;
import io.trino.execution.TaskFailureListener;
import io.trino.execution.TaskId;
import io.trino.execution.buffer.CompressionCodec;
import io.trino.execution.buffer.PageSerializer;
import io.trino.execution.buffer.PagesSerdeFactory;
import io.trino.execution.buffer.PartitionedOutputBuffer;
import io.trino.execution.buffer.PipelinedOutputBuffers.OutputBufferId;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.memory.context.MemoryReservationHandler;
import io.trino.metadata.Split;
import io.trino.operator.LoopbackExchangeTransport.Producer;
import io.trino.spi.Page;
import io.trino.spi.QueryId;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.exchange.ExchangeId;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.split.RemoteSplit;
import io.trino.sql.gen.OrderingCompiler;
import io.trino.sql.planner.plan.PlanNodeId;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.net.URI;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeoutException;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.util.concurrent.Futures.immediateVoidFuture;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.execution.buffer.CompressionCodec.LZ4;
import static io.trino.execution.buffer.CompressionCodec.NONE;
import static io.trino.execution.buffer.TestingPagesSerdes.createTestingPagesSerdeFactory;
import static io.trino.memory.context.AggregatedMemoryContext.newRootAggregatedMemoryContext;
import static io.trino.operator.LoopbackExchangeTransport.bufferInfo;
import static io.trino.spi.connector.SortOrder.ASC_NULLS_FIRST;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.testing.TestingTaskContext.createTaskContext;
import static io.trino.testing.assertions.Assert.assertEventually;
import static java.lang.Math.max;
import static java.lang.Math.toIntExact;
import static java.util.concurrent.Executors.newScheduledThreadPool;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

/**
 * Merges many sorted sources whose clients stream pages with credit from one shared budget, through
 * the merge operator, real exchange clients, and real producers over output buffers connected by a
 * loopback transport.
 */
@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestStreamingMergeExchange
{
    private static final int SOURCE_COUNT = 64;
    private static final long BUDGET = DataSize.of(8, MEGABYTE).toBytes();
    private static final long TIGHTENED_BUDGET = DataSize.of(1, MEGABYTE).toBytes();
    // smaller than a page from every source, so a merge that admitted the next page of every source it took a head page from exceeds it
    private static final long SMALL_BUDGET = DataSize.of(256, KILOBYTE).toBytes();
    // a merge that makes progress never waits this long for a source
    private static final Duration STALL_TIMEOUT = new Duration(30, SECONDS);
    // output pages the merge emits before a disturbance starts
    private static final int PAGES_BEFORE_DISTURBANCE = 2;
    private static final long LIMIT = 100_000;
    private static final int SLOW_SOURCE = 17;
    // how long the test waits for the merge before it checks whether the slow source should produce
    private static final Duration SLOW_SOURCE_CHECK_INTERVAL = new Duration(100, MILLISECONDS);
    // a received page retains its bytes plus at most this much
    private static final long PAGE_OVERHEAD = Slices.wrappedBuffer(new byte[1]).getRetainedSize() - 1;
    // sort key, and a payload that is the key, or zero for pages that compress well
    private static final List<Type> TYPES = ImmutableList.of(BIGINT, BIGINT);
    private static final OutputBufferId BUFFER_ID = new OutputBufferId(0);
    private static final String NODE_INSTANCE_ID = "node-instance";

    private ScheduledExecutorService executor;
    private OrderingCompiler orderingCompiler;

    @BeforeAll
    public void setUp()
    {
        executor = newScheduledThreadPool(8, daemonThreadsNamed(getClass().getSimpleName() + "-%s"));
        orderingCompiler = new OrderingCompiler(new TypeOperators());
    }

    @AfterAll
    public void tearDown()
    {
        executor.shutdownNow();
        executor = null;
        orderingCompiler = null;
    }

    public static List<MergeCase> mergeCases()
    {
        return ImmutableList.of(
                new MergeCase("one source wins 10,000 pages while the others hold one", Layout.SKEWED, NONE, Disturbance.NONE),
                new MergeCase("budget smaller than a page from every source", Layout.INTERLEAVED, NONE, Disturbance.SMALL_BUDGET),
                new MergeCase("one slow source among fast ones", Layout.INTERLEAVED, NONE, Disturbance.SLOW_SOURCE),
                new MergeCase("consumer stalls, then resumes", Layout.INTERLEAVED, NONE, Disturbance.STALLED_CONSUMER),
                new MergeCase("budget tightened in the middle of the merge", Layout.INTERLEAVED, NONE, Disturbance.TIGHTENED_BUDGET),
                new MergeCase("large compressed pages", Layout.LARGE, LZ4, Disturbance.NONE),
                new MergeCase("limit closes the merge early", Layout.INTERLEAVED, NONE, Disturbance.LIMIT));
    }

    @ParameterizedTest
    @MethodSource("mergeCases")
    public void testMerge(MergeCase mergeCase)
            throws Exception
    {
        Disturbance disturbance = mergeCase.disturbance();
        long budget = disturbance == Disturbance.SMALL_BUDGET ? SMALL_BUDGET : BUDGET;
        PagesSerdeFactory serdeFactory = createTestingPagesSerdeFactory(mergeCase.compressionCodec());
        PageSerializer serializer = serdeFactory.createSerializer(Optional.empty());
        LongArrayList expectedKeys = new LongArrayList();
        List<List<Slice>> sources = new ArrayList<>();
        for (int source = 0; source < SOURCE_COUNT; source++) {
            List<Slice> serializedPages = new ArrayList<>();
            for (Page page : mergeCase.layout().pages(source)) {
                addKeys(expectedKeys, page.getBlock(0));
                serializedPages.add(serializer.serialize(page));
            }
            sources.add(serializedPages);
        }
        long maxPageBytes = sources.stream().flatMap(List::stream).mapToLong(Slice::length).max().orElseThrow();
        long minPageBytes = sources.stream().flatMap(List::stream).mapToLong(Slice::length).min().orElseThrow();

        LoopbackExchangeTransport transport = new LoopbackExchangeTransport(true);
        List<PartitionedOutputBuffer> outputBuffers = new ArrayList<>();
        for (int source = 0; source < SOURCE_COUNT; source++) {
            PartitionedOutputBuffer outputBuffer = LoopbackExchangeTransport.createOutputBuffer(BUFFER_ID, executor);
            transport.addProducer(location(source), outputBuffer, BUFFER_ID, NODE_INSTANCE_ID);
            outputBuffers.add(outputBuffer);
            // the slow source produces a page only when the merge waits
            if (!(disturbance == Disturbance.SLOW_SOURCE && source == SLOW_SOURCE)) {
                outputBuffer.enqueue(0, sources.get(source));
                outputBuffer.setNoMorePages();
            }
        }
        Iterator<Slice> slowSourcePages = sources.get(SLOW_SOURCE).iterator();
        int slowSourcePagesProduced = 0;

        DirectExchangeClientFactory exchangeClientFactory = createExchangeClientFactory(budget, transport);
        MemoryLedger ledger = new MemoryLedger();
        LedgerExchangeClientSupplier clientSupplier = new LedgerExchangeClientSupplier(exchangeClientFactory, newRootAggregatedMemoryContext(ledger, 0));

        OptionalLong limit = disturbance == Disturbance.LIMIT ? OptionalLong.of(LIMIT) : OptionalLong.empty();
        MergeOperator operator = createMergeOperator(clientSupplier, serdeFactory, limit);
        ExchangeCreditController controller = clientSupplier.creditController();
        for (int source = 0; source < SOURCE_COUNT; source++) {
            operator.addSplit(new Split(ExchangeOperator.REMOTE_CATALOG_HANDLE, new RemoteSplit(new DirectExchangeInput(taskId(source), location(source).toString(), NODE_INSTANCE_ID))));
        }
        operator.noMoreSplits();

        LongArrayList keys = new LongArrayList();
        int outputPages = 0;
        // the rows merged when the window started
        int windowStartRows = -1;
        long progressNanos = System.nanoTime();
        while (!operator.isFinished()) {
            Page page = operator.getOutput();
            if (page != null) {
                progressNanos = System.nanoTime();
                if (windowStartRows < 0 && ledger.windowStarted()) {
                    windowStartRows = keys.size();
                }
                addKeys(keys, page.getBlock(0));
                outputPages++;
                if (outputPages == PAGES_BEFORE_DISTURBANCE) {
                    // the merge holds a head page from every source, and from now on needs one from one source at a time;
                    // a tightened budget is checked once the memory granted before it drained
                    ledger.startWindow(disturbance == Disturbance.TIGHTENED_BUDGET ? TIGHTENED_BUDGET : Long.MAX_VALUE);
                }
                if (outputPages == PAGES_BEFORE_DISTURBANCE && disturbance == Disturbance.STALLED_CONSUMER) {
                    // with nothing consumed, prefetch fills the budget and the producers keep the rest
                    assertEventually(STALL_TIMEOUT, () -> {
                        assertThat(controller.getReservedBytes()).isZero();
                        assertThat(controller.getUsedBytes()).isGreaterThan(BUDGET - maxPageBytes);
                    });
                    assertThat(outputBuffers.stream().mapToInt(outputBuffer -> bufferInfo(outputBuffer, BUFFER_ID).bufferedPages()).sum()).isPositive();
                }
                if (outputPages == PAGES_BEFORE_DISTURBANCE && disturbance == Disturbance.TIGHTENED_BUDGET) {
                    controller.setMemoryBudget(TIGHTENED_BUDGET);
                }
                continue;
            }
            ListenableFuture<Void> blocked = operator.isBlocked();
            if (blocked.isDone()) {
                continue;
            }
            Duration wait = STALL_TIMEOUT;
            if (disturbance == Disturbance.SLOW_SOURCE && slowSourcePages.hasNext()) {
                // the slow source produces its next page only once the merge took every page it produced, so it is never ahead of the merge
                if (pagesTaken(clientSupplier.client(SLOW_SOURCE)) == slowSourcePagesProduced) {
                    PartitionedOutputBuffer slowSource = outputBuffers.get(SLOW_SOURCE);
                    slowSource.enqueue(0, ImmutableList.of(slowSourcePages.next()));
                    slowSourcePagesProduced++;
                    if (!slowSourcePages.hasNext()) {
                        slowSource.setNoMorePages();
                    }
                }
                wait = SLOW_SOURCE_CHECK_INTERVAL;
            }
            try {
                blocked.get(wait.toMillis(), MILLISECONDS);
                progressNanos = System.nanoTime();
            }
            catch (TimeoutException e) {
                if (Duration.nanosSince(progressNanos).compareTo(STALL_TIMEOUT) >= 0) {
                    fail("merge stalled after %s rows, with %s bytes buffered and %s bytes reserved", keys.size(), controller.getUsedBytes(), controller.getReservedBytes());
                }
            }
        }
        operator.close();

        long[] sortedKeys = expectedKeys.toLongArray();
        Arrays.sort(sortedKeys);
        assertThat(keys.toLongArray()).isEqualTo(Arrays.copyOf(sortedKeys, toIntExact(limit.orElse(sortedKeys.length))));

        // the head pages are exempt from the budget, one per source, which the merge needs all at once to start
        long maxBytes = budget + SOURCE_COUNT * maxPageBytes;
        assertThat(controller.getPeakBytes()).isLessThanOrEqualTo(maxBytes);
        // the clients charge each page they buffer, which retains a little more than its bytes, and the credit of their streams
        assertThat(ledger.peakBytes()).isLessThanOrEqualTo(maxBytes + (maxBytes / minPageBytes + 1) * PAGE_OVERHEAD);
        // once the merge holds a page from every source, the pages it holds are no longer charged, and it waits for a head page
        // from one source at a time, so the clients exceed the budget by at most that page
        long windowMaxBytes = (disturbance == Disturbance.TIGHTENED_BUDGET ? TIGHTENED_BUDGET : budget) + maxPageBytes;
        assertThat(ledger.windowStarted()).isTrue();
        assertThat(ledger.windowPeakBytes()).isLessThanOrEqualTo(windowMaxBytes + (windowMaxBytes / minPageBytes + 1) * PAGE_OVERHEAD);
        if (disturbance == Disturbance.TIGHTENED_BUDGET) {
            // the memory granted before the budget was tightened drains long before the merge ends, so the tightened budget
            // bounds a large part of the merge, rather than only the end, when everything drains anyway
            assertThat(windowStartRows).isBetween(0, keys.size() * 3 / 4);
        }
        assertThat(ledger.bytes()).isZero();
        assertThat(controller.getReservedBytes()).isZero();
        if (limit.isEmpty()) {
            assertThat(controller.getUsedBytes()).isZero();
        }
        assertEventually(() -> assertThat(outputBuffers).allMatch(outputBuffer -> bufferInfo(outputBuffer, BUFFER_ID).finished()));

        exchangeClientFactory.stop();
        transport.close();
    }

    @Test
    public void testSourcesChargeOwnCredit()
            throws Exception
    {
        // two sources whose head pages are granted and held back in transit, so the clients charge only credit
        PagesSerdeFactory serdeFactory = createTestingPagesSerdeFactory(NONE);
        PageSerializer serializer = serdeFactory.createSerializer(Optional.empty());
        int sourceCount = 2;
        int rows = 1024;
        LoopbackExchangeTransport transport = new LoopbackExchangeTransport(true);
        List<Producer> producers = new ArrayList<>();
        long pageBytes = 0;
        for (int source = 0; source < sourceCount; source++) {
            PartitionedOutputBuffer outputBuffer = LoopbackExchangeTransport.createOutputBuffer(BUFFER_ID, executor);
            Producer producer = transport.addProducer(location(source), outputBuffer, BUFFER_ID, NODE_INSTANCE_ID);
            producer.holdPageBatches();
            producers.add(producer);
            Slice page = serializer.serialize(page(source, sourceCount, rows, false));
            pageBytes += page.length();
            outputBuffer.enqueue(0, ImmutableList.of(page));
            outputBuffer.setNoMorePages();
        }

        DirectExchangeClientFactory exchangeClientFactory = createExchangeClientFactory(BUDGET, transport);
        MemoryLedger ledger = new MemoryLedger();
        LedgerExchangeClientSupplier clientSupplier = new LedgerExchangeClientSupplier(exchangeClientFactory, newRootAggregatedMemoryContext(ledger, 0));
        MergeOperator operator = createMergeOperator(clientSupplier, serdeFactory, OptionalLong.empty());
        ExchangeCreditController controller = clientSupplier.creditController();
        for (int source = 0; source < sourceCount; source++) {
            operator.addSplit(new Split(ExchangeOperator.REMOTE_CATALOG_HANDLE, new RemoteSplit(new DirectExchangeInput(taskId(source), location(source).toString(), NODE_INSTANCE_ID))));
        }
        operator.noMoreSplits();

        // the clients share the merge's credit, and each charges that of its own stream, so together they charge it once
        long reservedBytes = pageBytes;
        try {
            assertEventually(() -> {
                assertThat(controller.getReservedBytes()).isEqualTo(reservedBytes);
                assertThat(ledger.bytes()).isEqualTo(reservedBytes);
            });
        }
        finally {
            producers.forEach(Producer::releasePageBatches);
        }

        LongArrayList keys = new LongArrayList();
        while (!operator.isFinished()) {
            Page page = operator.getOutput();
            if (page != null) {
                addKeys(keys, page.getBlock(0));
                continue;
            }
            operator.isBlocked().get(STALL_TIMEOUT.toMillis(), MILLISECONDS);
        }
        operator.close();
        assertThat(keys.toLongArray()).isEqualTo(LongStream.range(0, (long) sourceCount * rows).toArray());
        assertThat(ledger.bytes()).isZero();

        exchangeClientFactory.stop();
        transport.close();
    }

    private DirectExchangeClientFactory createExchangeClientFactory(long budget, LoopbackExchangeTransport transport)
    {
        return new DirectExchangeClientFactory(
                new NodeInfo("test"),
                new FeaturesConfig(),
                new DirectExchangeClientConfig()
                        .setMaxBufferSize(DataSize.ofBytes(budget))
                        .setPageBufferClientMaxCallbackThreads("2"),
                new TestingHttpClient(_ -> {
                    throw new UnsupportedOperationException("streamed pages need no requests");
                }, executor),
                new HttpClientConfig(),
                executor,
                new ExchangeManagerRegistry(OpenTelemetry.noop(), Tracing.noopTracer(), new SecretsResolver(ImmutableMap.of()), new ExchangeManagerConfig()),
                Optional.empty(),
                Optional.empty(),
                Optional.of(transport));
    }

    private MergeOperator createMergeOperator(DirectExchangeClientSupplier clientSupplier, PagesSerdeFactory serdeFactory, OptionalLong limit)
    {
        MergeOperator.MergeOperatorFactory factory = new MergeOperator.MergeOperatorFactory(
                0,
                new PlanNodeId("merge"),
                clientSupplier,
                serdeFactory,
                orderingCompiler,
                TYPES,
                ImmutableList.of(0, 1),
                ImmutableList.of(0),
                ImmutableList.of(ASC_NULLS_FIRST),
                limit);
        DriverContext driverContext = createTaskContext(executor, executor, TEST_SESSION)
                .addPipelineContext(0, true, true, false)
                .addDriverContext();
        return (MergeOperator) factory.createOperator(driverContext);
    }

    private static Page page(long firstKey, long keyStep, int rows, boolean compressible)
    {
        BlockBuilder keys = BIGINT.createFixedSizeBlockBuilder(rows);
        BlockBuilder payload = BIGINT.createFixedSizeBlockBuilder(rows);
        for (int row = 0; row < rows; row++) {
            long key = firstKey + row * keyStep;
            BIGINT.writeLong(keys, key);
            BIGINT.writeLong(payload, compressible ? 0 : key);
        }
        return new Page(keys.build(), payload.build());
    }

    private static void addKeys(LongArrayList keys, Block block)
    {
        for (int position = 0; position < block.getPositionCount(); position++) {
            keys.add(BIGINT.getLong(block, position));
        }
    }

    private static TaskId taskId(int source)
    {
        return new TaskId(new StageId("query", 1), source, 0);
    }

    private static URI location(int source)
    {
        return URI.create("http://localhost:8080/v1/task/" + taskId(source) + "/results/0");
    }

    /**
     * The pages the merge took from the client.
     */
    private static int pagesTaken(DirectExchangeClient client)
    {
        int pagesReceived = client.getPageBufferClientStatuses().stream().mapToInt(PageBufferClientStatus::getPagesReceived).sum();
        return pagesReceived - client.getStatus().getBufferedPages();
    }

    public record MergeCase(String name, Layout layout, CompressionCodec compressionCodec, Disturbance disturbance)
    {
        @Override
        public String toString()
        {
            return name;
        }
    }

    /**
     * How the keys are spread over the pages of the sources. Keys are distinct.
     */
    public enum Layout
    {
        // source 0 holds the 10,000 pages with the smallest keys, and every other source one page with larger keys
        SKEWED,
        // consecutive keys come from consecutive sources, so the merge takes every row from a different source
        INTERLEAVED,
        // pages larger than a source's share of the budget, with a payload that compresses well
        LARGE;

        public List<Page> pages(int source)
        {
            return switch (this) {
                case SKEWED -> {
                    int rows = 128;
                    if (source == 0) {
                        yield IntStream.range(0, 10_000)
                                .mapToObj(page -> page((long) page * rows, 1, rows, false))
                                .collect(toImmutableList());
                    }
                    yield ImmutableList.of(page((10_000L + source) * rows, 1, rows, false));
                }
                case INTERLEAVED -> {
                    int rows = 1024;
                    yield IntStream.range(0, 16)
                            .mapToObj(page -> page((long) page * rows * SOURCE_COUNT + source, SOURCE_COUNT, rows, false))
                            .collect(toImmutableList());
                }
                case LARGE -> {
                    int rows = 32 * 1024;
                    yield IntStream.range(0, 2)
                            .mapToObj(page -> page(((long) page * SOURCE_COUNT + source) * rows, 1, rows, true))
                            .collect(toImmutableList());
                }
            };
        }
    }

    public enum Disturbance
    {
        NONE,
        SMALL_BUDGET,
        SLOW_SOURCE,
        STALLED_CONSUMER,
        TIGHTENED_BUDGET,
        LIMIT,
    }

    /**
     * Supplies the merge's exchange clients from the factory, and charges their memory to the ledger.
     */
    private static class LedgerExchangeClientSupplier
            implements DirectExchangeClientSupplier
    {
        private final DirectExchangeClientFactory factory;
        private final AggregatedMemoryContext clientMemoryContext;
        // in the order of the splits, which is the order of the sources
        private final List<DirectExchangeClient> clients = new CopyOnWriteArrayList<>();
        private ExchangeCreditController creditController;

        private LedgerExchangeClientSupplier(DirectExchangeClientFactory factory, AggregatedMemoryContext clientMemoryContext)
        {
            this.factory = factory;
            this.clientMemoryContext = clientMemoryContext;
        }

        public ExchangeCreditController creditController()
        {
            checkState(creditController != null, "the merge has not created its credit controller");
            return creditController;
        }

        public DirectExchangeClient client(int source)
        {
            return clients.get(source);
        }

        @Override
        public DirectExchangeClient get(QueryId queryId, ExchangeId exchangeId, Span parentSpan, LocalMemoryContext memoryContext, TaskFailureListener taskFailureListener, RetryPolicy retryPolicy)
        {
            throw new UnsupportedOperationException("a merge passes its credit controller");
        }

        @Override
        public Optional<ExchangeCreditController> createMergeCreditController()
        {
            creditController = factory.createMergeCreditController().orElseThrow();
            return Optional.of(creditController);
        }

        @Override
        public DirectExchangeClient get(
                QueryId queryId,
                ExchangeId exchangeId,
                Span parentSpan,
                LocalMemoryContext memoryContext,
                TaskFailureListener taskFailureListener,
                RetryPolicy retryPolicy,
                Optional<ExchangeCreditController> mergeCreditController)
        {
            DirectExchangeClient client = factory.get(queryId, exchangeId, parentSpan, clientMemoryContext.newLocalMemoryContext("exchange client"), taskFailureListener, retryPolicy, mergeCreditController);
            clients.add(client);
            return client;
        }
    }

    /**
     * Records the memory the exchange clients charge, and its peak, overall and in a window that
     * starts once the charge falls to a threshold.
     */
    private static class MemoryLedger
            implements MemoryReservationHandler
    {
        private long bytes;
        private long peakBytes;
        private long windowStartBytes = -1;
        private boolean windowStarted;
        private long windowPeakBytes;

        @Override
        public synchronized ListenableFuture<Void> reserveMemory(String allocationTag, long delta)
        {
            bytes += delta;
            peakBytes = max(peakBytes, bytes);
            recordWindow();
            return immediateVoidFuture();
        }

        /**
         * Starts the window once the charge is at most this many bytes.
         */
        public synchronized void startWindow(long bytes)
        {
            windowStartBytes = bytes;
            recordWindow();
        }

        @GuardedBy("this")
        private void recordWindow()
        {
            if (!windowStarted && windowStartBytes >= 0 && bytes <= windowStartBytes) {
                windowStarted = true;
            }
            if (windowStarted) {
                windowPeakBytes = max(windowPeakBytes, bytes);
            }
        }

        @Override
        public boolean tryReserveMemory(String allocationTag, long delta)
        {
            reserveMemory(allocationTag, delta);
            return true;
        }

        public synchronized long bytes()
        {
            return bytes;
        }

        public synchronized long peakBytes()
        {
            return peakBytes;
        }

        public synchronized boolean windowStarted()
        {
            return windowStarted;
        }

        public synchronized long windowPeakBytes()
        {
            return windowPeakBytes;
        }
    }
}
