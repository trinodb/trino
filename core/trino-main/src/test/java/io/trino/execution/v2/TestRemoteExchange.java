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

import com.google.common.cache.CacheBuilder;
import com.google.common.cache.CacheLoader;
import com.google.common.cache.LoadingCache;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import io.airlift.configuration.secrets.SecretsResolver;
import io.airlift.http.client.testing.TestingHttpClient;
import io.airlift.slice.Slice;
import io.airlift.tracing.Tracing;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.opentelemetry.api.OpenTelemetry;
import io.trino.FeaturesConfig.DataIntegrityVerification;
import io.trino.exchange.DirectExchangeInput;
import io.trino.exchange.ExchangeManagerConfig;
import io.trino.exchange.ExchangeManagerRegistry;
import io.trino.exchange.SpoolingExchangeInput;
import io.trino.execution.SplitRunner.BlockedReason;
import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import io.trino.execution.buffer.PagesSerdeFactory;
import io.trino.execution.executor.scheduler.FairScheduler;
import io.trino.execution.v2.scheduler.DriverScheduler;
import io.trino.metadata.Split;
import io.trino.operator.DirectExchangeClient;
import io.trino.operator.DriverContext;
import io.trino.operator.PipelineContext;
import io.trino.operator.StreamingDirectExchangeBuffer;
import io.trino.operator.TaskContext;
import io.trino.operator.TestingExchangeHttpClientHandler;
import io.trino.operator.TestingTaskBuffer;
import io.trino.spi.Page;
import io.trino.spi.TrinoException;
import io.trino.spi.exchange.Exchange;
import io.trino.spi.exchange.ExchangeContext;
import io.trino.spi.exchange.ExchangeManager;
import io.trino.spi.exchange.ExchangeManagerContext;
import io.trino.spi.exchange.ExchangeManagerFactory;
import io.trino.spi.exchange.ExchangeSink;
import io.trino.spi.exchange.ExchangeSinkInstanceHandle;
import io.trino.spi.exchange.ExchangeSource;
import io.trino.spi.exchange.ExchangeSourceHandle;
import io.trino.spi.exchange.ExchangeSourceOutputSelector;
import io.trino.spi.type.Type;
import io.trino.split.RemoteSplit;
import io.trino.sql.planner.plan.PlanNodeId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.Timeout;

import java.io.UncheckedIOException;
import java.nio.file.NoSuchFileException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.SequencePageBuilder.createSequencePage;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.cache.SafeCaches.buildNonEvictableCacheWithWeakInvalidateAll;
import static io.trino.execution.SplitRunner.BlockedReason.MEMORY;
import static io.trino.execution.SplitRunner.BlockedReason.OUTPUT;
import static io.trino.execution.SplitRunner.BlockedReason.SOURCE;
import static io.trino.execution.buffer.CompressionCodec.LZ4;
import static io.trino.execution.buffer.TestingPagesSerdes.createTestingPagesSerdeFactory;
import static io.trino.execution.v2.V2DriverHarness.v2TaskContext;
import static io.trino.operator.ExchangeOperator.REMOTE_CATALOG_HANDLE;
import static io.trino.operator.PageAssertions.assertPageEquals;
import static io.trino.operator.PageAssertions.assertPagesEqual;
import static io.trino.operator.RetryPolicy.NONE;
import static io.trino.spi.StandardErrorCode.EXCHANGE_DATA_UNRECOVERABLE;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.testing.assertions.Assert.assertEventually;
import static io.trino.util.Ciphers.createRandomAesEncryptionKey;
import static io.trino.util.Ciphers.serializeAesEncryptionKey;
import static java.util.concurrent.Executors.newFixedThreadPool;
import static java.util.concurrent.Executors.newScheduledThreadPool;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_METHOD;

@TestInstance(PER_METHOD)
@Timeout(30)
public class TestRemoteExchange
{
    private static final PlanNodeId SOURCE_ID = new PlanNodeId("remote");
    private static final TaskId FIRST = new TaskId(new StageId("query", 1), 0, 0);
    private static final TaskId SECOND = new TaskId(new StageId("query", 1), 1, 0);
    private static final List<Type> TYPES = ImmutableList.of(BIGINT);
    private static final PagesSerdeFactory SERDE = createTestingPagesSerdeFactory(LZ4);

    private final ExecutorService httpExecutor = newFixedThreadPool(2, daemonThreadsNamed("test-remote-exchange-http-%s"));
    private final ScheduledExecutorService executor = newScheduledThreadPool(2, daemonThreadsNamed("test-remote-exchange-%s"));
    private final FairScheduler scheduler = FairScheduler.newInstance(1);
    private final TaskContext task = v2TaskContext(directExecutor(), executor, TEST_SESSION.withExchangeEncryption(serializeAesEncryptionKey(createRandomAesEncryptionKey())));
    private final PipelineContext pipeline = task.addPipelineContext(0, true, true, false);
    private final LoadingCache<TaskId, TestingTaskBuffer> upstream = buildNonEvictableCacheWithWeakInvalidateAll(
            CacheBuilder.newBuilder(), CacheLoader.from(TestingTaskBuffer::new));
    private final TestingHttpClient http = new TestingHttpClient(new TestingExchangeHttpClientHandler(upstream, SERDE), httpExecutor);
    private final StreamingDirectExchangeBuffer buffer = new StreamingDirectExchangeBuffer(executor, DataSize.of(1, MEGABYTE));
    private final ExchangeManagerRegistry exchangeManagers = new ExchangeManagerRegistry(OpenTelemetry.noop(), Tracing.noopTracer(), new SecretsResolver(ImmutableMap.of()), new ExchangeManagerConfig());
    private final RemoteExchange exchange = new RemoteExchange(
            task,
            SOURCE_ID,
            (_, _, _, memory, failure, _) -> new DirectExchangeClient(
                    "localhost",
                    DataIntegrityVerification.ABORT,
                    buffer,
                    DataSize.of(1, MEGABYTE),
                    DataSize.of(2, MEGABYTE),
                    3,
                    new Duration(10, SECONDS),
                    false,
                    http,
                    executor,
                    memory,
                    executor,
                    failure),
            SERDE,
            NONE,
            exchangeManagers,
            TYPES);
    private final EndpointFactory<Source> factory = exchange.source(0);

    @AfterEach
    public void tearDown()
    {
        factory.close();
        scheduler.close();
        // Drain HTTP requests while DELETE responses can still schedule callbacks.
        httpExecutor.close();
        http.close();
        executor.close();
    }

    @Test
    public void testSharedInputOutlivesFirstReaderAndFactory()
            throws Exception
    {
        Page first = createSequencePage(TYPES, 100, 0);
        Page second = createSequencePage(TYPES, 200, 100);
        Page third = createSequencePage(TYPES, 300, 300);
        upstream.getUnchecked(FIRST).addPages(ImmutableList.of(first, second), true);
        exchange.addSplit(split(FIRST));
        assertEventually(() -> {
            assertThat(buffer.getBufferedPageCount()).isEqualTo(2);
            assertThat(task.getMemoryReservation().toBytes()).isEqualTo(buffer.getRetainedSizeInBytes()).isPositive();
        });

        // The session has a key, but direct exchange sends unencrypted pages.
        var early = read(batch -> {
            assertPageEquals(TYPES, batch.stablePage(), first);
            return false;
        });
        early.awaitSuccess();
        assertThat(buffer.getBufferedPageCount()).isOne();
        assertThat(task.getMemoryReservation().toBytes()).isEqualTo(buffer.getRetainedSizeInBytes()).isPositive();

        List<Page> pages = new ArrayList<>();
        var remaining = read(TestingBatches.collectPages(pages));
        remaining.assertBlocked(SOURCE);
        factory.close();
        assertThat(remaining.driver().getMemoryUsage()).isPositive();
        upstream.getUnchecked(SECOND).addPage(third, true);
        exchange.addSplit(split(SECOND));
        exchange.noMoreSplits();
        remaining.awaitSuccess();
        assertPagesEqual(TYPES, pages, ImmutableList.of(second, third));
        assertThat(remaining.driver().getOperatorStats().getFirst().getInternalNetworkInputPositions()).isEqualTo(500);
        assertThat(task.getAbandonedRemoteSources()).isEmpty();
        assertReleased();
    }

    @Test
    public void testDecodedPageChargedWhileOutputIsBlocked()
            throws Exception
    {
        Page page = createSequencePage(TYPES, 1000, 10);
        var decoder = SERDE.createDeserializer(Optional.empty());
        Page decoded = decoder.deserialize(SERDE.createSerializer(Optional.empty()).serialize(page));
        upstream.getUnchecked(FIRST).addPage(page, true);
        exchange.addSplit(split(FIRST));
        exchange.noMoreSplits();
        assertEventually(() -> assertThat(task.getMemoryReservation().toBytes()).isPositive());

        var credit = SettableFuture.<Void>create();
        var output = new EndpointFactory<Sink>(1, SOURCE_ID, "output", context -> received -> {
            assertPageEquals(TYPES, received.stablePage(), page);
            context.await(credit, OUTPUT);
            return true;
        });
        var reader = TestingExchangeDriver.submit(scheduler, pipeline.addDriverContext(), factory, output, () -> {
            factory.close();
            output.close();
        });
        reader.assertBlocked(OUTPUT);
        long bytes = decoder.getRetainedSizeInBytes() + decoded.getRetainedSizeInBytes();
        assertThat(buffer.getBufferedPageCount()).isZero();
        assertThat(reader.driver().getMemoryUsage()).isEqualTo(bytes);
        assertThat(task.getMemoryReservation().toBytes()).isEqualTo(bytes);
        assertThat(task.getQueryContext().getMemoryPool().getReservedBytes()).isEqualTo(bytes);
        credit.set(null);
        reader.awaitSuccess();
        assertReleased();
    }

    @Test
    public void testReaderWaitsForOutputCapacityBeforePolling()
            throws Exception
    {
        List<Page> pages = ImmutableList.of(createSequencePage(TYPES, 1000, 0), createSequencePage(TYPES, 1000, 1000));
        var decoder = SERDE.createDeserializer(Optional.empty());
        decoder.deserialize(SERDE.createSerializer(Optional.empty()).serialize(pages.getFirst()));
        upstream.getUnchecked(FIRST).addPages(pages, true);
        exchange.addSplit(split(FIRST));
        exchange.noMoreSplits();
        assertEventually(() -> assertThat(buffer.getBufferedPageCount()).isEqualTo(2));
        List<SettableFuture<Void>> credits = ImmutableList.of(SettableFuture.create(), SettableFuture.create());
        AtomicBoolean delivered = new AtomicBoolean();
        var output = new EndpointFactory<Sink>(1, SOURCE_ID, "output", context -> new Sink()
        {
            @Override
            public void awaitCapacity(Runnable beforeWait)
            {
                context.await(delivered.get() ? credits.get(1) : credits.get(0), OUTPUT);
            }

            @Override
            public boolean emit(Batch input)
            {
                awaitCapacity(() -> {});
                assertPageEquals(TYPES, input.stablePage(), pages.get(delivered.getAndSet(true) ? 1 : 0));
                return true;
            }
        });
        var reader = TestingExchangeDriver.submit(scheduler, pipeline.addDriverContext(), factory, output, output::close);
        reader.assertBlocked(OUTPUT);
        assertThat(buffer.getBufferedPageCount()).isEqualTo(2);
        assertThat(reader.driver().getMemoryUsage()).isZero();
        credits.get(0).set(null);
        assertEventually(() -> assertThat(delivered).isTrue());
        reader.assertBlocked(OUTPUT);
        assertThat(buffer.getBufferedPageCount()).isOne();
        assertThat(reader.driver().getMemoryUsage()).isEqualTo(decoder.getRetainedSizeInBytes());
        credits.get(1).set(null);
        reader.awaitSuccess();
        factory.close();
        assertReleased();
    }

    @Test
    public void testDeliveredRowsFlushBeforeWait()
            throws Exception
    {
        // The reader charges the decoded page only while the consumer holds it, and
        // makes the delivered rows visible before it waits for the next page.
        Page page = createSequencePage(TYPES, 10, 42);
        var decoder = SERDE.createDeserializer(Optional.empty());
        decoder.deserialize(SERDE.createSerializer(Optional.empty()).serialize(page));
        upstream.getUnchecked(FIRST).addPage(page, false);
        exchange.addSplit(split(FIRST));
        assertEventually(() -> assertThat(buffer.getBufferedPageCount()).isOne());

        List<String> events = new ArrayList<>();
        var output = new EndpointFactory<Sink>(1, SOURCE_ID, "output", context -> new Sink()
        {
            @Override
            public boolean emit(Batch input)
            {
                events.add("emit " + input.positionCount());
                return true;
            }

            @Override
            public void flush()
            {
                events.add("flush " + context.driverContext().getMemoryUsage());
            }
        });
        var reader = TestingExchangeDriver.submit(scheduler, pipeline.addDriverContext(), factory, output, output::close);
        reader.assertBlocked(SOURCE);
        assertThat(events).containsExactly("emit 10", "flush " + decoder.getRetainedSizeInBytes());
        factory.close();
        exchange.noMoreSplits();
        upstream.getUnchecked(FIRST).addPages(ImmutableList.of(), true);
        reader.awaitSuccess();
        assertReleased();
    }

    @Test
    public void testCancelledWaiterCannotConsumeOnlyPageNotification()
            throws Exception
    {
        exchange.addSplit(split(FIRST));
        var first = read(_ -> true);
        first.assertBlocked(SOURCE);
        Page page = createSequencePage(TYPES, 10, 42);
        var second = read(received -> {
            assertPageEquals(TYPES, received.stablePage(), page);
            return false;
        });
        second.assertBlocked(SOURCE);
        factory.close();
        first.owner().get(10, SECONDS).cancel();
        assertThatThrownBy(() -> first.done().get(10, SECONDS)).hasCauseInstanceOf(CancellationException.class);
        assertThat(task.getAbandonedRemoteSources()).isEmpty();

        // Keep the task open. Neither EOF nor a second page can wake the reader.
        upstream.getUnchecked(FIRST).addPage(page, false);
        second.awaitSuccess();
        assertThat(second.driver().getOperatorStats().getFirst().getOutputPositions()).isEqualTo(10);
        assertThat(task.getAbandonedRemoteSources()).containsExactly(SOURCE_ID);
        exchange.addSplit(split(SECOND));
        exchange.noMoreSplits();
        assertReleased();
    }

    @Test
    public void testFailureIsNotEndOfInput()
            throws Exception
    {
        exchange.addSplit(split(FIRST));
        var reader = read(_ -> true);
        reader.assertBlocked(SOURCE);
        factory.close();
        exchange.noMoreSplits();
        var failure = new IllegalStateException("failed upstream");
        buffer.taskFailed(FIRST, failure);
        assertThatThrownBy(() -> reader.done().get(10, SECONDS)).cause().isSameAs(failure);
        assertReleased();
    }

    @Test
    public void testFailedSpooledReadKeepsErrorCode()
    {
        // Like the filesystem exchange, the source fails its wakeup with the raw
        // storage error, and only its next read throws the classified error.
        CompletableFuture<Void> storageRead = new CompletableFuture<>();
        TrinoException dataGone = new TrinoException(EXCHANGE_DATA_UNRECOVERABLE, "Exchange source data is gone");
        loadExchangeManager(new ExchangeSource()
        {
            @Override
            public void addSourceHandles(List<ExchangeSourceHandle> handles) {}

            @Override
            public void noMoreSourceHandles() {}

            @Override
            public void setOutputSelector(ExchangeSourceOutputSelector selector) {}

            @Override
            public CompletableFuture<Void> isBlocked()
            {
                return storageRead;
            }

            @Override
            public boolean isFinished()
            {
                return false;
            }

            @Override
            public Slice read()
            {
                if (storageRead.isDone()) {
                    throw dataGone;
                }
                return null;
            }

            @Override
            public long getMemoryUsage()
            {
                return 0;
            }

            @Override
            public void close() {}
        });
        exchange.addSplit(new Split(REMOTE_CATALOG_HANDLE, new RemoteSplit(new SpoolingExchangeInput(ImmutableList.of(), Optional.empty()))));
        var reader = read(_ -> true);
        reader.assertBlocked(SOURCE);
        storageRead.completeExceptionally(new UncheckedIOException(new NoSuchFileException("spooled-file")));
        reader.assertFailedWith(dataGone);
    }

    @Test
    public void testEmptyInputWakesBoundReader()
            throws Exception
    {
        var reader = read(_ -> {
            throw new AssertionError("Unexpected page");
        });
        reader.assertBlocked(SOURCE);
        factory.close();
        exchange.noMoreSplits();
        reader.awaitSuccess();
        assertThat(task.getAbandonedRemoteSources()).isEmpty();
        assertReleased();
    }

    @Test
    public void testAbandonBeforeBinding()
    {
        upstream.getUnchecked(FIRST).addPage(createSequencePage(TYPES, 10, 0), true);
        exchange.addSplit(split(FIRST));
        assertEventually(() -> assertThat(task.getMemoryReservation().toBytes()).isPositive());
        factory.close();
        assertThat(task.getAbandonedRemoteSources()).containsExactly(SOURCE_ID);
        assertReleased();
    }

    @Test
    public void testEvacuationPauseHoldsBufferedPagesChargedUntilBudgetGrows()
            throws Exception
    {
        Page page = createSequencePage(TYPES, 25, 0);
        upstream.getUnchecked(FIRST).addPage(page, true);
        exchange.addSplit(split(FIRST));
        exchange.noMoreSplits();
        assertEventually(() -> assertThat(buffer.getBufferedPageCount()).isOne());

        AtomicBoolean paused = new AtomicBoolean(true);
        SettableFuture<Void> allowed = SettableFuture.create();
        SpillRuntime spillRuntime = new SpillRuntime()
        {
            @Override
            public boolean isPaused()
            {
                return paused.get();
            }

            @Override
            public ListenableFuture<Void> whenAllowedToGrow()
            {
                return allowed;
            }
        };

        DriverContext driver = pipeline.addDriverContext();
        AtomicReference<BlockedReason> blockedReason = new AtomicReference<>();
        List<Page> received = new ArrayList<>();
        EndpointFactory<Sink> output = new EndpointFactory<>(1, SOURCE_ID, "output", _ -> TestingBatches.collectPages(received));

        ListenableFuture<Void> done = scheduler.submit(scheduler.createGroup("evacuate-reader"), 0, slot -> {
            try (var control = new DriverScheduler(driver, slot, reason -> {
                blockedReason.set(reason);
                return () -> blockedReason.set(null);
            }, _ -> {})) {
                Driver.run(driver, control, factory, ImmutableList.of(), output, Optional.empty(), () -> {
                    factory.close();
                    output.close();
                }, _ -> {}, spillRuntime);
            }
        });

        assertEventually(() -> assertThat(blockedReason.get()).isEqualTo(MEMORY));
        // Buffered page stays charged and untouched until budget grows.
        assertThat(buffer.getBufferedPageCount()).isOne();
        assertThat(task.getMemoryReservation().toBytes()).isEqualTo(buffer.getRetainedSizeInBytes()).isPositive();
        assertThat(received).isEmpty();

        paused.set(false);
        allowed.set(null);
        done.get(10, SECONDS);
        assertPagesEqual(TYPES, received, ImmutableList.of(page));
        assertReleased();
    }

    private void assertReleased()
    {
        assertThat(buffer.getBufferedPageCount()).isZero();
        assertThat(task.getMemoryReservation().toBytes()).isZero();
        assertThat(task.getQueryContext().getMemoryPool().getReservedBytes()).isZero();
    }

    private TestingExchangeDriver read(Sink sink)
    {
        EndpointFactory<Sink> output = new EndpointFactory<>(1, SOURCE_ID, "output", _ -> sink);
        return TestingExchangeDriver.submit(scheduler, pipeline.addDriverContext(), factory, output, output::close);
    }

    private void loadExchangeManager(ExchangeSource source)
    {
        exchangeManagers.addExchangeManagerFactory(new ExchangeManagerFactory()
        {
            @Override
            public String getName()
            {
                return "testing";
            }

            @Override
            public ExchangeManager create(Map<String, String> config, ExchangeManagerContext context)
            {
                return new ExchangeManager()
                {
                    @Override
                    public Exchange createExchange(ExchangeContext exchangeContext, int outputPartitionCount, boolean preserveOrderWithinPartition)
                    {
                        throw new UnsupportedOperationException();
                    }

                    @Override
                    public ExchangeSink createSink(ExchangeSinkInstanceHandle handle)
                    {
                        throw new UnsupportedOperationException();
                    }

                    @Override
                    public ExchangeSource createSource()
                    {
                        return source;
                    }

                    @Override
                    public boolean supportsConcurrentReadAndWrite()
                    {
                        return false;
                    }
                };
            }
        });
        exchangeManagers.loadExchangeManager("testing", ImmutableMap.of());
    }

    private static Split split(TaskId id)
    {
        return new Split(REMOTE_CATALOG_HANDLE, new RemoteSplit(new DirectExchangeInput(id, "http://localhost/" + id, "node-instance")));
    }
}
