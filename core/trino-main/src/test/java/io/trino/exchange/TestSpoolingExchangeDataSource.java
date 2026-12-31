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
package io.trino.exchange;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.airlift.configuration.secrets.SecretsResolver;
import io.airlift.slice.Slice;
import io.airlift.tracing.Tracing;
import io.airlift.units.Duration;
import io.opentelemetry.api.OpenTelemetry;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.metadata.Split;
import io.trino.operator.ExchangeOperator.ExchangeOperatorFactory;
import io.trino.operator.OperatorStats;
import io.trino.operator.PipelineContext;
import io.trino.operator.RetryPolicy;
import io.trino.operator.SourceOperator;
import io.trino.plugin.base.metrics.LongCount;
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
import io.trino.spi.metrics.Metrics;
import io.trino.split.RemoteSplit;
import io.trino.sql.planner.plan.PlanNodeId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongSupplier;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.Iterables.getOnlyElement;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static com.google.common.util.concurrent.Uninterruptibles.awaitUninterruptibly;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.execution.buffer.TestingPagesSerdes.createTestingPagesSerdeFactory;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.operator.ExchangeOperator.REMOTE_CATALOG_HANDLE;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.testing.TestingTaskContext.createTaskContext;
import static io.trino.testing.assertions.Assert.assertEventually;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;

public class TestSpoolingExchangeDataSource
{
    private static final Slice PAGE = utf8Slice("page");
    private static final Metrics METRICS = new Metrics(ImmutableMap.of("filesTotal", new LongCount(1)));

    @Test
    public void testPollPageUpdatesMemoryUsage()
    {
        LocalMemoryContext memoryContext = newSimpleAggregatedMemoryContext().newLocalMemoryContext("test");
        SpoolingExchangeDataSource dataSource = new SpoolingExchangeDataSource(new TestingExchangeSource(PAGE, () -> 123, () -> {}), memoryContext);

        assertThat(dataSource.pollPage()).isEqualTo(PAGE);
        assertThat(memoryContext.getBytes()).isEqualTo(123);

        dataSource.close();
        assertThat(memoryContext.getBytes()).isEqualTo(0);
    }

    @Test
    public void testMetricsKeptAfterClose()
    {
        TestingExchangeSource exchangeSource = new TestingExchangeSource(PAGE, () -> 123, () -> {});
        SpoolingExchangeDataSource dataSource = new SpoolingExchangeDataSource(exchangeSource, newSimpleAggregatedMemoryContext().newLocalMemoryContext("test"));

        dataSource.close();
        assertThat(exchangeSource.closed).isTrue();
        assertThat(dataSource.getMetrics()).contains(METRICS);
    }

    @Test
    public void testCloseDuringPollPage()
    {
        AggregatedMemoryContext operatorMemoryContext = newSimpleAggregatedMemoryContext().newAggregatedMemoryContext();
        LocalMemoryContext memoryContext = operatorMemoryContext.newLocalMemoryContext("test");
        AtomicReference<SpoolingExchangeDataSource> dataSource = new AtomicReference<>();
        // Simulate another driver closing the shared data source and destroying the memory context
        // of the operator owning it while pollPage is reading from the exchange source
        TestingExchangeSource exchangeSource = new TestingExchangeSource(PAGE, () -> 123, () -> {
            dataSource.get().close();
            operatorMemoryContext.close();
        });
        dataSource.set(new SpoolingExchangeDataSource(exchangeSource, memoryContext));

        assertThat(dataSource.get().pollPage()).isEqualTo(PAGE);
        assertThat(memoryContext.getBytes()).isEqualTo(0);
    }

    @Test
    @Timeout(10)
    public void testMemoryUsageMatchesSourceAfterDelayedPoll()
            throws Exception
    {
        LocalMemoryContext memoryContext = newSimpleAggregatedMemoryContext().newLocalMemoryContext("test");
        AtomicLong bufferedBytes = new AtomicLong(200);
        AtomicBoolean holdFirstUsage = new AtomicBoolean(true);
        CountDownLatch usageHeld = new CountDownLatch(1);
        CountDownLatch usageReleased = new CountDownLatch(1);
        // Every read frees buffered memory, and the first poll is delayed after it reads the memory usage
        TestingExchangeSource exchangeSource = new TestingExchangeSource(
                PAGE,
                () -> {
                    long usage = bufferedBytes.get();
                    if (holdFirstUsage.compareAndSet(true, false)) {
                        usageHeld.countDown();
                        awaitUninterruptibly(usageReleased);
                    }
                    return usage;
                },
                () -> bufferedBytes.addAndGet(-100));
        SpoolingExchangeDataSource dataSource = new SpoolingExchangeDataSource(exchangeSource, memoryContext);

        FutureTask<Slice> delayedPoll = new FutureTask<>(dataSource::pollPage);
        FutureTask<Slice> secondPoll = new FutureTask<>(dataSource::pollPage);
        try {
            startDaemonThread(delayedPoll, "test-delayed-reader");
            usageHeld.await();

            // Another driver reads the rest and charges the now empty source, unless it has to wait for the delayed poll
            Thread secondReader = startDaemonThread(secondPoll, "test-second-reader");
            assertEventually(new Duration(5, SECONDS), () -> assertThat(secondPoll.isDone() || secondReader.getState() == Thread.State.BLOCKED)
                    .describedAs("second reader is done or blocked")
                    .isTrue());
        }
        finally {
            usageReleased.countDown();
        }

        assertThat(delayedPoll.get(10, SECONDS)).isEqualTo(PAGE);
        assertThat(secondPoll.get(10, SECONDS)).isEqualTo(PAGE);
        assertThat(memoryContext.getBytes()).isEqualTo(0);
    }

    @Test
    public void testExchangeOperatorReportsMetricsWhileRunning()
    {
        ExchangeManagerRegistry exchangeManagerRegistry = new ExchangeManagerRegistry(OpenTelemetry.noop(), Tracing.noopTracer(), new SecretsResolver(ImmutableMap.of()), new ExchangeManagerConfig());
        exchangeManagerRegistry.addExchangeManagerFactory(new ExchangeManagerFactory()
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
                    public Exchange createExchange(ExchangeContext context, int outputPartitionCount, boolean preserveOrderWithinPartition)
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
                        return new TestingExchangeSource(PAGE, () -> 123, () -> {});
                    }

                    @Override
                    public boolean supportsConcurrentReadAndWrite()
                    {
                        return false;
                    }
                };
            }
        });
        exchangeManagerRegistry.loadExchangeManager("testing", ImmutableMap.of());
        ExchangeOperatorFactory operatorFactory = new ExchangeOperatorFactory(
                0,
                new PlanNodeId("test"),
                (_, _, _, _, _, _) -> {
                    throw new UnsupportedOperationException();
                },
                createTestingPagesSerdeFactory(),
                RetryPolicy.TASK,
                exchangeManagerRegistry,
                ImmutableList.of(VARCHAR),
                ImmutableList.of());

        try (ScheduledExecutorService scheduledExecutor = newSingleThreadScheduledExecutor()) {
            PipelineContext pipelineContext = createTaskContext(directExecutor(), scheduledExecutor, TEST_SESSION).addPipelineContext(0, true, true, false);
            SourceOperator operator = operatorFactory.createOperator(pipelineContext.addDriverContext());
            operator.addSplit(new Split(REMOTE_CATALOG_HANDLE, new RemoteSplit(new SpoolingExchangeInput(ImmutableList.of(), Optional.empty()))));

            OperatorStats summary = getOnlyElement(pipelineContext.getPipelineStats().getOperatorSummaries());
            assertThat(summary.getPipelineMetrics()).isEqualTo(METRICS);
        }
    }

    private static Thread startDaemonThread(Runnable task, String name)
    {
        Thread thread = new Thread(task, name);
        thread.setDaemon(true);
        thread.start();
        return thread;
    }

    private static class TestingExchangeSource
            implements ExchangeSource
    {
        private final Slice data;
        private final LongSupplier memoryUsage;
        private final Runnable onRead;
        private boolean closed;

        public TestingExchangeSource(Slice data, LongSupplier memoryUsage, Runnable onRead)
        {
            this.data = requireNonNull(data, "data is null");
            this.memoryUsage = requireNonNull(memoryUsage, "memoryUsage is null");
            this.onRead = requireNonNull(onRead, "onRead is null");
        }

        @Override
        public void addSourceHandles(List<ExchangeSourceHandle> handles) {}

        @Override
        public void noMoreSourceHandles() {}

        @Override
        public void setOutputSelector(ExchangeSourceOutputSelector selector) {}

        @Override
        public CompletableFuture<Void> isBlocked()
        {
            return NOT_BLOCKED;
        }

        @Override
        public boolean isFinished()
        {
            return false;
        }

        @Override
        public Slice read()
        {
            onRead.run();
            return data;
        }

        @Override
        public long getMemoryUsage()
        {
            return memoryUsage.getAsLong();
        }

        @Override
        public Optional<Metrics> getMetrics()
        {
            checkState(!closed, "metrics read after close");
            return Optional.of(METRICS);
        }

        @Override
        public void close()
        {
            closed = true;
        }
    }
}
