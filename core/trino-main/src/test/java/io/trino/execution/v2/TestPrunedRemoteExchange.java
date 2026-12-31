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
import io.trino.execution.StageId;
import io.trino.execution.TaskFailureListener;
import io.trino.execution.TaskId;
import io.trino.execution.buffer.PagesSerdeFactory;
import io.trino.execution.executor.scheduler.FairScheduler;
import io.trino.metadata.Split;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.DirectExchangeClient;
import io.trino.operator.DirectExchangeClientSupplier;
import io.trino.operator.FlatHashStrategyCompiler;
import io.trino.operator.NullSafeHashCompiler;
import io.trino.operator.PipelineContext;
import io.trino.operator.StreamingDirectExchangeBuffer;
import io.trino.operator.TaskContext;
import io.trino.operator.TestingExchangeHttpClientHandler;
import io.trino.operator.TestingTaskBuffer;
import io.trino.operator.aggregation.TestingAggregationFunction;
import io.trino.operator.join.JoinType;
import io.trino.spi.Page;
import io.trino.spi.TrinoException;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.split.RemoteSplit;
import io.trino.sql.gen.OrderingCompiler;
import io.trino.sql.planner.plan.PlanNodeId;
import jakarta.annotation.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;
import java.util.OptionalInt;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;

import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.concurrent.MoreFutures.getDone;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.SequencePageBuilder.createSequencePage;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.cache.SafeCaches.buildNonEvictableCacheWithWeakInvalidateAll;
import static io.trino.execution.SplitRunner.BlockedReason.SOURCE;
import static io.trino.execution.buffer.CompressionCodec.LZ4;
import static io.trino.execution.buffer.TestingPagesSerdes.createTestingPagesSerdeFactory;
import static io.trino.execution.v2.TestingHashJoins.hashJoin;
import static io.trino.execution.v2.TestingHashJoins.probeFactory;
import static io.trino.execution.v2.V2DriverHarness.v2TaskContext;
import static io.trino.operator.ExchangeOperator.REMOTE_CATALOG_HANDLE;
import static io.trino.operator.PageAssertions.assertPagesEqual;
import static io.trino.operator.RetryPolicy.NONE;
import static io.trino.operator.join.JoinType.INNER;
import static io.trino.operator.join.JoinType.PROBE_OUTER;
import static io.trino.spi.StandardErrorCode.REMOTE_TASK_FAILED;
import static io.trino.spi.connector.SortOrder.ASC_NULLS_LAST;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.planner.plan.AggregationNode.Step.SINGLE;
import static io.trino.testing.assertions.Assert.assertEventually;
import static java.util.concurrent.Executors.newFixedThreadPool;
import static java.util.concurrent.Executors.newScheduledThreadPool;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_METHOD;

@TestInstance(PER_METHOD)
@Timeout(30)
final class TestPrunedRemoteExchange
{
    private static final PlanNodeId ID = new PlanNodeId("remote");
    private static final TaskId FIRST = new TaskId(new StageId("query", 1), 0, 0);
    private static final TaskId SECOND = new TaskId(new StageId("query", 1), 1, 0);
    private static final List<Type> TYPES = ImmutableList.of(BIGINT);
    private static final PagesSerdeFactory SERDE = createTestingPagesSerdeFactory(LZ4);
    private static final FlatHashStrategyCompiler HASH = new FlatHashStrategyCompiler(new TypeOperators(), new NullSafeHashCompiler(new TypeOperators()));
    private static final TestingAggregationFunction COUNT = new TestingFunctionResolution().getAggregateFunction("count", ImmutableList.of());

    private final ExecutorService httpExecutor = newFixedThreadPool(2, daemonThreadsNamed("test-pruned-http-%s"));
    private final ScheduledExecutorService executor = newScheduledThreadPool(2, daemonThreadsNamed("test-pruned-exchange-%s"));
    private final FairScheduler scheduler = FairScheduler.newInstance(1);
    private final TaskContext task = v2TaskContext(directExecutor(), executor, TEST_SESSION);
    private final PipelineContext pipeline = task.addPipelineContext(0, true, true, false);
    private final LoadingCache<TaskId, TestingTaskBuffer> upstream = buildNonEvictableCacheWithWeakInvalidateAll(
            CacheBuilder.newBuilder(), CacheLoader.from(TestingTaskBuffer::new));
    private final TestingHttpClient http = new TestingHttpClient(new TestingExchangeHttpClientHandler(upstream, SERDE), httpExecutor);
    private final HashJoin join = hashJoin(HASH, 1, TYPES, 0, ImmutableList.of());
    private final List<String> events = new ArrayList<>();
    private final Queue<Runnable> notifications = new ConcurrentLinkedQueue<>();
    private final List<Buffer> buffers = new ArrayList<>();
    private final IllegalStateException failure = new IllegalStateException("stored upstream failure");
    private EndpointFactory<Source> factory;

    private final DirectExchangeClientSupplier clients = (_, _, _, memory, listener, retry) -> {
        assertThat(retry).isEqualTo(NONE);
        var stream = new Buffer(notifications, listener);
        buffers.add(stream);
        return new DirectExchangeClient(
                "localhost",
                DataIntegrityVerification.ABORT,
                stream,
                DataSize.of(1, MEGABYTE),
                DataSize.of(2, MEGABYTE),
                3,
                new Duration(10, SECONDS),
                false,
                http,
                executor,
                memory,
                executor,
                listener)
        {
            @Override
            public void close()
            {
                stream.beforeClose.run();
                super.close();
                if (stream.closeFailure != null) {
                    throw stream.closeFailure;
                }
            }
        };
    };

    @AfterEach
    void tearDown()
    {
        if (factory != null) {
            factory.close();
        }
        join.noMoreProbes();
        scheduler.close();
        httpExecutor.close();
        http.close();
        executor.close();
    }

    private enum Wake
    {
        DELIVERED,
        DELAYED,
        LEFT_CONTROL,
    }

    @ParameterizedTest
    @EnumSource(Wake.class)
    void testStoredFailureWhileBlocked(Wake wake)
            throws Exception
    {
        open(false);
        Buffer buffer = buffers.getFirst();
        var reader = probe(wake == Wake.LEFT_CONTROL ? PROBE_OUTER : INNER);
        reader.assertBlocked(SOURCE);
        assertThat(buffer.polls).isOne();
        buffer.taskFailed(FIRST, failure);
        assertThat(buffer.isFailed()).isTrue();
        assertThat(notifications).hasSize(1);
        assertThat(buffer.waiter.isDone()).isFalse();
        if (wake != Wake.DELAYED) {
            // Deliver the successful wake in the build's only slot. The probe cannot
            // resume until both the wake and the empty build are visible.
            join.localBuildReady().addListener(notifications.remove(), directExecutor());
        }
        buildEmpty();
        assertFailed(reader);
        if (wake == Wake.DELAYED) {
            assertThat(buffer.waiter.isDone()).isFalse();
            notifications.remove().run();
        }
        assertThat(getDone(buffer.waiter)).isNull();
        assertThat(buffer.polls).isEqualTo(wake == Wake.LEFT_CONTROL ? 2 : 1);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testStoredFailureBeforeBinding(boolean ordered)
            throws Exception
    {
        open(ordered);
        // On ordered input, the first head is still missing and the second client
        // has failed. No task listener or read is needed to see the stored cause.
        buffers.getLast().taskFailed(ordered ? SECOND : FIRST, failure);
        buildEmpty();
        assertFailed(probe(INNER));
        assertThat(buffers).allSatisfy(buffer -> assertThat(buffer.polls).isZero());
    }

    @Test
    void testOrderedListenerBeforeBinding()
            throws Exception
    {
        open(true);
        buffers.getLast().listener.onTaskFailed(SECOND, failure);
        buildEmpty();
        assertFailed(probe(INNER));
        assertThat(buffers).allSatisfy(buffer -> assertThat(buffer.polls).isZero());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testFailureBetweenCheckAndClientClose(boolean ordered)
            throws Exception
    {
        open(ordered);
        Buffer buffer = buffers.getFirst();
        buffer.beforeClose = () -> buffer.taskFailed(FIRST, failure);
        buildEmpty();
        assertFailed(probe(INNER));
        assertThat(buffer.isFailed()).isTrue();
        assertThat(buffers).allSatisfy(input -> assertThat(input.polls).isZero());
    }

    @Test
    void testStoredFailureRetainsCleanupFailure()
            throws Exception
    {
        open(false);
        Buffer buffer = buffers.getFirst();
        buffer.taskFailed(FIRST, failure);
        buffer.closeFailure = new IllegalStateException("client cleanup");
        buildEmpty();
        assertFailed(probe(INNER));
        assertThat(failure.getSuppressed()).containsExactly(buffer.closeFailure);
        assertThat(buffer.polls).isZero();
    }

    @Test
    void testCoordinatorOwnsRemoteTaskFailure()
            throws Exception
    {
        open(true);
        var upstreamFailure = new TrinoException(REMOTE_TASK_FAILED, "reported by coordinator");
        Buffer buffer = buffers.getLast();
        buffer.taskFailed(SECOND, upstreamFailure);
        buffer.listener.onTaskFailed(SECOND, upstreamFailure);
        assertThat(buffer.isFailed()).isFalse();
        buildEmpty();
        probe(INNER).awaitSuccess();
        assertThat(events).containsExactly("count=0", "finish", "close");
        assertThat(buffers).allSatisfy(input -> assertThat(input.polls).isZero());
        assertReleased();
    }

    @Test
    void testSharedPageSurvivesPruning()
            throws Exception
    {
        open(false);
        Buffer buffer = buffers.getFirst();
        List<Page> pages = new ArrayList<>();
        var output = new EndpointFactory<Sink>(1, ID, "peer", _ -> batch -> {
            pages.add(batch.stablePage());
            return false;
        });
        var peer = TestingExchangeDriver.submit(scheduler, pipeline.addDriverContext(), factory, output, output::close);
        peer.assertBlocked(SOURCE);
        var reader = probe(INNER);
        reader.assertBlocked(SOURCE);
        assertThat(buffer.polls).isEqualTo(2);

        Page expected = createSequencePage(TYPES, 10, 42);
        upstream.getUnchecked(FIRST).addPage(expected, false);
        assertEventually(() -> {
            assertThat(notifications).hasSize(1);
            assertThat(task.getMemoryReservation().toBytes()).isEqualTo(buffer.getRetainedSizeInBytes()).isPositive();
        });
        buildEmpty();
        reader.awaitSuccess();
        assertThat(events).containsExactly("count=0", "finish", "close");
        assertThat(peer.done().isDone()).isFalse();
        assertThat(buffer.closes).isZero();
        assertThat(buffer.polls).isEqualTo(2);
        assertThat(buffer.getBufferedPageCount()).isOne();
        assertThat(task.getMemoryReservation().toBytes()).isEqualTo(buffer.getRetainedSizeInBytes()).isPositive();

        notifications.remove().run();
        peer.awaitSuccess();
        assertPagesEqual(TYPES, pages, ImmutableList.of(expected));
        assertThat(buffer.polls).isEqualTo(3);
        assertReleased();
    }

    private void open(boolean ordered)
    {
        RemoteSplitReceiver receiver;
        if (ordered) {
            var exchange = new RemoteMergeExchange(
                    task,
                    ID,
                    clients,
                    SERDE,
                    TYPES,
                    new OrderingCompiler(new TypeOperators()).compilePageWithPositionComparator(TYPES, ImmutableList.of(0), ImmutableList.of(ASC_NULLS_LAST)));
            factory = exchange.source(0);
            receiver = exchange;
        }
        else {
            var exchange = new RemoteExchange(
                    task,
                    ID,
                    clients,
                    SERDE,
                    NONE,
                    new ExchangeManagerRegistry(OpenTelemetry.noop(), Tracing.noopTracer(), new SecretsResolver(ImmutableMap.of()), new ExchangeManagerConfig()),
                    TYPES);
            factory = exchange.source(0);
            receiver = exchange;
        }
        receiver.addSplit(split(FIRST));
        if (ordered) {
            receiver.addSplit(split(SECOND));
        }
        receiver.noMoreSplits();
    }

    private static Split split(TaskId id)
    {
        return new Split(REMOTE_CATALOG_HANDLE, new RemoteSplit(new DirectExchangeInput(id, "http://localhost/" + id, "node-instance")));
    }

    private void buildEmpty()
            throws Exception
    {
        var source = ValuesSource.createOperatorFactory(0, ID, ImmutableList.of());
        var build = join.buildFactory(1, ID);
        var driver = task.addPipelineContext(1, true, false, false).addDriverContext();
        TestingExchangeDriver.submit(scheduler, driver, source, build, () -> {
            source.close();
            build.close();
        }).awaitSuccess();
        assertThat(getDone(join.localBuildReady())).isNull();
        assertThat(join.isLookupEmpty()).isTrue();
    }

    private TestingExchangeDriver probe(JoinType type)
    {
        var probe = probeFactory(join, 1, ID, type, ImmutableList.of(0), ImmutableList.of(0));
        var count = GlobalAggregationOperator.createOperatorFactory(2, ID, ImmutableList.of(
                COUNT.createAggregatorFactory(SINGLE, ImmutableList.of(), OptionalInt.empty())), false);
        var output = new EndpointFactory<Sink>(3, ID, "result", _ -> new Sink()
        {
            @Override
            public boolean emit(Batch batch)
            {
                assertThat(batch.positionCount()).isOne();
                events.add("count=" + BIGINT.getLong(batch.block(0), 0));
                return true;
            }

            @Override
            public void finish()
            {
                events.add("finish");
            }

            @Override
            public void close()
            {
                events.add("close");
            }
        });
        return TestingExchangeDriver.submit(scheduler, pipeline.addDriverContext(), factory, ImmutableList.of(probe, count), output, () -> {
            factory.close();
            output.close();
            join.noMoreProbes();
        });
    }

    private void assertFailed(TestingExchangeDriver reader)
    {
        assertThatThrownBy(() -> reader.done().get(10, SECONDS)).cause().isSameAs(failure);
        assertThat(events).containsExactly("close");
        assertThat(reader.blocked().get()).isNull();
        assertThat(reader.driver().isFullyBlocked()).isFalse();
        assertThat(reader.driver().getMemoryUsage()).isZero();
        assertReleased();
    }

    private void assertReleased()
    {
        assertThat(buffers).allSatisfy(buffer -> {
            assertThat(buffer.closes).isOne();
            assertThat(buffer.getBufferedPageCount()).isZero();
            assertThat(buffer.getRetainedSizeInBytes()).isZero();
        });
        assertThat(task.getMemoryReservation().toBytes()).isZero();
        assertThat(task.getRevocableMemoryReservation().toBytes()).isZero();
        assertThat(task.getQueryContext().getMemoryPool().getReservedBytes()).isZero();
        assertThat(task.getQueryContext().getMemoryPool().getReservedRevocableBytes()).isZero();
    }

    private static final class Buffer
            extends StreamingDirectExchangeBuffer
    {
        private final TaskFailureListener listener;
        private Runnable beforeClose = () -> {};
        @Nullable
        private RuntimeException closeFailure;
        private volatile ListenableFuture<Void> waiter;
        private volatile int polls;
        private volatile int closes;

        private Buffer(Queue<Runnable> notifications, TaskFailureListener listener)
        {
            super(notifications::add, DataSize.of(1, MEGABYTE));
            this.listener = listener;
        }

        @Override
        public synchronized ListenableFuture<Void> isBlocked()
        {
            waiter = super.isBlocked();
            return waiter;
        }

        @Override
        public synchronized Slice pollPage()
        {
            polls++;
            return super.pollPage();
        }

        @Override
        public synchronized void close()
        {
            closes++;
            super.close();
        }
    }
}
