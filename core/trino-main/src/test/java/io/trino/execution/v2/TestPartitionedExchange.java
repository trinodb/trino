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

import com.google.common.base.Splitter;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableListMultimap;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import io.airlift.configuration.secrets.SecretsResolver;
import io.airlift.http.client.HeaderName;
import io.airlift.http.client.HttpStatus;
import io.airlift.http.client.Request;
import io.airlift.http.client.Response;
import io.airlift.http.client.testing.TestingHttpClient;
import io.airlift.http.client.testing.TestingResponse;
import io.airlift.tracing.Tracing;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.opentelemetry.api.OpenTelemetry;
import io.trino.FeaturesConfig;
import io.trino.connector.CatalogServiceProvider;
import io.trino.cost.StatsAndCosts;
import io.trino.exchange.DirectExchangeInput;
import io.trino.exchange.ExchangeManagerConfig;
import io.trino.exchange.ExchangeManagerRegistry;
import io.trino.execution.TaskManagerConfig;
import io.trino.execution.buffer.BufferResult;
import io.trino.execution.buffer.OutputBufferStateMachine;
import io.trino.execution.buffer.PagesSerdeFactory;
import io.trino.execution.buffer.PartitionedOutputBuffer;
import io.trino.execution.buffer.PipelinedBufferInfo;
import io.trino.execution.buffer.PipelinedOutputBuffers;
import io.trino.execution.buffer.PipelinedOutputBuffers.OutputBufferId;
import io.trino.execution.executor.scheduler.FairScheduler;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.metadata.Split;
import io.trino.operator.DirectExchangeClient;
import io.trino.operator.NullSafeHashCompiler;
import io.trino.operator.StreamingDirectExchangeBuffer;
import io.trino.operator.TaskContext;
import io.trino.plugin.base.util.Lazy;
import io.trino.server.PagesInputStreamFactory;
import io.trino.spi.Page;
import io.trino.spi.type.TypeOperators;
import io.trino.split.RemoteSplit;
import io.trino.sql.planner.PartitionFunctionProvider;
import io.trino.sql.planner.Partitioning;
import io.trino.sql.planner.PartitioningScheme;
import io.trino.sql.planner.PlanFragment;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.PlanFragmentId;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.ValuesNode;
import io.trino.type.BlockTypeOperators;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.ByteArrayOutputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicInteger;

import static com.google.common.util.concurrent.Futures.immediateFuture;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.concurrent.MoreFutures.getDone;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.http.client.HeaderNames.CONTENT_TYPE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.FeaturesConfig.DataIntegrityVerification.ABORT;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.TrinoMediaTypes.TRINO_PAGES;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.execution.SplitRunner.BlockedReason.OUTPUT;
import static io.trino.execution.SplitRunner.BlockedReason.SOURCE;
import static io.trino.execution.buffer.BufferState.FINISHED;
import static io.trino.execution.buffer.BufferState.NO_MORE_BUFFERS;
import static io.trino.execution.buffer.PipelinedOutputBuffers.BufferType.PARTITIONED;
import static io.trino.execution.buffer.TestingPagesSerdes.createTestingPagesSerdeFactory;
import static io.trino.execution.v2.V2DriverHarness.v2TaskContext;
import static io.trino.metadata.InternalBlockEncodingSerde.TESTING_BLOCK_ENCODING_SERDE;
import static io.trino.operator.ExchangeOperator.REMOTE_CATALOG_HANDLE;
import static io.trino.operator.RetryPolicy.NONE;
import static io.trino.server.InternalHeaders.TRINO_BUFFER_COMPLETE_HEADER;
import static io.trino.server.InternalHeaders.TRINO_MAX_SIZE_HEADER;
import static io.trino.server.InternalHeaders.TRINO_PAGE_NEXT_TOKEN_HEADER;
import static io.trino.server.InternalHeaders.TRINO_PAGE_TOKEN_HEADER;
import static io.trino.server.InternalHeaders.TRINO_TASK_FAILED_HEADER;
import static io.trino.server.InternalHeaders.TRINO_TASK_INSTANCE_ID_HEADER;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_HASH_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.SINGLE_DISTRIBUTION;
import static io.trino.testing.assertions.Assert.assertEventually;
import static java.util.concurrent.Executors.newScheduledThreadPool;
import static java.util.concurrent.TimeUnit.SECONDS;
import static java.util.function.Function.identity;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_METHOD;

@TestInstance(PER_METHOD)
@Timeout(30)
public class TestPartitionedExchange
{
    private enum Outcome
    {
        DRAIN,
        STOP_SLOW_READER,
        CANCEL,
    }

    private static final Duration TIMEOUT = new Duration(10, SECONDS);
    private static final DataSize ONE_BYTE = DataSize.ofBytes(1);
    private static final OutputBufferId SLOW = new OutputBufferId(0);
    private static final OutputBufferId FAST = new OutputBufferId(1);
    private static final PagesSerdeFactory SERDE = createTestingPagesSerdeFactory();
    private static final PagesInputStreamFactory PAGES = new PagesInputStreamFactory(new FeaturesConfig().setExchangeDataIntegrityVerification(ABORT));

    // At most two long-poll GETs can be outstanding. Leave threads for acknowledgements and callbacks.
    private final ScheduledExecutorService executor = newScheduledThreadPool(4, daemonThreadsNamed("test-partitioned-exchange-%s"));
    private final FairScheduler scheduler = FairScheduler.newInstance(1);
    private final TaskContext producer = v2TaskContext(directExecutor(), executor, TEST_SESSION);
    private final LocalMemoryContext queued = producer.aggregateUserMemoryContext().newLocalMemoryContext("output");
    private final PartitionedOutputBuffer output = new PartitionedOutputBuffer(
            producer.getTaskId().attemptId(),
            new OutputBufferStateMachine(producer.getTaskId(), directExecutor()),
            PipelinedOutputBuffers.createInitial(PARTITIONED).withBuffer(SLOW, 0).withBuffer(FAST, 1).withNoMoreBufferIds(),
            ONE_BYTE,
            Lazy.from(() -> queued),
            directExecutor());
    private final TestingHttpClient http = new TestingHttpClient(this::handle, executor);
    private final AtomicInteger driversCreated = new AtomicInteger();

    @AfterEach
    public void tearDown()
    {
        output.destroy();
        scheduler.close();
        http.close();
        executor.shutdownNow();
    }

    @ParameterizedTest
    @EnumSource(Outcome.class)
    public void testSharedCredit(Outcome outcome)
            throws Exception
    {
        var gate = SettableFuture.<Boolean>create();
        var slow = new Reader(SLOW, gate);
        var fast = new Reader(FAST, immediateFuture(true));
        // Each pair of BIGINT keys hashes to buckets 0 and 1, respectively.
        List<Page> input = ImmutableList.of(
                new Page(createLongsBlock(0, 1)),
                new Page(createLongsBlock(2, 3)),
                new Page(createLongsBlock(6, 4)),
                new Page(createLongsBlock(9, 5)));
        var writer = write(input);

        // The slow reader holds row one in emit and has prefetched row two. Row three
        // alone consumes all shared credit, so even the fast reader must wait for row four.
        slow.driver.assertBlocked(OUTPUT);
        assertEventually(TIMEOUT, () -> {
            // Receiving a page and updating the reservation are separate steps on the HTTP callback.
            assertThat(slow.buffer.getBufferedPageCount()).isOne();
            long held = slow.driver.driver().getMemoryUsage();
            assertThat(held).isPositive();
            assertThat(slow.task.getMemoryReservation().toBytes()).isEqualTo(held + slow.buffer.getRetainedSizeInBytes());
            assertThat(fast.rows).containsExactly(1L, 3L, 4L);
            assertThat(partition(FAST).pagesSent()).isEqualTo(3);
            assertThat(partition(FAST).bufferedBytes()).isZero();
            assertThat(queued.getBytes()).isEqualTo(partition(SLOW).bufferedBytes()).isGreaterThan(1);
        });
        fast.driver.assertBlocked(SOURCE);
        writer.assertBlocked(OUTPUT);
        assertThat(driversCreated.get()).isEqualTo(3);
        assertThat(slow.rows).containsExactly(0L);
        assertThat(fast.buffer.getBufferedPageCount()).isZero();
        assertThat(partition(SLOW).pagesSent()).isEqualTo(2);
        assertThat(partition(SLOW).bufferedPages()).isOne();
        assertThat(writer.driver().getMemoryUsage()).isEqualTo(input.getLast().getRetainedSizeInBytes());
        assertThat(writer.driver().getOperatorStats().getLast().getOutputPositions()).isEqualTo(6);
        var credit = output.isFull();
        assertThat(credit.isDone()).isFalse();

        if (outcome == Outcome.CANCEL) {
            long outstanding = queued.getBytes();
            cancel(writer);
            cancel(fast.driver);
            // Neither canceling the writer nor deleting the peer's results releases the slow reader's page.
            assertEventually(TIMEOUT, () -> assertThat(partition(FAST).finished()).isTrue());
            assertThat(producer.getMemoryReservation().toBytes()).isEqualTo(outstanding);
            assertThat(credit.isDone()).isFalse();
            cancel(slow.driver);
            assertThat(gate.set(true)).isTrue();
            assertThat(fast.rows).containsExactly(1L, 3L, 4L);
        }
        else {
            gate.set(outcome == Outcome.DRAIN);
            // Only consumption or DELETE can wake the writer. Announcing EOF would also
            // release credit and mask a lost wakeup.
            writer.awaitSuccess();
            assertEventually(TIMEOUT, () -> assertThat(fast.rows).containsExactly(1L, 3L, 4L, 5L));
            fast.driver.assertBlocked(SOURCE);
            assertThat(output.getState()).isEqualTo(NO_MORE_BUFFERS);
            assertThat(partition(FAST).finished()).isFalse();
            assertThat(partition(SLOW).finished()).isEqualTo(outcome == Outcome.STOP_SLOW_READER);
            assertThat(partition(SLOW).rowsAdded()).isEqualTo(outcome == Outcome.DRAIN ? 4 : 3);
            output.setNoMorePages();
            slow.driver.awaitSuccess();
            fast.driver.awaitSuccess();
            assertThat(fast.rows).containsExactly(1L, 3L, 4L, 5L);
        }

        credit.get(10, SECONDS);
        assertThat(slow.rows).containsExactlyElementsOf(outcome == Outcome.DRAIN ? ImmutableList.of(0L, 2L, 6L, 9L) : ImmutableList.of(0L));
        slow.assertClosed(outcome == Outcome.DRAIN);
        fast.assertClosed(outcome != Outcome.CANCEL);
        assertThat(output.getState()).isEqualTo(FINISHED);
        assertThat(output.getInfo().totalBufferedBytes()).isZero();
        assertReleased(producer);
    }

    private TestingExchangeDriver write(List<Page> input)
    {
        var key = new Symbol(BIGINT, "key");
        var id = new PlanNodeId("values");
        var fragment = new PlanFragment(
                new PlanFragmentId("producer"),
                new ValuesNode(id, ImmutableList.of(key)),
                ImmutableSet.of(key),
                SINGLE_DISTRIBUTION,
                OptionalInt.empty(),
                ImmutableList.of(),
                new PartitioningScheme(Partitioning.create(FIXED_HASH_DISTRIBUTION, ImmutableList.of(key)), ImmutableList.of(key))
                        .withBucketToPartition(Optional.of(new int[] {0, 1})),
                OptionalInt.empty(),
                StatsAndCosts.empty(),
                ImmutableList.of(),
                ImmutableMap.of());
        var types = new TypeOperators();
        var endpoints = new TaskOutputEndpoints(
                new PartitionFunctionProvider(new NullSafeHashCompiler(types), CatalogServiceProvider.fail()),
                new BlockTypeOperators(types),
                TESTING_BLOCK_ENCODING_SERDE,
                new TaskManagerConfig().setMaxPagePartitioningBufferSize(ONE_BYTE));
        return submit(producer, ValuesSource.createOperatorFactory(0, id, input), endpoints.sink(1, producer, fragment, identity(), ImmutableList.of(0), SERDE, output));
    }

    private final class Reader
    {
        private final TaskContext task = v2TaskContext(directExecutor(), executor, TEST_SESSION);
        private final StreamingDirectExchangeBuffer buffer = new StreamingDirectExchangeBuffer(executor, ONE_BYTE);
        private final List<Long> rows = new CopyOnWriteArrayList<>();
        private final List<String> events = new ArrayList<>();
        private final TestingExchangeDriver driver;
        private DirectExchangeClient client;

        private Reader(OutputBufferId destination, ListenableFuture<Boolean> gate)
        {
            var id = new PlanNodeId("remote");
            var exchange = new RemoteExchange(
                    task,
                    id,
                    (_, _, _, memory, failure, _) -> {
                        client = new DirectExchangeClient(
                                "localhost",
                                ABORT,
                                buffer,
                                ONE_BYTE,
                                DataSize.of(1, MEGABYTE),
                                1,
                                TIMEOUT,
                                true,
                                http,
                                executor,
                                memory,
                                executor,
                                failure);
                        return client;
                    },
                    SERDE,
                    NONE,
                    new ExchangeManagerRegistry(OpenTelemetry.noop(), Tracing.noopTracer(), new SecretsResolver(ImmutableMap.of()), new ExchangeManagerConfig()),
                    ImmutableList.of(BIGINT));
            var input = new DirectExchangeInput(producer.getTaskId(), "http://localhost/" + destination, "node");
            exchange.addSplit(new Split(REMOTE_CATALOG_HANDLE, new RemoteSplit(input)));
            exchange.noMoreSplits();
            driver = submit(task, exchange.source(0), new EndpointFactory<>(1, id, "consumer", context -> new Sink()
            {
                @Override
                public boolean emit(Batch batch)
                {
                    assertThat(batch.positionCount()).isOne();
                    rows.add(BIGINT.getLong(batch.block(0), 0));
                    context.await(gate, OUTPUT);
                    return getDone(gate);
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
            }));
        }

        private void assertClosed(boolean drained)
        {
            assertThat(events).containsExactlyElementsOf(drained ? ImmutableList.of("finish", "close") : ImmutableList.of("close"));
            assertThat(driver.driver().getOperatorStats().getFirst().getInternalNetworkInputPositions()).isEqualTo(rows.size());
            // Closing the local buffer is synchronous. The remote DELETE callback can arrive later.
            assertEventually(TIMEOUT, () -> assertThat(client.isFinished()).isTrue());
            assertThat(buffer.getRetainedSizeInBytes()).isZero();
            assertReleased(task);
        }
    }

    private TestingExchangeDriver submit(TaskContext task, EndpointFactory<Source> source, EndpointFactory<Sink> sink)
    {
        return TestingExchangeDriver.submit(scheduler, task.addPipelineContext(0, true, true, false).addDriverContext(), source, sink, () -> {
            driversCreated.incrementAndGet();
            source.close();
            sink.close();
        });
    }

    private static void cancel(TestingExchangeDriver driver)
            throws Exception
    {
        driver.owner().get(10, SECONDS).cancel();
        assertThatThrownBy(() -> driver.done().get(10, SECONDS)).hasCauseInstanceOf(CancellationException.class);
        assertThat(driver.driver().isFullyBlocked()).isFalse();
        assertThat(driver.driver().getMemoryUsage()).isZero();
    }

    private static void assertReleased(TaskContext task)
    {
        assertThat(task.getMemoryReservation().toBytes()).isZero();
        assertThat(task.getQueryContext().getMemoryPool().getReservedBytes()).isZero();
        assertThat(task.getQueryContext().getMemoryPool().getReservedRevocableBytes()).isZero();
    }

    private PipelinedBufferInfo partition(OutputBufferId id)
    {
        return output.getInfo().pipelinedBufferStates().orElseThrow().get(id.id());
    }

    // Serve the actual serialized pages and per-destination tokens in memory.
    private Response handle(Request request)
            throws Exception
    {
        List<String> path = Splitter.on('/').omitEmptyStrings().splitToList(request.getUri().getPath());
        OutputBufferId id = OutputBufferId.valueOf(path.getFirst());
        if (request.getMethod().equals("DELETE")) {
            output.destroy(id);
            return new TestingResponse(HttpStatus.NO_CONTENT, ImmutableListMultimap.of(), new byte[0]);
        }
        long token = Long.parseLong(path.get(1));
        if (path.getLast().equals("acknowledge")) {
            output.acknowledge(id, token);
            return new TestingResponse(HttpStatus.NO_CONTENT, ImmutableListMultimap.of(), new byte[0]);
        }
        BufferResult result = output.get(id, token, DataSize.valueOf(request.getHeader(TRINO_MAX_SIZE_HEADER))).get(10, SECONDS);
        var body = new ByteArrayOutputStream();
        if (!result.isEmpty()) {
            PAGES.write(body, result.serializedPages());
        }
        return new TestingResponse(
                result.isEmpty() ? HttpStatus.NO_CONTENT : HttpStatus.OK,
                ImmutableListMultimap.<HeaderName, String>builder()
                        .put(CONTENT_TYPE, TRINO_PAGES)
                        .put(TRINO_TASK_INSTANCE_ID_HEADER, String.valueOf(result.taskInstanceId()))
                        .put(TRINO_PAGE_TOKEN_HEADER, String.valueOf(result.token()))
                        .put(TRINO_PAGE_NEXT_TOKEN_HEADER, String.valueOf(result.nextToken()))
                        .put(TRINO_BUFFER_COMPLETE_HEADER, String.valueOf(result.bufferComplete()))
                        .put(TRINO_TASK_FAILED_HEADER, "false")
                        .build(),
                body.toByteArray());
    }
}
