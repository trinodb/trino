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
package io.trino.execution.buffer;

import com.google.common.collect.ArrayListMultimap;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableListMultimap;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ListMultimap;
import com.google.common.util.concurrent.ListenableFuture;
import io.airlift.slice.Slice;
import io.airlift.units.Duration;
import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.plugin.base.metrics.LongCount;
import io.trino.plugin.base.util.Lazy;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.QueryId;
import io.trino.spi.block.VariableWidthBlockBuilder;
import io.trino.spi.exchange.ExchangeSink;
import io.trino.spi.exchange.ExchangeSinkInstanceHandle;
import io.trino.spi.metrics.Metrics;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.LongSupplier;

import static com.google.common.util.concurrent.Futures.immediateVoidFuture;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static com.google.common.util.concurrent.Uninterruptibles.awaitUninterruptibly;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.execution.buffer.BufferState.ABORTED;
import static io.trino.execution.buffer.BufferState.FAILED;
import static io.trino.execution.buffer.BufferState.FINISHED;
import static io.trino.execution.buffer.BufferState.FLUSHING;
import static io.trino.execution.buffer.BufferState.NO_MORE_BUFFERS;
import static io.trino.execution.buffer.TestingPagesSerdes.createTestingPagesSerdeFactory;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.testing.assertions.Assert.assertEventually;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;

public class TestSpoolingExchangeOutputBuffer
{
    @Test
    public void testIsFull()
    {
        TestingExchangeSink exchangeSink = new TestingExchangeSink();
        OutputBuffer outputBuffer = createSpoolingExchangeOutputBuffer(exchangeSink, 2);
        assertThat(outputBuffer.getState()).isEqualTo(NO_MORE_BUFFERS);
        assertNotBlocked(outputBuffer.isFull());

        CompletableFuture<Void> blocked = new CompletableFuture<>();
        exchangeSink.setBlocked(blocked);

        ListenableFuture<Void> full = outputBuffer.isFull();
        assertBlocked(full);

        blocked.complete(null);
        assertNotBlocked(full);
    }

    @Test
    public void testSummarizedInfoParityAndSkipsSinkMetrics()
    {
        AtomicInteger metricsCalls = new AtomicInteger();
        TestingExchangeSink exchangeSink = new TestingExchangeSink()
        {
            @Override
            public Optional<Metrics> getMetrics()
            {
                metricsCalls.incrementAndGet();
                return Optional.of(new Metrics(ImmutableMap.of("sinkMetric", new LongCount(1))));
            }
        };
        OutputBuffer outputBuffer = createSpoolingExchangeOutputBuffer(exchangeSink, 2);
        outputBuffer.enqueue(0, ImmutableList.of(createPage("a"), createPage("b")));

        OutputBufferInfo actual = outputBuffer.getSummarizedInfo();
        assertThat(metricsCalls.get()).isZero();

        OutputBufferInfo full = outputBuffer.getInfo();
        assertThat(metricsCalls.get()).isEqualTo(1);
        assertThat(full.metrics()).isPresent();
        assertThat(actual).isEqualTo(full.summarize());
    }

    @Test
    public void testFinishSuccess()
    {
        TestingExchangeSink exchangeSink = new TestingExchangeSink();
        CompletableFuture<Void> finish = new CompletableFuture<>();
        exchangeSink.setFinish(finish);

        OutputBuffer outputBuffer = createSpoolingExchangeOutputBuffer(exchangeSink, 2);
        assertThat(outputBuffer.getState()).isEqualTo(NO_MORE_BUFFERS);

        outputBuffer.setNoMorePages();
        // call it for the second time to verify that the buffer handles it correctly
        outputBuffer.setNoMorePages();
        assertThat(outputBuffer.getState()).isEqualTo(FLUSHING);

        finish.complete(null);
        assertThat(outputBuffer.getState()).isEqualTo(FINISHED);
    }

    @Test
    public void testFinishFailure()
    {
        TestingExchangeSink exchangeSink = new TestingExchangeSink();
        CompletableFuture<Void> finish = new CompletableFuture<>();
        exchangeSink.setFinish(finish);

        OutputBuffer outputBuffer = createSpoolingExchangeOutputBuffer(exchangeSink, 2);
        assertThat(outputBuffer.getState()).isEqualTo(NO_MORE_BUFFERS);

        outputBuffer.setNoMorePages();
        // call it for the second time to verify that the buffer handles it correctly
        outputBuffer.setNoMorePages();
        assertThat(outputBuffer.getState()).isEqualTo(FLUSHING);

        RuntimeException failure = new RuntimeException("failure");
        finish.completeExceptionally(failure);
        assertThat(outputBuffer.getState()).isEqualTo(FAILED);
        assertThat(outputBuffer.getFailureCause()).isEqualTo(Optional.of(failure));
    }

    @Test
    public void testDestroyAfterFinishCompletion()
    {
        TestingExchangeSink exchangeSink = new TestingExchangeSink();
        CompletableFuture<Void> finish = new CompletableFuture<>();
        exchangeSink.setFinish(finish);

        OutputBuffer outputBuffer = createSpoolingExchangeOutputBuffer(exchangeSink, 2);
        assertThat(outputBuffer.getState()).isEqualTo(NO_MORE_BUFFERS);

        outputBuffer.setNoMorePages();
        // call it for the second time to verify that the buffer handles it correctly
        outputBuffer.setNoMorePages();
        assertThat(outputBuffer.getState()).isEqualTo(FLUSHING);

        finish.complete(null);
        assertThat(outputBuffer.getState()).isEqualTo(FINISHED);

        outputBuffer.destroy();
        assertThat(outputBuffer.getState()).isEqualTo(FINISHED);
    }

    @Test
    public void testDestroyBeforeFinishCompletion()
    {
        TestingExchangeSink exchangeSink = new TestingExchangeSink();
        CompletableFuture<Void> finish = new CompletableFuture<>();
        exchangeSink.setFinish(finish);

        OutputBuffer outputBuffer = createSpoolingExchangeOutputBuffer(exchangeSink, 2);
        assertThat(outputBuffer.getState()).isEqualTo(NO_MORE_BUFFERS);

        outputBuffer.setNoMorePages();
        assertThat(outputBuffer.getState()).isEqualTo(FLUSHING);

        outputBuffer.destroy();
        assertThat(outputBuffer.getState()).isEqualTo(ABORTED);

        finish.complete(null);
        assertThat(outputBuffer.getState()).isEqualTo(ABORTED);
    }

    @Test
    public void testAbortBeforeNoMorePages()
    {
        TestingExchangeSink exchangeSink = new TestingExchangeSink();

        OutputBuffer outputBuffer = createSpoolingExchangeOutputBuffer(exchangeSink, 2);
        assertThat(outputBuffer.getState()).isEqualTo(NO_MORE_BUFFERS);

        outputBuffer.abort();
        assertThat(outputBuffer.getState()).isEqualTo(ABORTED);
        outputBuffer.setNoMorePages();
        assertThat(outputBuffer.getState()).isEqualTo(ABORTED);
    }

    @Test
    public void testAbortBeforeFinishCompletion()
    {
        TestingExchangeSink exchangeSink = new TestingExchangeSink();
        CompletableFuture<Void> finish = new CompletableFuture<>();
        exchangeSink.setFinish(finish);
        CompletableFuture<Void> abort = new CompletableFuture<>();
        exchangeSink.setAbort(abort);

        OutputBuffer outputBuffer = createSpoolingExchangeOutputBuffer(exchangeSink, 2);
        assertThat(outputBuffer.getState()).isEqualTo(NO_MORE_BUFFERS);

        outputBuffer.setNoMorePages();
        // call it for the second time to verify that the buffer handles it correctly
        outputBuffer.setNoMorePages();
        assertThat(outputBuffer.getState()).isEqualTo(FLUSHING);

        // if abort is called before finish completes it should abort the buffer
        outputBuffer.abort();
        assertThat(outputBuffer.getState()).isEqualTo(ABORTED);

        // abort failure shouldn't impact the buffer state
        abort.completeExceptionally(new RuntimeException("failure"));
        assertThat(outputBuffer.getState()).isEqualTo(ABORTED);
    }

    @Test
    public void testAbortAfterFinishCompletion()
    {
        TestingExchangeSink exchangeSink = new TestingExchangeSink();
        CompletableFuture<Void> finish = new CompletableFuture<>();
        exchangeSink.setFinish(finish);
        CompletableFuture<Void> abort = new CompletableFuture<>();
        exchangeSink.setAbort(abort);

        OutputBuffer outputBuffer = createSpoolingExchangeOutputBuffer(exchangeSink, 2);
        assertThat(outputBuffer.getState()).isEqualTo(NO_MORE_BUFFERS);

        outputBuffer.setNoMorePages();
        // call it for the second time to verify that the buffer handles it correctly
        outputBuffer.setNoMorePages();
        assertThat(outputBuffer.getState()).isEqualTo(FLUSHING);

        finish.complete(null);
        assertThat(outputBuffer.getState()).isEqualTo(FINISHED);

        // abort is no op
        outputBuffer.abort();
        assertThat(outputBuffer.getState()).isEqualTo(FINISHED);

        // abort success doesn't change the buffer state
        abort.complete(null);
        assertThat(outputBuffer.getState()).isEqualTo(FINISHED);
    }

    @Test
    public void testEnqueueAfterFinish()
    {
        TestingExchangeSink exchangeSink = new TestingExchangeSink();
        CompletableFuture<Void> finish = new CompletableFuture<>();
        exchangeSink.setFinish(finish);

        OutputBuffer outputBuffer = createSpoolingExchangeOutputBuffer(exchangeSink, 2);
        assertThat(outputBuffer.getState()).isEqualTo(NO_MORE_BUFFERS);

        outputBuffer.enqueue(0, ImmutableList.of(createPage("page1")));
        outputBuffer.enqueue(1, ImmutableList.of(createPage("page2"), createPage("page3")));

        ImmutableListMultimap<Integer, Slice> expectedDataBufferState = ImmutableListMultimap.<Integer, Slice>builder()
                .put(0, createPage("page1"))
                .put(1, createPage("page2"))
                .put(1, createPage("page3"))
                .build();

        assertThat(exchangeSink.getDataBuffer()).isEqualTo(expectedDataBufferState);

        outputBuffer.setNoMorePages();
        assertThat(outputBuffer.getState()).isEqualTo(FLUSHING);
        // the buffer is flushing, this page is expected to be rejected
        outputBuffer.enqueue(0, ImmutableList.of(createPage("page4")));
        assertThat(exchangeSink.getDataBuffer()).isEqualTo(expectedDataBufferState);

        finish.complete(null);
        assertThat(outputBuffer.getState()).isEqualTo(FINISHED);
        outputBuffer.enqueue(0, ImmutableList.of(createPage("page5")));
        assertThat(exchangeSink.getDataBuffer()).isEqualTo(expectedDataBufferState);
    }

    @Test
    public void testEnqueueAfterAbort()
    {
        TestingExchangeSink exchangeSink = new TestingExchangeSink();
        CompletableFuture<Void> abort = new CompletableFuture<>();
        exchangeSink.setAbort(abort);

        OutputBuffer outputBuffer = createSpoolingExchangeOutputBuffer(exchangeSink, 2);
        assertThat(outputBuffer.getState()).isEqualTo(NO_MORE_BUFFERS);

        outputBuffer.enqueue(0, ImmutableList.of(createPage("page1")));
        outputBuffer.enqueue(1, ImmutableList.of(createPage("page2"), createPage("page3")));

        ImmutableListMultimap<Integer, Slice> expectedDataBufferState = ImmutableListMultimap.<Integer, Slice>builder()
                .put(0, createPage("page1"))
                .put(1, createPage("page2"))
                .put(1, createPage("page3"))
                .build();

        assertThat(exchangeSink.getDataBuffer()).isEqualTo(expectedDataBufferState);

        outputBuffer.abort();
        assertThat(outputBuffer.getState()).isEqualTo(ABORTED);
        // the buffer is flushing, this page is expected to be rejected
        outputBuffer.enqueue(0, ImmutableList.of(createPage("page4")));
        assertThat(exchangeSink.getDataBuffer()).isEqualTo(expectedDataBufferState);

        abort.complete(null);
        assertThat(outputBuffer.getState()).isEqualTo(ABORTED);
        outputBuffer.enqueue(0, ImmutableList.of(createPage("page5")));
        assertThat(exchangeSink.getDataBuffer()).isEqualTo(expectedDataBufferState);
    }

    @Test
    public void testAbortDuringEnqueue()
    {
        TestingExchangeSink exchangeSink = new TestingExchangeSink();
        LocalMemoryContext memoryContext = newSimpleAggregatedMemoryContext().newLocalMemoryContext("test");
        OutputBuffer outputBuffer = createSpoolingExchangeOutputBuffer(exchangeSink, 1, memoryContext);
        // the task aborts the buffer, which closes its memory context, while a driver is adding a page
        exchangeSink.setOnAdd(outputBuffer::abort);

        outputBuffer.enqueue(0, ImmutableList.of(createPage("page1")));
        assertThat(outputBuffer.getState()).isEqualTo(ABORTED);
        assertThat(memoryContext.getBytes()).isEqualTo(0);
    }

    @Test
    public void testAbortBetweenStateCheckAndSinkRead()
    {
        assertConcurrentCloseDuringEnqueue(OutputBuffer::abort, ABORTED);
    }

    @Test
    public void testFinishBetweenStateCheckAndSinkRead()
    {
        assertConcurrentCloseDuringEnqueue(OutputBuffer::setNoMorePages, FINISHED);
    }

    private static void assertConcurrentCloseDuringEnqueue(Consumer<OutputBuffer> closeAction, BufferState expectedState)
    {
        TestingExchangeSink exchangeSink = new TestingExchangeSink();
        AtomicReference<Runnable> onGetState = new AtomicReference<>();
        OutputBufferStateMachine stateMachine = new OutputBufferStateMachine(new TaskId(new StageId(new QueryId("query"), 0), 0, 0), directExecutor())
        {
            @Override
            public BufferState getState()
            {
                BufferState state = super.getState();
                Runnable action = onGetState.getAndSet(null);
                if (action != null) {
                    action.run();
                }
                return state;
            }
        };
        OutputBuffer outputBuffer = new SpoolingExchangeOutputBuffer(
                stateMachine,
                SpoolingOutputBuffers.createInitial(TestingExchangeSinkInstanceHandle.INSTANCE, 1),
                exchangeSink,
                Lazy.from(TestingLocalMemoryContext::new));

        onGetState.set(() -> closeAction.accept(outputBuffer));
        outputBuffer.enqueue(0, ImmutableList.of(createPage("page1")));

        assertThat(outputBuffer.getState()).isEqualTo(expectedState);
        assertThat(exchangeSink.getDataBuffer().isEmpty()).isTrue();
    }

    @Test
    @Timeout(10)
    public void testMemoryUsageMatchesSinkAfterDelayedEnqueue()
            throws Exception
    {
        TestingExchangeSink exchangeSink = new TestingExchangeSink();
        AtomicBoolean holdFirstUsage = new AtomicBoolean(true);
        CountDownLatch usageHeld = new CountDownLatch(1);
        CountDownLatch usageReleased = new CountDownLatch(1);
        // every page grows the sink's memory, and the first enqueue is delayed after it reads the memory usage
        exchangeSink.setMemoryUsage(() -> {
            long usage = exchangeSink.getDataBuffer().size() * 100L;
            if (holdFirstUsage.compareAndSet(true, false)) {
                usageHeld.countDown();
                awaitUninterruptibly(usageReleased);
            }
            return usage;
        });
        LocalMemoryContext memoryContext = newSimpleAggregatedMemoryContext().newLocalMemoryContext("test");
        OutputBuffer outputBuffer = createSpoolingExchangeOutputBuffer(exchangeSink, 1, memoryContext);

        List<Slice> firstPages = ImmutableList.of(createPage("page1"));
        List<Slice> secondPages = ImmutableList.of(createPage("page2"));
        FutureTask<Void> delayedEnqueue = new FutureTask<>(() -> outputBuffer.enqueue(0, firstPages), null);
        FutureTask<Void> secondEnqueue = new FutureTask<>(() -> outputBuffer.enqueue(0, secondPages), null);
        try {
            startDaemonThread(delayedEnqueue, "test-delayed-writer");
            usageHeld.await();

            // another driver adds a page and charges the larger sink, unless it has to wait for the delayed enqueue
            Thread secondWriter = startDaemonThread(secondEnqueue, "test-second-writer");
            assertEventually(new Duration(5, SECONDS), () -> assertThat(secondEnqueue.isDone() || secondWriter.getState() == Thread.State.BLOCKED)
                    .describedAs("second writer is done or blocked")
                    .isTrue());
        }
        finally {
            usageReleased.countDown();
        }

        delayedEnqueue.get(10, SECONDS);
        secondEnqueue.get(10, SECONDS);
        assertThat(memoryContext.getBytes()).isEqualTo(200);
    }

    private static SpoolingExchangeOutputBuffer createSpoolingExchangeOutputBuffer(ExchangeSink exchangeSink, int outputPartitionCount)
    {
        return createSpoolingExchangeOutputBuffer(exchangeSink, outputPartitionCount, new TestingLocalMemoryContext());
    }

    private static SpoolingExchangeOutputBuffer createSpoolingExchangeOutputBuffer(ExchangeSink exchangeSink, int outputPartitionCount, LocalMemoryContext memoryContext)
    {
        return new SpoolingExchangeOutputBuffer(
                new OutputBufferStateMachine(new TaskId(new StageId(new QueryId("query"), 0), 0, 0), directExecutor()),
                SpoolingOutputBuffers.createInitial(TestingExchangeSinkInstanceHandle.INSTANCE, outputPartitionCount),
                exchangeSink,
                Lazy.from(() -> memoryContext));
    }

    private static Thread startDaemonThread(Runnable task, String name)
    {
        Thread thread = new Thread(task, name);
        thread.setDaemon(true);
        thread.start();
        return thread;
    }

    private static void assertNotBlocked(ListenableFuture<Void> blocked)
    {
        assertThat(blocked.isDone()).isTrue();
    }

    private static void assertBlocked(ListenableFuture<Void> blocked)
    {
        assertThat(blocked.isDone()).isFalse();
    }

    private static Slice createPage(String value)
    {
        PageBuilder pageBuilder = new PageBuilder(ImmutableList.of(VARCHAR));
        pageBuilder.declarePosition();
        Slice valueSlice = utf8Slice(value);
        VariableWidthBlockBuilder blockBuilder = (VariableWidthBlockBuilder) pageBuilder.getBlockBuilder(0);
        blockBuilder.writeEntry(valueSlice);
        Page page = pageBuilder.build();
        PageSerializer serializer = createTestingPagesSerdeFactory().createSerializer(Optional.empty());
        return serializer.serialize(page);
    }

    private static class TestingExchangeSink
            implements ExchangeSink
    {
        private final ListMultimap<Integer, Slice> dataBuffer = ArrayListMultimap.create();
        private CompletableFuture<Void> blocked = CompletableFuture.completedFuture(null);
        private CompletableFuture<Void> finish = CompletableFuture.completedFuture(null);
        private CompletableFuture<Void> abort = CompletableFuture.completedFuture(null);
        private LongSupplier memoryUsage = () -> 0;
        private Runnable onAdd = () -> {};

        private boolean finishCalled;
        private boolean abortCalled;

        @Override
        public boolean isHandleUpdateRequired()
        {
            return false;
        }

        @Override
        public void updateHandle(ExchangeSinkInstanceHandle handle)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public CompletableFuture<Void> isBlocked()
        {
            return blocked;
        }

        public void setBlocked(CompletableFuture<Void> blocked)
        {
            this.blocked = requireNonNull(blocked, "blocked is null");
        }

        @Override
        public void add(int partitionId, Slice data)
        {
            this.dataBuffer.put(partitionId, data);
            onAdd.run();
        }

        public void setOnAdd(Runnable onAdd)
        {
            this.onAdd = requireNonNull(onAdd, "onAdd is null");
        }

        public ListMultimap<Integer, Slice> getDataBuffer()
        {
            return dataBuffer;
        }

        @Override

        public long getMemoryUsage()
        {
            return memoryUsage.getAsLong();
        }

        public void setMemoryUsage(LongSupplier memoryUsage)
        {
            this.memoryUsage = requireNonNull(memoryUsage, "memoryUsage is null");
        }

        @Override
        public CompletableFuture<Void> finish()
        {
            assertThat(abortCalled).isFalse();
            assertThat(finishCalled).isFalse();
            finishCalled = true;
            return finish;
        }

        public void setFinish(CompletableFuture<Void> finish)
        {
            this.finish = requireNonNull(finish, "finish is null");
        }

        @Override
        public CompletableFuture<Void> abort()
        {
            assertThat(abortCalled).isFalse();
            abortCalled = true;
            return abort;
        }

        public void setAbort(CompletableFuture<Void> abort)
        {
            this.abort = requireNonNull(abort, "abort is null");
        }
    }

    private enum TestingExchangeSinkInstanceHandle
            implements ExchangeSinkInstanceHandle
    {
        INSTANCE
    }

    private static class TestingLocalMemoryContext
            implements LocalMemoryContext
    {
        @Override
        public long getBytes()
        {
            return 0;
        }

        @Override
        public ListenableFuture<Void> setBytes(long bytes)
        {
            return immediateVoidFuture();
        }

        @Override
        public ListenableFuture<Void> addBytes(long delta)
        {
            return immediateVoidFuture();
        }

        @Override
        public boolean trySetBytes(long bytes)
        {
            return true;
        }

        @Override
        public void close() {}
    }
}
