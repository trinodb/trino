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

import com.google.common.base.Ticker;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.airlift.slice.Slice;
import io.airlift.testing.TestingTicker;
import io.airlift.units.Duration;
import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import io.trino.execution.buffer.ExchangeStreamFrameDecoder.ProducerFrameListener;
import io.trino.execution.buffer.ExchangeStreamFrameDecoder.ProtocolViolationException;
import io.trino.execution.buffer.ExchangeStreamProducer.ResponseAborter;
import io.trino.execution.buffer.ExchangeStreamProducer.ResultsInterceptor;
import io.trino.execution.buffer.PipelinedOutputBuffers.OutputBufferId;
import io.trino.memory.context.SimpleLocalMemoryContext;
import io.trino.plugin.base.util.Lazy;
import io.trino.spi.Page;
import io.trino.spi.QueryId;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.io.IOException;
import java.io.InputStream;
import java.io.InterruptedIOException;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

import static com.google.common.util.concurrent.Uninterruptibles.awaitUninterruptibly;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.trino.block.BlockAssertions.createRandomBlockForType;
import static io.trino.execution.buffer.BufferTestUtils.addPage;
import static io.trino.execution.buffer.BufferTestUtils.assertQueueClosed;
import static io.trino.execution.buffer.BufferTestUtils.assertQueueState;
import static io.trino.execution.buffer.BufferTestUtils.createPage;
import static io.trino.execution.buffer.BufferTestUtils.serializePage;
import static io.trino.execution.buffer.BufferTestUtils.sizeOfPages;
import static io.trino.execution.buffer.ExchangeStreamFrames.encodeClose;
import static io.trino.execution.buffer.ExchangeStreamFrames.encodeGrant;
import static io.trino.execution.buffer.ExchangeStreamFrames.encodeKeepAlive;
import static io.trino.execution.buffer.PipelinedOutputBuffers.BufferType.ARBITRARY;
import static io.trino.execution.buffer.PipelinedOutputBuffers.BufferType.PARTITIONED;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static io.trino.spi.StandardErrorCode.REMOTE_TASK_FAILED;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.testing.assertions.Assert.assertEventually;
import static java.lang.Math.toIntExact;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static java.util.concurrent.Executors.newScheduledThreadPool;
import static java.util.concurrent.TimeUnit.DAYS;
import static java.util.concurrent.TimeUnit.HOURS;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestExchangeStreamProducer
{
    private static final long TASK_INSTANCE_ID = 0x1337;
    private static final OutputBufferId FIRST = new OutputBufferId(0);
    private static final OutputBufferId SECOND = new OutputBufferId(1);
    private static final int PAGE_BYTES = page(0).length();
    private static final long CREDIT = 10L * PAGE_BYTES;
    private static final long KEEPALIVE_INTERVAL_MILLIS = 5_000;
    // the streams of these tests end with their readers
    private static final ResponseAborter NO_ABORT = failure -> {
        throw new AssertionError("Response aborted", failure);
    };
    private static final Duration READER_END_TIMEOUT = new Duration(10, SECONDS);
    private static final long MAX_PAGE_BYTES = 64L * 1024 * 1024;
    private static final long READER = 0;

    private ScheduledExecutorService stateNotificationExecutor;
    private ExecutorService streamExecutor;

    @BeforeAll
    public void setUp()
    {
        stateNotificationExecutor = newScheduledThreadPool(5, daemonThreadsNamed(getClass().getSimpleName() + "-%s"));
        streamExecutor = newCachedThreadPool(daemonThreadsNamed(getClass().getSimpleName() + "-stream-%s"));
    }

    @AfterAll
    public void tearDown()
    {
        stateNotificationExecutor.shutdownNow();
        stateNotificationExecutor = null;
        streamExecutor.shutdownNow();
        streamExecutor = null;
    }

    @Test
    public void testSendsPagesWithinCredit()
            throws Exception
    {
        PartitionedOutputBuffer buffer = createPartitionedBuffer();
        for (int i = 0; i < 3; i++) {
            addPage(buffer, createPage(i), 0);
        }
        Stream stream = openStream(buffer, 0);

        // without credit, the first page is announced
        assertThat(stream.nextFrame()).isEqualTo(new Notify(0, PAGE_BYTES));
        assertThat(stream.stats().getActiveStreams()).isEqualTo(1);

        // the pages that fit go out as one batch, and the next page is announced
        stream.send(encodeGrant(0, 2L * PAGE_BYTES));
        assertThat(stream.nextFrame()).isEqualTo(new PageBatch(0, ImmutableList.of(page(0), page(1))));
        assertThat(stream.nextFrame()).isEqualTo(new Notify(2, PAGE_BYTES));

        // a wake-up, and a grant that acknowledges without adding credit, announce nothing again
        stream.taskOutput.stateChanged();
        stream.send(encodeGrant(2, 2L * PAGE_BYTES));
        // a grant that adds credit, but too little for the page, announces it again
        stream.send(encodeGrant(2, 3L * PAGE_BYTES - 1));
        assertThat(stream.nextFrame()).isEqualTo(new Notify(2, PAGE_BYTES));
        stream.send(encodeGrant(2, 3L * PAGE_BYTES));
        assertThat(stream.nextFrame()).isEqualTo(new PageBatch(2, ImmutableList.of(page(2))));
        assertQueueState(buffer, FIRST, 1, 2);

        // once every page is sent and there will be no more, the stream is complete
        buffer.setNoMorePages();
        assertThat(stream.nextFrame()).isEqualTo(new Complete(3));

        // a close acknowledges the remaining pages, and the stream ends once the client ends its frames,
        // since the server resets a stream whose request is open
        stream.send(encodeClose(3));
        assertThat(stream.served()).isNotDone();
        stream.endInput();
        stream.awaitEnd();

        // the client buffer of a completed stream stays until the client deletes it, so the task is not
        // gone, and then created again by a late delete
        assertQueueState(buffer, FIRST, 0, 3);
        buffer.destroy(FIRST);
        assertQueueClosed(buffer, FIRST, 3);

        assertThat(stream.stats().getActiveStreams()).isZero();
        assertThat(stream.stats().getPagesSent().getTotalCount()).isEqualTo(3);
        assertThat(stream.stats().getBytesSent().getTotalCount()).isEqualTo(3L * PAGE_BYTES);
        // the page announced before the first grant is no credit stall, and each grant that does not cover it is one
        assertThat(stream.stats().getCreditStalls().getTotalCount()).isEqualTo(2);
        assertThat(stream.stats().getCompletedStreams().getTotalCount()).isEqualTo(1);

        // a close that crossed the COMPLETE on its way lacks pages, and may come from a client that will not delete
        // the buffer, so it destroys the buffer
        PartitionedOutputBuffer crossedBuffer = createPartitionedBuffer();
        addPage(crossedBuffer, createPage(0), 0);
        addPage(crossedBuffer, createPage(1), 0);
        crossedBuffer.setNoMorePages();
        Stream crossed = openStream(crossedBuffer, 0);
        assertThat(crossed.nextFrame()).isEqualTo(new Notify(0, PAGE_BYTES));
        crossed.send(encodeGrant(0, CREDIT));
        assertThat(crossed.nextFrame()).isEqualTo(new PageBatch(0, ImmutableList.of(page(0), page(1))));
        assertThat(crossed.nextFrame()).isEqualTo(new Complete(2));
        crossed.send(encodeClose(1));
        crossed.endInput();
        crossed.awaitEnd();
        assertQueueClosed(crossedBuffer, FIRST, 1);
        // the close, not the completion, ended the stream
        assertThat(crossed.stats().getClientClosedStreams().getTotalCount()).isEqualTo(1);

        // a client that ends its frames after the COMPLETE completed the stream, but one whose connection breaks may
        // not have read the COMPLETE
        PartitionedOutputBuffer completedBuffer = createPartitionedBuffer();
        completedBuffer.setNoMorePages();
        Stream ended = openStream(completedBuffer, 0);
        assertThat(ended.nextFrame()).isEqualTo(new Complete(0));
        ended.endInput();
        ended.awaitEnd();
        assertThat(ended.stats().getCompletedStreams().getTotalCount()).isEqualTo(1);
        Stream broken = openStream(completedBuffer, 0);
        assertThat(broken.nextFrame()).isEqualTo(new Complete(0));
        broken.input().breakConnection();
        broken.awaitEnd();
        assertThat(broken.stats().getCompletedStreams().getTotalCount()).isZero();
        assertThat(broken.stats().getClientDisconnectedStreams().getTotalCount()).isEqualTo(1);
    }

    @Test
    public void testLimitsBatchesToClientMaxSize()
            throws Exception
    {
        PartitionedOutputBuffer buffer = createPartitionedBuffer();
        for (int i = 0; i < 3; i++) {
            addPage(buffer, createPage(i), 0);
        }

        // a client that accepts less than the largest batch gets batches no larger than it accepts
        Stream stream = openStream(buffer, 0, ResultsInterceptor.NONE, KEEPALIVE_INTERVAL_MILLIS, 2L * PAGE_BYTES);
        assertThat(stream.nextFrame()).isEqualTo(new Notify(0, PAGE_BYTES));
        stream.send(encodeGrant(0, CREDIT));
        assertThat(stream.nextFrame()).isEqualTo(new PageBatch(0, ImmutableList.of(page(0), page(1))));
        assertThat(stream.nextFrame()).isEqualTo(new PageBatch(2, ImmutableList.of(page(2))));
        stream.endInput();
        stream.awaitEnd();

        // a page larger than the client accepts is only announced, whatever the credit, so the client fails without receiving it
        Stream tooSmall = openStream(buffer, 2, ResultsInterceptor.NONE, KEEPALIVE_INTERVAL_MILLIS, PAGE_BYTES - 1);
        assertThat(tooSmall.nextFrame()).isEqualTo(new Notify(2, PAGE_BYTES));
        tooSmall.send(encodeGrant(2, CREDIT));
        assertThat(tooSmall.nextFrame()).isEqualTo(new Notify(2, PAGE_BYTES));
        tooSmall.endInput();
        tooSmall.awaitEnd();
        assertQueueState(buffer, FIRST, 1, 2);
        // a page the client cannot accept is no credit stall
        assertThat(tooSmall.stats().getCreditStalls().getTotalCount()).isZero();

        // a page larger than a batch, but not than the client accepts, goes out alone
        PartitionedOutputBuffer largePageBuffer = createPartitionedBuffer();
        Slice largePage = serializePage(new Page(createRandomBlockForType(BIGINT, 300_000, 0)));
        assertThat(largePage.length()).isGreaterThan(2 * 1024 * 1024);
        largePageBuffer.enqueue(0, ImmutableList.of(page(0), largePage, page(2)));
        Stream largePageStream = openStream(largePageBuffer, 0);
        assertThat(largePageStream.nextFrame()).isEqualTo(new Notify(0, PAGE_BYTES));
        largePageStream.send(encodeGrant(0, 2L * largePage.length()));
        assertThat(largePageStream.nextFrame()).isEqualTo(new PageBatch(0, ImmutableList.of(page(0))));
        assertThat(largePageStream.nextFrame()).isEqualTo(new PageBatch(1, ImmutableList.of(largePage)));
        assertThat(largePageStream.nextFrame()).isEqualTo(new PageBatch(2, ImmutableList.of(page(2))));
        largePageStream.endInput();
        largePageStream.awaitEnd();
    }

    @Test
    public void testCoalescesPagesQueuedWhileWriting()
            throws Exception
    {
        PartitionedOutputBuffer buffer = createPartitionedBuffer();
        addPage(buffer, createPage(0), 0);
        Stream stream = openStream(buffer, 0);
        assertThat(stream.nextFrame()).isEqualTo(new Notify(0, PAGE_BYTES));

        // the next page batch blocks while it is written, and the pages that arrive meanwhile wait for it
        stream.output.blockFlushAfterPageBatch();
        stream.send(encodeGrant(0, CREDIT));
        assertThat(stream.nextFrame()).isEqualTo(new PageBatch(0, ImmutableList.of(page(0))));
        stream.output.awaitBlocked();
        for (int i = 1; i < 4; i++) {
            addPage(buffer, createPage(i), 0);
        }
        stream.output.release();
        assertThat(stream.nextFrame()).isEqualTo(new PageBatch(1, ImmutableList.of(page(1), page(2), page(3))));

        stream.endInput();
        stream.awaitEnd();
    }

    @Test
    public void testResumeResendsUnacknowledgedPages()
            throws Exception
    {
        PartitionedOutputBuffer buffer = createPartitionedBuffer();
        for (int i = 0; i < 3; i++) {
            addPage(buffer, createPage(i), 0);
        }
        Stream stream = openStream(buffer, 0);
        assertThat(stream.nextFrame()).isEqualTo(new Notify(0, PAGE_BYTES));
        stream.send(encodeGrant(0, CREDIT));
        assertThat(stream.nextFrame()).isEqualTo(new PageBatch(0, ImmutableList.of(page(0), page(1), page(2))));

        // the client acknowledges the first page, and its stream breaks before it receives the last one;
        // ending without a close leaves the pages that are not acknowledged in the client buffer
        stream.send(encodeGrant(1, CREDIT));
        stream.endInput();
        stream.awaitEnd();
        assertQueueState(buffer, FIRST, 2, 1);
        assertThat(stream.stats().getClientDisconnectedStreams().getTotalCount()).isEqualTo(1);

        // the new stream acknowledges the pages before the first one the client did not receive, and resends from it
        Stream resumed = openStream(buffer, 2);
        assertEventually(() -> assertQueueState(buffer, FIRST, 1, 2));
        assertThat(resumed.nextFrame()).isEqualTo(new Notify(2, PAGE_BYTES));
        resumed.send(encodeGrant(2, CREDIT));
        assertThat(resumed.nextFrame()).isEqualTo(new PageBatch(2, ImmutableList.of(page(2))));

        resumed.endInput();
        resumed.awaitEnd();
    }

    @Test
    public void testInterceptorRunsBeforeResults()
            throws Exception
    {
        PartitionedOutputBuffer buffer = createPartitionedBuffer();
        addPage(buffer, createPage(0), 0);
        AtomicInteger intercepted = new AtomicInteger();
        Stream stream = openStream(buffer, 0, _ -> intercepted.incrementAndGet(), KEEPALIVE_INTERVAL_MILLIS, MAX_PAGE_BYTES);
        assertThat(stream.nextFrame()).isEqualTo(new Notify(0, PAGE_BYTES));
        assertThat(intercepted.get()).isZero();

        // an injected failure applies to the page batches and to the completion
        stream.send(encodeGrant(0, CREDIT));
        assertThat(stream.nextFrame()).isEqualTo(new PageBatch(0, ImmutableList.of(page(0))));
        assertThat(intercepted.get()).isEqualTo(1);
        buffer.setNoMorePages();
        assertThat(stream.nextFrame()).isEqualTo(new Complete(1));
        assertThat(intercepted.get()).isEqualTo(2);

        stream.endInput();
        stream.awaitEnd();
    }

    @Test
    public void testAnswersKeepAlive()
            throws Exception
    {
        // a keepalive interval of centuries, whose client timeout is too long to count in nanoseconds, waits for the client
        Stream stream = openStream(createPartitionedBuffer(), 0, ResultsInterceptor.NONE, Long.MAX_VALUE / 2_000_000, MAX_PAGE_BYTES);

        // a keepalive of the client is answered at once, rather than at the next keepalive interval
        stream.send(encodeKeepAlive(0));
        assertThat(stream.output.frames.poll(KEEPALIVE_INTERVAL_MILLIS / 2, MILLISECONDS)).isEqualTo(new KeepAliveAck());

        stream.endInput();
        stream.awaitEnd();

        // a keepalive the writer took up before a close is not answered, since the client reads no frames after its close
        PartitionedOutputBuffer buffer = createPartitionedBuffer();
        addPage(buffer, createPage(0), 0);
        Stream closed = openStream(buffer, 0);
        assertThat(closed.nextFrame()).isEqualTo(new Notify(0, PAGE_BYTES));
        closed.taskOutput().holdNextFailureCheck();
        closed.send(encodeKeepAlive(0));
        closed.taskOutput().awaitFailureCheckHeld();
        closed.send(encodeClose(0));
        assertEventually(() -> assertQueueClosed(buffer, FIRST, 0));
        closed.taskOutput().releaseFailureCheck();
        closed.endInput();
        closed.awaitEnd();
    }

    @Test
    public void testKeepAliveInterval()
    {
        Duration serverIdleTimeout = new Duration(200, SECONDS);
        // a third of the shorter idle timeout, so each side writes several times within either
        assertThat(ExchangeStreamProducer.keepAliveIntervalMillis(OptionalLong.of(30_000), new Duration(15, SECONDS), serverIdleTimeout)).isEqualTo(5_000);
        assertThat(ExchangeStreamProducer.keepAliveIntervalMillis(OptionalLong.of(6_000), new Duration(15, SECONDS), serverIdleTimeout)).isEqualTo(2_000);
        assertThat(ExchangeStreamProducer.keepAliveIntervalMillis(OptionalLong.of(60_000), new Duration(10, MILLISECONDS), serverIdleTimeout)).isEqualTo(3);
        assertThat(ExchangeStreamProducer.keepAliveIntervalMillis(OptionalLong.of(60_000), new Duration(0.01, HOURS), serverIdleTimeout)).isEqualTo(12_000);
        // a side without an idle timeout does not bound the interval
        assertThat(ExchangeStreamProducer.keepAliveIntervalMillis(OptionalLong.empty(), new Duration(15, SECONDS), serverIdleTimeout)).isEqualTo(5_000);
        assertThat(ExchangeStreamProducer.keepAliveIntervalMillis(OptionalLong.of(0), new Duration(15, SECONDS), serverIdleTimeout)).isEqualTo(5_000);
        assertThat(ExchangeStreamProducer.keepAliveIntervalMillis(OptionalLong.of(Long.MAX_VALUE), new Duration(15, SECONDS), serverIdleTimeout)).isEqualTo(5_000);
        assertThat(ExchangeStreamProducer.keepAliveIntervalMillis(OptionalLong.of(0), new Duration(0, SECONDS), new Duration(0, SECONDS))).isEqualTo(10_000);
        // the server bounds a stream without a stream idle timeout by its idle timeout of a connection
        assertThat(ExchangeStreamProducer.keepAliveIntervalMillis(OptionalLong.of(900_000), new Duration(0, SECONDS), serverIdleTimeout)).isEqualTo(66_666);
        // a tiny timeout still leaves the writer time to wait
        assertThat(ExchangeStreamProducer.keepAliveIntervalMillis(OptionalLong.of(1), new Duration(15, SECONDS), serverIdleTimeout)).isEqualTo(1);
        // and a timeout too long to count in milliseconds saturates
        assertThat(ExchangeStreamProducer.keepAliveIntervalMillis(OptionalLong.empty(), new Duration(Long.MAX_VALUE, DAYS), serverIdleTimeout)).isEqualTo(Long.MAX_VALUE / 3);
    }

    @Test
    public void testReaderEndsWithStream()
            throws Exception
    {
        // the server reuses the request input for a later request on the same connection, so no reader may
        // outlive the stream, even when a failed write ends the stream while the client is still sending
        PartitionedOutputBuffer buffer = createPartitionedBuffer();
        addPage(buffer, createPage(0), 0);
        Stream failed = openStream(buffer, 0, _ -> {
            throw new IOException("injected failure");
        }, KEEPALIVE_INTERVAL_MILLIS, MAX_PAGE_BYTES);
        failed.send(encodeGrant(0, CREDIT));
        assertThatThrownBy(() -> failed.served().get(10, SECONDS))
                .isInstanceOf(ExecutionException.class)
                .cause()
                .hasMessage("injected failure");
        assertThat(failed.input().hasLiveReader()).isFalse();
        assertThat(failed.stats().getFailedStreams().getTotalCount()).isEqualTo(1);
    }

    @Test
    public void testAbortsResponseWhenReaderIgnoresInterrupt()
            throws Exception
    {
        // an input whose read ignores the interrupt keeps the reader past the stream, so the stream aborts
        // its response rather than let the server hand the input to a later request with the reader still in it
        Semaphore readsEntered = new Semaphore(0);
        CountDownLatch inputEnded = new CountDownLatch(1);
        InputStream input = new InputStream()
        {
            @Override
            public int read()
            {
                readsEntered.release();
                awaitUninterruptibly(inputEnded);
                return -1;
            }
        };
        try {
            // the stream ends once its reader is in the read, when the client opens a newer stream
            PartitionedOutputBuffer buffer = createPartitionedBuffer();
            BlockingQueue<Throwable> aborted = new LinkedBlockingQueue<>();
            Future<?> served = serveStuckReader(buffer, input, aborted::add);
            assertThat(readsEntered.tryAcquire(10, SECONDS)).describedAs("reader in read").isTrue();
            Stream replacement = openStream(buffer, 0);
            served.get(10, SECONDS);
            assertThat(aborted).singleElement()
                    .satisfies(failure -> assertThat(failure).hasMessageContaining("did not end within"))
                    .satisfies(failure -> assertThat(failure.getStackTrace()).anyMatch(frame -> frame.getMethodName().equals("awaitUninterruptibly")));
            replacement.endInput();
            replacement.awaitEnd();

            // a response that cannot be aborted does not end while the reader lives
            PartitionedOutputBuffer unabortableBuffer = createPartitionedBuffer();
            CountDownLatch abortRefused = new CountDownLatch(1);
            Future<?> unabortable = serveStuckReader(unabortableBuffer, input, _ -> {
                abortRefused.countDown();
                return false;
            });
            assertThat(readsEntered.tryAcquire(10, SECONDS)).describedAs("reader in read").isTrue();
            Stream unabortableReplacement = openStream(unabortableBuffer, 0);
            assertThat(abortRefused.await(10, SECONDS)).describedAs("abort refused").isTrue();
            assertThatThrownBy(() -> unabortable.get(500, MILLISECONDS)).isInstanceOf(TimeoutException.class);
            inputEnded.countDown();
            unabortable.get(10, SECONDS);
            unabortableReplacement.endInput();
            unabortableReplacement.awaitEnd();
        }
        finally {
            inputEnded.countDown();
        }
    }

    private Future<?> serveStuckReader(OutputBuffer buffer, InputStream input, ResponseAborter responseAborter)
    {
        // the client times out long after the test ends the stream, so only the newer stream ends it
        ExchangeStreamProducer producer = new ExchangeStreamProducer(
                new TestingTaskOutput(buffer, FIRST),
                0,
                true,
                ResultsInterceptor.NONE,
                KEEPALIVE_INTERVAL_MILLIS,
                MAX_PAGE_BYTES,
                new ExchangeStreamStats(),
                responseAborter,
                new Duration(100, MILLISECONDS),
                Ticker.systemTicker());
        return streamExecutor.submit(() -> {
            producer.serve(input, new ProducerOutput());
            return null;
        });
    }

    @Test
    public void testEndsStreamOfSilentClient()
            throws Exception
    {
        PartitionedOutputBuffer buffer = createPartitionedBuffer();
        // the client times out after three keepalive intervals, 600 ms; the test drives the producer's clock, so a JVM
        // pause cannot end the stream
        long keepAliveIntervalMillis = 200;
        TestingTicker ticker = new TestingTicker();
        Stream stream = openStream(buffer, keepAliveIntervalMillis, ticker);
        // the grant goes out with the open, so the stream does not depend on how soon the test sends its first frame
        stream.send(encodeGrant(0, CREDIT));
        // the answer to a keepalive shows the producer started its clock, so the clock moves only after that
        stream.send(encodeKeepAlive(0));
        assertThat(stream.nextFrame()).isEqualTo(new KeepAliveAck());

        // with nothing to send, the producer acknowledges every keepalive interval without being asked; it reads the clock
        // for a write only after the frame is out, so the clock moves in steps until the acknowledgement comes, staying
        // within the client timeout
        Frame unaskedAck = null;
        for (long advancedMillis = 0; unaskedAck == null && advancedMillis < 2 * keepAliveIntervalMillis; advancedMillis += keepAliveIntervalMillis / 2) {
            ticker.increment(keepAliveIntervalMillis / 2, MILLISECONDS);
            unaskedAck = stream.output().frames.poll(1, SECONDS);
        }
        assertThat(unaskedAck).isEqualTo(new KeepAliveAck());

        // keepalives of the client keep the stream open well past the client timeout; each answer shows the producer saw
        // the keepalive before the clock moves on
        for (int i = 0; i < 12; i++) {
            stream.send(encodeKeepAlive(0));
            assertThat(stream.nextFrame()).isEqualTo(new KeepAliveAck());
            ticker.increment(keepAliveIntervalMillis / 2, MILLISECONDS);
        }
        assertThat(stream.served()).isNotDone();

        addPage(buffer, createPage(0), 0);
        assertThat(stream.nextFrameAfterKeepAlives()).isEqualTo(new PageBatch(0, ImmutableList.of(page(0))));

        // a client that sends nothing for three keepalive intervals is gone, or its frames are lost, so the stream ends
        // without waiting for the client, and the page it did not acknowledge stays for its next stream
        ticker.increment(3 * keepAliveIntervalMillis, MILLISECONDS);
        stream.served().get(10, SECONDS);
        assertThat(stream.input().hasLiveReader()).isFalse();
        assertQueueState(buffer, FIRST, 1, 0);
        assertThat(stream.stats().getClientTimedOutStreams().getTotalCount()).isEqualTo(1);

        // a completed stream writes nothing more, not even a keepalive, and ends the same way
        PartitionedOutputBuffer completedBuffer = createPartitionedBuffer();
        completedBuffer.setNoMorePages();
        Stream completed = openStream(completedBuffer, keepAliveIntervalMillis, ticker);
        assertThat(completed.nextFrame()).isEqualTo(new Complete(0));
        ticker.increment(3 * keepAliveIntervalMillis, MILLISECONDS);
        completed.served().get(10, SECONDS);
        assertThat(completed.input().hasLiveReader()).isFalse();
        assertThat(completed.output().frames).isEmpty();
        assertThat(completed.stats().getClientTimedOutStreams().getTotalCount()).isEqualTo(1);
    }

    @Test
    public void testFailsOnProtocolViolation()
            throws Exception
    {
        PartitionedOutputBuffer buffer = createPartitionedBuffer();
        addPage(buffer, createPage(0), 0);
        addPage(buffer, createPage(1), 0);

        // an acknowledgement of a page that was not sent fails the stream, and leaves the page in the buffer;
        // the client fails too, since it would send the same frames on a new stream
        Stream ackPastSent = openStream(buffer, 0);
        assertThat(ackPastSent.nextFrame()).isEqualTo(new Notify(0, PAGE_BYTES));
        ackPastSent.send(encodeGrant(1, CREDIT));
        String message = "Exchange stream client acknowledged sequence id 1, but only pages before 0 were sent";
        assertThat(ackPastSent.nextFrame()).isEqualTo(new StreamFailed(GENERIC_INTERNAL_ERROR.toErrorCode().getCode(), "Exchange stream client broke the protocol: " + message));
        // the stream ends only once the client ends its frames, and then cleanly, so the server does not reset the stream
        // before the client reads the failure; the frames that follow are discarded, so this close does not destroy the buffer
        ackPastSent.send(encodeClose(0));
        assertThatThrownBy(() -> ackPastSent.served().get(200, MILLISECONDS)).isInstanceOf(TimeoutException.class);
        ackPastSent.endInput();
        ackPastSent.awaitEnd();
        assertQueueState(buffer, FIRST, 2, 0);
        assertThat(ackPastSent.stats().getProtocolViolationStreams().getTotalCount()).isEqualTo(1);

        // so does a negative credit, or a negative acknowledgement
        Map<Slice, String> negativeFrames = ImmutableMap.of(
                encodeGrant(0, -1), "Exchange stream client granted negative credit -1",
                encodeGrant(-1, CREDIT), "Exchange stream client acknowledged negative sequence id -1",
                encodeKeepAlive(-1), "Exchange stream client acknowledged negative sequence id -1");
        for (Map.Entry<Slice, String> negativeFrame : negativeFrames.entrySet()) {
            Stream negative = openStream(buffer, 0);
            assertThat(negative.nextFrame()).isEqualTo(new Notify(0, PAGE_BYTES));
            negative.send(negativeFrame.getKey());
            assertThat(negative.nextFrame()).isEqualTo(new StreamFailed(GENERIC_INTERNAL_ERROR.toErrorCode().getCode(), "Exchange stream client broke the protocol: " + negativeFrame.getValue()));
            negative.endInput();
            negative.awaitEnd();
        }

        // a client that closed never learns of the violation, so the stream fails; a negative close still destroys the buffer
        PartitionedOutputBuffer closedBuffer = createPartitionedBuffer();
        addPage(closedBuffer, createPage(0), 0);
        Stream negativeClose = openStream(closedBuffer, 0);
        assertThat(negativeClose.nextFrame()).isEqualTo(new Notify(0, PAGE_BYTES));
        negativeClose.send(encodeClose(-1));
        negativeClose.endInput();
        assertProtocolViolation(negativeClose, "Exchange stream client acknowledged negative sequence id -1");
        assertQueueClosed(closedBuffer, FIRST, 0);
        assertThat(negativeClose.stats().getProtocolViolationStreams().getTotalCount()).isEqualTo(1);

        // a frame after a close fails the stream, which still destroys the client buffer
        Stream frameAfterClose = openStream(buffer, 0);
        assertThat(frameAfterClose.nextFrame()).isEqualTo(new Notify(0, PAGE_BYTES));
        frameAfterClose.send(encodeClose(0));
        frameAfterClose.send(encodeKeepAlive(0));
        frameAfterClose.endInput();
        assertProtocolViolation(frameAfterClose, "Exchange stream client sent a frame after CLOSE");
        assertQueueClosed(buffer, FIRST, 0);
        assertThat(frameAfterClose.stats().getProtocolViolationStreams().getTotalCount()).isEqualTo(1);
    }

    private static void assertProtocolViolation(Stream stream, String message)
    {
        assertThatThrownBy(() -> stream.served().get(10, SECONDS))
                .isInstanceOf(ExecutionException.class)
                .cause()
                .isInstanceOf(IOException.class)
                .cause()
                .isInstanceOf(ProtocolViolationException.class)
                .hasMessage(message);
        // the client closed, so the stream writes nothing more
        assertThat(stream.input().hasLiveReader()).describedAs("reader outlives the stream").isFalse();
        assertThat(stream.output().frames).describedAs("frames after the close").isEmpty();
    }

    @Test
    public void testTaskFailed()
            throws Exception
    {
        PartitionedOutputBuffer buffer = createPartitionedBuffer();
        addPage(buffer, createPage(0), 0);
        Stream stream = openStream(buffer, 0);
        assertThat(stream.nextFrame()).isEqualTo(new Notify(0, PAGE_BYTES));

        // the failure ends the stream once the client ends its frames
        stream.taskOutput.fail();
        assertThat(stream.nextFrame()).isEqualTo(new StreamFailed(REMOTE_TASK_FAILED.toErrorCode().getCode(), "Task producing the exchange stream failed"));
        assertThat(stream.served()).isNotDone();
        stream.endInput();
        stream.awaitEnd();
        assertThat(stream.stats().getTaskFailedStreams().getTotalCount()).isEqualTo(1);

        // a client that does not end its frames within three keepalive intervals is gone, and the stream fails
        TestingTaskOutput failedTaskOutput = new TestingTaskOutput(createPartitionedBuffer(), FIRST);
        failedTaskOutput.fail();
        Stream silent = openStream(failedTaskOutput, 0, ResultsInterceptor.NONE, 100, MAX_PAGE_BYTES);
        assertThat(silent.nextFrame()).isEqualTo(new StreamFailed(REMOTE_TASK_FAILED.toErrorCode().getCode(), "Task producing the exchange stream failed"));
        assertThatThrownBy(() -> silent.served().get(10, SECONDS))
                .isInstanceOf(ExecutionException.class)
                .cause()
                .isInstanceOf(IOException.class)
                .hasMessage("Exchange stream client did not end its frames within 300.00ms");
        assertThat(silent.input().hasLiveReader()).isFalse();
        assertThat(silent.output().frames).isEmpty();
        assertThat(silent.stats().getFailedStreams().getTotalCount()).isEqualTo(1);
    }

    @Test
    public void testTaskFailedWhileBufferCompletes()
            throws Exception
    {
        // the task fails, and its buffer completes, right after the writer saw the task running; the buffer of a
        // failed task may lack pages, so the stream reports the failure rather than complete
        TestingTaskOutput taskOutput = new TestingTaskOutput(createPartitionedBuffer(), FIRST);
        taskOutput.failAfterNextFailureCheck();
        Stream stream = openStream(taskOutput, 0, ResultsInterceptor.NONE, KEEPALIVE_INTERVAL_MILLIS, MAX_PAGE_BYTES);
        assertThat(stream.nextFrame()).isEqualTo(new StreamFailed(REMOTE_TASK_FAILED.toErrorCode().getCode(), "Task producing the exchange stream failed"));
        stream.endInput();
        stream.awaitEnd();
        assertThat(stream.stats().getTaskFailedStreams().getTotalCount()).isEqualTo(1);
    }

    @Test
    public void testWritesNothingAfterClose()
            throws Exception
    {
        // a close that arrives while a read waits destroys the buffer, which completes the read; the writer saw the
        // client open, and is held before it acts on the read, yet writes no completion the client would not read
        PartitionedOutputBuffer buffer = createPartitionedBuffer();
        Stream stream = openStreamHeldAtFailureCheck(buffer);
        stream.taskOutput().awaitFailureCheckHeld();
        stream.send(encodeClose(0));
        assertEventually(() -> assertQueueClosed(buffer, FIRST, 0));
        stream.taskOutput().releaseFailureCheck();
        stream.endInput();
        stream.awaitEnd();
        assertThat(stream.stats().getClientClosedStreams().getTotalCount()).isEqualTo(1);

        // nor a task failure it sees after the close
        PartitionedOutputBuffer failedBuffer = createPartitionedBuffer();
        Stream failed = openStreamHeldAtFailureCheck(failedBuffer);
        failed.taskOutput().awaitFailureCheckHeld();
        failed.send(encodeClose(0));
        assertEventually(() -> assertQueueClosed(failedBuffer, FIRST, 0));
        failed.taskOutput().fail();
        failed.taskOutput().releaseFailureCheck();
        failed.endInput();
        failed.awaitEnd();
        // the close, not the failure, ended the stream
        assertThat(failed.stats().getClientClosedStreams().getTotalCount()).isEqualTo(1);
    }

    @Test
    public void testArbitraryStreamWithoutCreditClaimsOnePage()
            throws Exception
    {
        ArbitraryOutputBuffer buffer = createArbitraryBuffer();
        Stream stream = openStream(buffer, 0);
        for (int i = 0; i < 3; i++) {
            addPage(buffer, createPage(i));
        }

        // a stream without credit takes only the page it announces, and leaves the rest for other clients
        assertThat(stream.nextFrame()).isEqualTo(new Notify(0, PAGE_BYTES));
        assertThat(buffer.readAhead(SECOND, READER, 0, CREDIT).get(10, SECONDS).serializedPages())
                .containsExactly(page(1), page(2));

        stream.endInput();
        stream.awaitEnd();
    }

    @Test
    public void testArbitraryStreamEndedClaimsNoPages()
            throws Exception
    {
        ArbitraryOutputBuffer buffer = createArbitraryBuffer();
        addPage(buffer, createPage(0));
        Stream stream = openStream(buffer, 0);
        assertThat(stream.nextFrame()).isEqualTo(new Notify(0, PAGE_BYTES));
        stream.send(encodeGrant(0, CREDIT));
        assertThat(stream.nextFrame()).isEqualTo(new PageBatch(0, ImmutableList.of(page(0))));
        // the answer shows that the stream waits for the next page
        stream.send(encodeKeepAlive(0));
        assertThat(stream.nextFrame()).isEqualTo(new KeepAliveAck());
        stream.endInput();
        stream.awaitEnd();

        // the read the stream waited with ends with it, so the pages that arrive later go to the other clients
        for (int i = 1; i < 3; i++) {
            addPage(buffer, createPage(i));
        }
        assertThat(buffer.readAhead(SECOND, READER, 0, CREDIT).get(10, SECONDS).serializedPages())
                .containsExactly(page(1), page(2));
    }

    @Test
    public void testReplacedStreamEnds()
            throws Exception
    {
        PartitionedOutputBuffer buffer = createPartitionedBuffer();
        addPage(buffer, createPage(0), 0);
        Stream replaced = openStream(buffer, 0);
        assertThat(replaced.nextFrame()).isEqualTo(new Notify(0, PAGE_BYTES));
        replaced.send(encodeGrant(0, CREDIT));
        assertThat(replaced.nextFrame()).isEqualTo(new PageBatch(0, ImmutableList.of(page(0))));

        // the client did not receive the batch, and opens a new stream before the old one ends; the old stream
        // ends without writing more, and leaves the pages to the new one
        Stream stream = openStream(buffer, 0);
        assertThat(stream.nextFrame()).isEqualTo(new Notify(0, PAGE_BYTES));
        replaced.awaitEnd();
        assertThat(replaced.stats().getReplacedStreams().getTotalCount()).isEqualTo(1);
        stream.send(encodeGrant(0, CREDIT));
        assertThat(stream.nextFrame()).isEqualTo(new PageBatch(0, ImmutableList.of(page(0))));

        stream.endInput();
        stream.awaitEnd();

        // a newer stream may cancel the read just as the stream looks at it, which still replaces the stream
        TestingTaskOutput cancelledTaskOutput = new TestingTaskOutput(createPartitionedBuffer(), FIRST);
        cancelledTaskOutput.cancelNextReadAfterSecondLook();
        Stream cancelled = openStream(cancelledTaskOutput, 0, ResultsInterceptor.NONE, KEEPALIVE_INTERVAL_MILLIS, MAX_PAGE_BYTES);
        cancelled.awaitEnd();
        assertThat(cancelled.stats().getReplacedStreams().getTotalCount()).isEqualTo(1);
    }

    @Test
    public void testStaleStreamEnds()
            throws Exception
    {
        PartitionedOutputBuffer buffer = createPartitionedBuffer();
        for (int i = 0; i < 3; i++) {
            addPage(buffer, createPage(i), 0);
        }
        Stream stream = openStream(buffer, 0);
        assertThat(stream.nextFrame()).isEqualTo(new Notify(0, PAGE_BYTES));
        stream.send(encodeGrant(0, CREDIT));
        assertThat(stream.nextFrame()).isEqualTo(new PageBatch(0, ImmutableList.of(page(0), page(1), page(2))));
        stream.send(encodeGrant(3, CREDIT));
        assertEventually(() -> assertQueueState(buffer, FIRST, 0, 3));

        // a stream the client gave up on before it received the pages arrives only now; it ends without writing
        // anything, well before the client would time out, and leaves the current stream in place
        Stream stale = openStream(buffer, 0);
        stale.awaitEnd();
        addPage(buffer, createPage(3), 0);
        assertThat(stream.nextFrame()).isEqualTo(new PageBatch(3, ImmutableList.of(page(3))));

        stream.endInput();
        stream.awaitEnd();
    }

    private Stream openStream(OutputBuffer buffer, long resumeSequenceId)
    {
        return openStream(buffer, resumeSequenceId, ResultsInterceptor.NONE, KEEPALIVE_INTERVAL_MILLIS, MAX_PAGE_BYTES);
    }

    private Stream openStream(OutputBuffer buffer, long resumeSequenceId, ResultsInterceptor resultsInterceptor, long keepAliveIntervalMillis, long maxPageBytes)
    {
        return openStream(new TestingTaskOutput(buffer, FIRST), resumeSequenceId, resultsInterceptor, keepAliveIntervalMillis, maxPageBytes);
    }

    private Stream openStream(OutputBuffer buffer, long keepAliveIntervalMillis, Ticker ticker)
    {
        return openStream(new TestingTaskOutput(buffer, FIRST), 0, ResultsInterceptor.NONE, keepAliveIntervalMillis, MAX_PAGE_BYTES, ticker);
    }

    /**
     * Opens a stream whose writer is held at its first check of the task state, once it saw the client's state.
     */
    private Stream openStreamHeldAtFailureCheck(OutputBuffer buffer)
    {
        TestingTaskOutput taskOutput = new TestingTaskOutput(buffer, FIRST);
        taskOutput.holdNextFailureCheck();
        return openStream(taskOutput, 0, ResultsInterceptor.NONE, KEEPALIVE_INTERVAL_MILLIS, MAX_PAGE_BYTES);
    }

    private Stream openStream(TestingTaskOutput taskOutput, long resumeSequenceId, ResultsInterceptor resultsInterceptor, long keepAliveIntervalMillis, long maxPageBytes)
    {
        return openStream(taskOutput, resumeSequenceId, resultsInterceptor, keepAliveIntervalMillis, maxPageBytes, Ticker.systemTicker());
    }

    private Stream openStream(TestingTaskOutput taskOutput, long resumeSequenceId, ResultsInterceptor resultsInterceptor, long keepAliveIntervalMillis, long maxPageBytes, Ticker ticker)
    {
        ExchangeStreamStats stats = new ExchangeStreamStats();
        ExchangeStreamProducer producer = new ExchangeStreamProducer(taskOutput, resumeSequenceId, true, resultsInterceptor, keepAliveIntervalMillis, maxPageBytes, stats, NO_ABORT, READER_END_TIMEOUT, ticker);
        TestingClientFrameInput input = new TestingClientFrameInput();
        ProducerOutput output = new ProducerOutput();
        Future<?> served = streamExecutor.submit(() -> {
            producer.serve(input, output);
            return null;
        });
        return new Stream(taskOutput, input, output, stats, served);
    }

    private ArbitraryOutputBuffer createArbitraryBuffer()
    {
        ArbitraryOutputBuffer buffer = new ArbitraryOutputBuffer(
                TASK_INSTANCE_ID,
                new OutputBufferStateMachine(new TaskId(new StageId(new QueryId("query"), 0), 0, 0), stateNotificationExecutor),
                sizeOfPages(10),
                Lazy.from(() -> new SimpleLocalMemoryContext(newSimpleAggregatedMemoryContext(), "test")),
                stateNotificationExecutor);
        buffer.setOutputBuffers(PipelinedOutputBuffers.createInitial(ARBITRARY)
                .withBuffer(FIRST, 0)
                .withBuffer(SECOND, 1)
                .withNoMoreBufferIds());
        return buffer;
    }

    private PartitionedOutputBuffer createPartitionedBuffer()
    {
        return new PartitionedOutputBuffer(
                TASK_INSTANCE_ID,
                new OutputBufferStateMachine(new TaskId(new StageId(new QueryId("query"), 0), 0, 0), stateNotificationExecutor),
                PipelinedOutputBuffers.createInitial(PARTITIONED).withBuffer(FIRST, 0).withNoMoreBufferIds(),
                sizeOfPages(10),
                Lazy.from(() -> new SimpleLocalMemoryContext(newSimpleAggregatedMemoryContext(), "test")),
                stateNotificationExecutor);
    }

    private static Slice page(int value)
    {
        return serializePage(createPage(value));
    }

    private record Stream(TestingTaskOutput taskOutput, TestingClientFrameInput input, ProducerOutput output, ExchangeStreamStats stats, Future<?> served)
    {
        void send(Slice frame)
        {
            input.send(frame);
        }

        void endInput()
        {
            input.end();
        }

        Frame nextFrame()
                throws InterruptedException
        {
            Frame frame = output.frames.poll(10, SECONDS);
            assertThat(frame).describedAs("next frame").isNotNull();
            return frame;
        }

        Frame nextFrameAfterKeepAlives()
                throws InterruptedException
        {
            while (true) {
                Frame frame = nextFrame();
                if (!(frame instanceof KeepAliveAck)) {
                    return frame;
                }
            }
        }

        void awaitEnd()
                throws Exception
        {
            served.get(10, SECONDS);
            assertThat(input.hasLiveReader()).describedAs("reader outlives the stream").isFalse();
            assertThat(output.frames).describedAs("frames after the last expected one").isEmpty();
        }
    }

    /**
     * Decodes the frames the producer writes as the response body. A flush can be blocked,
     * which holds the producer in the middle of writing a frame.
     */
    private static class ProducerOutput
            extends OutputStream
    {
        private final BlockingQueue<Frame> frames = new LinkedBlockingQueue<>();
        private final ExchangeStreamFrameDecoder decoder = ExchangeStreamFrameDecoder.forProducerFrames(new ProducerFrameListener()
        {
            @Override
            public void onNotify(long sequenceId, int nextPageBytes)
            {
                received(new Notify(sequenceId, nextPageBytes));
            }

            @Override
            public void onPageBatch(long startSequenceId, List<Slice> pages)
            {
                received(new PageBatch(startSequenceId, pages));
            }

            @Override
            public void onComplete(long finalSequenceId)
            {
                received(new Complete(finalSequenceId));
            }

            @Override
            public void onStreamFailed(int errorCode, String message)
            {
                received(new StreamFailed(errorCode, message));
            }

            @Override
            public void onKeepAliveAck()
            {
                received(new KeepAliveAck());
            }
        }, true, toIntExact(MAX_PAGE_BYTES));

        private final CountDownLatch blocked = new CountDownLatch(1);
        private final CountDownLatch released = new CountDownLatch(1);
        private volatile boolean blockFlushAfterPageBatch;
        private volatile Frame lastFrame;

        public void blockFlushAfterPageBatch()
        {
            blockFlushAfterPageBatch = true;
        }

        public void awaitBlocked()
                throws InterruptedException
        {
            assertThat(blocked.await(10, SECONDS)).describedAs("producer blocked in flush").isTrue();
        }

        public void release()
        {
            released.countDown();
        }

        private void received(Frame frame)
        {
            lastFrame = frame;
            frames.add(frame);
        }

        @Override
        public void write(int value)
        {
            write(new byte[] {(byte) value}, 0, 1);
        }

        @Override
        public void write(byte[] buffer, int offset, int length)
        {
            decoder.decode(ByteBuffer.wrap(buffer, offset, length));
        }

        @Override
        public void flush()
                throws IOException
        {
            if (blockFlushAfterPageBatch && lastFrame instanceof PageBatch) {
                blockFlushAfterPageBatch = false;
                blocked.countDown();
                try {
                    released.await();
                }
                catch (InterruptedException _) {
                    Thread.currentThread().interrupt();
                    throw new InterruptedIOException();
                }
            }
        }
    }

    private sealed interface Frame
            permits Complete,
                    KeepAliveAck,
                    Notify,
                    PageBatch,
                    StreamFailed {}

    private record Notify(long sequenceId, int nextPageBytes)
            implements Frame {}

    private record PageBatch(long startSequenceId, List<Slice> pages)
            implements Frame {}

    private record Complete(long finalSequenceId)
            implements Frame {}

    private record StreamFailed(int errorCode, String message)
            implements Frame {}

    private record KeepAliveAck()
            implements Frame {}
}
