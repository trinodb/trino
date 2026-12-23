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
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import io.airlift.slice.Slice;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.trino.FeaturesConfig.DataIntegrityVerification;
import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import io.trino.execution.buffer.ChecksumVerificationException;
import io.trino.execution.buffer.PageSerializer;
import io.trino.execution.buffer.PartitionedOutputBuffer;
import io.trino.execution.buffer.PipelinedOutputBuffers.OutputBufferId;
import io.trino.operator.LoopbackExchangeTransport.Producer;
import io.trino.spi.ErrorCodeSupplier;
import io.trino.spi.Page;
import io.trino.spi.TrinoException;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.net.URI;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.util.concurrent.Futures.immediateVoidFuture;
import static com.google.common.util.concurrent.Uninterruptibles.sleepUninterruptibly;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.ExceededMemoryLimitException.exceededLocalUserMemoryLimit;
import static io.trino.FeaturesConfig.DataIntegrityVerification.ABORT;
import static io.trino.FeaturesConfig.DataIntegrityVerification.NONE;
import static io.trino.FeaturesConfig.DataIntegrityVerification.RETRY;
import static io.trino.block.BlockAssertions.createLongSequenceBlock;
import static io.trino.execution.buffer.BufferTestUtils.createPage;
import static io.trino.execution.buffer.TestingPagesSerdes.createTestingPagesSerdeFactory;
import static io.trino.operator.LoopbackExchangeTransport.bufferInfo;
import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static io.trino.spi.StandardErrorCode.PAGE_TOO_LARGE;
import static io.trino.spi.StandardErrorCode.PAGE_TRANSPORT_TIMEOUT;
import static io.trino.spi.StandardErrorCode.REMOTE_BUFFER_CLOSE_FAILED;
import static io.trino.spi.StandardErrorCode.REMOTE_TASK_FAILED;
import static io.trino.spi.StandardErrorCode.REMOTE_TASK_MISMATCH;
import static io.trino.testing.assertions.Assert.assertEventually;
import static java.lang.Math.toIntExact;
import static java.util.concurrent.Executors.newScheduledThreadPool;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestStreamingPageBufferClient
{
    private static final TaskId TASK_ID = new TaskId(new StageId("query", 1), 0, 0);
    private static final URI LOCATION = URI.create("http://localhost:8080/v1/task/query.1.0.0/results/0");
    private static final URI OTHER_LOCATION = URI.create("http://localhost:8080/v1/task/query.1.1.0/results/0");
    private static final OutputBufferId BUFFER_ID = new OutputBufferId(0);
    private static final String NODE_INSTANCE_ID = "node-instance";
    private static final PageSerializer SERIALIZER = createTestingPagesSerdeFactory().createSerializer(Optional.empty());
    // the first pages, which the client has received when a fault is injected in the middle of the stream
    private static final List<Slice> FIRST_PAGES = pages(0, 3);
    private static final List<Slice> LATER_PAGES = pages(3, 6);
    // a client gives up after three failures in a row
    private static final Duration SHORT_ERROR_DURATION = new Duration(1, MILLISECONDS);

    private ScheduledExecutorService scheduler;

    @BeforeAll
    public void setUp()
    {
        scheduler = newScheduledThreadPool(4, daemonThreadsNamed(getClass().getSimpleName() + "-%s"));
    }

    @AfterAll
    public void tearDown()
    {
        scheduler.shutdownNow();
        scheduler = null;
    }

    @Test
    public void testRecoversFromStreamFaults()
            throws Exception
    {
        List<Fault> faults = ImmutableList.of(
                new Fault("stream reset in the middle of a page batch", ABORT, _ -> {}, producer -> producer.resetInNextPageBatch(40)),
                new Fault("node restarted before any page was read", ABORT, producer -> producer.restartNode("restarted"), _ -> {}),
                new Fault("corrupted page batch with checksum retry", RETRY, _ -> {}, Producer::corruptNextPageBatch));
        for (Fault fault : faults) {
            StreamResult result = stream(fault);
            assertThat(result.failure().isDone())
                    .describedAs(fault.name())
                    .isFalse();
            assertThat(result.pages())
                    .describedAs(fault.name())
                    .containsExactlyElementsOf(ImmutableList.<Slice>builder().addAll(FIRST_PAGES).addAll(LATER_PAGES).build());
        }
    }

    @Test
    public void testFailsOnStreamFaults()
            throws Exception
    {
        List<FailingFault> faults = ImmutableList.of(
                new FailingFault(new Fault("node restarted after pages were read", ABORT, _ -> {}, producer -> {
                    producer.restartNode("restarted");
                    producer.resetStreams();
                }), REMOTE_TASK_MISMATCH),
                new FailingFault(new Fault("task replaced", ABORT, _ -> {}, producer -> {
                    producer.replaceTask();
                    producer.resetStreams();
                }), REMOTE_TASK_MISMATCH),
                new FailingFault(new Fault("task failed", ABORT, _ -> {}, Producer::failTask), REMOTE_TASK_FAILED),
                new FailingFault(new Fault("corrupted page batch with checksum abort", ABORT, _ -> {}, Producer::corruptNextPageBatch), GENERIC_INTERNAL_ERROR),
                // a checksum the client does not expect comes from inconsistent configuration, which a new stream does not fix
                new FailingFault(new Fault("corrupted page batch with checksum verification off", NONE, _ -> {}, Producer::corruptNextPageBatch), GENERIC_INTERNAL_ERROR),
                new FailingFault(new Fault("server unavailable past the error duration", ABORT, _ -> {}, producer -> {
                    producer.setUnavailable(true);
                    producer.resetStreams();
                }), PAGE_TRANSPORT_TIMEOUT),
                // the task that produced the buffer finishes only once the buffer is deleted, so a client that cannot delete it fails
                new FailingFault(new Fault("buffer not deleted past the error duration", ABORT, producer -> producer.failNextDestroys(Integer.MAX_VALUE), _ -> {}), REMOTE_BUFFER_CLOSE_FAILED));
        for (FailingFault fault : faults) {
            StreamResult result = stream(fault.fault());
            assertThat(result.failure().get(10, SECONDS))
                    .describedAs(fault.fault().name())
                    .isInstanceOfSatisfying(TrinoException.class, e -> assertThat(e.getErrorCode()).isEqualTo(fault.errorCode().toErrorCode()));
            assertThat(result.finished().isDone())
                    .describedAs(fault.fault().name())
                    .isFalse();
        }
    }

    @Test
    public void testFailsWhenStreamNeverOpens()
            throws Exception
    {
        // the server accepts each stream but never sends the response headers; without an idle timeout, only the open
        // timeout ends the wait, and the client fails once its error duration passes
        LoopbackExchangeTransport transport = new LoopbackExchangeTransport(true, new Duration(0, SECONDS), new Duration(100, MILLISECONDS));
        PartitionedOutputBuffer buffer = createBuffer();
        Producer producer = transport.addProducer(LOCATION, buffer, BUFFER_ID, NODE_INSTANCE_ID);
        producer.stopAnswering();
        TestingClientCallback callback = new TestingClientCallback();
        StreamingPageBufferClient client = createClient(transport, ABORT, SHORT_ERROR_DURATION, callback);

        buffer.enqueue(0, FIRST_PAGES);
        client.start();

        assertThat(callback.failure.get(10, SECONDS))
                .isInstanceOfSatisfying(TrinoException.class, e -> assertThat(e.getErrorCode()).isEqualTo(PAGE_TRANSPORT_TIMEOUT.toErrorCode()))
                .hasCauseInstanceOf(TimeoutException.class);
        assertThat(callback.pages).isEmpty();
        transport.close();
    }

    @Test
    public void testCloseDestroysUpstreamBuffer()
            throws Exception
    {
        // a client closes an open stream, and deletes the buffer when its stream is broken
        for (boolean streamBroken : ImmutableList.of(false, true)) {
            LoopbackExchangeTransport transport = new LoopbackExchangeTransport(true);
            PartitionedOutputBuffer buffer = createBuffer();
            Producer producer = transport.addProducer(LOCATION, buffer, BUFFER_ID, NODE_INSTANCE_ID);
            TestingClientCallback callback = new TestingClientCallback();
            StreamingPageBufferClient client = createClient(transport, ABORT, new Duration(1, MINUTES), callback);

            buffer.enqueue(0, FIRST_PAGES);
            client.start();
            callback.awaitPages(FIRST_PAGES.size());
            if (streamBroken) {
                producer.setUnavailable(true);
                producer.resetStreams();
                // the reset, and then the server refusing a new stream
                assertEventually(() -> assertThat(client.getStatus().getRequestsFailed()).isGreaterThanOrEqualTo(2));
            }

            client.close();
            assertEventually(() -> assertThat(bufferInfo(buffer, BUFFER_ID).finished())
                    .describedAs("stream broken: %s", streamBroken)
                    .isTrue());
            assertThat(callback.failure.isDone()).isFalse();
            transport.close();
        }
    }

    @Test
    public void testCompletedStreamDestroysUpstreamBufferWithoutClose()
            throws Exception
    {
        // a completed stream's CLOSE is lost in transit, and so are the first requests to delete the buffer, which is still released;
        // closing the client deletes it no more, since the task may be gone by then, and a request would create it again
        LoopbackExchangeTransport transport = new LoopbackExchangeTransport(true);
        PartitionedOutputBuffer buffer = createBuffer();
        Producer producer = transport.addProducer(LOCATION, buffer, BUFFER_ID, NODE_INSTANCE_ID);
        producer.dropCloseFrames();
        producer.failNextDestroys(2);
        TestingClientCallback callback = new TestingClientCallback();
        StreamingPageBufferClient client = createClient(transport, ABORT, new Duration(1, MINUTES), callback);

        buffer.enqueue(0, FIRST_PAGES);
        buffer.setNoMorePages();
        client.start();
        callback.awaitDone();
        assertThat(callback.finished.isDone()).isTrue();
        assertEventually(() -> assertThat(bufferInfo(buffer, BUFFER_ID).finished()).isTrue());
        client.close();
        assertThat(producer.destroyRequests()).isEqualTo(3);
        transport.close();
    }

    @Test
    public void testCloseStopsDeleteRetries()
            throws Exception
    {
        // the client is closed while it retries the delete of a completed stream's buffer, and closing deletes the buffer
        // itself, so no retry follows, and the closed client reports no failure
        LoopbackExchangeTransport transport = new LoopbackExchangeTransport(true);
        PartitionedOutputBuffer buffer = createBuffer();
        Producer producer = transport.addProducer(LOCATION, buffer, BUFFER_ID, NODE_INSTANCE_ID);
        producer.failNextDestroys(Integer.MAX_VALUE);
        TestingClientCallback callback = new TestingClientCallback();
        StreamingPageBufferClient client = createClient(transport, ABORT, new Duration(1, MINUTES), callback);

        buffer.enqueue(0, FIRST_PAGES);
        buffer.setNoMorePages();
        client.start();
        // the retries back off up to half a second
        assertEventually(() -> assertThat(producer.destroyRequests()).isGreaterThanOrEqualTo(4));
        client.close();
        int destroyRequests = producer.destroyRequests();
        sleepUninterruptibly(1, SECONDS);
        assertThat(producer.destroyRequests()).isEqualTo(destroyRequests);
        assertThat(callback.failure.isDone()).isFalse();
        transport.close();
    }

    @Test
    public void testCompletedStreamReleasesCreditBeforeDelete()
            throws Exception
    {
        // the buffer of the completed stream cannot be deleted yet, and the credit the stream did not use is no longer
        // charged while the client retries
        LoopbackExchangeTransport transport = new LoopbackExchangeTransport(true);
        PartitionedOutputBuffer buffer = createBuffer();
        Producer producer = transport.addProducer(LOCATION, buffer, BUFFER_ID, NODE_INSTANCE_ID);
        producer.failNextDestroys(Integer.MAX_VALUE);
        ExchangeCreditController creditController = ExchangeCreditController.createUnordered(DataSize.of(32, MEGABYTE).toBytes());
        List<Long> charges = new CopyOnWriteArrayList<>();
        TestingClientCallback callback = new TestingClientCallback();
        StreamingPageBufferClient client = createClient(transport, ABORT, new Duration(1, MINUTES), creditController, () -> charges.add(creditController.getReservedBytes()), callback);

        buffer.enqueue(0, FIRST_PAGES);
        buffer.setNoMorePages();
        client.start();
        assertEventually(() -> assertThat(producer.destroyRequests()).isPositive());

        // the eager credit granted at the start, and its release when the stream completed
        assertThat(charges).hasSizeGreaterThanOrEqualTo(2);
        assertThat(charges.getFirst()).isPositive();
        assertThat(charges.getLast()).isZero();
        assertThat(callback.finished.isDone()).isFalse();
        client.close();
        transport.close();
    }

    @Test
    public void testRedirectReleasesCreditCharge()
            throws Exception
    {
        // the node restarted, and never sends the pages the client granted the old instance credit for; the ordered
        // controller of a merge grants nothing until the new instance announces a page, so the released credit is no
        // longer charged once the client moves to the new instance
        LoopbackExchangeTransport transport = new LoopbackExchangeTransport(true);
        PartitionedOutputBuffer buffer = createBuffer();
        Producer producer = transport.addProducer(LOCATION, buffer, BUFFER_ID, NODE_INSTANCE_ID);
        ExchangeCreditController creditController = ExchangeCreditController.createOrdered(DataSize.of(32, MEGABYTE).toBytes());
        List<Long> charges = new CopyOnWriteArrayList<>();
        TestingClientCallback callback = new TestingClientCallback();
        StreamingPageBufferClient client = createClient(transport, ABORT, new Duration(1, MINUTES), creditController, () -> charges.add(creditController.getReservedBytes()), callback);

        client.start();
        assertEventually(() -> assertThat(client.getStatus().getHttpRequestState()).isEqualTo("streaming"));
        producer.restartNode("restarted");
        producer.resetInNextPageBatch(0);
        buffer.enqueue(0, FIRST_PAGES);
        buffer.setNoMorePages();
        callback.awaitDone();

        assertThat(callback.finished.isDone()).isTrue();
        assertThat(callback.pages).containsExactlyElementsOf(FIRST_PAGES);
        // the credit for the old instance's page, its release, and the credit for the new instance's page
        long pageBytes = FIRST_PAGES.getFirst().length();
        assertThat(charges).containsSubsequence(pageBytes, 0L, pageBytes);
        client.close();
        transport.close();
    }

    @Test
    public void testSlowConsumerKeepsStreamAlive()
            throws Exception
    {
        // the consumer holds the first pages for longer than the idle timeout, like a buffer that spills them;
        // a client without an idle timeout relies on the keepalives of the producer's own idle timeout
        for (Duration idleTimeout : ImmutableList.of(new Duration(2, SECONDS), new Duration(0, SECONDS))) {
            LoopbackExchangeTransport transport = new LoopbackExchangeTransport(true, idleTimeout);
            PartitionedOutputBuffer buffer = createBuffer();
            transport.addProducer(LOCATION, buffer, BUFFER_ID, NODE_INSTANCE_ID);
            TestingClientCallback callback = new TestingClientCallback(new Duration(3, SECONDS));
            StreamingPageBufferClient client = createClient(transport, ABORT, new Duration(1, MINUTES), callback);

            buffer.enqueue(0, FIRST_PAGES);
            client.start();
            callback.awaitPages(FIRST_PAGES.size());
            buffer.enqueue(0, LATER_PAGES);
            buffer.setNoMorePages();
            callback.awaitDone();

            // the transport thread still reads the producer's keepalives, so the stream stays open
            assertThat(callback.finished.isDone())
                    .describedAs("idle timeout %s", idleTimeout)
                    .isTrue();
            assertThat(client.getStatus().getRequestsFailed()).isZero();
            assertThat(callback.pages).containsExactlyElementsOf(ImmutableList.<Slice>builder().addAll(FIRST_PAGES).addAll(LATER_PAGES).build());
            client.close();
            transport.close();
        }
    }

    @Test
    public void testPageLargerThanClientAccepts()
            throws Exception
    {
        Slice largePage = SERIALIZER.serialize(new Page(createLongSequenceBlock(0, 512 * 1024)));
        assertThat(largePage.length()).isGreaterThan(4 * 1024 * 1024);
        for (int maxPageBytes : ImmutableList.of(64 * 1024 * 1024, 1024 * 1024)) {
            LoopbackExchangeTransport transport = new LoopbackExchangeTransport(true, new Duration(30, SECONDS), maxPageBytes);
            PartitionedOutputBuffer buffer = createBuffer();
            transport.addProducer(LOCATION, buffer, BUFFER_ID, NODE_INSTANCE_ID);
            TestingClientCallback callback = new TestingClientCallback();
            StreamingPageBufferClient client = createClient(transport, ABORT, new Duration(1, MINUTES), callback);

            buffer.enqueue(0, ImmutableList.of(largePage));
            buffer.setNoMorePages();
            client.start();
            callback.awaitDone();

            if (largePage.length() <= maxPageBytes) {
                // a page larger than the largest batch is sent alone
                assertThat(callback.finished.isDone()).isTrue();
                assertThat(callback.pages).containsExactly(largePage);
            }
            else {
                // the producer only announces a page larger than the client accepts, which fails the client as a pull would
                assertThat(callback.failure.get())
                        .isInstanceOfSatisfying(TrinoException.class, e -> assertThat(e.getErrorCode()).isEqualTo(PAGE_TOO_LARGE.toErrorCode()));
                assertThat(callback.pages).isEmpty();
            }
            client.close();
            transport.close();
        }
    }

    @Test
    public void testFailsWhenAnnouncedPageFailsOnEveryStream()
            throws Exception
    {
        // a producer may announce a page before it reads the client's grant, so each new stream announces the same page
        // again; a page that fails its checksum on every stream is progress only the first time, and the client fails
        // once the errors outlast the error duration
        TestingClientCallback callback = new TestingClientCallback();
        StreamingPageBufferClient client = createClient(new PageFailingTransport(), RETRY, SHORT_ERROR_DURATION, callback);

        client.start();

        assertThat(callback.failure.get(10, SECONDS))
                .isInstanceOfSatisfying(TrinoException.class, e -> assertThat(e.getErrorCode()).isEqualTo(PAGE_TRANSPORT_TIMEOUT.toErrorCode()))
                .hasCauseInstanceOf(ChecksumVerificationException.class);
        assertThat(client.getStatus().getRequestsFailed()).isGreaterThanOrEqualTo(3);
        assertThat(callback.pages).isEmpty();
    }

    @Test
    public void testFailedChargeFailsClient()
            throws Exception
    {
        // another stream completes or fails, and the credit it releases goes to this client, whose charge fails, as one
        // past the memory limit does; this client fails with the charge's failure rather than wait for pages its producer
        // never hears of credit for, and the other client still reports how it ended
        TrinoException chargeFailure = exceededLocalUserMemoryLimit(DataSize.of(4, MEGABYTE), "test");
        for (boolean otherStreamFails : ImmutableList.of(false, true)) {
            LoopbackExchangeTransport transport = new LoopbackExchangeTransport(true);
            // the client that starts first, alone, gets a window of half the budget, which the other client gets once it is released
            ExchangeCreditController creditController = ExchangeCreditController.createUnordered(DataSize.of(4, MEGABYTE).toBytes());
            PartitionedOutputBuffer otherBuffer = createBuffer();
            Producer otherProducer = transport.addProducer(OTHER_LOCATION, otherBuffer, BUFFER_ID, NODE_INSTANCE_ID);
            TestingClientCallback otherCallback = new TestingClientCallback();
            StreamingPageBufferClient otherClient = createClient(transport, OTHER_LOCATION, ABORT, new Duration(1, MINUTES), creditController, () -> {}, otherCallback);
            transport.addProducer(LOCATION, createBuffer(), BUFFER_ID, NODE_INSTANCE_ID);
            AtomicBoolean chargeFails = new AtomicBoolean();
            TestingClientCallback callback = new TestingClientCallback();
            StreamingPageBufferClient client = createClient(transport, LOCATION, ABORT, new Duration(1, MINUTES), creditController, () -> {
                if (chargeFails.get()) {
                    throw chargeFailure;
                }
            }, callback);

            otherClient.start();
            client.start();
            chargeFails.set(true);
            if (otherStreamFails) {
                otherProducer.failTask();
            }
            else {
                otherBuffer.setNoMorePages();
            }

            assertThat(callback.failure.get(10, SECONDS))
                    .describedAs("other stream fails: %s", otherStreamFails)
                    .isSameAs(chargeFailure);
            if (otherStreamFails) {
                assertThat(otherCallback.failure.get(10, SECONDS))
                        .isInstanceOfSatisfying(TrinoException.class, e -> assertThat(e.getErrorCode()).isEqualTo(REMOTE_TASK_FAILED.toErrorCode()));
            }
            else {
                otherCallback.finished.get(10, SECONDS);
            }
            otherClient.close();
            transport.close();
        }
    }

    @Test
    public void testMergeSourceFailsWhenReleasedCreditChargeFails()
            throws Exception
    {
        // a source of a merge completes, and the credit it releases tops up the window of the source the merge consumed
        // from last, whose charge fails, as one past the memory limit does; that source fails with the charge's failure
        TrinoException chargeFailure = exceededLocalUserMemoryLimit(DataSize.of(4, MEGABYTE), "test");
        long halfBudget = DataSize.of(2, MEGABYTE).toBytes();
        LoopbackExchangeTransport transport = new LoopbackExchangeTransport(true);
        ExchangeCreditController creditController = ExchangeCreditController.createOrdered(2 * halfBudget);
        Slice page = FIRST_PAGES.getFirst();

        // the merge consumes from the completing source while it is alone, which gives it a window of half the budget
        PartitionedOutputBuffer completingBuffer = createBuffer();
        completingBuffer.enqueue(0, ImmutableList.of(page));
        transport.addProducer(OTHER_LOCATION, completingBuffer, BUFFER_ID, NODE_INSTANCE_ID);
        TestingClientCallback completingCallback = new TestingClientCallback();
        StreamingPageBufferClient completingClient = createClient(transport, OTHER_LOCATION, ABORT, new Duration(1, MINUTES), creditController, () -> {}, completingCallback);
        completingClient.start();
        completingCallback.awaitPages(1);
        completingClient.pagesConsumed(page.length());
        assertThat(creditController.getReservedBytes()).isEqualTo(halfBudget);

        // then from the other source, which gets no window while the windows already granted fill half the budget
        PartitionedOutputBuffer buffer = createBuffer();
        buffer.enqueue(0, ImmutableList.of(page));
        transport.addProducer(LOCATION, buffer, BUFFER_ID, NODE_INSTANCE_ID);
        AtomicBoolean chargeFails = new AtomicBoolean();
        TestingClientCallback callback = new TestingClientCallback();
        StreamingPageBufferClient client = createClient(transport, LOCATION, ABORT, new Duration(1, MINUTES), creditController, () -> {
            if (chargeFails.get()) {
                throw chargeFailure;
            }
        }, callback);
        client.start();
        callback.awaitPages(1);
        client.pagesConsumed(page.length());
        assertThat(creditController.getReservedBytes()).isEqualTo(halfBudget);

        chargeFails.set(true);
        completingBuffer.setNoMorePages();

        assertThat(callback.failure.get(10, SECONDS)).isSameAs(chargeFailure);
        completingCallback.finished.get(10, SECONDS);
        completingClient.close();
        transport.close();
    }

    private StreamResult stream(Fault fault)
            throws Exception
    {
        LoopbackExchangeTransport transport = new LoopbackExchangeTransport(true);
        PartitionedOutputBuffer buffer = createBuffer();
        Producer producer = transport.addProducer(LOCATION, buffer, BUFFER_ID, NODE_INSTANCE_ID);
        fault.beforeStart().accept(producer);
        TestingClientCallback callback = new TestingClientCallback();
        StreamingPageBufferClient client = createClient(transport, fault.verification(), SHORT_ERROR_DURATION, callback);

        buffer.enqueue(0, FIRST_PAGES);
        client.start();
        callback.awaitPages(FIRST_PAGES.size());

        fault.midStream().accept(producer);
        buffer.enqueue(0, LATER_PAGES);
        buffer.setNoMorePages();
        callback.awaitDone();

        client.close();
        transport.close();
        return new StreamResult(ImmutableList.copyOf(callback.pages), callback.finished, callback.failure);
    }

    private StreamingPageBufferClient createClient(ExchangeTransportClient transport, DataIntegrityVerification verification, Duration maxErrorDuration, TestingClientCallback callback)
    {
        return createClient(transport, verification, maxErrorDuration, ExchangeCreditController.createUnordered(DataSize.of(32, MEGABYTE).toBytes()), () -> {}, callback);
    }

    private StreamingPageBufferClient createClient(
            ExchangeTransportClient transport,
            DataIntegrityVerification verification,
            Duration maxErrorDuration,
            ExchangeCreditController creditController,
            Runnable creditChanged,
            TestingClientCallback callback)
    {
        return createClient(transport, LOCATION, verification, maxErrorDuration, creditController, creditChanged, callback);
    }

    private StreamingPageBufferClient createClient(
            ExchangeTransportClient transport,
            URI location,
            DataIntegrityVerification verification,
            Duration maxErrorDuration,
            ExchangeCreditController creditController,
            Runnable creditChanged,
            TestingClientCallback callback)
    {
        return new StreamingPageBufferClient(
                "localhost",
                transport,
                verification,
                maxErrorDuration,
                TASK_ID,
                location,
                NODE_INSTANCE_ID,
                creditController,
                creditChanged,
                callback,
                scheduler,
                scheduler);
    }

    private PartitionedOutputBuffer createBuffer()
    {
        return LoopbackExchangeTransport.createOutputBuffer(BUFFER_ID, scheduler);
    }

    private static List<Slice> pages(int start, int end)
    {
        return IntStream.range(start, end)
                .mapToObj(value -> SERIALIZER.serialize(createPage(value)))
                .collect(toImmutableList());
    }

    /**
     * A fault injected before the client starts, or once it has received the first pages.
     */
    private record Fault(String name, DataIntegrityVerification verification, Consumer<Producer> beforeStart, Consumer<Producer> midStream) {}

    private record FailingFault(Fault fault, ErrorCodeSupplier errorCode) {}

    private record StreamResult(List<Slice> pages, SettableFuture<Void> finished, SettableFuture<Throwable> failure) {}

    /**
     * Opens streams on which the producer announces the page the stream resumes at, and whose batch
     * then fails its checksum, on every stream.
     */
    private class PageFailingTransport
            implements ExchangeTransportClient
    {
        @Override
        public ExchangeStream openStream(URI location, String nodeInstanceId, long resumeSequenceId, ExchangeStreamListener listener)
        {
            scheduler.execute(() -> {
                listener.onOpen("task-instance", SECONDS.toMillis(1));
                listener.onNotify(resumeSequenceId, FIRST_PAGES.getFirst().length());
                listener.onError(new ChecksumVerificationException("Data corruption"));
            });
            return new ExchangeStream()
            {
                @Override
                public void sendControl(ByteBuffer frame) {}

                @Override
                public void cancel() {}
            };
        }

        @Override
        public ListenableFuture<Void> destroyResults(URI location, String nodeInstanceId)
        {
            return immediateVoidFuture();
        }

        @Override
        public Duration idleTimeout()
        {
            return new Duration(30, SECONDS);
        }

        @Override
        public Duration openTimeout()
        {
            return new Duration(10, SECONDS);
        }

        @Override
        public int maxPageBytes()
        {
            return toIntExact(DataSize.of(64, MEGABYTE).toBytes());
        }

        @Override
        public void close() {}
    }

    private static class TestingClientCallback
            implements PageBufferClient.ClientCallback
    {
        private final List<Slice> pages = new CopyOnWriteArrayList<>();
        private final SettableFuture<Void> finished = SettableFuture.create();
        private final SettableFuture<Throwable> failure = SettableFuture.create();
        // how long the first pages are held
        private final Duration firstAddDelay;

        public TestingClientCallback()
        {
            this(new Duration(0, SECONDS));
        }

        public TestingClientCallback(Duration firstAddDelay)
        {
            this.firstAddDelay = firstAddDelay;
        }

        @Override
        public boolean addPages(PageBufferClient client, List<Slice> pages)
        {
            if (this.pages.isEmpty()) {
                sleepUninterruptibly(firstAddDelay.toMillis(), MILLISECONDS);
            }
            this.pages.addAll(pages);
            return true;
        }

        @Override
        public void clientFinished(PageBufferClient client)
        {
            finished.set(null);
        }

        @Override
        public void clientFailed(PageBufferClient client, Throwable cause)
        {
            failure.set(cause);
            // like the exchange client, which closes a failed client
            client.close();
        }

        public void awaitPages(int count)
        {
            assertEventually(() -> assertThat(pages).hasSizeGreaterThanOrEqualTo(count));
        }

        public void awaitDone()
        {
            assertEventually(() -> assertThat(finished.isDone() || failure.isDone()).isTrue());
        }
    }
}
