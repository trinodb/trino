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

import com.google.common.util.concurrent.ListenableFuture;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import io.trino.execution.buffer.ExchangeStreamFrameDecoder;
import io.trino.execution.buffer.ExchangeStreamProducer;
import io.trino.execution.buffer.ExchangeStreamProducer.ResultsInterceptor;
import io.trino.execution.buffer.ExchangeStreamStats;
import io.trino.execution.buffer.OutputBuffer;
import io.trino.execution.buffer.OutputBufferStateMachine;
import io.trino.execution.buffer.PartitionedOutputBuffer;
import io.trino.execution.buffer.PipelinedBufferInfo;
import io.trino.execution.buffer.PipelinedOutputBuffers;
import io.trino.execution.buffer.PipelinedOutputBuffers.OutputBufferId;
import io.trino.execution.buffer.TestingClientFrameInput;
import io.trino.execution.buffer.TestingTaskOutput;
import io.trino.memory.context.SimpleLocalMemoryContext;
import io.trino.plugin.base.util.Lazy;
import io.trino.server.remotetask.NodeInstanceMismatchException;
import io.trino.server.remotetask.RetryableResponseException;
import io.trino.spi.QueryId;

import java.io.EOFException;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.io.OutputStream;
import java.net.URI;
import java.nio.ByteBuffer;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.util.concurrent.Futures.immediateFailedFuture;
import static com.google.common.util.concurrent.Futures.immediateVoidFuture;
import static io.airlift.concurrent.Threads.virtualThreadsNamed;
import static io.airlift.http.client.HttpStatus.SERVICE_UNAVAILABLE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.execution.buffer.ExchangeStreamFrames.CLOSE;
import static io.trino.execution.buffer.ExchangeStreamFrames.frameType;
import static io.trino.execution.buffer.PipelinedOutputBuffers.BufferType.PARTITIONED;
import static io.trino.execution.buffer.TestingExchangeStreamFrames.FRAME_HEADER_SIZE;
import static io.trino.execution.buffer.TestingExchangeStreamFrames.PAGE_BATCH_CHECKSUM_OFFSET;
import static io.trino.execution.buffer.TestingExchangeStreamFrames.frameBytes;
import static io.trino.execution.buffer.TestingExchangeStreamFrames.isPageBatch;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.Executors.newThreadPerTaskExecutor;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;

/**
 * Connects exchange streams to real producers of output buffers in the same JVM. Each stream
 * runs an {@link ExchangeStreamProducer} over the output buffer, and both directions pass
 * through the real frame encoding: the client's frames are read by the producer from a pipe,
 * and the producer's output is decoded for the client as it is written. Events reach the client
 * on the thread that writes the producer's frames, like on a transport's response thread.
 * <p>
 * Each {@link Producer} can inject the faults of a real transport and server: a stream broken
 * in the middle of a page batch, a corrupted batch checksum, page batches held back, a lost
 * {@code CLOSE} frame, a restarted node, a replaced or failed task, an unavailable server, a
 * server that never answers, and a failed delete of the buffer. Like a server, each stream's producer learns the client's
 * idle timeout and largest page, and tells the client the keepalive interval it chose.
 */
final class LoopbackExchangeTransport
        implements ExchangeTransportClient
{
    // the default largest response of the exchange HTTP client
    private static final int DEFAULT_MAX_RESPONSE_BYTES = (int) DataSize.of(64, MEGABYTE).toBytes();
    private static final Duration DEFAULT_IDLE_TIMEOUT = new Duration(30, SECONDS);
    // the default request timeout of the exchange HTTP client
    private static final Duration DEFAULT_OPEN_TIMEOUT = new Duration(10, SECONDS);
    // the default HTTP/2 stream idle timeout and connection idle timeout of the server
    private static final Duration SERVER_STREAM_IDLE_TIMEOUT = new Duration(15, SECONDS);
    private static final Duration SERVER_IDLE_TIMEOUT = new Duration(200, SECONDS);

    private final boolean dataIntegrityVerificationEnabled;
    private final Duration idleTimeout;
    private final int maxPageBytes;
    private final Duration openTimeout;
    private final ExecutorService executor = newThreadPerTaskExecutor(virtualThreadsNamed("loopback-exchange-stream#v%s"));
    private final Map<URI, Producer> producers = new ConcurrentHashMap<>();

    public LoopbackExchangeTransport(boolean dataIntegrityVerificationEnabled)
    {
        this(dataIntegrityVerificationEnabled, DEFAULT_IDLE_TIMEOUT);
    }

    public LoopbackExchangeTransport(boolean dataIntegrityVerificationEnabled, Duration idleTimeout)
    {
        this(dataIntegrityVerificationEnabled, idleTimeout, DEFAULT_MAX_RESPONSE_BYTES);
    }

    /**
     * @param idleTimeout the idle timeout of the client, or zero for none
     * @param maxPageBytes the largest page the client accepts
     */
    public LoopbackExchangeTransport(boolean dataIntegrityVerificationEnabled, Duration idleTimeout, int maxPageBytes)
    {
        this(dataIntegrityVerificationEnabled, idleTimeout, maxPageBytes, DEFAULT_OPEN_TIMEOUT);
    }

    /**
     * @param idleTimeout the idle timeout of the client, or zero for none
     * @param openTimeout the longest the client waits for a stream to open
     */
    public LoopbackExchangeTransport(boolean dataIntegrityVerificationEnabled, Duration idleTimeout, Duration openTimeout)
    {
        this(dataIntegrityVerificationEnabled, idleTimeout, DEFAULT_MAX_RESPONSE_BYTES, openTimeout);
    }

    private LoopbackExchangeTransport(boolean dataIntegrityVerificationEnabled, Duration idleTimeout, int maxPageBytes, Duration openTimeout)
    {
        this.dataIntegrityVerificationEnabled = dataIntegrityVerificationEnabled;
        this.idleTimeout = requireNonNull(idleTimeout, "idleTimeout is null");
        this.maxPageBytes = maxPageBytes;
        this.openTimeout = requireNonNull(openTimeout, "openTimeout is null");
    }

    /**
     * Serves streams to the location from the output buffer.
     */
    public Producer addProducer(URI location, OutputBuffer buffer, OutputBufferId bufferId, String nodeInstanceId)
    {
        Producer producer = new Producer(location, buffer, bufferId, nodeInstanceId);
        checkState(producers.putIfAbsent(location, producer) == null, "location already has a producer: %s", location);
        return producer;
    }

    /**
     * Creates a partitioned output buffer with one client buffer, as a task with one consumer has.
     */
    public static PartitionedOutputBuffer createOutputBuffer(OutputBufferId bufferId, Executor executor)
    {
        return new PartitionedOutputBuffer(
                1,
                new OutputBufferStateMachine(new TaskId(new StageId(new QueryId("query"), 0), 0, 0), executor),
                PipelinedOutputBuffers.createInitial(PARTITIONED).withBuffer(bufferId, 0).withNoMoreBufferIds(),
                DataSize.of(32, MEGABYTE),
                Lazy.from(() -> new SimpleLocalMemoryContext(newSimpleAggregatedMemoryContext(), "test")),
                executor);
    }

    public static PipelinedBufferInfo bufferInfo(PartitionedOutputBuffer buffer, OutputBufferId bufferId)
    {
        return buffer.getInfo().pipelinedBufferStates().orElseThrow().stream()
                .filter(info -> info.bufferId().equals(bufferId))
                .findFirst()
                .orElseThrow();
    }

    @Override
    public ExchangeStream openStream(URI location, String nodeInstanceId, long resumeSequenceId, ExchangeStreamListener listener)
    {
        Producer producer = requireNonNull(producers.get(location), () -> "no producer at " + location);
        LoopbackStream stream = new LoopbackStream(producer, listener);
        executor.execute(() -> producer.serve(stream, nodeInstanceId, resumeSequenceId));
        return stream;
    }

    @Override
    public ListenableFuture<Void> destroyResults(URI location, String nodeInstanceId)
    {
        Producer producer = requireNonNull(producers.get(location), () -> "no producer at " + location);
        producer.destroyRequests.incrementAndGet();
        if (producer.destroyFailures.getAndUpdate(failures -> failures > 0 ? failures - 1 : 0) > 0) {
            return immediateFailedFuture(new IOException("Request to delete %s failed".formatted(location)));
        }
        // a restarted node no longer has the buffer
        if (producer.nodeInstanceId.equals(nodeInstanceId)) {
            producer.buffer.destroy(producer.bufferId);
        }
        return immediateVoidFuture();
    }

    @Override
    public Duration idleTimeout()
    {
        return idleTimeout;
    }

    @Override
    public Duration openTimeout()
    {
        return openTimeout;
    }

    @Override
    public int maxPageBytes()
    {
        return maxPageBytes;
    }

    @Override
    public void close()
    {
        executor.shutdownNow();
    }

    /**
     * Serves the streams of one output buffer, like the task that owns it on a worker.
     */
    public final class Producer
    {
        private final URI location;
        private final OutputBuffer buffer;
        private final OutputBufferId bufferId;
        private volatile String nodeInstanceId;
        private final AtomicLong taskInstanceId = new AtomicLong(1);
        private final TestingTaskOutput taskOutput;
        private final Set<LoopbackStream> openStreams = ConcurrentHashMap.newKeySet();
        private volatile boolean unavailable;
        private volatile boolean unanswered;
        // bytes of the next page batch to pass before the stream breaks, or -1
        private final AtomicInteger resetInNextPageBatch = new AtomicInteger(-1);
        private final AtomicBoolean corruptNextPageBatch = new AtomicBoolean();
        private volatile CountDownLatch pageBatchesReleased = new CountDownLatch(0);
        private volatile boolean dropCloseFrames;
        private final AtomicInteger destroyFailures = new AtomicInteger();
        private final AtomicInteger destroyRequests = new AtomicInteger();

        private Producer(URI location, OutputBuffer buffer, OutputBufferId bufferId, String nodeInstanceId)
        {
            this.location = requireNonNull(location, "location is null");
            this.buffer = requireNonNull(buffer, "buffer is null");
            this.bufferId = requireNonNull(bufferId, "bufferId is null");
            this.nodeInstanceId = requireNonNull(nodeInstanceId, "nodeInstanceId is null");
            this.taskOutput = new TestingTaskOutput(buffer, bufferId);
        }

        /**
         * The node restarts as a new instance, which rejects streams addressed to the old one.
         */
        public void restartNode(String nodeInstanceId)
        {
            this.nodeInstanceId = requireNonNull(nodeInstanceId, "nodeInstanceId is null");
        }

        /**
         * Another instance of the task takes over the output buffer.
         */
        public void replaceTask()
        {
            taskInstanceId.incrementAndGet();
        }

        public void failTask()
        {
            taskOutput.fail();
        }

        /**
         * The server answers new streams with 503 while unavailable.
         */
        public void setUnavailable(boolean unavailable)
        {
            this.unavailable = unavailable;
        }

        /**
         * The server accepts new streams but never answers them, so none of them opens.
         */
        public void stopAnswering()
        {
            unanswered = true;
        }

        /**
         * Breaks the stream that writes the next page batch, after this many bytes of the batch frame.
         */
        public void resetInNextPageBatch(int bytes)
        {
            resetInNextPageBatch.set(bytes);
        }

        /**
         * Flips a byte of the checksum of the next page batch.
         */
        public void corruptNextPageBatch()
        {
            corruptNextPageBatch.set(true);
        }

        /**
         * Holds back the page batches of the streams, like a slow network, until {@link #releasePageBatches}.
         * The credit for their pages is granted, and the client does not receive them.
         */
        public void holdPageBatches()
        {
            pageBatchesReleased = new CountDownLatch(1);
        }

        public void releasePageBatches()
        {
            pageBatchesReleased.countDown();
        }

        /**
         * Loses the {@code CLOSE} frames of the clients in transit. The client's frames still end.
         */
        public void dropCloseFrames()
        {
            dropCloseFrames = true;
        }

        /**
         * Fails this many of the next requests to delete the buffer, like a broken connection.
         */
        public void failNextDestroys(int count)
        {
            destroyFailures.set(count);
        }

        public int destroyRequests()
        {
            return destroyRequests.get();
        }

        /**
         * Breaks every open stream.
         */
        public void resetStreams()
        {
            openStreams.forEach(LoopbackStream::reset);
        }

        private void serve(LoopbackStream stream, String expectedNodeInstanceId, long resumeSequenceId)
        {
            // like a server that never sends the response headers, and ends nothing until the client cancels
            if (unanswered) {
                return;
            }
            if (unavailable) {
                stream.end(new RetryableResponseException(SERVICE_UNAVAILABLE, location));
                return;
            }
            String nodeInstanceId = this.nodeInstanceId;
            if (!nodeInstanceId.equals(expectedNodeInstanceId)) {
                stream.end(new NodeInstanceMismatchException(location, Optional.of(nodeInstanceId)));
                return;
            }

            openStreams.add(stream);
            try {
                // like a server, which learns the client's idle timeout from the request, and resets the stream of a reader that does not end
                OptionalLong clientIdleTimeoutMillis = idleTimeout.isZero() ? OptionalLong.empty() : OptionalLong.of((long) Math.ceil(idleTimeout.getValue(MILLISECONDS)));
                long keepAliveIntervalMillis = ExchangeStreamProducer.keepAliveIntervalMillis(clientIdleTimeoutMillis, SERVER_STREAM_IDLE_TIMEOUT, SERVER_IDLE_TIMEOUT);
                ExchangeStreamProducer producer = new ExchangeStreamProducer(
                        taskOutput,
                        resumeSequenceId,
                        dataIntegrityVerificationEnabled,
                        ResultsInterceptor.NONE,
                        keepAliveIntervalMillis,
                        maxPageBytes,
                        new ExchangeStreamStats(),
                        stream::abort);
                if (!stream.open(String.valueOf(taskInstanceId.get()), keepAliveIntervalMillis)) {
                    return;
                }
                producer.serve(stream.input, stream.output);
                stream.end(null);
            }
            catch (IOException | RuntimeException e) {
                stream.end(e);
            }
            finally {
                openStreams.remove(stream);
            }
        }
    }

    /**
     * One stream between a client and a producer.
     */
    private final class LoopbackStream
            implements ExchangeStream
    {
        private final Producer producer;
        private final ExchangeStreamListener listener;
        private final TestingClientFrameInput input = new TestingClientFrameInput();
        private final ProducerOutput output;
        private final AtomicBoolean ended = new AtomicBoolean();
        // the reason the stream broke, which ends it however the producer finishes
        private volatile Throwable failure;
        private volatile boolean cancelled;

        private LoopbackStream(Producer producer, ExchangeStreamListener listener)
        {
            this.producer = requireNonNull(producer, "producer is null");
            this.listener = requireNonNull(listener, "listener is null");
            this.output = new ProducerOutput(ExchangeStreamFrameDecoder.forProducerFrames(listener, dataIntegrityVerificationEnabled, maxPageBytes));
        }

        @Override
        public void sendControl(ByteBuffer frame)
        {
            byte[] bytes = new byte[frame.remaining()];
            frame.duplicate().get(bytes);
            boolean close = frameType(frame) == CLOSE;
            if (!close || !producer.dropCloseFrames) {
                input.send(Slices.wrappedBuffer(bytes));
            }
            if (close) {
                // the client ends its frames after a close
                input.end();
            }
        }

        @Override
        public void cancel()
        {
            cancelled = true;
            input.end();
        }

        private void reset()
        {
            breakStream(new IOException("Exchange stream reset"));
        }

        private boolean abort(Throwable failure)
        {
            breakStream(failure);
            return true;
        }

        private void breakStream(Throwable failure)
        {
            if (this.failure == null) {
                this.failure = failure;
            }
            input.end();
        }

        /**
         * Reports the stream accepted, and returns false if the client cancelled it already.
         */
        private boolean open(String taskInstanceId, long keepAliveIntervalMillis)
        {
            if (cancelled) {
                end(null);
                return false;
            }
            listener.onOpen(taskInstanceId, keepAliveIntervalMillis);
            return true;
        }

        private void end(Throwable producerFailure)
        {
            input.end();
            if (cancelled || !ended.compareAndSet(false, true)) {
                return;
            }
            Throwable failure = this.failure;
            if (failure == null) {
                failure = producerFailure;
            }
            if (failure == null) {
                failure = new EOFException("Exchange stream ended");
            }
            listener.onError(failure);
        }

        /**
         * The producer's output, decoded for the client as it is written. The producer writes each
         * frame as its header, with the body of a small frame, followed by any pages, which lets
         * faults find page batches.
         */
        private final class ProducerOutput
                extends OutputStream
        {
            private final ExchangeStreamFrameDecoder decoder;
            private long frameRemaining;
            private boolean pageBatch;
            private long pageBatchWritten;
            private int resetAfter = -1;

            private ProducerOutput(ExchangeStreamFrameDecoder decoder)
            {
                this.decoder = requireNonNull(decoder, "decoder is null");
            }

            @Override
            public void write(int value)
                    throws IOException
            {
                write(new byte[] {(byte) value}, 0, 1);
            }

            @Override
            public void write(byte[] buffer, int offset, int length)
                    throws IOException
            {
                if (cancelled || failure != null) {
                    throw new IOException("Exchange stream reset");
                }
                if (length == 0) {
                    return;
                }
                if (frameRemaining == 0) {
                    startFrame(buffer, offset, length);
                    if (pageBatch) {
                        awaitPageBatchRelease();
                    }
                }

                int passed = length;
                if (pageBatch && resetAfter >= 0) {
                    passed = (int) min(length, max(0, resetAfter - pageBatchWritten));
                }
                deliver(Slices.wrappedBuffer(buffer, offset, passed));
                frameRemaining -= length;
                if (pageBatch) {
                    pageBatchWritten += length;
                }
                if (passed < length) {
                    reset();
                    throw new IOException("Exchange stream reset");
                }
            }

            private void startFrame(byte[] buffer, int offset, int length)
            {
                checkState(length >= FRAME_HEADER_SIZE, "frame header written in parts");
                Slice header = Slices.wrappedBuffer(buffer, offset, length);
                frameRemaining = frameBytes(header);
                pageBatch = isPageBatch(header);
                pageBatchWritten = 0;
                resetAfter = -1;
                if (pageBatch) {
                    resetAfter = producer.resetInNextPageBatch.getAndSet(-1);
                    if (producer.corruptNextPageBatch.getAndSet(false)) {
                        buffer[offset + PAGE_BATCH_CHECKSUM_OFFSET] ^= 1;
                    }
                }
            }

            private void awaitPageBatchRelease()
                    throws IOException
            {
                try {
                    producer.pageBatchesReleased.await();
                }
                catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new InterruptedIOException("Interrupted while holding a page batch");
                }
                if (cancelled || failure != null) {
                    throw new IOException("Exchange stream reset");
                }
            }

            private void deliver(Slice bytes)
                    throws IOException
            {
                if (bytes.length() == 0) {
                    return;
                }
                try {
                    decoder.decode(bytes.toByteBuffer());
                }
                catch (RuntimeException e) {
                    // like a transport, a failure decoding or handling a frame breaks the stream
                    breakStream(e);
                    throw new IOException("Exchange stream failed", e);
                }
            }
        }
    }
}
