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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Ticker;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.log.Logger;
import io.airlift.slice.Slice;
import io.airlift.units.Duration;
import io.trino.execution.buffer.ExchangeStreamFrameDecoder.ClientFrameListener;
import io.trino.execution.buffer.ExchangeStreamFrameDecoder.ProtocolViolationException;
import io.trino.execution.buffer.ExchangeStreamStats.StreamEnd;
import jakarta.annotation.Nullable;

import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.InterruptedIOException;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.OptionalLong;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.LongStream;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Throwables.getCausalChain;
import static com.google.common.math.LongMath.saturatedMultiply;
import static com.google.common.util.concurrent.Futures.getDone;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static com.google.common.util.concurrent.Uninterruptibles.joinUninterruptibly;
import static io.airlift.concurrent.Threads.virtualThreadsNamed;
import static io.airlift.units.Duration.succinctNanos;
import static io.trino.execution.buffer.ExchangeStreamFrames.MAX_PAGE_BYTES;
import static io.trino.execution.buffer.ExchangeStreamFrames.encodeComplete;
import static io.trino.execution.buffer.ExchangeStreamFrames.encodeKeepAliveAck;
import static io.trino.execution.buffer.ExchangeStreamFrames.encodeNotify;
import static io.trino.execution.buffer.ExchangeStreamFrames.encodePageBatch;
import static io.trino.execution.buffer.ExchangeStreamFrames.encodeStreamFailed;
import static io.trino.execution.buffer.ExchangeStreamStats.StreamEnd.CLIENT_CLOSED;
import static io.trino.execution.buffer.ExchangeStreamStats.StreamEnd.CLIENT_DISCONNECTED;
import static io.trino.execution.buffer.ExchangeStreamStats.StreamEnd.CLIENT_TIMED_OUT;
import static io.trino.execution.buffer.ExchangeStreamStats.StreamEnd.COMPLETED;
import static io.trino.execution.buffer.ExchangeStreamStats.StreamEnd.FAILED;
import static io.trino.execution.buffer.ExchangeStreamStats.StreamEnd.PROTOCOL_VIOLATION;
import static io.trino.execution.buffer.ExchangeStreamStats.StreamEnd.REPLACED;
import static io.trino.execution.buffer.ExchangeStreamStats.StreamEnd.TASK_FAILED;
import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static io.trino.spi.StandardErrorCode.REMOTE_TASK_FAILED;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;

/**
 * Serves one exchange stream from a client buffer of a task output buffer. A virtual thread
 * reads the client's frames: a {@code GRANT} or {@code KEEPALIVE} acknowledges the pages before
 * its sequence id, a {@code GRANT} raises the credit, a {@code KEEPALIVE} asks for a
 * {@code KEEPALIVE_ACK}, and a {@code CLOSE} acknowledges the pages before its sequence id and
 * destroys the client buffer. A {@code CLOSE} that acknowledges every page of a stream that sent
 * {@code COMPLETE} leaves the buffer to the client, which deletes it with a separate request, as a
 * client that pulls pages does, so the task finishes only once its client is done with the buffer;
 * a client that closed with pages missing, before it read the {@code COMPLETE}, may not delete it.
 * A client still deletes the buffer after every {@code CLOSE}, since an early {@code CLOSE} that
 * acknowledges every page, such as one at sequence id 0 of an empty buffer, can cross the
 * {@code COMPLETE} and leave the buffer in place.
 * A frame after {@code CLOSE}, an acknowledgement of a page not yet sent, or a negative sequence
 * id or credit fails the stream. The thread serving the stream writes the producer's frames:
 * <ul>
 * <li>the ready pages that fit in the credit, as one {@code PAGE_BATCH}; pages that arrive while a
 * batch is being written go out together in the next batch;</li>
 * <li>one {@code NOTIFY} for a ready page that does not fit, until the credit or the sequence id
 * changes;</li>
 * <li>{@code COMPLETE} once every page is sent and the buffer will have no more;</li>
 * <li>{@code STREAM_FAILED} when the task is failed or failing, which ends the stream;</li>
 * <li>{@code KEEPALIVE_ACK} for a client {@code KEEPALIVE} that arrives while nothing else is
 * written, and after the keepalive interval without a write, which keeps the stream under the
 * idle timeouts of the client and the server, until the stream completes or its client closes.</li>
 * </ul>
 * A batch holds pages up to 2 MiB, or up to the largest page the client accepts if that is
 * smaller, and a larger page goes out alone. A page larger than the client accepts, or than a
 * frame can carry, is only announced, so the client fails without receiving it. A client whose
 * frames break the protocol learns of it from a {@code STREAM_FAILED} with an internal error,
 * since it would send the same frames on a new stream.
 * <p>
 * Credit is counted in serialized page bytes, and the pages sent stay in the client buffer until
 * the client acknowledges them, so a client whose stream breaks can open a new one that resumes
 * from the first page it did not receive. A stream that ends without a {@code CLOSE} leaves the
 * client buffer as it is, like an abandoned read. The client sends a frame at least every
 * keepalive interval, so a stream that hears nothing from it for three intervals ends, since its
 * client is gone or its frames are lost.
 * <p>
 * The response ends only after the client ends its frames, because the server resets a stream
 * whose request is still open when its response ends, and the client could miss the last frames.
 * After a {@code CLOSE} or {@code STREAM_FAILED} the producer writes nothing more and waits up to
 * three keepalive intervals for the end of the client's frames; after frames that break the
 * protocol, the reader discards the rest of them. A stream that wrote {@code STREAM_FAILED} then
 * ends cleanly, since a reset could overtake the frame.
 * <p>
 * The reader thread never outlives {@link #serve}: the server reuses the request input for a
 * later request on the same connection, and a reader left blocked in it would take that
 * request's frames. A read of the input must fail when its thread is interrupted, as the
 * server's does; a reader that does not end soon after aborts the response, so the server resets
 * the stream and discards the input. A response that cannot be aborted does not end while the
 * reader lives.
 * <p>
 * The client buffer serves only the newest stream of its client, so a stream that its client
 * replaced ends at its next read, rather than take the pages its successor waits for. So does a
 * stream that opened before its client acknowledged pages past its start, and arrived after.
 */
public final class ExchangeStreamProducer
{
    private static final Logger log = Logger.get(ExchangeStreamProducer.class);

    private static final long MAX_BATCH_BYTES = 2 * 1024 * 1024;
    // when neither side has an idle timeout, the keepalive only detects a peer that is gone
    private static final long UNBOUNDED_KEEPALIVE_INTERVAL_MILLIS = 10_000;
    private static final long MIN_KEEPALIVE_INTERVAL_MILLIS = 1;
    // an interrupted read of the server's request input ends at once, so a reader still running after this is stuck
    private static final Duration READER_END_TIMEOUT = new Duration(10, SECONDS);
    private static final String TASK_FAILED_MESSAGE = "Task producing the exchange stream failed";
    private static final ThreadFactory READER_THREADS = virtualThreadsNamed("exchange-stream-reader#v%s");
    // a stream opened later has a larger id, which the client buffer uses to serve only the newest stream of its client
    private static final AtomicLong NEXT_READER_ID = new AtomicLong();

    /**
     * The client buffer of a task output buffer that a stream serves, and the task that fills it.
     * Its {@code toString} names the task and the buffer, for the stream's logs.
     */
    public interface TaskOutput
    {
        /**
         * @see OutputBuffer#readAhead
         */
        ListenableFuture<BufferResult> readAhead(long readerId, long sequenceId, long maxBytes);

        /**
         * @see OutputBuffer#acknowledge
         */
        void acknowledge(long sequenceId);

        /**
         * @see OutputBuffer#destroy(PipelinedOutputBuffers.OutputBufferId)
         */
        void destroy();

        boolean isTaskFailedOrFailing();

        /**
         * Calls the listener after the task state changes.
         */
        void addTaskStateChangeListener(Runnable listener);
    }

    /**
     * Runs before each page batch and before the completion is written, and may fail or delay the stream.
     */
    @FunctionalInterface
    public interface ResultsInterceptor
    {
        ResultsInterceptor NONE = _ -> {};

        /**
         * @param clientDone completes once the client ended its frames or is gone, which should end a delay
         */
        void beforeResults(ListenableFuture<?> clientDone)
                throws IOException;
    }

    /**
     * Aborts the response of a stream whose reader did not end, so the server resets the stream,
     * and gives the request input, which the reader may still read, to no later request.
     */
    @FunctionalInterface
    public interface ResponseAborter
    {
        /**
         * @return whether the response is aborted; if not, the stream waits for the reader to end
         */
        boolean abort(Throwable failure);
    }

    private final TaskOutput taskOutput;
    private final long readerId = NEXT_READER_ID.getAndIncrement();
    private final long resumeSequenceId;
    private final boolean dataIntegrityVerificationEnabled;
    private final ResultsInterceptor resultsInterceptor;
    private final long keepAliveIntervalNanos;
    // a client that sends no frame for this long is gone
    private final long clientTimeoutNanos;
    // the largest page the client accepts, and the largest batch of several pages
    private final long maxPageBytes;
    private final long maxBatchBytes;
    private final ExchangeStreamStats stats;
    private final ResponseAborter responseAborter;
    private final Duration readerEndTimeout;
    private final Ticker ticker;
    private final SettableFuture<Void> clientDoneFuture = SettableFuture.create();

    // reader thread only
    private long acknowledgedSequenceId;
    private boolean closeReceived;

    @GuardedBy("this")
    private long grantedBytes;
    // the client sent a CLOSE, and sends nothing more
    @GuardedBy("this")
    private boolean clientClosed;
    // the CLOSE acknowledged the COMPLETE sent, rather than crossed it
    @GuardedBy("this")
    private boolean closeAcknowledgedComplete;
    // the client ended its frames, or failed
    @GuardedBy("this")
    private boolean clientDone;
    // the client's frames ended in a failed read rather than at their end, so a COMPLETE sent may not have reached it
    @GuardedBy("this")
    private boolean clientInputBroken;
    @GuardedBy("this")
    @Nullable
    private Throwable clientFailure;
    // the client's frames broke the protocol, and the reader discards the rest of them
    @GuardedBy("this")
    @Nullable
    private ProtocolViolationException protocolViolation;
    // the client sent a KEEPALIVE that no write has answered yet
    @GuardedBy("this")
    private boolean keepAliveRequested;
    // counts the events the writer waits for, so it misses none that happen while it is busy
    @GuardedBy("this")
    private long events;

    private volatile long lastClientFrameNanos;
    // set when the stream ends, so the reader stops reading
    private volatile boolean readerReleased;

    // written by the writer thread before the pages are sent, and read by the reader thread to
    // reject an acknowledgement of a page that was not sent
    private volatile long sentSequenceId;
    // set by the writer thread before COMPLETE is sent, so a CLOSE that acknowledges it leaves the buffer to the client's delete
    private volatile boolean completeSent;
    // writer thread only
    private long sentBytes;
    @Nullable
    private ListenableFuture<BufferResult> read;
    private long readMaxBytes;
    // the read was done when it was issued, so an empty result of it is not read again at once
    private boolean readDoneWhenIssued;
    private long lastWriteNanos;
    private long framesWritten;
    // the sequence id and credit of the last NOTIFY, which is not repeated until either changes
    private long notifiedSequenceId = -1;
    private long notifiedGrantedBytes = -1;

    /**
     * Opens a stream that starts at the resume sequence id. The first read is issued here, so a
     * buffer that cannot be read ahead fails the open. The pages before the resume sequence id
     * are acknowledged once the stream is served, so a task that cannot take the acknowledgement
     * fails the stream after its headers, which name the task instance.
     *
     * @param keepAliveIntervalMillis the longest time without a write, and the longest the client goes without sending a frame; see {@link #keepAliveIntervalMillis}
     * @param maxPageBytes the largest page the client accepts
     */
    public ExchangeStreamProducer(TaskOutput taskOutput, long resumeSequenceId, boolean dataIntegrityVerificationEnabled, ResultsInterceptor resultsInterceptor, long keepAliveIntervalMillis, long maxPageBytes, ExchangeStreamStats stats, ResponseAborter responseAborter)
    {
        this(taskOutput, resumeSequenceId, dataIntegrityVerificationEnabled, resultsInterceptor, keepAliveIntervalMillis, maxPageBytes, stats, responseAborter, READER_END_TIMEOUT, Ticker.systemTicker());
    }

    @VisibleForTesting
    ExchangeStreamProducer(TaskOutput taskOutput, long resumeSequenceId, boolean dataIntegrityVerificationEnabled, ResultsInterceptor resultsInterceptor, long keepAliveIntervalMillis, long maxPageBytes, ExchangeStreamStats stats, ResponseAborter responseAborter, Duration readerEndTimeout, Ticker ticker)
    {
        this.taskOutput = requireNonNull(taskOutput, "taskOutput is null");
        checkArgument(resumeSequenceId >= 0, "resumeSequenceId is negative");
        this.resumeSequenceId = resumeSequenceId;
        this.dataIntegrityVerificationEnabled = dataIntegrityVerificationEnabled;
        this.resultsInterceptor = requireNonNull(resultsInterceptor, "resultsInterceptor is null");
        checkArgument(keepAliveIntervalMillis > 0, "keepAliveIntervalMillis is not positive");
        // a client may ask for any idle timeout, so the timeouts saturate rather than overflow
        this.keepAliveIntervalNanos = MILLISECONDS.toNanos(keepAliveIntervalMillis);
        this.clientTimeoutNanos = saturatedMultiply(keepAliveIntervalNanos, 3);
        checkArgument(maxPageBytes > 0, "maxPageBytes is not positive");
        // a page larger than a frame can carry is only announced, like a page larger than the client accepts
        this.maxPageBytes = min(maxPageBytes, MAX_PAGE_BYTES);
        this.maxBatchBytes = min(MAX_BATCH_BYTES, this.maxPageBytes);
        this.stats = requireNonNull(stats, "stats is null");
        this.responseAborter = requireNonNull(responseAborter, "responseAborter is null");
        this.readerEndTimeout = requireNonNull(readerEndTimeout, "readerEndTimeout is null");
        this.ticker = requireNonNull(ticker, "ticker is null");

        sentSequenceId = resumeSequenceId;
        read = taskOutput.readAhead(readerId, resumeSequenceId, 1);
        readMaxBytes = 1;
        readDoneWhenIssued = read.isDone();
    }

    /**
     * The keepalive interval of a stream in milliseconds, which the server sends the client when
     * the stream opens: a third of the shorter of the client's idle timeout and the server's HTTP/2
     * stream idle timeout, so that each side writes several times within either timeout, and at
     * least a millisecond. Like the server, a zero stream idle timeout falls back to the server's
     * idle timeout of a connection. A zero timeout, like no client timeout, does not bound the
     * interval.
     */
    public static long keepAliveIntervalMillis(OptionalLong clientIdleTimeoutMillis, Duration serverStreamIdleTimeout, Duration serverIdleTimeout)
    {
        requireNonNull(clientIdleTimeoutMillis, "clientIdleTimeoutMillis is null");
        requireNonNull(serverStreamIdleTimeout, "serverStreamIdleTimeout is null");
        requireNonNull(serverIdleTimeout, "serverIdleTimeout is null");
        Duration effectiveServerStreamIdleTimeout = serverStreamIdleTimeout.isZero() ? serverIdleTimeout : serverStreamIdleTimeout;
        OptionalLong shortestTimeoutMillis = LongStream.concat(clientIdleTimeoutMillis.stream(), LongStream.of(toMillisSaturated(effectiveServerStreamIdleTimeout)))
                .filter(timeout -> timeout > 0)
                .min();
        if (shortestTimeoutMillis.isEmpty()) {
            return UNBOUNDED_KEEPALIVE_INTERVAL_MILLIS;
        }
        return max(shortestTimeoutMillis.orElseThrow() / 3, MIN_KEEPALIVE_INTERVAL_MILLIS);
    }

    /**
     * The duration in whole milliseconds, rounded up so a positive duration stays positive, and
     * saturated at the largest long.
     */
    private static long toMillisSaturated(Duration duration)
    {
        // a cast of a double to a long saturates
        return (long) Math.ceil(duration.getValue(MILLISECONDS));
    }

    /**
     * The largest batch of several pages this stream sends.
     */
    public long getMaxBatchBytes()
    {
        return maxBatchBytes;
    }

    /**
     * Serves the stream until it ends: reads the client's frames from the input on a virtual
     * thread, and writes frames to the output on the calling thread. Returns only after the reader
     * thread has ended.
     */
    public void serve(InputStream input, OutputStream output)
            throws IOException
    {
        requireNonNull(input, "input is null");
        requireNonNull(output, "output is null");

        // the task keeps its state listeners until it ends, so the listener lets go of this stream once it ends
        AtomicReference<ExchangeStreamProducer> stateListenerTarget = new AtomicReference<>(this);
        taskOutput.addTaskStateChangeListener(() -> {
            ExchangeStreamProducer producer = stateListenerTarget.get();
            if (producer != null) {
                producer.wakeUp();
            }
        });
        read.addListener(this::wakeUp, directExecutor());
        lastClientFrameNanos = ticker.read();
        Thread reader = READER_THREADS.newThread(() -> readClientFrames(input));
        reader.start();
        stats.streamStarted();
        // a stream that throws failed, even once it decided how it ends, unless its client broke the protocol
        StreamEnd end = FAILED;
        try {
            end = writeFrames(output);
        }
        catch (IOException e) {
            // EOF exception occurs when the client disconnects while writing data
            // This is not a "server" problem so we don't want to log this
            List<Throwable> causes = getCausalChain(e);
            if (causes.stream().noneMatch(EOFException.class::isInstance)) {
                if (causes.stream().anyMatch(ProtocolViolationException.class::isInstance)) {
                    end = PROTOCOL_VIOLATION;
                }
                throw e;
            }
            end = CLIENT_DISCONNECTED;
        }
        finally {
            stateListenerTarget.set(null);
            // an arbitrary buffer must not load pages for a read that nobody waits for
            if (read != null) {
                read.cancel(false);
                read = null;
            }
            try {
                releaseReader(reader);
            }
            finally {
                stats.streamEnded(end);
            }
        }
    }

    /**
     * Stops the reader and waits for it to end. A read blocked on the request input fails when
     * its thread is interrupted, so the reader ends even when the client is still sending. A
     * reader that does not end aborts the response, so the server resets the stream and discards
     * the input rather than give it to a later request. An exception would not do: once the
     * response is committed, the server completes it normally. If the response cannot be
     * aborted, the stream does not end while the reader lives, since a stuck stream is better
     * than a later stream losing its frames to the reader.
     */
    private void releaseReader(Thread reader)
    {
        readerReleased = true;
        reader.interrupt();
        joinUninterruptibly(reader, readerEndTimeout.toMillis(), MILLISECONDS);
        if (!reader.isAlive()) {
            return;
        }
        IllegalStateException failure = readerStuck(reader);
        log.error(failure, "Exchange stream reader of %s is stuck in a read that ignores interrupts, so the response is aborted", taskOutput);
        if (responseAborter.abort(failure)) {
            return;
        }
        while (true) {
            joinUninterruptibly(reader, readerEndTimeout.toMillis(), MILLISECONDS);
            if (!reader.isAlive()) {
                return;
            }
            log.error(readerStuck(reader), "Exchange stream reader of %s is stuck in a read that ignores interrupts, and the response cannot be aborted, so the stream waits for it", taskOutput);
        }
    }

    private IllegalStateException readerStuck(Thread reader)
    {
        IllegalStateException failure = new IllegalStateException("Exchange stream reader of %s did not end within %s after the stream ended".formatted(taskOutput, readerEndTimeout));
        failure.setStackTrace(reader.getStackTrace());
        return failure;
    }

    /**
     * @return how the stream ended
     */
    private StreamEnd writeFrames(OutputStream output)
            throws IOException
    {
        // send the response headers at once, so the client sees the stream open, and keeps it alive, before the first
        // frame; JAX-RS sends them on the first write, even an empty one, and not on a flush
        output.write(new byte[0]);
        flush(output);
        while (true) {
            long granted;
            long seenEvents;
            boolean closed;
            boolean closedAfterComplete;
            boolean ended;
            boolean inputBroken;
            boolean answerKeepAlive;
            Throwable failure;
            ProtocolViolationException violation;
            synchronized (this) {
                failure = clientFailure;
                violation = protocolViolation;
                closed = clientClosed;
                closedAfterComplete = closeAcknowledgedComplete;
                ended = clientClosed || clientDone;
                inputBroken = clientInputBroken;
                granted = grantedBytes;
                seenEvents = events;
                answerKeepAlive = keepAliveRequested;
                keepAliveRequested = false;
            }

            if (violation != null) {
                // a client that broke the protocol would send the same frames on a new stream, so it must fail rather than
                // see the stream break; a client that closed reads no more frames
                boolean reported = !completeSent && !closed;
                if (reported) {
                    write(output, encodeStreamFailed(sentSequenceId, GENERIC_INTERNAL_ERROR.toErrorCode().getCode(), "Exchange stream client broke the protocol: " + violation.getMessage()));
                }
                log.debug("Exchange stream of %s ends at sequence id %s, since its client broke the protocol: %s", taskOutput, sentSequenceId, violation.getMessage());
                // the reader discards the rest of the client's frames, and the stream ends once they end
                awaitClientDone(reported);
                return PROTOCOL_VIOLATION;
            }
            if (failure != null) {
                throw new IOException("Exchange stream client failed", failure);
            }
            // like the task failed header of a results response, a failure is reported until every page is sent
            if (!completeSent && !closed && taskOutput.isTaskFailedOrFailing()) {
                // the client is marked closed before its close destroys the buffer, so a close the failure follows is seen here
                boolean reported = !isClientClosed();
                if (reported) {
                    write(output, encodeStreamFailed(sentSequenceId, REMOTE_TASK_FAILED.toErrorCode().getCode(), TASK_FAILED_MESSAGE));
                }
                awaitClientDone(reported);
                // a failure the client did not learn of, since it closed first, leaves the stream ended by the close
                return reported ? TASK_FAILED : CLIENT_CLOSED;
            }
            if (ended) {
                awaitClientDone(false);
                // a close that crossed the COMPLETE, or a connection that broke after it, ended the stream before its client
                // read the COMPLETE
                if (completeSent && (closedAfterComplete || (!closed && !inputBroken))) {
                    return COMPLETED;
                }
                if (closed) {
                    return CLIENT_CLOSED;
                }
                return CLIENT_DISCONNECTED;
            }
            // the pages the client did not acknowledge stay for its next stream
            if (ticker.read() - lastClientFrameNanos >= clientTimeoutNanos) {
                log.debug("Exchange stream of %s ends at sequence id %s, since its client sent nothing for %s", taskOutput, sentSequenceId, succinctNanos(clientTimeoutNanos));
                return CLIENT_TIMED_OUT;
            }

            long framesWrittenBefore = framesWritten;
            boolean readAgain = false;
            if (!completeSent) {
                long credit = granted - sentBytes;
                // without credit, read a single page, so an arbitrary buffer gives this client no more than it can announce
                long maxBytes = credit > 0 ? min(credit, maxBatchBytes) : 1;
                // the credit only grows while a read is outstanding, so a larger read replaces it to take every page that fits
                if (read == null || maxBytes > readMaxBytes) {
                    if (read != null) {
                        // an uninitialized buffer holds the read until it is created, and must not issue the read replaced
                        read.cancel(false);
                    }
                    read = taskOutput.readAhead(readerId, sentSequenceId, maxBytes);
                    readMaxBytes = maxBytes;
                    readDoneWhenIssued = read.isDone();
                    // a read done at once is handled below, and a wake-up for it would cut short the wait after an empty result
                    if (!readDoneWhenIssued) {
                        read.addListener(this::wakeUp, directExecutor());
                    }
                }
                if (read.isDone()) {
                    // a newer stream may cancel the read at any moment, so the cancel is checked once the read is done and can no longer change
                    if (read.isCancelled()) {
                        log.debug("Exchange stream of %s ends at sequence id %s, since its client opened a newer stream or acknowledged pages past it", taskOutput, sentSequenceId);
                        return REPLACED;
                    }
                    readAgain = writeReadResult(output, granted);
                }
            }

            if (answerKeepAlive) {
                // a keepalive the client asked for is answered right away, unless a frame written instead answers it,
                // or the client reads no more frames
                if (framesWritten == framesWrittenBefore && !completeSent && !isClientClosed()) {
                    write(output, encodeKeepAliveAck(sentSequenceId));
                }
                continue;
            }
            // after a batch, read the pages that arrived while it was written, and after a read cut short by one that raced
            // it, read again; an event is handled first, so a close or the end of the client's frames gets no keepalive
            if (readAgain || waitForEvent(seenEvents)) {
                continue;
            }
            // the client is gone, so the stream ends without another write
            if (ticker.read() - lastClientFrameNanos >= clientTimeoutNanos) {
                continue;
            }
            // after COMPLETE or CLOSE the stream writes nothing more, and waits for the client to end its frames
            if (!completeSent && !isClientClosed() && ticker.read() - lastWriteNanos >= keepAliveIntervalNanos) {
                write(output, encodeKeepAliveAck(sentSequenceId));
            }
        }
    }

    /**
     * Writes the frame for the completed read: the pages that fit in the credit as a batch, a
     * {@code NOTIFY} for a next page that does not fit, or {@code COMPLETE} once the buffer has no
     * more pages. A client that closed reads no more frames, and gets none.
     *
     * @return whether to read again at once
     */
    private boolean writeReadResult(OutputStream output, long granted)
            throws IOException
    {
        // the client is marked closed before its close destroys the buffer, so a read the destroy completed is seen here
        if (isClientClosed()) {
            read = null;
            return false;
        }
        BufferResult result = getResult(read);
        List<Slice> pages = result.serializedPages();
        long credit = granted - sentBytes;
        int pageCount = 0;
        long batchBytes = 0;
        while (pageCount < pages.size()) {
            long pageBytes = pages.get(pageCount).length();
            // a page larger than a batch goes out alone, and a page larger than the client accepts not at all
            long limit = pageCount == 0 ? maxPageBytes : maxBatchBytes;
            if (batchBytes + pageBytes > min(credit, limit)) {
                break;
            }
            batchBytes += pageBytes;
            pageCount++;
        }

        if (pageCount > 0) {
            resultsInterceptor.beforeResults(clientDoneFuture);
            List<Slice> batch = encodePageBatch(sentSequenceId, pages.subList(0, pageCount), dataIntegrityVerificationEnabled);
            // the client may acknowledge the pages as soon as they are written
            sentSequenceId += pageCount;
            sentBytes += batchBytes;
            write(output, batch);
            stats.batchSent(pageCount, batchBytes);
            read = null;
            return true;
        }
        if (!pages.isEmpty()) {
            // the next page does not fit, so keep it until the credit grows; a client that cannot accept it fails
            if (notifiedSequenceId != sentSequenceId || notifiedGrantedBytes != granted) {
                int nextPageBytes = pages.getFirst().length();
                write(output, encodeNotify(sentSequenceId, nextPageBytes));
                notifiedSequenceId = sentSequenceId;
                notifiedGrantedBytes = granted;
                // a page larger than the client accepts is not waiting for credit, so it is no stall, and neither is a
                // page announced before the client's first grant
                if (granted > 0 && nextPageBytes <= maxPageBytes) {
                    stats.creditStalled();
                }
            }
            return false;
        }
        if (result.bufferComplete()) {
            resultsInterceptor.beforeResults(clientDoneFuture);
            // a task that failed after the last check may have completed its buffer without all its pages, so the
            // next pass reports the failure instead
            if (taskOutput.isTaskFailedOrFailing()) {
                read = null;
                return true;
            }
            completeSent = true;
            write(output, encodeComplete(sentSequenceId));
        }
        // the stream is complete, or the read was cut short: one cut short at once, which happens when the buffer is
        // destroyed or aborted, is issued again after the next event rather than spin, and one cut short later, by a
        // read that raced it, is issued again at once
        boolean readAgain = !result.bufferComplete() && !readDoneWhenIssued;
        read = null;
        return readAgain;
    }

    private void write(OutputStream output, Slice frame)
            throws IOException
    {
        output.write(frame.byteArray(), frame.byteArrayOffset(), frame.length());
        framesWritten++;
        flush(output);
    }

    private void write(OutputStream output, List<Slice> frame)
            throws IOException
    {
        for (Slice slice : frame) {
            output.write(slice.byteArray(), slice.byteArrayOffset(), slice.length());
        }
        framesWritten++;
        flush(output);
    }

    private void flush(OutputStream output)
            throws IOException
    {
        output.flush();
        lastWriteNanos = ticker.read();
    }

    /**
     * Waits for an event after the one seen, or until a keepalive is due or the client timed out. A
     * completed stream has no keepalive due.
     *
     * @return whether an event happened
     */
    private synchronized boolean waitForEvent(long seenEvents)
            throws InterruptedIOException
    {
        try {
            while (events == seenEvents) {
                // compare elapsed times, which stay correct when the clock wraps, unlike instants
                long now = ticker.read();
                long remaining = clientTimeoutNanos - (now - lastClientFrameNanos);
                if (!completeSent) {
                    remaining = min(remaining, keepAliveIntervalNanos - (now - lastWriteNanos));
                }
                if (remaining <= 0) {
                    return false;
                }
                NANOSECONDS.timedWait(this, remaining);
            }
            return true;
        }
        catch (InterruptedException _) {
            Thread.currentThread().interrupt();
            throw new InterruptedIOException("Interrupted while waiting to write to exchange stream");
        }
    }

    /**
     * Waits until the client ends its frames or fails, so the response does not end while the
     * request is open, and fails the stream if the client failed, or broke the protocol without
     * learning of it. A stream that wrote {@code STREAM_FAILED} ends cleanly, since a reset could
     * overtake the frame. A client that does not end its frames in time is gone.
     *
     * @param failureWritten whether a {@code STREAM_FAILED} was written
     */
    private synchronized void awaitClientDone(boolean failureWritten)
            throws IOException
    {
        long start = ticker.read();
        try {
            while (!clientDone) {
                long remaining = clientTimeoutNanos - (ticker.read() - start);
                if (remaining <= 0) {
                    throw new IOException("Exchange stream client did not end its frames within " + succinctNanos(clientTimeoutNanos));
                }
                NANOSECONDS.timedWait(this, remaining);
            }
        }
        catch (InterruptedException _) {
            Thread.currentThread().interrupt();
            throw new InterruptedIOException("Interrupted while waiting for the exchange stream client to end");
        }
        if (clientFailure != null) {
            throw new IOException("Exchange stream client failed", clientFailure);
        }
        if (protocolViolation != null && !failureWritten) {
            throw new IOException("Exchange stream client failed", protocolViolation);
        }
    }

    private synchronized boolean isClientClosed()
    {
        return clientClosed;
    }

    private synchronized void wakeUp()
    {
        events++;
        notifyAll();
    }

    private void readClientFrames(InputStream input)
    {
        ExchangeStreamFrameDecoder decoder = ExchangeStreamFrameDecoder.forClientFrames(new ClientFrameListener()
        {
            @Override
            public void onGrant(long ackSequenceId, long grantedBytes)
            {
                if (readerReleased) {
                    return;
                }
                checkNotClosed();
                acknowledge(ackSequenceId);
                grant(grantedBytes);
            }

            @Override
            public void onKeepAlive(long ackSequenceId)
            {
                if (readerReleased) {
                    return;
                }
                checkNotClosed();
                acknowledge(ackSequenceId);
                markKeepAliveRequested();
            }

            @Override
            public void onClose(long ackSequenceId)
            {
                if (readerReleased) {
                    return;
                }
                checkNotClosed();
                closeReceived = true;
                // a client that read the COMPLETE acknowledges every page, and deletes the client buffer itself, so the
                // task stays until its delete, which cannot then arrive after the task is gone and create it again; a
                // close that crossed the COMPLETE may come from a client that will not delete it
                boolean acknowledgesComplete = completeSent && ackSequenceId == sentSequenceId;
                // the writer sends nothing more, even a task failure it sees while the client buffer is destroyed
                markClientClosed(acknowledgesComplete);
                try {
                    acknowledge(ackSequenceId);
                }
                finally {
                    // the client buffer is destroyed even when the acknowledgement is invalid
                    if (!acknowledgesComplete) {
                        taskOutput.destroy();
                    }
                }
            }
        });

        // the client sends only frames of 16 and 24 bytes
        byte[] buffer = new byte[256];
        try {
            // a client resuming at a sequence id received every page before it; a new client has
            // received nothing, and its buffer may not exist yet, so it acknowledges nothing
            if (!readerReleased) {
                acknowledge(resumeSequenceId);
            }
            // frames that arrive after the stream ended are not this stream's to act on, since its client may have a newer stream
            while (!readerReleased) {
                int length = input.read(buffer);
                if (length < 0) {
                    decoder.finish();
                    markClientDone(null);
                    return;
                }
                lastClientFrameNanos = ticker.read();
                decoder.decode(ByteBuffer.wrap(buffer, 0, length));
            }
            markClientDone(null);
        }
        catch (ProtocolViolationException e) {
            // the writer reports the violation, and the response must not end while the client still sends, since the
            // server would reset the stream before the client reads the failure, so the rest of the frames are discarded
            markProtocolViolation(e);
            discardClientFrames(input, buffer);
        }
        catch (IOException _) {
            // the client is gone, or the stream ended and interrupted the read, and the pages
            // the client did not acknowledge stay for its next stream
            markClientInputBroken();
        }
        catch (Throwable t) {
            markClientDone(t);
            if (t instanceof Error error) {
                throw error;
            }
        }
    }

    private void discardClientFrames(InputStream input, byte[] buffer)
    {
        try {
            while (!readerReleased) {
                if (input.read(buffer) < 0) {
                    break;
                }
            }
        }
        catch (IOException _) {
            // the client is gone, or the stream ended and interrupted the read
        }
        finally {
            // the writer waits for the client to be done, even if the read fails otherwise
            markClientDone(null);
        }
    }

    private void checkNotClosed()
    {
        if (closeReceived) {
            throw new ProtocolViolationException("Exchange stream client sent a frame after CLOSE");
        }
    }

    private void acknowledge(long ackSequenceId)
    {
        if (ackSequenceId < 0) {
            throw new ProtocolViolationException("Exchange stream client acknowledged negative sequence id " + ackSequenceId);
        }
        if (ackSequenceId > acknowledgedSequenceId) {
            if (ackSequenceId > sentSequenceId) {
                throw new ProtocolViolationException("Exchange stream client acknowledged sequence id %s, but only pages before %s were sent".formatted(ackSequenceId, sentSequenceId));
            }
            taskOutput.acknowledge(ackSequenceId);
            acknowledgedSequenceId = ackSequenceId;
        }
    }

    private synchronized void grant(long newGrantedBytes)
    {
        if (newGrantedBytes < 0) {
            throw new ProtocolViolationException("Exchange stream client granted negative credit " + newGrantedBytes);
        }
        // grants may arrive out of order, so the credit is the largest total granted
        if (newGrantedBytes > grantedBytes) {
            grantedBytes = newGrantedBytes;
            wakeUp();
        }
    }

    private synchronized void markKeepAliveRequested()
    {
        keepAliveRequested = true;
        wakeUp();
    }

    private synchronized void markClientClosed(boolean acknowledgedComplete)
    {
        clientClosed = true;
        closeAcknowledgedComplete = acknowledgedComplete;
        wakeUp();
    }

    private synchronized void markProtocolViolation(ProtocolViolationException violation)
    {
        protocolViolation = violation;
        wakeUp();
    }

    private synchronized void markClientInputBroken()
    {
        // a read the end of the stream interrupted sets it too, but only after the stream decided how it ended
        clientInputBroken = true;
        markClientDone(null);
    }

    private synchronized void markClientDone(@Nullable Throwable failure)
    {
        if (!clientDone) {
            clientDone = true;
            clientFailure = failure;
            clientDoneFuture.set(null);
            wakeUp();
        }
    }

    private static BufferResult getResult(ListenableFuture<BufferResult> read)
            throws IOException
    {
        try {
            return getDone(read);
        }
        catch (ExecutionException e) {
            throw new IOException("Reading the output buffer failed", e.getCause());
        }
    }
}
