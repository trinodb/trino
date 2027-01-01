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
package io.trino.server.remotetask;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableListMultimap;
import io.airlift.http.client.ResponseTooLargeException;
import io.airlift.http.client.testing.TestingHttpClient;
import io.airlift.http.client.testing.TestingResponse;
import io.airlift.json.JsonCodec;
import io.airlift.units.Duration;
import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintContributionBatch;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintProtocol;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.URI;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executor;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

import static com.google.common.base.Throwables.getStackTraceAsString;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static com.google.common.util.concurrent.MoreExecutors.newDirectExecutorService;
import static io.airlift.http.client.HeaderNames.CONTENT_TYPE;
import static io.airlift.http.client.HttpStatus.INTERNAL_SERVER_ERROR;
import static io.airlift.http.client.HttpStatus.OK;
import static io.airlift.http.client.HttpStatus.SERVICE_UNAVAILABLE;
import static io.airlift.tracing.Tracing.noopTracer;
import static io.trino.server.InternalHeaders.TRINO_RUNTIME_CONSTRAINT_SEQUENCE_HEADER;
import static io.trino.testing.assertions.Assert.assertEventually;
import static java.lang.Math.min;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;

final class TestRuntimeConstraintFetcher
{
    private static final TaskId TASK_ID = new TaskId(new StageId("query", 0), 0, 0);
    private static final JsonCodec<RuntimeConstraintContributionBatch> CODEC = JsonCodec.jsonCodec(RuntimeConstraintContributionBatch.class);

    @Test
    void testStatusUpdateWaitsForPendingResponseCallback()
    {
        Queue<Runnable> callbacks = new ArrayDeque<>();
        List<Long> acknowledgements = new ArrayList<>();
        try (var executor = newSingleThreadScheduledExecutor();
                var httpExecutor = newDirectExecutorService();
                var client = new TestingHttpClient(request -> {
                    long acknowledgement = Long.parseLong(request.getHeader(TRINO_RUNTIME_CONSTRAINT_SEQUENCE_HEADER));
                    acknowledgements.add(acknowledgement);
                    return batchResponse(min(acknowledgement + 1, 2));
                }, httpExecutor)) {
            RuntimeConstraintFetcher fetcher = createFetcher(
                    callbacks::add,
                    client,
                    new Duration(10, SECONDS),
                    executor,
                    new RecordingSink(),
                    () -> {});
            fetcher.start();
            fetcher.updateSequenceAndFetchIfNecessary(1);
            assertThat(acknowledgements).containsExactly(0L);
            assertThat(callbacks).hasSize(1);

            // HTTP has completed, but its batch has not reached the coordinator yet.
            fetcher.updateSequenceAndFetchIfNecessary(2);
            assertThat(acknowledgements).containsExactly(0L);
            while (!callbacks.isEmpty()) {
                callbacks.remove().run();
            }
            assertThat(acknowledgements).containsExactly(0L, 1L, 2L);
            assertThat(fetcher.getSequence()).isEqualTo(2);
        }
    }

    @Test
    void testTransientFailureIsRetriedAfterBackoff()
    {
        List<Long> acknowledgements = new CopyOnWriteArrayList<>();
        List<Long> requestTimes = new CopyOnWriteArrayList<>();
        AtomicInteger remainingFailures = new AtomicInteger(2);
        AtomicInteger contributionsReceived = new AtomicInteger();
        RecordingSink sink = new RecordingSink();
        try (var errorExecutor = newSingleThreadScheduledExecutor();
                var httpExecutor = newDirectExecutorService();
                var client = new TestingHttpClient(request -> {
                    requestTimes.add(System.nanoTime());
                    long acknowledgement = Long.parseLong(request.getHeader(TRINO_RUNTIME_CONSTRAINT_SEQUENCE_HEADER));
                    acknowledgements.add(acknowledgement);
                    if (remainingFailures.getAndDecrement() > 0) {
                        return new TestingResponse(SERVICE_UNAVAILABLE, ImmutableListMultimap.of(), new byte[0]);
                    }
                    return batchResponse(min(acknowledgement + 1, 1));
                }, httpExecutor)) {
            RuntimeConstraintFetcher fetcher = createFetcher(
                    directExecutor(),
                    client,
                    new Duration(10, SECONDS),
                    errorExecutor,
                    sink,
                    contributionsReceived::incrementAndGet);
            fetcher.start();
            fetcher.updateSequenceAndFetchIfNecessary(1);

            // two 503 responses, the batch with sequence 1, and the acknowledgement of sequence 1
            assertEventually(new Duration(10, SECONDS), () -> {
                assertThat(acknowledgements).containsExactly(0L, 0L, 0L, 1L);
                assertThat(fetcher.getSequence()).isEqualTo(1);
            });
            assertThat(contributionsReceived.get()).isEqualTo(1);
            assertThat(fetcher.isRunning()).isTrue();
            // the first retry is immediate, the second one waits for the backoff delay of 50 ms
            assertThat(NANOSECONDS.toMillis(requestTimes.get(2) - requestTimes.get(1))).isGreaterThanOrEqualTo(50);
        }
    }

    @Test
    void testRepeatedFailuresMakeContributionsUndeliverable()
    {
        AtomicInteger requests = new AtomicInteger();
        AtomicInteger contributionsReceived = new AtomicInteger();
        RecordingSink sink = new RecordingSink();
        try (var errorExecutor = newSingleThreadScheduledExecutor();
                var httpExecutor = newDirectExecutorService();
                var client = new TestingHttpClient(_ -> {
                    requests.incrementAndGet();
                    throw new IOException("connection refused");
                }, httpExecutor)) {
            RuntimeConstraintFetcher fetcher = createFetcher(
                    directExecutor(),
                    client,
                    new Duration(0, MILLISECONDS),
                    errorExecutor,
                    sink,
                    contributionsReceived::incrementAndGet);
            fetcher.start();
            fetcher.updateSequenceAndFetchIfNecessary(1);

            // the error tracker gives up on the third consecutive failure, and the task continues
            assertEventually(new Duration(10, SECONDS), () -> assertThat(sink.undeliverable).containsExactly(TASK_ID));
            assertThat(requests.get()).isEqualTo(3);
            assertThat(fetcher.isRunning()).isFalse();

            fetcher.updateSequenceAndFetchIfNecessary(5);
            assertThat(requests.get()).isEqualTo(3);
            assertThat(sink.undeliverable).containsExactly(TASK_ID);
            // a task that turns out to have finished does not start a fetcher that already gave up
            fetcher.start();
            assertThat(fetcher.isRunning()).isFalse();
            assertThat(requests.get()).isEqualTo(3);
            assertThat(fetcher.getSequence()).isEqualTo(0);
            assertThat(contributionsReceived.get()).isEqualTo(0);
        }
    }

    @Test
    void testFatalResponseMakesContributionsUndeliverable()
    {
        AtomicInteger requests = new AtomicInteger();
        AtomicInteger contributionsReceived = new AtomicInteger();
        RecordingSink sink = new RecordingSink();
        try (var errorExecutor = newSingleThreadScheduledExecutor();
                var httpExecutor = newDirectExecutorService();
                var client = new TestingHttpClient(_ -> {
                    requests.incrementAndGet();
                    return new TestingResponse(INTERNAL_SERVER_ERROR, ImmutableListMultimap.of(), new byte[0]);
                }, httpExecutor)) {
            RuntimeConstraintFetcher fetcher = createFetcher(
                    directExecutor(),
                    client,
                    new Duration(10, SECONDS),
                    errorExecutor,
                    sink,
                    contributionsReceived::incrementAndGet);
            fetcher.start();
            fetcher.updateSequenceAndFetchIfNecessary(1);

            assertThat(requests.get()).isEqualTo(1);
            assertThat(sink.undeliverable).containsExactly(TASK_ID);
            assertThat(fetcher.isRunning()).isFalse();

            fetcher.updateSequenceAndFetchIfNecessary(5);
            assertThat(requests.get()).isEqualTo(1);
            assertThat(sink.undeliverable).containsExactly(TASK_ID);
            assertThat(contributionsReceived.get()).isEqualTo(0);
        }
    }

    @Test
    void testResponseTooLargeMakesContributionsUndeliverable()
    {
        AtomicInteger requests = new AtomicInteger();
        AtomicInteger contributionsReceived = new AtomicInteger();
        RecordingSink sink = new RecordingSink();
        try (var errorExecutor = newSingleThreadScheduledExecutor();
                var httpExecutor = newDirectExecutorService();
                var client = new TestingHttpClient(_ -> {
                    requests.incrementAndGet();
                    throw new ResponseTooLargeException("Buffering capacity 16777216 exceeded");
                }, httpExecutor)) {
            RuntimeConstraintFetcher fetcher = createFetcher(
                    directExecutor(),
                    client,
                    new Duration(10, SECONDS),
                    errorExecutor,
                    sink,
                    contributionsReceived::incrementAndGet);
            fetcher.start();
            fetcher.updateSequenceAndFetchIfNecessary(1);

            // retrying would fetch the same batch again; the coordinator learns its contributions are lost and the task continues
            assertThat(requests.get()).isEqualTo(1);
            assertThat(sink.undeliverable).containsExactly(TASK_ID);
            assertThat(fetcher.isRunning()).isFalse();

            fetcher.updateSequenceAndFetchIfNecessary(5);
            assertThat(requests.get()).isEqualTo(1);
            assertThat(contributionsReceived.get()).isEqualTo(0);
        }
    }

    @Test
    void testInvalidResponseIsNotLogged()
    {
        // contributions hold values of join keys, which are user data
        String value = "secret";
        List<String> logged = new CopyOnWriteArrayList<>();
        // other tests log through the same logger from their own threads
        Thread testThread = Thread.currentThread();
        Handler handler = new Handler()
        {
            @Override
            public void publish(LogRecord record)
            {
                if (Thread.currentThread() != testThread) {
                    return;
                }
                logged.add(record.getMessage());
                if (record.getThrown() != null) {
                    logged.add(getStackTraceAsString(record.getThrown()));
                }
            }

            @Override
            public void flush() {}

            @Override
            public void close() {}
        };
        Logger logger = Logger.getLogger(RuntimeConstraintFetcher.class.getName());
        Level level = logger.getLevel();
        logger.setLevel(Level.ALL);
        logger.addHandler(handler);
        RecordingSink sink = new RecordingSink();
        try (var errorExecutor = newSingleThreadScheduledExecutor();
                var httpExecutor = newDirectExecutorService();
                var client = new TestingHttpClient(
                        _ -> new TestingResponse(OK, ImmutableListMultimap.of(CONTENT_TYPE, "application/json"), "{\"sequence\": \"%s\"}".formatted(value).getBytes(UTF_8)),
                        httpExecutor)) {
            RuntimeConstraintFetcher fetcher = createFetcher(
                    directExecutor(),
                    client,
                    new Duration(10, SECONDS),
                    errorExecutor,
                    sink,
                    () -> {});
            fetcher.start();
            fetcher.updateSequenceAndFetchIfNecessary(1);

            assertThat(sink.undeliverable).containsExactly(TASK_ID);
            assertThat(logged)
                    .noneMatch(message -> message.contains(value))
                    .anyMatch(message -> message.contains("Unable to decode"));
        }
        finally {
            logger.removeHandler(handler);
            logger.setLevel(level);
        }
    }

    @Test
    void testResponseWithoutProgressMakesContributionsUndeliverable()
    {
        List<Long> acknowledgements = new CopyOnWriteArrayList<>();
        AtomicInteger contributionsReceived = new AtomicInteger();
        RecordingSink sink = new RecordingSink();
        try (var errorExecutor = newSingleThreadScheduledExecutor();
                var httpExecutor = newDirectExecutorService();
                var client = new TestingHttpClient(request -> {
                    acknowledgements.add(Long.parseLong(request.getHeader(TRINO_RUNTIME_CONSTRAINT_SEQUENCE_HEADER)));
                    // the worker answers with the acknowledged sequence although a newer one was requested
                    return batchResponse(0);
                }, httpExecutor)) {
            RuntimeConstraintFetcher fetcher = createFetcher(
                    directExecutor(),
                    client,
                    new Duration(10, SECONDS),
                    errorExecutor,
                    sink,
                    contributionsReceived::incrementAndGet);
            fetcher.start();
            fetcher.updateSequenceAndFetchIfNecessary(1);

            assertThat(acknowledgements).containsExactly(0L);
            assertThat(sink.undeliverable).containsExactly(TASK_ID);
            assertThat(fetcher.isRunning()).isFalse();
            assertThat(fetcher.getSequence()).isEqualTo(0);

            fetcher.updateSequenceAndFetchIfNecessary(5);
            assertThat(acknowledgements).containsExactly(0L);
            assertThat(sink.undeliverable).containsExactly(TASK_ID);
            assertThat(contributionsReceived.get()).isEqualTo(0);
        }
    }

    @Test
    void testNoRequestsBeforeStart()
    {
        List<Long> acknowledgements = new CopyOnWriteArrayList<>();
        AtomicInteger contributionsReceived = new AtomicInteger();
        RecordingSink sink = new RecordingSink();
        try (var errorExecutor = newSingleThreadScheduledExecutor();
                var httpExecutor = newDirectExecutorService();
                var client = new TestingHttpClient(request -> {
                    long acknowledgement = Long.parseLong(request.getHeader(TRINO_RUNTIME_CONSTRAINT_SEQUENCE_HEADER));
                    acknowledgements.add(acknowledgement);
                    return batchResponse(min(acknowledgement + 1, 2));
                }, httpExecutor)) {
            RuntimeConstraintFetcher fetcher = createFetcher(
                    directExecutor(),
                    client,
                    new Duration(10, SECONDS),
                    errorExecutor,
                    sink,
                    contributionsReceived::incrementAndGet);
            fetcher.updateSequenceAndFetchIfNecessary(2);
            assertThat(acknowledgements).isEmpty();
            assertThat(fetcher.isRunning()).isFalse();

            // starting picks up the sequence recorded before the start
            fetcher.start();
            assertThat(acknowledgements).containsExactly(0L, 1L, 2L);
            assertThat(fetcher.getSequence()).isEqualTo(2);
            assertThat(contributionsReceived.get()).isEqualTo(2);
            assertThat(sink.batches).extracting(RuntimeConstraintContributionBatch::sequence).containsExactly(1L, 2L);

            // a repeated start does not issue another request
            fetcher.start();
            assertThat(acknowledgements).containsExactly(0L, 1L, 2L);
        }
    }

    private static RuntimeConstraintFetcher createFetcher(
            Executor executor,
            TestingHttpClient client,
            Duration maxErrorDuration,
            ScheduledExecutorService errorScheduledExecutor,
            RuntimeConstraintContributionSink sink,
            Runnable contributionReceived)
    {
        return new RuntimeConstraintFetcher(
                TASK_ID,
                URI.create("http://localhost/task"),
                new RemoteTaskNodeInstance(TASK_ID, "node-instance"),
                new Duration(1, SECONDS),
                CODEC,
                executor,
                client,
                () -> noopTracer().spanBuilder("test"),
                maxErrorDuration,
                errorScheduledExecutor,
                new RemoteTaskStats(),
                sink,
                contributionReceived);
    }

    private static class RecordingSink
            implements RuntimeConstraintContributionSink
    {
        private final List<RuntimeConstraintContributionBatch> batches = new CopyOnWriteArrayList<>();
        private final List<TaskId> undeliverable = new CopyOnWriteArrayList<>();

        @Override
        public void addTaskRuntimeConstraintContributions(TaskId taskId, RuntimeConstraintContributionBatch batch)
        {
            batches.add(batch);
        }

        @Override
        public void taskRuntimeConstraintContributionsUndeliverable(TaskId taskId)
        {
            undeliverable.add(taskId);
        }
    }

    private static TestingResponse batchResponse(long sequence)
    {
        RuntimeConstraintContributionBatch batch = new RuntimeConstraintContributionBatch(
                RuntimeConstraintProtocol.CURRENT_FORMAT_VERSION,
                sequence,
                0,
                ImmutableList.of());
        return new TestingResponse(OK, ImmutableListMultimap.of(CONTENT_TYPE, "application/json"), CODEC.toJsonBytes(batch));
    }
}
