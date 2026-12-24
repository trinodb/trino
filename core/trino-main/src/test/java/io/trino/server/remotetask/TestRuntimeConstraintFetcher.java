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
import io.trino.execution.DynamicFilterConfig;
import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import io.trino.server.DynamicFilterService;
import io.trino.spi.TrinoException;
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
import java.util.function.Consumer;

import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static com.google.common.util.concurrent.MoreExecutors.newDirectExecutorService;
import static io.airlift.http.client.HeaderNames.CONTENT_TYPE;
import static io.airlift.http.client.HttpStatus.INTERNAL_SERVER_ERROR;
import static io.airlift.http.client.HttpStatus.OK;
import static io.airlift.http.client.HttpStatus.SERVICE_UNAVAILABLE;
import static io.airlift.tracing.Tracing.noopTracer;
import static io.trino.server.InternalHeaders.TRINO_RUNTIME_CONSTRAINT_SEQUENCE_HEADER;
import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static io.trino.spi.StandardErrorCode.REMOTE_TASK_ERROR;
import static io.trino.spi.StandardErrorCode.TOO_MANY_REQUESTS_FAILED;
import static io.trino.sql.planner.TestingPlannerContext.PLANNER_CONTEXT;
import static io.trino.testing.assertions.Assert.assertEventually;
import static java.lang.Math.min;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;

class TestRuntimeConstraintFetcher
{
    private static final TaskId TASK_ID = new TaskId(new StageId("query", 0), 0, 0);
    private static final JsonCodec<RuntimeConstraintContributionBatch> CODEC = JsonCodec.jsonCodec(RuntimeConstraintContributionBatch.class);

    @Test
    void testStatusUpdateWaitsForPendingResponseCallback()
    {
        Queue<Runnable> callbacks = new ArrayDeque<>();
        List<Long> acknowledgements = new ArrayList<>();
        List<Throwable> failures = new ArrayList<>();
        JsonCodec<RuntimeConstraintContributionBatch> codec = JsonCodec.jsonCodec(RuntimeConstraintContributionBatch.class);
        try (var executor = newSingleThreadScheduledExecutor();
                var httpExecutor = newDirectExecutorService();
                var client = new TestingHttpClient(request -> {
                    long acknowledgement = Long.parseLong(request.getHeader(TRINO_RUNTIME_CONSTRAINT_SEQUENCE_HEADER));
                    acknowledgements.add(acknowledgement);
                    RuntimeConstraintContributionBatch batch = new RuntimeConstraintContributionBatch(
                            RuntimeConstraintProtocol.CURRENT_FORMAT_VERSION,
                            Math.min(acknowledgement + 1, 2),
                            0,
                            ImmutableList.of());
                    return new TestingResponse(OK, ImmutableListMultimap.of(CONTENT_TYPE, "application/json"), codec.toJsonBytes(batch));
                }, httpExecutor)) {
            RuntimeConstraintFetcher fetcher = new RuntimeConstraintFetcher(
                    failures::add,
                    new TaskId(new StageId("query", 0), 0, 0),
                    URI.create("http://localhost/task"),
                    new RemoteTaskNodeInstance(new TaskId(new StageId("query", 0), 0, 0), "node-instance"),
                    new Duration(1, SECONDS),
                    codec,
                    callbacks::add,
                    client,
                    () -> noopTracer().spanBuilder("test"),
                    new Duration(10, SECONDS),
                    executor,
                    new RemoteTaskStats(),
                    new DynamicFilterService(PLANNER_CONTEXT.getMetadata(), PLANNER_CONTEXT.getFunctionManager(), PLANNER_CONTEXT.getTypeManager(), new DynamicFilterConfig()),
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
            assertThat(failures).isEmpty();
        }
    }

    @Test
    void testTransientFailureIsRetriedAfterBackoff()
    {
        List<Long> acknowledgements = new CopyOnWriteArrayList<>();
        List<Long> requestTimes = new CopyOnWriteArrayList<>();
        List<Throwable> failures = new CopyOnWriteArrayList<>();
        AtomicInteger remainingFailures = new AtomicInteger(2);
        AtomicInteger contributionsReceived = new AtomicInteger();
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
                    failures::add,
                    directExecutor(),
                    client,
                    new Duration(10, SECONDS),
                    errorExecutor,
                    contributionsReceived::incrementAndGet);
            fetcher.start();
            fetcher.updateSequenceAndFetchIfNecessary(1);

            // two 503 responses, the batch with sequence 1, and the acknowledgement of sequence 1
            assertEventually(new Duration(10, SECONDS), () -> {
                assertThat(acknowledgements).containsExactly(0L, 0L, 0L, 1L);
                assertThat(fetcher.getSequence()).isEqualTo(1);
            });
            assertThat(contributionsReceived.get()).isEqualTo(1);
            assertThat(failures).isEmpty();
            assertThat(fetcher.isRunning()).isTrue();
            // the first retry is immediate, the second one waits for the backoff delay of 50 ms
            assertThat(NANOSECONDS.toMillis(requestTimes.get(2) - requestTimes.get(1))).isGreaterThanOrEqualTo(50);
        }
    }

    @Test
    void testRepeatedFailuresFailTask()
    {
        AtomicInteger requests = new AtomicInteger();
        List<Throwable> failures = new CopyOnWriteArrayList<>();
        AtomicInteger contributionsReceived = new AtomicInteger();
        try (var errorExecutor = newSingleThreadScheduledExecutor();
                var httpExecutor = newDirectExecutorService();
                var client = new TestingHttpClient(_ -> {
                    requests.incrementAndGet();
                    throw new IOException("connection refused");
                }, httpExecutor)) {
            RuntimeConstraintFetcher fetcher = createFetcher(
                    failures::add,
                    directExecutor(),
                    client,
                    new Duration(0, MILLISECONDS),
                    errorExecutor,
                    contributionsReceived::incrementAndGet);
            fetcher.start();
            fetcher.updateSequenceAndFetchIfNecessary(1);

            // the error tracker gives up on the third consecutive failure
            assertEventually(new Duration(10, SECONDS), () -> assertThat(failures).hasSize(1));
            assertThat(failures.getFirst()).isInstanceOfSatisfying(
                    TrinoException.class,
                    exception -> assertThat(exception.getErrorCode()).isEqualTo(TOO_MANY_REQUESTS_FAILED.toErrorCode()));
            assertThat(requests.get()).isEqualTo(3);
            assertThat(fetcher.isRunning()).isFalse();

            fetcher.updateSequenceAndFetchIfNecessary(5);
            assertThat(requests.get()).isEqualTo(3);
            assertThat(failures).hasSize(1);
            assertThat(fetcher.getSequence()).isEqualTo(0);
            assertThat(contributionsReceived.get()).isEqualTo(0);
        }
    }

    @Test
    void testFatalResponseFailsTask()
    {
        AtomicInteger requests = new AtomicInteger();
        List<Throwable> failures = new CopyOnWriteArrayList<>();
        AtomicInteger contributionsReceived = new AtomicInteger();
        try (var errorExecutor = newSingleThreadScheduledExecutor();
                var httpExecutor = newDirectExecutorService();
                var client = new TestingHttpClient(_ -> {
                    requests.incrementAndGet();
                    return new TestingResponse(INTERNAL_SERVER_ERROR, ImmutableListMultimap.of(), new byte[0]);
                }, httpExecutor)) {
            RuntimeConstraintFetcher fetcher = createFetcher(
                    failures::add,
                    directExecutor(),
                    client,
                    new Duration(10, SECONDS),
                    errorExecutor,
                    contributionsReceived::incrementAndGet);
            fetcher.start();
            fetcher.updateSequenceAndFetchIfNecessary(1);

            assertThat(requests.get()).isEqualTo(1);
            assertThat(failures).hasSize(1);
            assertThat(failures.getFirst()).isInstanceOfSatisfying(
                    TrinoException.class,
                    exception -> assertThat(exception.getErrorCode()).isEqualTo(REMOTE_TASK_ERROR.toErrorCode()));
            assertThat(fetcher.isRunning()).isFalse();

            fetcher.updateSequenceAndFetchIfNecessary(5);
            assertThat(requests.get()).isEqualTo(1);
            assertThat(failures).hasSize(1);
            assertThat(contributionsReceived.get()).isEqualTo(0);
        }
    }

    @Test
    void testResponseTooLargeStopsFetchingWithoutFailingTask()
    {
        AtomicInteger requests = new AtomicInteger();
        List<Throwable> failures = new CopyOnWriteArrayList<>();
        AtomicInteger contributionsReceived = new AtomicInteger();
        try (var errorExecutor = newSingleThreadScheduledExecutor();
                var httpExecutor = newDirectExecutorService();
                var client = new TestingHttpClient(_ -> {
                    requests.incrementAndGet();
                    throw new ResponseTooLargeException("Buffering capacity 16777216 exceeded");
                }, httpExecutor)) {
            RuntimeConstraintFetcher fetcher = createFetcher(
                    failures::add,
                    directExecutor(),
                    client,
                    new Duration(10, SECONDS),
                    errorExecutor,
                    contributionsReceived::incrementAndGet);
            fetcher.start();
            fetcher.updateSequenceAndFetchIfNecessary(1);

            // retrying would fetch the same batch again; its groups are disabled instead and the task continues
            assertThat(requests.get()).isEqualTo(1);
            assertThat(failures).isEmpty();
            assertThat(fetcher.isRunning()).isFalse();

            fetcher.updateSequenceAndFetchIfNecessary(5);
            assertThat(requests.get()).isEqualTo(1);
            assertThat(contributionsReceived.get()).isEqualTo(0);
        }
    }

    @Test
    void testResponseWithoutProgressFailsTask()
    {
        List<Long> acknowledgements = new CopyOnWriteArrayList<>();
        List<Throwable> failures = new CopyOnWriteArrayList<>();
        AtomicInteger contributionsReceived = new AtomicInteger();
        try (var errorExecutor = newSingleThreadScheduledExecutor();
                var httpExecutor = newDirectExecutorService();
                var client = new TestingHttpClient(request -> {
                    acknowledgements.add(Long.parseLong(request.getHeader(TRINO_RUNTIME_CONSTRAINT_SEQUENCE_HEADER)));
                    // the worker answers with the acknowledged sequence although a newer one was requested
                    return batchResponse(0);
                }, httpExecutor)) {
            RuntimeConstraintFetcher fetcher = createFetcher(
                    failures::add,
                    directExecutor(),
                    client,
                    new Duration(10, SECONDS),
                    errorExecutor,
                    contributionsReceived::incrementAndGet);
            fetcher.start();
            fetcher.updateSequenceAndFetchIfNecessary(1);

            assertThat(acknowledgements).containsExactly(0L);
            assertThat(failures).hasSize(1);
            assertThat(failures.getFirst()).isInstanceOfSatisfying(TrinoException.class, exception -> {
                assertThat(exception.getErrorCode()).isEqualTo(GENERIC_INTERNAL_ERROR.toErrorCode());
                assertThat(exception).hasMessageContaining("older than requested sequence 0");
            });
            assertThat(fetcher.isRunning()).isFalse();
            assertThat(fetcher.getSequence()).isEqualTo(0);

            fetcher.updateSequenceAndFetchIfNecessary(5);
            assertThat(acknowledgements).containsExactly(0L);
            assertThat(failures).hasSize(1);
            assertThat(contributionsReceived.get()).isEqualTo(0);
        }
    }

    @Test
    void testNoRequestsBeforeStart()
    {
        List<Long> acknowledgements = new CopyOnWriteArrayList<>();
        List<Throwable> failures = new CopyOnWriteArrayList<>();
        AtomicInteger contributionsReceived = new AtomicInteger();
        try (var errorExecutor = newSingleThreadScheduledExecutor();
                var httpExecutor = newDirectExecutorService();
                var client = new TestingHttpClient(request -> {
                    long acknowledgement = Long.parseLong(request.getHeader(TRINO_RUNTIME_CONSTRAINT_SEQUENCE_HEADER));
                    acknowledgements.add(acknowledgement);
                    return batchResponse(min(acknowledgement + 1, 2));
                }, httpExecutor)) {
            RuntimeConstraintFetcher fetcher = createFetcher(
                    failures::add,
                    directExecutor(),
                    client,
                    new Duration(10, SECONDS),
                    errorExecutor,
                    contributionsReceived::incrementAndGet);
            fetcher.updateSequenceAndFetchIfNecessary(2);
            assertThat(acknowledgements).isEmpty();
            assertThat(fetcher.isRunning()).isFalse();

            // starting picks up the sequence recorded before the start
            fetcher.start();
            assertThat(acknowledgements).containsExactly(0L, 1L, 2L);
            assertThat(fetcher.getSequence()).isEqualTo(2);
            assertThat(contributionsReceived.get()).isEqualTo(2);

            // a repeated start does not issue another request
            fetcher.start();
            assertThat(acknowledgements).containsExactly(0L, 1L, 2L);
            assertThat(failures).isEmpty();
        }
    }

    private static RuntimeConstraintFetcher createFetcher(
            Consumer<Throwable> onFail,
            Executor executor,
            TestingHttpClient client,
            Duration maxErrorDuration,
            ScheduledExecutorService errorScheduledExecutor,
            Runnable contributionReceived)
    {
        return new RuntimeConstraintFetcher(
                onFail,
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
                new DynamicFilterService(PLANNER_CONTEXT.getMetadata(), PLANNER_CONTEXT.getFunctionManager(), PLANNER_CONTEXT.getTypeManager(), new DynamicFilterConfig()),
                contributionReceived);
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
