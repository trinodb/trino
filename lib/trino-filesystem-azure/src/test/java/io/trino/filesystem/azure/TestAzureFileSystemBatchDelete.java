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
package io.trino.filesystem.azure;

import com.azure.core.http.HttpClient;
import com.azure.core.http.HttpHeaders;
import com.azure.core.http.HttpMethod;
import com.azure.core.http.HttpPipelineCallContext;
import com.azure.core.http.HttpPipelineNextPolicy;
import com.azure.core.http.HttpPipelinePosition;
import com.azure.core.http.HttpResponse;
import com.azure.core.http.policy.HttpPipelinePolicy;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.ContextKey;
import io.opentelemetry.context.Scope;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoFileSystemException;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import reactor.core.publisher.Mono;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.trino.filesystem.azure.AzureFileSystem.DELETE_MAX_CONCURRENCY;
import static io.trino.filesystem.azure.TestingAzureFileSystem.ERROR_CODE_HEADER;
import static io.trino.filesystem.azure.TestingAzureFileSystem.createFileSystem;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
final class TestAzureFileSystemBatchDelete
{
    private static final String ACCOUNT = "spoolaccount";
    private static final ContextKey<String> TRACE_KEY = ContextKey.named("test-azure-delete-trace");

    private final ExecutorService executor = newCachedThreadPool(daemonThreadsNamed("test-azure-delete-%s"));

    @AfterAll
    void tearDown()
    {
        executor.shutdownNow();
    }

    @Test
    void testDeleteFilesExecutesConcurrentlyAndIgnoresNotFound()
            throws Exception
    {
        AtomicInteger active = new AtomicInteger();
        AtomicInteger maxActive = new AtomicInteger();
        Set<String> deletedPaths = ConcurrentHashMap.newKeySet();

        HttpClient httpClient = request -> {
            assertThat(request.getHttpMethod()).isEqualTo(HttpMethod.DELETE);
            int inFlight = active.incrementAndGet();
            maxActive.accumulateAndGet(inFlight, Math::max);
            String path = request.getUrl().getPath();
            deletedPaths.add(path);
            boolean missing = path.endsWith("0");
            HttpResponse response = missing
                    ? new TestHttpResponse(request, 404, new HttpHeaders().set(ERROR_CODE_HEADER, "BlobNotFound"))
                    : new TestHttpResponse(request, 202, new HttpHeaders());
            return Mono.delay(Duration.ofMillis(10))
                    .map(_ -> {
                        active.decrementAndGet();
                        return response;
                    });
        };

        AzureFileSystem fileSystem = createFileSystem(httpClient, executor);
        List<Location> locations = locations(200);

        fileSystem.deleteFiles(locations);

        assertThat(deletedPaths).hasSize(200);
        assertThat(maxActive.get()).isGreaterThan(1).isLessThanOrEqualTo(DELETE_MAX_CONCURRENCY);
    }

    @Test
    void testDeleteFilesThrowsPlainIOExceptionWithoutCauseOrSuppressed()
    {
        Set<String> deletedPaths = ConcurrentHashMap.newKeySet();
        HttpClient httpClient = request -> {
            String path = request.getUrl().getPath();
            if (path.endsWith("forbidden")) {
                return Mono.just(new TestHttpResponse(
                        request,
                        403,
                        new HttpHeaders().set(ERROR_CODE_HEADER, "AuthorizationFailure")));
            }
            if (path.endsWith("transient")) {
                return Mono.error(new RuntimeException("Simulated transient failure"));
            }
            deletedPaths.add(path);
            return Mono.just(new TestHttpResponse(request, 202, new HttpHeaders()));
        };

        AzureFileSystem fileSystem = createFileSystem(httpClient, executor);
        Location ok = Location.of("abfs://container@%s.dfs.core.windows.net/segments/ok".formatted(ACCOUNT));
        Location forbidden = Location.of("abfs://container@%s.dfs.core.windows.net/segments/forbidden".formatted(ACCOUNT));
        Location transientError = Location.of("abfs://container@%s.dfs.core.windows.net/segments/transient".formatted(ACCOUNT));

        for (List<Location> order : List.of(List.of(forbidden, ok, transientError), List.of(transientError, ok, forbidden))) {
            assertThatThrownBy(() -> fileSystem.deleteFiles(order))
                    .isInstanceOf(IOException.class)
                    .isNotInstanceOf(TrinoFileSystemException.class)
                    .hasNoCause()
                    .hasNoSuppressedExceptions()
                    .hasMessageContaining(forbidden + "=AuthorizationFailure (403)")
                    .hasMessageContaining(transientError + "=Simulated transient failure")
                    .satisfies(e -> assertThat(TrinoFileSystem.isUnrecoverableException(e)).isFalse());
        }

        assertThat(deletedPaths).containsOnly("/container/segments%2Fok");
    }

    @Test
    void testDeleteFilesPermanentFailures()
    {
        AzureFileSystem fileSystem = createFileSystem(request -> Mono.just(new TestHttpResponse(
                request, 403, new HttpHeaders().set(ERROR_CODE_HEADER, "AuthorizationFailure"))), executor);
        List<Location> locations = locations(2);
        assertThatThrownBy(() -> fileSystem.deleteFiles(locations))
                .isInstanceOf(TrinoFileSystemException.class)
                .hasMessageContaining(locations.getFirst() + "=AuthorizationFailure (403)")
                .hasMessageContaining(locations.getLast() + "=AuthorizationFailure (403)");
    }

    @Test
    void testDeleteFilesReportsTimeoutAlongsideOtherFailures()
    {
        // Inject the timeout outside the SDK retry loop to avoid waiting through its backoff.
        HttpPipelinePolicy timeout = new HttpPipelinePolicy()
        {
            @Override
            public Mono<HttpResponse> process(HttpPipelineCallContext context, HttpPipelineNextPolicy next)
            {
                if (context.getHttpRequest().getUrl().getPath().endsWith("seg-000")) {
                    return Mono.error(new TimeoutException("Request timed out"));
                }
                return next.process();
            }

            @Override
            public HttpPipelinePosition getPipelinePosition()
            {
                return HttpPipelinePosition.PER_CALL;
            }
        };
        HttpClient httpClient = request -> Mono.just(new TestHttpResponse(request, 403, new HttpHeaders().set(ERROR_CODE_HEADER, "AuthorizationFailure")));
        AzureFileSystem fileSystem = createFileSystem(httpClient, executor, timeout);
        List<Location> locations = locations(2);
        assertThatThrownBy(() -> fileSystem.deleteFiles(locations))
                .isExactlyInstanceOf(IOException.class)
                .hasMessageContaining(locations.getFirst() + "=Request timed out")
                .hasMessageContaining(locations.getLast() + "=AuthorizationFailure (403)");
    }

    @Test
    void testDeleteFilesStopsSubmittingAfterInterrupt()
            throws Exception
    {
        AtomicInteger started = new AtomicInteger();
        CountDownLatch firstBatchStarted = new CountDownLatch(DELETE_MAX_CONCURRENCY);
        CountDownLatch cancelled = new CountDownLatch(DELETE_MAX_CONCURRENCY);
        AzureFileSystem fileSystem = createFileSystem(_ -> Mono.create(sink -> {
            sink.onCancel(cancelled::countDown);
            started.incrementAndGet();
            firstBatchStarted.countDown();
        }), executor);

        CountDownLatch callerDone = new CountDownLatch(1);
        AtomicReference<Throwable> thrown = new AtomicReference<>();
        AtomicBoolean interruptedFlag = new AtomicBoolean();
        Future<?> caller = executor.submit(() -> {
            try {
                fileSystem.deleteFiles(locations(DELETE_MAX_CONCURRENCY * 2));
            }
            catch (Throwable t) {
                thrown.set(t);
                interruptedFlag.set(Thread.currentThread().isInterrupted());
            }
            finally {
                callerDone.countDown();
            }
        });

        assertThat(firstBatchStarted.await(10, SECONDS)).isTrue();
        caller.cancel(true);
        assertThat(callerDone.await(10, SECONDS)).isTrue();
        assertThat(thrown.get()).isInstanceOf(InterruptedIOException.class);
        assertThat(interruptedFlag.get()).isTrue();
        assertThat(cancelled.await(10, SECONDS)).isTrue();
        assertThat(started.get()).isEqualTo(DELETE_MAX_CONCURRENCY);
    }

    @Test
    void testDeleteFilesHandlesThousandsOfSynchronousFailures()
    {
        int totalTargets = 3_000;
        HttpClient httpClient = _ -> {
            throw new IllegalStateException("Client closed");
        };

        AzureFileSystem fileSystem = createFileSystem(httpClient, executor);
        List<Location> locations = locations(totalTargets);

        assertThatThrownBy(() -> fileSystem.deleteFiles(locations))
                .isInstanceOf(IOException.class)
                .isNotInstanceOf(TrinoFileSystemException.class)
                .hasNoCause()
                .hasNoSuppressedExceptions()
                .hasMessageContaining("seg-000=Client closed")
                .hasMessageContaining("seg-%03d=Client closed".formatted(totalTargets - 1));
    }

    @Test
    void testDeleteFilesPropagatesTracingContext()
            throws Exception
    {
        int totalTargets = DELETE_MAX_CONCURRENCY * 2 + 10;
        Set<String> observedValues = ConcurrentHashMap.newKeySet();
        AtomicInteger calls = new AtomicInteger();

        HttpClient httpClient = request -> {
            calls.incrementAndGet();
            String value = Context.current().get(TRACE_KEY);
            observedValues.add(value == null ? "<missing>" : value);
            return Mono.just(new TestHttpResponse(request, 202, new HttpHeaders()));
        };

        AzureFileSystem fileSystem = createFileSystem(httpClient, executor);
        List<Location> locations = locations(totalTargets);
        Context context = Context.root().with(TRACE_KEY, "parent-span");
        try (Scope _ = context.makeCurrent()) {
            fileSystem.deleteFiles(locations);
        }

        assertThat(calls.get()).isEqualTo(totalTargets);
        assertThat(observedValues).containsExactly("parent-span");
    }

    @Test
    void testDeleteFilesEmptySingleAndInvalidLocations()
            throws Exception
    {
        AtomicInteger calls = new AtomicInteger();
        HttpClient httpClient = request -> {
            calls.incrementAndGet();
            return Mono.just(new TestHttpResponse(request, 202, new HttpHeaders()));
        };

        AzureFileSystem fileSystem = createFileSystem(httpClient, executor);

        fileSystem.deleteFiles(List.of());
        assertThat(calls.get()).isZero();

        assertThatThrownBy(() -> fileSystem.deleteFiles(List.of(
                Location.of("abfs://container@%s.dfs.core.windows.net/valid".formatted(ACCOUNT)),
                Location.of("abfs://container@%s.dfs.core.windows.net/dir/".formatted(ACCOUNT)))))
                .isInstanceOf(IllegalStateException.class);
        assertThat(calls.get()).isZero();

        fileSystem.deleteFiles(List.of(Location.of("abfs://container@%s.dfs.core.windows.net/single".formatted(ACCOUNT))));
        assertThat(calls.get()).isEqualTo(1);
    }

    private static List<Location> locations(int count)
    {
        List<Location> locations = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            locations.add(Location.of("abfs://container@%s.dfs.core.windows.net/segments/seg-%03d".formatted(ACCOUNT, i)));
        }
        return locations;
    }
}
