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
import com.azure.core.http.HttpHeaderName;
import com.azure.core.http.HttpHeaders;
import com.azure.core.http.HttpMethod;
import com.azure.core.http.HttpResponse;
import com.azure.core.util.TracingOptions;
import io.airlift.units.DataSize;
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
import java.util.Base64;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.filesystem.azure.AzureFileSystem.DELETE_MAX_CONCURRENCY;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
final class TestAzureFileSystemBatchDelete
{
    private static final String ACCOUNT = "spoolaccount";
    private static final String DUMMY_KEY = Base64.getEncoder().encodeToString("01234567890123456789012345678901".getBytes(UTF_8));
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
                    ? new TestHttpResponse(request, 404, new HttpHeaders().set(HttpHeaderName.fromString("x-ms-error-code"), "BlobNotFound"))
                    : new TestHttpResponse(request, 202, new HttpHeaders());
            return Mono.delay(Duration.ofMillis(10))
                    .map(_ -> {
                        active.decrementAndGet();
                        return response;
                    });
        };

        AzureFileSystem fileSystem = createFileSystem(httpClient);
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
                        new HttpHeaders().set(HttpHeaderName.fromString("x-ms-error-code"), "AuthorizationFailure")));
            }
            if (path.endsWith("transient")) {
                return Mono.error(new RuntimeException("Simulated transient failure"));
            }
            deletedPaths.add(path);
            return Mono.just(new TestHttpResponse(request, 202, new HttpHeaders()));
        };

        AzureFileSystem fileSystem = createFileSystem(httpClient);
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
    void testDeleteFilesStopsSubmittingAfterInterrupt()
            throws Exception
    {
        int totalTargets = 500;
        AtomicInteger started = new AtomicInteger();
        CountDownLatch firstBatchStarted = new CountDownLatch(DELETE_MAX_CONCURRENCY);
        CountDownLatch release = new CountDownLatch(1);

        HttpClient httpClient = request -> {
            started.incrementAndGet();
            firstBatchStarted.countDown();
            return Mono.<HttpResponse>create(sink -> {
                sink.onCancel(release::countDown);
                executor.execute(() -> {
                    try {
                        release.await(10, SECONDS);
                        sink.success(new TestHttpResponse(request, 202, new HttpHeaders()));
                    }
                    catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        sink.error(e);
                    }
                });
            });
        };

        AzureFileSystem fileSystem = createFileSystem(httpClient);
        List<Location> locations = locations(totalTargets);
        AtomicReference<Throwable> thrown = new AtomicReference<>();
        AtomicBoolean interruptedFlag = new AtomicBoolean();
        Future<?> caller = executor.submit(() -> {
            try {
                fileSystem.deleteFiles(locations);
            }
            catch (Throwable t) {
                thrown.set(t);
                interruptedFlag.set(Thread.currentThread().isInterrupted());
            }
        });

        assertThat(firstBatchStarted.await(10, SECONDS)).isTrue();
        caller.cancel(true);
        // Wait for the caller thread to exit its interrupt handling
        long deadline = System.nanoTime() + SECONDS.toNanos(10);
        while (thrown.get() == null) {
            assertThat(System.nanoTime()).isLessThan(deadline);
            Thread.onSpinWait();
        }
        release.countDown();

        assertThat(thrown.get()).isInstanceOf(InterruptedIOException.class);
        assertThat(interruptedFlag.get()).isTrue();
        assertThat(started.get()).isLessThan(totalTargets);
    }

    @Test
    void testDeleteFilesHandlesThousandsOfSynchronousFailures()
    {
        int totalTargets = 3_000;
        HttpClient httpClient = _ -> {
            throw new IllegalStateException("Client closed");
        };

        AzureFileSystem fileSystem = createFileSystem(httpClient);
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

        AzureFileSystem fileSystem = createFileSystem(httpClient);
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

        AzureFileSystem fileSystem = createFileSystem(httpClient);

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

    private AzureFileSystem createFileSystem(HttpClient httpClient)
    {
        return new AzureFileSystem(
                httpClient,
                (_, next) -> next.process(),
                executor,
                new TracingOptions(),
                new AzureAuthAccessKey(DUMMY_KEY),
                "core.windows.net",
                Optional.empty(),
                DataSize.of(4, MEGABYTE),
                DataSize.of(4, MEGABYTE),
                8,
                DataSize.of(4, MEGABYTE),
                false,
                new AzureUserDelegationKeys(),
                new AzureHierarchicalNamespaceCache());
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
