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
package io.trino.filesystem.oci;

import com.oracle.bmc.model.BmcException;
import com.sun.net.httpserver.HttpServer;
import io.airlift.units.Duration;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.spi.security.ConnectorIdentity;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.ThrowingConsumer;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.net.SocketTimeoutException;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.util.concurrent.Uninterruptibles.awaitUninterruptibly;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.trino.filesystem.oci.OciExceptions.handleOciException;
import static io.trino.filesystem.oci.OciFileSystemConfig.AuthType.API_KEY;
import static io.trino.filesystem.oci.TestingOciApiKey.randomApiKeyAuthConfig;
import static java.net.InetAddress.ofLiteral;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestOciRetries
{
    @Test
    void testRetriedUploadSendsSameBody()
            throws Exception
    {
        List<byte[]> bodies = new CopyOnWriteArrayList<>();
        HttpServer server = HttpServer.create(new InetSocketAddress(ofLiteral("127.0.0.1"), 0), 0);
        server.createContext("/", exchange -> {
            try (exchange) {
                bodies.add(exchange.getRequestBody().readAllBytes());
                if (bodies.size() == 1) {
                    byte[] error = "{\"code\":\"ServiceUnavailable\",\"message\":\"Service unavailable\"}".getBytes(UTF_8);
                    exchange.getResponseHeaders().add("Content-Type", "application/json");
                    exchange.sendResponseHeaders(503, error.length);
                    exchange.getResponseBody().write(error);
                }
                else {
                    exchange.getResponseHeaders().add("ETag", "etag");
                    exchange.sendResponseHeaders(200, -1);
                }
            }
        });
        server.start();
        try {
            OciFileSystemConfig config = new OciFileSystemConfig()
                    .setAuthType(API_KEY)
                    .setEndpoint("http://127.0.0.1:" + server.getAddress().getPort());
            OciFileSystemFactory fileSystemFactory = new OciFileSystemFactory(config, new OciClientFactory(config, new OciApiKeyAuth(randomApiKeyAuthConfig())));
            try {
                TrinoFileSystem fileSystem = fileSystemFactory.create(ConnectorIdentity.ofUser("test"));
                // larger than the initial buffer, so the body is read from more than one array
                byte[] data = new byte[3 * 1024 * 1024];
                ThreadLocalRandom.current().nextBytes(data);
                try (OutputStream outputStream = fileSystem.newOutputFile(Location.of("oci://bucket@namespace/file")).create()) {
                    outputStream.write(data);
                }

                assertThat(bodies).hasSize(2);
                assertThat(bodies.get(0)).isEqualTo(data);
                assertThat(bodies.get(1)).isEqualTo(data);
            }
            finally {
                fileSystemFactory.stop();
            }
        }
        finally {
            server.stop(0);
        }
    }

    @Test
    void testUploadRetriedAfterEarlyResponseSendsSameBody()
            throws Exception
    {
        byte[] data = new byte[16 * 1024 * 1024];
        ThreadLocalRandom.current().nextBytes(data);
        AtomicInteger requests = new AtomicInteger();
        List<byte[]> retriedBodies = new CopyOnWriteArrayList<>();
        CountDownLatch retried = new CountDownLatch(1);
        CountDownLatch drained = new CountDownLatch(1);
        ExecutorService executor = newCachedThreadPool(daemonThreadsNamed("test-oci-retries-%s"));
        HttpServer server = HttpServer.create(new InetSocketAddress(ofLiteral("127.0.0.1"), 0), 0);
        // the retry is served while the first request is still being read
        server.setExecutor(executor);
        server.createContext("/", exchange -> {
            try (exchange) {
                if (requests.incrementAndGet() == 1) {
                    exchange.getRequestBody().readNBytes(256 * 1024);
                    byte[] error = "{\"code\":\"ServiceUnavailable\",\"message\":\"Service unavailable\"}".getBytes(UTF_8);
                    exchange.getResponseHeaders().add("Content-Type", "application/json");
                    exchange.sendResponseHeaders(503, error.length);
                    exchange.getResponseBody().write(error);
                    exchange.getResponseBody().flush();
                    // a server may read the rest of a request that it has already answered
                    checkState(awaitUninterruptibly(retried, 10, SECONDS), "Timed out waiting for the retry");
                    try {
                        exchange.getRequestBody().readAllBytes();
                    }
                    finally {
                        drained.countDown();
                    }
                    return;
                }
                retried.countDown();
                checkState(awaitUninterruptibly(drained, 10, SECONDS), "Timed out waiting for the first request");
                retriedBodies.add(exchange.getRequestBody().readAllBytes());
                exchange.getResponseHeaders().add("ETag", "etag");
                exchange.sendResponseHeaders(200, -1);
            }
        });
        server.start();
        try {
            OciFileSystemConfig config = new OciFileSystemConfig()
                    .setAuthType(API_KEY)
                    .setEndpoint("http://127.0.0.1:" + server.getAddress().getPort())
                    // longer than the wait before the first retry, so that the first request is still open when the retry starts
                    .setReadTimeout(new Duration(5, SECONDS));
            OciFileSystemFactory fileSystemFactory = new OciFileSystemFactory(config, new OciClientFactory(config, new OciApiKeyAuth(randomApiKeyAuthConfig())));
            try {
                TrinoFileSystem fileSystem = fileSystemFactory.create(ConnectorIdentity.ofUser("test"));
                fileSystem.newOutputFile(Location.of("oci://bucket@namespace/file")).createOrOverwrite(data);

                assertThat(requests).hasValue(2);
                assertThat(retriedBodies).hasSize(1);
                assertThat(retriedBodies.getFirst()).isEqualTo(data);
            }
            finally {
                fileSystemFactory.stop();
            }
        }
        finally {
            server.stop(0);
            executor.shutdownNow();
        }
    }

    @Test
    void testExclusiveCreateIsNotRetried()
            throws Exception
    {
        assertNotRetried(fileSystem -> fileSystem.newOutputFile(Location.of("oci://bucket@namespace/file")).createExclusive(new byte[] {1}));
    }

    @Test
    void testRenameIsNotRetried()
            throws Exception
    {
        assertNotRetried(fileSystem -> fileSystem.renameFile(Location.of("oci://bucket@namespace/source"), Location.of("oci://bucket@namespace/target")));
    }

    private static void assertNotRetried(ThrowingConsumer<TrinoFileSystem> operation)
            throws Exception
    {
        AtomicInteger requests = new AtomicInteger();
        HttpServer server = HttpServer.create(new InetSocketAddress(ofLiteral("127.0.0.1"), 0), 0);
        server.createContext("/", exchange -> {
            try (exchange) {
                exchange.getRequestBody().readAllBytes();
                int status = 503;
                byte[] error = "{\"code\":\"ServiceUnavailable\",\"message\":\"Service unavailable\"}".getBytes(UTF_8);
                if (requests.incrementAndGet() > 1) {
                    // the first attempt ran, so a retry fails the precondition
                    status = 412;
                    error = "{\"code\":\"IfNoneMatchFailed\",\"message\":\"The target already exists\"}".getBytes(UTF_8);
                }
                exchange.getResponseHeaders().add("Content-Type", "application/json");
                exchange.sendResponseHeaders(status, error.length);
                exchange.getResponseBody().write(error);
            }
        });
        server.start();
        try {
            OciFileSystemConfig config = new OciFileSystemConfig()
                    .setAuthType(API_KEY)
                    .setEndpoint("http://127.0.0.1:" + server.getAddress().getPort());
            OciFileSystemFactory fileSystemFactory = new OciFileSystemFactory(config, new OciClientFactory(config, new OciApiKeyAuth(randomApiKeyAuthConfig())));
            try {
                TrinoFileSystem fileSystem = fileSystemFactory.create(ConnectorIdentity.ofUser("test"));
                assertThatThrownBy(() -> operation.accept(fileSystem))
                        .isExactlyInstanceOf(IOException.class);
                assertThat(requests).hasValue(1);
            }
            finally {
                fileSystemFactory.stop();
            }
        }
        finally {
            server.stop(0);
        }
    }

    @Test
    void testConnectTimeoutIsRetryable()
    {
        // the SDK wraps the UncheckedIOException of Airlift, which wraps the SocketTimeoutException of a Jetty connect timeout
        BmcException exception = new BmcException(true, "Connect Timeout", new UncheckedIOException(new SocketTimeoutException("Connect Timeout")), null);
        assertThat(handleOciException(exception, "Failed to open OCI file")).isExactlyInstanceOf(IOException.class);
    }

    @Test
    void testInterruptedRetryWaitKeepsInterruptStatus()
    {
        // the SDK waits between attempts on the calling thread and wraps the InterruptedException of the wait in a RuntimeException
        BmcException exception = BmcException.createClientSide("Unknown error", new RuntimeException(new InterruptedException()), null, null);
        try {
            assertThat(handleOciException(exception, "Failed to open OCI file")).isInstanceOf(InterruptedIOException.class);
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
        }
        finally {
            Thread.interrupted();
        }
    }
}
