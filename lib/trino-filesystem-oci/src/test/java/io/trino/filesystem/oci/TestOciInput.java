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

import com.google.common.primitives.Bytes;
import com.sun.net.httpserver.HttpServer;
import io.airlift.units.Duration;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoFileSystemException;
import io.trino.filesystem.TrinoInput;
import io.trino.filesystem.TrinoInputStream;
import io.trino.spi.security.ConnectorIdentity;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.ThrowingConsumer;

import java.io.InterruptedIOException;
import java.net.InetSocketAddress;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static com.google.common.util.concurrent.Uninterruptibles.awaitUninterruptibly;
import static com.google.common.util.concurrent.Uninterruptibles.sleepUninterruptibly;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.trino.filesystem.oci.OciFileSystemConfig.AuthType.API_KEY;
import static io.trino.filesystem.oci.TestingOciApiKey.randomApiKeyAuthConfig;
import static io.trino.testing.assertions.Assert.assertEventually;
import static java.lang.Integer.parseInt;
import static java.lang.Thread.State.WAITING;
import static java.net.InetAddress.ofLiteral;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestOciInput
{
    private static final int SENT_BYTES = 64 * 1024;

    @Test
    void testUnsatisfiableSuffixRangeReadsNothing()
            throws Exception
    {
        List<String> ranges = new CopyOnWriteArrayList<>();
        HttpServer server = HttpServer.create(new InetSocketAddress(ofLiteral("127.0.0.1"), 0), 0);
        server.createContext("/", exchange -> {
            try (exchange) {
                ranges.add(exchange.getRequestHeaders().getFirst("Range"));
                byte[] error = "{\"code\":\"InvalidRange\",\"message\":\"Range not satisfiable\"}".getBytes(UTF_8);
                exchange.getResponseHeaders().add("Content-Type", "application/json");
                exchange.sendResponseHeaders(416, error.length);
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
                try (TrinoInput input = fileSystem.newInputFile(Location.of("oci://bucket@namespace/file")).newInput()) {
                    assertThat(input.readTail(new byte[4], 0, 4)).isEqualTo(0);
                }
                try (TrinoInput input = fileSystem.newInputFile(Location.of("oci://bucket@namespace/file"), 0).newInput()) {
                    assertThat(input.readTail(new byte[4], 0, 4)).isEqualTo(0);
                }
                assertThat(ranges).containsExactly("bytes=-4", "bytes=-4");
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
    void testArchivedObjectFails()
            throws Exception
    {
        HttpServer server = HttpServer.create(new InetSocketAddress(ofLiteral("127.0.0.1"), 0), 0);
        server.createContext("/", exchange -> {
            try (exchange) {
                byte[] error = "{\"code\":\"NotRestored\",\"message\":\"The object is archived\"}".getBytes(UTF_8);
                exchange.getResponseHeaders().add("Content-Type", "application/json");
                exchange.sendResponseHeaders(409, error.length);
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
                Location location = Location.of("oci://bucket@namespace/file");
                try (TrinoInput input = fileSystem.newInputFile(location).newInput()) {
                    assertThatThrownBy(() -> input.readFully(0, new byte[1], 0, 1))
                            .isInstanceOf(TrinoFileSystemException.class)
                            .hasMessage("OCI object is archived and must be restored before it can be read: " + location);
                }
                try (TrinoInputStream stream = fileSystem.newInputFile(location).newStream()) {
                    assertThatThrownBy(stream::read)
                            .isInstanceOf(TrinoFileSystemException.class)
                            .hasMessage("OCI object is archived and must be restored before it can be read: " + location);
                }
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
    void testPausedStreamReadsWholeObject()
            throws Exception
    {
        byte[] data = new byte[16 * 1024 * 1024];
        ThreadLocalRandom.current().nextBytes(data);
        HttpServer server = HttpServer.create(new InetSocketAddress(ofLiteral("127.0.0.1"), 0), 0);
        server.createContext("/", exchange -> {
            try (exchange) {
                String range = exchange.getRequestHeaders().getFirst("Range");
                if (range == null) {
                    exchange.sendResponseHeaders(200, data.length);
                    exchange.getResponseBody().write(data);
                    return;
                }
                int start = parseInt(range.substring("bytes=".length(), range.length() - 1));
                exchange.getResponseHeaders().add("Content-Range", "bytes %s-%s/%s".formatted(start, data.length - 1, data.length));
                exchange.sendResponseHeaders(206, data.length - start);
                exchange.getResponseBody().write(data, start, data.length - start);
            }
        });
        server.start();
        try {
            OciFileSystemConfig config = new OciFileSystemConfig()
                    .setAuthType(API_KEY)
                    .setEndpoint("http://127.0.0.1:" + server.getAddress().getPort())
                    .setReadTimeout(new Duration(1, SECONDS));
            OciFileSystemFactory fileSystemFactory = new OciFileSystemFactory(config, new OciClientFactory(config, new OciApiKeyAuth(randomApiKeyAuthConfig())));
            try {
                TrinoFileSystem fileSystem = fileSystemFactory.create(ConnectorIdentity.ofUser("test"));
                try (TrinoInputStream stream = fileSystem.newInputFile(Location.of("oci://bucket@namespace/file")).newStream()) {
                    byte[] head = stream.readNBytes(1024);
                    sleepUninterruptibly(3, SECONDS);
                    assertThat(Bytes.concat(head, stream.readAllBytes())).isEqualTo(data);
                }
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
    void testInterruptedRead()
            throws Exception
    {
        CountDownLatch received = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        HttpServer server = HttpServer.create(new InetSocketAddress(ofLiteral("127.0.0.1"), 0), 0);
        server.createContext("/", exchange -> {
            try (exchange) {
                received.countDown();
                awaitUninterruptibly(release);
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
                AtomicReference<Throwable> failure = new AtomicReference<>();
                AtomicBoolean interrupted = new AtomicBoolean();
                Thread reader = new Thread(() -> {
                    try (TrinoInputStream stream = fileSystem.newInputFile(Location.of("oci://bucket@namespace/file")).newStream()) {
                        stream.read();
                    }
                    catch (Throwable t) {
                        failure.set(t);
                        interrupted.set(Thread.currentThread().isInterrupted());
                    }
                });
                reader.start();
                assertThat(received.await(10, SECONDS)).isTrue();
                reader.interrupt();
                reader.join(SECONDS.toMillis(10));

                assertThat(reader.isAlive()).isFalse();
                assertThat(failure.get()).isInstanceOf(InterruptedIOException.class);
                assertThat(interrupted).isTrue();
            }
            finally {
                fileSystemFactory.stop();
            }
        }
        finally {
            release.countDown();
            server.stop(0);
        }
    }

    @Test
    void testInterruptedStreamRead()
            throws Exception
    {
        // closing the stream drops the connection, as too much of the body is left
        assertInterruptedWhileReadingBody(1024 * 1024, fileSystem -> {
            try (TrinoInputStream stream = fileSystem.newInputFile(Location.of("oci://bucket@namespace/file")).newStream()) {
                stream.readNBytes(SENT_BYTES);
                stream.read();
            }
        });
    }

    @Test
    void testInterruptedStreamReadNearEnd()
            throws Exception
    {
        // closing the stream reads the rest of the body
        assertInterruptedWhileReadingBody(SENT_BYTES + 1024, fileSystem -> {
            try (TrinoInputStream stream = fileSystem.newInputFile(Location.of("oci://bucket@namespace/file")).newStream()) {
                stream.readNBytes(SENT_BYTES);
                stream.read();
            }
        });
    }

    @Test
    void testInterruptedInputRead()
            throws Exception
    {
        assertInterruptedWhileReadingBody(1024 * 1024, fileSystem -> {
            try (TrinoInput input = fileSystem.newInputFile(Location.of("oci://bucket@namespace/file")).newInput()) {
                byte[] buffer = new byte[1024 * 1024];
                input.readFully(0, buffer, 0, buffer.length);
            }
        });
    }

    @Test
    void testInterruptedListing()
            throws Exception
    {
        assertInterruptedWhileReadingBody(1024 * 1024, fileSystem -> fileSystem.listDirectories(Location.of("oci://bucket@namespace/directory/")));
    }

    private static void assertInterruptedWhileReadingBody(int length, ThrowingConsumer<TrinoFileSystem> operation)
            throws Exception
    {
        CountDownLatch release = new CountDownLatch(1);
        ExecutorService executor = newCachedThreadPool(daemonThreadsNamed("test-oci-input-%s"));
        HttpServer server = HttpServer.create(new InetSocketAddress(ofLiteral("127.0.0.1"), 0), 0);
        // a reopened or retried request is answered while the first one stalls
        server.setExecutor(executor);
        server.createContext("/", exchange -> {
            try (exchange) {
                exchange.sendResponseHeaders(200, length);
                exchange.getResponseBody().write(new byte[SENT_BYTES]);
                exchange.getResponseBody().flush();
                awaitUninterruptibly(release);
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
                AtomicReference<Throwable> failure = new AtomicReference<>();
                AtomicBoolean interrupted = new AtomicBoolean();
                Thread reader = new Thread(() -> {
                    try {
                        operation.accept(fileSystem);
                    }
                    catch (Throwable t) {
                        failure.set(t);
                        interrupted.set(Thread.currentThread().isInterrupted());
                    }
                });
                reader.start();
                // the wait for the response headers has a timeout, the wait for more of the body has none
                assertEventually(() -> assertThat(reader.getState()).isEqualTo(WAITING));
                reader.interrupt();
                reader.join(SECONDS.toMillis(10));

                assertThat(reader.isAlive()).isFalse();
                assertThat(failure.get()).isInstanceOf(InterruptedIOException.class);
                assertThat(interrupted).isTrue();
            }
            finally {
                fileSystemFactory.stop();
            }
        }
        finally {
            release.countDown();
            server.stop(0);
            executor.shutdownNow();
        }
    }
}
