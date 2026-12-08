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

import com.google.common.collect.ImmutableSet;
import com.google.common.io.CountingInputStream;
import com.oracle.bmc.http.client.HttpClient;
import com.oracle.bmc.http.client.HttpClientBuilder;
import com.oracle.bmc.http.client.HttpRequest;
import com.oracle.bmc.http.client.HttpResponse;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Isolated;

import javax.net.ssl.HostnameVerifier;
import javax.net.ssl.HttpsURLConnection;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;
import javax.security.auth.x500.X500Principal;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.KeyStore;
import java.security.cert.Certificate;
import java.security.cert.X509Certificate;
import java.security.spec.ECGenParameterSpec;
import java.time.Duration;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static com.google.common.base.Throwables.getCausalChain;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.collect.Sets.difference;
import static com.google.common.util.concurrent.Uninterruptibles.sleepUninterruptibly;
import static com.oracle.bmc.http.client.Method.GET;
import static com.oracle.bmc.http.client.Method.PUT;
import static com.oracle.bmc.http.client.StandardClientProperties.ASYNC_POOL_CORE_THREAD_TIMEOUT_ENABLED;
import static com.oracle.bmc.http.client.StandardClientProperties.ASYNC_POOL_SIZE;
import static com.oracle.bmc.http.client.StandardClientProperties.BUFFER_REQUEST;
import static com.oracle.bmc.http.client.StandardClientProperties.CONNECT_TIMEOUT;
import static com.oracle.bmc.http.client.StandardClientProperties.HOSTNAME_VERIFIER;
import static com.oracle.bmc.http.client.StandardClientProperties.KEY_STORE;
import static com.oracle.bmc.http.client.StandardClientProperties.PROXY;
import static com.oracle.bmc.http.client.StandardClientProperties.READ_TIMEOUT;
import static com.oracle.bmc.http.client.StandardClientProperties.SSL_CONTEXT;
import static com.oracle.bmc.http.client.StandardClientProperties.TRUST_STORE;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.security.cert.CertificateBuilder.certificateBuilder;
import static io.trino.testing.assertions.Assert.assertEventually;
import static java.net.InetAddress.ofLiteral;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

@Isolated("Counts the threads and connections of HTTP clients")
@TestInstance(PER_CLASS)
final class TestOciHttpClient
{
    private static final int MEGABYTE = 1024 * 1024;

    private final ExecutorService executor = newCachedThreadPool(daemonThreadsNamed("test-oci-http-%s"));

    @AfterAll
    void tearDown()
    {
        executor.shutdownNow();
    }

    @Test
    void testUploadIsStreamedWithContentLength()
            throws Exception
    {
        byte[] data = randomBytes(32 * MEGABYTE);
        CountingInputStream source = new CountingInputStream(new ByteArrayInputStream(data));
        AtomicLong readBeforeServer = new AtomicLong(-1);
        List<String> contentLengths = new CopyOnWriteArrayList<>();
        List<String> transferEncodings = new CopyOnWriteArrayList<>();
        List<byte[]> bodies = new CopyOnWriteArrayList<>();
        HttpServer server = startServer(exchange -> {
            try (exchange) {
                readBeforeServer.set(source.getCount());
                contentLengths.addAll(exchange.getRequestHeaders().getOrDefault("Content-Length", List.of()));
                transferEncodings.addAll(exchange.getRequestHeaders().getOrDefault("Transfer-Encoding", List.of()));
                bodies.add(exchange.getRequestBody().readAllBytes());
                exchange.sendResponseHeaders(200, -1);
            }
        });
        try (HttpClient client = new OciHttpProvider(10).newBuilder().baseUri(uri(server)).build()) {
            execute(client.createRequest(PUT).body(source, data.length)).close();

            assertThat(contentLengths).containsExactly(String.valueOf(data.length));
            assertThat(transferEncodings).isEmpty();
            assertThat(bodies).hasSize(1);
            assertThat(bodies.getFirst()).isEqualTo(data);
            assertThat(readBeforeServer.get()).isBetween(0L, 4L * MEGABYTE);
        }
        finally {
            server.stop(0);
        }
    }

    @Test
    void testSlowUploadOutlivesReadTimeout()
            throws Exception
    {
        byte[] data = randomBytes(30 * MEGABYTE);
        List<byte[]> bodies = new CopyOnWriteArrayList<>();
        HttpServer server = startServer(exchange -> {
            try (exchange) {
                InputStream body = exchange.getRequestBody();
                byte[] received = new byte[data.length];
                int position = 0;
                while (position < data.length) {
                    position += body.readNBytes(received, position, MEGABYTE);
                    sleepUninterruptibly(Duration.ofMillis(100));
                }
                bodies.add(received);
                exchange.sendResponseHeaders(200, -1);
            }
        });
        try (HttpClient client = new OciHttpProvider(10).newBuilder()
                .baseUri(uri(server))
                .property(READ_TIMEOUT, Duration.ofSeconds(1))
                .build();
                HttpResponse response = execute(client.createRequest(PUT).body(new ByteArrayInputStream(data), data.length))) {
            assertThat(response.status()).isEqualTo(200);
            assertThat(bodies).hasSize(1);
            assertThat(bodies.getFirst()).isEqualTo(data);
        }
        finally {
            server.stop(0);
        }
    }

    @Test
    void testStalledUploadFails()
            throws Exception
    {
        byte[] data = randomBytes(32 * MEGABYTE);
        HttpServer server = startServer(exchange -> {
            try (exchange) {
                sleepUninterruptibly(Duration.ofSeconds(3));
                exchange.getRequestBody().readAllBytes();
                exchange.sendResponseHeaders(200, -1);
            }
        });
        try (HttpClient client = new OciHttpProvider(10).newBuilder()
                .baseUri(uri(server))
                .property(READ_TIMEOUT, Duration.ofSeconds(1))
                .build()) {
            assertThatThrownBy(() -> execute(client.createRequest(PUT).body(new ByteArrayInputStream(data), data.length)))
                    .satisfies(failure -> assertThat(getCausalChain(failure)).anyMatch(exception -> client.isProcessingException((Exception) exception)));
        }
        finally {
            server.stop(0);
        }
    }

    @Test
    void testStalledDownloadFails()
            throws Exception
    {
        HttpServer server = startServer(exchange -> {
            try (exchange) {
                exchange.sendResponseHeaders(200, 64 * 1024);
                exchange.getResponseBody().write(new byte[32 * 1024]);
                exchange.getResponseBody().flush();
                sleepUninterruptibly(Duration.ofSeconds(3));
                exchange.getResponseBody().write(new byte[32 * 1024]);
            }
        });
        try (HttpClient client = new OciHttpProvider(10).newBuilder()
                .baseUri(uri(server))
                .property(READ_TIMEOUT, Duration.ofSeconds(1))
                .build();
                HttpResponse response = execute(client.createRequest(GET));
                InputStream stream = response.streamBody().toCompletableFuture().join()) {
            assertThat(stream.readNBytes(32 * 1024)).hasSize(32 * 1024);
            assertThatThrownBy(stream::readAllBytes)
                    .isInstanceOf(IOException.class);
        }
        finally {
            server.stop(0);
        }
    }

    @Test
    void testClosedStreamReusesConnection()
            throws Exception
    {
        assertConnectionReuse(0, true);
        assertConnectionReuse(8192, true);
        assertConnectionReuse(8193, false);
    }

    private void assertConnectionReuse(int unreadBytes, boolean reused)
            throws Exception
    {
        byte[] data = randomBytes(100 * 1024);
        List<Integer> ports = new CopyOnWriteArrayList<>();
        HttpServer server = startServer(exchange -> {
            try (exchange) {
                ports.add(exchange.getRemoteAddress().getPort());
                exchange.sendResponseHeaders(200, data.length);
                exchange.getResponseBody().write(data);
            }
        });
        try (HttpClient client = new OciHttpProvider(1).newBuilder().baseUri(uri(server)).build()) {
            try (HttpResponse response = execute(client.createRequest(GET))) {
                InputStream stream = response.streamBody().toCompletableFuture().join();
                assertThat(stream.readNBytes(data.length - unreadBytes)).hasSize(data.length - unreadBytes);
                stream.close();
            }
            try (HttpResponse response = execute(client.createRequest(GET))) {
                assertThat(response.streamBody().toCompletableFuture().join().readAllBytes()).isEqualTo(data);
            }

            assertThat(ports).hasSize(2);
            assertThat(ports.get(0).equals(ports.get(1))).isEqualTo(reused);
        }
        finally {
            server.stop(0);
        }
    }

    @Test
    void testTruncatedBodyFails()
            throws Exception
    {
        HttpServer server = startServer(exchange -> {
            try (exchange) {
                exchange.sendResponseHeaders(200, 100_000);
                exchange.getResponseBody().write(new byte[50_000]);
            }
        });
        try (HttpClient client = new OciHttpProvider(10).newBuilder().baseUri(uri(server)).build();
                HttpResponse response = execute(client.createRequest(GET));
                InputStream stream = response.streamBody().toCompletableFuture().join()) {
            assertThat(stream.readNBytes(50_000)).hasSize(50_000);
            assertThatThrownBy(stream::read)
                    .isInstanceOf(IOException.class);
        }
        finally {
            server.stop(0);
        }
    }

    @Test
    void testErrorBodyIsReadTwice()
            throws Exception
    {
        String error = "{\"code\":\"Conflict\",\"message\":\"busy\",\"unknown\":1}";
        List<Integer> ports = new CopyOnWriteArrayList<>();
        HttpServer server = startServer(exchange -> {
            try (exchange) {
                ports.add(exchange.getRemoteAddress().getPort());
                byte[] body = error.getBytes(UTF_8);
                exchange.getResponseHeaders().add("Content-Type", "application/json");
                exchange.sendResponseHeaders(409, body.length);
                exchange.getResponseBody().write(body);
            }
        });
        try (HttpClient client = new OciHttpProvider(10).newBuilder().baseUri(uri(server)).build()) {
            for (int i = 0; i < 2; i++) {
                try (HttpResponse response = execute(client.createRequest(GET))) {
                    assertThat(response.status()).isEqualTo(409);
                    assertThat(response.body(ErrorBody.class).toCompletableFuture().join()).isEqualTo(new ErrorBody("Conflict", "busy"));
                    assertThat(response.textBody().toCompletableFuture().join()).isEqualTo(error);
                }
            }

            assertThat(ports).hasSize(2);
            assertThat(ImmutableSet.copyOf(ports)).hasSize(1);
        }
        finally {
            server.stop(0);
        }
    }

    @Test
    void testEmptyBody()
            throws Exception
    {
        HttpServer server = startServer(exchange -> {
            try (exchange) {
                exchange.getResponseHeaders().add("Content-Type", "application/json");
                exchange.sendResponseHeaders(200, -1);
            }
        });
        try (HttpClient client = new OciHttpProvider(10).newBuilder().baseUri(uri(server)).build();
                HttpResponse response = execute(client.createRequest(GET))) {
            assertThat(response.body(Map.class).toCompletableFuture().join()).isNull();
            assertThat(response.textBody().toCompletableFuture().join()).isEmpty();
        }
        finally {
            server.stop(0);
        }
    }

    @Test
    void testRequestUriIsSentAsGiven()
            throws Exception
    {
        List<String> uris = new CopyOnWriteArrayList<>();
        HttpServer server = startServer(exchange -> {
            try (exchange) {
                uris.add(exchange.getRequestURI().toString());
                exchange.sendResponseHeaders(200, -1);
            }
        });
        try (HttpClient client = new OciHttpProvider(10).newBuilder().baseUri(uri(server)).build()) {
            HttpRequest request = client.createRequest(GET)
                    .appendPathPart("n")
                    .appendPathPart("dir%2Fa%20b+c%25d")
                    .query("prefix", "dir%2Fa%20b+c%25d");
            execute(request).close();

            assertThat(request.uri()).isEqualTo(uri(server).resolve("/n/dir%2Fa%20b+c%25d?prefix=dir%2Fa%20b+c%25d"));
            assertThat(uris).containsExactly("/n/dir%2Fa%20b+c%25d?prefix=dir%2Fa%20b+c%25d");
        }
        finally {
            server.stop(0);
        }
    }

    @Test
    void testInterceptorsRunInPriorityOrder()
            throws Exception
    {
        List<String> headers = new CopyOnWriteArrayList<>();
        HttpServer server = startServer(exchange -> {
            try (exchange) {
                headers.addAll(exchange.getRequestHeaders().getOrDefault("X-Interceptor", List.of()));
                exchange.sendResponseHeaders(200, -1);
            }
        });
        List<Integer> calls = new CopyOnWriteArrayList<>();
        try (HttpClient client = new OciHttpProvider(10).newBuilder()
                .baseUri(uri(server))
                .registerRequestInterceptor(3, _ -> calls.add(3))
                .registerRequestInterceptor(1, request -> {
                    calls.add(1);
                    request.header("X-Interceptor", "first");
                })
                .registerRequestInterceptor(2, _ -> calls.add(2))
                .build()) {
            execute(client.createRequest(GET)).close();

            assertThat(calls).containsExactly(1, 2, 3);
            assertThat(headers).containsExactly("first");
        }
        finally {
            server.stop(0);
        }
    }

    @Test
    void testMaxConnections()
            throws Exception
    {
        Set<Integer> ports = ConcurrentHashMap.newKeySet();
        AtomicInteger active = new AtomicInteger();
        AtomicInteger maxActive = new AtomicInteger();
        HttpServer server = startServer(exchange -> {
            try (exchange) {
                ports.add(exchange.getRemoteAddress().getPort());
                maxActive.accumulateAndGet(active.incrementAndGet(), Math::max);
                sleepUninterruptibly(Duration.ofMillis(500));
                active.decrementAndGet();
                exchange.sendResponseHeaders(200, -1);
            }
        });
        try (HttpClient client = new OciHttpProvider(2).newBuilder().baseUri(uri(server)).build()) {
            List<Future<Integer>> statuses = new ArrayList<>();
            for (int i = 0; i < 6; i++) {
                statuses.add(executor.submit(() -> {
                    try (HttpResponse response = execute(client.createRequest(GET))) {
                        return response.status();
                    }
                }));
            }
            for (Future<Integer> status : statuses) {
                assertThat(status.get()).isEqualTo(200);
            }

            assertThat(maxActive.get()).isEqualTo(2);
            assertThat(ports).hasSize(2);
        }
        finally {
            server.stop(0);
        }
    }

    @Test
    void testCloseStopsThreads()
            throws Exception
    {
        Set<Thread> threadsBefore = clientThreads();
        HttpServer server = startServer(exchange -> {
            try (exchange) {
                exchange.sendResponseHeaders(200, -1);
            }
        });
        try {
            HttpClient client = new OciHttpProvider(10).newBuilder().baseUri(uri(server)).build();
            try (client) {
                execute(client.createRequest(GET)).close();
                assertThat(difference(clientThreads(), threadsBefore)).isNotEmpty();
            }
            assertEventually(() -> assertThat(difference(clientThreads(), threadsBefore)).isEmpty());

            client.close();
        }
        finally {
            server.stop(0);
        }
    }

    @Test
    void testClientOfDefaultProviderHoldsNoThreads()
            throws Exception
    {
        Set<Thread> threadsBefore = clientThreads();
        HttpServer server = startServer(exchange -> {
            try (exchange) {
                byte[] body = "ok".getBytes(UTF_8);
                exchange.sendResponseHeaders(200, body.length);
                exchange.getResponseBody().write(body);
            }
        });
        try (HttpClient client = new OciHttpProvider().newBuilder().baseUri(uri(server)).build()) {
            try (HttpResponse response = execute(client.createRequest(GET))) {
                assertThat(response.textBody().toCompletableFuture().join()).isEqualTo("ok");
            }
            assertEventually(() -> assertThat(difference(clientThreads(), threadsBefore)).isEmpty());

            try (HttpResponse response = execute(client.createRequest(GET))) {
                assertThat(response.textBody().toCompletableFuture().join()).isEqualTo("ok");
            }
        }
        finally {
            server.stop(0);
        }
    }

    @Test
    void testZeroConnectTimeout()
            throws Exception
    {
        HttpServer server = startServer(exchange -> {
            try (exchange) {
                exchange.sendResponseHeaders(200, -1);
            }
        });
        try (HttpClient client = new OciHttpProvider().newBuilder()
                .baseUri(uri(server))
                .property(CONNECT_TIMEOUT, Duration.ZERO)
                .build();
                HttpResponse response = execute(client.createRequest(GET))) {
            assertThat(response.status()).isEqualTo(200);
        }
        finally {
            server.stop(0);
        }
    }

    @Test
    void testUnsupportedProperty()
            throws Exception
    {
        HttpClientBuilder builder = new OciHttpProvider().newBuilder();
        assertThatThrownBy(() -> builder.property(PROXY, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Unknown or unsupported HTTP client property proxy");
        assertThatThrownBy(() -> builder.property(KEY_STORE, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Unknown or unsupported HTTP client property keyStore");
        assertThatThrownBy(() -> builder.property(TRUST_STORE, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Unknown or unsupported HTTP client property trustStore");

        builder.property(READ_TIMEOUT, Duration.ofSeconds(1))
                .property(CONNECT_TIMEOUT, Duration.ofSeconds(1))
                .property(SSL_CONTEXT, SSLContext.getDefault())
                .property(HOSTNAME_VERIFIER, (_, _) -> true)
                .property(BUFFER_REQUEST, false)
                .property(ASYNC_POOL_SIZE, 1)
                .property(ASYNC_POOL_CORE_THREAD_TIMEOUT_ENABLED, true);
    }

    @Test
    void testTlsSettingsApplyToOneClient()
            throws Exception
    {
        HostnameVerifier defaultHostnameVerifier = HttpsURLConnection.getDefaultHostnameVerifier();
        SSLContext defaultSslContext = SSLContext.getDefault();

        KeyPairGenerator keyPairGenerator = KeyPairGenerator.getInstance("EC");
        keyPairGenerator.initialize(new ECGenParameterSpec("secp256r1"));
        KeyPair keyPair = keyPairGenerator.generateKeyPair();
        X500Principal name = new X500Principal("CN=testing");
        X509Certificate certificate = certificateBuilder()
                .setKeyPair(keyPair)
                .setSerialNumber(1)
                .setIssuer(name)
                .setSubject(name)
                .setNotBefore(LocalDate.now().minusDays(1))
                .setNotAfter(LocalDate.now().plusDays(1))
                .addSanDnsName("oci.invalid")
                .buildSelfSigned();

        char[] password = "password".toCharArray();
        KeyStore keyStore = KeyStore.getInstance("PKCS12");
        keyStore.load(null, null);
        keyStore.setKeyEntry("server", keyPair.getPrivate(), password, new Certificate[] {certificate});
        KeyManagerFactory keyManagerFactory = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        keyManagerFactory.init(keyStore, password);
        SSLContext serverSslContext = SSLContext.getInstance("TLS");
        serverSslContext.init(keyManagerFactory.getKeyManagers(), null, null);

        KeyStore trustStore = KeyStore.getInstance("PKCS12");
        trustStore.load(null, null);
        trustStore.setCertificateEntry("authority", certificate);
        TrustManagerFactory trustManagerFactory = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        trustManagerFactory.init(trustStore);
        SSLContext clientSslContext = SSLContext.getInstance("TLS");
        clientSslContext.init(null, trustManagerFactory.getTrustManagers(), null);

        HttpsServer server = HttpsServer.create(new InetSocketAddress(ofLiteral("127.0.0.1"), 0), 0);
        server.setHttpsConfigurator(new HttpsConfigurator(serverSslContext));
        server.createContext("/", exchange -> {
            try (exchange) {
                exchange.sendResponseHeaders(200, -1);
            }
        });
        server.setExecutor(executor);
        server.start();
        URI uri = URI.create("https://127.0.0.1:" + server.getAddress().getPort());
        try {
            HttpClientBuilder builder = new OciHttpProvider().newBuilder()
                    .baseUri(uri)
                    .property(SSL_CONTEXT, clientSslContext)
                    .property(HOSTNAME_VERIFIER, (_, _) -> true);
            try (HttpClient client = builder.build()) {
                builder.property(HOSTNAME_VERIFIER, (_, _) -> false);
                try (HttpResponse response = execute(client.createRequest(GET))) {
                    assertThat(response.status()).isEqualTo(200);
                }
            }

            try (HttpClient client = new OciHttpProvider().newBuilder()
                    .baseUri(uri)
                    .property(SSL_CONTEXT, clientSslContext)
                    .property(HOSTNAME_VERIFIER, (_, _) -> false)
                    .build()) {
                assertThatThrownBy(() -> execute(client.createRequest(GET)))
                        .hasStackTraceContaining("Host name verification failed for host: 127.0.0.1");
            }

            try (HttpClient client = new OciHttpProvider().newBuilder()
                    .baseUri(uri)
                    .property(SSL_CONTEXT, clientSslContext)
                    .build()) {
                assertThatThrownBy(() -> execute(client.createRequest(GET)))
                        .hasStackTraceContaining("No subject alternative names matching IP address 127.0.0.1 found");
            }

            try (HttpClient client = new OciHttpProvider().newBuilder().baseUri(uri).build()) {
                assertThatThrownBy(() -> execute(client.createRequest(GET)))
                        .hasStackTraceContaining("PKIX path building failed");
            }
        }
        finally {
            server.stop(0);
        }

        assertThat(HttpsURLConnection.getDefaultHostnameVerifier()).isSameAs(defaultHostnameVerifier);
        assertThat(SSLContext.getDefault()).isSameAs(defaultSslContext);
    }

    private HttpServer startServer(HttpHandler handler)
            throws IOException
    {
        HttpServer server = HttpServer.create(new InetSocketAddress(ofLiteral("127.0.0.1"), 0), 0);
        server.createContext("/", handler);
        server.setExecutor(executor);
        server.start();
        return server;
    }

    private static URI uri(HttpServer server)
    {
        return URI.create("http://127.0.0.1:" + server.getAddress().getPort());
    }

    private static HttpResponse execute(HttpRequest request)
    {
        return request.execute().toCompletableFuture().join();
    }

    private static Set<Thread> clientThreads()
    {
        return Thread.getAllStackTraces().keySet().stream()
                .filter(thread -> thread.getName().startsWith("http-client-oci"))
                .collect(toImmutableSet());
    }

    private static byte[] randomBytes(int length)
    {
        byte[] bytes = new byte[length];
        ThreadLocalRandom.current().nextBytes(bytes);
        return bytes;
    }

    private record ErrorBody(String code, String message) {}
}
