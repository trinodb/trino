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
import com.azure.core.http.HttpRequest;
import com.azure.core.http.HttpResponse;
import com.azure.core.util.TracingOptions;
import com.azure.identity.ClientSecretCredential;
import com.azure.identity.ClientSecretCredentialBuilder;
import io.airlift.testing.TestingClock;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.opentelemetry.api.OpenTelemetry;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoFileSystemException;
import io.trino.filesystem.UriLocation;
import io.trino.spi.security.ConnectorIdentity;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.nio.ByteBuffer;
import java.nio.charset.Charset;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Base64;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static java.util.concurrent.TimeUnit.HOURS;
import static java.util.concurrent.TimeUnit.MINUTES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
final class TestAzureFileSystemPresignedUri
{
    private static final String ACCOUNT = "spoolaccount";
    private static final String DUMMY_KEY = Base64.getEncoder().encodeToString("01234567890123456789012345678901".getBytes(UTF_8));
    private static final Pattern EXPIRY_TAG = Pattern.compile("<Expiry>([^<]+)</Expiry>");

    private final ExecutorService executor = newCachedThreadPool(daemonThreadsNamed("test-azure-presign-%s"));

    @AfterAll
    void tearDown()
    {
        executor.shutdownNow();
    }

    @Test
    void testOauthUserDelegationKeyCaching()
            throws Exception
    {
        TestingClock clock = new TestingClock();
        AtomicInteger delegationKeyRequests = new AtomicInteger();
        AzureFileSystem fileSystem = createOauthFileSystem(delegationKeyHttpClient(clock, delegationKeyRequests, null), clock);

        for (int i = 0; i < 100; i++) {
            Location location = Location.of("abfs://container@%s.dfs.core.windows.net/segments/seg-%d".formatted(ACCOUNT, i));
            Optional<UriLocation> presigned = fileSystem.preSignedUri(location, new Duration(1, HOURS));
            assertThat(presigned).isPresent();
            assertThat(presigned.orElseThrow().uri().toString())
                    .startsWith("https://%s.blob.core.windows.net/container/segments%%2Fseg-%d?".formatted(ACCOUNT, i))
                    .contains("sig=")
                    .contains("skoid=");
        }

        assertThat(delegationKeyRequests.get()).isEqualTo(1);
    }

    @Test
    void testOauthUserDelegationKeySharedAcrossFileSystemsFromFactory()
            throws Exception
    {
        TestingClock clock = new TestingClock();
        AtomicInteger delegationKeyRequests = new AtomicInteger();
        AzureAuthOauth auth = createOauthAuth();
        AzureFileSystemFactory factory = new AzureFileSystemFactory(
                OpenTelemetry.noop(),
                auth,
                new AzureFileSystemConfig(),
                Optional.of(delegationKeyHttpClient(clock, delegationKeyRequests, null)));
        try {
            TrinoFileSystem first = factory.create(ConnectorIdentity.ofUser("user-1"));
            TrinoFileSystem second = factory.create(ConnectorIdentity.ofUser("user-2"));
            Location location = Location.of("abfs://container@%s.dfs.core.windows.net/segments/seg-0".formatted(ACCOUNT));

            assertThat(first.preSignedUri(location, new Duration(1, HOURS))).isPresent();
            assertThat(second.preSignedUri(location, new Duration(1, HOURS))).isPresent();
            assertThat(delegationKeyRequests.get()).isEqualTo(1);
        }
        finally {
            factory.destroy();
        }
    }

    @Test
    void testOauthUserDelegationKeyRefreshesBeforeExpiry()
            throws Exception
    {
        TestingClock clock = new TestingClock();
        List<OffsetDateTime> requestedExpiries = new CopyOnWriteArrayList<>();
        AzureFileSystem fileSystem = createOauthFileSystem(delegationKeyHttpClient(clock, requestedExpiries, null), clock);
        Location location = Location.of("abfs://container@%s.dfs.core.windows.net/segments/seg-0".formatted(ACCOUNT));

        // First call requests a key valid for ttl (1h) + 1h extra validity = 2h
        OffsetDateTime firstCallTime = OffsetDateTime.ofInstant(clock.instant(), ZoneOffset.UTC).withNano(0);
        fileSystem.preSignedUri(location, new Duration(1, HOURS));
        assertThat(requestedExpiries).containsExactly(firstCallTime.plusHours(2));

        // 50m later: key has 1h10m left, which still covers 1h TTL + 5m refresh margin
        clock.increment(50, MINUTES);
        fileSystem.preSignedUri(location, new Duration(1, HOURS));
        assertThat(requestedExpiries).hasSize(1);

        // 6m later (56m total): key has 1h04m left (< 1h TTL + 5m refresh margin) -> refreshes
        clock.increment(6, MINUTES);
        OffsetDateTime refreshTime = OffsetDateTime.ofInstant(clock.instant(), ZoneOffset.UTC).withNano(0);
        fileSystem.preSignedUri(location, new Duration(1, HOURS));
        assertThat(requestedExpiries).containsExactly(firstCallTime.plusHours(2), refreshTime.plusHours(2));

        // Next call reuses the refreshed key
        clock.increment(10, MINUTES);
        fileSystem.preSignedUri(location, new Duration(1, HOURS));
        assertThat(requestedExpiries).hasSize(2);
    }

    @Test
    void testOauthUserDelegationKeyCachedPerAccount()
            throws Exception
    {
        TestingClock clock = new TestingClock();
        AtomicInteger delegationKeyRequests = new AtomicInteger();
        AzureFileSystem fileSystem = createOauthFileSystem(delegationKeyHttpClient(clock, delegationKeyRequests, null), clock);

        for (int i = 0; i < 10; i++) {
            fileSystem.preSignedUri(Location.of("abfs://c@account1.dfs.core.windows.net/seg-" + i), new Duration(1, HOURS));
            fileSystem.preSignedUri(Location.of("abfs://c@account2.dfs.core.windows.net/seg-" + i), new Duration(1, HOURS));
        }

        assertThat(delegationKeyRequests.get()).isEqualTo(2);
    }

    @Test
    void testOauthUserDelegationKeyFailureDoesNotPoisonCache()
            throws Exception
    {
        TestingClock clock = new TestingClock();
        AtomicInteger delegationKeyRequests = new AtomicInteger();
        AtomicBoolean failWithForbidden = new AtomicBoolean(true);
        AzureFileSystem fileSystem = createOauthFileSystem(delegationKeyHttpClient(clock, delegationKeyRequests, failWithForbidden), clock);
        Location location = Location.of("abfs://container@%s.dfs.core.windows.net/segments/seg-0".formatted(ACCOUNT));

        assertThatThrownBy(() -> fileSystem.preSignedUri(location, new Duration(1, HOURS)))
                .isInstanceOf(TrinoFileSystemException.class)
                .satisfies(e -> assertThat(TrinoFileSystem.isUnrecoverableException(e)).isTrue());

        failWithForbidden.set(false);
        assertThat(fileSystem.preSignedUri(location, new Duration(1, HOURS))).isPresent();
        assertThat(delegationKeyRequests.get()).isEqualTo(2);
    }

    @Test
    void testOauthUserDelegationKeyInvalidEndpointThrowsIllegalArgumentException()
    {
        TestingClock clock = new TestingClock();
        AzureFileSystem fileSystem = createOauthFileSystem(delegationKeyHttpClient(clock, new AtomicInteger(), null), clock, "bad endpoint!");
        Location location = Location.of("abfs://container@%s.dfs.core.windows.net/segments/seg-0".formatted(ACCOUNT));

        assertThatThrownBy(() -> fileSystem.preSignedUri(location, new Duration(1, HOURS)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private AzureFileSystem createOauthFileSystem(HttpClient storageHttpClient, TestingClock clock)
    {
        return createOauthFileSystem(storageHttpClient, clock, "core.windows.net");
    }

    private AzureFileSystem createOauthFileSystem(HttpClient storageHttpClient, TestingClock clock, String endpoint)
    {
        return new AzureFileSystem(
                storageHttpClient,
                (_, next) -> next.process(),
                executor,
                new TracingOptions(),
                createOauthAuth(),
                endpoint,
                Optional.empty(),
                DataSize.of(4, MEGABYTE),
                DataSize.of(4, MEGABYTE),
                8,
                DataSize.of(4, MEGABYTE),
                false,
                new AzureUserDelegationKeys(clock));
    }

    private static AzureAuthOauth createOauthAuth()
    {
        HttpClient tokenHttpClient = request -> {
            String json = "{\"token_type\":\"Bearer\",\"expires_in\":3600,\"ext_expires_in\":3600,\"access_token\":\"fake-token\"}";
            return Mono.just(new TestHttpResponse(request, 200, new HttpHeaders().set(HttpHeaderName.CONTENT_TYPE, "application/json"), json));
        };
        ClientSecretCredential credential = new ClientSecretCredentialBuilder()
                .tenantId("00000000-0000-0000-0000-000000000000")
                .clientId("11111111-1111-1111-1111-111111111111")
                .clientSecret("secret")
                .httpClient(tokenHttpClient)
                .disableInstanceDiscovery()
                .build();
        return new AzureAuthOauth(credential);
    }

    private static HttpClient delegationKeyHttpClient(TestingClock clock, AtomicInteger delegationKeyRequests, AtomicBoolean failWithForbidden)
    {
        return delegationKeyHttpClient(clock, delegationKeyRequests, null, failWithForbidden);
    }

    private static HttpClient delegationKeyHttpClient(TestingClock clock, List<OffsetDateTime> requestedExpiries, AtomicBoolean failWithForbidden)
    {
        return delegationKeyHttpClient(clock, null, requestedExpiries, failWithForbidden);
    }

    private static HttpClient delegationKeyHttpClient(
            TestingClock clock,
            AtomicInteger delegationKeyRequests,
            List<OffsetDateTime> requestedExpiries,
            AtomicBoolean failWithForbidden)
    {
        return request -> {
            String query = request.getUrl().getQuery();
            if (query != null && query.contains("comp=userdelegationkey")) {
                if (delegationKeyRequests != null) {
                    delegationKeyRequests.incrementAndGet();
                }
                if (failWithForbidden != null && failWithForbidden.get()) {
                    return Mono.just(new TestHttpResponse(
                            request,
                            403,
                            new HttpHeaders().set(HttpHeaderName.fromString("x-ms-error-code"), "AuthorizationPermissionMismatch"),
                            ""));
                }
                return delegationKeyResponse(request, clock, requestedExpiries);
            }
            throw new AssertionError("Unexpected request: " + request.getUrl());
        };
    }

    private static Mono<HttpResponse> delegationKeyResponse(HttpRequest request, TestingClock clock)
    {
        return delegationKeyResponse(request, clock, null);
    }

    private static Mono<HttpResponse> delegationKeyResponse(HttpRequest request, TestingClock clock, List<OffsetDateTime> requestedExpiries)
    {
        OffsetDateTime now = OffsetDateTime.ofInstant(clock.instant(), ZoneOffset.UTC).withNano(0);
        return request.getBody()
                .reduce(new StringBuilder(), (buffer, chunk) -> buffer.append(UTF_8.decode(chunk.duplicate())))
                .defaultIfEmpty(new StringBuilder())
                .map(body -> {
                    Matcher matcher = EXPIRY_TAG.matcher(body.toString());
                    assertThat(matcher.find()).as("Expected <Expiry> in request body: %s", body).isTrue();
                    String requestedExpiry = matcher.group(1);
                    if (requestedExpiries != null) {
                        requestedExpiries.add(OffsetDateTime.parse(requestedExpiry));
                    }
                    String xml = "<?xml version=\"1.0\" encoding=\"utf-8\"?>" +
                            "<UserDelegationKey>" +
                            "<SignedOid>00000000-0000-0000-0000-000000000001</SignedOid>" +
                            "<SignedTid>00000000-0000-0000-0000-000000000000</SignedTid>" +
                            "<SignedStart>" + DateTimeFormatter.ISO_OFFSET_DATE_TIME.format(now) + "</SignedStart>" +
                            "<SignedExpiry>" + requestedExpiry + "</SignedExpiry>" +
                            "<SignedService>b</SignedService>" +
                            "<SignedVersion>2024-08-04</SignedVersion>" +
                            "<Value>" + DUMMY_KEY + "</Value>" +
                            "</UserDelegationKey>";
                    return new TestHttpResponse(request, 200, new HttpHeaders().set(HttpHeaderName.CONTENT_TYPE, "application/xml"), xml);
                });
    }

    private static final class TestHttpResponse
            extends HttpResponse
    {
        private final int statusCode;
        private final HttpHeaders headers;
        private final byte[] body;

        private TestHttpResponse(HttpRequest request, int statusCode, HttpHeaders headers, String body)
        {
            super(request);
            this.statusCode = statusCode;
            this.headers = headers;
            this.body = body.getBytes(UTF_8);
        }

        @Override
        public int getStatusCode()
        {
            return statusCode;
        }

        @Override
        @SuppressWarnings("deprecation")
        public String getHeaderValue(String name)
        {
            return headers.getValue(name);
        }

        @Override
        public HttpHeaders getHeaders()
        {
            return headers;
        }

        @Override
        public Flux<ByteBuffer> getBody()
        {
            return body.length == 0 ? Flux.empty() : Flux.just(ByteBuffer.wrap(body));
        }

        @Override
        public Mono<byte[]> getBodyAsByteArray()
        {
            return Mono.just(body);
        }

        @Override
        public Mono<String> getBodyAsString()
        {
            return Mono.just(new String(body, UTF_8));
        }

        @Override
        public Mono<String> getBodyAsString(Charset charset)
        {
            return Mono.just(new String(body, charset));
        }
    }
}
