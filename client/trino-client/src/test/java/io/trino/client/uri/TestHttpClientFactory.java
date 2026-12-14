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
package io.trino.client.uri;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.io.Resources;
import io.airlift.json.JsonCodec;
import io.airlift.units.Duration;
import io.trino.client.ClientSession;
import io.trino.client.DnsResolver;
import io.trino.client.OkHttpSegmentLoader;
import io.trino.client.QueryResults;
import io.trino.client.StatementClient;
import io.trino.client.StatementClientFactory;
import io.trino.client.StatementStats;
import io.trino.client.spooling.DataAttributes;
import io.trino.client.spooling.SpooledSegment;
import mockwebserver3.Dispatcher;
import mockwebserver3.MockResponse;
import mockwebserver3.MockWebServer;
import mockwebserver3.RecordedRequest;
import mockwebserver3.junit5.StartStop;
import okhttp3.HttpUrl;
import okhttp3.OkHttpClient;
import okhttp3.Request;
import okhttp3.Response;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLHandshakeException;
import javax.net.ssl.SSLPeerUnverifiedException;
import javax.net.ssl.SSLSocketFactory;

import java.io.InputStream;
import java.net.InetAddress;
import java.net.URI;
import java.net.UnknownHostException;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.cert.CertPathBuilderException;
import java.util.List;
import java.util.Optional;
import java.util.OptionalDouble;
import java.util.OptionalLong;
import java.util.Set;
import java.util.function.UnaryOperator;

import static com.google.common.base.Throwables.getCausalChain;
import static com.google.common.net.HttpHeaders.CONTENT_TYPE;
import static com.google.common.net.HttpHeaders.LOCATION;
import static com.google.common.net.MediaType.JSON_UTF_8;
import static io.airlift.json.JsonCodec.jsonCodec;
import static io.trino.client.uri.ConnectionProperties.SslVerificationMode.CA;
import static io.trino.client.uri.ConnectionProperties.SslVerificationMode.FULL;
import static io.trino.client.uri.ConnectionProperties.SslVerificationMode.NONE;
import static java.net.HttpURLConnection.HTTP_OK;
import static java.net.HttpURLConnection.HTTP_SEE_OTHER;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TestHttpClientFactory
{
    private static final String KEY_STORE_PASSWORD = "Pass1234";
    private static final String LOCALHOST_CERT = resourcePath("certs/localhost.crt");
    // self-signed certificate with CN=commonname.example and no subject alternative names
    private static final String COMMON_NAME_ONLY_CERT = resourcePath("certs/commonnameonly.crt");
    private static final String COMMON_NAME_ONLY_KEY_STORE = resourcePath("certs/commonnameonly.jks");
    private static final String COMMON_NAME_ONLY_HOST = "commonname.example";
    private static final String COORDINATOR_HOST = "coordinator.example";
    private static final String LOCALHOST = "localhost";
    private static final String STORAGE_HOST = "storage.example";
    private static final String REDIRECT_TO_STORAGE_PATH = "/redirect-to-storage";
    // host names resolved by TestingDnsResolver, every other host fails to resolve
    private static final Set<String> RESOLVABLE_HOSTS = ImmutableSet.of(
            COMMON_NAME_ONLY_HOST,
            COORDINATOR_HOST,
            LOCALHOST,
            STORAGE_HOST);
    private static final JsonCodec<QueryResults> QUERY_RESULTS_CODEC = jsonCodec(QueryResults.class);

    // serves a certificate for "localhost" only
    @StartStop
    private final MockWebServer server = new MockWebServer();

    // serves the certificate with CN=commonname.example and no subject alternative names
    @StartStop
    private final MockWebServer commonNameOnlyServer = new MockWebServer();

    @BeforeEach
    void setup()
            throws Exception
    {
        // each server presents only the named entry; certs.jks also holds the differenthost certificate
        server.useHttps(serverSocketFactory("certs/certs.jks", "localhost"));
        commonNameOnlyServer.useHttps(serverSocketFactory("certs/commonnameonly.jks", "commonnameonly"));
        Dispatcher dispatcher = new Dispatcher()
        {
            @Override
            public MockResponse dispatch(RecordedRequest request)
            {
                if (request.getUrl().encodedPath().equals(REDIRECT_TO_STORAGE_PATH)) {
                    return new MockResponse.Builder()
                            .code(HTTP_SEE_OTHER)
                            .addHeader(LOCATION, httpsUrl(STORAGE_HOST, server.getPort()).toString())
                            .build();
                }
                return new MockResponse.Builder().code(HTTP_OK).build();
            }
        };
        server.setDispatcher(dispatcher);
        commonNameOnlyServer.setDispatcher(dispatcher);
    }

    @Test
    void testSegmentClientWithHttpCoordinatorUriRejectsUntrustedCertificate()
    {
        OkHttpClient client = newUnauthenticatedClient(TrinoUri.builder()
                .setUri(URI.create("http://" + LOCALHOST + ":8080")));
        URI segmentUri = httpsUrl(LOCALHOST, server.getPort()).uri();
        SpooledSegment segment = new SpooledSegment(segmentUri, segmentUri, DataAttributes.empty(), ImmutableMap.of());

        // self-signed certificate is not trusted by the platform defaults
        try (OkHttpSegmentLoader segmentLoader = new OkHttpSegmentLoader(client)) {
            assertThatThrownBy(() -> segmentLoader.load(segment))
                    .isInstanceOf(SSLHandshakeException.class)
                    .satisfies(exception -> assertCausedBy(exception, CertPathBuilderException.class));
        }
        assertThat(server.getRequestCount()).isZero();
    }

    @Test
    void testClientWithHttpCoordinatorUriRejectsUntrustedCertificateForHttpsNextUri()
            throws Exception
    {
        try (MockWebServer coordinator = new MockWebServer()) {
            coordinator.start();
            coordinator.enqueue(queryResultsResponse(executingStatementUri()));

            // the coordinator response chooses the next URI, so an https next URI behind an http coordinator URI must be verified with the platform defaults
            try (StatementClient client = newStatementClient(TrinoUri.builder()
                    .setUri(URI.create("http://" + LOCALHOST + ":" + coordinator.getPort())))) {
                assertThatThrownBy(client::advance)
                        .hasMessageStartingWith("Error fetching next")
                        .satisfies(exception -> assertCausedBy(exception, SSLHandshakeException.class))
                        .satisfies(exception -> assertCausedBy(exception, CertPathBuilderException.class));
            }
            assertThat(coordinator.getRequestCount()).isEqualTo(1);
            assertThat(server.getRequestCount()).isZero();
        }
    }

    @Test
    void testCaVerificationRelaxesHostnameOnlyForCoordinator()
            throws Exception
    {
        // the configured port differs from the requested one, so the coordinator host is relaxed on any port
        OkHttpClient client = newUnauthenticatedClient(TrinoUri.builder()
                .setUri(httpsUrl(COORDINATOR_HOST, server.getPort() + 1).uri())
                .setSslVerification(CA)
                .setSslTrustStorePath(LOCALHOST_CERT));

        assertSuccess(client, httpsUrl(COORDINATOR_HOST, server.getPort()));
        assertSuccess(client, httpsUrl(LOCALHOST, server.getPort()));
        assertThatThrownBy(() -> executeGet(client, httpsUrl(STORAGE_HOST, server.getPort())))
                .isInstanceOf(SSLPeerUnverifiedException.class);
    }

    @Test
    void testCaVerificationRejectsHostnameMismatchForRedirectTargetInSegmentClient()
            throws Exception
    {
        OkHttpClient client = newUnauthenticatedClient(TrinoUri.builder()
                .setUri(httpsUrl(COORDINATOR_HOST, server.getPort()).uri())
                .setSslVerification(CA)
                .setSslTrustStorePath(LOCALHOST_CERT));
        HttpUrl redirectUrl = httpsUrl(COORDINATOR_HOST, server.getPort()).newBuilder()
                .encodedPath(REDIRECT_TO_STORAGE_PATH)
                .build();

        // the coordinator redirects to storage.example, which the localhost certificate does not name
        assertThatThrownBy(() -> executeGet(client, redirectUrl))
                .isInstanceOf(SSLPeerUnverifiedException.class);
        assertThat(server.getRequestCount()).isEqualTo(1);
    }

    @Test
    void testCaVerificationRelaxesHostnameForEveryHostInAuthenticatedClient()
            throws Exception
    {
        OkHttpClient client = newHttpClient(TrinoUri.builder()
                .setUri(httpsUrl(COORDINATOR_HOST, server.getPort()).uri())
                .setSslVerification(CA)
                .setSslTrustStorePath(LOCALHOST_CERT));

        assertSuccess(client, httpsUrl(STORAGE_HOST, server.getPort()));
    }

    @Test
    void testNoVerificationAcceptsUntrustedCertificateForStorageInSegmentClient()
            throws Exception
    {
        OkHttpClient client = newUnauthenticatedClient(TrinoUri.builder()
                .setUri(httpsUrl(COORDINATOR_HOST, server.getPort()).uri())
                .setSslVerification(NONE));

        assertSuccess(client, httpsUrl(STORAGE_HOST, server.getPort()));
    }

    @Test
    void testNoVerificationAcceptsUntrustedCertificateForStorageInAuthenticatedClient()
            throws Exception
    {
        OkHttpClient client = newHttpClient(TrinoUri.builder()
                .setUri(httpsUrl(COORDINATOR_HOST, server.getPort()).uri())
                .setSslVerification(NONE));

        assertSuccess(client, httpsUrl(STORAGE_HOST, server.getPort()));
    }

    @Test
    void testCaVerificationMatchesCoordinatorHostCaseInsensitively()
            throws Exception
    {
        OkHttpClient client = newUnauthenticatedClient(TrinoUri.builder()
                .setUri(URI.create("https://COORDINATOR.EXAMPLE:" + server.getPort()))
                .setSslVerification(CA)
                .setSslTrustStorePath(LOCALHOST_CERT));

        // okhttp lowercases the request host, so the configured coordinator host must be compared in the same canonical form
        assertSuccess(client, httpsUrl(COORDINATOR_HOST, server.getPort()));
    }

    @Test
    void testFullVerificationWithTrustStoreMatchesCommonNameOnlyForCoordinator()
            throws Exception
    {
        assertCommonNameMatchedOnlyForCoordinator(uri -> uri.setSslTrustStorePath(COMMON_NAME_ONLY_CERT));
    }

    @Test
    void testFullVerificationWithKeyStoreMatchesCommonNameOnlyForCoordinator()
            throws Exception
    {
        // without a trust store, the key store also provides the trusted certificates
        assertCommonNameMatchedOnlyForCoordinator(uri -> uri
                .setSslKeyStorePath(COMMON_NAME_ONLY_KEY_STORE)
                .setSslKeyStorePassword(KEY_STORE_PASSWORD));
    }

    @Test
    void testHostnameInCertificateAppliesOnlyToCoordinatorInSegmentClient()
            throws Exception
    {
        OkHttpClient client = newUnauthenticatedClient(hostnameInCertificateUri(LOCALHOST));

        assertSuccess(client, httpsUrl(COORDINATOR_HOST, server.getPort()));
        assertThatThrownBy(() -> executeGet(client, httpsUrl(STORAGE_HOST, server.getPort())))
                .isInstanceOf(SSLPeerUnverifiedException.class);
    }

    @Test
    void testHostnameInCertificateVerifiesOtherHostAgainstOwnNameInSegmentClient()
            throws Exception
    {
        // the certificate does not name storage.example, so the request to localhost succeeds only by matching localhost against the certificate
        OkHttpClient client = newUnauthenticatedClient(hostnameInCertificateUri(STORAGE_HOST));

        assertSuccess(client, httpsUrl(LOCALHOST, server.getPort()));
    }

    @Test
    void testHostnameInCertificateAppliesToEveryHostInAuthenticatedClient()
            throws Exception
    {
        // the token pollers and the client credentials token client are built from this builder, so they verify hostnameInCertificate the same way
        OkHttpClient client = newHttpClient(hostnameInCertificateUri(LOCALHOST));

        assertSuccess(client, httpsUrl(COORDINATOR_HOST, server.getPort()));
        assertSuccess(client, httpsUrl(STORAGE_HOST, server.getPort()));
    }

    @Test
    void testFullVerificationWithTrustStoreMatchesCommonNameForEveryHostInAuthenticatedClient()
            throws Exception
    {
        OkHttpClient client = newHttpClient(TrinoUri.builder()
                .setUri(httpsUrl(COORDINATOR_HOST, server.getPort()).uri())
                .setSslVerification(FULL)
                .setSslTrustStorePath(COMMON_NAME_ONLY_CERT));

        assertSuccess(client, httpsUrl(COMMON_NAME_ONLY_HOST, commonNameOnlyServer.getPort()));
    }

    private void assertCommonNameMatchedOnlyForCoordinator(UnaryOperator<TrinoUri.Builder> storeConfig)
            throws Exception
    {
        HttpUrl commonNameOnlyUrl = httpsUrl(COMMON_NAME_ONLY_HOST, commonNameOnlyServer.getPort());
        OkHttpClient commonNameOnlyCoordinatorClient = newUnauthenticatedClient(storeConfig.apply(TrinoUri.builder()
                .setUri(commonNameOnlyUrl.uri())
                .setSslVerification(FULL)));
        OkHttpClient otherCoordinatorClient = newUnauthenticatedClient(storeConfig.apply(TrinoUri.builder()
                .setUri(httpsUrl(COORDINATOR_HOST, server.getPort()).uri())
                .setSslVerification(FULL)));

        // commonname.example is the coordinator and a store is configured, so its common name fallback is kept
        assertSuccess(commonNameOnlyCoordinatorClient, commonNameOnlyUrl);
        // the configured store trusts the certificate, but commonname.example is not the configured server host, so its common name is not used
        assertThatThrownBy(() -> executeGet(otherCoordinatorClient, commonNameOnlyUrl))
                .isInstanceOf(SSLPeerUnverifiedException.class);
        assertThat(commonNameOnlyServer.getRequestCount()).isEqualTo(1);
    }

    private static OkHttpClient newUnauthenticatedClient(TrinoUri.Builder uri)
    {
        return HttpClientFactory.unauthenticatedClientBuilder(testUri(uri), "test").build();
    }

    private static OkHttpClient newHttpClient(TrinoUri.Builder uri)
    {
        return HttpClientFactory.toHttpClientBuilder(testUri(uri), "test").build();
    }

    private static StatementClient newStatementClient(TrinoUri.Builder uri)
    {
        TrinoUri trinoUri = testUri(uri);
        ClientSession session = trinoUri.toClientSessionBuilder()
                .source("test")
                // the client retries a failing next URI request until this timeout, so it bounds the run time of the next URI test
                .clientRequestTimeout(new Duration(1, SECONDS))
                .build();
        return StatementClientFactory.newStatementClient(
                HttpClientFactory.toHttpClientBuilder(trinoUri, "test").build(),
                HttpClientFactory.unauthenticatedClientBuilder(trinoUri, "test").build(),
                session,
                "SELECT 1",
                Optional.empty());
    }

    private static MockResponse queryResultsResponse(URI nextUri)
    {
        QueryResults queryResults = new QueryResults(
                "20160128_214710_00012_rk68b",
                nextUri.resolve("/ui/query.html"),
                null,
                nextUri,
                null,
                null,
                StatementStats.builder()
                        .setState("RUNNING")
                        .setProgressPercentage(OptionalDouble.empty())
                        .setRunningPercentage(OptionalDouble.empty())
                        .build(),
                null,
                ImmutableList.of(),
                null,
                OptionalLong.empty());
        return new MockResponse.Builder()
                .code(HTTP_OK)
                .addHeader(CONTENT_TYPE, JSON_UTF_8)
                .body(QUERY_RESULTS_CODEC.toJson(queryResults))
                .build();
    }

    private URI executingStatementUri()
    {
        return new HttpUrl.Builder()
                .scheme("https")
                .host(LOCALHOST)
                .port(server.getPort())
                .addPathSegments("v1/statement/executing/1")
                .build()
                .uri();
    }

    private TrinoUri.Builder hostnameInCertificateUri(String hostnameInCertificate)
    {
        // the localhost certificate does not match coordinator.example or storage.example
        return TrinoUri.builder()
                .setUri(httpsUrl(COORDINATOR_HOST, server.getPort()).uri())
                .setSslVerification(FULL)
                .setSslTrustStorePath(LOCALHOST_CERT)
                .setHostnameInCertificate(hostnameInCertificate);
    }

    private static TrinoUri testUri(TrinoUri.Builder uri)
    {
        return uri.setDnsResolver(TestingDnsResolver.class).build();
    }

    private static String resourcePath(String resourceName)
    {
        // URL.getPath() keeps percent-encoded characters, such as a space in the checkout path
        return Path.of(URI.create(Resources.getResource(resourceName).toString())).toString();
    }

    private static SSLSocketFactory serverSocketFactory(String keyStoreResource, String alias)
            throws Exception
    {
        KeyStore keyStore = KeyStore.getInstance("PKCS12");
        try (InputStream in = Resources.getResource(keyStoreResource).openStream()) {
            keyStore.load(in, KEY_STORE_PASSWORD.toCharArray());
        }
        KeyStore aliasKeyStore = KeyStore.getInstance(KeyStore.getDefaultType());
        aliasKeyStore.load(null, null);
        aliasKeyStore.setKeyEntry(alias, keyStore.getKey(alias, KEY_STORE_PASSWORD.toCharArray()), KEY_STORE_PASSWORD.toCharArray(), keyStore.getCertificateChain(alias));

        KeyManagerFactory keyManagerFactory = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        keyManagerFactory.init(aliasKeyStore, KEY_STORE_PASSWORD.toCharArray());
        SSLContext sslContext = SSLContext.getInstance("TLS");
        sslContext.init(keyManagerFactory.getKeyManagers(), null, null);
        return sslContext.getSocketFactory();
    }

    private static void assertSuccess(OkHttpClient client, HttpUrl url)
            throws Exception
    {
        try (Response response = executeGet(client, url)) {
            assertThat(response.code()).isEqualTo(HTTP_OK);
        }
    }

    private static void assertCausedBy(Throwable throwable, Class<? extends Throwable> cause)
    {
        assertThat(getCausalChain(throwable)).hasAtLeastOneElementOfType(cause);
    }

    private static HttpUrl httpsUrl(String host, int port)
    {
        return new HttpUrl.Builder()
                .scheme("https")
                .host(host)
                .port(port)
                .build();
    }

    private static Response executeGet(OkHttpClient client, HttpUrl url)
            throws Exception
    {
        return client.newCall(new Request.Builder()
                        .url(url)
                        .build())
                .execute();
    }

    public static class TestingDnsResolver
            implements DnsResolver
    {
        public TestingDnsResolver(String context) {}

        @Override
        public List<InetAddress> lookup(String hostname)
                throws UnknownHostException
        {
            if (RESOLVABLE_HOSTS.contains(hostname)) {
                return ImmutableList.of(InetAddress.getLoopbackAddress());
            }
            throw new UnknownHostException("Cannot resolve host: " + hostname);
        }
    }
}
