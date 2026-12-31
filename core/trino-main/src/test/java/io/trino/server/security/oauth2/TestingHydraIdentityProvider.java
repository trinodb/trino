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
package io.trino.server.security.oauth2;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.io.Resources;
import com.google.common.net.InetAddresses;
import com.google.inject.Key;
import com.nimbusds.oauth2.sdk.GrantType;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
import io.airlift.log.Level;
import io.airlift.log.Logging;
import io.trino.plugin.base.util.AutoCloseableCloser;
import io.trino.server.testing.TestingTrinoServer;
import io.trino.server.ui.OAuth2WebUiAuthenticationFilter;
import io.trino.server.ui.WebUiModule;
import jakarta.ws.rs.core.HttpHeaders;
import okhttp3.Credentials;
import okhttp3.FormBody;
import okhttp3.HttpUrl;
import okhttp3.MediaType;
import okhttp3.OkHttpClient;
import okhttp3.Request;
import okhttp3.RequestBody;
import okhttp3.Response;
import org.testcontainers.containers.FixedHostPortGenericContainer;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.startupcheck.OneShotStartupCheckStrategy;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.containers.wait.strategy.WaitAllStrategy;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.time.Duration;
import java.util.List;

import static com.google.common.base.Preconditions.checkState;
import static io.trino.client.OkHttpUtil.setupInsecureSsl;
import static io.trino.server.security.oauth2.TokenEndpointAuthMethod.CLIENT_SECRET_BASIC;
import static jakarta.ws.rs.core.MediaType.APPLICATION_JSON;
import static java.net.HttpURLConnection.HTTP_MOVED_TEMP;
import static java.net.HttpURLConnection.HTTP_NOT_FOUND;
import static java.net.HttpURLConnection.HTTP_OK;
import static java.util.Objects.requireNonNull;

public class TestingHydraIdentityProvider
        implements AutoCloseable
{
    private static final DockerImageName POSTGRES_IMAGE = DockerImageName.parse(PostgreSQLContainer.IMAGE)
            .withTag(PostgreSQLContainer.DEFAULT_TAG);
    private static final String HYDRA_IMAGE = "oryd/hydra:v1.11.10";
    private static final String ISSUER = "https://localhost:4444/";
    private static final String DSN = "postgres://hydra:mysecretpassword@database:5432/hydra?sslmode=disable";

    private final Network network = Network.newNetwork();

    private final PostgreSQLContainer databaseContainer = new PostgreSQLContainer(POSTGRES_IMAGE)
            .withNetwork(network)
            .withNetworkAliases("database")
            .withUsername("hydra")
            .withPassword("mysecretpassword")
            .withDatabaseName("hydra");

    private final GenericContainer<?> migrationContainer = createHydraContainer()
            .withCommand("migrate", "sql", "--yes", DSN)
            .withStartupCheckStrategy(new OneShotStartupCheckStrategy().withTimeout(Duration.ofMinutes(5)));

    private final AutoCloseableCloser closer = AutoCloseableCloser.create();
    private final JsonMapper mapper = new JsonMapper();
    private final Duration ttlAccessToken;
    private final boolean useJwt;
    private final boolean exposeFixedPorts;
    private final boolean stampAudience;
    private final OkHttpClient httpClient;
    private FixedHostPortGenericContainer<?> hydraContainer;

    public TestingHydraIdentityProvider()
    {
        this(Duration.ofMinutes(30), true, false, false);
    }

    public TestingHydraIdentityProvider(Duration ttlAccessToken, boolean useJwt, boolean exposeFixedPorts, boolean stampAudience)
    {
        this.ttlAccessToken = requireNonNull(ttlAccessToken, "ttlAccessToken is null");
        this.useJwt = useJwt;
        this.exposeFixedPorts = exposeFixedPorts;
        this.stampAudience = stampAudience;
        OkHttpClient.Builder httpClientBuilder = new OkHttpClient.Builder();
        setupInsecureSsl(httpClientBuilder);
        httpClientBuilder.followRedirects(false);
        httpClient = httpClientBuilder.build();
        closer.register(network);
        closer.register(databaseContainer);
        closer.register(migrationContainer);
    }

    public void start()
            throws Exception
    {
        databaseContainer.start();
        migrationContainer.start();
        InetAddress localHost = InetAddress.getLocalHost();
        HttpServer loginAndConsentServer = createTestingLoginAndConsentServer(localHost);
        closer.register(() -> loginAndConsentServer.stop(0));
        loginAndConsentServer.start();
        URI loginAndConsentBaseUrl = URI.create("http://" + InetAddresses.toUriString(localHost) + ":" + loginAndConsentServer.getAddress().getPort());

        hydraContainer = createHydraContainer()
                .withNetworkAliases("hydra")
                .withExposedPorts(4444, 4445)
                .withEnv("DSN", DSN)
                .withEnv("URLS_SELF_ISSUER", ISSUER)
                .withEnv("URLS_CONSENT", loginAndConsentBaseUrl + "/consent")
                .withEnv("URLS_LOGIN", loginAndConsentBaseUrl + "/login")
                .withEnv("SERVE_TLS_KEY_PATH", "/tmp/certs/localhost.pem")
                .withEnv("SERVE_TLS_CERT_PATH", "/tmp/certs/localhost.pem")
                .withEnv("TTL_ACCESS_TOKEN", ttlAccessToken.getSeconds() + "s")
                .withEnv("TTL_ID_TOKEN", ttlAccessToken.getSeconds() + "s")
                .withEnv("STRATEGIES_ACCESS_TOKEN", useJwt ? "jwt" : null)
                .withEnv("LOG_LEAK_SENSITIVE_VALUES", "true")
                .withCommand("serve", "all")
                .withCopyFileToContainer(MountableFile.forClasspathResource("/cert"), "/tmp/certs")
                .waitingFor(new WaitAllStrategy()
                        .withStrategy(Wait.forLogMessage(".*Setting up http server on :4444.*", 1))
                        .withStrategy(Wait.forLogMessage(".*Setting up http server on :4445.*", 1)));
        if (exposeFixedPorts) {
            hydraContainer = hydraContainer
                    .withFixedExposedPort(4444, 4444)
                    .withFixedExposedPort(4445, 4445);
        }
        closer.register(hydraContainer);
        hydraContainer.start();
    }

    public FixedHostPortGenericContainer<?> createHydraContainer()
    {
        return new FixedHostPortGenericContainer<>(HYDRA_IMAGE).withNetwork(network);
    }

    public void createClient(
            String clientId,
            String clientSecret,
            TokenEndpointAuthMethod tokenEndpointAuthMethod,
            List<String> audiences,
            String callbackUrl,
            String logoutCallbackUrl)
    {
        String[] command = ImmutableList.<String>builder()
                .add("clients", "create")
                .add("--endpoint", "https://hydra:4445")
                .add("--skip-tls-verify")
                .add("--id", clientId)
                .add("--secret", clientSecret)
                .add("--audience", String.join(",", audiences))
                .add("--grant-types", "authorization_code,refresh_token,client_credentials")
                .add("--response-types", "token,code,id_token")
                .add("--scope", "openid,offline")
                .add("--token-endpoint-auth-method", tokenEndpointAuthMethod.getValue())
                .add("--callbacks", callbackUrl)
                .add("--post-logout-callbacks", logoutCallbackUrl)
                .build()
                .toArray(String[]::new);

        createHydraContainer()
                .withCommand(command)
                .withStartupCheckStrategy(new OneShotStartupCheckStrategy().withTimeout(Duration.ofSeconds(30)))
                .start();
    }

    public String getToken(String clientId, String clientSecret, List<String> audiences)
            throws IOException
    {
        try (Response response = httpClient
                .newCall(
                        new Request.Builder()
                                .url("https://localhost:" + getAuthPort() + "/oauth2/token")
                                .addHeader(HttpHeaders.AUTHORIZATION, Credentials.basic(clientId, clientSecret))
                                .post(new FormBody.Builder()
                                        .add("grant_type", GrantType.CLIENT_CREDENTIALS.getValue())
                                        .add("audience", String.join(" ", audiences))
                                        .build())
                                .build())
                .execute()) {
            checkState(response.code() == HTTP_OK);
            requireNonNull(response.body());
            return mapper.readTree(response.body().byteStream())
                    .get("access_token")
                    .stringValue();
        }
    }

    public int getAuthPort()
    {
        return hydraContainer.getMappedPort(4444);
    }

    public int getAdminPort()
    {
        return hydraContainer.getMappedPort(4445);
    }

    @Override
    public void close()
            throws Exception
    {
        closer.close();
    }

    private HttpServer createTestingLoginAndConsentServer(InetAddress localHost)
            throws IOException
    {
        HttpServer server = HttpServer.create(new InetSocketAddress(localHost, 0), 0);
        server.createContext("/", new AcceptAllLoginsAndConsentsHandler());
        return server;
    }

    private class AcceptAllLoginsAndConsentsHandler
            implements HttpHandler
    {
        private final OkHttpClient httpClient;

        public AcceptAllLoginsAndConsentsHandler()
        {
            OkHttpClient.Builder httpClientBuilder = new OkHttpClient.Builder();
            setupInsecureSsl(httpClientBuilder);
            httpClient = httpClientBuilder.build();
        }

        @Override
        public void handle(HttpExchange exchange)
                throws IOException
        {
            try (exchange) {
                String path = exchange.getRequestURI().getPath();
                if (path.equals("/login")) {
                    acceptLogin(exchange);
                    return;
                }
                if (path.contains("/consent")) {
                    acceptConsent(exchange);
                    return;
                }
                exchange.sendResponseHeaders(HTTP_NOT_FOUND, -1);
            }
        }

        private void acceptLogin(HttpExchange exchange)
                throws IOException
        {
            String loginChallenge = queryParameter(exchange, "login_challenge");
            try (Response loginAcceptResponse = acceptLogin(loginChallenge)) {
                sendRedirect(loginAcceptResponse, exchange);
            }
        }

        private void acceptConsent(HttpExchange exchange)
                throws IOException
        {
            String consentChallenge = queryParameter(exchange, "consent_challenge");
            JsonNode consentRequest = getConsentRequest(consentChallenge);
            try (Response acceptConsentResponse = acceptConsent(consentChallenge, consentRequest)) {
                sendRedirect(acceptConsentResponse, exchange);
            }
        }

        private static String queryParameter(HttpExchange exchange, String name)
        {
            return HttpUrl.get("http://localhost" + exchange.getRequestURI()).queryParameter(name);
        }

        private Response acceptLogin(String loginChallenge)
                throws IOException
        {
            return httpClient.newCall(
                            new Request.Builder()
                                    .url("https://localhost:" + getAdminPort() + "/oauth2/auth/requests/login/accept?login_challenge=" + loginChallenge)
                                    .put(RequestBody.create(
                                            mapper.writeValueAsString(mapper.createObjectNode().put("subject", "foo@bar.com")),
                                            MediaType.get(APPLICATION_JSON)))
                                    .build())
                    .execute();
        }

        private JsonNode getConsentRequest(String consentChallenge)
                throws IOException
        {
            try (Response response = httpClient.newCall(
                            new Request.Builder()
                                    .url("https://localhost:" + getAdminPort() + "/oauth2/auth/requests/consent?consent_challenge=" + consentChallenge)
                                    .get()
                                    .build())
                    .execute()) {
                requireNonNull(response.body());
                return mapper.readTree(response.body().byteStream());
            }
        }

        private Response acceptConsent(String consentChallenge, JsonNode consentRequest)
                throws IOException
        {
            return httpClient.newCall(
                            new Request.Builder()
                                    .url("https://localhost:" + getAdminPort() + "/oauth2/auth/requests/consent/accept?consent_challenge=" + consentChallenge)
                                    .put(RequestBody.create(
                                            mapper.writeValueAsString(mapper.createObjectNode()
                                                    .set("grant_scope", consentRequest.get("requested_scope"))
                                                    .set("grant_access_token_audience", grantedAudience(consentRequest))),
                                            MediaType.get(APPLICATION_JSON)))
                                    .build())
                    .execute();
        }

        private JsonNode grantedAudience(JsonNode consentRequest)
        {
            JsonNode requestedAudience = consentRequest.get("requested_access_token_audience");
            // Trino never sends an audience/resource parameter in the authorization request, so
            // requestedAudience is normally empty here; stampAudience emulates an IdP that is configured
            // to include the client's audience in the access token anyway.
            if (stampAudience && requestedAudience.isEmpty()) {
                return consentRequest.get("client").get("audience");
            }
            return requestedAudience;
        }

        private void sendRedirect(Response redirectResponse, HttpExchange exchange)
                throws IOException
        {
            requireNonNull(redirectResponse.body());
            String redirectLocation = toHostUrl(mapper.readTree(redirectResponse.body().byteStream())
                    .get("redirect_to")
                    .stringValue());
            exchange.getResponseHeaders().set(HttpHeaders.LOCATION, redirectLocation);
            exchange.sendResponseHeaders(HTTP_MOVED_TEMP, -1);
        }

        private String toHostUrl(String url)
        {
            return HttpUrl.get(url)
                    .newBuilder()
                    .port(getAuthPort())
                    .toString();
        }
    }

    private static void runTestServer(boolean useJwt)
            throws Exception
    {
        try (TestingHydraIdentityProvider service = new TestingHydraIdentityProvider(Duration.ofMinutes(30), useJwt, true, false)) {
            service.start();
            service.createClient(
                    "trino-client",
                    "trino-secret",
                    CLIENT_SECRET_BASIC,
                    ImmutableList.of("https://localhost:8443/ui"),
                    "https://localhost:8443/oauth2/callback",
                    "https://localhost:8443/ui/logout/logout.html");
            ImmutableMap.Builder<String, String> config = ImmutableMap.<String, String>builder()
                    .put("web-ui.enabled", "true")
                    .put("web-ui.authentication.type", "oauth2")
                    .put("http-server.https.port", "8443")
                    .put("http-server.https.enabled", "true")
                    .put("http-server.https.keystore.path", Resources.getResource("cert/localhost.pem").getPath())
                    .put("http-server.https.keystore.key", "")
                    .put("http-server.authentication.type", "oauth2")
                    .put("http-server.authentication.oauth2.issuer", ISSUER)
                    .put("http-server.authentication.oauth2.client-id", "trino-client")
                    .put("http-server.authentication.oauth2.client-secret", "trino-secret")
                    .put("http-server.authentication.oauth2.user-mapping.pattern", "(.*)@.*")
                    .put("http-server.authentication.oauth2.oidc.use-userinfo-endpoint", String.valueOf(!useJwt))
                    .put("oauth2-jwk.http-client.trust-store-path", Resources.getResource("cert/localhost.pem").getPath());
            try (TestingTrinoServer server = TestingTrinoServer.builder()
                    .setCoordinator(true)
                    .setAdditionalModule(new WebUiModule())
                    .setProperties(config.buildOrThrow())
                    .build()) {
                server.getInstance(Key.get(OAuth2Client.class)).load();
                Thread.sleep(Long.MAX_VALUE);
            }
        }
    }

    static void main()
            throws Exception
    {
        Logging logging = Logging.initialize();
        try {
            logging.setLevel(OAuth2WebUiAuthenticationFilter.class.getName(), Level.DEBUG);
            logging.setLevel(OAuth2Service.class.getName(), Level.DEBUG);
            runTestServer(false);
        }
        finally {
            logging.clearLevel(OAuth2WebUiAuthenticationFilter.class.getName());
            logging.clearLevel(OAuth2Service.class.getName());
        }
    }
}
