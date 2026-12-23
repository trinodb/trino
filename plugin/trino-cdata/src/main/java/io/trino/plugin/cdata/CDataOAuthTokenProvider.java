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
package io.trino.plugin.cdata;

import com.google.common.collect.ImmutableMap;
import io.airlift.json.JsonCodec;
import io.trino.plugin.jdbc.credential.CredentialPropertiesProvider;
import io.trino.spi.TrinoException;
import io.trino.spi.security.ConnectorIdentity;

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpRequest.BodyPublishers;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandlers;
import java.time.Duration;
import java.util.Map;
import java.util.Optional;

import static io.airlift.json.JsonCodec.mapJsonCodec;
import static io.trino.plugin.jdbc.JdbcErrorCode.JDBC_ERROR;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.requireNonNull;

/// Supplies the `OAuthAccessToken` connection property from the OAuth client credentials grant.
///
/// The token is requested on first use and again once half of its lifetime has passed,
/// so that a query started with it can finish before it expires.
public class CDataOAuthTokenProvider
        implements CredentialPropertiesProvider
{
    private static final JsonCodec<Map<String, Object>> RESPONSE_CODEC = mapJsonCodec(String.class, Object.class);
    private static final Duration TIMEOUT = Duration.ofSeconds(30);
    private static final long DEFAULT_LIFETIME_SECONDS = 60;

    private final URI tokenUrl;
    private final String requestBody;

    private volatile String token;
    private long renewAtNanos;

    public CDataOAuthTokenProvider(URI tokenUrl, String clientId, String clientSecret, Optional<String> scope)
    {
        this.tokenUrl = requireNonNull(tokenUrl, "tokenUrl is null");
        this.requestBody = "grant_type=client_credentials" +
                "&client_id=" + encode(clientId) +
                "&client_secret=" + encode(clientSecret) +
                scope.map(value -> "&scope=" + encode(value)).orElse("");
    }

    @Override
    public Map<String, Object> getCredentialProperties(ConnectorIdentity identity)
    {
        return ImmutableMap.of("OAuthAccessToken", getToken());
    }

    public Optional<String> currentToken()
    {
        return Optional.ofNullable(token);
    }

    public synchronized String getToken()
    {
        if (token == null || System.nanoTime() - renewAtNanos >= 0) {
            requestToken();
        }
        return token;
    }

    private void requestToken()
    {
        HttpRequest request = HttpRequest.newBuilder(tokenUrl)
                .timeout(TIMEOUT)
                .header("Content-Type", "application/x-www-form-urlencoded")
                .POST(BodyPublishers.ofString(requestBody))
                .build();
        HttpResponse<String> response;
        try (HttpClient client = HttpClient.newBuilder().connectTimeout(TIMEOUT).build()) {
            response = client.send(request, BodyHandlers.ofString());
        }
        catch (IOException e) {
            // the message of the exception is not included, as it is not known to be free of the request content
            throw new TrinoException(JDBC_ERROR, "OAuth token request to %s failed: %s".formatted(tokenUrl.getHost(), e.getClass().getSimpleName()));
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new TrinoException(JDBC_ERROR, "Interrupted while requesting an OAuth token");
        }
        // The response body is never reported, since it can contain the token
        if (response.statusCode() != 200) {
            throw new TrinoException(JDBC_ERROR, "OAuth token request to %s failed with HTTP status %s".formatted(tokenUrl.getHost(), response.statusCode()));
        }
        Map<String, Object> fields;
        try {
            fields = RESPONSE_CODEC.fromJson(response.body());
        }
        catch (IllegalArgumentException e) {
            throw new TrinoException(JDBC_ERROR, "OAuth token response from %s is not a JSON object".formatted(tokenUrl.getHost()));
        }
        if (!(fields.get("access_token") instanceof String accessToken) || accessToken.isEmpty()) {
            throw new TrinoException(JDBC_ERROR, "OAuth token response from %s has no access_token".formatted(tokenUrl.getHost()));
        }
        long lifetimeSeconds = fields.get("expires_in") instanceof Number expiresIn ? expiresIn.longValue() : DEFAULT_LIFETIME_SECONDS;
        token = accessToken;
        renewAtNanos = System.nanoTime() + Duration.ofSeconds(Math.max(lifetimeSeconds, 0)).dividedBy(2).toNanos();
    }

    private static String encode(String value)
    {
        return URLEncoder.encode(requireNonNull(value, "value is null"), UTF_8);
    }
}
