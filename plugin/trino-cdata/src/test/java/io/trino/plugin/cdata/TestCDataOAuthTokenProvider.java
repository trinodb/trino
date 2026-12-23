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

import com.sun.net.httpserver.HttpServer;
import io.trino.plugin.cdata.CDataOAuthTokenProvider.ClientAuthentication;
import io.trino.spi.TrinoException;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestCDataOAuthTokenProvider
{
    @Test
    void testTokenIsCachedAndRenewed()
            throws IOException
    {
        List<String> requests = new CopyOnWriteArrayList<>();
        // the first token is already past half of its lifetime, the second is not
        try (TokenServer server = new TokenServer(requests, 200, "{\"access_token\":\"token-%s\",\"expires_in\":%s}", 0, 1800)) {
            CDataOAuthTokenProvider provider = new CDataOAuthTokenProvider(server.url(), "my client", "s&cret", Optional.of("read"));
            assertThat(provider.currentSecrets()).isEmpty();

            assertThat(provider.getToken()).isEqualTo("token-1");
            assertThat(provider.getToken()).isEqualTo("token-2");
            assertThat(provider.getToken()).isEqualTo("token-2");
            assertThat(provider.getCredentialProperties(null)).containsEntry("OAuthAccessToken", "token-2");
            assertThat(provider.currentSecrets()).containsExactly("token-2");

            assertThat(requests).hasSize(2);
            assertThat(requests.getFirst()).isEqualTo("grant_type=client_credentials&client_id=my+client&client_secret=s%26cret&scope=read");
        }
    }

    @Test
    void testRefreshTokenGrantWithBasicAuthentication()
            throws IOException
    {
        List<String> requests = new CopyOnWriteArrayList<>();
        // both tokens are immediately due for renewal; the endpoint rotates the refresh token
        try (TokenServer server = new TokenServer(requests, 200, "{\"access_token\":\"token-%1$s\",\"expires_in\":%2$s,\"refresh_token\":\"rotated-%1$s\"}", 0)) {
            CDataOAuthTokenProvider provider = new CDataOAuthTokenProvider(server.url(), ClientAuthentication.BASIC, "my client", Optional.of("s&cret"), Optional.of("initial"), Optional.empty());
            assertThat(provider.currentSecrets()).containsExactly("initial");
            assertThat(provider.getToken()).isEqualTo("token-1");
            assertThat(provider.getToken()).isEqualTo("token-2");
            assertThat(provider.currentSecrets()).containsExactly("token-2", "rotated-2");
            // the client is identified by the Authorization header only
            assertThat(requests).containsExactly(
                    "Basic bXkrY2xpZW50OnMlMjZjcmV0 grant_type=refresh_token&refresh_token=initial",
                    "Basic bXkrY2xpZW50OnMlMjZjcmV0 grant_type=refresh_token&refresh_token=rotated-1");
        }
        // a public client sends no secret
        try (TokenServer server = new TokenServer(requests, 200, "{\"access_token\":\"token-%s\",\"expires_in\":%s}", 1800)) {
            CDataOAuthTokenProvider provider = new CDataOAuthTokenProvider(server.url(), ClientAuthentication.BODY, "client", Optional.empty(), Optional.of("initial"), Optional.of("read"));
            provider.getToken();
            assertThat(provider.currentSecrets()).hasSize(2).contains("initial");
            assertThat(requests.getLast()).isEqualTo("grant_type=refresh_token&refresh_token=initial&client_id=client&scope=read");
        }
    }

    @Test
    void testFailureDoesNotExposeSecretOrResponse()
            throws IOException
    {
        try (TokenServer server = new TokenServer(new CopyOnWriteArrayList<>(), 401, "{\"error\":\"invalid_client %s %s\",\"echo\":\"top-secret\"}", 0)) {
            CDataOAuthTokenProvider provider = new CDataOAuthTokenProvider(server.url(), "client", "top-secret", Optional.empty());
            assertThatThrownBy(provider::getToken)
                    .isInstanceOf(TrinoException.class)
                    .hasMessage("OAuth token request to 127.0.0.1 failed with HTTP status 401")
                    .hasNoCause();
        }
        try (TokenServer server = new TokenServer(new CopyOnWriteArrayList<>(), 200, "{\"token_type\":\"bearer %s %s\"}", 0)) {
            assertThatThrownBy(new CDataOAuthTokenProvider(server.url(), "client", "top-secret", Optional.empty())::getToken)
                    .hasMessage("OAuth token response from 127.0.0.1 has no access_token");
        }
    }

    private static final class TokenServer
            implements AutoCloseable
    {
        private final HttpServer server;

        TokenServer(List<String> requests, int status, String responseFormat, int... lifetimes)
                throws IOException
        {
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.createContext("/oauth/tokens", exchange -> {
                String body = new String(exchange.getRequestBody().readAllBytes(), UTF_8);
                String authorization = exchange.getRequestHeaders().getFirst("Authorization");
                requests.add(authorization == null ? body : authorization + " " + body);
                int lifetime = lifetimes[Math.min(requests.size(), lifetimes.length) - 1];
                byte[] response = responseFormat.formatted(requests.size(), lifetime).getBytes(UTF_8);
                exchange.sendResponseHeaders(status, response.length);
                exchange.getResponseBody().write(response);
                exchange.close();
            });
            server.start();
        }

        URI url()
        {
            return URI.create("http://127.0.0.1:%s/oauth/tokens".formatted(server.getAddress().getPort()));
        }

        @Override
        public void close()
        {
            server.stop(0);
        }
    }
}
