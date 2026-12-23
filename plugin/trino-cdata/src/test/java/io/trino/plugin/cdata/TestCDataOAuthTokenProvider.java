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
            assertThat(provider.currentToken()).isEmpty();

            assertThat(provider.getToken()).isEqualTo("token-1");
            assertThat(provider.getToken()).isEqualTo("token-2");
            assertThat(provider.getToken()).isEqualTo("token-2");
            assertThat(provider.getCredentialProperties(null)).containsEntry("OAuthAccessToken", "token-2");
            assertThat(provider.currentToken()).contains("token-2");

            assertThat(requests).hasSize(2);
            assertThat(requests.getFirst()).isEqualTo("grant_type=client_credentials&client_id=my+client&client_secret=s%26cret&scope=read");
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
                requests.add(new String(exchange.getRequestBody().readAllBytes(), UTF_8));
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
