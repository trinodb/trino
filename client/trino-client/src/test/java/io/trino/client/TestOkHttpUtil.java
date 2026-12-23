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
package io.trino.client;

import mockwebserver3.MockResponse;
import mockwebserver3.MockWebServer;
import mockwebserver3.junit5.StartStop;
import okhttp3.OkHttpClient;
import okhttp3.Request;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.UnrecoverableKeyException;
import java.util.Optional;

import static com.google.common.net.HttpHeaders.AUTHORIZATION;
import static io.trino.client.OkHttpUtil.basicAuth;
import static io.trino.client.OkHttpUtil.excludeCredentials;
import static io.trino.client.OkHttpUtil.setupSsl;
import static io.trino.client.OkHttpUtil.tokenAuth;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestOkHttpUtil
{
    @StartStop
    private final MockWebServer server = new MockWebServer();

    @Test
    void testBasicAuthRejectsColonInUsername()
    {
        assertThatThrownBy(() -> basicAuth("UserWith:Colon", "secret"))
                .isInstanceOf(ClientException.class)
                .hasMessage("Illegal character ':' found in username");
    }

    @Test
    void testTokenAuthSkipsRequestsWithoutCredentials()
            throws IOException, InterruptedException
    {
        server.enqueue(new MockResponse.Builder().build());
        server.enqueue(new MockResponse.Builder().build());
        OkHttpClient client = new OkHttpClient.Builder()
                .addInterceptor(tokenAuth("access_t0ken"))
                .build();
        Request.Builder request = new Request.Builder().url(server.url("/"));

        client.newCall(request.build()).execute().close();
        client.newCall(excludeCredentials(request).build()).execute().close();

        assertThat(server.takeRequest().getHeaders().get(AUTHORIZATION)).isEqualTo("Bearer access_t0ken");
        assertThat(server.takeRequest().getHeaders().get(AUTHORIZATION)).isNull();
    }

    @Test
    void testTrustStoreWrongPasswordFails(@TempDir Path tempDir)
            throws Exception
    {
        Path trustStorePath = tempDir.resolve("truststore.jks");
        KeyStore keyStore = KeyStore.getInstance("JKS");
        keyStore.load(null, null);
        try (OutputStream out = Files.newOutputStream(trustStorePath)) {
            keyStore.store(out, "secret".toCharArray());
        }

        setupSsl(
                new OkHttpClient.Builder(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                false,
                Optional.of(trustStorePath.toString()),
                Optional.of("secret"),
                Optional.of("JKS"),
                false);

        assertThatThrownBy(() -> setupSsl(
                new OkHttpClient.Builder(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                false,
                Optional.of(trustStorePath.toString()),
                Optional.of("wrong-password"),
                Optional.of("JKS"),
                false))
                .isInstanceOf(ClientException.class)
                .hasMessageContaining("Error setting up SSL")
                .rootCause()
                .isInstanceOf(UnrecoverableKeyException.class)
                .hasMessageContaining("Password verification failed");
    }
}
