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
package io.trino.client.auth.kerberos;

import io.trino.client.ClientException;
import io.trino.client.DisallowLocalRedirectInterceptor;
import mockwebserver3.MockResponse;
import mockwebserver3.MockWebServer;
import mockwebserver3.junit5.StartStop;
import okhttp3.OkHttpClient;
import okhttp3.Request;
import org.ietf.jgss.GSSContext;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;

import static com.google.common.net.HttpHeaders.AUTHORIZATION;
import static com.google.common.net.HttpHeaders.LOCATION;
import static java.net.HttpURLConnection.HTTP_OK;
import static java.net.HttpURLConnection.HTTP_SEE_OTHER;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestSpnegoHandler
{
    @StartStop
    private final MockWebServer server = new MockWebServer();

    @Test
    void testFailureAfterSendIsNotSentAgain()
            throws Exception
    {
        SpnegoHandler spnegoHandler = new SpnegoHandler("${SERVICE}@${HOST}", "test", false, servicePrincipal -> testingContext());
        OkHttpClient httpClient = new OkHttpClient.Builder()
                .addInterceptor(spnegoHandler)
                .authenticator(spnegoHandler)
                .addNetworkInterceptor(new DisallowLocalRedirectInterceptor())
                .build();

        server.enqueue(new MockResponse.Builder()
                .code(HTTP_SEE_OTHER)
                .addHeader(LOCATION, "http://127.0.0.1/receipt")
                .build());
        server.enqueue(new MockResponse.Builder()
                .code(HTTP_OK)
                .build());

        // the server answered the request, so sending it again, even without credentials, could run it twice
        assertThatThrownBy(() -> httpClient.newCall(new Request.Builder().url(server.url("/v1/statement")).build()).execute())
                .isInstanceOf(ClientException.class)
                .hasMessage("Following redirect to 'http://127.0.0.1/receipt' is disallowed");
        assertThat(server.getRequestCount()).isEqualTo(1);
        assertThat(server.takeRequest().getHeaders().get(AUTHORIZATION)).startsWith("Negotiate ");
    }

    private static GSSContext testingContext()
    {
        return (GSSContext) Proxy.newProxyInstance(
                TestSpnegoHandler.class.getClassLoader(),
                new Class<?>[] {GSSContext.class},
                (proxy, method, arguments) -> {
                    if (method.getName().equals("initSecContext")) {
                        return new byte[] {1};
                    }
                    if (method.getName().equals("dispose")) {
                        return null;
                    }
                    throw new UnsupportedOperationException(method.getName());
                });
    }
}
