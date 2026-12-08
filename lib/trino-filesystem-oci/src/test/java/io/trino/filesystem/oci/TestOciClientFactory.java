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

import com.oracle.bmc.objectstorage.ObjectStorage;
import com.oracle.bmc.objectstorage.requests.GetNamespaceRequest;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;

import static io.trino.filesystem.oci.OciFileSystemConfig.AuthType.API_KEY;
import static io.trino.filesystem.oci.TestingOciApiKey.randomApiKeyAuthConfig;
import static java.net.InetAddress.ofLiteral;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;

final class TestOciClientFactory
{
    @Test
    void testRegion()
            throws Exception
    {
        OciFileSystemConfig config = new OciFileSystemConfig()
                .setAuthType(API_KEY)
                .setRegion("me-dubai-1");
        OciClientFactory clientFactory = new OciClientFactory(config, new OciApiKeyAuth(randomApiKeyAuthConfig()));

        try (ObjectStorage client = clientFactory.create()) {
            assertThat(client.getEndpoint()).isEqualTo("https://objectstorage.me-dubai-1.oraclecloud.com");
        }
    }

    @Test
    void testEndpoint()
            throws Exception
    {
        OciFileSystemConfig config = new OciFileSystemConfig()
                .setAuthType(API_KEY)
                .setEndpoint("http://localhost:4599");
        OciClientFactory clientFactory = new OciClientFactory(config, new OciApiKeyAuth(randomApiKeyAuthConfig()));

        try (ObjectStorage client = clientFactory.create()) {
            assertThat(client.getEndpoint()).isEqualTo("http://localhost:4599");
        }
    }

    @Test
    void testClientsAreIndependent()
            throws Exception
    {
        HttpServer server = HttpServer.create(new InetSocketAddress(ofLiteral("127.0.0.1"), 0), 0);
        server.createContext("/", exchange -> {
            try (exchange) {
                byte[] namespace = "\"namespace\"".getBytes(UTF_8);
                exchange.getResponseHeaders().add("Content-Type", "application/json");
                exchange.sendResponseHeaders(200, namespace.length);
                exchange.getResponseBody().write(namespace);
            }
        });
        server.start();
        try {
            OciFileSystemConfig config = new OciFileSystemConfig()
                    .setAuthType(API_KEY)
                    .setEndpoint("http://127.0.0.1:" + server.getAddress().getPort());
            OciClientFactory clientFactory = new OciClientFactory(config, new OciApiKeyAuth(randomApiKeyAuthConfig()));
            GetNamespaceRequest request = GetNamespaceRequest.builder().build();

            try (ObjectStorage client = clientFactory.create()) {
                try (ObjectStorage other = clientFactory.create()) {
                    assertThat(other.getNamespace(request).getValue()).isEqualTo("namespace");
                }
                assertThat(client.getNamespace(request).getValue()).isEqualTo("namespace");
            }
        }
        finally {
            server.stop(0);
        }
    }
}
