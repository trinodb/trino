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

import com.google.common.collect.ImmutableList;
import com.oracle.bmc.objectstorage.model.BatchDeleteObjectIdentifier;
import com.oracle.bmc.objectstorage.model.BatchDeleteObjectsDetails;
import com.oracle.bmc.objectstorage.model.BatchDeleteObjectsResult;
import com.oracle.bmc.objectstorage.model.FailedObjectResult;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.spi.security.ConnectorIdentity;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import static io.trino.filesystem.oci.OciFileSystemConfig.AuthType.API_KEY;
import static io.trino.filesystem.oci.TestingOciApiKey.randomApiKeyAuthConfig;
import static java.net.InetAddress.ofLiteral;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestOciFileSystemBatchDelete
{
    private static final OciJsonSerializer SERIALIZER = new OciJsonSerializer();

    @Test
    void testDeleteFilesReportsEveryFailure()
            throws Exception
    {
        AtomicInteger batches = new AtomicInteger();
        HttpServer server = HttpServer.create(new InetSocketAddress(ofLiteral("127.0.0.1"), 0), 0);
        server.createContext("/", exchange -> {
            try (exchange) {
                if (exchange.getRequestMethod().equals("POST")) {
                    batches.incrementAndGet();
                    BatchDeleteObjectsDetails details = SERIALIZER.readValue(exchange.getRequestBody().readAllBytes(), BatchDeleteObjectsDetails.class);
                    List<FailedObjectResult> failed = details.getObjects().stream()
                            .map(BatchDeleteObjectIdentifier::getObjectName)
                            .flatMap(name -> failedObject(name).stream())
                            .toList();
                    send(exchange, 200, SERIALIZER.writeValueAsString(BatchDeleteObjectsResult.builder().failed(failed).build()));
                }
                else if (exchange.getRequestURI().getPath().endsWith("/o/missing")) {
                    send(exchange, 404, "{\"code\":\"ObjectNotFound\",\"message\":\"The object does not exist\"}");
                }
                else {
                    send(exchange, 404, "{\"code\":\"NotAuthorizedOrNotFound\",\"message\":\"Not authorized\"}");
                }
            }
        });
        server.start();
        try {
            OciFileSystemConfig config = new OciFileSystemConfig()
                    .setAuthType(API_KEY)
                    .setEndpoint("http://127.0.0.1:" + server.getAddress().getPort());
            OciFileSystemFactory fileSystemFactory = new OciFileSystemFactory(config, new OciClientFactory(config, new OciApiKeyAuth(randomApiKeyAuthConfig())));
            try {
                TrinoFileSystem fileSystem = fileSystemFactory.create(ConnectorIdentity.ofUser("test"));
                ImmutableList.Builder<Location> locations = ImmutableList.builder();
                for (int i = 0; i < OciFileSystem.DELETE_BATCH_SIZE; i++) {
                    locations.add(Location.of("oci://bucket@namespace/file-%04d".formatted(i)));
                }
                locations.add(Location.of("oci://bucket@namespace/missing"));
                locations.add(Location.of("oci://bucket@namespace/denied"));
                locations.add(Location.of("oci://bucket@namespace/conflict"));

                assertThatThrownBy(() -> fileSystem.deleteFiles(locations.build()))
                        .isExactlyInstanceOf(IOException.class)
                        .hasMessageStartingWith("Failed to delete one or more files: {")
                        .hasMessageContaining("oci://bucket@namespace/denied=Failed to delete file: oci://bucket@namespace/denied")
                        .hasMessageContaining("oci://bucket@namespace/conflict=409")
                        .hasMessageNotContaining("missing");
                assertThat(batches).hasValue(2);
            }
            finally {
                fileSystemFactory.stop();
            }
        }
        finally {
            server.stop(0);
        }
    }

    private static Optional<FailedObjectResult> failedObject(String name)
    {
        return switch (name) {
            case "missing", "denied" -> Optional.of(FailedObjectResult.builder()
                    .objectName(name)
                    .statusCode(404)
                    .errorMessage("The object does not exist")
                    .build());
            case "conflict" -> Optional.of(FailedObjectResult.builder()
                    .objectName(name)
                    .statusCode(409)
                    .build());
            default -> Optional.empty();
        };
    }

    private static void send(HttpExchange exchange, int status, String body)
            throws IOException
    {
        byte[] bytes = body.getBytes(UTF_8);
        exchange.getResponseHeaders().add("Content-Type", "application/json");
        exchange.sendResponseHeaders(status, bytes.length);
        exchange.getResponseBody().write(bytes);
    }
}
