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
package io.trino.filesystem.s3;

import com.google.common.collect.ImmutableList;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.airlift.units.DataSize;
import io.opentelemetry.api.OpenTelemetry;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.spi.security.ConnectorIdentity;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static java.lang.Math.toIntExact;
import static java.net.InetAddress.ofLiteral;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.requireNonNull;
import static java.util.Objects.requireNonNullElse;
import static org.assertj.core.api.Assertions.assertThat;

class TestS3ExpectContinue
{
    private static final DataSize STREAMING_PART_SIZE = DataSize.of(5, MEGABYTE);
    private static final List<String> EXPECT_CONTINUE = ImmutableList.of("100-continue");
    private static final List<String> NO_EXPECT = ImmutableList.of();

    // sizes below and at the 1 MiB threshold where the S3 client adds the header itself
    @ParameterizedTest
    @ValueSource(ints = {1, 1_048_576})
    void testPutObject(int size)
            throws IOException
    {
        assertThat(writeFile(new S3FileSystemConfig(), size))
                .containsExactly(new Request(Operation.PUT_OBJECT, EXPECT_CONTINUE));
        assertThat(writeFile(new S3FileSystemConfig().setExpectContinueEnabled(false), size))
                .containsExactly(new Request(Operation.PUT_OBJECT, NO_EXPECT));
    }

    @Test
    void testMultipartUpload()
            throws IOException
    {
        int size = toIntExact(STREAMING_PART_SIZE.toBytes()) + 1;
        assertThat(writeFile(new S3FileSystemConfig(), size)).containsExactly(
                new Request(Operation.CREATE_MULTIPART_UPLOAD, NO_EXPECT),
                new Request(Operation.UPLOAD_PART, EXPECT_CONTINUE),
                new Request(Operation.UPLOAD_PART, EXPECT_CONTINUE),
                new Request(Operation.COMPLETE_MULTIPART_UPLOAD, NO_EXPECT));
        assertThat(writeFile(new S3FileSystemConfig().setExpectContinueEnabled(false), size)).containsExactly(
                new Request(Operation.CREATE_MULTIPART_UPLOAD, NO_EXPECT),
                new Request(Operation.UPLOAD_PART, NO_EXPECT),
                new Request(Operation.UPLOAD_PART, NO_EXPECT),
                new Request(Operation.COMPLETE_MULTIPART_UPLOAD, NO_EXPECT));
    }

    private static List<Request> writeFile(S3FileSystemConfig config, int size)
            throws IOException
    {
        List<Request> requests = new CopyOnWriteArrayList<>();
        HttpServer server = HttpServer.create(new InetSocketAddress(ofLiteral("127.0.0.1"), 0), 0);
        server.createContext("/", exchange -> {
            try (exchange) {
                exchange.getRequestBody().readAllBytes();
                Operation operation = Operation.of(exchange);
                requests.add(new Request(operation, requireNonNullElse(exchange.getRequestHeaders().get("Expect"), NO_EXPECT)));
                respond(exchange, operation);
            }
        });
        server.start();
        try {
            config.setRegion("us-east-1")
                    .setEndpoint("http://127.0.0.1:" + server.getAddress().getPort())
                    .setPathStyleAccess(true)
                    .setAwsAccessKey("access")
                    .setAwsSecretKey("secret")
                    .setStreamingPartSize(STREAMING_PART_SIZE);
            S3FileSystemFactory fileSystemFactory = new S3FileSystemFactory(OpenTelemetry.noop(), config, new S3FileSystemStats());
            try {
                TrinoFileSystem fileSystem = fileSystemFactory.create(ConnectorIdentity.ofUser("test"));
                try (OutputStream outputStream = fileSystem.newOutputFile(Location.of("s3://bucket/key")).create()) {
                    outputStream.write(new byte[size]);
                }
            }
            finally {
                fileSystemFactory.destroy();
            }
        }
        finally {
            server.stop(0);
        }
        return ImmutableList.copyOf(requests);
    }

    private static void respond(HttpExchange exchange, Operation operation)
            throws IOException
    {
        switch (operation) {
            case PUT_OBJECT, UPLOAD_PART -> {
                exchange.getResponseHeaders().add("ETag", "\"etag\"");
                exchange.sendResponseHeaders(200, -1);
            }
            case CREATE_MULTIPART_UPLOAD -> sendXml(exchange, "<InitiateMultipartUploadResult><UploadId>upload</UploadId></InitiateMultipartUploadResult>");
            case COMPLETE_MULTIPART_UPLOAD -> sendXml(exchange, "<CompleteMultipartUploadResult><ETag>\"etag\"</ETag></CompleteMultipartUploadResult>");
        }
    }

    private static void sendXml(HttpExchange exchange, String body)
            throws IOException
    {
        byte[] bytes = body.getBytes(UTF_8);
        exchange.getResponseHeaders().add("Content-Type", "application/xml");
        exchange.sendResponseHeaders(200, bytes.length);
        exchange.getResponseBody().write(bytes);
    }

    private enum Operation
    {
        PUT_OBJECT,
        CREATE_MULTIPART_UPLOAD,
        UPLOAD_PART,
        COMPLETE_MULTIPART_UPLOAD;

        private static Operation of(HttpExchange exchange)
        {
            String method = exchange.getRequestMethod();
            String query = requireNonNullElse(exchange.getRequestURI().getQuery(), "");
            if (method.equals("PUT") && query.contains("partNumber=")) {
                return UPLOAD_PART;
            }
            if (method.equals("PUT")) {
                return PUT_OBJECT;
            }
            if (method.equals("POST") && query.startsWith("uploads")) {
                return CREATE_MULTIPART_UPLOAD;
            }
            if (method.equals("POST") && query.contains("uploadId=")) {
                return COMPLETE_MULTIPART_UPLOAD;
            }
            throw new IllegalArgumentException("Unexpected request: %s %s".formatted(method, exchange.getRequestURI()));
        }
    }

    private record Request(Operation operation, List<String> expect)
    {
        private Request
        {
            requireNonNull(operation, "operation is null");
            expect = ImmutableList.copyOf(expect);
        }
    }
}
