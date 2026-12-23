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

import com.sun.net.httpserver.HttpServer;
import io.opentelemetry.api.OpenTelemetry;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.s3.S3FileSystemConfig.RetryMode;
import io.trino.spi.security.ConnectorIdentity;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.util.concurrent.atomic.AtomicInteger;

import static java.net.InetAddress.ofLiteral;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TestS3ExpiredCredentialsRetry
{
    @ParameterizedTest
    @EnumSource(RetryMode.class)
    void testExpiredTokenNotRetried(RetryMode retryMode)
            throws IOException
    {
        assertThat(readAttempts(retryMode, 400, "ExpiredToken")).isEqualTo(1);
        assertThat(readAttempts(retryMode, 400, "ExpiredTokenException")).isEqualTo(1);
    }

    @ParameterizedTest
    @EnumSource(RetryMode.class)
    void testInternalErrorRetried(RetryMode retryMode)
            throws IOException
    {
        assertThat(readAttempts(retryMode, 500, "InternalError")).isEqualTo(3);
    }

    private static int readAttempts(RetryMode retryMode, int statusCode, String errorCode)
            throws IOException
    {
        AtomicInteger attempts = new AtomicInteger();
        HttpServer server = HttpServer.create(new InetSocketAddress(ofLiteral("127.0.0.1"), 0), 0);
        server.createContext("/", exchange -> {
            try (exchange) {
                exchange.getRequestBody().readAllBytes();
                attempts.incrementAndGet();
                byte[] body = ("<Error><Code>" + errorCode + "</Code><Message>error</Message></Error>").getBytes(UTF_8);
                exchange.getResponseHeaders().add("Content-Type", "application/xml");
                exchange.sendResponseHeaders(statusCode, body.length);
                try (OutputStream output = exchange.getResponseBody()) {
                    output.write(body);
                }
            }
        });
        server.start();
        try {
            S3FileSystemConfig config = new S3FileSystemConfig()
                    .setRegion("us-east-1")
                    .setEndpoint("http://127.0.0.1:" + server.getAddress().getPort())
                    .setPathStyleAccess(true)
                    .setAwsAccessKey("access")
                    .setAwsSecretKey("secret")
                    .setRetryMode(retryMode)
                    .setMaxErrorRetries(3);
            S3FileSystemFactory fileSystemFactory = new S3FileSystemFactory(OpenTelemetry.noop(), config, new S3FileSystemStats());
            try {
                TrinoFileSystem fileSystem = fileSystemFactory.create(ConnectorIdentity.ofUser("test"));
                assertThatThrownBy(() -> fileSystem.newInputFile(Location.of("s3://bucket/key")).newStream().readAllBytes())
                        .isInstanceOf(IOException.class);
            }
            finally {
                fileSystemFactory.destroy();
            }
        }
        finally {
            server.stop(0);
        }
        return attempts.get();
    }
}
