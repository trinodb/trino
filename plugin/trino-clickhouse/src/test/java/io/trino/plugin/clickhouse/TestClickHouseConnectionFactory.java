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
package io.trino.plugin.clickhouse;

import io.airlift.units.Duration;
import io.opentelemetry.api.OpenTelemetry;
import io.trino.plugin.jdbc.BaseJdbcConfig;
import io.trino.plugin.jdbc.ConnectionFactory;
import io.trino.plugin.jdbc.credential.StaticCredentialProvider;
import org.junit.jupiter.api.Test;

import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;

import static io.airlift.units.Duration.nanosSince;
import static io.trino.plugin.clickhouse.ClickHouseClientModule.createConnectionFactory;
import static io.trino.testing.TestingConnectorSession.SESSION;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;

final class TestClickHouseConnectionFactory
{
    @Test
    void testCancelFailsWhenServerNeverResponds()
            throws Exception
    {
        // A server that accepts TCP connections but never responds, like a black-holed ClickHouse endpoint.
        // Statement.cancel() sends a request to the server and waits for the response. The driver has no socket timeout
        // by default, so a cancel against an unresponsive server blocked the thread closing the page source forever.
        ExecutorService executor = newCachedThreadPool();
        try (ServerSocket silentServer = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
                ConnectionFactory connectionFactory = createConnectionFactory(
                        new BaseJdbcConfig().setConnectionUrl("jdbc:clickhouse://%s:%s".formatted(silentServer.getInetAddress().getHostAddress(), silentServer.getLocalPort())),
                        new ClickHouseConfig().setSocketTimeout(new Duration(2, SECONDS)),
                        StaticCredentialProvider.of("user", "password"),
                        OpenTelemetry.noop());
                Connection connection = connectionFactory.openConnection(SESSION);
                Statement statement = connection.createStatement()) {
            Future<ResultSet> query = executor.submit(() -> statement.executeQuery("SELECT 1"));
            // Wait for the query request to arrive, so that cancel has a running query to cancel
            try (Socket _ = silentServer.accept()) {
                long start = System.nanoTime();
                Future<?> cancel = executor.submit(() -> {
                    statement.cancel();
                    return null;
                });
                assertThat(cancel).failsWithin(10, SECONDS)
                        .withThrowableThat()
                        .havingRootCause()
                        .isInstanceOf(SocketTimeoutException.class);
                // Not an immediate failure, but bounded by the socket timeout rather than blocking indefinitely
                assertThat(nanosSince(start)).isGreaterThanOrEqualTo(new Duration(1, SECONDS));
                assertThat(query).failsWithin(10, SECONDS)
                        .withThrowableThat()
                        .havingRootCause()
                        .isInstanceOf(SocketTimeoutException.class);
            }
        }
        finally {
            executor.shutdownNow();
        }
    }
}
