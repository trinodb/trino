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
package io.trino.testing.containers.environment;

import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

class TestProductTestEnvironmentConcurrency
{
    @Test
    void testTrinoSessionConnectionsAreIsolatedPerThread()
            throws Exception
    {
        StubProductTestEnvironment env = new StubProductTestEnvironment();
        CountDownLatch thread1Created = new CountDownLatch(1);
        CountDownLatch thread2CleanedUp = new CountDownLatch(1);

        try (ExecutorService executor = Executors.newFixedThreadPool(2)) {
            Future<Integer> thread1 = executor.submit(() -> {
                int firstConnectionId = env.executeTrinoUpdate("UPDATE t SET x = 1");
                thread1Created.countDown();
                assertThat(thread2CleanedUp.await(10, TimeUnit.SECONDS)).isTrue();
                // Closing thread 2's framework state must not have closed thread 1's session connection
                int secondConnectionId = env.executeTrinoUpdate("UPDATE t SET x = 2");
                assertThat(secondConnectionId).isEqualTo(firstConnectionId);
                env.cleanupFrameworkState();
                return firstConnectionId;
            });

            Future<Integer> thread2 = executor.submit(() -> {
                assertThat(thread1Created.await(10, TimeUnit.SECONDS)).isTrue();
                int connectionId = env.executeTrinoUpdate("UPDATE t SET x = 3");
                env.cleanupFrameworkState();
                thread2CleanedUp.countDown();
                return connectionId;
            });

            int thread1ConnectionId = thread1.get(10, TimeUnit.SECONDS);
            int thread2ConnectionId = thread2.get(10, TimeUnit.SECONDS);
            assertThat(thread1ConnectionId).isNotEqualTo(thread2ConnectionId);
        }

        assertThat(env.createdConnections()).isEqualTo(2);
        assertThat(env.closedConnections()).isEqualTo(2);
    }

    @Test
    void testCloseClosesAllTrackedSessionConnections()
            throws Exception
    {
        StubProductTestEnvironment env = new StubProductTestEnvironment();
        CountDownLatch bothExecuted = new CountDownLatch(2);
        try (ExecutorService executor = Executors.newFixedThreadPool(2)) {
            Future<Integer> first = executor.submit(() -> {
                int connectionId = env.executeTrinoUpdate("UPDATE t SET x = 1");
                bothExecuted.countDown();
                assertThat(bothExecuted.await(10, TimeUnit.SECONDS)).isTrue();
                return connectionId;
            });
            Future<Integer> second = executor.submit(() -> {
                int connectionId = env.executeTrinoUpdate("UPDATE t SET x = 2");
                bothExecuted.countDown();
                assertThat(bothExecuted.await(10, TimeUnit.SECONDS)).isTrue();
                return connectionId;
            });
            assertThat(first.get(10, TimeUnit.SECONDS)).isNotEqualTo(second.get(10, TimeUnit.SECONDS));
        }

        assertThat(env.createdConnections()).isEqualTo(2);
        assertThat(env.closedConnections()).isEqualTo(0);

        env.close();
        assertThat(env.closedConnections()).isEqualTo(2);
    }

    private static final class StubProductTestEnvironment
            extends ProductTestEnvironment
    {
        private final AtomicInteger created = new AtomicInteger();
        private final List<AtomicBoolean> closedFlags = new CopyOnWriteArrayList<>();

        @Override
        public void start() {}

        @Override
        public Connection createTrinoConnection()
        {
            int connectionId = created.incrementAndGet();
            AtomicBoolean closed = new AtomicBoolean();
            closedFlags.add(closed);
            return stubConnection(connectionId, closed);
        }

        @Override
        public Connection createTrinoConnection(String user)
        {
            return createTrinoConnection();
        }

        @Override
        public String getTrinoJdbcUrl()
        {
            return "jdbc:trino://stub";
        }

        @Override
        public boolean isRunning()
        {
            return true;
        }

        @Override
        protected void doClose() {}

        int createdConnections()
        {
            return created.get();
        }

        int closedConnections()
        {
            return (int) closedFlags.stream().filter(AtomicBoolean::get).count();
        }
    }

    private static Connection stubConnection(int connectionId, AtomicBoolean closed)
    {
        return (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(),
                new Class<?>[] {Connection.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "createStatement" -> {
                        if (closed.get()) {
                            throw new SQLException("Connection is closed");
                        }
                        yield stubStatement(connectionId, closed);
                    }
                    case "isClosed" -> closed.get();
                    case "close" -> {
                        closed.set(true);
                        yield null;
                    }
                    case "hashCode" -> System.identityHashCode(proxy);
                    case "equals" -> proxy == args[0];
                    case "toString" -> "StubTrinoConnection-" + connectionId;
                    default -> throw new UnsupportedOperationException("Unexpected Connection method: " + method.getName());
                });
    }

    private static Statement stubStatement(int connectionId, AtomicBoolean closed)
    {
        return (Statement) Proxy.newProxyInstance(
                Statement.class.getClassLoader(),
                new Class<?>[] {Statement.class},
                (_, method, _) -> switch (method.getName()) {
                    case "execute" -> {
                        if (closed.get()) {
                            throw new SQLException("Connection is closed");
                        }
                        yield false;
                    }
                    case "getUpdateCount" -> connectionId;
                    case "close" -> null;
                    default -> throw new UnsupportedOperationException("Unexpected Statement method: " + method.getName());
                });
    }
}
