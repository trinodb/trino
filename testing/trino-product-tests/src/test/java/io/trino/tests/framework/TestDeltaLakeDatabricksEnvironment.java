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
package io.trino.tests.framework;

import io.trino.testing.containers.environment.QueryResult;
import io.trino.tests.product.deltalake.DeltaLakeDatabricksEnvironment;
import io.trino.tests.product.deltalake.DeltaLakeDatabricksUtilsJunit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import static io.trino.testing.containers.environment.QueryResultAssert.assertThat;
import static io.trino.testing.containers.environment.Row.row;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TestDeltaLakeDatabricksEnvironment
{
    @Test
    void testReusesConnectionAndClosesOnShutdown()
    {
        StubDatabricksEnvironment env = new StubDatabricksEnvironment((connectionId, _) -> "result-" + connectionId);

        assertThat(env.executeDatabricksSql("SELECT 1")).containsOnly(row("result-1"));
        assertThat(env.executeDatabricksSql("SELECT 2")).containsOnly(row("result-1"));
        assertThat(env.executeDatabricksSql("SELECT 3")).containsOnly(row("result-1"));
        assertThat(env.createdConnections()).isEqualTo(1);
        assertThat(env.closedConnections()).isEqualTo(0);

        env.close();
        assertThat(env.closedConnections()).isEqualTo(1);
    }

    @ParameterizedTest
    @CsvSource({
            "Invalid SessionHandle: session expired, true",
            "Session is closed, true",
            "The current cluster state is Terminated, true",
            "Connection is closed, false",
            "Connection closed, false",
            "Connection reset, false",
            "Syntax error near SELECT, false",
    })
    void testFailureRetryAndConnectionDiscard(String errorMessage, boolean shouldRetry)
    {
        AtomicInteger executionCount = new AtomicInteger();
        StubDatabricksEnvironment env = new StubDatabricksEnvironment((connectionId, _) -> {
            if (executionCount.incrementAndGet() == 2) {
                throw new SQLException(errorMessage);
            }
            return "ok-" + connectionId;
        });

        try {
            assertThat(env.executeDatabricksSql("SELECT 1")).containsOnly(row("ok-1"));
            if (shouldRetry) {
                assertThat(env.executeDatabricksSql("SELECT 2")).containsOnly(row("ok-2"));
                assertThat(executionCount.get()).isEqualTo(3);
                assertThat(env.createdConnections()).isEqualTo(2);
                assertThat(env.closedConnections()).isEqualTo(1);
            }
            else {
                assertThatThrownBy(() -> env.executeDatabricksSql("UPDATE t SET b = b + 10"))
                        .isInstanceOf(RuntimeException.class)
                        .hasMessageContaining(errorMessage);
                assertThat(executionCount.get()).isEqualTo(2);
                assertThat(env.closedConnections()).isEqualTo(1);

                // Subsequent query opens a clean connection
                assertThat(env.executeDatabricksSql("SELECT 3")).containsOnly(row("ok-2"));
                assertThat(env.createdConnections()).isEqualTo(2);
            }
        }
        finally {
            env.close();
        }
        assertThat(env.closedConnections()).isEqualTo(2);
    }

    @Test
    void testDoesNotRetryStaleSessionFailureOnStatementClose()
    {
        AtomicInteger executionCount = new AtomicInteger();
        AtomicInteger closeCount = new AtomicInteger();
        StubDatabricksEnvironment env = new StubDatabricksEnvironment(
                (connectionId, _) -> {
                    executionCount.incrementAndGet();
                    return "ok-" + connectionId;
                },
                (_, _) -> {
                    throw new UnsupportedOperationException("Unexpected Trino SQL call");
                },
                _ -> false,
                () -> {
                    if (closeCount.incrementAndGet() == 2) {
                        throw new SQLException("Session is closed");
                    }
                });

        try {
            assertThat(env.executeDatabricksSql("SELECT 1")).containsOnly(row("ok-1"));
            assertThatThrownBy(() -> env.executeDatabricksSql("UPDATE t SET b = b + 10"))
                    .isInstanceOf(RuntimeException.class)
                    .hasMessageContaining("Session is closed");
            assertThat(executionCount.get()).isEqualTo(2);
            assertThat(env.createdConnections()).isEqualTo(1);
            assertThat(env.closedConnections()).isEqualTo(1);
        }
        finally {
            env.close();
        }
    }

    @Test
    void testClosesConnectionDiscardedAfterIsClosedFailure()
    {
        AtomicInteger isClosedCalls = new AtomicInteger();
        StubDatabricksEnvironment env = new StubDatabricksEnvironment(
                (connectionId, _) -> "ok-" + connectionId,
                connectionId -> {
                    if (connectionId == 1 && isClosedCalls.incrementAndGet() == 2) {
                        throw new SQLException("Cannot determine closed state");
                    }
                    return false;
                });

        try {
            assertThat(env.executeDatabricksSql("SELECT 1")).containsOnly(row("ok-1"));
            assertThat(env.executeDatabricksSql("SELECT 2")).containsOnly(row("ok-2"));
            assertThat(env.createdConnections()).isEqualTo(2);
            assertThat(env.closedConnections()).isEqualTo(1);
        }
        finally {
            env.close();
        }
        assertThat(env.closedConnections()).isEqualTo(2);
    }

    @Test
    void testConcurrentExecutionPoolsConnections()
            throws Exception
    {
        int threads = 4;
        CountDownLatch entered = new CountDownLatch(threads);
        CountDownLatch release = new CountDownLatch(1);

        StubDatabricksEnvironment env = new StubDatabricksEnvironment((connectionId, _) -> {
            entered.countDown();
            if (!release.await(10, TimeUnit.SECONDS)) {
                throw new SQLException("Timed out waiting for concurrent callers");
            }
            return "conn-" + connectionId;
        });

        try (ExecutorService executor = Executors.newFixedThreadPool(threads)) {
            List<Future<QueryResult>> futures = IntStream.range(0, threads)
                    .mapToObj(i -> executor.submit(() -> env.executeDatabricksSql("SELECT " + i)))
                    .toList();

            assertThat(entered.await(10, TimeUnit.SECONDS)).isTrue();
            release.countDown();

            for (Future<QueryResult> future : futures) {
                assertThat(future.get(10, TimeUnit.SECONDS)).hasRowsCount(1);
            }
            assertThat(env.createdConnections()).isEqualTo(threads);

            // Subsequent call reuses an existing pooled connection
            assertThat(env.executeDatabricksSql("SELECT 99")).hasRowsCount(1);
            assertThat(env.createdConnections()).isEqualTo(threads);
        }
        finally {
            env.close();
        }
        assertThat(env.closedConnections()).isEqualTo(threads);
    }

    @Test
    void testDropDeltaTableWithRetryUsesTrinoAndRetriesConcurrentModification()
    {
        AtomicInteger trinoAttempts = new AtomicInteger();
        List<String> executedTrinoSql = new CopyOnWriteArrayList<>();
        StubDatabricksEnvironment env = new StubDatabricksEnvironment(
                (_, _) -> {
                    throw new AssertionError("dropDeltaTableWithRetry must not call Databricks");
                },
                (_, sql) -> {
                    executedTrinoSql.add(sql);
                    if (trinoAttempts.incrementAndGet() == 1) {
                        throw new SQLException("Table being modified concurrently");
                    }
                    return "dropped";
                });

        try {
            assertThat(DeltaLakeDatabricksUtilsJunit.dropDeltaTableWithRetry(env, "default.test_table"))
                    .containsOnly(row("dropped"));
            assertThat(executedTrinoSql).containsExactly(
                    "DROP TABLE IF EXISTS delta.default.test_table",
                    "DROP TABLE IF EXISTS delta.default.test_table");
            assertThat(env.createdConnections()).isEqualTo(0);
        }
        finally {
            env.close();
        }
    }

    @FunctionalInterface
    private interface QueryHandler
    {
        String execute(int connectionId, String sql)
                throws Exception;
    }

    @FunctionalInterface
    private interface ClosedCheck
    {
        boolean isClosed(int connectionId)
                throws SQLException;
    }

    @FunctionalInterface
    private interface StatementCloseHandler
    {
        void onClose()
                throws SQLException;
    }

    private static final class StubDatabricksEnvironment
            extends DeltaLakeDatabricksEnvironment
    {
        private final QueryHandler databricksHandler;
        private final QueryHandler trinoHandler;
        private final ClosedCheck closedCheck;
        private final StatementCloseHandler statementCloseHandler;
        private final AtomicInteger nextConnectionId = new AtomicInteger();
        private final List<AtomicBoolean> closedFlags = new CopyOnWriteArrayList<>();

        private StubDatabricksEnvironment(QueryHandler databricksHandler)
        {
            this(databricksHandler, _ -> false);
        }

        private StubDatabricksEnvironment(QueryHandler databricksHandler, ClosedCheck closedCheck)
        {
            this(databricksHandler, (_, _) -> {
                throw new UnsupportedOperationException("Unexpected Trino SQL call");
            }, closedCheck, () -> {});
        }

        private StubDatabricksEnvironment(QueryHandler databricksHandler, QueryHandler trinoHandler)
        {
            this(databricksHandler, trinoHandler, _ -> false, () -> {});
        }

        private StubDatabricksEnvironment(
                QueryHandler databricksHandler,
                QueryHandler trinoHandler,
                ClosedCheck closedCheck,
                StatementCloseHandler statementCloseHandler)
        {
            this.databricksHandler = databricksHandler;
            this.trinoHandler = trinoHandler;
            this.closedCheck = closedCheck;
            this.statementCloseHandler = statementCloseHandler;
        }

        @Override
        public Connection createDatabricksConnection()
        {
            int connectionId = nextConnectionId.incrementAndGet();
            AtomicBoolean closed = new AtomicBoolean();
            closedFlags.add(closed);
            return stubConnection(connectionId, closed, databricksHandler, closedCheck, statementCloseHandler);
        }

        @Override
        public Connection createTrinoConnection()
        {
            return stubConnection(0, new AtomicBoolean(), trinoHandler, _ -> false, () -> {});
        }

        int createdConnections()
        {
            return nextConnectionId.get();
        }

        int closedConnections()
        {
            return (int) closedFlags.stream().filter(AtomicBoolean::get).count();
        }
    }

    private static Connection stubConnection(
            int connectionId,
            AtomicBoolean closed,
            QueryHandler handler,
            ClosedCheck closedCheck,
            StatementCloseHandler statementCloseHandler)
    {
        return (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(),
                new Class<?>[] {Connection.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "createStatement" -> {
                        if (closed.get()) {
                            throw new SQLException("Connection is closed");
                        }
                        yield stubStatement(connectionId, closed, handler, statementCloseHandler);
                    }
                    case "isClosed" -> closed.get() || closedCheck.isClosed(connectionId);
                    case "close" -> {
                        closed.set(true);
                        yield null;
                    }
                    case "toString" -> "StubConnection-" + connectionId;
                    case "hashCode" -> System.identityHashCode(proxy);
                    case "equals" -> proxy == args[0];
                    default -> throw new UnsupportedOperationException("Unexpected Connection method: " + method.getName());
                });
    }

    private static Statement stubStatement(
            int connectionId,
            AtomicBoolean connectionClosed,
            QueryHandler handler,
            StatementCloseHandler statementCloseHandler)
    {
        Object[] resultHolder = new Object[1];
        return (Statement) Proxy.newProxyInstance(
                Statement.class.getClassLoader(),
                new Class<?>[] {Statement.class},
                (_, method, args) -> switch (method.getName()) {
                    case "execute" -> {
                        if (connectionClosed.get()) {
                            throw new SQLException("Connection is closed");
                        }
                        String sql = (String) args[0];
                        try {
                            resultHolder[0] = handler.execute(connectionId, sql);
                        }
                        catch (SQLException e) {
                            throw e;
                        }
                        catch (Exception e) {
                            throw new SQLException(e);
                        }
                        yield true;
                    }
                    case "getResultSet" -> stubResultSet(resultHolder[0]);
                    case "close" -> {
                        statementCloseHandler.onClose();
                        yield null;
                    }
                    default -> throw new UnsupportedOperationException("Unexpected Statement method: " + method.getName());
                });
    }

    private static ResultSet stubResultSet(Object value)
    {
        AtomicBoolean consumed = new AtomicBoolean();
        ResultSetMetaData metaData = (ResultSetMetaData) Proxy.newProxyInstance(
                ResultSetMetaData.class.getClassLoader(),
                new Class<?>[] {ResultSetMetaData.class},
                (_, method, _) -> switch (method.getName()) {
                    case "getColumnCount" -> 1;
                    case "getColumnLabel", "getColumnName" -> "col";
                    case "getColumnType" -> Types.VARCHAR;
                    case "getColumnTypeName" -> "VARCHAR";
                    default -> throw new UnsupportedOperationException("Unexpected ResultSetMetaData method: " + method.getName());
                });

        return (ResultSet) Proxy.newProxyInstance(
                ResultSet.class.getClassLoader(),
                new Class<?>[] {ResultSet.class},
                (_, method, _) -> switch (method.getName()) {
                    case "next" -> consumed.compareAndSet(false, true);
                    case "getMetaData" -> metaData;
                    case "getObject" -> value;
                    case "close" -> null;
                    default -> throw new UnsupportedOperationException("Unexpected ResultSet method: " + method.getName());
                });
    }
}
