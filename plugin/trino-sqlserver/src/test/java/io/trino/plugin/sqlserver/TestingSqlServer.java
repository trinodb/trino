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
package io.trino.plugin.sqlserver;

import dev.failsafe.Failsafe;
import dev.failsafe.RetryPolicy;
import dev.failsafe.Timeout;
import io.airlift.log.Logger;
import io.trino.testing.sql.SqlExecutor;
import org.testcontainers.containers.Container.ExecResult;
import org.testcontainers.mssqlserver.MSSQLServerContainer;
import org.testcontainers.utility.DockerImageName;

import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.temporal.ChronoUnit;
import java.util.UUID;
import java.util.function.BiConsumer;

import static com.google.common.base.Strings.nullToEmpty;
import static com.google.common.base.Throwables.getCausalChain;
import static io.airlift.testing.Closeables.closeAllSuppress;
import static io.trino.testing.containers.TestContainers.startOrReuse;
import static java.lang.String.format;
import static java.util.Objects.requireNonNull;

public final class TestingSqlServer
        implements AutoCloseable
{
    private static final Logger log = Logger.get(TestingSqlServer.class);

    public static final BiConsumer<SqlExecutor, String> DEFAULT_DATABASE_SETUP = (executor, databaseName) -> {
        // Enable snapshot isolation by default to reduce flakiness on CI
        executor.execute(format("ALTER DATABASE %s SET ALLOW_SNAPSHOT_ISOLATION ON", databaseName));
        executor.execute(format("ALTER DATABASE %s SET READ_COMMITTED_SNAPSHOT ON", databaseName));
    };

    private static final RetryPolicy<InitializedState> CONTAINER_RETRY_POLICY = RetryPolicy.<InitializedState>builder()
            .withBackoff(1, 5, ChronoUnit.SECONDS)
            .withMaxRetries(5)
            .handleIf(throwable -> getCausalChain(throwable).stream()
                    .anyMatch(TestingSqlServer::isRetryableContainerStartupFailure))
            .onRetry(event -> log.warn(
                    "Query failed on attempt %s, will retry. Exception: %s",
                    event.getAttemptCount(),
                    event.getLastException().getMessage()))
            .build();

    private static final RetryPolicy<Void> READINESS_RETRY_POLICY = RetryPolicy.<Void>builder()
            .withBackoff(1, 5, ChronoUnit.SECONDS)
            .withMaxRetries(20)
            .handleIf(throwable -> getCausalChain(throwable).stream()
                    .anyMatch(SQLException.class::isInstance))
            .onRetry(event -> log.warn(
                    "SQL Server readiness check failed on attempt %s, will retry. Exception: %s",
                    event.getAttemptCount(),
                    event.getLastException().getMessage()))
            .build();

    private static final DockerImageName IMAGE_NAME = DockerImageName.parse("mcr.microsoft.com/mssql/server");
    public static final String DEFAULT_VERSION = "2019-CU28-ubuntu-20.04";
    public static final String LATEST_VERSION = "2025-CU3-ubuntu-24.04";

    private final MSSQLServerContainer container;
    private final String databaseName;
    private final Closeable cleanup;

    public TestingSqlServer()
    {
        this(DEFAULT_VERSION);
    }

    public TestingSqlServer(String version)
    {
        this(version, DEFAULT_DATABASE_SETUP);
    }

    public TestingSqlServer(BiConsumer<SqlExecutor, String> databaseSetUp)
    {
        this(LATEST_VERSION, databaseSetUp);
    }

    public TestingSqlServer(String version, BiConsumer<SqlExecutor, String> databaseSetUp)
    {
        InitializedState initializedState = Failsafe.with(CONTAINER_RETRY_POLICY, Timeout.of(Duration.ofMinutes(5)))
                .get(() -> createContainer(version, databaseSetUp));

        container = initializedState.container;
        databaseName = initializedState.databaseName;
        cleanup = initializedState.cleanup;

        container.withUrlParam("database", databaseName)
                // Instead of having a statement block forever (the default)
                // Throws SQLServerException with SQLServerError code 1222  "Lock request time out period exceeded"
                .withUrlParam("lockTimeout", Integer.toString(60 * 1000));
    }

    private static InitializedState createContainer(String version, BiConsumer<SqlExecutor, String> databaseSetUp)
    {
        String databaseName = "database_" + UUID.randomUUID().toString().replace("-", "");
        MSSQLServerContainer container = new MSSQLServerContainer(IMAGE_NAME.withTag(version))
        {
            @Override
            protected void waitUntilContainerStarted()
            {
                try {
                    super.waitUntilContainerStarted();
                }
                catch (RuntimeException e) {
                    // start() removes the container before it throws
                    logRequests(this);
                    throw e;
                }
            }
        };
        container.acceptLicense();

        // TLS and certificate validation are on by default, and need
        // to be disabled for tests.
        container.withUrlParam("encrypt", "false");

        try {
            Closeable cleanup = startOrReuse(container);
            try {
                waitUntilReady(container);
                setUpDatabase(sqlExecutorForContainer(container), databaseName, databaseSetUp);
            }
            catch (Exception e) {
                logRequests(container);
                closeAllSuppress(e, cleanup);
                throw e;
            }

            return new InitializedState(container, databaseName, cleanup);
        }
        catch (Throwable e) {
            try (container) {
                throw e;
            }
        }
    }

    // TODO https://github.com/trinodb/trino/issues/23085 Remove once SQL Server no longer hangs on startup
    private static void logRequests(MSSQLServerContainer container)
    {
        try {
            if (!container.isRunning()) {
                return;
            }
            // https://learn.microsoft.com/en-us/sql/tools/sqlcmd/sqlcmd-utility
            ExecResult result = container.execInContainer(
                    // -t only limits the query and execInContainer has no timeout
                    "timeout",
                    "--signal=KILL",
                    "20",
                    "/opt/mssql-tools18/bin/sqlcmd",
                    // Port 1434 accepts connections when regular logins hang
                    // https://learn.microsoft.com/en-us/sql/database-engine/configure-windows/diagnostic-connection-for-database-administrators
                    "-S127.0.0.1,1434",
                    "-U" + container.getUsername(),
                    "-P" + container.getPassword(),
                    "-C", // trust the server certificate
                    "-W", // remove trailing spaces
                    "-s|", // column separator
                    "-t10", // query timeout in seconds
                    // https://learn.microsoft.com/en-us/sql/relational-databases/system-dynamic-management-views/sys-dm-exec-requests-transact-sql
                    "-QSELECT session_id, blocking_session_id, command, wait_type, wait_time, wait_resource FROM sys.dm_exec_requests");
            log.warn("SQL Server requests (exit code %s):\n%s%s", result.getExitCode(), result.getStdout(), result.getStderr());
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        catch (Exception e) {
            log.warn(e, "Failed to get SQL Server requests");
        }
    }

    private static boolean isRetryableContainerStartupFailure(Throwable throwable)
    {
        if (throwable instanceof SQLException) {
            return true;
        }

        String message = nullToEmpty(throwable.getMessage());
        return message.contains("Container exited with code") || message.contains("Can't get Docker image");
    }

    private static void waitUntilReady(MSSQLServerContainer container)
    {
        Failsafe.with(READINESS_RETRY_POLICY, Timeout.of(Duration.ofMinutes(2)))
                .run(() -> {
                    try (Connection connection = container.createConnection("");
                            Statement statement = connection.createStatement()) {
                        statement.execute("SELECT 1");
                    }
                });
    }

    private static void setUpDatabase(SqlExecutor executor, String databaseName, BiConsumer<SqlExecutor, String> databaseSetUp)
    {
        // enable case sensitive (see the CS below) collation for SQL identifiers
        executor.execute("CREATE DATABASE " + databaseName + " COLLATE Latin1_General_CS_AS");
        databaseSetUp.accept(executor, databaseName);
    }

    public String getDatabaseName()
    {
        return databaseName;
    }

    public void execute(String sql)
    {
        sqlExecutorForContainer(container).execute(sql);
    }

    private static SqlExecutor sqlExecutorForContainer(MSSQLServerContainer container)
    {
        requireNonNull(container, "container is null");
        return sql -> {
            try (Connection connection = container.createConnection("");
                    Statement statement = connection.createStatement()) {
                // lockTimeout is not set during setup, and CREATE/ALTER DATABASE ignore it anyway
                // https://learn.microsoft.com/en-us/sql/t-sql/statements/set-lock-timeout-transact-sql
                statement.setQueryTimeout(120);
                statement.execute(sql);
            }
            catch (Exception e) {
                throw new RuntimeException("Failed to execute statement: " + sql, e);
            }
        };
    }

    public Connection createConnection()
            throws SQLException
    {
        return container.createConnection("");
    }

    public String getUsername()
    {
        return container.getUsername();
    }

    public String getPassword()
    {
        return container.getPassword();
    }

    public String getJdbcUrl()
    {
        return container.getJdbcUrl();
    }

    @Override
    public void close()
    {
        try {
            cleanup.close();
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static class InitializedState
    {
        private final MSSQLServerContainer container;
        private final String databaseName;
        private final Closeable cleanup;

        public InitializedState(MSSQLServerContainer container, String databaseName, Closeable cleanup)
        {
            this.container = container;
            this.databaseName = databaseName;
            this.cleanup = cleanup;
        }
    }
}
