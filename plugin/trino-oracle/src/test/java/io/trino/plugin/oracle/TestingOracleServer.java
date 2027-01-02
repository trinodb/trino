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
package io.trino.plugin.oracle;

import dev.failsafe.Failsafe;
import dev.failsafe.RetryPolicy;
import io.airlift.log.Logger;
import io.trino.plugin.jdbc.ConnectionFactory;
import io.trino.plugin.jdbc.DriverConnectionFactory;
import io.trino.plugin.jdbc.RetryingConnectionFactory;
import io.trino.plugin.jdbc.credential.StaticCredentialProvider;
import io.trino.plugin.jdbc.jmx.StatisticsAwareConnectionFactory;
import io.trino.testing.containers.junit.ReportLeakedContainers;
import oracle.jdbc.OracleDriver;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.oracle.OracleContainer;
import org.testcontainers.utility.MountableFile;

import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.SQLRecoverableException;
import java.sql.Statement;
import java.time.Duration;
import java.time.temporal.ChronoUnit;
import java.util.Queue;
import java.util.concurrent.ArrayBlockingQueue;

import static com.google.common.base.Preconditions.checkState;
import static io.trino.testing.TestingConnectorSession.SESSION;
import static io.trino.testing.TestingNames.randomNameSuffix;
import static io.trino.testing.containers.TestContainers.startOrReuse;
import static java.lang.String.format;
import static java.util.Objects.requireNonNull;

public class TestingOracleServer
        implements AutoCloseable
{
    private static final Logger log = Logger.get(TestingOracleServer.class);

    private static final RetryPolicy<Object> CONTAINER_RETRY_POLICY = RetryPolicy.builder()
            .withBackoff(1, 5, ChronoUnit.SECONDS)
            .withMaxAttempts(5)
            .onRetry(event -> log.warn(
                    "Container initialization failed on attempt %s, will retry. Exception: %s",
                    event.getAttemptCount(),
                    event.getLastException().getMessage()))
            .build();

    private static final String TEST_TABLESPACE = "trino_test";

    public static final String TEST_USER = "trino_test";
    public static final String TEST_SCHEMA = TEST_USER; // schema and user is the same thing in Oracle
    public static final String TEST_PASS = "trino_test_password";

    private static final int MAX_POOLED_CONNECTIONS = 8;

    private static final Object SHARED_CONTAINER_LOCK = new Object();
    private static OracleContainer sharedContainer;
    private static Closeable sharedContainerCleanup = () -> {};
    private static boolean sharedContainerClosed;

    private final OracleContainer container;
    private final String user;
    private final String password;
    private final ConnectionFactory defaultConnectionFactory;
    private final Queue<Connection> pooledConnections = new ArrayBlockingQueue<>(MAX_POOLED_CONNECTIONS);
    private final Closeable cleanup;
    private volatile boolean closed;

    public TestingOracleServer()
    {
        StartedContainer started = Failsafe.with(CONTAINER_RETRY_POLICY).get(TestingOracleServer::createContainer);
        this.container = started.container();
        this.cleanup = started.cleanup();
        this.user = TEST_USER;
        this.password = TEST_PASS;
        this.defaultConnectionFactory = getConnectionFactory(container.getJdbcUrl(), user, password);
    }

    private TestingOracleServer(OracleContainer container, String user, String password)
    {
        this.container = requireNonNull(container, "container is null");
        this.cleanup = () -> {};
        this.user = requireNonNull(user, "user is null");
        this.password = requireNonNull(password, "password is null");
        this.defaultConnectionFactory = getConnectionFactory(container.getJdbcUrl(), user, password);
    }

    public static TestingOracleServer createShared()
    {
        OracleContainer container = getSharedContainer();
        String user = TEST_USER + "_" + randomNameSuffix();
        TestingOracleServer server = new TestingOracleServer(container, user, TEST_PASS);
        try (Connection connection = getConnectionFactory(container.getJdbcUrl(), "system", container.getPassword()).openConnection(SESSION);
                Statement statement = connection.createStatement()) {
            statement.execute(format("CREATE USER %s IDENTIFIED BY %s DEFAULT TABLESPACE %s", user, TEST_PASS, TEST_TABLESPACE));
            statement.execute(format("GRANT UNLIMITED TABLESPACE TO %s", user));
            statement.execute(format("GRANT CREATE SESSION TO %s", user));
            statement.execute(format("GRANT ALL PRIVILEGES TO %s", user));
        }
        catch (SQLException e) {
            throw new RuntimeException(e);
        }
        return server;
    }

    private static OracleContainer getSharedContainer()
    {
        synchronized (SHARED_CONTAINER_LOCK) {
            if (sharedContainer == null) {
                checkState(!sharedContainerClosed, "Shared Oracle container already closed");
                StartedContainer started = Failsafe.with(CONTAINER_RETRY_POLICY).get(TestingOracleServer::createContainer);
                sharedContainer = started.container();
                sharedContainerCleanup = started.cleanup();
                Runtime.getRuntime().addShutdownHook(new Thread(TestingOracleServer::disposeSharedContainer));
                ReportLeakedContainers.ignoreContainerId(sharedContainer.getContainerId());
            }
            return sharedContainer;
        }
    }

    private static void disposeSharedContainer()
    {
        synchronized (SHARED_CONTAINER_LOCK) {
            sharedContainerClosed = true;
            if (sharedContainer != null) {
                try {
                    sharedContainerCleanup.close();
                }
                catch (IOException e) {
                    log.warn(e, "Failed to stop shared Oracle container");
                }
                sharedContainer = null;
                sharedContainerCleanup = () -> {};
            }
        }
    }

    private static StartedContainer createContainer()
    {
        OracleContainer container = new OracleContainer("gvenzl/oracle-free:23.9-slim")
                .withCopyFileToContainer(MountableFile.forClasspathResource("init.sql"), "/container-entrypoint-initdb.d/01-init.sql")
                .withCopyFileToContainer(MountableFile.forClasspathResource("restart.sh"), "/container-entrypoint-initdb.d/02-restart.sh")
                // mode must be set explicitly: the temporary file is created with owner-only permissions,
                // and the container entrypoint runs the init scripts as the unprivileged "oracle" user
                .withCopyFileToContainer(MountableFile.forHostPath(createConfigureScript(), 0644), "/container-entrypoint-initdb.d/03-create-users.sql")
                .waitingFor(Wait.forLogMessage(".*DATABASE IS READY TO USE!.*\\s", 1).withStartupTimeout(Duration.ofMinutes(2)))
                .withStartupTimeoutSeconds(180);
        try {
            Closeable cleanup = startOrReuse(container);
            return new StartedContainer(container, cleanup);
        }
        catch (Throwable e) {
            try (container) {
                throw e;
            }
        }
    }

    private static Path createConfigureScript()
    {
        try {
            Path tempFile = Files.createTempFile("init-", ".sql");

            Files.writeString(tempFile, String.join(
                    "\n",
                    format("ALTER SESSION SET CONTAINER=FREEPDB1;"),
                    format("CREATE TABLESPACE %s DATAFILE 'test_db.dat' SIZE 100M ONLINE;", TEST_TABLESPACE),
                    format("CREATE USER %s IDENTIFIED BY %s DEFAULT TABLESPACE %s;", TEST_USER, TEST_PASS, TEST_TABLESPACE),
                    format("GRANT UNLIMITED TABLESPACE TO %s;", TEST_USER),
                    format("GRANT CREATE SESSION TO %s;", TEST_USER),
                    format("GRANT ALL PRIVILEGES TO %s;", TEST_USER)));

            return tempFile;
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    public String getJdbcUrl()
    {
        return container.getJdbcUrl();
    }

    public String getUser()
    {
        return user;
    }

    public String getPassword()
    {
        return password;
    }

    public String getSchema()
    {
        return user;
    }

    public void execute(String sql)
    {
        Connection connection = pooledConnections.poll();
        boolean fromPool = connection != null;
        try {
            if (connection == null) {
                connection = defaultConnectionFactory.openConnection(SESSION);
            }
            try (Statement statement = connection.createStatement()) {
                statement.execute(sql);
            }
            returnConnection(connection);
        }
        catch (SQLException e) {
            closeQuietly(connection);
            if (fromPool && e instanceof SQLRecoverableException) {
                execute(sql, user, password);
                return;
            }
            throw new RuntimeException(e);
        }
    }

    public void gatherStatisticsInOracle(String tableName)
    {
        execute(format("CALL DBMS_STATS.GATHER_TABLE_STATS('%s', '%s')", TEST_USER, tableName));
    }

    public void execute(String sql, String user, String password)
    {
        try (Connection connection = getConnectionFactory(getJdbcUrl(), user, password).openConnection(SESSION);
                Statement statement = connection.createStatement()) {
            statement.execute(sql);
        }
        catch (SQLException e) {
            throw new RuntimeException(e);
        }
    }

    private void returnConnection(Connection connection)
    {
        if (closed || !pooledConnections.offer(connection)) {
            closeQuietly(connection);
            return;
        }
        if (closed) {
            drainPooledConnections();
        }
    }

    private void drainPooledConnections()
    {
        Connection connection;
        while ((connection = pooledConnections.poll()) != null) {
            closeQuietly(connection);
        }
    }

    private static void closeQuietly(Connection connection)
    {
        if (connection != null) {
            try {
                connection.close();
            }
            catch (SQLException ignored) {
            }
        }
    }

    private static ConnectionFactory getConnectionFactory(String connectionUrl, String username, String password)
    {
        StatisticsAwareConnectionFactory connectionFactory = new StatisticsAwareConnectionFactory(
                DriverConnectionFactory.builder(new OracleDriver(), connectionUrl, StaticCredentialProvider.of(username, password)).build());
        return new RetryingConnectionFactory(connectionFactory, RetryPolicy.ofDefaults());
    }

    @Override
    public void close()
    {
        closed = true;
        drainPooledConnections();
        try {
            cleanup.close();
        }
        catch (IOException ioe) {
            throw new UncheckedIOException(ioe);
        }
    }

    private record StartedContainer(OracleContainer container, Closeable cleanup) {}
}
