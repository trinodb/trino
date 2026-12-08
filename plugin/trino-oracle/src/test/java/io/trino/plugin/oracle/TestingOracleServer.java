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
import java.sql.Statement;
import java.time.Duration;
import java.time.temporal.ChronoUnit;

import static io.trino.testing.TestingConnectorSession.SESSION;
import static io.trino.testing.containers.TestContainers.startOrReuse;
import static java.lang.String.format;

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

    private OracleContainer container;

    private Closeable cleanup = () -> {};

    public TestingOracleServer()
    {
        Failsafe.with(CONTAINER_RETRY_POLICY).run(this::createContainer);
    }

    private void createContainer()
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
            this.cleanup = startOrReuse(container);
            this.container = container;
        }
        catch (Throwable e) {
            try (container) {
                throw e;
            }
        }
    }

    private Path createConfigureScript()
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

    public void execute(String sql)
    {
        execute(sql, TEST_USER, TEST_PASS);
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

    private ConnectionFactory getConnectionFactory(String connectionUrl, String username, String password)
    {
        StatisticsAwareConnectionFactory connectionFactory = new StatisticsAwareConnectionFactory(
                DriverConnectionFactory.builder(new OracleDriver(), connectionUrl, StaticCredentialProvider.of(username, password)).build());
        return new RetryingConnectionFactory(connectionFactory, RetryPolicy.ofDefaults());
    }

    @Override
    public void close()
    {
        try {
            cleanup.close();
        }
        catch (IOException ioe) {
            throw new UncheckedIOException(ioe);
        }
    }
}
