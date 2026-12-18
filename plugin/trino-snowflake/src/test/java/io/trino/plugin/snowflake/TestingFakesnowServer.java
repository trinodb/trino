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
package io.trino.plugin.snowflake;

import com.google.common.collect.ImmutableMap;
import org.intellij.lang.annotations.Language;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.utility.DockerImageName;

import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Map;
import java.util.Properties;

import static io.trino.plugin.snowflake.SnowflakeClientModule.setOutputProperties;
import static io.trino.plugin.snowflake.SnowflakeQueryRunner.TPCH_SCHEMA;
import static io.trino.testing.containers.TestContainers.startOrReuse;

public final class TestingFakesnowServer
        implements AutoCloseable
{
    public static final String FAKESNOW_IMAGE = "ghcr.io/tekumara/fakesnow:0.14.1";
    private static final int FAKESNOW_PORT = 64616;

    private static final String USER = "test";
    private static final String PASSWORD = "test";
    private static final String DATABASE = "testdb";
    private static final String WAREHOUSE = "testwh";
    private static final String ROLE = "SYSADMIN";

    private final GenericContainer<?> container;
    private final Closeable cleanup;

    public TestingFakesnowServer()
    {
        container = new GenericContainer<>(DockerImageName.parse(FAKESNOW_IMAGE))
                .withExposedPorts(FAKESNOW_PORT)
                .waitingFor(Wait.forLogMessage(".*Application startup complete.*", 1));
        cleanup = startOrReuse(container);

        execute("CREATE DATABASE IF NOT EXISTS " + DATABASE);
        execute("CREATE SCHEMA IF NOT EXISTS " + DATABASE + "." + TPCH_SCHEMA);
    }

    public String getJdbcUrl()
    {
        // Snowflake JDBC rejects bare "localhost" because it extracts account identifiers from dotted hostnames.
        String host = container.getHost();
        if (host.equals("localhost")) {
            host = "127.0.0.1";
        }
        return "jdbc:snowflake://%s:%d/?ssl=off&account=fakesnow&maxHttpRetries=1"
                .formatted(host, container.getMappedPort(FAKESNOW_PORT));
    }

    public Map<String, String> connectorProperties()
    {
        return ImmutableMap.<String, String>builder()
                .put("connection-url", getJdbcUrl())
                .put("connection-user", USER)
                .put("connection-password", PASSWORD)
                .put("snowflake.database", DATABASE)
                .put("snowflake.warehouse", WAREHOUSE)
                .put("snowflake.role", ROLE)
                .buildOrThrow();
    }

    public void execute(@Language("SQL") String sql)
    {
        Properties properties = new Properties();
        properties.setProperty("user", USER);
        properties.setProperty("password", PASSWORD);
        properties.setProperty("db", DATABASE);
        properties.setProperty("schema", TPCH_SCHEMA);
        properties.setProperty("warehouse", WAREHOUSE);
        properties.setProperty("role", ROLE);
        setOutputProperties(properties);

        try (Connection connection = DriverManager.getConnection(getJdbcUrl(), properties);
                Statement statement = connection.createStatement()) {
            statement.execute(sql);
        }
        catch (SQLException e) {
            throw new RuntimeException(e);
        }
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
}
