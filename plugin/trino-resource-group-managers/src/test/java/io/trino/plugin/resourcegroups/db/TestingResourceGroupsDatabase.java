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
package io.trino.plugin.resourcegroups.db;

import com.google.common.collect.ImmutableMap;
import org.jdbi.v3.core.Jdbi;
import org.jdbi.v3.sqlobject.SqlObjectPlugin;
import org.testcontainers.mysql.MySQLContainer;
import org.testcontainers.oracle.OracleContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static com.google.common.base.Preconditions.checkState;
import static java.lang.String.format;
import static java.util.Objects.requireNonNull;
import static org.testcontainers.mysql.MySQLContainer.MYSQL_PORT;
import static org.testcontainers.postgresql.PostgreSQLContainer.POSTGRESQL_PORT;

public final class TestingResourceGroupsDatabase
{
    public enum DatabaseType
    {
        MYSQL,
        ORACLE,
        POSTGRESQL,
    }

    private static final AtomicInteger DATABASE_COUNTER = new AtomicInteger();
    private static final String ORACLE_MIGRATION_ONLY = "Oracle is supported only by the migration tests";

    private final DatabaseType databaseType;
    private final String jdbcUrl;
    private final String user;
    private final String password;
    private final String containerId;

    private TestingResourceGroupsDatabase(DatabaseType databaseType, String jdbcUrl, String user, String password, String containerId)
    {
        this.databaseType = requireNonNull(databaseType, "databaseType is null");
        this.jdbcUrl = requireNonNull(jdbcUrl, "jdbcUrl is null");
        this.user = requireNonNull(user, "user is null");
        this.password = requireNonNull(password, "password is null");
        this.containerId = requireNonNull(containerId, "containerId is null");
    }

    public static TestingResourceGroupsDatabase create(DatabaseType databaseType)
    {
        // Avoid underscores, which are wildcards in MySQL database grants.
        String name = "resourcegroupstest" + DATABASE_COUNTER.incrementAndGet();
        return switch (databaseType) {
            case POSTGRESQL -> Postgresql.create(name);
            case MYSQL -> Mysql.create(name);
            case ORACLE -> Oracle.create(name);
        };
    }

    boolean isUniqueViolation(SQLException exception)
    {
        return switch (databaseType) {
            case POSTGRESQL -> "23505".equals(exception.getSQLState());
            case MYSQL -> exception.getErrorCode() == 1062;
            case ORACLE -> throw new IllegalStateException(ORACLE_MIGRATION_ONLY);
        };
    }

    boolean isCheckViolation(SQLException exception)
    {
        return switch (databaseType) {
            case POSTGRESQL -> "23514".equals(exception.getSQLState());
            case MYSQL -> exception.getErrorCode() == 3819;
            case ORACLE -> throw new IllegalStateException(ORACLE_MIGRATION_ONLY);
        };
    }

    public String getContainerId()
    {
        return containerId;
    }

    public void migrate()
    {
        new FlywayDatabaseMigrator(jdbcUrl, user, password, SupportedDatabase.requireSupported(jdbcUrl).getMigrationLocation()).migrate();
    }

    ResourceGroupsDao createDao()
    {
        checkNotOracle();
        return new DaoProvider(createJdbi()).get();
    }

    public TestingResourceGroupsDao createTestingDao()
    {
        checkNotOracle();
        return createJdbi()
                .installPlugin(new SqlObjectPlugin())
                .onDemand(TestingResourceGroupsDao.class);
    }

    Jdbi createJdbi()
    {
        return Jdbi.create(ClassLoaderAwareConnectionFactory.create(jdbcUrl, user, password));
    }

    public Map<String, String> getConfigurationProperties()
    {
        checkNotOracle();
        return ImmutableMap.<String, String>builder()
                .put("resource-groups.config-db-url", jdbcUrl)
                .put("resource-groups.config-db-user", user)
                .put("resource-groups.config-db-password", password)
                .buildOrThrow();
    }

    private void checkNotOracle()
    {
        checkState(databaseType != DatabaseType.ORACLE, ORACLE_MIGRATION_ONLY);
    }

    private static void execute(String jdbcUrl, String user, String password, String... statements)
    {
        try (Connection connection = ClassLoaderAwareConnectionFactory.create(jdbcUrl, user, password).openConnection();
                Statement statement = connection.createStatement()) {
            for (String sql : statements) {
                statement.execute(sql);
            }
        }
        catch (SQLException e) {
            throw new RuntimeException("Failed to provision test database", e);
        }
    }

    private static final class Postgresql
    {
        private static final PostgreSQLContainer CONTAINER = new PostgreSQLContainer("postgres:18");

        static {
            CONTAINER.start();
        }

        private Postgresql() {}

        public static TestingResourceGroupsDatabase create(String schema)
        {
            String user = CONTAINER.getUsername();
            String password = CONTAINER.getPassword();
            execute(CONTAINER.getJdbcUrl(),
                    user,
                    password,
                    "CREATE SCHEMA " + schema);

            String jdbcUrl = format(
                    "jdbc:postgresql://%s:%s/%s?currentSchema=%s",
                    CONTAINER.getHost(),
                    CONTAINER.getMappedPort(POSTGRESQL_PORT),
                    CONTAINER.getDatabaseName(),
                    schema);
            return new TestingResourceGroupsDatabase(DatabaseType.POSTGRESQL, jdbcUrl, user, password, CONTAINER.getContainerId());
        }
    }

    private static final class Mysql
    {
        private static final MySQLContainer CONTAINER = new MySQLContainer("mysql:8.0.36");

        static {
            CONTAINER.start();
        }

        private Mysql() {}

        public static TestingResourceGroupsDatabase create(String database)
        {
            String user = CONTAINER.getUsername();
            String password = CONTAINER.getPassword();
            execute(CONTAINER.getJdbcUrl(),
                    "root",
                    password,
                    "CREATE DATABASE " + database,
                    format("GRANT ALL PRIVILEGES ON %s.* TO '%s'@'%%'", database, user));

            String jdbcUrl = format(
                    "jdbc:mysql://%s:%s/%s",
                    CONTAINER.getHost(),
                    CONTAINER.getMappedPort(MYSQL_PORT),
                    database);
            return new TestingResourceGroupsDatabase(DatabaseType.MYSQL, jdbcUrl, user, password, CONTAINER.getContainerId());
        }
    }

    private static final class Oracle
    {
        private static final OracleContainer CONTAINER = new OracleContainer("gvenzl/oracle-free:23.9-slim");

        static {
            CONTAINER.start();
        }

        private Oracle() {}

        // Oracle schemas are users, so each database is a new user
        public static TestingResourceGroupsDatabase create(String user)
        {
            String password = CONTAINER.getPassword();
            execute(CONTAINER.getJdbcUrl(),
                    "system",
                    password,
                    format("CREATE USER %s IDENTIFIED BY \"%s\" QUOTA UNLIMITED ON USERS", user, password),
                    "GRANT CREATE SESSION, CREATE TABLE, CREATE SEQUENCE TO " + user);

            return new TestingResourceGroupsDatabase(DatabaseType.ORACLE, CONTAINER.getJdbcUrl(), user, password, CONTAINER.getContainerId());
        }
    }
}
