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
package io.trino.tests.product.deltalake;

import com.google.common.base.Throwables;
import dev.failsafe.Failsafe;
import dev.failsafe.FailsafeException;
import dev.failsafe.RetryPolicy;
import io.airlift.log.Logger;
import io.trino.testing.containers.TrinoProductTestContainer;
import io.trino.testing.containers.environment.ProductTestEnvironment;
import io.trino.testing.containers.environment.QueryResult;
import org.intellij.lang.annotations.Language;
import org.testcontainers.containers.Network;
import org.testcontainers.trino.TrinoContainer;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.AwsSessionCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.glue.GlueClient;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Pattern;

import static com.google.common.base.Preconditions.checkState;
import static io.trino.testing.SystemEnvironmentUtils.requireEnv;
import static io.trino.tests.product.deltalake.DeltaLakeDatabricksUtilsJunit.DATABRICKS_COMMUNICATION_FAILURE_MATCH;
import static java.time.temporal.ChronoUnit.SECONDS;
import static java.util.Map.entry;
import static java.util.Objects.requireNonNull;

/**
 * JUnit product-test environment for external Databricks + Glue + S3 Delta Lake lanes.
 */
public class DeltaLakeDatabricksEnvironment
        extends ProductTestEnvironment
{
    private static final Logger log = Logger.get(DeltaLakeDatabricksEnvironment.class);

    private static final Pattern DATABRICKS_COMMUNICATION_FAILURE = Pattern.compile(DATABRICKS_COMMUNICATION_FAILURE_MATCH);
    // Failures known to reject a statement before execution because the pooled session or cluster is already gone
    private static final Pattern STALE_DATABRICKS_SESSION = Pattern.compile(
            "Invalid SessionHandle" +
                    "|Session is closed" +
                    "|The current cluster state is Terminated",
            Pattern.CASE_INSENSITIVE);

    // Opening a session is safe to repeat, and outages of the Databricks cluster last up to a few minutes
    private static final RetryPolicy<Connection> OPEN_CONNECTION_RETRY_POLICY = RetryPolicy.<Connection>builder()
            .handleIf(DeltaLakeDatabricksEnvironment::isCommunicationFailure)
            .withBackoff(1, 30, SECONDS)
            .withMaxRetries(-1)
            .withMaxDuration(Duration.ofMinutes(3))
            .onRetry(event -> log.warn(event.getLastException(), "Failed to connect to Databricks on attempt %d, will retry", event.getAttemptCount()))
            .build();

    private record PooledConnection(Connection connection, boolean reused) {}

    static {
        try {
            Class.forName("com.databricks.client.jdbc.Driver");
        }
        catch (ClassNotFoundException e) {
            throw new RuntimeException("Failed to load Databricks JDBC driver", e);
        }
    }

    private final Object databricksConnectionLock = new Object();
    private final Deque<Connection> idleDatabricksConnections = new ArrayDeque<>();
    private final Set<Connection> openDatabricksConnections = Collections.newSetFromMap(new IdentityHashMap<>());
    private boolean closed;

    private Network network;
    private TrinoContainer trino;

    @Override
    public void start()
    {
        if (trino != null && trino.isRunning()) {
            return;
        }

        synchronized (databricksConnectionLock) {
            closed = false;
        }

        String awsRegion = requireEnv("AWS_REGION");
        String awsAccessKeyId = requireEnv("TRINO_AWS_ACCESS_KEY_ID");
        String awsSecretAccessKey = requireEnv("TRINO_AWS_SECRET_ACCESS_KEY");
        Optional<String> awsSessionToken = Optional.ofNullable(System.getenv("TRINO_AWS_SESSION_TOKEN"));

        network = Network.newNetwork();

        trino = TrinoProductTestContainer.builder()
                .withNetwork(network)
                .withCatalog("hive", Map.ofEntries(
                        entry("connector.name", "hive"),
                        entry("hive.metastore", "glue"),
                        entry("hive.metastore.glue.region", "${ENV:AWS_REGION}"),
                        entry("fs.hadoop.enabled", "false"),
                        entry("fs.native-s3.enabled", "true"),
                        entry("s3.canned-acl", "BUCKET_OWNER_FULL_CONTROL"),
                        entry("hive.non-managed-table-writes-enabled", "true"),
                        entry("hive.hive-views.enabled", "true"),
                        entry("hive.delta-lake-catalog-name", "delta"),
                        entry("hive.parquet.time-zone", "UTC"),
                        entry("hive.rcfile.time-zone", "UTC")))
                .withCatalog("delta", Map.of(
                        "connector.name", "delta_lake",
                        "hive.metastore", "glue",
                        "hive.metastore.glue.region", "${ENV:AWS_REGION}",
                        "fs.hadoop.enabled", "false",
                        "fs.native-s3.enabled", "true",
                        "s3.canned-acl", "BUCKET_OWNER_FULL_CONTROL",
                        "delta.enable-non-concurrent-writes", "true",
                        "delta.hive-catalog-name", "hive"))
                .withCatalog("tpch", Map.of("connector.name", "tpch"))
                .build();

        trino.withEnv("AWS_REGION", awsRegion);
        trino.withEnv("AWS_ACCESS_KEY_ID", awsAccessKeyId);
        trino.withEnv("AWS_SECRET_ACCESS_KEY", awsSecretAccessKey);
        awsSessionToken.ifPresent(token -> trino.withEnv("AWS_SESSION_TOKEN", token));
        TrinoProductTestContainer.startAndWait(trino);
    }

    protected String databricksJdbcUrl()
    {
        return requireEnv("DATABRICKS_154_JDBC_URL");
    }

    protected final String databricksLogin()
    {
        return Optional.ofNullable(System.getenv("DATABRICKS_LOGIN"))
                .filter(login -> !login.isBlank())
                .orElse("token");
    }

    protected final String databricksToken()
    {
        return requireEnv("DATABRICKS_TOKEN");
    }

    public final String getBucketName()
    {
        return requireEnv("S3_BUCKET");
    }

    public QueryResult executeTrinoSql(@Language("SQL") String sql)
    {
        try (Connection connection = createTrinoConnection()) {
            return executeStatement(connection, sql);
        }
        catch (SQLException e) {
            throw new RuntimeException("Failed to execute Trino query: " + sql + " (" + e.getMessage() + ")", e);
        }
    }

    public QueryResult executeDatabricksSql(@Language("SQL") String sql)
    {
        try {
            return executeDatabricksStatement(sql);
        }
        catch (SQLException e) {
            throw new RuntimeException("Failed to execute Databricks query: " + sql + " (" + e.getMessage() + ")", e);
        }
    }

    public GlueClient createGlueClient()
    {
        return GlueClient.builder()
                .region(Region.of(requireEnv("AWS_REGION")))
                .credentialsProvider(glueCredentialsProvider())
                .build();
    }

    @Override
    public Connection createTrinoConnection()
            throws SQLException
    {
        return TrinoProductTestContainer.createConnection(trino);
    }

    @Override
    public Connection createTrinoConnection(String user)
            throws SQLException
    {
        return TrinoProductTestContainer.createConnection(trino, user);
    }

    public Connection createDatabricksConnection()
            throws SQLException
    {
        String jdbcUrl = appendJdbcOption(databricksJdbcUrl(), "SocketTimeout=120");
        try {
            return Failsafe.with(OPEN_CONNECTION_RETRY_POLICY)
                    .get(() -> DriverManager.getConnection(jdbcUrl, databricksLogin(), databricksToken()));
        }
        catch (FailsafeException e) {
            if (e.getCause() instanceof SQLException sqlException) {
                throw sqlException;
            }
            throw e;
        }
    }

    private static boolean isCommunicationFailure(Throwable throwable)
    {
        return Throwables.getCausalChain(throwable).stream()
                .map(Throwable::getMessage)
                .anyMatch(message -> message != null && DATABRICKS_COMMUNICATION_FAILURE.matcher(message).find());
    }

    @Override
    public String getTrinoJdbcUrl()
    {
        return trino != null ? trino.getJdbcUrl() : null;
    }

    @Override
    public boolean isRunning()
    {
        return trino != null && trino.isRunning();
    }

    @Override
    protected void doClose()
    {
        List<Connection> connectionsToClose;
        synchronized (databricksConnectionLock) {
            closed = true;
            connectionsToClose = List.copyOf(openDatabricksConnections);
            openDatabricksConnections.clear();
            idleDatabricksConnections.clear();
        }
        for (Connection connection : connectionsToClose) {
            closeQuietly(connection);
        }

        if (trino != null) {
            trino.close();
            trino = null;
        }
        if (network != null) {
            network.close();
            network = null;
        }
    }

    private QueryResult executeDatabricksStatement(String sql)
            throws SQLException
    {
        PooledConnection pooled = borrowDatabricksConnection();
        Statement statement = null;
        boolean executed = false;
        try {
            statement = pooled.connection().createStatement();
            boolean hasResultSet = statement.execute(sql);
            executed = true;
            QueryResult result = readStatementResult(statement, hasResultSet);
            Statement toClose = statement;
            statement = null;
            toClose.close();
            releaseDatabricksConnection(pooled.connection(), true);
            return result;
        }
        catch (SQLException e) {
            closeQuietly(statement);
            releaseDatabricksConnection(pooled.connection(), false);
            if (pooled.reused() && !executed && isPreExecutionStaleSessionFailure(e)) {
                log.warn(e, "Retrying Databricks operation on a fresh connection after stale session failure");
                Connection fresh = openTrackedDatabricksConnection();
                try {
                    QueryResult result = executeStatement(fresh, sql);
                    releaseDatabricksConnection(fresh, true);
                    return result;
                }
                catch (Throwable retryFailure) {
                    releaseDatabricksConnection(fresh, false);
                    throw retryFailure;
                }
            }
            throw e;
        }
        catch (Throwable t) {
            closeQuietly(statement);
            releaseDatabricksConnection(pooled.connection(), false);
            throw t;
        }
    }

    private PooledConnection borrowDatabricksConnection()
            throws SQLException
    {
        List<Connection> discarded = new ArrayList<>();
        PooledConnection borrowed = null;
        synchronized (databricksConnectionLock) {
            checkState(!closed, "Environment is closed");
            while (!idleDatabricksConnections.isEmpty()) {
                Connection connection = idleDatabricksConnections.pollLast();
                if (!isClosedQuietly(connection)) {
                    borrowed = new PooledConnection(connection, true);
                    break;
                }
                openDatabricksConnections.remove(connection);
                discarded.add(connection);
            }
        }
        for (Connection connection : discarded) {
            closeQuietly(connection);
        }
        if (borrowed != null) {
            return borrowed;
        }
        return new PooledConnection(openTrackedDatabricksConnection(), false);
    }

    private Connection openTrackedDatabricksConnection()
            throws SQLException
    {
        Connection connection = createDatabricksConnection();
        boolean closeConnection = false;
        synchronized (databricksConnectionLock) {
            if (closed) {
                closeConnection = true;
            }
            else {
                openDatabricksConnections.add(connection);
            }
        }
        if (closeConnection) {
            closeQuietly(connection);
            throw new IllegalStateException("Environment is closed");
        }
        return connection;
    }

    private void releaseDatabricksConnection(Connection connection, boolean healthy)
    {
        boolean closeConnection = !healthy || isClosedQuietly(connection);
        synchronized (databricksConnectionLock) {
            if (!closeConnection && !closed) {
                idleDatabricksConnections.addLast(connection);
                return;
            }
            openDatabricksConnections.remove(connection);
        }
        closeQuietly(connection);
    }

    private static boolean isPreExecutionStaleSessionFailure(Throwable throwable)
    {
        for (Throwable cause : Throwables.getCausalChain(throwable)) {
            String message = cause.getMessage();
            if (message != null && STALE_DATABRICKS_SESSION.matcher(message).find()) {
                return true;
            }
        }
        return false;
    }

    private static boolean isClosedQuietly(Connection connection)
    {
        try {
            return connection.isClosed();
        }
        catch (SQLException e) {
            log.debug(e, "Failed to check if Databricks connection is closed");
            return true;
        }
    }

    private static void closeQuietly(AutoCloseable closeable)
    {
        if (closeable == null) {
            return;
        }
        try {
            closeable.close();
        }
        catch (Exception e) {
            log.debug(e, "Failed to close Databricks JDBC resource");
        }
    }

    private static QueryResult executeStatement(Connection connection, String sql)
            throws SQLException
    {
        try (Statement statement = connection.createStatement()) {
            boolean hasResultSet = statement.execute(sql);
            return readStatementResult(statement, hasResultSet);
        }
    }

    private static QueryResult readStatementResult(Statement statement, boolean hasResultSet)
            throws SQLException
    {
        if (hasResultSet) {
            try (ResultSet resultSet = statement.getResultSet()) {
                return QueryResult.forResultSet(resultSet);
            }
        }

        int updateCount = statement.getUpdateCount();
        if (updateCount < 0) {
            updateCount = 0;
        }
        return QueryResult.forRows(List.of(List.of(updateCount)));
    }

    protected static String appendJdbcOption(String jdbcUrl, String option)
    {
        requireNonNull(jdbcUrl, "jdbcUrl is null");
        requireNonNull(option, "option is null");

        int separator = option.indexOf('=');
        if (separator < 0) {
            throw new IllegalArgumentException("JDBC option must be key=value: " + option);
        }

        String key = option.substring(0, separator) + "=";
        if (jdbcUrl.contains(key)) {
            return jdbcUrl;
        }

        if (jdbcUrl.endsWith(";")) {
            return jdbcUrl + option;
        }
        return jdbcUrl + ";" + option;
    }

    private static AwsCredentialsProvider glueCredentialsProvider()
    {
        String accessKey = requireEnv("TRINO_AWS_ACCESS_KEY_ID");
        String secretKey = requireEnv("TRINO_AWS_SECRET_ACCESS_KEY");
        Optional<String> sessionToken = Optional.ofNullable(System.getenv("TRINO_AWS_SESSION_TOKEN"))
                .filter(token -> !token.isBlank());
        if (sessionToken.isPresent()) {
            return StaticCredentialsProvider.create(AwsSessionCredentials.create(accessKey, secretKey, sessionToken.orElseThrow()));
        }
        return StaticCredentialsProvider.create(AwsBasicCredentials.create(accessKey, secretKey));
    }
}
