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
package io.trino.tests.product.hive;

import io.trino.testing.containers.HadoopContainer;
import io.trino.testing.containers.HdfsClient;
import io.trino.testing.containers.TrinoProductTestContainer;
import io.trino.testing.containers.environment.ProductTestEnvironment;
import io.trino.testing.containers.environment.QueryResult;
import org.intellij.lang.annotations.Language;
import org.testcontainers.containers.Network;
import org.testcontainers.trino.TrinoContainer;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import java.util.Map;

import static io.trino.tests.product.hive.HiveCatalogPropertiesBuilder.hiveCatalog;

/**
 * Hive product test environment with impersonation enabled.
 * <p>
 * This environment configures two Hive catalogs:
 * <ul>
 *   <li>{@code hive} with both HDFS and Hive Metastore thrift impersonation enabled</li>
 *   <li>{@code hive_hdfs_only} with HDFS impersonation enabled and HMS impersonation disabled</li>
 * </ul>
 * <p>
 * This enables testing of Trino's ability to impersonate the end user
 * when accessing HDFS and the Hive Metastore.
 */
public class HiveImpersonationEnvironment
        extends ProductTestEnvironment
{
    static {
        // Ensure the Hive JDBC driver is loaded for HiveServer2 connections
        try {
            Class.forName("org.apache.hive.jdbc.HiveDriver");
        }
        catch (ClassNotFoundException e) {
            throw new RuntimeException("Failed to load Hive JDBC driver. " +
                    "Ensure hive-apache-jdbc dependency is on the classpath.", e);
        }
    }

    private Network network;
    private HadoopContainer hadoop;
    private TrinoContainer trino;

    @Override
    public void start()
    {
        if (trino != null && trino.isRunning()) {
            return; // Already started
        }

        network = Network.newNetwork();

        // Start Hadoop (provides HDFS, Hive Metastore, and HiveServer2)
        hadoop = new HadoopContainer()
                .withNetwork(network)
                .withNetworkAliases(HadoopContainer.HOST_NAME)
                .withTrinoProxyUser();
        hadoop.start();

        // Start Trino with Hive connectors for HDFS+HMS and HDFS-only impersonation
        trino = TrinoProductTestContainer.builder()
                .withNetwork(network)
                .withHdfsConfiguration(hadoop.getHdfsClientSiteXml())
                .withCatalog("hive", hiveCatalog(HiveCatalogPropertiesBuilder.hadoopMetastoreUri())
                        .withHadoopFileSystem()
                        .withCommonProperties()
                        .withPartitionProcedures()
                        .put("hive.hdfs.impersonation.enabled", "true")
                        .put("hive.metastore.thrift.impersonation.enabled", "true")
                        .put("hive.fs.new-directory-permissions", "0700")
                        .put("hive.non-managed-table-writes-enabled", "true")
                        .build())
                .withCatalog("hive_hdfs_only", hiveCatalog(HiveCatalogPropertiesBuilder.hadoopMetastoreUri())
                        .withHadoopFileSystem()
                        .withCommonProperties()
                        .withPartitionProcedures()
                        .put("hive.hdfs.impersonation.enabled", "true")
                        .put("hive.non-managed-table-writes-enabled", "true")
                        .build())
                .withCatalog("tpch", Map.of("connector.name", "tpch"))
                .build();
        TrinoProductTestContainer.startAndWait(trino);
    }

    public List<String> impersonationCatalogs()
    {
        return List.of("hive", "hive_hdfs_only");
    }

    // Hive JDBC methods (connects to HiveServer2 in Hadoop container)

    /**
     * Creates a JDBC connection to HiveServer2 in the Hadoop container.
     */
    public Connection createHiveConnection()
            throws SQLException
    {
        String jdbcUrl = "jdbc:hive2://" + hadoop.getHost() + ":" + hadoop.getMappedPort(HadoopContainer.HIVESERVER2_PORT) + "/default";
        return DriverManager.getConnection(jdbcUrl, "hive", "");
    }

    /**
     * Executes a SQL query against Hive and returns the result.
     *
     * @param sql the SQL query to execute
     * @return the query result
     */
    public QueryResult executeHive(@Language("SQL") String sql)
    {
        try (Connection conn = createHiveConnection();
                Statement stmt = conn.createStatement();
                ResultSet rs = stmt.executeQuery(sql)) {
            return QueryResult.forResultSet(rs);
        }
        catch (SQLException e) {
            throw new RuntimeException("Failed to execute Hive query: " + sql, e);
        }
    }

    /**
     * Executes a DDL or DML statement against Hive.
     *
     * @param sql the SQL statement to execute
     * @return the number of affected rows, or 0 for DDL statements
     */
    public int executeHiveUpdate(@Language("SQL") String sql)
    {
        try (Connection conn = createHiveConnection();
                Statement stmt = conn.createStatement()) {
            return stmt.executeUpdate(sql);
        }
        catch (SQLException e) {
            throw new RuntimeException("Failed to execute Hive update: " + sql, e);
        }
    }

    // HDFS access

    public HdfsClient createHdfsClient(String username)
    {
        return hadoop.createHdfsClient(username);
    }

    /**
     * Returns the default Hive warehouse location in HDFS.
     */
    public String getWarehouseDirectory()
    {
        return hadoop.getWarehouseDirectory();
    }

    // Standard ProductTestEnvironment methods

    @Override
    public Connection createTrinoConnection()
            throws SQLException
    {
        return TrinoProductTestContainer.createConnection(trino);
    }

    /**
     * Creates a Trino JDBC connection with the specified user.
     *
     * @param jdbcUser the user to connect as
     * @return a new JDBC connection
     */
    @Override
    public Connection createTrinoConnection(String jdbcUser)
            throws SQLException
    {
        Connection connection = TrinoProductTestContainer.createConnection(trino, jdbcUser);
        connection.setCatalog("hive");
        connection.setSchema("default");
        return connection;
    }

    /**
     * Executes a SQL query against Trino as the specified user and returns the result.
     *
     * @param user the user to execute as
     * @param sql the SQL query to execute
     * @return the query result
     */
    public QueryResult executeTrinoAs(String user, String sql)
    {
        try (Connection conn = createTrinoConnection(user);
                Statement stmt = conn.createStatement();
                ResultSet rs = stmt.executeQuery(sql)) {
            return QueryResult.forResultSet(rs);
        }
        catch (SQLException e) {
            throw new RuntimeException("Failed to execute Trino query as " + user + ": " + sql, e);
        }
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
        if (trino != null) {
            trino.close();
            trino = null;
        }
        if (hadoop != null) {
            hadoop.close();
            hadoop = null;
        }
        if (network != null) {
            network.close();
            network = null;
        }
    }
}
