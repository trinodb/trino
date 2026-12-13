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
package io.trino.tests.product.mysql;

import io.trino.testing.containers.TrinoProductTestContainer;
import io.trino.testing.containers.environment.ProductTestEnvironment;
import org.testcontainers.containers.Network;
import org.testcontainers.mysql.MySQLContainer;
import org.testcontainers.trino.TrinoContainer;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Map;

/**
 * MySQL product test environment with Trino configured to connect to MySQL.
 */
public class MySqlEnvironment
        extends ProductTestEnvironment
{
    private Network network;
    private MySQLContainer mysql;
    private TrinoContainer trino;

    @Override
    public void start()
            throws SQLException, InterruptedException
    {
        if (trino != null && trino.isRunning()) {
            return;
        }

        network = Network.newNetwork();

        mysql = new MySQLContainer("mysql:8.0")
                .withNetwork(network)
                .withNetworkAliases("mysql")
                .withDatabaseName("test")
                .withUsername("test")
                .withPassword("test");
        mysql.start();

        trino = TrinoProductTestContainer.builder()
                .withNetwork(network)
                .withCatalog("mysql", Map.of(
                        "connector.name", "mysql",
                        "connection-url", "jdbc:mysql://mysql:3306",
                        "connection-user", "test",
                        "connection-password", "test"))
                .build();
        TrinoProductTestContainer.startAndWait(trino);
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

    @Override
    public String getTrinoJdbcUrl()
    {
        return trino.getJdbcUrl();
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
        if (mysql != null) {
            mysql.close();
            mysql = null;
        }
        if (network != null) {
            network.close();
            network = null;
        }
    }
}
