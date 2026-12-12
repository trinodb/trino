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

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import static java.util.Objects.requireNonNull;

/**
 * Holds one lazily-opened JDBC connection per thread so repeated queries within a test
 * can reuse the same connection without blocking concurrent test threads.
 * <p>
 * {@link #closeCurrentThread()} must be invoked from the same thread that acquired the
 * connection (for example in {@code afterEachTest()}); {@link #closeAll()} cleans up any
 * remaining connections during environment shutdown.
 */
public final class ReusableJdbcConnection
{
    @FunctionalInterface
    public interface ConnectionSupplier
    {
        Connection get()
                throws SQLException;
    }

    private final ConnectionSupplier supplier;
    private final ThreadLocal<Connection> current = new ThreadLocal<>();
    private final Set<Connection> openConnections = ConcurrentHashMap.newKeySet();

    public ReusableJdbcConnection(ConnectionSupplier supplier)
    {
        this.supplier = requireNonNull(supplier, "supplier is null");
    }

    public Connection get()
            throws SQLException
    {
        Connection connection = current.get();
        if (connection == null || connection.isClosed()) {
            if (connection != null) {
                openConnections.remove(connection);
            }
            connection = supplier.get();
            current.set(connection);
            openConnections.add(connection);
        }
        return connection;
    }

    public void closeCurrentThread()
            throws SQLException
    {
        Connection connection = current.get();
        if (connection == null) {
            return;
        }
        current.remove();
        openConnections.remove(connection);
        connection.close();
    }

    public void closeAll()
    {
        for (Connection connection : openConnections) {
            try {
                connection.close();
            }
            catch (SQLException _) {
                // ignore during shutdown
            }
        }
        openConnections.clear();
    }
}
