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
package io.trino.cli;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.Wrapper;
import java.util.Optional;

final class JdbcUtils
{
    private JdbcUtils() {}

    static Connection configureConnection(Connection connection, ConnectionConfigurer configurer)
            throws SQLException
    {
        try {
            configurer.configure(connection);
            return connection;
        }
        catch (SQLException | RuntimeException | Error e) {
            try (connection) {
                throw e;
            }
        }
    }

    static <T> Optional<T> unwrap(Wrapper wrapper, Class<T> type)
    {
        try {
            if (wrapper.isWrapperFor(type)) {
                return Optional.ofNullable(wrapper.unwrap(type));
            }
        }
        catch (SQLException | RuntimeException | AbstractMethodError ignored) {
            // drivers are not required to support unwrapping
        }
        return Optional.empty();
    }

    static <T> T withFallback(SqlSupplier<T> action, SqlSupplier<T> fallback)
            throws SQLException
    {
        try {
            return action.get();
        }
        catch (SQLFeatureNotSupportedException | UnsupportedOperationException | AbstractMethodError e) {
            return fallback.get();
        }
    }

    interface ConnectionConfigurer
    {
        void configure(Connection connection)
                throws SQLException;
    }

    interface SqlSupplier<T>
    {
        T get()
                throws SQLException;
    }
}
