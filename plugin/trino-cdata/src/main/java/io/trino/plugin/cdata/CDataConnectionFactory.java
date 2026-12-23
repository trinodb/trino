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
package io.trino.plugin.cdata;

import io.trino.plugin.jdbc.ConnectionFactory;
import io.trino.spi.connector.ConnectorSession;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.function.Supplier;

import static java.util.Objects.requireNonNull;

/// Keeps secret connection property values out of errors raised while connecting.
///
/// Authentication failures surface here, and drivers may echo connection properties in
/// their messages. Those messages end up in query failures and server logs.
public class CDataConnectionFactory
        implements ConnectionFactory
{
    private static final String REDACTED = "***";

    private final ConnectionFactory delegate;
    private final Supplier<List<String>> secrets;

    public CDataConnectionFactory(ConnectionFactory delegate, Supplier<List<String>> secrets)
    {
        this.delegate = requireNonNull(delegate, "delegate is null");
        this.secrets = requireNonNull(secrets, "secrets is null");
    }

    @Override
    public Connection openConnection(ConnectorSession session)
            throws SQLException
    {
        try {
            return delegate.openConnection(session);
        }
        catch (SQLException e) {
            throw redact(e);
        }
    }

    @Override
    public void close()
            throws SQLException
    {
        delegate.close();
    }

    private SQLException redact(SQLException exception)
    {
        if (!containsSecret(exception)) {
            return exception;
        }
        // The cause chain is dropped, since any element of it may carry the secret.
        // The exception type is kept, because retries are decided on it.
        SQLException redacted;
        try {
            redacted = exception.getClass()
                    .getConstructor(String.class, String.class, int.class)
                    .newInstance(redact(exception.getMessage()), exception.getSQLState(), exception.getErrorCode());
        }
        catch (ReflectiveOperationException _) {
            redacted = new SQLException(redact(exception.getMessage()), exception.getSQLState(), exception.getErrorCode());
        }
        redacted.setStackTrace(exception.getStackTrace());
        return redacted;
    }

    private boolean containsSecret(Throwable throwable)
    {
        for (Throwable current = throwable; current != null; current = current.getCause()) {
            String message = current.getMessage();
            if (message != null && secrets.get().stream().anyMatch(message::contains)) {
                return true;
            }
            if (current.getCause() == current) {
                break;
            }
        }
        return false;
    }

    private String redact(String message)
    {
        if (message == null) {
            return null;
        }
        for (String secret : secrets.get()) {
            message = message.replace(secret, REDACTED);
        }
        return message;
    }
}
