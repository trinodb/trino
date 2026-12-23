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
package cdata.jdbc.testing;

import com.google.common.collect.ImmutableList;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.Driver;
import java.sql.DriverPropertyInfo;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.List;
import java.util.Properties;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Logger;

/// Stand-in for a CData JDBC driver, backed by an in-memory H2 database.
///
/// It lives in the `cdata.jdbc` namespace like the real drivers, accepts a CData style URL,
/// understands square bracket identifier quoting, and lets tests inject connection failures
/// and observe how connections and statements are used.
public class TestingDriver
        implements Driver
{
    public static final String URL_PREFIX = "jdbc:cdatatesting:";

    private static final Queue<SQLException> CONNECTION_FAILURES = new ConcurrentLinkedQueue<>();
    private static final List<String> PREPARED_SQL = new CopyOnWriteArrayList<>();
    private static final AtomicInteger CONNECTION_ATTEMPTS = new AtomicInteger();
    private static final AtomicInteger OPEN_CONNECTIONS = new AtomicInteger();
    private static final AtomicInteger OPEN_STATEMENTS = new AtomicInteger();
    private static final AtomicInteger RUNNING_QUERIES = new AtomicInteger();
    private static final AtomicInteger CANCELLED_STATEMENTS = new AtomicInteger();
    private static volatile Properties lastConnectionProperties = new Properties();
    private static volatile int lastFetchSize;
    private static volatile int lastQueryTimeout;

    private final Driver delegate = new org.h2.Driver();

    public static void failNextConnections(List<SQLException> failures)
    {
        CONNECTION_FAILURES.addAll(failures);
    }

    public static void reset()
    {
        CONNECTION_FAILURES.clear();
        PREPARED_SQL.clear();
        CONNECTION_ATTEMPTS.set(0);
        CANCELLED_STATEMENTS.set(0);
    }

    public static List<String> preparedSql()
    {
        return ImmutableList.copyOf(PREPARED_SQL);
    }

    public static int connectionAttempts()
    {
        return CONNECTION_ATTEMPTS.get();
    }

    public static int openConnections()
    {
        return OPEN_CONNECTIONS.get();
    }

    public static int openStatements()
    {
        return OPEN_STATEMENTS.get();
    }

    public static int runningQueries()
    {
        return RUNNING_QUERIES.get();
    }

    public static int cancelledStatements()
    {
        return CANCELLED_STATEMENTS.get();
    }

    public static Properties lastConnectionProperties()
    {
        return lastConnectionProperties;
    }

    public static int lastFetchSize()
    {
        return lastFetchSize;
    }

    public static int lastQueryTimeout()
    {
        return lastQueryTimeout;
    }

    /// Used as an H2 function to make a query slow
    public static long slow(long value)
            throws InterruptedException
    {
        Thread.sleep(100);
        return value;
    }

    @Override
    public Connection connect(String url, Properties properties)
            throws SQLException
    {
        if (!acceptsURL(url)) {
            return null;
        }
        CONNECTION_ATTEMPTS.incrementAndGet();
        lastConnectionProperties = (Properties) properties.clone();
        SQLException failure = CONNECTION_FAILURES.poll();
        if (failure != null) {
            throw failure;
        }
        Connection connection = delegate.connect("jdbc:h2:mem:" + url.substring(URL_PREFIX.length()) + ";DB_CLOSE_DELAY=-1", new Properties());
        OPEN_CONNECTIONS.incrementAndGet();
        AtomicBoolean closed = new AtomicBoolean();
        return (Connection) Proxy.newProxyInstance(
                TestingDriver.class.getClassLoader(),
                new Class<?>[] {Connection.class},
                (_, method, arguments) -> {
                    try {
                        switch (method.getName()) {
                            case "close", "abort" -> {
                                if (closed.compareAndSet(false, true)) {
                                    OPEN_CONNECTIONS.decrementAndGet();
                                }
                            }
                            case "prepareStatement" -> {
                                String sql = (String) arguments[0];
                                PREPARED_SQL.add(sql);
                                // H2 does not understand square bracket identifier quoting
                                return track(connection.prepareStatement(sql.replace('[', '"').replace(']', '"')));
                            }
                            default -> {}
                        }
                        return method.invoke(connection, arguments);
                    }
                    catch (InvocationTargetException e) {
                        throw e.getCause();
                    }
                });
    }

    private static PreparedStatement track(PreparedStatement statement)
    {
        OPEN_STATEMENTS.incrementAndGet();
        AtomicBoolean closed = new AtomicBoolean();
        return (PreparedStatement) Proxy.newProxyInstance(
                TestingDriver.class.getClassLoader(),
                new Class<?>[] {PreparedStatement.class},
                (_, method, arguments) -> {
                    try {
                        switch (method.getName()) {
                            case "close" -> {
                                if (closed.compareAndSet(false, true)) {
                                    OPEN_STATEMENTS.decrementAndGet();
                                }
                            }
                            case "cancel" -> CANCELLED_STATEMENTS.incrementAndGet();
                            case "setFetchSize" -> lastFetchSize = (int) arguments[0];
                            case "setQueryTimeout" -> lastQueryTimeout = (int) arguments[0];
                            case "executeQuery" -> {
                                RUNNING_QUERIES.incrementAndGet();
                                try {
                                    return method.invoke(statement, arguments);
                                }
                                finally {
                                    RUNNING_QUERIES.decrementAndGet();
                                }
                            }
                            default -> {}
                        }
                        return method.invoke(statement, arguments);
                    }
                    catch (InvocationTargetException e) {
                        throw e.getCause();
                    }
                });
    }

    @Override
    public boolean acceptsURL(String url)
    {
        return url.startsWith(URL_PREFIX);
    }

    @Override
    public DriverPropertyInfo[] getPropertyInfo(String url, Properties info)
    {
        return new DriverPropertyInfo[0];
    }

    @Override
    public int getMajorVersion()
    {
        return 1;
    }

    @Override
    public int getMinorVersion()
    {
        return 0;
    }

    @Override
    public boolean jdbcCompliant()
    {
        return false;
    }

    @Override
    public Logger getParentLogger()
    {
        return Logger.getLogger("cdata.jdbc.testing");
    }
}
