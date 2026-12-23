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

import io.airlift.log.Logger;
import io.trino.spi.TrinoException;

import java.sql.Driver;
import java.sql.SQLException;
import java.util.Optional;

import static io.trino.plugin.cdata.CDataConfig.DRIVER_CLASS_PATTERN;
import static io.trino.spi.StandardErrorCode.CONFIGURATION_INVALID;
import static java.util.Objects.requireNonNullElse;

/// Loads the CData JDBC driver that the operator installed in the plugin directory.
///
/// CData drivers are proprietary and not shipped with Trino. The driver is looked up in the
/// plugin class loader only, and only classes in the `cdata.jdbc` namespace are accepted, so a
/// catalog property cannot be used to instantiate an arbitrary class.
public final class CDataDriverProvider
{
    private static final Logger log = Logger.get(CDataDriverProvider.class);

    private CDataDriverProvider() {}

    public static Driver loadDriver(String driverClass, String connectionUrl)
    {
        if (!driverClass.matches(DRIVER_CLASS_PATTERN)) {
            throw new TrinoException(CONFIGURATION_INVALID, "Driver class %s is not a CData JDBC driver class".formatted(driverClass));
        }

        Driver driver;
        try {
            Class<?> type = Class.forName(driverClass, true, CDataDriverProvider.class.getClassLoader());
            if (!Driver.class.isAssignableFrom(type)) {
                throw new TrinoException(CONFIGURATION_INVALID, "Class %s is not a JDBC driver".formatted(driverClass));
            }
            driver = type.asSubclass(Driver.class).getConstructor().newInstance();
        }
        catch (ClassNotFoundException e) {
            throw new TrinoException(
                    CONFIGURATION_INVALID,
                    "CData JDBC driver class %s not found. Copy the licensed driver JAR into the cdata plugin directory on every Trino node".formatted(driverClass));
        }
        catch (ReflectiveOperationException | LinkageError e) {
            throw new TrinoException(CONFIGURATION_INVALID, "Failed to load CData JDBC driver class %s".formatted(driverClass), e);
        }

        try {
            if (!driver.acceptsURL(connectionUrl)) {
                // only the URL prefix is reported, the rest of the URL can carry connection details
                throw new TrinoException(CONFIGURATION_INVALID, "Driver %s does not accept connection-url starting with '%s'".formatted(driverClass, urlPrefix(connectionUrl)));
            }
        }
        catch (SQLException e) {
            throw new TrinoException(CONFIGURATION_INVALID, "Driver %s rejected connection-url starting with '%s'".formatted(driverClass, urlPrefix(connectionUrl)));
        }
        // Every node logs this line, so that the driver builds of coordinator and workers can be compared
        log.info("Loaded CData JDBC driver %s version %s.%s (%s) from %s",
                driverClass,
                driver.getMajorVersion(),
                driver.getMinorVersion(),
                requireNonNullElse(driver.getClass().getPackage().getImplementationVersion(), "no implementation version"),
                Optional.ofNullable(driver.getClass().getProtectionDomain().getCodeSource())
                        .map(source -> source.getLocation().getPath())
                        .map(path -> path.substring(path.lastIndexOf('/', path.length() - 2) + 1))
                        .orElse("unknown location"));
        return driver;
    }

    private static String urlPrefix(String connectionUrl)
    {
        int end = connectionUrl.indexOf(':', "jdbc:".length());
        if (!connectionUrl.startsWith("jdbc:") || end < 0) {
            return "";
        }
        return connectionUrl.substring(0, end + 1);
    }
}
