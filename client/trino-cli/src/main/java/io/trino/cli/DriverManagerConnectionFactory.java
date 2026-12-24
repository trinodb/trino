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

import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Sets;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;

import static io.trino.cli.JdbcUtils.configureConnection;
import static io.trino.jdbc.TrinoConnectionProperty.CATALOG;
import static io.trino.jdbc.TrinoConnectionProperty.PASSWORD;
import static io.trino.jdbc.TrinoConnectionProperty.SCHEMA;
import static io.trino.jdbc.TrinoConnectionProperty.USER;
import static java.lang.String.format;
import static java.util.Objects.requireNonNull;

class DriverManagerConnectionFactory
        implements ConnectionFactory
{
    private static final Set<String> GENERIC_DRIVER_PROPERTIES = ImmutableSet.of(USER.getKey(), PASSWORD.getKey(), CATALOG.getKey(), SCHEMA.getKey());

    private final String url;
    private final Properties properties;
    private final Optional<String> catalog;
    private final Optional<String> schema;

    public DriverManagerConnectionFactory(String url, Properties properties, Optional<String> catalog, Optional<String> schema)
    {
        this.url = requireNonNull(url, "url is null");
        this.properties = new Properties();
        this.properties.putAll(requireNonNull(properties, "properties is null"));
        this.catalog = requireNonNull(catalog, "catalog is null");
        this.schema = requireNonNull(schema, "schema is null");
    }

    static DriverManagerConnectionFactory create(ClientOptions options, String jdbcUrl, Map<String, String> restrictedProperties)
    {
        Set<String> unsupportedProperties = Sets.difference(restrictedProperties.keySet(), GENERIC_DRIVER_PROPERTIES);
        if (!unsupportedProperties.isEmpty()) {
            throw new IllegalArgumentException(format(
                    "Option '%s' is only supported when connecting to Trino",
                    restrictedProperties.get(unsupportedProperties.iterator().next())));
        }
        Properties properties = new Properties();
        if (options.password || restrictedProperties.containsKey(USER.getKey())) {
            options.user.ifPresent(value -> properties.setProperty(USER.getKey(), value));
        }
        if (options.password) {
            properties.setProperty(PASSWORD.getKey(), options.getPassword());
        }
        return new DriverManagerConnectionFactory(jdbcUrl, properties, options.catalog, options.schema);
    }

    @Override
    public Connection openConnection()
            throws SQLException
    {
        Connection jdbcConnection;
        try {
            jdbcConnection = DriverManager.getConnection(url, properties);
        }
        catch (SQLException e) {
            // DriverManager includes the entire URL in its missing-driver error.
            if (e.getMessage() != null && e.getMessage().contains(url)) {
                throw new SQLException(e.getMessage().replace(url, "[redacted]"), e.getSQLState(), e.getErrorCode());
            }
            throw e;
        }
        return configureConnection(jdbcConnection, connection -> {
            if (catalog.isPresent()) {
                connection.setCatalog(catalog.get());
            }
            if (schema.isPresent()) {
                connection.setSchema(schema.get());
            }
        });
    }
}
