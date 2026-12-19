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

import com.google.common.base.Splitter;
import com.google.common.primitives.Ints;
import io.airlift.units.Duration;
import io.trino.jdbc.NonRegisteringTrinoDriver;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;

import static com.google.common.base.Strings.nullToEmpty;
import static io.trino.cli.ClientOptions.NAME_VALUE_SPLITTER;
import static io.trino.cli.ClientOptions.SOURCE_DEFAULT;
import static io.trino.cli.ClientOptions.TRINO_JDBC_URL_PREFIX;
import static io.trino.cli.ClientOptions.toExtraCredentials;
import static io.trino.cli.ClientOptions.toExtraHeaders;
import static io.trino.cli.ClientOptions.toProperties;
import static io.trino.cli.ClientOptions.toResourceEstimates;
import static io.trino.cli.JdbcUtils.configureConnection;
import static io.trino.cli.TrinoConnectionProperties.ACCESS_TOKEN;
import static io.trino.cli.TrinoConnectionProperties.CATALOG;
import static io.trino.cli.TrinoConnectionProperties.CLIENT_INFO;
import static io.trino.cli.TrinoConnectionProperties.CLIENT_TAGS;
import static io.trino.cli.TrinoConnectionProperties.DISABLE_COMPRESSION;
import static io.trino.cli.TrinoConnectionProperties.ENCODING;
import static io.trino.cli.TrinoConnectionProperties.EXTERNAL_AUTHENTICATION;
import static io.trino.cli.TrinoConnectionProperties.EXTERNAL_AUTHENTICATION_REDIRECT_HANDLERS;
import static io.trino.cli.TrinoConnectionProperties.EXTERNAL_AUTHENTICATION_TOKEN_CACHE;
import static io.trino.cli.TrinoConnectionProperties.EXTRA_CREDENTIALS;
import static io.trino.cli.TrinoConnectionProperties.EXTRA_HEADERS;
import static io.trino.cli.TrinoConnectionProperties.HTTP_LOGGING_LEVEL;
import static io.trino.cli.TrinoConnectionProperties.HTTP_PROXY;
import static io.trino.cli.TrinoConnectionProperties.KERBEROS_CONFIG_PATH;
import static io.trino.cli.TrinoConnectionProperties.KERBEROS_CREDENTIAL_CACHE_PATH;
import static io.trino.cli.TrinoConnectionProperties.KERBEROS_KEYTAB_PATH;
import static io.trino.cli.TrinoConnectionProperties.KERBEROS_PRINCIPAL;
import static io.trino.cli.TrinoConnectionProperties.KERBEROS_REMOTE_SERVICE_NAME;
import static io.trino.cli.TrinoConnectionProperties.KERBEROS_SERVICE_PRINCIPAL_PATTERN;
import static io.trino.cli.TrinoConnectionProperties.KERBEROS_USE_CANONICAL_HOSTNAME;
import static io.trino.cli.TrinoConnectionProperties.OAUTH2_CLIENT_ID;
import static io.trino.cli.TrinoConnectionProperties.OAUTH2_CLIENT_SECRET;
import static io.trino.cli.TrinoConnectionProperties.OAUTH2_SCOPE;
import static io.trino.cli.TrinoConnectionProperties.OAUTH2_TOKEN_ENDPOINT;
import static io.trino.cli.TrinoConnectionProperties.PASSWORD;
import static io.trino.cli.TrinoConnectionProperties.RESOURCE_ESTIMATES;
import static io.trino.cli.TrinoConnectionProperties.SCHEMA;
import static io.trino.cli.TrinoConnectionProperties.SESSION_PROPERTIES;
import static io.trino.cli.TrinoConnectionProperties.SESSION_USER;
import static io.trino.cli.TrinoConnectionProperties.SOCKS_PROXY;
import static io.trino.cli.TrinoConnectionProperties.SOURCE;
import static io.trino.cli.TrinoConnectionProperties.SQL_PATH;
import static io.trino.cli.TrinoConnectionProperties.SSL;
import static io.trino.cli.TrinoConnectionProperties.SSL_KEY_STORE_PASSWORD;
import static io.trino.cli.TrinoConnectionProperties.SSL_KEY_STORE_PATH;
import static io.trino.cli.TrinoConnectionProperties.SSL_KEY_STORE_TYPE;
import static io.trino.cli.TrinoConnectionProperties.SSL_TRUST_STORE_PASSWORD;
import static io.trino.cli.TrinoConnectionProperties.SSL_TRUST_STORE_PATH;
import static io.trino.cli.TrinoConnectionProperties.SSL_TRUST_STORE_TYPE;
import static io.trino.cli.TrinoConnectionProperties.SSL_USE_SYSTEM_KEY_STORE;
import static io.trino.cli.TrinoConnectionProperties.SSL_USE_SYSTEM_TRUST_STORE;
import static io.trino.cli.TrinoConnectionProperties.SSL_VERIFICATION;
import static io.trino.cli.TrinoConnectionProperties.TIMEOUT;
import static io.trino.cli.TrinoConnectionProperties.TIMEZONE;
import static io.trino.cli.TrinoConnectionProperties.TRACE_TOKEN;
import static io.trino.cli.TrinoConnectionProperties.USER;
import static java.lang.String.format;
import static java.util.Locale.ENGLISH;
import static java.util.Objects.requireNonNull;
import static java.util.stream.Collectors.joining;

class TrinoConnectionFactory
        implements ConnectionFactory
{
    private static final Splitter URL_PARAMETERS_SPLITTER = Splitter.on('&').omitEmptyStrings();

    // A dedicated driver instance, so closing it releases the HTTP threads it created
    private final NonRegisteringTrinoDriver driver = new NonRegisteringTrinoDriver("trino-cli") {};
    private final String url;
    private final Properties properties;
    private final Duration requestTimeout;

    public TrinoConnectionFactory(String url, Properties properties, Duration requestTimeout)
    {
        this.url = requireNonNull(url, "url is null");
        this.properties = new Properties();
        this.properties.putAll(requireNonNull(properties, "properties is null"));
        this.requestTimeout = requireNonNull(requestTimeout, "requestTimeout is null");
    }

    static TrinoConnectionFactory create(ClientOptions options, Map<String, String> restrictedProperties)
    {
        return new TrinoConnectionFactory(toJdbcUrl(options, restrictedProperties), toConnectionProperties(options), options.clientRequestTimeout);
    }

    @Override
    public Connection openConnection()
            throws SQLException
    {
        return configureConnection(driver.connect(url, properties), connection -> {
            // the driver uses its network timeout as the client request timeout
            connection.setNetworkTimeout(Runnable::run, Ints.saturatedCast(requestTimeout.toMillis()));
        });
    }

    @Override
    public void close()
    {
        try {
            driver.close();
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * Returns the Trino JDBC driver URL, after verifying it does not set connection properties that are also set by options.
     */
    static String toJdbcUrl(ClientOptions options, Map<String, String> restrictedProperties)
    {
        URI uri = options.getServerUri();
        Map<String, String> urlProperties = getUrlProperties(uri);
        for (String property : urlProperties.keySet()) {
            if (property.equals(PASSWORD)) {
                throw new IllegalArgumentException(
                        "Setting the password in the URL parameter is not allowed, " +
                                "use the `--password` option or the `TRINO_PASSWORD` environment variable");
            }
            if (property.equals(OAUTH2_CLIENT_SECRET)) {
                throw new IllegalArgumentException(
                        "Setting the OAuth2 client secret in the URL parameter is not allowed, " +
                                "use the `--oauth2-client-secret` option or the `TRINO_OAUTH2_CLIENT_SECRET` environment variable");
            }
            if (restrictedProperties.containsKey(property)) {
                throw new IllegalArgumentException(format(
                        "Connection property '%s' cannot be set in the URL when option '%s' is set",
                        property,
                        restrictedProperties.get(property)));
            }
        }
        return TRINO_JDBC_URL_PREFIX + uri.getRawSchemeSpecificPart();
    }

    /**
     * Returns the Trino JDBC driver connection properties set by options, in the format of the driver.
     */
    static Properties toConnectionProperties(ClientOptions options)
    {
        Map<String, String> urlProperties = getUrlProperties(options.getServerUri());
        Properties properties = new Properties();
        options.catalog.ifPresent(value -> properties.setProperty(CATALOG, value));
        options.schema.ifPresent(value -> properties.setProperty(SCHEMA, value));
        options.user.ifPresent(value -> properties.setProperty(USER, value));
        options.sessionUser.ifPresent(value -> properties.setProperty(SESSION_USER, value));
        if (!options.path.isEmpty()) {
            properties.setProperty(SQL_PATH, String.join(",", options.path));
        }
        if (options.password) {
            properties.setProperty(PASSWORD, options.getPassword());
        }
        options.krb5RemoteServiceName.ifPresent(value -> properties.setProperty(KERBEROS_REMOTE_SERVICE_NAME, value));
        options.krb5ServicePrincipalPattern.ifPresent(value -> properties.setProperty(KERBEROS_SERVICE_PRINCIPAL_PATTERN, value));
        if (options.krb5RemoteServiceName.isPresent()) {
            options.krb5ConfigPath.ifPresent(value -> properties.setProperty(KERBEROS_CONFIG_PATH, value));
            options.krb5KeytabPath.ifPresent(value -> properties.setProperty(KERBEROS_KEYTAB_PATH, value));
            options.krb5CredentialCachePath.ifPresent(value -> properties.setProperty(KERBEROS_CREDENTIAL_CACHE_PATH, value));
        }
        options.krb5Principal.ifPresent(value -> properties.setProperty(KERBEROS_PRINCIPAL, value));
        if (options.krb5DisableRemoteServiceHostnameCanonicalization) {
            properties.setProperty(KERBEROS_USE_CANONICAL_HOSTNAME, "false");
        }
        if (options.insecure) {
            properties.setProperty(SSL_VERIFICATION, "NONE");
        }
        options.keystorePath.ifPresent(value -> properties.setProperty(SSL_KEY_STORE_PATH, value));
        options.keystorePassword.ifPresent(value -> properties.setProperty(SSL_KEY_STORE_PASSWORD, value));
        options.keystoreType.ifPresent(value -> properties.setProperty(SSL_KEY_STORE_TYPE, value));
        if (options.useSystemKeystore) {
            properties.setProperty(SSL_USE_SYSTEM_KEY_STORE, "true");
        }
        options.truststorePath.ifPresent(value -> properties.setProperty(SSL_TRUST_STORE_PATH, value));
        options.truststorePassword.ifPresent(value -> properties.setProperty(SSL_TRUST_STORE_PASSWORD, value));
        options.truststoreType.ifPresent(value -> properties.setProperty(SSL_TRUST_STORE_TYPE, value));
        if (options.useSystemTruststore) {
            properties.setProperty(SSL_USE_SYSTEM_TRUST_STORE, "true");
        }
        options.accessToken.ifPresent(value -> properties.setProperty(ACCESS_TOKEN, value));
        if (!options.extraCredentials.isEmpty()) {
            properties.setProperty(EXTRA_CREDENTIALS, toMapProperty(toExtraCredentials(options.extraCredentials)));
        }
        if (!options.sessionProperties.isEmpty()) {
            properties.setProperty(SESSION_PROPERTIES, toMapProperty(toProperties(options.sessionProperties)));
        }
        if (!options.extraHeaders.isEmpty()) {
            properties.setProperty(EXTRA_HEADERS, toMapProperty(toExtraHeaders(options.extraHeaders)));
        }
        if (!options.resourceEstimates.isEmpty()) {
            properties.setProperty(RESOURCE_ESTIMATES, toMapProperty(toResourceEstimates(options.resourceEstimates)));
        }
        properties.setProperty(EXTERNAL_AUTHENTICATION, String.valueOf(options.externalAuthentication));
        if (!options.externalAuthenticationRedirectHandler.isEmpty()) {
            properties.setProperty(EXTERNAL_AUTHENTICATION_REDIRECT_HANDLERS, options.externalAuthenticationRedirectHandler.stream()
                    .map(Enum::name)
                    .collect(joining(",")));
        }
        if (options.externalAuthentication && !urlProperties.containsKey(EXTERNAL_AUTHENTICATION_TOKEN_CACHE)) {
            // share the token between the query and the auto-completion connections, to authenticate only once
            properties.setProperty(EXTERNAL_AUTHENTICATION_TOKEN_CACHE, "MEMORY");
        }
        options.oauth2ClientId.ifPresent(value -> properties.setProperty(OAUTH2_CLIENT_ID, value));
        if (options.oauth2ClientSecret) {
            properties.setProperty(OAUTH2_CLIENT_SECRET, options.getClientSecret());
        }
        options.oauth2TokenEndpoint.ifPresent(value -> properties.setProperty(OAUTH2_TOKEN_ENDPOINT, value));
        options.oauth2Scope.ifPresent(value -> properties.setProperty(OAUTH2_SCOPE, value));
        if (options.source.isPresent()) {
            properties.setProperty(SOURCE, options.source.get());
        }
        else if (!urlProperties.containsKey(SOURCE)) {
            properties.setProperty(SOURCE, SOURCE_DEFAULT);
        }
        options.clientInfo.ifPresent(value -> properties.setProperty(CLIENT_INFO, value));
        options.clientTags.ifPresent(value -> properties.setProperty(CLIENT_TAGS, String.join(",", value)));
        options.traceToken.ifPresent(value -> properties.setProperty(TRACE_TOKEN, value));
        options.socksProxy.ifPresent(value -> properties.setProperty(SOCKS_PROXY, value.toString()));
        options.httpProxy.ifPresent(value -> properties.setProperty(HTTP_PROXY, value.toString()));
        properties.setProperty(TIMEZONE, options.timeZone.getId());
        properties.setProperty(DISABLE_COMPRESSION, String.valueOf(options.disableCompression));
        properties.setProperty(TIMEOUT, options.clientRequestTimeout.toString());
        options.networkLogging.ifPresent(value -> properties.setProperty(HTTP_LOGGING_LEVEL, value.name()));
        options.encoding.ifPresent(value -> properties.setProperty(ENCODING, value));
        if (!urlProperties.containsKey(SSL)) {
            isSecureScheme(options.getServerUri()).ifPresent(secure -> properties.setProperty(SSL, String.valueOf(secure)));
        }
        return properties;
    }

    /**
     * Returns connection properties set in the URL path and parameters, the same way the driver parses them.
     */
    private static Map<String, String> getUrlProperties(URI uri)
    {
        Map<String, String> properties = new HashMap<>();
        List<String> pathSegments = Splitter.on('/').omitEmptyStrings().splitToList(nullToEmpty(uri.getPath()));
        if (!pathSegments.isEmpty()) {
            properties.put(CATALOG, pathSegments.get(0));
        }
        if (pathSegments.size() > 1) {
            properties.put(SCHEMA, pathSegments.get(1));
        }
        for (String parameter : URL_PARAMETERS_SPLITTER.split(nullToEmpty(uri.getQuery()))) {
            List<String> nameValue = NAME_VALUE_SPLITTER.splitToList(parameter);
            properties.put(nameValue.get(0), nameValue.size() > 1 ? nameValue.get(1) : "");
        }
        return properties;
    }

    // The driver URL has no scheme, so TLS must be configured explicitly for HTTP URLs
    private static Optional<Boolean> isSecureScheme(URI uri)
    {
        switch (uri.getScheme().toLowerCase(ENGLISH)) {
            case "https":
                return Optional.of(true);
            case "http":
                return Optional.of(false);
        }
        return Optional.empty();
    }

    private static String toMapProperty(Map<String, String> values)
    {
        return values.entrySet().stream()
                .map(entry -> entry.getKey() + ":" + entry.getValue())
                .collect(joining(";"));
    }
}
