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

import com.google.common.primitives.Ints;
import io.airlift.units.Duration;
import io.trino.jdbc.NonRegisteringTrinoDriver;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;

import static io.trino.cli.ClientOptions.SOURCE_DEFAULT;
import static io.trino.cli.ClientOptions.TRINO_JDBC_URL_PREFIX;
import static io.trino.cli.ClientOptions.toExtraCredentials;
import static io.trino.cli.ClientOptions.toExtraHeaders;
import static io.trino.cli.ClientOptions.toProperties;
import static io.trino.cli.ClientOptions.toResourceEstimates;
import static io.trino.cli.JdbcUtils.configureConnection;
import static io.trino.jdbc.TrinoConnectionProperty.ACCESS_TOKEN;
import static io.trino.jdbc.TrinoConnectionProperty.CATALOG;
import static io.trino.jdbc.TrinoConnectionProperty.CLIENT_INFO;
import static io.trino.jdbc.TrinoConnectionProperty.CLIENT_TAGS;
import static io.trino.jdbc.TrinoConnectionProperty.DISABLE_COMPRESSION;
import static io.trino.jdbc.TrinoConnectionProperty.ENCODING;
import static io.trino.jdbc.TrinoConnectionProperty.EXTERNAL_AUTHENTICATION;
import static io.trino.jdbc.TrinoConnectionProperty.EXTERNAL_AUTHENTICATION_REDIRECT_HANDLERS;
import static io.trino.jdbc.TrinoConnectionProperty.EXTERNAL_AUTHENTICATION_TOKEN_CACHE;
import static io.trino.jdbc.TrinoConnectionProperty.EXTRA_CREDENTIALS;
import static io.trino.jdbc.TrinoConnectionProperty.EXTRA_HEADERS;
import static io.trino.jdbc.TrinoConnectionProperty.HTTP_LOGGING_LEVEL;
import static io.trino.jdbc.TrinoConnectionProperty.HTTP_PROXY;
import static io.trino.jdbc.TrinoConnectionProperty.KERBEROS_CONFIG_PATH;
import static io.trino.jdbc.TrinoConnectionProperty.KERBEROS_CREDENTIAL_CACHE_PATH;
import static io.trino.jdbc.TrinoConnectionProperty.KERBEROS_KEYTAB_PATH;
import static io.trino.jdbc.TrinoConnectionProperty.KERBEROS_PRINCIPAL;
import static io.trino.jdbc.TrinoConnectionProperty.KERBEROS_REMOTE_SERVICE_NAME;
import static io.trino.jdbc.TrinoConnectionProperty.KERBEROS_SERVICE_PRINCIPAL_PATTERN;
import static io.trino.jdbc.TrinoConnectionProperty.KERBEROS_USE_CANONICAL_HOSTNAME;
import static io.trino.jdbc.TrinoConnectionProperty.OAUTH2_CLIENT_ID;
import static io.trino.jdbc.TrinoConnectionProperty.OAUTH2_CLIENT_SECRET;
import static io.trino.jdbc.TrinoConnectionProperty.OAUTH2_SCOPE;
import static io.trino.jdbc.TrinoConnectionProperty.OAUTH2_TOKEN_ENDPOINT;
import static io.trino.jdbc.TrinoConnectionProperty.PASSWORD;
import static io.trino.jdbc.TrinoConnectionProperty.RESOURCE_ESTIMATES;
import static io.trino.jdbc.TrinoConnectionProperty.SCHEMA;
import static io.trino.jdbc.TrinoConnectionProperty.SESSION_PROPERTIES;
import static io.trino.jdbc.TrinoConnectionProperty.SESSION_USER;
import static io.trino.jdbc.TrinoConnectionProperty.SOCKS_PROXY;
import static io.trino.jdbc.TrinoConnectionProperty.SOURCE;
import static io.trino.jdbc.TrinoConnectionProperty.SQL_PATH;
import static io.trino.jdbc.TrinoConnectionProperty.SSL;
import static io.trino.jdbc.TrinoConnectionProperty.SSL_KEY_STORE_PASSWORD;
import static io.trino.jdbc.TrinoConnectionProperty.SSL_KEY_STORE_PATH;
import static io.trino.jdbc.TrinoConnectionProperty.SSL_KEY_STORE_TYPE;
import static io.trino.jdbc.TrinoConnectionProperty.SSL_TRUST_STORE_PASSWORD;
import static io.trino.jdbc.TrinoConnectionProperty.SSL_TRUST_STORE_PATH;
import static io.trino.jdbc.TrinoConnectionProperty.SSL_TRUST_STORE_TYPE;
import static io.trino.jdbc.TrinoConnectionProperty.SSL_USE_SYSTEM_KEY_STORE;
import static io.trino.jdbc.TrinoConnectionProperty.SSL_USE_SYSTEM_TRUST_STORE;
import static io.trino.jdbc.TrinoConnectionProperty.SSL_VERIFICATION;
import static io.trino.jdbc.TrinoConnectionProperty.TIMEOUT;
import static io.trino.jdbc.TrinoConnectionProperty.TIMEZONE;
import static io.trino.jdbc.TrinoConnectionProperty.TRACE_TOKEN;
import static io.trino.jdbc.TrinoConnectionProperty.USER;
import static java.lang.String.format;
import static java.util.Locale.ENGLISH;
import static java.util.Objects.requireNonNull;
import static java.util.stream.Collectors.joining;

class TrinoConnectionFactory
        implements ConnectionFactory
{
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
        return new TrinoConnectionFactory(toJdbcUrl(options, restrictedProperties), toConnectionProperties(options, restrictedProperties), options.clientRequestTimeout);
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
        for (String property : NonRegisteringTrinoDriver.getExplicitPropertyNames(uri)) {
            if (property.equals(PASSWORD.getKey())) {
                throw new IllegalArgumentException(
                        "Setting the password in the URL parameter is not allowed, " +
                                "use the `--password` option or the `TRINO_PASSWORD` environment variable");
            }
            if (property.equals(OAUTH2_CLIENT_SECRET.getKey())) {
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
    static Properties toConnectionProperties(ClientOptions options, Map<String, String> restrictedProperties)
    {
        Set<String> urlProperties = NonRegisteringTrinoDriver.getExplicitPropertyNames(options.getServerUri());
        Properties properties = new Properties();
        options.catalog.ifPresent(value -> properties.setProperty(CATALOG.getKey(), value));
        options.schema.ifPresent(value -> properties.setProperty(SCHEMA.getKey(), value));
        options.user.ifPresent(value -> properties.setProperty(USER.getKey(), value));
        options.sessionUser.ifPresent(value -> properties.setProperty(SESSION_USER.getKey(), value));
        if (!options.path.isEmpty()) {
            properties.setProperty(SQL_PATH.getKey(), String.join(",", options.path));
        }
        if (options.password) {
            properties.setProperty(PASSWORD.getKey(), options.getPassword());
        }
        options.krb5RemoteServiceName.ifPresent(value -> properties.setProperty(KERBEROS_REMOTE_SERVICE_NAME.getKey(), value));
        options.krb5ServicePrincipalPattern.ifPresent(value -> properties.setProperty(KERBEROS_SERVICE_PRINCIPAL_PATTERN.getKey(), value));
        if (options.krb5RemoteServiceName.isPresent()) {
            options.krb5ConfigPath.ifPresent(value -> properties.setProperty(KERBEROS_CONFIG_PATH.getKey(), value));
            options.krb5KeytabPath.ifPresent(value -> properties.setProperty(KERBEROS_KEYTAB_PATH.getKey(), value));
            options.krb5CredentialCachePath.ifPresent(value -> properties.setProperty(KERBEROS_CREDENTIAL_CACHE_PATH.getKey(), value));
        }
        options.krb5Principal.ifPresent(value -> properties.setProperty(KERBEROS_PRINCIPAL.getKey(), value));
        if (options.krb5DisableRemoteServiceHostnameCanonicalization) {
            properties.setProperty(KERBEROS_USE_CANONICAL_HOSTNAME.getKey(), "false");
        }
        if (options.insecure) {
            properties.setProperty(SSL_VERIFICATION.getKey(), "NONE");
        }
        options.keystorePath.ifPresent(value -> properties.setProperty(SSL_KEY_STORE_PATH.getKey(), value));
        options.keystorePassword.ifPresent(value -> properties.setProperty(SSL_KEY_STORE_PASSWORD.getKey(), value));
        options.keystoreType.ifPresent(value -> properties.setProperty(SSL_KEY_STORE_TYPE.getKey(), value));
        if (options.useSystemKeystore) {
            properties.setProperty(SSL_USE_SYSTEM_KEY_STORE.getKey(), "true");
        }
        options.truststorePath.ifPresent(value -> properties.setProperty(SSL_TRUST_STORE_PATH.getKey(), value));
        options.truststorePassword.ifPresent(value -> properties.setProperty(SSL_TRUST_STORE_PASSWORD.getKey(), value));
        options.truststoreType.ifPresent(value -> properties.setProperty(SSL_TRUST_STORE_TYPE.getKey(), value));
        if (options.useSystemTruststore) {
            properties.setProperty(SSL_USE_SYSTEM_TRUST_STORE.getKey(), "true");
        }
        options.accessToken.ifPresent(value -> properties.setProperty(ACCESS_TOKEN.getKey(), value));
        if (!options.extraCredentials.isEmpty()) {
            properties.setProperty(EXTRA_CREDENTIALS.getKey(), toMapProperty(toExtraCredentials(options.extraCredentials)));
        }
        if (!options.sessionProperties.isEmpty()) {
            properties.setProperty(SESSION_PROPERTIES.getKey(), toMapProperty(toProperties(options.sessionProperties)));
        }
        if (!options.extraHeaders.isEmpty()) {
            properties.setProperty(EXTRA_HEADERS.getKey(), toMapProperty(toExtraHeaders(options.extraHeaders)));
        }
        if (!options.resourceEstimates.isEmpty()) {
            properties.setProperty(RESOURCE_ESTIMATES.getKey(), toMapProperty(toResourceEstimates(options.resourceEstimates)));
        }
        properties.setProperty(EXTERNAL_AUTHENTICATION.getKey(), String.valueOf(options.externalAuthentication));
        if (!options.externalAuthenticationRedirectHandler.isEmpty()) {
            properties.setProperty(EXTERNAL_AUTHENTICATION_REDIRECT_HANDLERS.getKey(), options.externalAuthenticationRedirectHandler.stream()
                    .map(Enum::name)
                    .collect(joining(",")));
        }
        if (options.externalAuthentication && !urlProperties.contains(EXTERNAL_AUTHENTICATION_TOKEN_CACHE.getKey())) {
            // share the token between the query and the auto-completion connections, to authenticate only once
            properties.setProperty(EXTERNAL_AUTHENTICATION_TOKEN_CACHE.getKey(), "MEMORY");
        }
        options.oauth2ClientId.ifPresent(value -> properties.setProperty(OAUTH2_CLIENT_ID.getKey(), value));
        if (options.oauth2ClientSecret) {
            properties.setProperty(OAUTH2_CLIENT_SECRET.getKey(), options.getClientSecret());
        }
        options.oauth2TokenEndpoint.ifPresent(value -> properties.setProperty(OAUTH2_TOKEN_ENDPOINT.getKey(), value));
        options.oauth2Scope.ifPresent(value -> properties.setProperty(OAUTH2_SCOPE.getKey(), value));
        if (options.source.isPresent()) {
            properties.setProperty(SOURCE.getKey(), options.source.get());
        }
        else if (!urlProperties.contains(SOURCE.getKey())) {
            properties.setProperty(SOURCE.getKey(), SOURCE_DEFAULT);
        }
        options.clientInfo.ifPresent(value -> properties.setProperty(CLIENT_INFO.getKey(), value));
        options.clientTags.ifPresent(value -> properties.setProperty(CLIENT_TAGS.getKey(), String.join(",", value)));
        options.traceToken.ifPresent(value -> properties.setProperty(TRACE_TOKEN.getKey(), value));
        options.socksProxy.ifPresent(value -> properties.setProperty(SOCKS_PROXY.getKey(), value.toString()));
        options.httpProxy.ifPresent(value -> properties.setProperty(HTTP_PROXY.getKey(), value.toString()));
        properties.setProperty(TIMEZONE.getKey(), options.timeZone.getId());
        properties.setProperty(DISABLE_COMPRESSION.getKey(), String.valueOf(options.disableCompression));
        properties.setProperty(TIMEOUT.getKey(), options.clientRequestTimeout.toString());
        options.networkLogging.ifPresent(value -> properties.setProperty(HTTP_LOGGING_LEVEL.getKey(), value.name()));
        options.encoding.ifPresent(value -> properties.setProperty(ENCODING.getKey(), value));
        if (!urlProperties.contains(SSL.getKey())) {
            isSecureScheme(options.getServerUri()).ifPresent(secure -> properties.setProperty(SSL.getKey(), String.valueOf(secure)));
        }
        // explicit properties override the defaults set above
        properties.putAll(options.getConnectionProperties(restrictedProperties));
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
