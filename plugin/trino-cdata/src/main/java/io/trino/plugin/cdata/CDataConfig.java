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

import com.google.common.base.Splitter;
import com.google.common.collect.ImmutableMap;
import io.airlift.configuration.Config;
import io.airlift.configuration.ConfigDescription;
import io.airlift.configuration.ConfigSecuritySensitive;
import io.airlift.units.Duration;
import io.airlift.units.MinDuration;
import io.trino.plugin.cdata.CDataOAuthTokenProvider.ClientAuthentication;
import io.trino.plugin.cdata.CDataOAuthTokenProvider.GrantType;
import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;

import java.net.URI;
import java.util.List;
import java.util.Map;
import java.util.Optional;

public class CDataConfig
{
    // Only classes in the CData driver namespace can be loaded, for example cdata.jdbc.zendesk.ZendeskDriver
    public static final String DRIVER_CLASS_PATTERN = "cdata\\.jdbc\\.[a-z][a-z0-9]*\\.[A-Za-z][A-Za-z0-9]*Driver";

    private static final Splitter PROPERTY_SPLITTER = Splitter.on(';').trimResults().omitEmptyStrings();
    private static final Splitter KEY_VALUE_SPLITTER = Splitter.on('=').limit(2).trimResults();

    private String driverClass;
    private String connectionProperties = "";
    private boolean predicatePushdownEnabled = true;
    private boolean limitPushdownEnabled = true;
    private Optional<Integer> fetchSize = Optional.empty();
    private Optional<Duration> queryTimeout = Optional.empty();
    private Optional<URI> oauthTokenUrl = Optional.empty();
    private Optional<String> oauthScope = Optional.empty();
    private GrantType oauthGrantType = GrantType.CLIENT_CREDENTIALS;
    private ClientAuthentication oauthClientAuthentication = ClientAuthentication.BODY;

    @NotNull
    @Pattern(regexp = DRIVER_CLASS_PATTERN, message = "must be a CData JDBC driver class, for example cdata.jdbc.zendesk.ZendeskDriver")
    public String getDriverClass()
    {
        return driverClass;
    }

    @Config("cdata.driver-class")
    @ConfigDescription("Class name of the CData JDBC driver installed in the plugin directory")
    public CDataConfig setDriverClass(String driverClass)
    {
        this.driverClass = driverClass;
        return this;
    }

    @NotNull
    public String getConnectionProperties()
    {
        return connectionProperties;
    }

    @Config("cdata.connection-properties")
    @ConfigDescription("Semicolon separated Name=Value driver connection properties that must not be logged, such as OAuth tokens and the runtime key")
    @ConfigSecuritySensitive
    public CDataConfig setConnectionProperties(String connectionProperties)
    {
        this.connectionProperties = connectionProperties;
        return this;
    }

    @AssertTrue(message = "cdata.connection-properties must be a semicolon separated list of Name=Value pairs with unique names")
    public boolean isConnectionPropertiesValid()
    {
        try {
            parseConnectionProperties();
            return true;
        }
        catch (IllegalArgumentException e) {
            return false;
        }
    }

    /// Properties with an empty value are skipped, so that optional secrets can come from environment variables that are set but empty.
    public Map<String, String> parseConnectionProperties()
    {
        ImmutableMap.Builder<String, String> properties = ImmutableMap.builder();
        for (String property : PROPERTY_SPLITTER.split(connectionProperties)) {
            List<String> keyValue = KEY_VALUE_SPLITTER.splitToList(property);
            if (keyValue.size() != 2 || keyValue.getFirst().isEmpty()) {
                // the offending text can be a secret, so it is not part of the message
                throw new IllegalArgumentException("Malformed connection property");
            }
            if (!keyValue.getLast().isEmpty()) {
                properties.put(keyValue.getFirst(), keyValue.getLast());
            }
        }
        return properties.buildOrThrow();
    }

    public boolean isPredicatePushdownEnabled()
    {
        return predicatePushdownEnabled;
    }

    @Config("cdata.predicate-pushdown.enabled")
    @ConfigDescription("Push down predicates on boolean, integer and decimal columns, and equality predicates on character columns")
    public CDataConfig setPredicatePushdownEnabled(boolean predicatePushdownEnabled)
    {
        this.predicatePushdownEnabled = predicatePushdownEnabled;
        return this;
    }

    public boolean isLimitPushdownEnabled()
    {
        return limitPushdownEnabled;
    }

    @Config("cdata.limit-pushdown.enabled")
    @ConfigDescription("Push down LIMIT using the LIMIT clause of the CData SQL dialect")
    public CDataConfig setLimitPushdownEnabled(boolean limitPushdownEnabled)
    {
        this.limitPushdownEnabled = limitPushdownEnabled;
        return this;
    }

    public Optional<@Min(1) Integer> getFetchSize()
    {
        return fetchSize;
    }

    @Config("cdata.fetch-size")
    @ConfigDescription("JDBC fetch size hint passed to the driver. The driver default is used when not set")
    public CDataConfig setFetchSize(Integer fetchSize)
    {
        this.fetchSize = Optional.ofNullable(fetchSize);
        return this;
    }

    public Optional<@MinDuration("1s") Duration> getQueryTimeout()
    {
        return queryTimeout;
    }

    @Config("cdata.query-timeout")
    @ConfigDescription("JDBC query timeout passed to the driver. No timeout is set when not configured")
    public CDataConfig setQueryTimeout(Duration queryTimeout)
    {
        this.queryTimeout = Optional.ofNullable(queryTimeout);
        return this;
    }

    public Optional<URI> getOauthTokenUrl()
    {
        return oauthTokenUrl;
    }

    @Config("cdata.oauth.token-url")
    @ConfigDescription("OAuth token endpoint. When set, the connector obtains and renews the access token, using OAuthClientId and OAuthClientSecret from cdata.connection-properties")
    public CDataConfig setOauthTokenUrl(URI oauthTokenUrl)
    {
        this.oauthTokenUrl = Optional.ofNullable(oauthTokenUrl);
        return this;
    }

    public Optional<String> getOauthScope()
    {
        return oauthScope;
    }

    @Config("cdata.oauth.scope")
    @ConfigDescription("Scope requested with the client credentials grant")
    public CDataConfig setOauthScope(String oauthScope)
    {
        this.oauthScope = Optional.ofNullable(oauthScope);
        return this;
    }

    @NotNull
    public GrantType getOauthGrantType()
    {
        return oauthGrantType;
    }

    @Config("cdata.oauth.grant-type")
    @ConfigDescription("Grant used with cdata.oauth.token-url. REFRESH_TOKEN uses OAuthRefreshToken from cdata.connection-properties")
    public CDataConfig setOauthGrantType(GrantType oauthGrantType)
    {
        this.oauthGrantType = oauthGrantType;
        return this;
    }

    @NotNull
    public ClientAuthentication getOauthClientAuthentication()
    {
        return oauthClientAuthentication;
    }

    @Config("cdata.oauth.client-authentication")
    @ConfigDescription("How the client authenticates to cdata.oauth.token-url: in the form body, or with HTTP Basic authentication")
    public CDataConfig setOauthClientAuthentication(ClientAuthentication oauthClientAuthentication)
    {
        this.oauthClientAuthentication = oauthClientAuthentication;
        return this;
    }

    @AssertTrue(message = "cdata.oauth.token-url must be an https URL, and requires OAuthClientId but no OAuthAccessToken in cdata.connection-properties, with OAuthClientSecret for the client credentials grant, or OAuthRefreshToken for the refresh token grant")
    public boolean isOauthTokenUrlValid()
    {
        if (oauthTokenUrl.isEmpty()) {
            return true;
        }
        Map<String, String> properties;
        try {
            properties = parseConnectionProperties();
        }
        catch (IllegalArgumentException e) {
            // reported by isConnectionPropertiesValid
            return true;
        }
        return "https".equalsIgnoreCase(oauthTokenUrl.get().getScheme()) &&
                oauthTokenUrl.get().getHost() != null &&
                properties.containsKey("OAuthClientId") &&
                properties.containsKey(oauthGrantType == GrantType.REFRESH_TOKEN ? "OAuthRefreshToken" : "OAuthClientSecret") &&
                !properties.containsKey("OAuthAccessToken");
    }
}
