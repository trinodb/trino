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

import com.google.common.collect.ImmutableList;
import com.google.inject.Binder;
import com.google.inject.Provides;
import com.google.inject.Scopes;
import com.google.inject.Singleton;
import io.airlift.configuration.AbstractConfigurationAwareModule;
import io.opentelemetry.api.OpenTelemetry;
import io.trino.plugin.base.security.ReadOnlyAccessControl;
import io.trino.plugin.jdbc.BaseJdbcConfig;
import io.trino.plugin.jdbc.ConnectionFactory;
import io.trino.plugin.jdbc.DriverConnectionFactory;
import io.trino.plugin.jdbc.ForBaseJdbc;
import io.trino.plugin.jdbc.JdbcClient;
import io.trino.plugin.jdbc.QueryBuilder;
import io.trino.plugin.jdbc.credential.CredentialPropertiesProvider;
import io.trino.plugin.jdbc.credential.CredentialProvider;
import io.trino.plugin.jdbc.credential.DefaultCredentialPropertiesProvider;
import io.trino.spi.connector.ConnectorAccessControl;

import java.util.Map;
import java.util.Optional;
import java.util.Properties;

import static com.google.inject.multibindings.OptionalBinder.newOptionalBinder;
import static io.airlift.configuration.ConfigBinder.configBinder;
import static io.trino.plugin.cdata.CDataOAuthTokenProvider.GrantType.REFRESH_TOKEN;

public class CDataClientModule
        extends AbstractConfigurationAwareModule
{
    @Override
    protected void setup(Binder binder)
    {
        binder.bind(JdbcClient.class).annotatedWith(ForBaseJdbc.class).to(CDataClient.class).in(Scopes.SINGLETON);
        configBinder(binder).bindConfig(CDataConfig.class);
        newOptionalBinder(binder, QueryBuilder.class).setBinding().to(CDataQueryBuilder.class).in(Scopes.SINGLETON);
        // The connector is read-only. This also denies the system.execute procedure of the base JDBC connector.
        newOptionalBinder(binder, ConnectorAccessControl.class).setBinding().to(ReadOnlyAccessControl.class).in(Scopes.SINGLETON);
    }

    @Provides
    @Singleton
    @ForBaseJdbc
    public static ConnectionFactory connectionFactory(
            BaseJdbcConfig baseConfig,
            CDataConfig config,
            CredentialProvider credentialProvider,
            OpenTelemetry openTelemetry)
    {
        Map<String, String> secretProperties = config.parseConnectionProperties();
        Properties connectionProperties = new Properties();
        connectionProperties.putAll(secretProperties);

        boolean refreshTokenGrant = config.getOauthTokenUrl().isPresent() && config.getOauthGrantType() == REFRESH_TOKEN;
        if (refreshTokenGrant) {
            // the connector owns the refresh token, the driver only gets the access token
            connectionProperties.remove("OAuthRefreshToken");
        }
        Optional<CDataOAuthTokenProvider> tokenProvider = config.getOauthTokenUrl().map(tokenUrl -> new CDataOAuthTokenProvider(
                tokenUrl,
                config.getOauthClientAuthentication(),
                secretProperties.get("OAuthClientId"),
                Optional.ofNullable(secretProperties.get("OAuthClientSecret")),
                refreshTokenGrant ? Optional.of(secretProperties.get("OAuthRefreshToken")) : Optional.empty(),
                config.getOauthScope()));

        ConnectionFactory connectionFactory = new DriverConnectionFactory(
                CDataDriverProvider.loadDriver(config.getDriverClass(), baseConfig.getConnectionUrl()),
                baseConfig.getConnectionUrl(),
                connectionProperties,
                tokenProvider.<CredentialPropertiesProvider>map(provider -> provider).orElseGet(() -> new DefaultCredentialPropertiesProvider(credentialProvider)),
                openTelemetry);
        return new CDataConnectionFactory(connectionFactory, () -> ImmutableList.<String>builder()
                .addAll(secretProperties.values())
                .addAll(tokenProvider.map(CDataOAuthTokenProvider::currentSecrets).orElse(ImmutableList.of()))
                .build());
    }
}
