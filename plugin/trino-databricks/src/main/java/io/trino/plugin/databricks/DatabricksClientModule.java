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
package io.trino.plugin.databricks;

import com.databricks.client.jdbc.Driver;
import com.google.common.collect.ImmutableMultimap;
import com.google.inject.Binder;
import com.google.inject.Module;
import com.google.inject.Provides;
import com.google.inject.Scopes;
import com.google.inject.Singleton;
import io.opentelemetry.api.OpenTelemetry;
import io.trino.plugin.base.security.ReadOnlyAccessControl;
import io.trino.plugin.jdbc.BaseJdbcConfig;
import io.trino.plugin.jdbc.ConnectionFactory;
import io.trino.plugin.jdbc.DriverConnectionFactory;
import io.trino.plugin.jdbc.ForBaseJdbc;
import io.trino.plugin.jdbc.JdbcClient;
import io.trino.plugin.jdbc.JdbcStatisticsConfig;
import io.trino.plugin.jdbc.credential.CredentialProvider;
import io.trino.spi.connector.ConnectorAccessControl;

import java.util.Properties;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.inject.multibindings.OptionalBinder.newOptionalBinder;
import static io.airlift.configuration.ConfigBinder.configBinder;
import static io.trino.plugin.base.JdkCompatibilityChecks.verifyConnectorAccessOpened;
import static io.trino.plugin.base.JdkCompatibilityChecks.verifyConnectorUnsafeAllowed;

public class DatabricksClientModule
        implements Module
{
    @Override
    public void configure(Binder binder)
    {
        // Check reflective access allowed - required by Apache Arrow usage in Databricks JDBC driver
        verifyConnectorAccessOpened(
                binder,
                "databricks",
                ImmutableMultimap.of("java.base", "java.nio"));
        verifyConnectorUnsafeAllowed(binder, "databricks");

        binder.bind(JdbcClient.class).annotatedWith(ForBaseJdbc.class).to(DatabricksClient.class).in(Scopes.SINGLETON);
        configBinder(binder).bindConfig(DatabricksConfig.class);
        configBinder(binder).bindConfig(JdbcStatisticsConfig.class);
        // The connector is read-only. This also denies the system.execute procedure of the base JDBC connector.
        newOptionalBinder(binder, ConnectorAccessControl.class).setBinding().to(ReadOnlyAccessControl.class).in(Scopes.SINGLETON);
    }

    @Provides
    @Singleton
    @ForBaseJdbc
    public static ConnectionFactory connectionFactory(
            BaseJdbcConfig baseConfig,
            DatabricksConfig config,
            CredentialProvider credentialProvider,
            OpenTelemetry openTelemetry)
    {
        // Parameters of the connection URL take precedence over these properties in the driver
        Properties properties = new Properties();
        config.getCatalog().ifPresent(catalog -> properties.setProperty("ConnCatalog", catalog));
        config.getOauthClientId().ifPresent(clientId -> {
            properties.setProperty("AuthMech", "11");
            properties.setProperty("Auth_Flow", "1");
            properties.setProperty("OAuth2ClientId", clientId);
            properties.setProperty("OAuth2Secret", config.getOauthClientSecret().orElseThrow());
        });
        // Pushed down expressions and aggregations rely on errors on overflow and invalid casts
        properties.setProperty("ANSI_MODE", "true");
        properties.setProperty("UserAgentEntry", "Trino");

        Driver driver = new Driver();
        checkArgument(driver.acceptsURL(baseConfig.getConnectionUrl()), "Invalid JDBC URL for Databricks connector");
        return DriverConnectionFactory.builder(driver, baseConfig.getConnectionUrl(), credentialProvider)
                .setConnectionProperties(properties)
                .setOpenTelemetry(openTelemetry)
                .build();
    }
}
