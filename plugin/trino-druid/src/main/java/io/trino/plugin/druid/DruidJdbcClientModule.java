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
package io.trino.plugin.druid;

import com.google.inject.Binder;
import com.google.inject.Module;
import com.google.inject.Provides;
import com.google.inject.Scopes;
import com.google.inject.Singleton;
import io.opentelemetry.api.OpenTelemetry;
import io.trino.plugin.jdbc.BaseJdbcConfig;
import io.trino.plugin.jdbc.ConnectionFactory;
import io.trino.plugin.jdbc.DriverConnectionFactory;
import io.trino.plugin.jdbc.ForBaseJdbc;
import io.trino.plugin.jdbc.JdbcClient;
import io.trino.plugin.jdbc.credential.CredentialProvider;
import io.trino.plugin.jdbc.ptf.Query;
import io.trino.spi.function.table.ConnectorTableFunction;
import org.apache.druid.jdbc.DruidJdbcDriver;

import java.sql.Driver;
import java.util.Properties;

import static com.google.inject.multibindings.Multibinder.newSetBinder;
import static io.airlift.configuration.ConfigBinder.configBinder;
import static org.apache.druid.jdbc.DruidJdbcDriver.CONNECT_STRING_PREFIX;

public class DruidJdbcClientModule
        implements Module
{
    @Override
    public void configure(Binder binder)
    {
        binder.bind(JdbcClient.class).annotatedWith(ForBaseJdbc.class).to(DruidJdbcClient.class).in(Scopes.SINGLETON);
        configBinder(binder).bindConfig(DruidConfig.class);
        newSetBinder(binder, ConnectorTableFunction.class).addBinding().toProvider(Query.class).in(Scopes.SINGLETON);
    }

    @Provides
    @Singleton
    @ForBaseJdbc
    public static ConnectionFactory createConnectionFactory(BaseJdbcConfig config, CredentialProvider credentialProvider, DruidConfig druidConfig, OpenTelemetry openTelemetry)
    {
        Properties connectionProperties = new Properties();

        // Druid can be configured to approximate `count_distinct()` function calls.
        // This behavior could be confusing - we can force Druid to never approximate.
        connectionProperties.setProperty("useApproximateCountDistinct", "false");
        // According to Druid documentation, Druid does not support passing connection context parameters from the
        // JDBC connection string to Druid. These context parameters must be passed using a Properties object instead
        // https://druid.apache.org/docs/latest/api-reference/sql-jdbc/
        if (druidConfig.getExecutionTimeout().isPresent()) {
            // Query timeout in millis, beyond which unfinished queries will be cancelled
            // https://druid.apache.org/docs/latest/querying/query-context-reference/
            connectionProperties.setProperty("timeout", String.valueOf(druidConfig.getExecutionTimeout().get().toMillis()));
        }
        return DriverConnectionFactory.builder(createDriver(config.getConnectionUrl()), config.getConnectionUrl(), credentialProvider)
                .setOpenTelemetry(openTelemetry)
                .setConnectionProperties(connectionProperties)
                .build();
    }

    private static Driver createDriver(String connectionUrl)
    {
        // The Druid JDBC driver uses the stateless SQL API, while the Avatica driver keeps connection state on a Broker
        if (connectionUrl.startsWith(CONNECT_STRING_PREFIX)) {
            return new DruidJdbcDriver();
        }
        return new org.apache.calcite.avatica.remote.Driver();
    }
}
