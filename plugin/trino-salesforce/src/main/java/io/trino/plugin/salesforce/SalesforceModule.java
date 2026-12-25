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
package io.trino.plugin.salesforce;

import com.google.inject.Binder;
import com.google.inject.Module;
import com.google.inject.Scopes;
import io.airlift.units.DataSize;

import static io.airlift.configuration.ConfigBinder.configBinder;
import static io.airlift.http.client.HttpClientBinder.httpClientBinder;
import static io.airlift.units.DataSize.Unit.GIGABYTE;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static org.weakref.jmx.guice.ExportBinder.newExporter;

public class SalesforceModule
        implements Module
{
    @Override
    public void configure(Binder binder)
    {
        configBinder(binder).bindConfig(SalesforceConfig.class);

        // Connection pool size and timeouts are set with the salesforce.http-client.* properties
        httpClientBinder(binder).bindHttpClient("salesforce", ForSalesforce.class)
                .withConfigDefaults(config -> config
                        // The query is part of the URI, which Salesforce accepts up to 16 kB
                        .setMaxRequestHeaderSize(DataSize.of(32, KILOBYTE))
                        // A page of records with long text is larger than the default of 16 MB. It is parsed as it arrives
                        .setMaxResponseContentLength(DataSize.of(1, GIGABYTE)));

        binder.bind(SalesforceStats.class).in(Scopes.SINGLETON);
        newExporter(binder).export(SalesforceStats.class).withGeneratedName();
        binder.bind(SalesforceAuthenticator.class).in(Scopes.SINGLETON);
        binder.bind(SalesforceClient.class).in(Scopes.SINGLETON);
        binder.bind(SalesforceMetadata.class).in(Scopes.SINGLETON);
        binder.bind(SalesforceSplitManager.class).in(Scopes.SINGLETON);
        binder.bind(SalesforcePageSourceProvider.class).in(Scopes.SINGLETON);
        binder.bind(SalesforceConnector.class).in(Scopes.SINGLETON);
    }
}
