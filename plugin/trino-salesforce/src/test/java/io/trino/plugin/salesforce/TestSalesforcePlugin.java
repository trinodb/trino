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

import com.google.common.collect.ImmutableMap;
import io.trino.spi.connector.ConnectorFactory;
import io.trino.testing.TestingConnectorContext;
import org.junit.jupiter.api.Test;

import static com.google.common.collect.Iterables.getOnlyElement;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestSalesforcePlugin
{
    @Test
    void testCreateConnector()
    {
        ConnectorFactory factory = getOnlyElement(new SalesforcePlugin().getConnectorFactories());
        // no request is sent to Salesforce when a catalog is created
        factory.create(
                        "test",
                        ImmutableMap.of(
                                "salesforce.instance-url", "https://example.my.salesforce.com",
                                "salesforce.auth-type", "oauth2",
                                "salesforce.client-id", "client",
                                "salesforce.client-secret", "secret",
                                "salesforce.query-mode", "AUTO"),
                        new TestingConnectorContext())
                .shutdown();
    }

    @Test
    void testInsecureInstanceUrl()
    {
        ConnectorFactory factory = getOnlyElement(new SalesforcePlugin().getConnectorFactories());
        assertThatThrownBy(() -> factory.create(
                "test",
                ImmutableMap.of(
                        "salesforce.instance-url", "http://example.my.salesforce.com",
                        "salesforce.client-id", "client",
                        "salesforce.client-secret", "secret"),
                new TestingConnectorContext()))
                .hasMessageContaining("must use https");
    }
}
