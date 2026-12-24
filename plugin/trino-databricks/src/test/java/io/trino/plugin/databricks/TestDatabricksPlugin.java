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

import com.google.common.collect.ImmutableMap;
import io.trino.spi.connector.ConnectorFactory;
import io.trino.testing.TestingConnectorContext;
import org.junit.jupiter.api.Test;

import static com.google.common.collect.Iterables.getOnlyElement;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestDatabricksPlugin
{
    // No connection is opened when a catalog is created, so that an unreachable warehouse does not block the server start
    @Test
    void testCreateConnector()
    {
        connectorFactory().create(
                        "test",
                        ImmutableMap.of(
                                "connection-url", "jdbc:databricks://example.cloud.databricks.com:443;httpPath=/sql/1.0/warehouses/0123456789abcdef;AuthMech=3",
                                "connection-user", "token",
                                "connection-password", "not-a-token",
                                "databricks.catalog", "main"),
                        new TestingConnectorContext())
                .shutdown();
    }

    @Test
    void testOtherDriverUrlIsRejected()
    {
        assertThatThrownBy(() -> connectorFactory().create("test", ImmutableMap.of("connection-url", "jdbc:h2:mem:test"), new TestingConnectorContext()))
                .hasMessageContaining("Invalid JDBC URL for Databricks connector");
    }

    @Test
    void testSecretIsNotReportedForInvalidConfiguration()
    {
        assertThatThrownBy(() -> connectorFactory().create(
                "test",
                ImmutableMap.of(
                        "connection-url", "jdbc:databricks://example.cloud.databricks.com:443;httpPath=/sql/1.0/warehouses/0123456789abcdef",
                        "databricks.oauth.client-secret", "top-secret-value"),
                new TestingConnectorContext()))
                .hasMessageContaining("must be set together")
                .hasMessageNotContaining("top-secret-value");
    }

    private static ConnectorFactory connectorFactory()
    {
        return getOnlyElement(new DatabricksPlugin().getConnectorFactories());
    }
}
