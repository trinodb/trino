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

import com.google.common.collect.ImmutableMap;
import io.trino.spi.Plugin;
import io.trino.spi.connector.ConnectorFactory;
import io.trino.testing.TestingConnectorContext;
import org.junit.jupiter.api.Test;

import static com.google.common.collect.Iterables.getOnlyElement;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestCDataPlugin
{
    @Test
    void testCreateConnector()
    {
        connectorFactory().create(
                        "test",
                        ImmutableMap.of(
                                "cdata.driver-class", "cdata.jdbc.testing.TestingDriver",
                                "connection-url", "jdbc:cdatatesting:plugin"),
                        new TestingConnectorContext())
                .shutdown();
    }

    @Test
    void testDriverClassIsRequired()
    {
        assertThatThrownBy(() -> connectorFactory().create("test", ImmutableMap.of("connection-url", "jdbc:cdatatesting:plugin"), new TestingConnectorContext()))
                .hasMessageContaining("cdata.driver-class");
    }

    @Test
    void testArbitraryDriverIsRejected()
    {
        assertThatThrownBy(() -> connectorFactory().create(
                "test",
                ImmutableMap.of(
                        "cdata.driver-class", "org.h2.Driver",
                        "connection-url", "jdbc:h2:mem:plugin"),
                new TestingConnectorContext()))
                .hasMessageContaining("must be a CData JDBC driver class");
    }

    @Test
    void testSecretsAreNotReportedForInvalidConfiguration()
    {
        assertThatThrownBy(() -> connectorFactory().create(
                "test",
                ImmutableMap.of(
                        "cdata.driver-class", "cdata.jdbc.testing.TestingDriver",
                        "cdata.connection-properties", "secret-without-name",
                        "connection-url", "jdbc:cdatatesting:plugin"),
                new TestingConnectorContext()))
                .hasMessageContaining("cdata.connection-properties must be a semicolon separated list")
                .hasMessageNotContaining("secret-without-name");
    }

    private static ConnectorFactory connectorFactory()
    {
        Plugin plugin = new CDataPlugin();
        return getOnlyElement(plugin.getConnectorFactories());
    }
}
