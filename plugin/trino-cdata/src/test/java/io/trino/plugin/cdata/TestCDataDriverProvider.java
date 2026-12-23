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

import cdata.jdbc.testing.TestingDriver;
import org.junit.jupiter.api.Test;

import static io.trino.plugin.cdata.CDataDriverProvider.loadDriver;
import static io.trino.spi.StandardErrorCode.CONFIGURATION_INVALID;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static org.assertj.core.api.Assertions.assertThat;

final class TestCDataDriverProvider
{
    @Test
    void testLoadDriver()
    {
        assertThat(loadDriver("cdata.jdbc.testing.TestingDriver", "jdbc:cdatatesting:test")).isInstanceOf(TestingDriver.class);
    }

    @Test
    void testDriverOutsideCDataNamespace()
    {
        // on the class path, but must not be loadable through the connector
        assertTrinoExceptionThrownBy(() -> loadDriver("org.h2.Driver", "jdbc:h2:mem:test"))
                .hasErrorCode(CONFIGURATION_INVALID)
                .hasMessage("Driver class org.h2.Driver is not a CData JDBC driver class");
    }

    @Test
    void testDriverNotInstalled()
    {
        assertTrinoExceptionThrownBy(() -> loadDriver("cdata.jdbc.zendesk.ZendeskDriver", "jdbc:zendesk:"))
                .hasErrorCode(CONFIGURATION_INVALID)
                .hasMessage("CData JDBC driver class cdata.jdbc.zendesk.ZendeskDriver not found. Copy the licensed driver JAR into the cdata plugin directory on every Trino node");
    }

    @Test
    void testNotADriver()
    {
        assertTrinoExceptionThrownBy(() -> loadDriver("cdata.jdbc.testing.NotADriver", "jdbc:cdatatesting:test"))
                .hasErrorCode(CONFIGURATION_INVALID)
                .hasMessage("Class cdata.jdbc.testing.NotADriver is not a JDBC driver");
    }

    @Test
    void testUrlNotAcceptedIsReportedWithoutConnectionDetails()
    {
        assertTrinoExceptionThrownBy(() -> loadDriver("cdata.jdbc.testing.TestingDriver", "jdbc:zendesk:URL=https://example.zendesk.com;OAuthAccessToken=secret-token"))
                .hasErrorCode(CONFIGURATION_INVALID)
                .hasMessage("Driver cdata.jdbc.testing.TestingDriver does not accept connection-url starting with 'jdbc:zendesk:'");
    }
}
