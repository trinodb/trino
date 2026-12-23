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
import io.airlift.units.Duration;
import io.trino.plugin.cdata.CDataOAuthTokenProvider.ClientAuthentication;
import io.trino.plugin.cdata.CDataOAuthTokenProvider.GrantType;
import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.util.Map;
import java.util.Optional;

import static io.airlift.configuration.testing.ConfigAssertions.assertFullMapping;
import static io.airlift.configuration.testing.ConfigAssertions.assertRecordedDefaults;
import static io.airlift.configuration.testing.ConfigAssertions.recordDefaults;
import static io.airlift.testing.ValidationAssertions.assertFailsValidation;
import static io.airlift.testing.ValidationAssertions.assertValidates;
import static java.util.concurrent.TimeUnit.MINUTES;
import static org.assertj.core.api.Assertions.assertThat;

final class TestCDataConfig
{
    @Test
    void testDefaults()
    {
        assertRecordedDefaults(recordDefaults(CDataConfig.class)
                .setDriverClass(null)
                .setConnectionProperties("")
                .setPredicatePushdownEnabled(true)
                .setLimitPushdownEnabled(true)
                .setFetchSize(null)
                .setQueryTimeout(null)
                .setOauthTokenUrl(null)
                .setOauthScope(null)
                .setOauthGrantType(GrantType.CLIENT_CREDENTIALS)
                .setOauthClientAuthentication(ClientAuthentication.BODY));
    }

    @Test
    void testExplicitPropertyMappings()
    {
        Map<String, String> properties = ImmutableMap.<String, String>builder()
                .put("cdata.driver-class", "cdata.jdbc.zendesk.ZendeskDriver")
                .put("cdata.connection-properties", "OAuthClientId=id;OAuthRefreshToken=abc;RTK=xyz")
                .put("cdata.predicate-pushdown.enabled", "false")
                .put("cdata.limit-pushdown.enabled", "false")
                .put("cdata.fetch-size", "500")
                .put("cdata.query-timeout", "2m")
                .put("cdata.oauth.token-url", "https://example.zendesk.com/oauth/tokens")
                .put("cdata.oauth.scope", "read")
                .put("cdata.oauth.grant-type", "REFRESH_TOKEN")
                .put("cdata.oauth.client-authentication", "BASIC")
                .buildOrThrow();

        CDataConfig expected = new CDataConfig()
                .setDriverClass("cdata.jdbc.zendesk.ZendeskDriver")
                .setConnectionProperties("OAuthClientId=id;OAuthRefreshToken=abc;RTK=xyz")
                .setPredicatePushdownEnabled(false)
                .setLimitPushdownEnabled(false)
                .setFetchSize(500)
                .setQueryTimeout(new Duration(2, MINUTES))
                .setOauthTokenUrl(URI.create("https://example.zendesk.com/oauth/tokens"))
                .setOauthScope("read")
                .setOauthGrantType(GrantType.REFRESH_TOKEN)
                .setOauthClientAuthentication(ClientAuthentication.BASIC);

        assertFullMapping(properties, expected);
    }

    @Test
    void testDriverClassValidation()
    {
        assertValidates(new CDataConfig().setDriverClass("cdata.jdbc.zendesk.ZendeskDriver"));
        assertValidates(new CDataConfig().setDriverClass("cdata.jdbc.salesforce.SalesforceDriver"));

        assertFailsValidation(new CDataConfig(), "driverClass", "must not be null", NotNull.class);
        for (String driverClass : new String[] {"org.h2.Driver", "com.example.cdata.jdbc.zendesk.ZendeskDriver", "cdata.jdbc.zendesk.ZendeskDriver$Inner", "cdata.jdbc.ZendeskDriver", "cdata.jdbc.zendesk.Helper"}) {
            assertFailsValidation(
                    new CDataConfig().setDriverClass(driverClass),
                    "driverClass",
                    "must be a CData JDBC driver class, for example cdata.jdbc.zendesk.ZendeskDriver",
                    Pattern.class);
        }
    }

    @Test
    void testConnectionProperties()
    {
        assertThat(config().parseConnectionProperties()).isEmpty();
        // a value may contain '=', and properties with an empty value are skipped
        assertThat(config().setConnectionProperties(" OAuthAccessToken = a=b ;OAuthRefreshToken=;; RTK=xyz;").parseConnectionProperties())
                .isEqualTo(ImmutableMap.of("OAuthAccessToken", "a=b", "RTK", "xyz"));

        for (String malformed : new String[] {"secret-without-name", "=secret", "RTK=a;RTK=b"}) {
            assertFailsValidation(
                    config().setConnectionProperties(malformed),
                    "connectionPropertiesValid",
                    "cdata.connection-properties must be a semicolon separated list of Name=Value pairs with unique names",
                    AssertTrue.class);
        }
    }

    @Test
    void testOauthTokenUrl()
    {
        URI tokenUrl = URI.create("https://example.zendesk.com/oauth/tokens");
        assertValidates(config().setOauthTokenUrl(tokenUrl).setConnectionProperties("OAuthClientId=id;OAuthClientSecret=secret"));
        assertValidates(config().setOauthTokenUrl(tokenUrl).setOauthGrantType(GrantType.REFRESH_TOKEN).setConnectionProperties("OAuthClientId=id;OAuthRefreshToken=refresh"));

        for (CDataConfig invalid : new CDataConfig[] {
                config().setOauthTokenUrl(tokenUrl),
                config().setOauthTokenUrl(tokenUrl).setConnectionProperties("OAuthClientId=id"),
                config().setOauthTokenUrl(tokenUrl).setOauthGrantType(GrantType.REFRESH_TOKEN).setConnectionProperties("OAuthClientId=id;OAuthClientSecret=secret"),
                config().setOauthTokenUrl(tokenUrl).setConnectionProperties("OAuthClientId=id;OAuthClientSecret=secret;OAuthAccessToken=token"),
                config().setOauthTokenUrl(URI.create("http://example.zendesk.com/oauth/tokens")).setConnectionProperties("OAuthClientId=id;OAuthClientSecret=secret"),
        }) {
            assertFailsValidation(
                    invalid,
                    "oauthTokenUrlValid",
                    "cdata.oauth.token-url must be an https URL, and requires OAuthClientId but no OAuthAccessToken in cdata.connection-properties, with OAuthClientSecret for the client credentials grant, or OAuthRefreshToken for the refresh token grant",
                    AssertTrue.class);
        }
    }

    @Test
    void testLimits()
    {
        assertFailsValidation(config().setFetchSize(0), "fetchSize", "must be greater than or equal to 1", Min.class);
        assertThat(config().setFetchSize(1).getFetchSize()).isEqualTo(Optional.of(1));
    }

    private static CDataConfig config()
    {
        return new CDataConfig().setDriverClass("cdata.jdbc.zendesk.ZendeskDriver");
    }
}
