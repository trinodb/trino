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
import io.airlift.units.Duration;
import io.trino.plugin.salesforce.SalesforceConfig.AuthType;
import io.trino.plugin.salesforce.SalesforceConfig.QueryMode;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.net.URI;
import java.util.Map;

import static io.airlift.configuration.testing.ConfigAssertions.assertFullMapping;
import static io.airlift.configuration.testing.ConfigAssertions.assertRecordedDefaults;
import static io.airlift.configuration.testing.ConfigAssertions.recordDefaults;
import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;

final class TestSalesforceConfig
{
    @Test
    void testDefaults()
    {
        assertRecordedDefaults(recordDefaults(SalesforceConfig.class)
                .setInstanceUrl(null)
                .setApiVersion("62.0")
                .setAuthType(AuthType.OAUTH2)
                .setClientId(null)
                .setClientSecret(null)
                .setAccessToken(null)
                .setTokenUrl(null)
                .setJwtUsername(null)
                .setJwtPrivateKeyFile(null)
                .setJwtAudience("https://login.salesforce.com")
                .setQueryMode(QueryMode.AUTO)
                .setQueryTimeout(new Duration(30, MINUTES))
                .setMaxRetries(3)
                .setRetryBackoff(new Duration(1, SECONDS))
                .setApiUsageThreshold(1.0)
                .setMetadataCacheTtl(new Duration(10, MINUTES))
                .setMetadataCacheMaximumSize(10_000)
                .setRestBatchSize(2000)
                .setBulkRowThreshold(100_000)
                .setBulkPollInterval(new Duration(2, SECONDS))
                .setBulkResultsPageSize(10_000)
                .setGroupByPushdownEnabled(false));
    }

    @Test
    void testExplicitPropertyMappings()
    {
        Map<String, String> properties = ImmutableMap.<String, String>builder()
                .put("salesforce.instance-url", "https://example.my.salesforce.com")
                .put("salesforce.api-version", "60.0")
                .put("salesforce.auth-type", "JWT")
                .put("salesforce.client-id", "client")
                .put("salesforce.client-secret", "secret")
                .put("salesforce.access-token", "token")
                .put("salesforce.oauth.token-url", "https://test.salesforce.com/services/oauth2/token")
                .put("salesforce.jwt.username", "user@example.com")
                .put("salesforce.jwt.private-key-file", "/etc/trino/salesforce.pem")
                .put("salesforce.jwt.audience", "https://test.salesforce.com")
                .put("salesforce.query-mode", "BULK")
                .put("salesforce.query-timeout", "5m")
                .put("salesforce.max-retries", "5")
                .put("salesforce.retry-backoff", "3s")
                .put("salesforce.api-usage-threshold", "0.8")
                .put("salesforce.metadata.cache-ttl", "1m")
                .put("salesforce.metadata.cache-maximum-size", "50")
                .put("salesforce.rest.batch-size", "500")
                .put("salesforce.bulk.row-threshold", "1000")
                .put("salesforce.bulk.poll-interval", "10s")
                .put("salesforce.bulk.results-page-size", "5000")
                .put("salesforce.group-by-pushdown.enabled", "true")
                .buildOrThrow();

        SalesforceConfig expected = new SalesforceConfig()
                .setInstanceUrl(URI.create("https://example.my.salesforce.com"))
                .setApiVersion("60.0")
                .setAuthType(AuthType.JWT)
                .setClientId("client")
                .setClientSecret("secret")
                .setAccessToken("token")
                .setTokenUrl(URI.create("https://test.salesforce.com/services/oauth2/token"))
                .setJwtUsername("user@example.com")
                .setJwtPrivateKeyFile(new File("/etc/trino/salesforce.pem"))
                .setJwtAudience("https://test.salesforce.com")
                .setQueryMode(QueryMode.BULK)
                .setQueryTimeout(new Duration(5, MINUTES))
                .setMaxRetries(5)
                .setRetryBackoff(new Duration(3, SECONDS))
                .setApiUsageThreshold(0.8)
                .setMetadataCacheTtl(new Duration(1, MINUTES))
                .setMetadataCacheMaximumSize(50)
                .setRestBatchSize(500)
                .setBulkRowThreshold(1000)
                .setBulkPollInterval(new Duration(10, SECONDS))
                .setBulkResultsPageSize(5000)
                .setGroupByPushdownEnabled(true);

        assertFullMapping(properties, expected);
    }

    @Test
    void testValidation()
    {
        SalesforceConfig config = new SalesforceConfig().setInstanceUrl(URI.create("https://example.my.salesforce.com"));
        assertThat(config.isEndpointsSecure()).isTrue();
        // credentials must not travel in plain text
        assertThat(config.setInstanceUrl(URI.create("http://example.my.salesforce.com")).isEndpointsSecure()).isFalse();
        assertThat(config.setInstanceUrl(URI.create("http://localhost:8080")).isEndpointsSecure()).isTrue();
        assertThat(config.setTokenUrl(URI.create("http://login.example.com/token")).isEndpointsSecure()).isFalse();

        assertThat(config.isClientCredentialsValid()).isFalse();
        assertThat(config.setClientId("client").setClientSecret("secret").isClientCredentialsValid()).isTrue();
        assertThat(config.setAuthType(AuthType.JWT).isJwtValid()).isFalse();
        assertThat(config.setJwtUsername("user").setJwtPrivateKeyFile(new File("key.pem")).isJwtValid()).isTrue();
        assertThat(config.setAuthType(AuthType.ACCESS_TOKEN).isAccessTokenValid()).isFalse();
        assertThat(config.setAccessToken("token").isAccessTokenValid()).isTrue();
    }
}
