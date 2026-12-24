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
import org.junit.jupiter.api.Test;

import java.util.Map;

import static io.airlift.configuration.testing.ConfigAssertions.assertFullMapping;
import static io.airlift.configuration.testing.ConfigAssertions.assertRecordedDefaults;
import static io.airlift.configuration.testing.ConfigAssertions.recordDefaults;
import static io.airlift.testing.ValidationAssertions.assertFailsValidation;
import static io.airlift.testing.ValidationAssertions.assertValidates;

final class TestDatabricksConfig
{
    @Test
    void testDefaults()
    {
        assertRecordedDefaults(recordDefaults(DatabricksConfig.class)
                .setCatalog(null)
                .setOauthClientId(null)
                .setOauthClientSecret(null));
    }

    @Test
    void testExplicitPropertyMappings()
    {
        Map<String, String> properties = ImmutableMap.<String, String>builder()
                .put("databricks.catalog", "main")
                .put("databricks.oauth.client-id", "client")
                .put("databricks.oauth.client-secret", "secret")
                .buildOrThrow();

        DatabricksConfig expected = new DatabricksConfig()
                .setCatalog("main")
                .setOauthClientId("client")
                .setOauthClientSecret("secret");

        assertFullMapping(properties, expected);
    }

    @Test
    void testValidation()
    {
        assertValidates(new DatabricksConfig());
        assertValidates(new DatabricksConfig().setOauthClientId("client").setOauthClientSecret("secret"));
        assertFailsValidation(
                new DatabricksConfig().setOauthClientId("client"),
                "oauthConfigurationValid",
                "databricks.oauth.client-id and databricks.oauth.client-secret must be set together",
                jakarta.validation.constraints.AssertTrue.class);
    }
}
