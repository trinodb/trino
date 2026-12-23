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

import io.airlift.json.JsonCodec;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static io.airlift.json.JsonCodec.mapJsonCodec;
import static io.airlift.testing.ValidationAssertions.assertValidates;
import static java.util.stream.Collectors.joining;
import static org.assertj.core.api.Assertions.assertThat;

/// Keeps `registry/drivers.json` consistent with what the connector accepts, and free of secrets.
final class TestCDataDriverRegistry
{
    private static final JsonCodec<Map<String, Object>> CODEC = mapJsonCodec(String.class, Object.class);
    private static final Set<String> STATUSES = Set.of("listed", "configured", "connected", "validated", "production-ready", "blocked");
    private static final String ENVIRONMENT_REFERENCE = "\\$\\{ENV:[A-Z][A-Z0-9_]*}";

    @Test
    @SuppressWarnings("unchecked")
    void testRegistry()
            throws IOException
    {
        // Maven runs tests in the module directory
        Map<String, Object> registry = CODEC.fromJson(Files.readString(Path.of("registry/drivers.json")));
        assertThat((String) registry.get("registryVersion")).matches("\\d+\\.\\d+\\.\\d+");

        List<Map<String, Object>> drivers = (List<Map<String, Object>>) registry.get("drivers");
        assertThat(drivers).extracting(driver -> driver.get("id")).doesNotHaveDuplicates();
        assertThat(drivers).extracting(driver -> driver.get("name")).doesNotHaveDuplicates();

        for (Map<String, Object> driver : drivers) {
            String id = (String) driver.get("id");
            String status = (String) driver.get("status");
            assertThat(id).as("id").matches("[a-z0-9]+");
            assertThat(status).as("status of %s", id).isIn(STATUSES);

            if (status.equals("blocked")) {
                assertThat((String) driver.get("blockedBy")).as("blockedBy of %s", id).isNotBlank();
            }
            if (status.equals("listed") || !driver.containsKey("driverClass")) {
                // nothing is claimed about a driver that was only seen in the catalog
                assertThat(driver).as("unverified driver %s", id).doesNotContainKeys("driverClass", "jar", "urlPrefix", "template");
                assertThat(status).as("status of %s", id).isIn("listed", "blocked");
                continue;
            }

            assertThat((String) driver.get("evidence")).as("evidence of %s", id).isNotBlank();
            assertThat((String) driver.get("driverClass")).as("driverClass of %s", id).matches(CDataConfig.DRIVER_CLASS_PATTERN);
            assertThat((String) driver.get("jar")).as("jar of %s", id).matches("cdata\\.jdbc\\.[a-z0-9]+\\.jar");
            String urlPrefix = (String) driver.get("urlPrefix");
            assertThat(urlPrefix).as("urlPrefix of %s", id).matches("jdbc:[a-z0-9]+:");

            Map<String, Object> template = (Map<String, Object>) driver.get("template");
            String connectionUrl = (String) template.get("connectionUrl");
            // connection-url is logged, so it must not carry anything secret
            assertThat(connectionUrl).as("connectionUrl of %s", id)
                    .startsWith(urlPrefix)
                    .doesNotContainIgnoringCase("secret")
                    .doesNotContainIgnoringCase("password")
                    .doesNotContainIgnoringCase("token=")
                    .doesNotContainIgnoringCase("key=")
                    .doesNotContain("RTK");
            // secrets are environment variable names, never values
            assertThat(((Map<String, String>) template.get("connectionProperties")).values()).as("connectionProperties of %s", id)
                    .isNotEmpty()
                    .allMatch(variable -> variable.matches("[A-Z][A-Z0-9_]*"));
            // the catalog generated from the template passes the connector's own configuration validation
            Map<String, String> secrets = (Map<String, String>) template.get("connectionProperties");
            CDataConfig config = new CDataConfig()
                    .setDriverClass((String) driver.get("driverClass"))
                    .setConnectionProperties(secrets.keySet().stream().map(name -> name + "=value").collect(joining(";")));
            Map<String, String> catalogProperties = (Map<String, String>) driver.getOrDefault("catalogProperties", Map.of());
            if (catalogProperties.containsKey("cdata.oauth.token-url")) {
                config.setOauthTokenUrl(URI.create("https://example.com/oauth/tokens"));
            }
            assertValidates(config);
            assertThat(config.parseConnectionProperties().keySet()).as("connectionProperties of %s", id).isEqualTo(secrets.keySet());
            assertThat(catalogProperties.keySet()).as("catalogProperties of %s", id).allMatch(name -> name.startsWith("cdata.oauth."));

            // every variable of the URL has an example value
            assertThat(connectionUrl.replaceAll(ENVIRONMENT_REFERENCE, "")).as("connectionUrl of %s", id).doesNotContain("$");
            Map<String, String> environment = (Map<String, String>) template.get("env");
            for (String name : environment.keySet()) {
                if (!((Map<String, String>) driver.getOrDefault("catalogProperties", Map.of())).toString().contains(name)) {
                    assertThat(connectionUrl).as("connectionUrl of %s", id).contains("${ENV:" + name + "}");
                }
            }
        }
    }
}
