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
package io.trino.filesystem.oci;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.airlift.units.MaxDataSize;
import io.airlift.units.MinDataSize;
import io.airlift.units.MinDuration;
import io.trino.filesystem.oci.OciFileSystemConfig.AuthType;
import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static io.airlift.configuration.testing.ConfigAssertions.assertFullMapping;
import static io.airlift.configuration.testing.ConfigAssertions.assertRecordedDefaults;
import static io.airlift.configuration.testing.ConfigAssertions.recordDefaults;
import static io.airlift.testing.ValidationAssertions.assertFailsValidation;
import static io.airlift.testing.ValidationAssertions.assertValidates;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static java.util.concurrent.TimeUnit.SECONDS;

final class TestOciFileSystemConfig
{
    @Test
    void testDefaults()
    {
        assertRecordedDefaults(recordDefaults(OciFileSystemConfig.class)
                .setAuthType(null)
                .setNamespace(null)
                .setRegion(null)
                .setEndpoint(null)
                .setStreamingPartSize(DataSize.of(32, MEGABYTE))
                .setMaxConnections(500)
                .setConnectTimeout(new Duration(10, SECONDS))
                .setReadTimeout(new Duration(60, SECONDS)));
    }

    @Test
    void testExplicitPropertyMappings()
    {
        Map<String, String> properties = ImmutableMap.<String, String>builder()
                .put("oci.auth-type", "api_key")
                .put("oci.namespace", "namespace")
                .put("oci.region", "me-dubai-1")
                .put("oci.streaming.part-size", "42MB")
                .put("oci.max-connections", "42")
                .put("oci.connect-timeout", "42s")
                .put("oci.read-timeout", "43s")
                .buildOrThrow();

        OciFileSystemConfig expected = new OciFileSystemConfig()
                .setAuthType(AuthType.API_KEY)
                .setNamespace("namespace")
                .setRegion("me-dubai-1")
                .setStreamingPartSize(DataSize.of(42, MEGABYTE))
                .setMaxConnections(42)
                .setConnectTimeout(new Duration(42, SECONDS))
                .setReadTimeout(new Duration(43, SECONDS));
        assertFullMapping(properties, expected, ImmutableSet.of("oci.endpoint"));

        assertFullMapping(
                ImmutableMap.of("oci.auth-type", "api_key", "oci.endpoint", "http://localhost:4599"),
                new OciFileSystemConfig()
                        .setAuthType(AuthType.API_KEY)
                        .setEndpoint("http://localhost:4599"),
                ImmutableSet.of("oci.namespace", "oci.region", "oci.streaming.part-size", "oci.max-connections", "oci.connect-timeout", "oci.read-timeout"));
    }

    @Test
    void testValidation()
    {
        assertFailsValidation(
                new OciFileSystemConfig(),
                "authType",
                "must not be null",
                NotNull.class);

        assertFailsValidation(
                new OciFileSystemConfig()
                        .setAuthType(AuthType.WORKLOAD_IDENTITY)
                        .setRegion("me-dubai-1")
                        .setEndpoint("http://localhost:4599"),
                "regionAndEndpointExclusive",
                "At most one of oci.region and oci.endpoint can be set",
                AssertTrue.class);

        assertFailsValidation(
                new OciFileSystemConfig()
                        .setAuthType(AuthType.API_KEY),
                "apiKeyRegionValid",
                "Either oci.region or oci.endpoint must be set when oci.auth-type is API_KEY",
                AssertTrue.class);

        assertValidates(new OciFileSystemConfig()
                .setAuthType(AuthType.WORKLOAD_IDENTITY)
                .setNamespace("acme-dev"));

        assertFailsValidation(
                new OciFileSystemConfig()
                        .setAuthType(AuthType.WORKLOAD_IDENTITY)
                        .setNamespace("BadNamespace"),
                "namespace",
                "must match \"[a-z0-9-]+\"",
                Pattern.class);

        assertFailsValidation(
                new OciFileSystemConfig()
                        .setAuthType(AuthType.WORKLOAD_IDENTITY)
                        .setStreamingPartSize(DataSize.of(4, MEGABYTE)),
                "streamingPartSize",
                "must be greater than or equal to 5MB",
                MinDataSize.class);

        assertFailsValidation(
                new OciFileSystemConfig()
                        .setAuthType(AuthType.WORKLOAD_IDENTITY)
                        .setStreamingPartSize(DataSize.of(257, MEGABYTE)),
                "streamingPartSize",
                "must be less than or equal to 256MB",
                MaxDataSize.class);

        assertFailsValidation(
                new OciFileSystemConfig()
                        .setAuthType(AuthType.WORKLOAD_IDENTITY)
                        .setMaxConnections(0),
                "maxConnections",
                "must be greater than or equal to 1",
                Min.class);

        assertFailsValidation(
                new OciFileSystemConfig()
                        .setAuthType(AuthType.WORKLOAD_IDENTITY)
                        .setConnectTimeout(new Duration(0, SECONDS)),
                "connectTimeout",
                "must be greater than or equal to 1ms",
                MinDuration.class);

        assertFailsValidation(
                new OciFileSystemConfig()
                        .setAuthType(AuthType.WORKLOAD_IDENTITY)
                        .setReadTimeout(new Duration(0, SECONDS)),
                "readTimeout",
                "must be greater than or equal to 1ms",
                MinDuration.class);
    }
}
