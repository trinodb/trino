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
package io.trino.server.ha;

import com.google.common.collect.ImmutableMap;
import io.airlift.units.Duration;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static io.airlift.configuration.testing.ConfigAssertions.assertFullMapping;
import static io.airlift.configuration.testing.ConfigAssertions.assertRecordedDefaults;
import static io.airlift.configuration.testing.ConfigAssertions.recordDefaults;
import static java.util.concurrent.TimeUnit.SECONDS;

class TestCoordinatorHighAvailabilityConfig
{
    @Test
    void testDefaults()
    {
        assertRecordedDefaults(recordDefaults(CoordinatorHighAvailabilityConfig.class)
                .setEnabled(false)
                .setPeerRequestTimeout(new Duration(2, SECONDS))
                .setAdmissionLeaseDuration(new Duration(10, SECONDS)));
    }

    @Test
    void testExplicitPropertyMappings()
    {
        Map<String, String> properties = ImmutableMap.<String, String>builder()
                .put("coordinator.high-availability.enabled", "true")
                .put("coordinator.high-availability.peer-request-timeout", "5s")
                .put("coordinator.high-availability.admission-lease-duration", "20s")
                .buildOrThrow();

        CoordinatorHighAvailabilityConfig expected = new CoordinatorHighAvailabilityConfig()
                .setEnabled(true)
                .setPeerRequestTimeout(new Duration(5, SECONDS))
                .setAdmissionLeaseDuration(new Duration(20, SECONDS));

        assertFullMapping(properties, expected);
    }
}
