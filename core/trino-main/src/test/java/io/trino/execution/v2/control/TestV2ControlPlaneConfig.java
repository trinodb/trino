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
package io.trino.execution.v2.control;

import com.google.common.collect.ImmutableMap;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import jakarta.validation.constraints.AssertTrue;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static io.airlift.configuration.testing.ConfigAssertions.assertFullMapping;
import static io.airlift.configuration.testing.ConfigAssertions.assertRecordedDefaults;
import static io.airlift.configuration.testing.ConfigAssertions.recordDefaults;
import static io.airlift.testing.ValidationAssertions.assertFailsValidation;
import static io.airlift.testing.ValidationAssertions.assertValidates;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.concurrent.TimeUnit.SECONDS;

public class TestV2ControlPlaneConfig
{
    @Test
    public void testDefaults()
    {
        assertRecordedDefaults(recordDefaults(V2ControlPlaneConfig.class)
                .setHeartbeatInterval(new Duration(1, SECONDS))
                .setLeaseDuration(new Duration(2, MINUTES))
                .setMaxErrorDuration(new Duration(1, MINUTES))
                .setSessionRotationInterval(new Duration(3, MINUTES))
                .setCreditRefreshInterval(new Duration(50, MILLISECONDS))
                .setTaskInfoUpdateInterval(new Duration(3, SECONDS))
                .setTombstoneDuration(new Duration(15, MINUTES))
                .setSplitsPerTask(16)
                .setAdmissionWait(new Duration(5, SECONDS))
                .setMaxStoredPayloadSize(DataSize.of(256, MEGABYTE)));
    }

    @Test
    public void testExplicitPropertyMappings()
    {
        Map<String, String> properties = ImmutableMap.<String, String>builder()
                .put("experimental.v2-control-plane-heartbeat-interval", "2s")
                .put("experimental.v2-control-plane-lease-duration", "1m")
                .put("experimental.v2-control-plane-max-error-duration", "2m")
                .put("experimental.v2-control-plane-session-rotation-interval", "4m")
                .put("experimental.v2-control-plane-credit-refresh-interval", "20ms")
                .put("experimental.v2-control-plane-task-info-update-interval", "5s")
                .put("experimental.v2-control-plane-tombstone-duration", "30m")
                .put("experimental.v2-control-plane-splits-per-task", "32")
                .put("experimental.v2-control-plane-admission-wait", "1s")
                .put("experimental.v2-control-plane-max-stored-payload-size", "64MB")
                .buildOrThrow();

        V2ControlPlaneConfig expected = new V2ControlPlaneConfig()
                .setHeartbeatInterval(new Duration(2, SECONDS))
                .setLeaseDuration(new Duration(1, MINUTES))
                .setMaxErrorDuration(new Duration(2, MINUTES))
                .setSessionRotationInterval(new Duration(4, MINUTES))
                .setCreditRefreshInterval(new Duration(20, MILLISECONDS))
                .setTaskInfoUpdateInterval(new Duration(5, SECONDS))
                .setTombstoneDuration(new Duration(30, MINUTES))
                .setSplitsPerTask(32)
                .setAdmissionWait(new Duration(1, SECONDS))
                .setMaxStoredPayloadSize(DataSize.of(64, MEGABYTE));

        assertFullMapping(properties, expected);
    }

    @Test
    public void testLeaseOutlastsSeveralHeartbeats()
    {
        assertFailsValidation(
                new V2ControlPlaneConfig()
                        .setHeartbeatInterval(new Duration(1, SECONDS))
                        .setLeaseDuration(new Duration(2, SECONDS)),
                "leaseDurationValid",
                "experimental.v2-control-plane-lease-duration must be at least three times experimental.v2-control-plane-heartbeat-interval",
                AssertTrue.class);

        assertValidates(new V2ControlPlaneConfig()
                .setHeartbeatInterval(new Duration(1, SECONDS))
                .setLeaseDuration(new Duration(3, SECONDS)));
    }
}
