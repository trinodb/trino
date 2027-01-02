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

import io.airlift.configuration.Config;
import io.airlift.configuration.ConfigDescription;
import io.airlift.units.Duration;
import io.airlift.units.MinDuration;
import jakarta.validation.constraints.NotNull;

import static java.util.concurrent.TimeUnit.SECONDS;

public class CoordinatorHighAvailabilityConfig
{
    private boolean enabled;
    private Duration peerRequestTimeout = new Duration(2, SECONDS);
    private Duration admissionLeaseDuration = new Duration(10, SECONDS);

    public boolean isEnabled()
    {
        return enabled;
    }

    @Config("coordinator.high-availability.enabled")
    @ConfigDescription("Run several active coordinators on one pool of workers. Must be the same on every node.")
    public CoordinatorHighAvailabilityConfig setEnabled(boolean enabled)
    {
        this.enabled = enabled;
        return this;
    }

    @NotNull
    @MinDuration("100ms")
    public Duration getPeerRequestTimeout()
    {
        return peerRequestTimeout;
    }

    @Config("coordinator.high-availability.peer-request-timeout")
    @ConfigDescription("Time a cluster-wide view waits for the other coordinators, before it leaves out the ones that did not answer")
    public CoordinatorHighAvailabilityConfig setPeerRequestTimeout(Duration peerRequestTimeout)
    {
        this.peerRequestTimeout = peerRequestTimeout;
        return this;
    }

    @NotNull
    @MinDuration("3s")
    public Duration getAdmissionLeaseDuration()
    {
        return admissionLeaseDuration;
    }

    @Config("coordinator.high-availability.admission-lease-duration")
    @ConfigDescription("Time after which the queries of a coordinator that does not respond no longer count against the resource group limits")
    public CoordinatorHighAvailabilityConfig setAdmissionLeaseDuration(Duration admissionLeaseDuration)
    {
        this.admissionLeaseDuration = admissionLeaseDuration;
        return this;
    }
}
