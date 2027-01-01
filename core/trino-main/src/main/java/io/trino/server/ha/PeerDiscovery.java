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

import com.google.inject.Inject;
import io.trino.node.InternalNodeManager;
import io.trino.server.StartupStatus;

import java.time.Duration;

import static java.util.Objects.requireNonNull;

/**
 * Tells how much a coordinator that just started knows about the other coordinators. They announce themselves only
 * after this coordinator completed its startup, so it must not conclude from an unknown coordinator that it is gone.
 */
public class PeerDiscovery
{
    // Coordinators are announced and polled every five seconds
    static final Duration DISCOVERY_TIME = Duration.ofSeconds(15);

    private final StartupStatus startupStatus;
    private final InternalNodeManager nodeManager;

    @Inject
    public PeerDiscovery(StartupStatus startupStatus, InternalNodeManager nodeManager)
    {
        this.startupStatus = requireNonNull(startupStatus, "startupStatus is null");
        this.nodeManager = requireNonNull(nodeManager, "nodeManager is null");
    }

    /**
     * Returns whether every coordinator had the time to become known.
     */
    public boolean isComplete()
    {
        return startupStatus.isStartupCompleteFor(DISCOVERY_TIME);
    }

    /**
     * Returns whether clients can use this coordinator. Before that, it cannot find the queries of the other
     * coordinators, and it does not know where new queries can run.
     */
    public boolean isReady()
    {
        return isComplete() || (startupStatus.isStartupComplete() && !nodeManager.getPeerCoordinators().isEmpty());
    }
}
