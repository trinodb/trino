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

import com.google.inject.Binder;
import io.airlift.configuration.AbstractConfigurationAwareModule;
import io.airlift.units.Duration;
import io.trino.execution.TaskManagerConfig;
import io.trino.execution.scheduler.NodeSchedulerConfig;
import io.trino.execution.v2.control.V2ControlPlaneConfig;

import static io.airlift.configuration.ConfigBinder.configBinder;
import static java.util.concurrent.TimeUnit.SECONDS;

/**
 * Settings every node needs when several coordinators share the workers.
 */
public class CoordinatorHighAvailabilityModule
        extends AbstractConfigurationAwareModule
{
    // The surviving coordinators need the memory of a dead coordinator's tasks soon
    private static final Duration DEAD_COORDINATOR_TIMEOUT = new Duration(15, SECONDS);

    @Override
    protected void setup(Binder binder)
    {
        if (!buildConfigObject(CoordinatorHighAvailabilityConfig.class).isEnabled()) {
            return;
        }

        configBinder(binder).bindConfigDefaults(TaskManagerConfig.class, config -> config.setClientTimeout(DEAD_COORDINATOR_TIMEOUT));
        configBinder(binder).bindConfigDefaults(V2ControlPlaneConfig.class, config -> config.setLeaseDuration(DEAD_COORDINATOR_TIMEOUT));
        // A coordinator must not lose tasks of the other coordinators when it stops
        configBinder(binder).bindConfigDefaults(NodeSchedulerConfig.class, config -> config.setIncludeCoordinator(false));
    }
}
