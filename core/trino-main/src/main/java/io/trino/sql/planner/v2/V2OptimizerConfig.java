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
package io.trino.sql.planner.v2;

import io.airlift.configuration.Config;
import io.airlift.configuration.ConfigDescription;
import io.airlift.configuration.ConfigHidden;

/**
 * Configures the V2 optimizer. Only a cluster that enables V2 has these properties.
 */
public class V2OptimizerConfig
{
    private boolean enabled;

    public boolean isEnabled()
    {
        return enabled;
    }

    @ConfigHidden
    @Config("experimental.v2-optimizer.enabled")
    @ConfigDescription("Plan joins, aggregations and exchanges together with the cost-based V2 optimizer")
    public V2OptimizerConfig setEnabled(boolean enabled)
    {
        this.enabled = enabled;
        return this;
    }
}
