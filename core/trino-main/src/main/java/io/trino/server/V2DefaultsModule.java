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
package io.trino.server;

import com.google.inject.Binder;
import io.airlift.configuration.AbstractConfigurationAwareModule;
import io.trino.FeaturesConfig;
import io.trino.execution.DynamicFilterConfig;
import io.trino.execution.TaskManagerConfig;
import io.trino.memory.MemoryManagerConfig;
import io.trino.memory.NodeMemoryConfig;
import io.trino.sql.planner.OptimizerConfig;
import io.trino.type.LikeLibrary;

import static io.airlift.configuration.ConfigBinder.configBinder;
import static io.trino.execution.DynamicFilterConfig.DynamicFilterWaitPolicy.ADAPTIVE;
import static io.trino.memory.NodeMemoryConfig.V2BudgetMode.ELASTIC;
import static io.trino.sql.analyzer.RegexLibrary.REGULATOR;

/**
 * Changes the defaults of a cluster that runs tasks on V2. Every property that is configured keeps its configured value,
 * and a cluster without V2 keeps the defaults of the configuration classes.
 * <p>
 * The streaming exchange protocol stays off, because the memory budget of a query does not bound the pages it buffers.
 */
public class V2DefaultsModule
        extends AbstractConfigurationAwareModule
{
    @Override
    protected void setup(Binder binder)
    {
        TaskManagerConfig taskManagerConfig = buildConfigObject(TaskManagerConfig.class);
        // V2 runs tasks only with the thread-per-driver scheduler
        if (!taskManagerConfig.isV2ExecutionEnabled() || !taskManagerConfig.isThreadPerDriverSchedulerEnabled()) {
            return;
        }

        configBinder(binder).bindConfigDefaults(FeaturesConfig.class, config -> config
                .setRegexLibrary(REGULATOR)
                .setLikeLibrary(LikeLibrary.REGULATOR)
                .setExchangePackedBlockEncodingsEnabled(true));
        configBinder(binder).bindConfigDefaults(OptimizerConfig.class, config -> config.setShareCommonFragments(true));
        configBinder(binder).bindConfigDefaults(DynamicFilterConfig.class, config -> config.setWaitPolicy(ADAPTIVE));
        // Only the memory pools of the nodes limit a query
        configBinder(binder).bindConfigDefaults(MemoryManagerConfig.class, config -> config.setMaxQueryMemory(null));
        configBinder(binder).bindConfigDefaults(NodeMemoryConfig.class, config -> config.setV2BudgetMode(ELASTIC));
    }
}
