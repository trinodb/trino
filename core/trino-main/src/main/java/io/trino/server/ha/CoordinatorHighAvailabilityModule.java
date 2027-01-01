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
import com.google.inject.Scopes;
import io.airlift.configuration.AbstractConfigurationAwareModule;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.trino.execution.TaskManagerConfig;
import io.trino.execution.resourcegroups.ResourceGroupManager;
import io.trino.execution.scheduler.NodeSchedulerConfig;
import io.trino.execution.v2.control.V2ControlPlaneConfig;
import io.trino.server.BasicQueryInfo;
import io.trino.server.ServerConfig;
import io.trino.server.ui.ClusterStats;
import io.trino.spi.memory.ClusterMemoryPoolManager;

import static com.google.inject.multibindings.OptionalBinder.newOptionalBinder;
import static io.airlift.configuration.ConfigBinder.configBinder;
import static io.airlift.jaxrs.JaxrsBinder.jaxrsBinder;
import static io.airlift.json.JsonCodecBinder.jsonCodecBinder;
import static io.airlift.units.DataSize.Unit.GIGABYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.server.InternalCommunicationHttpClientModule.internalHttpClientModule;
import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.concurrent.TimeUnit.SECONDS;

/**
 * Changes the defaults of every node, and binds the services that connect the coordinators, when several
 * coordinators share the workers.
 */
public class CoordinatorHighAvailabilityModule
        extends AbstractConfigurationAwareModule
{
    // The surviving coordinators need the memory of a dead coordinator's tasks soon
    private static final Duration DEAD_COORDINATOR_TIMEOUT = new Duration(15, SECONDS);

    @Override
    protected void setup(Binder binder)
    {
        // KillQueryProcedure and QuerySystemTable are bound on every node
        newOptionalBinder(binder, QueryForwarder.class);
        newOptionalBinder(binder, PeerCoordinatorClient.class);
        // ServerInfoResource is bound on every node
        newOptionalBinder(binder, PeerDiscovery.class);

        if (!buildConfigObject(CoordinatorHighAvailabilityConfig.class).isEnabled()) {
            return;
        }

        configBinder(binder).bindConfigDefaults(TaskManagerConfig.class, config -> config.setClientTimeout(DEAD_COORDINATOR_TIMEOUT));
        configBinder(binder).bindConfigDefaults(V2ControlPlaneConfig.class, config -> config.setLeaseDuration(DEAD_COORDINATOR_TIMEOUT));
        // A coordinator must not lose tasks of the other coordinators when it stops
        configBinder(binder).bindConfigDefaults(NodeSchedulerConfig.class, config -> config.setIncludeCoordinator(false));

        if (buildConfigObject(ServerConfig.class).isCoordinator()) {
            install(internalHttpClientModule("peer-coordinator", ForPeerCoordinators.class)
                    .withConfigDefaults(config -> {
                        config.setIdleTimeout(new Duration(30, SECONDS));
                        config.setRequestTimeout(new Duration(1, MINUTES));
                        config.setMaxConnectionsPerServer(250);
                        // pages of query results, and the complete information of a large query
                        config.setMaxResponseContentLength(DataSize.of(1, GIGABYTE));
                        // the same as the limit of the server of a coordinator
                        config.setMaxResponseHeaderSize(DataSize.of(2, MEGABYTE));
                        // the headers of the client, and the identity that is added to them
                        config.setMaxRequestHeaderSize(DataSize.of(3, MEGABYTE));
                    }).build());
            binder.bind(PeerDiscovery.class).in(Scopes.SINGLETON);
            binder.bind(QueryForwarder.class).in(Scopes.SINGLETON);
            jaxrsBinder(binder).bind(ForwardedRequestFilter.class);
            jaxrsBinder(binder).bind(QueryForwardingDynamicFeature.class);

            binder.bind(CohortMemoryPools.class).in(Scopes.SINGLETON);
            newOptionalBinder(binder, ClusterMemoryPoolManager.class).setBinding().to(CohortMemoryPools.class);
            binder.bind(ClusterAdmissionManager.class).in(Scopes.SINGLETON);
            binder.bind(ClusterResourceGroupManager.class).in(Scopes.SINGLETON);
            newOptionalBinder(binder, ResourceGroupManager.class).setBinding().to(ClusterResourceGroupManager.class);
            jaxrsBinder(binder).bind(AdmissionResource.class);

            binder.bind(CohortTraffic.class).in(Scopes.SINGLETON);
            binder.bind(CohortManager.class).in(Scopes.SINGLETON);
            jaxrsBinder(binder).bind(StatementRoutingFilter.class);
            jaxrsBinder(binder).bind(CoordinatorStatusResource.class);
            jaxrsBinder(binder).bind(ClusterCohortResource.class);

            binder.bind(PeerCoordinatorClient.class).in(Scopes.SINGLETON);
            jaxrsBinder(binder).bind(PeerQueryResource.class);
            jsonCodecBinder(binder).bindListJsonCodec(BasicQueryInfo.class);
            jsonCodecBinder(binder).bindListJsonCodec(RuntimeQueryInfo.class);
            jsonCodecBinder(binder).bindJsonCodec(ClusterStats.class);
        }
    }
}
