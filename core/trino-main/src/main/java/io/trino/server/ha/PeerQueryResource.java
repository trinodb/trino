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
import io.trino.dispatcher.DispatchManager;
import io.trino.server.BasicQueryInfo;
import io.trino.server.security.ResourceSecurity;
import io.trino.server.ui.ClusterStats;
import io.trino.server.ui.ClusterStatsProvider;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.Produces;

import java.util.List;

import static io.trino.server.security.ResourceSecurity.AccessType.INTERNAL_ONLY;
import static jakarta.ws.rs.core.MediaType.APPLICATION_JSON;
import static java.util.Objects.requireNonNull;

/**
 * Serves the queries of this coordinator to the other coordinators, which apply access control to them.
 */
@Path("/v1/coordinator")
@ResourceSecurity(INTERNAL_ONLY)
public class PeerQueryResource
{
    static final String QUERIES_PATH = "/v1/coordinator/query";
    static final String RUNTIME_QUERIES_PATH = "/v1/coordinator/runtimeQuery";
    static final String STATS_PATH = "/v1/coordinator/stats";

    private final DispatchManager dispatchManager;
    private final ClusterStatsProvider clusterStatsProvider;

    @Inject
    public PeerQueryResource(DispatchManager dispatchManager, ClusterStatsProvider clusterStatsProvider)
    {
        this.dispatchManager = requireNonNull(dispatchManager, "dispatchManager is null");
        this.clusterStatsProvider = requireNonNull(clusterStatsProvider, "clusterStatsProvider is null");
    }

    @GET
    @Path("query")
    @Produces(APPLICATION_JSON)
    public List<BasicQueryInfo> getQueries()
    {
        return dispatchManager.getQueries();
    }

    @GET
    @Path("runtimeQuery")
    @Produces(APPLICATION_JSON)
    public List<RuntimeQueryInfo> getRuntimeQueries()
    {
        return RuntimeQueryInfo.localQueries(dispatchManager, dispatchManager.getQueries());
    }

    @GET
    @Path("stats")
    @Produces(APPLICATION_JSON)
    public ClusterStats getStats()
    {
        return clusterStatsProvider.getLocalStats();
    }
}
