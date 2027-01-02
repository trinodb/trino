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
import io.trino.server.security.ResourceSecurity;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.Produces;

import java.util.Map;

import static io.trino.server.ha.CoordinatorStatusResource.STATUS_PATH;
import static io.trino.server.security.ResourceSecurity.AccessType.INTERNAL_ONLY;
import static jakarta.ws.rs.core.MediaType.APPLICATION_JSON;
import static java.util.Objects.requireNonNull;

/**
 * Exchanges the state of the cohorts between coordinators.
 */
@Path(STATUS_PATH)
@ResourceSecurity(INTERNAL_ONLY)
public class CoordinatorStatusResource
{
    static final String STATUS_PATH = "/v1/coordinator/status";

    private final CohortManager cohortManager;

    @Inject
    public CoordinatorStatusResource(CohortManager cohortManager)
    {
        this.cohortManager = requireNonNull(cohortManager, "cohortManager is null");
    }

    @GET
    @Produces(APPLICATION_JSON)
    public CoordinatorStatus getStatus()
    {
        return cohortManager.getLocalStatus();
    }

    @POST
    @Consumes(APPLICATION_JSON)
    @Produces(APPLICATION_JSON)
    public CoordinatorStatus updateOverrides(Map<String, CohortOverride> overrides)
    {
        cohortManager.updateOverrides(overrides);
        return cohortManager.getLocalStatus();
    }
}
