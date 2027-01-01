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
import jakarta.ws.rs.BadRequestException;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.NotFoundException;
import jakarta.ws.rs.PUT;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.PathParam;
import jakarta.ws.rs.Produces;

import java.util.List;
import java.util.Optional;

import static io.trino.server.security.ResourceSecurity.AccessType.MANAGEMENT_READ;
import static io.trino.server.security.ResourceSecurity.AccessType.MANAGEMENT_WRITE;
import static jakarta.ws.rs.core.MediaType.APPLICATION_JSON;
import static java.util.Objects.requireNonNull;

/**
 * Lets an external tool follow and control a rolling upgrade. Every coordinator gives the same answers.
 */
@Path("/v1/cluster")
public class ClusterCohortResource
{
    private final CohortManager cohortManager;

    @Inject
    public ClusterCohortResource(CohortManager cohortManager)
    {
        this.cohortManager = requireNonNull(cohortManager, "cohortManager is null");
    }

    @ResourceSecurity(MANAGEMENT_READ)
    @GET
    @Path("cohorts")
    @Produces(APPLICATION_JSON)
    public List<CohortInfo> getCohorts()
    {
        return cohortManager.getCohorts();
    }

    @ResourceSecurity(MANAGEMENT_WRITE)
    @PUT
    @Path("cohort/{id}")
    @Consumes(APPLICATION_JSON)
    @Produces(APPLICATION_JSON)
    public CohortInfo updateCohort(@PathParam("id") String cohortId, CohortUpdate update)
    {
        if (update == null) {
            throw new BadRequestException("Cohort update is missing");
        }
        if (update.weight().filter(weight -> weight < 0 || weight > 100).isPresent()) {
            throw new BadRequestException("weight must be between 0 and 100");
        }
        boolean draining = switch (update.state().orElse("ACTIVE")) {
            case "ACTIVE" -> false;
            case "DRAINING" -> true;
            default -> throw new BadRequestException("state must be ACTIVE or DRAINING");
        };
        return cohortManager.setOverride(cohortId, update.weight(), draining)
                .orElseThrow(() -> new NotFoundException("Cohort not found: " + cohortId));
    }

    /**
     * Replaces the previous update of the cohort.
     *
     * @param weight percentage of the new queries, or empty to follow the number of workers
     * @param state {@code ACTIVE}, which is the default, or {@code DRAINING} for no new queries
     */
    public record CohortUpdate(Optional<Integer> weight, Optional<String> state)
    {
        public CohortUpdate
        {
            requireNonNull(weight, "weight is null");
            requireNonNull(state, "state is null");
        }
    }
}
