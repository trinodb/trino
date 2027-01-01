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
import jakarta.ws.rs.NotFoundException;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.PathParam;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.QueryParam;

import static io.trino.server.ha.AdmissionResource.ADMISSION_PATH;
import static io.trino.server.security.ResourceSecurity.AccessType.INTERNAL_ONLY;
import static jakarta.ws.rs.core.MediaType.APPLICATION_JSON;
import static java.util.Objects.requireNonNull;

/**
 * Lets the other coordinators ask this coordinator to admit their queries.
 */
@Path(ADMISSION_PATH)
@ResourceSecurity(INTERNAL_ONLY)
public class AdmissionResource
{
    static final String ADMISSION_PATH = "/v1/coordinator/admission";

    private final ClusterAdmissionManager admissionManager;

    @Inject
    public AdmissionResource(ClusterAdmissionManager admissionManager)
    {
        this.admissionManager = requireNonNull(admissionManager, "admissionManager is null");
    }

    @POST
    @Consumes(APPLICATION_JSON)
    @Produces(APPLICATION_JSON)
    public AdmissionDecisions report(AdmissionReport report)
    {
        return admissionManager.report(report);
    }

    @GET
    @Path("{coordinatorId}")
    @Produces(APPLICATION_JSON)
    public AdmissionDecisions awaitDecisions(@PathParam("coordinatorId") String coordinatorId, @QueryParam("version") long version)
            throws InterruptedException
    {
        return admissionManager.awaitDecisions(coordinatorId, version)
                .orElseThrow(NotFoundException::new);
    }
}
