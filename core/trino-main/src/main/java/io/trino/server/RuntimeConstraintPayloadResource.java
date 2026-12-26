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

import com.google.inject.Inject;
import io.airlift.slice.Slice;
import io.trino.server.remotetask.RuntimeConstraintPayloadStore;
import io.trino.server.security.ResourceSecurity;
import io.trino.spi.QueryId;
import io.trino.sql.planner.runtimeconstraint.RuntimeConstraintId;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.PathParam;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.core.StreamingOutput;

import java.util.Optional;

import static io.trino.server.security.ResourceSecurity.AccessType.INTERNAL_ONLY;
import static jakarta.ws.rs.core.HttpHeaders.CONTENT_LENGTH;
import static jakarta.ws.rs.core.MediaType.APPLICATION_OCTET_STREAM;
import static jakarta.ws.rs.core.Response.Status.GONE;
import static java.util.Objects.requireNonNull;

/// Serves the binary payloads of FINAL runtime constraint snapshots to the tasks that consume them.
@Path("/v1/runtimeconstraint")
@ResourceSecurity(INTERNAL_ONLY)
public class RuntimeConstraintPayloadResource
{
    private final RuntimeConstraintPayloadStore payloadStore;

    @Inject
    public RuntimeConstraintPayloadResource(RuntimeConstraintPayloadStore payloadStore)
    {
        this.payloadStore = requireNonNull(payloadStore, "payloadStore is null");
    }

    @GET
    @Path("{queryId}/{constraintId}/{version}")
    @Produces(APPLICATION_OCTET_STREAM)
    public Response getPayload(
            @PathParam("queryId") QueryId queryId,
            @PathParam("constraintId") String constraintId,
            @PathParam("version") long version)
    {
        Optional<Slice> payload = payloadStore.getPayload(queryId, new RuntimeConstraintId(constraintId), version);
        if (payload.isEmpty()) {
            // the query is done, so the store released its payloads
            return Response.status(GONE).build();
        }
        Slice encoded = payload.get();
        // every task fetching the payload reads the one shared buffer
        StreamingOutput body = output -> output.write(encoded.byteArray(), encoded.byteArrayOffset(), encoded.length());
        return Response.ok(body, APPLICATION_OCTET_STREAM)
                .header(CONTENT_LENGTH, encoded.length())
                .build();
    }
}
