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
package io.trino.server.ui;

import com.google.inject.Inject;
import io.trino.dispatcher.QueuedStatementResource;
import io.trino.server.ExternalUriInfo;
import io.trino.server.security.ResourceSecurity;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.ws.rs.BeanParam;
import jakarta.ws.rs.ForbiddenException;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.core.Context;
import jakarta.ws.rs.core.HttpHeaders;
import jakarta.ws.rs.core.Response;

import static io.trino.server.security.ResourceSecurity.AccessType.WEB_UI;
import static jakarta.ws.rs.core.MediaType.APPLICATION_JSON;
import static java.util.Objects.requireNonNull;

/**
 * Submits a statement on behalf of the user authenticated in the Web UI.
 * The response is a regular client protocol response, and the returned
 * {@code nextUri} is followed using the standard {@code /v1/statement} resources.
 */
@Path("/ui/api/statement")
@ResourceSecurity(WEB_UI)
public class UiStatementResource
{
    // Browsers cannot set a custom header on a cross-origin request without a CORS preflight,
    // so requiring this header prevents cross-site request forgery with the Web UI cookie
    public static final String WORKBENCH_HEADER = "X-Trino-Workbench";

    private final QueuedStatementResource statementResource;

    @Inject
    public UiStatementResource(QueuedStatementResource statementResource)
    {
        this.statementResource = requireNonNull(statementResource, "statementResource is null");
    }

    @POST
    @Produces(APPLICATION_JSON)
    public Response postStatement(
            String statement,
            @Context HttpServletRequest servletRequest,
            @Context HttpHeaders httpHeaders,
            @BeanParam ExternalUriInfo externalUriInfo)
    {
        if (httpHeaders.getHeaderString(WORKBENCH_HEADER) == null) {
            throw new ForbiddenException("Missing %s header".formatted(WORKBENCH_HEADER));
        }
        return statementResource.postStatement(statement, servletRequest, httpHeaders, externalUriInfo);
    }
}
