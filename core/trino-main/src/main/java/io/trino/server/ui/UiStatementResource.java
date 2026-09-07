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
import io.trino.server.security.SecurityConfig;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.ws.rs.BeanParam;
import jakarta.ws.rs.ForbiddenException;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.container.ContainerRequestContext;
import jakarta.ws.rs.core.Context;
import jakarta.ws.rs.core.Response;

import java.util.List;

import static io.trino.client.ProtocolHeaders.TRINO_HEADERS;
import static io.trino.server.ServletSecurityUtils.authenticatedIdentity;
import static io.trino.server.security.ResourceSecurity.AccessType.WEB_UI;
import static jakarta.ws.rs.core.MediaType.APPLICATION_JSON;
import static java.util.Objects.requireNonNull;

@Path("/ui/api/statement")
@ResourceSecurity(WEB_UI)
@Produces(APPLICATION_JSON)
public class UiStatementResource
{
    private static final String UI_REQUEST_HEADER = "X-Trino-UI-Request";

    private final QueuedStatementResource queuedStatementResource;
    private final boolean insecureAuthenticationOverHttpAllowed;

    @Inject
    public UiStatementResource(QueuedStatementResource queuedStatementResource, SecurityConfig securityConfig)
    {
        this.queuedStatementResource = requireNonNull(queuedStatementResource, "queuedStatementResource is null");
        this.insecureAuthenticationOverHttpAllowed = securityConfig.isInsecureAuthenticationOverHttpAllowed();
    }

    @POST
    public Response postStatement(
            String statement,
            @Context HttpServletRequest servletRequest,
            @Context ContainerRequestContext requestContext,
            @BeanParam ExternalUriInfo externalUriInfo)
    {
        if (!requestContext.getSecurityContext().isSecure() && !insecureAuthenticationOverHttpAllowed) {
            throw new ForbiddenException("Statement submission over HTTP requires http-server.authentication.allow-insecure-over-http=true");
        }
        String user = requireAuthenticatedUiUser(requestContext);
        checkUserHeaders(requestContext, user);
        // The X-Trino- prefix of the required X-Trino-UI-Request header is what makes protocol detection (detectProtocol)
        // reject, with a 400, requests that also send headers using the configured protocol.v1.alternate-header-name.
        // That keeps alternate-protocol user headers from bypassing checkUserHeaders, so the header must not be removed.
        // TODO: preserve the original Principal, authenticator-supplied groups and extra credentials of FORM logins
        //  (via createAuthenticatedIdentity), and apply insecure user mapping to HTTP form logins, so the identity
        //  matches the one /v1/statement builds.
        return queuedStatementResource.postStatement(statement, servletRequest, requestContext, externalUriInfo);
    }

    private static String requireAuthenticatedUiUser(ContainerRequestContext request)
    {
        if (!List.of("true").equals(request.getHeaders().get(UI_REQUEST_HEADER))) {
            throw new ForbiddenException("Missing or invalid " + UI_REQUEST_HEADER);
        }
        return authenticatedIdentity(request).orElseThrow(ForbiddenException::new).getUser();
    }

    private static void checkUserHeaders(ContainerRequestContext request, String user)
    {
        for (String header : List.of(TRINO_HEADERS.requestUser(), TRINO_HEADERS.requestOriginalUser())) {
            List<String> values = request.getHeaders().get(header);
            if (values != null && values.stream().anyMatch(value -> !value.trim().equals(user))) {
                throw new ForbiddenException("User impersonation is not supported: header %s must match the authenticated Web UI user".formatted(header));
            }
        }
    }
}
