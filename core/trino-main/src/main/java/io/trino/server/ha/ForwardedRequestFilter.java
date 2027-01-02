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
import io.trino.server.InternalAuthenticationManager;
import io.trino.server.ha.ForwardedRequest.ForwardedIdentity;
import jakarta.annotation.Priority;
import jakarta.ws.rs.container.ContainerRequestContext;
import jakarta.ws.rs.container.ContainerRequestFilter;
import jakarta.ws.rs.container.PreMatching;
import jakarta.ws.rs.core.UriBuilder;

import java.net.URI;

import static io.trino.server.ExternalUriInfo.X_FORWARDED_PREFIX;
import static io.trino.server.ServletSecurityUtils.authenticatedIdentity;
import static io.trino.server.ServletSecurityUtils.sendErrorMessage;
import static io.trino.server.ServletSecurityUtils.setForwardedRequest;
import static io.trino.server.ha.ForwardedRequest.FORWARDED_REQUEST_HEADER;
import static jakarta.ws.rs.Priorities.AUTHENTICATION;
import static jakarta.ws.rs.core.Response.Status.BAD_REQUEST;
import static jakarta.ws.rs.core.Response.Status.FORBIDDEN;
import static java.util.Objects.requireNonNull;

/**
 * Makes a request forwarded by another coordinator look as if the client had sent it to this coordinator.
 */
@PreMatching
@Priority(AUTHENTICATION)
public class ForwardedRequestFilter
        implements ContainerRequestFilter
{
    private final InternalAuthenticationManager internalAuthenticationManager;

    @Inject
    public ForwardedRequestFilter(InternalAuthenticationManager internalAuthenticationManager)
    {
        this.internalAuthenticationManager = requireNonNull(internalAuthenticationManager, "internalAuthenticationManager is null");
    }

    @Override
    public void filter(ContainerRequestContext request)
    {
        String header = request.getHeaderString(FORWARDED_REQUEST_HEADER);
        if (header == null) {
            return;
        }

        // only another coordinator may speak for a client
        if (!InternalAuthenticationManager.isInternalRequest(request)) {
            sendErrorMessage(request, FORBIDDEN, "Only a coordinator can forward a request");
            return;
        }
        internalAuthenticationManager.handleInternalRequest(request);
        if (authenticatedIdentity(request).isEmpty()) {
            // request was aborted
            return;
        }

        ForwardedRequest forwardedRequest;
        try {
            forwardedRequest = ForwardedRequest.fromHeaderValue(header);
        }
        catch (IllegalArgumentException e) {
            sendErrorMessage(request, BAD_REQUEST, "Invalid forwarded request header");
            return;
        }

        setForwardedRequest(request, forwardedRequest.identity().map(ForwardedIdentity::toIdentity), forwardedRequest.clientAddress());

        URI requestUri = request.getUriInfo().getRequestUri();
        URI externalBaseUri = forwardedRequest.externalBaseUri();
        request.setRequestUri(
                externalBaseUri,
                UriBuilder.fromUri(requestUri)
                        .scheme(externalBaseUri.getScheme())
                        .host(externalBaseUri.getHost())
                        .port(externalBaseUri.getPort())
                        .build());
        forwardedRequest.externalPathPrefix().ifPresent(prefix -> request.getHeaders().putSingle(X_FORWARDED_PREFIX, prefix));
    }
}
