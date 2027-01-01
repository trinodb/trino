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

import io.trino.spi.security.BasicPrincipal;
import io.trino.spi.security.Identity;
import jakarta.ws.rs.container.ContainerRequestContext;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.core.Response.ResponseBuilder;
import jakarta.ws.rs.core.Response.Status;
import jakarta.ws.rs.core.SecurityContext;

import java.security.Principal;
import java.util.Collection;
import java.util.Optional;

import static com.google.common.net.MediaType.PLAIN_TEXT_UTF_8;
import static jakarta.ws.rs.core.HttpHeaders.WWW_AUTHENTICATE;
import static jakarta.ws.rs.core.Response.Status.UNAUTHORIZED;

public final class ServletSecurityUtils
{
    private static final String AUTHENTICATED_IDENTITY = "trino.authenticated-identity";
    private static final String FORWARDED_REQUEST = "trino.forwarded-request";
    private static final String FORWARDED_CLIENT_ADDRESS = "trino.forwarded-client-address";

    private ServletSecurityUtils() {}

    public static void sendErrorMessage(ContainerRequestContext request, Status errorCode, String errorMessage)
    {
        request.abortWith(errorResponse(errorCode, errorMessage).build());
    }

    public static void sendWwwAuthenticate(ContainerRequestContext request, String errorMessage, Collection<String> authenticateHeaders)
    {
        request.abortWith(authenticateResponse(errorMessage, authenticateHeaders).build());
    }

    private static ResponseBuilder authenticateResponse(String errorMessage, Collection<String> authenticateHeaders)
    {
        ResponseBuilder response = errorResponse(UNAUTHORIZED, errorMessage);
        for (String value : authenticateHeaders) {
            response.header(WWW_AUTHENTICATE, value);
        }
        return response;
    }

    private static ResponseBuilder errorResponse(Status errorCode, String errorMessage)
    {
        // Clients should use the response body rather than the HTTP status
        // message (which does not exist with HTTP/2), but the status message
        // still needs to be sent for compatibility with existing clients.
        return Response.status(errorCode.getStatusCode(), errorMessage)
                .type(PLAIN_TEXT_UTF_8.toString())
                .entity(errorMessage);
    }

    public static Optional<Identity> authenticatedIdentity(ContainerRequestContext request)
    {
        return Optional.ofNullable((Identity) request.getProperty(AUTHENTICATED_IDENTITY));
    }

    public static void clearAuthenticatedIdentity(ContainerRequestContext request)
    {
        request.removeProperty(AUTHENTICATED_IDENTITY);
    }

    /**
     * Returns whether another coordinator forwarded the request. The authenticated identity of such a
     * request, if any, is the user that the other coordinator already authorized the client to act as.
     */
    public static boolean isForwardedRequest(ContainerRequestContext request)
    {
        return request.getProperty(FORWARDED_REQUEST) != null;
    }

    /**
     * Returns the address of the client that sent the request to the other coordinator.
     */
    public static Optional<String> forwardedClientAddress(ContainerRequestContext request)
    {
        return Optional.ofNullable((String) request.getProperty(FORWARDED_CLIENT_ADDRESS));
    }

    public static void setForwardedRequest(ContainerRequestContext request, Optional<Identity> authorizedIdentity, Optional<String> clientAddress)
    {
        clientAddress.ifPresent(address -> request.setProperty(FORWARDED_CLIENT_ADDRESS, address));
        request.setProperty(FORWARDED_REQUEST, true);
        clearAuthenticatedIdentity(request);
        authorizedIdentity.ifPresent(identity -> setAuthenticatedIdentity(request, identity));
    }

    public static void setAuthenticatedIdentity(ContainerRequestContext request, String username)
    {
        setAuthenticatedIdentity(request, Identity.forUser(username)
                .withPrincipal(new BasicPrincipal(username))
                .build());
    }

    public static void setAuthenticatedIdentity(ContainerRequestContext request, Identity authenticatedIdentity)
    {
        request.setProperty(AUTHENTICATED_IDENTITY, authenticatedIdentity);

        boolean secure = request.getSecurityContext().isSecure();
        Principal principal = authenticatedIdentity.getPrincipal().orElse(null);
        request.setSecurityContext(new SecurityContext()
        {
            @Override
            public Principal getUserPrincipal()
            {
                return principal;
            }

            @Override
            public boolean isUserInRole(String role)
            {
                return false;
            }

            @Override
            public boolean isSecure()
            {
                return secure;
            }

            @Override
            public String getAuthenticationScheme()
            {
                return "trino";
            }
        });
    }
}
