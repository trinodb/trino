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

import com.google.common.collect.ImmutableListMultimap;
import com.google.inject.Inject;
import io.trino.server.HttpRequestSessionContextFactory;
import io.trino.server.ha.ForwardedRequest.ForwardedIdentity;
import io.trino.server.ha.QueryForwarder.ForwardedResponse;
import io.trino.spi.QueryId;
import io.trino.spi.security.AccessDeniedException;
import jakarta.annotation.Priority;
import jakarta.ws.rs.ForbiddenException;
import jakarta.ws.rs.container.ContainerRequestContext;
import jakarta.ws.rs.container.ContainerRequestFilter;
import jakarta.ws.rs.container.DynamicFeature;
import jakarta.ws.rs.container.ResourceInfo;
import jakarta.ws.rs.core.FeatureContext;
import jakarta.ws.rs.core.MultivaluedMap;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.core.Response.ResponseBuilder;

import java.io.IOException;
import java.net.URI;
import java.util.Optional;

import static io.trino.server.ExternalUriInfo.X_FORWARDED_PREFIX;
import static io.trino.server.ServletSecurityUtils.authenticatedIdentity;
import static io.trino.server.ServletSecurityUtils.isForwardedRequest;
import static jakarta.ws.rs.Priorities.USER;
import static java.util.Objects.requireNonNull;

/**
 * Sends requests for resources marked with {@link ForwardToQueryOwner} to the coordinator that runs the query.
 */
public class QueryForwardingDynamicFeature
        implements DynamicFeature
{
    private final QueryForwardingFilter queryForwardingFilter;

    @Inject
    public QueryForwardingDynamicFeature(QueryForwarder queryForwarder, HttpRequestSessionContextFactory sessionContextFactory)
    {
        this.queryForwardingFilter = new QueryForwardingFilter(queryForwarder, sessionContextFactory);
    }

    @Override
    public void configure(ResourceInfo resourceInfo, FeatureContext context)
    {
        if (resourceInfo.getResourceClass().isAnnotationPresent(ForwardToQueryOwner.class) ||
                resourceInfo.getResourceMethod().isAnnotationPresent(ForwardToQueryOwner.class)) {
            context.register(queryForwardingFilter);
        }
    }

    // runs after the filters that authenticate the client
    @Priority(USER)
    private static class QueryForwardingFilter
            implements ContainerRequestFilter
    {
        private final QueryForwarder queryForwarder;
        private final HttpRequestSessionContextFactory sessionContextFactory;

        private QueryForwardingFilter(QueryForwarder queryForwarder, HttpRequestSessionContextFactory sessionContextFactory)
        {
            this.queryForwarder = requireNonNull(queryForwarder, "queryForwarder is null");
            this.sessionContextFactory = requireNonNull(sessionContextFactory, "sessionContextFactory is null");
        }

        @Override
        public void filter(ContainerRequestContext request)
                throws IOException
        {
            Optional<QueryId> queryId = extractQueryId(request.getUriInfo().getPathParameters());
            if (queryId.isEmpty() || !queryForwarder.isOwnedByPeer(queryId.get())) {
                return;
            }
            if (isForwardedRequest(request)) {
                // this process replaced the coordinator that ran the query, so never forward again
                request.abortWith(toResponse(QueryForwarder.coordinatorUnavailable(queryId.get())));
                return;
            }

            ImmutableListMultimap.Builder<String, String> headers = ImmutableListMultimap.builder();
            request.getHeaders().forEach(headers::putAll);
            URI requestUri = request.getUriInfo().getRequestUri();
            ForwardedResponse response = queryForwarder.forward(
                    queryId.get(),
                    request.getMethod(),
                    requestUri.getRawPath() + Optional.ofNullable(requestUri.getRawQuery()).map(query -> "?" + query).orElse(""),
                    headers.build(),
                    readBody(request),
                    new ForwardedRequest(
                            request.getUriInfo().getBaseUri(),
                            Optional.ofNullable(request.getHeaderString(X_FORWARDED_PREFIX)),
                            authorizedIdentity(request)));
            request.abortWith(toResponse(response));
        }

        private Optional<ForwardedIdentity> authorizedIdentity(ContainerRequestContext request)
        {
            if (authenticatedIdentity(request).isEmpty()) {
                return Optional.empty();
            }
            try {
                return Optional.of(ForwardedIdentity.from(sessionContextFactory.extractAuthorizedIdentity(request)));
            }
            catch (AccessDeniedException e) {
                throw new ForbiddenException();
            }
        }

        private static Optional<QueryId> extractQueryId(MultivaluedMap<String, String> pathParameters)
        {
            String queryId = pathParameters.getFirst("queryId");
            String taskId = pathParameters.getFirst("taskId");
            if (queryId == null && taskId != null) {
                queryId = taskId.split("\\.", 2)[0];
            }
            if (queryId == null) {
                return Optional.empty();
            }
            try {
                return Optional.of(QueryId.valueOf(queryId));
            }
            catch (IllegalArgumentException e) {
                // the resource reports the invalid ID
                return Optional.empty();
            }
        }

        /**
         * Reads the body only if the resource has one. Otherwise, a client without credentials could fill the memory.
         */
        private static byte[] readBody(ContainerRequestContext request)
                throws IOException
        {
            return switch (request.getMethod()) {
                case "POST", "PUT" -> request.getEntityStream().readAllBytes();
                default -> new byte[0];
            };
        }

        private static Response toResponse(ForwardedResponse response)
        {
            ResponseBuilder builder = Response.status(response.statusCode());
            response.headers().forEach(builder::header);
            if (response.body().length > 0) {
                builder.entity(response.body());
            }
            return builder.build();
        }
    }
}
