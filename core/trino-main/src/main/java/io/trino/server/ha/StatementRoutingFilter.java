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
import io.airlift.log.Logger;
import io.trino.node.InternalNode;
import io.trino.server.HttpRequestSessionContextFactory;
import io.trino.server.NodeStateManager.CurrentNodeState;
import io.trino.server.ha.ForwardedRequest.ForwardedIdentity;
import io.trino.server.ha.QueryForwarder.ForwardedResponse;
import io.trino.server.security.InternalPrincipal;
import io.trino.spi.security.Identity;
import io.trino.sql.parser.ParsingException;
import io.trino.sql.parser.SqlParser;
import io.trino.sql.tree.StartTransaction;
import jakarta.annotation.Priority;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.ws.rs.ServiceUnavailableException;
import jakarta.ws.rs.container.ContainerRequestContext;
import jakarta.ws.rs.container.ContainerRequestFilter;
import jakarta.ws.rs.core.Context;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;

import static io.trino.node.NodeState.ACTIVE;
import static io.trino.server.ExternalUriInfo.X_FORWARDED_PREFIX;
import static io.trino.server.ServletSecurityUtils.authenticatedIdentity;
import static io.trino.server.ServletSecurityUtils.isForwardedRequest;
import static io.trino.server.ha.QueryForwardingDynamicFeature.headers;
import static io.trino.server.ha.QueryForwardingDynamicFeature.rawPathAndQuery;
import static io.trino.server.ha.QueryForwardingDynamicFeature.toResponse;
import static jakarta.ws.rs.Priorities.USER;
import static jakarta.ws.rs.core.Response.Status.SERVICE_UNAVAILABLE;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.requireNonNull;

/**
 * Sends a new query to the cohort that should run it. Runs after the filters that authenticate the client.
 */
@RouteByCohort
@Priority(USER)
public class StatementRoutingFilter
        implements ContainerRequestFilter
{
    private static final Logger log = Logger.get(StatementRoutingFilter.class);

    private final CohortTraffic traffic;
    private final QueryForwarder queryForwarder;
    private final PeerDiscovery peerDiscovery;
    private final CurrentNodeState currentNodeState;
    private final HttpRequestSessionContextFactory sessionContextFactory;
    private final SqlParser sqlParser;

    @Context
    private HttpServletRequest servletRequest;

    @Inject
    public StatementRoutingFilter(
            CohortTraffic traffic,
            QueryForwarder queryForwarder,
            PeerDiscovery peerDiscovery,
            CurrentNodeState currentNodeState,
            HttpRequestSessionContextFactory sessionContextFactory,
            SqlParser sqlParser)
    {
        this.traffic = requireNonNull(traffic, "traffic is null");
        this.queryForwarder = requireNonNull(queryForwarder, "queryForwarder is null");
        this.peerDiscovery = requireNonNull(peerDiscovery, "peerDiscovery is null");
        this.currentNodeState = requireNonNull(currentNodeState, "currentNodeState is null");
        this.sessionContextFactory = requireNonNull(sessionContextFactory, "sessionContextFactory is null");
        this.sqlParser = requireNonNull(sqlParser, "sqlParser is null");
    }

    @Override
    public void filter(ContainerRequestContext request)
            throws IOException
    {
        if (isForwardedRequest(request)) {
            if (!traffic.acceptsForwardedQueries()) {
                // the coordinator that sent the query chooses another one
                throw new ServiceUnavailableException("Cohort does not accept new queries");
            }
            return;
        }
        Optional<Identity> identity = authenticatedIdentity(request);
        // the resource rejects internal requests
        if (identity.flatMap(Identity::getPrincipal).filter(InternalPrincipal.class::isInstance).isPresent() ||
                // the transaction exists only on the coordinator that started it
                sessionContextFactory.hasTransaction(request.getHeaders())) {
            return;
        }

        if (!peerDiscovery.isReady()) {
            // clients try again
            throw new ServiceUnavailableException("Coordinator does not know the other coordinators yet");
        }

        boolean localAcceptsQueries = currentNodeState.get() == ACTIVE;
        Set<InternalNode> unreachable = new HashSet<>();
        Optional<List<InternalNode>> coordinators = traffic.chooseCoordinators(localAcceptsQueries, unreachable);
        if (coordinators.isEmpty()) {
            return;
        }

        byte[] body = request.getEntityStream().readAllBytes();
        request.setEntityStream(new ByteArrayInputStream(body));
        if (localAcceptsQueries && traffic.acceptsLocalQueries() && isStartTransaction(body)) {
            // a client with sticky sessions sends the statements of the transaction to this coordinator
            return;
        }

        ForwardedRequest forwardedRequest = new ForwardedRequest(
                request.getUriInfo().getBaseUri(),
                Optional.ofNullable(request.getHeaderString(X_FORWARDED_PREFIX)),
                // the coordinator that runs the query authorizes the user, which also applies the session headers
                identity.map(ForwardedIdentity::from),
                Optional.ofNullable(servletRequest.getRemoteAddr()));
        while (coordinators.isPresent() && !coordinators.get().isEmpty()) {
            for (InternalNode coordinator : coordinators.get()) {
                Optional<ForwardedResponse> response = forward(coordinator, request, body, forwardedRequest);
                if (response.isPresent()) {
                    request.abortWith(toResponse(response.get()));
                    return;
                }
                unreachable.add(coordinator);
            }
            coordinators = traffic.chooseCoordinators(localAcceptsQueries, unreachable);
        }
        if (coordinators.isPresent()) {
            // clients try again
            throw new ServiceUnavailableException("No coordinator accepts new queries");
        }
    }

    /**
     * Returns empty when the coordinator did not take the query. A query starts only when its client asks for
     * the results, so it cannot run twice when the coordinator accepted it, but the answer was lost.
     */
    private Optional<ForwardedResponse> forward(InternalNode coordinator, ContainerRequestContext request, byte[] body, ForwardedRequest forwardedRequest)
    {
        try {
            ForwardedResponse response = queryForwarder.forward(coordinator, request.getMethod(), rawPathAndQuery(request), headers(request), body, forwardedRequest);
            return Optional.of(response)
                    .filter(_ -> response.statusCode() != SERVICE_UNAVAILABLE.getStatusCode());
        }
        catch (RuntimeException e) {
            log.warn(e, "Failed to forward a new query to coordinator %s", coordinator);
            return Optional.empty();
        }
    }

    private boolean isStartTransaction(byte[] statement)
    {
        try {
            return sqlParser.createStatement(new String(statement, UTF_8)) instanceof StartTransaction;
        }
        catch (ParsingException e) {
            // the coordinator that gets the query reports the error
            return false;
        }
    }
}
