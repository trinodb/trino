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

import com.google.common.collect.ImmutableList;
import com.google.inject.Inject;
import io.trino.dispatcher.DispatchManager;
import io.trino.execution.QueryInfo;
import io.trino.execution.QueryState;
import io.trino.security.AccessControl;
import io.trino.server.ha.ForwardToQueryOwner;
import io.trino.server.ha.PeerCoordinatorClient;
import io.trino.server.security.ResourceSecurity;
import io.trino.spi.QueryId;
import io.trino.spi.TrinoException;
import io.trino.spi.security.AccessDeniedException;
import io.trino.spi.security.Identity;
import jakarta.ws.rs.DELETE;
import jakarta.ws.rs.DefaultValue;
import jakarta.ws.rs.ForbiddenException;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.PUT;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.PathParam;
import jakarta.ws.rs.QueryParam;
import jakarta.ws.rs.container.ContainerRequestContext;
import jakarta.ws.rs.core.Context;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.core.Response.Status;

import java.util.List;
import java.util.Locale;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.connector.system.KillQueryProcedure.createCancelQueryException;
import static io.trino.connector.system.KillQueryProcedure.createKillQueryException;
import static io.trino.connector.system.KillQueryProcedure.createPreemptQueryException;
import static io.trino.execution.QueryStateMachine.pruneQueryInfo;
import static io.trino.security.AccessControlUtil.checkCanKillQueryOwnedBy;
import static io.trino.security.AccessControlUtil.checkCanViewQueryOwnedBy;
import static io.trino.security.AccessControlUtil.filterQueries;
import static io.trino.server.security.ResourceSecurity.AccessType.AUTHENTICATED_USER;
import static java.util.Objects.requireNonNull;

/**
 * Manage queries of this coordinator, or of all coordinators when coordinator high availability is enabled
 */
@Path("/v1/query")
@ForwardToQueryOwner
@ResourceSecurity(AUTHENTICATED_USER)
public class QueryResource
{
    private final DispatchManager dispatchManager;
    private final AccessControl accessControl;
    private final HttpRequestSessionContextFactory sessionContextFactory;
    private final Optional<PeerCoordinatorClient> peerCoordinatorClient;

    @Inject
    public QueryResource(
            DispatchManager dispatchManager,
            AccessControl accessControl,
            HttpRequestSessionContextFactory sessionContextFactory,
            Optional<PeerCoordinatorClient> peerCoordinatorClient)
    {
        this.dispatchManager = requireNonNull(dispatchManager, "dispatchManager is null");
        this.accessControl = requireNonNull(accessControl, "accessControl is null");
        this.sessionContextFactory = requireNonNull(sessionContextFactory, "sessionContextFactory is null");
        this.peerCoordinatorClient = requireNonNull(peerCoordinatorClient, "peerCoordinatorClient is null");
    }

    @GET
    public List<BasicQueryInfo> getAllQueryInfo(@QueryParam("state") Set<String> stateFilters, @Context ContainerRequestContext requestContext)
    {
        Set<QueryState> expectedStates = stateFilters.stream()
                .map(state -> state.toUpperCase(Locale.ENGLISH))
                .map(QueryState::valueOf)
                .collect(toImmutableSet());

        List<BasicQueryInfo> queries = ImmutableList.<BasicQueryInfo>builder()
                .addAll(dispatchManager.getQueries())
                .addAll(peerCoordinatorClient.map(PeerCoordinatorClient::getQueries).orElse(ImmutableList.of()))
                .build();
        queries = filterQueries(sessionContextFactory.extractAuthorizedIdentity(requestContext), queries, accessControl);

        if (expectedStates.isEmpty()) {
            return queries;
        }
        return queries.stream()
                .filter(query -> expectedStates.contains(query.getState()))
                .collect(toImmutableList());
    }

    @GET
    @Path("{queryId}")
    public Response getQueryInfo(@PathParam("queryId") QueryId queryId, @QueryParam("pruned") @DefaultValue("false") boolean pruned, @Context ContainerRequestContext requestContext)
    {
        requireNonNull(queryId, "queryId is null");

        Optional<QueryInfo> queryInfo = dispatchManager.getFullQueryInfo(queryId)
                .map(info -> pruned ? pruneQueryInfo(info, info.getVersion()) : info);
        if (queryInfo.isEmpty()) {
            throw new GoneException();
        }
        try {
            checkCanViewQueryOwnedBy(sessionContextFactory.extractAuthorizedIdentity(requestContext), queryInfo.get().getSession().toIdentity(), accessControl);
            return Response.ok(queryInfo.get()).build();
        }
        catch (AccessDeniedException e) {
            throw new ForbiddenException();
        }
    }

    @DELETE
    @Path("{queryId}")
    public void cancelQuery(@PathParam("queryId") QueryId queryId, @Context ContainerRequestContext requestContext)
    {
        requireNonNull(queryId, "queryId is null");

        try {
            BasicQueryInfo queryInfo = dispatchManager.getQueryInfo(queryId);
            Identity identity = sessionContextFactory.extractAuthorizedIdentity(requestContext);
            checkCanKillQueryOwnedBy(identity, queryInfo.getSession().toIdentity(), accessControl);
            dispatchManager.failQuery(queryId, createCancelQueryException(identity.getUser()));
        }
        catch (AccessDeniedException e) {
            throw new ForbiddenException();
        }
        catch (NoSuchElementException _) {
        }
    }

    @PUT
    @Path("{queryId}/killed")
    public Response killQuery(@PathParam("queryId") QueryId queryId, String message, @Context ContainerRequestContext requestContext)
    {
        return failQuery(queryId, user -> createKillQueryException(message, user), requestContext);
    }

    @PUT
    @Path("{queryId}/preempted")
    public Response preemptQuery(@PathParam("queryId") QueryId queryId, String message, @Context ContainerRequestContext requestContext)
    {
        return failQuery(queryId, user -> createPreemptQueryException(message, user), requestContext);
    }

    private Response failQuery(QueryId queryId, Function<String, TrinoException> queryExceptionFactory, ContainerRequestContext requestContext)
    {
        requireNonNull(queryId, "queryId is null");

        try {
            BasicQueryInfo queryInfo = dispatchManager.getQueryInfo(queryId);

            Identity identity = sessionContextFactory.extractAuthorizedIdentity(requestContext);
            checkCanKillQueryOwnedBy(identity, queryInfo.getSession().toIdentity(), accessControl);

            // check before killing to provide the proper error code (this is racy)
            if (queryInfo.getState().isDone()) {
                return Response.status(Status.CONFLICT).build();
            }

            dispatchManager.failQuery(queryId, queryExceptionFactory.apply(identity.getUser()));

            return Response.status(Status.ACCEPTED).build();
        }
        catch (AccessDeniedException e) {
            throw new ForbiddenException();
        }
        catch (NoSuchElementException e) {
            throw new GoneException();
        }
    }
}
