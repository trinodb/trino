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
package io.trino.server.protocol;

import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.inject.Inject;
import io.airlift.concurrent.BoundedExecutor;
import io.airlift.units.Duration;
import io.trino.execution.QueryManager;
import io.trino.server.ExternalUriInfo;
import io.trino.server.ForStatementResource;
import io.trino.server.ServerConfig;
import io.trino.server.security.ResourceSecurity;
import io.trino.spi.QueryId;
import jakarta.ws.rs.BeanParam;
import jakarta.ws.rs.DELETE;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.HEAD;
import jakarta.ws.rs.NotFoundException;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.PathParam;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.container.AsyncResponse;
import jakarta.ws.rs.container.Suspended;
import jakarta.ws.rs.core.Context;
import jakarta.ws.rs.core.HttpHeaders;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.core.Response.ResponseBuilder;

import java.util.NoSuchElementException;
import java.util.Optional;

import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.jaxrs.AsyncResponseHandler.bindAsyncResponse;
import static io.trino.client.ProtocolHeaders.TRINO_HEADERS;
import static io.trino.server.protocol.ResultStreamOptions.acceptedResultStream;
import static io.trino.server.protocol.ResultStreams.PRODUCES_RESULT_STREAM;
import static io.trino.server.protocol.Slug.Context.EXECUTING_QUERY;
import static io.trino.server.security.ResourceSecurity.AccessType.PUBLIC;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.SECONDS;

@Path("/v1/statement/executing")
@ResourceSecurity(PUBLIC)
public class ExecutingStatementResource
{
    private static final Duration MAX_WAIT_TIME = new Duration(1, SECONDS);
    private final QueryManager queryManager;
    private final ExecutingQueries queries;
    private final ResultStreams resultStreams;
    private final ResultsHeaders resultsHeaders;
    private final BoundedExecutor responseExecutor;
    private final boolean compressionEnabled;

    @Inject
    public ExecutingStatementResource(
            QueryManager queryManager,
            ExecutingQueries queries,
            ResultStreams resultStreams,
            ResultsHeaders resultsHeaders,
            @ForStatementResource BoundedExecutor responseExecutor,
            ServerConfig serverConfig)
    {
        this.queryManager = requireNonNull(queryManager, "queryManager is null");
        this.queries = requireNonNull(queries, "queries is null");
        this.resultStreams = requireNonNull(resultStreams, "resultStreams is null");
        this.resultsHeaders = requireNonNull(resultsHeaders, "resultsHeaders is null");
        this.responseExecutor = requireNonNull(responseExecutor, "responseExecutor is null");
        this.compressionEnabled = serverConfig.isQueryResultsCompressionEnabled();
    }

    @GET
    @Path("{queryId}/{slug}/{token}")
    @Produces(MediaType.APPLICATION_JSON)
    public void getQueryResults(
            @PathParam("queryId") QueryId queryId,
            @PathParam("slug") String slug,
            @PathParam("token") long token,
            @BeanParam ExternalUriInfo externalUriInfo,
            @Suspended AsyncResponse asyncResponse)
    {
        Query query = queries.getQuery(queryId, slug, token);
        asyncQueryResults(query, token, externalUriInfo, asyncResponse);
    }

    @GET
    @Path("{queryId}/{slug}/{token}")
    @Produces(PRODUCES_RESULT_STREAM)
    public void streamQueryResults(
            @PathParam("queryId") QueryId queryId,
            @PathParam("slug") String slug,
            @PathParam("token") long token,
            @BeanParam ExternalUriInfo externalUriInfo,
            @Context HttpHeaders httpHeaders,
            @Suspended AsyncResponse asyncResponse)
    {
        Query query = queries.getQuery(queryId, slug, token);
        Optional<ResultStreamOptions> options = acceptedResultStream(httpHeaders);
        if (options.isEmpty()) {
            asyncQueryResults(query, token, externalUriInfo, asyncResponse);
            return;
        }
        queryManager.recordHeartbeat(queryId);
        ResultStreamMessages messages = resultStreams.getMessages(query, options.get());
        messages.checkAvailable(token);
        messages.recordUse();
        resultStreams.respond(asyncResponse, queryId, output -> resultStreams.writeResults(query, token, options.get(), externalUriInfo, output));
    }

    /// The client has the result with this token, and the ones before it.
    @POST
    @Path("{queryId}/{slug}/{token}/ack")
    public Response acknowledge(@PathParam("queryId") QueryId queryId, @PathParam("slug") String slug, @PathParam("token") long token)
    {
        Query query = getStartedQuery(queryId, slug, token);
        queryManager.recordHeartbeat(queryId);
        query.getStartedMessages().ifPresent(messages -> messages.acknowledge(token));
        return Response.noContent().build();
    }

    @HEAD
    @Path("{queryId}/{slug}/{token}")
    @Produces(MediaType.APPLICATION_JSON)
    public Response heartbeat(@PathParam("queryId") QueryId queryId, @PathParam("slug") String slug, @PathParam("token") long token)
    {
        Query query = getStartedQuery(queryId, slug, token);
        queryManager.recordHeartbeat(queryId);
        query.getStartedMessages().ifPresent(ResultStreamMessages::recordUse);
        return Response.ok().build();
    }

    private Query getStartedQuery(QueryId queryId, String slug, long token)
    {
        return queries.getStartedQuery(queryId)
                .filter(query -> query.isSlugValid(slug, token))
                .orElseThrow(() -> new NotFoundException("Query not found"));
    }

    private void asyncQueryResults(
            Query query,
            long token,
            ExternalUriInfo externalUriInfo,
            AsyncResponse asyncResponse)
    {
        query.recordHeartbeat();
        ListenableFuture<QueryResultsResponse> queryResultsFuture = query.waitForResults(token, externalUriInfo, MAX_WAIT_TIME);

        ListenableFuture<Response> response = Futures.transform(queryResultsFuture, this::toResponse, directExecutor());

        bindAsyncResponse(asyncResponse, response, responseExecutor);
    }

    private Response toResponse(QueryResultsResponse resultsResponse)
    {
        ResponseBuilder response = Response.ok(resultsResponse.queryResults(), MediaType.APPLICATION_JSON_TYPE);

        resultsHeaders.get(resultsResponse).forEach(response::header);

        if (!compressionEnabled) {
            response.encoding("identity");
        }

        resultsResponse.queryDataEncoding()
                .ifPresent(encoding -> response.header(TRINO_HEADERS.responseQueryDataEncoding(), encoding));

        return response.build();
    }

    @DELETE
    @Path("{queryId}/{slug}/{token}")
    @Produces(MediaType.APPLICATION_JSON)
    public Response cancelQuery(
            @PathParam("queryId") QueryId queryId,
            @PathParam("slug") String slug,
            @PathParam("token") long token)
    {
        Optional<Query> query = queries.getStartedQuery(queryId);
        if (query.isPresent()) {
            if (!query.get().isSlugValid(slug, token)) {
                throw new NotFoundException("Query not found");
            }
            query.get().cancel();
            return Response.noContent().build();
        }

        // cancel the query execution directly instead of creating the statement client
        try {
            if (!queryManager.getQuerySlug(queryId).isValid(EXECUTING_QUERY, slug, token)) {
                throw new NotFoundException("Query not found");
            }
            queryManager.cancelQuery(queryId);
            return Response.noContent().build();
        }
        catch (NoSuchElementException e) {
            throw new NotFoundException("Query not found");
        }
    }

    @DELETE
    @Path("partialCancel/{queryId}/{stage}/{slug}/{token}")
    public void partialCancel(
            @PathParam("queryId") QueryId queryId,
            @PathParam("stage") int stage,
            @PathParam("slug") String slug,
            @PathParam("token") long token)
    {
        Query query = queries.getQuery(queryId, slug, token);
        query.partialCancel(stage);
    }
}
