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
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.ListMultimap;
import com.google.inject.Inject;
import io.airlift.http.client.HttpClient;
import io.airlift.http.client.HttpClient.HttpResponseFuture;
import io.airlift.http.client.Request;
import io.airlift.http.client.Response;
import io.airlift.http.client.ResponseHandler;
import io.airlift.json.JsonCodec;
import io.airlift.log.Logger;
import io.trino.execution.QueryIdGenerator;
import io.trino.node.InternalNode;
import io.trino.node.InternalNodeManager;
import io.trino.node.PeerCoordinator;
import io.trino.server.ha.ForwardedRequest.ForwardedIdentity;
import io.trino.spi.QueryId;
import io.trino.spi.security.Identity;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.net.ConnectException;
import java.net.URI;
import java.time.Instant;
import java.util.Locale;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;

import static com.google.common.base.Throwables.getCausalChain;
import static io.airlift.http.client.StaticBodyGenerator.createStaticBodyGenerator;
import static io.airlift.json.JsonCodec.jsonCodec;
import static io.trino.node.NodeState.GONE;
import static io.trino.server.ha.ForwardedRequest.FORWARDED_REQUEST_HEADER;
import static jakarta.ws.rs.core.HttpHeaders.CONTENT_TYPE;
import static jakarta.ws.rs.core.MediaType.APPLICATION_JSON;
import static jakarta.ws.rs.core.MediaType.TEXT_PLAIN;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.requireNonNull;
import static java.util.Objects.requireNonNullElse;
import static java.util.concurrent.TimeUnit.SECONDS;

/**
 * Sends client requests to the coordinator that can answer them. A request about a query goes to the
 * coordinator that the query ID names, so any coordinator can answer for any query without shared state.
 */
public class QueryForwarder
{
    private static final Logger log = Logger.get(QueryForwarder.class);
    private static final JsonCodec<CoordinatorError> ERROR_CODEC = jsonCodec(CoordinatorError.class);

    // Another coordinator can take a new query, so a client does not have to wait for one that hangs
    private static final long SHORT_REQUEST_TIMEOUT_SECONDS = 10;

    private static final Set<String> HOP_BY_HOP_HEADERS = ImmutableSet.of(
            "connection", "content-length", "expect", "host", "http2-settings", "keep-alive", "proxy-authenticate", "proxy-authorization", "proxy-connection", "te", "trailer", "transfer-encoding", "upgrade");
    // The first coordinator authenticated the client, and the owner must not see the credentials or trust what the client claims
    private static final Set<String> CLIENT_ONLY_HEADERS = ImmutableSet.of(
            "authorization", "cookie", "forwarded", "traceparent", "tracestate", "x-trino-internal-bearer", FORWARDED_REQUEST_HEADER.toLowerCase(Locale.ENGLISH));

    private final InternalNodeManager nodeManager;
    private final PeerDiscovery peerDiscovery;
    private final HttpClient httpClient;
    private final String localCoordinatorId;
    private final URI localBaseUri;

    @Inject
    public QueryForwarder(InternalNodeManager nodeManager, PeerDiscovery peerDiscovery, @ForPeerCoordinators HttpClient httpClient, QueryIdGenerator queryIdGenerator, InternalNode currentNode)
    {
        this.nodeManager = requireNonNull(nodeManager, "nodeManager is null");
        this.peerDiscovery = requireNonNull(peerDiscovery, "peerDiscovery is null");
        this.httpClient = requireNonNull(httpClient, "httpClient is null");
        this.localCoordinatorId = queryIdGenerator.getCoordinatorId();
        this.localBaseUri = currentNode.getInternalUri().resolve("/");
    }

    public boolean isOwnedByPeer(QueryId queryId)
    {
        return QueryIdGenerator.extractCoordinatorId(queryId)
                .filter(coordinatorId -> !coordinatorId.equals(localCoordinatorId))
                .isPresent();
    }

    /**
     * Kills a query of another coordinator and returns the HTTP status code of its answer.
     */
    public int killQuery(QueryId queryId, String message, Identity identity)
    {
        return forward(
                queryId,
                "PUT",
                "/v1/query/" + queryId + "/killed",
                ImmutableListMultimap.of(CONTENT_TYPE, TEXT_PLAIN),
                requireNonNullElse(message, "").getBytes(UTF_8),
                new ForwardedRequest(localBaseUri, Optional.empty(), Optional.of(ForwardedIdentity.from(identity)), Optional.empty())).statusCode();
    }

    /**
     * Returns the answer of the owner, or an error that tells whether the query is lost (410) or the request can be tried again (503).
     */
    ForwardedResponse forward(QueryId queryId, String method, String rawPathAndQuery, ListMultimap<String, String> headers, byte[] body, ForwardedRequest forwardedRequest)
    {
        String ownerId = QueryIdGenerator.extractCoordinatorId(queryId).orElseThrow();
        Optional<PeerCoordinator> owner = nodeManager.getPeerCoordinators().stream()
                .filter(peer -> peer.coordinatorId().equals(ownerId))
                .findFirst();
        // the owner can be a coordinator that started just now, or this coordinator started just now
        if (owner.isEmpty() && (isCreatedRecently(queryId) || !peerDiscovery.isComplete())) {
            return coordinatorNotResponding(queryId);
        }
        if (owner.isEmpty() || owner.get().state() == GONE) {
            return coordinatorUnavailable(queryId);
        }

        InternalNode ownerNode = owner.get().node();
        try {
            return httpClient.execute(createRequest(ownerNode, method, rawPathAndQuery, headers, body, forwardedRequest), new ForwardedResponseHandler());
        }
        catch (RuntimeException e) {
            if (getCausalChain(e).stream().anyMatch(ConnectException.class::isInstance)) {
                // no process listens at the address, so the state of the query is lost
                log.warn("Coordinator %s of query %s refused a connection", ownerNode, queryId);
                return coordinatorUnavailable(queryId);
            }
            log.warn(e, "Failed to forward a request for query %s to coordinator %s", queryId, ownerNode);
            return coordinatorNotResponding(queryId);
        }
    }

    /**
     * Returns the answer of the given coordinator to a short request, or throws when it does not answer.
     */
    ForwardedResponse forward(InternalNode coordinator, String method, String rawPathAndQuery, ListMultimap<String, String> headers, byte[] body, ForwardedRequest forwardedRequest)
    {
        Request request = createRequest(coordinator, method, rawPathAndQuery, headers, body, forwardedRequest);
        HttpResponseFuture<ForwardedResponse> response = httpClient.executeAsync(request, new ForwardedResponseHandler());
        try {
            return response.get(SHORT_REQUEST_TIMEOUT_SECONDS, SECONDS);
        }
        catch (ExecutionException | TimeoutException e) {
            response.cancel(true);
            throw new RuntimeException("Request to coordinator %s failed".formatted(coordinator), e);
        }
        catch (InterruptedException e) {
            response.cancel(true);
            Thread.currentThread().interrupt();
            throw new RuntimeException("Interrupted while waiting for coordinator %s".formatted(coordinator), e);
        }
    }

    private static Request createRequest(InternalNode coordinator, String method, String rawPathAndQuery, ListMultimap<String, String> headers, byte[] body, ForwardedRequest forwardedRequest)
    {
        URI coordinatorUri = coordinator.getInternalUri();
        Request.Builder request = Request.builder()
                .setMethod(method)
                .setUri(URI.create("%s://%s%s".formatted(coordinatorUri.getScheme(), coordinatorUri.getRawAuthority(), rawPathAndQuery)))
                .setFollowRedirects(false);
        headers.forEach((name, value) -> {
            String lowerCaseName = name.toLowerCase(Locale.ENGLISH);
            if (!HOP_BY_HOP_HEADERS.contains(lowerCaseName) && !CLIENT_ONLY_HEADERS.contains(lowerCaseName) && !lowerCaseName.startsWith("x-forwarded-")) {
                request.addHeader(name, value);
            }
        });
        request.setHeader(FORWARDED_REQUEST_HEADER, forwardedRequest.toHeaderValue());
        if (body.length > 0) {
            request.setBodyGenerator(createStaticBodyGenerator(body));
        }

        return request.build();
    }

    static ForwardedResponse coordinatorUnavailable(QueryId queryId)
    {
        return error(410, new CoordinatorError("COORDINATOR_UNAVAILABLE", queryId, "Query %s is lost because its coordinator is no longer running. Please run the query again.".formatted(queryId)));
    }

    private static ForwardedResponse coordinatorNotResponding(QueryId queryId)
    {
        return error(503, new CoordinatorError("COORDINATOR_NOT_RESPONDING", queryId, "The coordinator of query %s is not responding. Please try again.".formatted(queryId)));
    }

    private static ForwardedResponse error(int statusCode, CoordinatorError error)
    {
        return new ForwardedResponse(statusCode, ImmutableListMultimap.of(CONTENT_TYPE, APPLICATION_JSON), ERROR_CODEC.toJsonBytes(error));
    }

    private static boolean isCreatedRecently(QueryId queryId)
    {
        return QueryIdGenerator.extractCreateTime(queryId)
                .filter(createTime -> createTime.isAfter(Instant.now().minus(PeerDiscovery.DISCOVERY_TIME)))
                .isPresent();
    }

    public record CoordinatorError(String errorName, QueryId queryId, String message)
    {
        public CoordinatorError
        {
            requireNonNull(errorName, "errorName is null");
            requireNonNull(queryId, "queryId is null");
            requireNonNull(message, "message is null");
        }
    }

    record ForwardedResponse(int statusCode, ListMultimap<String, String> headers, byte[] body)
    {
        public ForwardedResponse
        {
            headers = ImmutableListMultimap.copyOf(headers);
            requireNonNull(body, "body is null");
        }
    }

    private static class ForwardedResponseHandler
            implements ResponseHandler<ForwardedResponse, RuntimeException>
    {
        @Override
        public ForwardedResponse handleException(Request request, Exception exception)
        {
            if (exception instanceof IOException ioException) {
                throw new UncheckedIOException(ioException);
            }
            throw new RuntimeException(exception);
        }

        @Override
        public ForwardedResponse handle(Request request, Response response)
        {
            ImmutableListMultimap.Builder<String, String> headers = ImmutableListMultimap.builder();
            response.getHeaders().forEach((name, value) -> {
                if (!HOP_BY_HOP_HEADERS.contains(name.toString()) && !name.toString().equals("date")) {
                    headers.put(name.toString(), value);
                }
            });
            try (InputStream body = response.getInputStream()) {
                return new ForwardedResponse(response.getStatusCode(), headers.build(), body.readAllBytes());
            }
            catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
    }
}
