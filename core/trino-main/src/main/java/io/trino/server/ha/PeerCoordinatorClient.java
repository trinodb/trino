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

import com.google.common.collect.ImmutableList;
import com.google.inject.Inject;
import io.airlift.http.client.FullJsonResponseHandler.JsonResponse;
import io.airlift.http.client.HttpClient;
import io.airlift.http.client.HttpClient.HttpResponseFuture;
import io.airlift.http.client.Request;
import io.airlift.json.JsonCodec;
import io.airlift.log.Logger;
import io.airlift.units.Duration;
import io.trino.node.InternalNode;
import io.trino.node.InternalNodeManager;
import io.trino.node.PeerCoordinator;
import io.trino.server.BasicQueryInfo;
import io.trino.server.ui.ClusterStats;

import java.net.URI;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static io.airlift.http.client.FullJsonResponseHandler.createFullJsonResponseHandler;
import static io.airlift.http.client.HttpStatus.OK;
import static io.airlift.http.client.HttpUriBuilder.uriBuilderFrom;
import static io.airlift.http.client.Request.Builder.prepareGet;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.NANOSECONDS;

/**
 * Sends a request to all other coordinators at once. One that does not answer in time is left out, so that it never
 * blocks or fails a cluster-wide view.
 */
public class PeerCoordinatorClient
{
    private static final Logger log = Logger.get(PeerCoordinatorClient.class);

    private final InternalNodeManager nodeManager;
    private final HttpClient httpClient;
    private final JsonCodec<List<BasicQueryInfo>> queriesCodec;
    private final JsonCodec<List<RuntimeQueryInfo>> runtimeQueriesCodec;
    private final JsonCodec<ClusterStats> statsCodec;
    private final Duration requestTimeout;

    @Inject
    public PeerCoordinatorClient(
            InternalNodeManager nodeManager,
            @ForPeerCoordinators HttpClient httpClient,
            JsonCodec<List<BasicQueryInfo>> queriesCodec,
            JsonCodec<List<RuntimeQueryInfo>> runtimeQueriesCodec,
            JsonCodec<ClusterStats> statsCodec,
            CoordinatorHighAvailabilityConfig config)
    {
        this.nodeManager = requireNonNull(nodeManager, "nodeManager is null");
        this.httpClient = requireNonNull(httpClient, "httpClient is null");
        this.queriesCodec = requireNonNull(queriesCodec, "queriesCodec is null");
        this.runtimeQueriesCodec = requireNonNull(runtimeQueriesCodec, "runtimeQueriesCodec is null");
        this.statsCodec = requireNonNull(statsCodec, "statsCodec is null");
        this.requestTimeout = config.getPeerRequestTimeout();
    }

    public List<BasicQueryInfo> getQueries()
    {
        return fetchFromPeers(PeerQueryResource.QUERIES_PATH, queriesCodec).stream()
                .flatMap(List::stream)
                .collect(toImmutableList());
    }

    public List<RuntimeQueryInfo> getRuntimeQueries()
    {
        return fetchFromPeers(PeerQueryResource.RUNTIME_QUERIES_PATH, runtimeQueriesCodec).stream()
                .flatMap(List::stream)
                .collect(toImmutableList());
    }

    public List<ClusterStats> getStats()
    {
        return fetchFromPeers(PeerQueryResource.STATS_PATH, statsCodec);
    }

    private <T> List<T> fetchFromPeers(String path, JsonCodec<T> codec)
    {
        long deadline = System.nanoTime() + requestTimeout.roundTo(NANOSECONDS);
        Map<URI, HttpResponseFuture<JsonResponse<T>>> responses = nodeManager.getPeerCoordinators().stream()
                .filter(PeerCoordinatorClient::isResponding)
                .map(PeerCoordinator::node)
                .map(InternalNode::getInternalUri)
                .collect(toImmutableMap(uri -> uri, uri -> httpClient.executeAsync(createRequest(uri, path), createFullJsonResponseHandler(codec))));

        ImmutableList.Builder<T> results = ImmutableList.builder();
        for (Map.Entry<URI, HttpResponseFuture<JsonResponse<T>>> entry : responses.entrySet()) {
            HttpResponseFuture<JsonResponse<T>> future = entry.getValue();
            try {
                JsonResponse<T> response = future.get(deadline - System.nanoTime(), NANOSECONDS);
                if (response.getStatusCode() == OK.code() && response.hasValue()) {
                    results.add(response.getValue());
                }
                else {
                    log.warn("Coordinator %s did not answer: HTTP status %s, %s", entry.getKey(), response.getStatusCode(), response.getException());
                }
            }
            catch (ExecutionException | TimeoutException e) {
                future.cancel(true);
                log.warn("Coordinator %s did not answer: %s", entry.getKey(), e);
            }
            catch (InterruptedException e) {
                responses.values().forEach(response -> response.cancel(true));
                Thread.currentThread().interrupt();
                throw new RuntimeException("Interrupted while waiting for other coordinators", e);
            }
        }
        return results.build();
    }

    private static boolean isResponding(PeerCoordinator peer)
    {
        return switch (peer.state()) {
            case ACTIVE, DRAINING, DRAINED, SHUTTING_DOWN -> true;
            case INACTIVE, INVALID, GONE -> false;
        };
    }

    private static Request createRequest(URI uri, String path)
    {
        return prepareGet()
                .setUri(uriBuilderFrom(uri).replacePath(path).build())
                .build();
    }
}
