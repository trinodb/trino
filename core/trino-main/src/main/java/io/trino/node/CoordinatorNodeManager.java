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
package io.trino.node;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Ticker;
import com.google.common.collect.Comparators;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.errorprone.annotations.ThreadSafe;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import com.google.inject.Inject;
import io.airlift.http.client.HttpClient;
import io.airlift.log.Logger;
import io.airlift.node.NodeInfo;
import io.airlift.units.Duration;
import io.trino.execution.QueryManagerConfig;
import io.trino.operator.DirectExchangeClientConfig;
import io.trino.server.NodeStateManager.CurrentNodeState;
import io.trino.spi.HostAddress;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.weakref.jmx.Managed;

import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Supplier;

import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.airlift.concurrent.MoreFutures.getFutureValue;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.trino.node.NodeState.ACTIVE;
import static io.trino.node.NodeState.GONE;
import static io.trino.node.NodeState.INACTIVE;
import static io.trino.node.NodeState.INVALID;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static java.util.function.Function.identity;

@ThreadSafe
public final class CoordinatorNodeManager
        implements InternalNodeManager
{
    private static final Logger log = Logger.get(CoordinatorNodeManager.class);

    private final Supplier<NodeState> currentNodeState;
    private final NodeInventory nodeInventory;
    private final String expectedNodeEnvironment;
    private final ConcurrentHashMap<URI, RemoteNodeState> nodeStates = new ConcurrentHashMap<>();
    private final HttpClient httpClient;
    private final ScheduledExecutorService nodeStateUpdateExecutor;
    private final ExecutorService nodeStateEventExecutor;
    private final InternalNode currentNode;
    private final Cohort currentCohort;
    private final long goneHostRetentionNanos;
    // Hosts of gone nodes that are no longer tracked, with the retention deadline starting when the entry is dropped
    private final ConcurrentHashMap<HostAddress, Long> untrackedGoneHosts = new ConcurrentHashMap<>();
    private final Ticker ticker;

    @GuardedBy("this")
    private AllNodes allNodes;

    @GuardedBy("this")
    private Set<InternalNode> invalidNodes;

    @GuardedBy("this")
    private Map<HostAddress, InternalNode> goneNodes;

    @GuardedBy("this")
    private final List<Consumer<AllNodes>> listeners = new ArrayList<>();

    @Inject
    public CoordinatorNodeManager(
            NodeInventory nodeInventory,
            NodeInfo nodeInfo,
            InternalNode currentNode,
            Cohort currentCohort,
            CurrentNodeState currentNodeState,
            @ForNodeManager HttpClient httpClient,
            QueryManagerConfig queryManagerConfig,
            DirectExchangeClientConfig exchangeClientConfig)
    {
        this(nodeInventory,
                currentNode,
                currentCohort,
                currentNodeState,
                nodeInfo.getEnvironment(),
                httpClient,
                // remember the host for the longer configured request retry duration, starting when the entry is dropped
                Comparators.max(queryManagerConfig.getRemoteTaskMaxErrorDuration(), exchangeClientConfig.getMaxErrorDuration()),
                Ticker.systemTicker());
    }

    @VisibleForTesting
    CoordinatorNodeManager(
            NodeInventory nodeInventory,
            InternalNode currentNode,
            Cohort currentCohort,
            Supplier<NodeState> currentNodeState,
            String expectedNodeEnvironment,
            HttpClient httpClient,
            Duration goneHostRetention,
            Ticker ticker)
    {
        this.nodeInventory = requireNonNull(nodeInventory, "nodeInventory is null");
        this.currentNode = requireNonNull(currentNode, "currentNode is null");
        this.currentCohort = requireNonNull(currentCohort, "currentCohort is null");
        this.currentNodeState = requireNonNull(currentNodeState, "currentNodeState is null");
        this.expectedNodeEnvironment = requireNonNull(expectedNodeEnvironment, "expectedNodeEnvironment is null");
        this.httpClient = requireNonNull(httpClient, "httpClient is null");
        this.goneHostRetentionNanos = goneHostRetention.roundTo(NANOSECONDS);
        this.nodeStateUpdateExecutor = newSingleThreadScheduledExecutor(daemonThreadsNamed("node-state-poller-%s"));
        this.nodeStateEventExecutor = newCachedThreadPool(daemonThreadsNamed("node-state-events-%s"));
        this.ticker = requireNonNull(ticker, "ticker is null");

        refreshNodes(false);
    }

    @PostConstruct
    public void startPollingNodeStates()
    {
        nodeStateUpdateExecutor.scheduleWithFixedDelay(() -> {
            try {
                refreshNodes(false);
            }
            catch (Exception e) {
                log.error(e, "Error polling state of nodes");
            }
        }, 5, 5, TimeUnit.SECONDS);
        refreshNodes(false);
    }

    @PreDestroy
    public void stop()
    {
        nodeStateUpdateExecutor.shutdown();
        nodeStateEventExecutor.shutdown();
    }

    @Override
    public boolean refreshNodes(boolean forceAndWait)
    {
        // Add new nodes
        Set<URI> listedNodes = nodeInventory.getNodes();
        for (URI uri : listedNodes) {
            if (uri.equals(currentNode.getInternalUri())) {
                // Skip the current node
                continue;
            }

            // Mark the node as seen, and get the current state
            RemoteNodeState remoteNodeState = nodeStates.computeIfAbsent(
                    uri,
                    _ -> new RemoteNodeState(
                            uri,
                            expectedNodeEnvironment,
                            currentCohort,
                            httpClient,
                            ticker));
            remoteNodeState.setSeen();
        }

        // Remove nodes that are no longer present. A node is kept until it has not been listed for 30 seconds,
        // to ride out gaps in the inventory. A drained or invalid node is removed as soon as the inventory stops
        // listing it, so its entry does not keep probing a process restarted at the same address for 30 seconds.
        for (var entry : nodeStates.entrySet()) {
            RemoteNodeState remoteNodeState = entry.getValue();
            NodeState state = remoteNodeState.getState();
            if (remoteNodeState.isMissing() || (!listedNodes.contains(entry.getKey()) && canRemoveOnceUnlisted(remoteNodeState.getStateInCohort()))) {
                if (remoteNodeState.hasBeenActive() && !remoteNodeState.lastReportedDrainedOrShuttingDown()) {
                    log.info("Previously active node is missing: %s", entry.getKey());
                }
                if (state == GONE) {
                    remoteNodeState.getInternalNode().ifPresent(node -> untrackedGoneHosts.put(node.getHostAndPort(), ticker.read() + goneHostRetentionNanos));
                }
                nodeStates.remove(entry.getKey());
            }
        }
        long now = ticker.read();
        untrackedGoneHosts.values().removeIf(retainedUntil -> retainedUntil - now <= 0);

        // Schedule refresh
        ListenableFuture<List<Boolean>> future = Futures.allAsList(nodeStates.values().stream()
                .map(remoteNodeState -> remoteNodeState.asyncRefresh(forceAndWait))
                .toList());
        boolean result = true;
        if (forceAndWait) {
            result = getFutureValue(future).stream().allMatch(Boolean::booleanValue);
        }

        // update indexes
        refreshNodesInternal();

        return result;
    }

    private synchronized void refreshNodesInternal()
    {
        ImmutableSet.Builder<InternalNode> activeNodesBuilder = ImmutableSet.builder();
        ImmutableSet.Builder<InternalNode> inactiveNodesBuilder = ImmutableSet.builder();
        ImmutableSet.Builder<InternalNode> drainingNodesBuilder = ImmutableSet.builder();
        ImmutableSet.Builder<InternalNode> drainedNodesBuilder = ImmutableSet.builder();
        ImmutableSet.Builder<InternalNode> shuttingDownNodesBuilder = ImmutableSet.builder();
        ImmutableSet.Builder<InternalNode> invalidNodesBuilder = ImmutableSet.builder();
        ImmutableSet.Builder<InternalNode> goneNodesBuilder = ImmutableSet.builder();

        switch (currentNodeState()) {
            case ACTIVE -> activeNodesBuilder.add(currentNode);
            // INVALID or GONE should never happen, but if it does, treat as INACTIVE to avoid exceptions
            case INACTIVE, INVALID, GONE -> inactiveNodesBuilder.add(currentNode);
            case DRAINING -> drainingNodesBuilder.add(currentNode);
            case DRAINED -> drainedNodesBuilder.add(currentNode);
            case SHUTTING_DOWN -> shuttingDownNodesBuilder.add(currentNode);
        }

        for (RemoteNodeState remoteNodeState : nodeStates.values()) {
            InternalNode node = remoteNodeState.getInternalNode().orElse(null);
            if (node == null) {
                continue;
            }
            switch (remoteNodeState.getState()) {
                case ACTIVE -> {
                    activeNodesBuilder.add(node);
                    // forget a gone host once a node at its address is active, so the new process's failures are not reported as the old one's
                    untrackedGoneHosts.remove(node.getHostAndPort());
                }
                case INACTIVE -> inactiveNodesBuilder.add(node);
                case DRAINING -> drainingNodesBuilder.add(node);
                case DRAINED -> drainedNodesBuilder.add(node);
                case SHUTTING_DOWN -> shuttingDownNodesBuilder.add(node);
                case INVALID -> invalidNodesBuilder.add(node);
                case GONE -> goneNodesBuilder.add(node);
            }
        }

        this.invalidNodes = invalidNodesBuilder.build();
        this.goneNodes = goneNodesBuilder.build().stream()
                .collect(toImmutableMap(InternalNode::getHostAndPort, identity()));

        Set<InternalNode> activeNodes = activeNodesBuilder.build();
        Set<InternalNode> drainingNodes = drainingNodesBuilder.build();
        Set<InternalNode> drainedNodes = drainedNodesBuilder.build();
        Set<InternalNode> inactiveNodes = inactiveNodesBuilder.build();
        Set<InternalNode> shuttingDownNodes = shuttingDownNodesBuilder.build();

        Set<InternalNode> coordinators = activeNodes.stream()
                .filter(InternalNode::isCoordinator)
                .collect(toImmutableSet());

        AllNodes allNodes = new AllNodes(activeNodes, inactiveNodes, drainingNodes, drainedNodes, shuttingDownNodes, coordinators);
        // only update if all nodes actually changed (note: this does not include the connectors registered with the nodes)
        if (!allNodes.equals(this.allNodes)) {
            // assign allNodes to a local variable for use in the callback below
            this.allNodes = allNodes;

            // notify listeners
            List<Consumer<AllNodes>> listeners = ImmutableList.copyOf(this.listeners);
            nodeStateEventExecutor.submit(() -> listeners.forEach(listener -> listener.accept(allNodes)));
        }
    }

    private NodeState currentNodeState()
    {
        NodeState state = currentNodeState.get();
        if (!currentNode.isCoordinator()) {
            return state;
        }
        return switch (state) {
            // a coordinator that drains still schedules coordinator tasks of its remaining queries on itself
            case DRAINING, DRAINED, SHUTTING_DOWN -> ACTIVE;
            case ACTIVE, INACTIVE, INVALID, GONE -> state;
        };
    }

    @Override
    public synchronized AllNodes getAllNodes()
    {
        return allNodes;
    }

    @Override
    public Set<PeerCoordinator> getPeerCoordinators()
    {
        ImmutableSet.Builder<PeerCoordinator> peers = ImmutableSet.builder();
        for (RemoteNodeState remoteNodeState : nodeStates.values()) {
            NodeState state = getPeerState(remoteNodeState);
            Optional<Cohort> cohort = remoteNodeState.getCohort();
            Optional<InternalNode> node = remoteNodeState.getInternalNode();
            Optional<String> coordinatorId = remoteNodeState.getCoordinatorId();
            if (state != INVALID && node.isPresent() && node.get().isCoordinator() && coordinatorId.isPresent() && cohort.isPresent()) {
                peers.add(new PeerCoordinator(node.get(), coordinatorId.get(), cohort.get(), state));
            }
        }
        return peers.build();
    }

    private static NodeState getPeerState(RemoteNodeState remoteNodeState)
    {
        NodeState state = remoteNodeState.getStateInCohort();
        // a coordinator that is starting already reports to be active, but it cannot answer other coordinators
        if (state == ACTIVE && remoteNodeState.isStarting()) {
            return INACTIVE;
        }
        return state;
    }

    @Override
    public Set<CohortNode> getNodesOfAllCohorts()
    {
        ImmutableSet.Builder<CohortNode> nodes = ImmutableSet.builder();
        nodes.add(new CohortNode(currentNode, currentCohort, currentNodeState.get()));
        for (RemoteNodeState remoteNodeState : nodeStates.values()) {
            NodeState state = getPeerState(remoteNodeState);
            Optional<Cohort> cohort = remoteNodeState.getCohort();
            Optional<InternalNode> node = remoteNodeState.getInternalNode();
            if (state != INVALID && node.isPresent() && cohort.isPresent()) {
                nodes.add(new CohortNode(node.get(), cohort.get(), state));
            }
        }
        return nodes.build();
    }

    @Managed
    public int getActiveNodeCount()
    {
        return getAllNodes().activeNodes().size();
    }

    @Managed
    public int getInactiveNodeCount()
    {
        return getAllNodes().inactiveNodes().size();
    }

    @Managed
    public int getDrainingNodeCount()
    {
        return getAllNodes().drainingNodes().size();
    }

    @Managed
    public int getDrainedNodeCount()
    {
        return getAllNodes().drainedNodes().size();
    }

    @Managed
    public int getShuttingDownNodeCount()
    {
        return getAllNodes().shuttingDownNodes().size();
    }

    @Managed
    public int getActiveCoordinatorCount()
    {
        return getAllNodes().activeCoordinators().size();
    }

    @Managed
    public int getActiveWorkerCount()
    {
        AllNodes allNodes = getAllNodes();
        return allNodes.activeNodes().size() - allNodes.activeCoordinators().size();
    }

    @VisibleForTesting
    synchronized Set<InternalNode> getInvalidNodes()
    {
        return invalidNodes;
    }

    @Override
    public synchronized boolean isGone(HostAddress hostAddress)
    {
        requireNonNull(hostAddress, "hostAddress is null");
        if (goneNodes.containsKey(hostAddress)) {
            return true;
        }
        Long retainedUntil = untrackedGoneHosts.get(hostAddress);
        return retainedUntil != null && retainedUntil - ticker.read() > 0;
    }

    @Override
    public synchronized void addNodeChangeListener(Consumer<AllNodes> listener)
    {
        listeners.add(requireNonNull(listener, "listener is null"));
        AllNodes allNodes = this.allNodes;
        nodeStateEventExecutor.submit(() -> listener.accept(allNodes));
    }

    @Override
    public synchronized void removeNodeChangeListener(Consumer<AllNodes> listener)
    {
        listeners.remove(requireNonNull(listener, "listener is null"));
    }

    private static boolean canRemoveOnceUnlisted(NodeState state)
    {
        return switch (state) {
            case DRAINED, INVALID -> true;
            // An INACTIVE node may have only timed out and still run tasks. A GONE node stays tracked
            // so probing can observe it come back across a short inventory gap and retention starts later.
            case ACTIVE, INACTIVE, DRAINING, SHUTTING_DOWN, GONE -> false;
        };
    }
}
