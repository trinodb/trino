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

import com.google.common.collect.ImmutableListMultimap;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.http.client.testing.TestingHttpClient;
import io.airlift.http.client.testing.TestingResponse;
import io.airlift.json.JsonCodec;
import io.airlift.testing.TestingTicker;
import io.airlift.units.Duration;
import io.trino.server.ServerInfo;
import io.trino.spi.NodeVersion;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.net.ConnectException;
import java.net.SocketTimeoutException;
import java.net.URI;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.net.MediaType.JSON_UTF_8;
import static io.airlift.concurrent.MoreFutures.getFutureValue;
import static io.airlift.http.client.HeaderNames.CONTENT_TYPE;
import static io.airlift.http.client.HttpStatus.OK;
import static io.trino.node.NodeState.ACTIVE;
import static io.trino.node.NodeState.DRAINED;
import static io.trino.node.NodeState.DRAINING;
import static io.trino.node.NodeState.GONE;
import static io.trino.node.NodeState.INACTIVE;
import static io.trino.node.NodeState.INVALID;
import static io.trino.node.NodeState.SHUTTING_DOWN;
import static io.trino.node.RemoteNodeState.UNKNOWN_INSTANCE_ID;
import static io.trino.testing.assertions.Assert.assertEqualsIgnoreOrder;
import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;

class TestCoordinatorNodeManager
{
    private static final JsonCodec<ServerInfo> SERVER_INFO_JSON_CODEC = JsonCodec.jsonCodec(ServerInfo.class);
    private static final String COORDINATOR_ID = "abcde";
    private static final String EXPECTED_ENVIRONMENT = "test_1";
    private static final Cohort COHORT = new Cohort(new NodeVersion("1"), Optional.empty());
    private static final Duration GONE_HOST_RETENTION = new Duration(1, MINUTES);

    private final Set<InternalNode> activeNodes;
    private final Set<InternalNode> inactiveNodes;
    private final Set<InternalNode> invalidNodes;
    private final InternalNode coordinator;
    private final InternalNode currentNode;
    private final TestingHttpClient testHttpClient;

    TestCoordinatorNodeManager()
    {
        NodeVersion expectedVersion = new NodeVersion("1");
        coordinator = new InternalNode(UUID.randomUUID().toString(), UUID.randomUUID().toString(), URI.create("https://192.0.2.8"), expectedVersion, true);
        currentNode = new InternalNode(UUID.randomUUID().toString(), UUID.randomUUID().toString(), URI.create("https://192.0.1.1"), expectedVersion, false);

        activeNodes = ImmutableSet.of(
                copy(currentNode),
                new InternalNode(UUID.randomUUID().toString(), UUID.randomUUID().toString(), URI.create("https://192.0.2.1:8080"), expectedVersion, false),
                new InternalNode(UUID.randomUUID().toString(), UUID.randomUUID().toString(), URI.create("https://192.0.2.3"), expectedVersion, false),
                coordinator);
        inactiveNodes = ImmutableSet.of(
                new InternalNode(UUID.randomUUID().toString(), UUID.randomUUID().toString(), URI.create("https://192.0.3.9"), expectedVersion, false),
                new InternalNode(UUID.randomUUID().toString(), UUID.randomUUID().toString(), URI.create("https://192.0.4.9"), expectedVersion, false));
        invalidNodes = ImmutableSet.of(
                new InternalNode("bad_version_unknown", "bad_version_unknown-instance", URI.create("https://192.0.7.1"), NodeVersion.UNKNOWN, false),
                new InternalNode("bad_version_2", UNKNOWN_INSTANCE_ID, URI.create("https://192.0.7.2"), new NodeVersion("2"), false),
                new InternalNode("bad_environment", "bad_environment-instance", URI.create("https://192.0.7.3"), expectedVersion, false));

        ImmutableMap.Builder<String, ServerInfo> hostsBuilder = ImmutableMap.builder();
        for (InternalNode activeNode : activeNodes) {
            hostsBuilder.put(activeNode.getInternalUri().getHost(), toServerInfo(activeNode, ACTIVE, EXPECTED_ENVIRONMENT));
        }
        for (InternalNode inactiveNode : inactiveNodes) {
            hostsBuilder.put(inactiveNode.getInternalUri().getHost(), toServerInfo(inactiveNode, INACTIVE, EXPECTED_ENVIRONMENT));
        }
        for (InternalNode invalidNode : invalidNodes) {
            hostsBuilder.put(
                    invalidNode.getInternalUri().getHost(),
                    toServerInfo(invalidNode, INACTIVE, invalidNode.getNodeVersion().equals(expectedVersion) ? "bad_environment" : EXPECTED_ENVIRONMENT));
        }
        Map<String, ServerInfo> allHosts = hostsBuilder.buildOrThrow();

        testHttpClient = new TestingHttpClient(input -> {
            ServerInfo serverInfo = allHosts.get(input.getUri().getHost());
            if (serverInfo == null) {
                throw new IllegalArgumentException("Unknown host: " + input.getUri().getHost());
            }
            return serverInfoResponse(serverInfo);
        });
    }

    @Test
    void testGetAllNodes()
    {
        CoordinatorNodeManager manager = new CoordinatorNodeManager(
                new TestingNodeInventory(),
                copy(currentNode),
                COHORT,
                () -> ACTIVE,
                EXPECTED_ENVIRONMENT,
                testHttpClient,
                GONE_HOST_RETENTION,
                new TestingTicker());
        try {
            AllNodes allNodes = manager.getAllNodes();

            Set<InternalNode> connectorNodes = manager.getNodes(ACTIVE);
            assertThat(connectorNodes).hasSize(4);
            assertThat(connectorNodes.stream().anyMatch(InternalNode::isCoordinator)).isTrue();

            Set<InternalNode> activeNodes = allNodes.activeNodes();
            assertEqualsIgnoreOrder(activeNodes, this.activeNodes);

            for (InternalNode actual : activeNodes) {
                for (InternalNode expected : this.activeNodes) {
                    assertThat(actual).isNotSameAs(expected);
                }
            }

            assertEqualsIgnoreOrder(activeNodes, manager.getNodes(ACTIVE));

            Set<InternalNode> inactiveNodes = allNodes.inactiveNodes();
            assertEqualsIgnoreOrder(inactiveNodes, this.inactiveNodes);

            for (InternalNode actual : inactiveNodes) {
                for (InternalNode expected : this.inactiveNodes) {
                    assertThat(actual).isNotSameAs(expected);
                }
            }

            assertEqualsIgnoreOrder(inactiveNodes, manager.getNodes(INACTIVE));

            assertEqualsIgnoreOrder(manager.getInvalidNodes(), invalidNodes);
        }
        finally {
            manager.stop();
        }
    }

    @Test
    void testGetCoordinators()
    {
        CoordinatorNodeManager manager = new CoordinatorNodeManager(
                new TestingNodeInventory(),
                copy(currentNode),
                COHORT,
                () -> ACTIVE,
                EXPECTED_ENVIRONMENT,
                testHttpClient,
                GONE_HOST_RETENTION,
                new TestingTicker());
        try {
            assertThat(manager.getCoordinators()).isEqualTo(ImmutableSet.of(coordinator));
        }
        finally {
            manager.stop();
        }
    }

    @Test
    @Timeout(60)
    void testNodeChangeListener()
            throws Exception
    {
        // initially only the current node is announced
        TestingNodeInventory selector = new TestingNodeInventory();
        selector.announceNodes(ImmutableSet.of(currentNode));
        TestingTicker testingTicker = new TestingTicker();
        CoordinatorNodeManager manager = new CoordinatorNodeManager(
                selector,
                copy(currentNode),
                COHORT,
                () -> ACTIVE,
                EXPECTED_ENVIRONMENT,
                testHttpClient,
                GONE_HOST_RETENTION,
                testingTicker);
        try {
            BlockingQueue<AllNodes> notifications = new ArrayBlockingQueue<>(100);
            manager.addNodeChangeListener(notifications::add);
            AllNodes allNodes = notifications.take();
            assertThat(manager.getAllNodes()).isSameAs(allNodes);
            assertThat(allNodes.activeNodes()).containsExactly(currentNode);
            assertThat(allNodes.inactiveNodes()).isEmpty();

            // announce all nodes
            testingTicker.increment(5, SECONDS);
            selector.announceNodes(activeNodes, inactiveNodes);
            manager.refreshNodes(true);
            allNodes = notifications.take();
            assertThat(manager.getAllNodes()).isSameAs(allNodes);
            assertThat(allNodes.activeNodes()).isEqualTo(activeNodes);
            assertThat(allNodes.activeCoordinators()).isEqualTo(ImmutableSet.of(coordinator));

            // only announce current node and inactive nodes
            // node manager keeps an unlisted node for 30 seconds, unless it is drained or invalid
            testingTicker.increment(30, SECONDS);
            selector.announceNodes(ImmutableSet.of(currentNode), inactiveNodes);
            manager.refreshNodes(true);
            allNodes = notifications.take();
            assertThat(manager.getAllNodes()).isSameAs(allNodes);
            assertThat(allNodes.activeNodes()).containsExactly(currentNode);
            assertThat(allNodes.inactiveNodes()).isEqualTo(inactiveNodes);
        }
        finally {
            manager.stop();
        }
    }

    @Test
    void testMarksOnlyNodesRefusingConnectionsAsGone()
    {
        InternalNode node = new InternalNode("failing", "failing-instance", URI.create("https://192.0.6.1"), currentNode.getNodeVersion(), true);
        AtomicReference<IOException> probeFailure = new AtomicReference<>();
        AtomicBoolean starting = new AtomicBoolean();
        TestingHttpClient httpClient = new TestingHttpClient(_ -> {
            IOException failure = probeFailure.get();
            if (failure != null) {
                throw failure;
            }
            return serverInfoResponse(toServerInfo(node, ACTIVE, EXPECTED_ENVIRONMENT, Optional.empty(), starting.get()));
        });
        TestingTicker testingTicker = new TestingTicker();
        CoordinatorNodeManager manager = new CoordinatorNodeManager(
                () -> ImmutableSet.of(node.getInternalUri()),
                copy(currentNode),
                COHORT,
                () -> ACTIVE,
                EXPECTED_ENVIRONMENT,
                httpClient,
                GONE_HOST_RETENTION,
                testingTicker);
        try {
            manager.refreshNodes(true);
            assertThat(manager.getAllNodes().activeNodes()).containsExactlyInAnyOrder(currentNode, node);
            assertThat(manager.getPeerCoordinators()).containsExactly(new PeerCoordinator(node, COORDINATOR_ID, COHORT, ACTIVE));
            assertThat(manager.isGone(node.getHostAndPort())).isFalse();

            probeFailure.set(new SocketTimeoutException("Read timed out"));
            testingTicker.increment(5, SECONDS);
            manager.refreshNodes(true);
            assertThat(manager.getAllNodes().inactiveNodes()).containsExactly(node);
            assertThat(manager.getPeerCoordinators()).containsExactly(new PeerCoordinator(node, COORDINATOR_ID, COHORT, INACTIVE));
            assertThat(manager.isGone(node.getHostAndPort())).isFalse();

            probeFailure.set(new ConnectException("Connection refused"));
            testingTicker.increment(5, SECONDS);
            manager.refreshNodes(true);
            assertThat(manager.getAllNodes().inactiveNodes()).isEmpty();
            assertThat(manager.getPeerCoordinators()).containsExactly(new PeerCoordinator(node, COORDINATOR_ID, COHORT, GONE));
            assertThat(manager.isGone(node.getHostAndPort())).isTrue();

            // A subsequent timeout keeps the node GONE until a process answers again
            probeFailure.set(new SocketTimeoutException("Read timed out"));
            testingTicker.increment(5, SECONDS);
            manager.refreshNodes(true);
            assertThat(manager.getAllNodes().inactiveNodes()).isEmpty();
            assertThat(manager.getPeerCoordinators()).containsExactly(new PeerCoordinator(node, COORDINATOR_ID, COHORT, GONE));
            assertThat(manager.isGone(node.getHostAndPort())).isTrue();

            // other coordinators cannot use the process that answers again until its startup is complete
            probeFailure.set(null);
            starting.set(true);
            testingTicker.increment(5, SECONDS);
            manager.refreshNodes(true);
            assertThat(manager.getPeerCoordinators()).containsExactly(new PeerCoordinator(node, COORDINATOR_ID, COHORT, INACTIVE));

            starting.set(false);
            testingTicker.increment(5, SECONDS);
            manager.refreshNodes(true);
            assertThat(manager.getAllNodes().activeNodes()).containsExactlyInAnyOrder(currentNode, node);
            assertThat(manager.getPeerCoordinators()).containsExactly(new PeerCoordinator(node, COORDINATOR_ID, COHORT, ACTIVE));
            assertThat(manager.isGone(node.getHostAndPort())).isFalse();
        }
        finally {
            manager.stop();
        }
    }

    @Test
    void testNodesOfOtherCohort()
    {
        InternalNode node = new InternalNode("other", "other-instance", URI.create("https://192.0.8.1"), currentNode.getNodeVersion(), true);
        TestingHttpClient httpClient = new TestingHttpClient(_ -> serverInfoResponse(toServerInfo(node, DRAINING, EXPECTED_ENVIRONMENT, Optional.of("new-plugins"))));
        AtomicReference<Set<URI>> listedNodes = new AtomicReference<>(ImmutableSet.of(node.getInternalUri()));
        TestingTicker testingTicker = new TestingTicker();
        CoordinatorNodeManager manager = new CoordinatorNodeManager(
                listedNodes::get,
                copy(currentNode),
                COHORT,
                () -> ACTIVE,
                EXPECTED_ENVIRONMENT,
                httpClient,
                GONE_HOST_RETENTION,
                testingTicker);
        try {
            manager.refreshNodes(true);

            // queries of this cohort cannot use the node, although it has the same version
            assertThat(manager.getAllNodes().activeNodes()).containsExactly(currentNode);
            assertThat(manager.getNodes(DRAINING)).isEmpty();

            Cohort otherCohort = new Cohort(currentNode.getNodeVersion(), Optional.of("new-plugins"));
            assertThat(manager.getPeerCoordinators()).containsExactly(new PeerCoordinator(node, COORDINATOR_ID, otherCohort, DRAINING));
            assertThat(manager.getNodesOfAllCohorts()).containsExactlyInAnyOrder(
                    new CohortNode(currentNode, COHORT, ACTIVE),
                    new CohortNode(node, otherCohort, DRAINING));

            // a short gap in the inventory does not remove the node
            listedNodes.set(ImmutableSet.of());
            testingTicker.increment(5, SECONDS);
            manager.refreshNodes(true);
            assertThat(manager.getPeerCoordinators()).hasSize(1);
        }
        finally {
            manager.stop();
        }
    }

    @Test
    void testRemovesOnlyDrainedAndInvalidNodesOnceUnlisted()
    {
        ImmutableMap.Builder<NodeState, InternalNode> nodesBuilder = ImmutableMap.builder();
        ImmutableMap.Builder<String, InternalNode> nodesByHostBuilder = ImmutableMap.builder();
        Map<String, NodeState> simulatedStates = new ConcurrentHashMap<>();
        NodeVersion version = currentNode.getNodeVersion();
        for (NodeState state : NodeState.values()) {
            URI uri = URI.create("https://192.0.5." + (state.ordinal() + 1));
            InternalNode node = new InternalNode(state.name(), state.name() + "-instance", uri, version, false);
            nodesBuilder.put(state, node);
            nodesByHostBuilder.put(uri.getHost(), node);
            simulatedStates.put(uri.getHost(), state);
        }
        InternalNode listedDrainedNode = new InternalNode("listed-drained", "listed-drained-instance", URI.create("https://192.0.5.100"), version, false);
        nodesByHostBuilder.put(listedDrainedNode.getInternalUri().getHost(), listedDrainedNode);
        simulatedStates.put(listedDrainedNode.getInternalUri().getHost(), DRAINED);
        Map<NodeState, InternalNode> nodes = nodesBuilder.buildOrThrow();
        Map<String, InternalNode> nodesByHost = nodesByHostBuilder.buildOrThrow();
        InternalNode inactiveNode = nodes.get(INACTIVE);
        InternalNode goneNode = nodes.get(GONE);
        // workers never report INACTIVE or GONE, so these nodes are active until their probes fail
        simulatedStates.put(inactiveNode.getInternalUri().getHost(), ACTIVE);
        simulatedStates.put(goneNode.getInternalUri().getHost(), ACTIVE);
        TestingHttpClient httpClient = new TestingHttpClient(request -> {
            String host = request.getUri().getHost();
            InternalNode node = nodesByHost.get(host);
            NodeState simulatedState = simulatedStates.get(host);
            return switch (simulatedState) {
                case INACTIVE -> throw new SocketTimeoutException("Read timed out");
                case GONE -> throw new ConnectException("Connection refused");
                case INVALID -> serverInfoResponse(toServerInfo(node, ACTIVE, "bad_environment"));
                case ACTIVE, DRAINING, DRAINED, SHUTTING_DOWN -> serverInfoResponse(toServerInfo(node, simulatedState, EXPECTED_ENVIRONMENT));
            };
        });
        AtomicReference<Set<URI>> listedNodes = new AtomicReference<>(nodesByHost.values().stream()
                .map(InternalNode::getInternalUri)
                .collect(toImmutableSet()));
        TestingTicker testingTicker = new TestingTicker();
        CoordinatorNodeManager manager = new CoordinatorNodeManager(
                listedNodes::get,
                copy(currentNode),
                COHORT,
                () -> ACTIVE,
                EXPECTED_ENVIRONMENT,
                httpClient,
                GONE_HOST_RETENTION,
                testingTicker);
        try {
            manager.refreshNodes(true);
            assertThat(manager.getAllNodes().drainedNodes()).containsExactlyInAnyOrder(nodes.get(DRAINED), listedDrainedNode);
            assertThat(manager.getInvalidNodes()).containsExactly(nodes.get(INVALID));

            // the inactive node times out and the gone node stops accepting connections as they leave the inventory
            listedNodes.set(ImmutableSet.of(listedDrainedNode.getInternalUri()));
            simulatedStates.put(inactiveNode.getInternalUri().getHost(), INACTIVE);
            simulatedStates.put(goneNode.getInternalUri().getHost(), GONE);
            testingTicker.increment(5, SECONDS);
            manager.refreshNodes(true);
            AllNodes allNodes = manager.getAllNodes();
            assertThat(allNodes.activeNodes()).containsExactlyInAnyOrder(currentNode, nodes.get(ACTIVE));
            assertThat(allNodes.inactiveNodes()).containsExactly(inactiveNode);
            assertThat(allNodes.drainingNodes()).containsExactly(nodes.get(DRAINING));
            assertThat(allNodes.drainedNodes()).containsExactly(listedDrainedNode);
            assertThat(allNodes.shuttingDownNodes()).containsExactly(nodes.get(SHUTTING_DOWN));
            assertThat(manager.getInvalidNodes()).isEmpty();
            assertThat(manager.isGone(goneNode.getHostAndPort())).isTrue();

            // the next refresh sees the failed probes and still keeps both nodes
            testingTicker.increment(5, SECONDS);
            manager.refreshNodes(true);
            assertThat(manager.getAllNodes().inactiveNodes()).containsExactly(inactiveNode);
            assertThat(manager.isGone(goneNode.getHostAndPort())).isTrue();

            testingTicker.increment(30, SECONDS);
            manager.refreshNodes(true);
            allNodes = manager.getAllNodes();
            assertThat(allNodes.activeNodes()).containsExactly(currentNode);
            assertThat(allNodes.inactiveNodes()).isEmpty();
            assertThat(allNodes.drainingNodes()).isEmpty();
            assertThat(allNodes.drainedNodes()).containsExactly(listedDrainedNode);
            assertThat(allNodes.shuttingDownNodes()).isEmpty();
            assertThat(manager.isGone(inactiveNode.getHostAndPort())).isFalse();
        }
        finally {
            manager.stop();
        }
    }

    @Test
    void testRemembersGoneHostForLateRequestFailures()
    {
        InternalNode node = new InternalNode("crashed", "crashed-instance", URI.create("https://192.0.6.3"), currentNode.getNodeVersion(), false);
        AtomicReference<TestingHttpClient.Processor> probeAnswer = new AtomicReference<>(_ -> serverInfoResponse(toServerInfo(node, ACTIVE, EXPECTED_ENVIRONMENT)));
        TestingHttpClient httpClient = new TestingHttpClient(request -> probeAnswer.get().handle(request));
        AtomicReference<Set<URI>> listedNodes = new AtomicReference<>(ImmutableSet.of(node.getInternalUri()));
        TestingTicker testingTicker = new TestingTicker();
        CoordinatorNodeManager manager = new CoordinatorNodeManager(
                listedNodes::get,
                copy(currentNode),
                COHORT,
                () -> ACTIVE,
                EXPECTED_ENVIRONMENT,
                httpClient,
                GONE_HOST_RETENTION,
                testingTicker);
        try {
            manager.refreshNodes(true);

            probeAnswer.set(_ -> {
                throw new ConnectException("Connection refused");
            });
            listedNodes.set(ImmutableSet.of());
            testingTicker.increment(5, SECONDS);
            manager.refreshNodes(true);
            assertThat(manager.isGone(node.getHostAndPort())).isTrue();

            // a later timeout before the entry is dropped keeps the node gone, and retention has not started yet
            probeAnswer.set(_ -> {
                throw new SocketTimeoutException("Read timed out");
            });
            testingTicker.increment(5, SECONDS);
            manager.refreshNodes(true);
            assertThat(manager.isGone(node.getHostAndPort())).isTrue();

            // the node is no longer tracked once it has not been listed for 30 seconds; retention starts now
            testingTicker.increment(25, SECONDS);
            manager.refreshNodes(true);
            assertThat(manager.isGone(node.getHostAndPort())).isTrue();

            testingTicker.increment(59, SECONDS);
            manager.refreshNodes(true);
            assertThat(manager.isGone(node.getHostAndPort())).isTrue();

            // expiry takes effect on read without another refresh
            testingTicker.increment(1, SECONDS);
            assertThat(manager.isGone(node.getHostAndPort())).isFalse();
        }
        finally {
            manager.stop();
        }
    }

    @Test
    void testForgetsGoneHostOnceNodeAtItsAddressIsActive()
    {
        URI uri = URI.create("https://192.0.6.4");
        InternalNode node = new InternalNode("crashed", "crashed-instance", uri, currentNode.getNodeVersion(), false);
        InternalNode restartedNode = new InternalNode("crashed", "restarted-instance", uri, currentNode.getNodeVersion(), false);
        AtomicReference<TestingHttpClient.Processor> probeAnswer = new AtomicReference<>(_ -> serverInfoResponse(toServerInfo(node, ACTIVE, EXPECTED_ENVIRONMENT)));
        TestingHttpClient httpClient = new TestingHttpClient(request -> probeAnswer.get().handle(request));
        AtomicReference<Set<URI>> listedNodes = new AtomicReference<>(ImmutableSet.of(uri));
        TestingTicker testingTicker = new TestingTicker();
        CoordinatorNodeManager manager = new CoordinatorNodeManager(
                listedNodes::get,
                copy(currentNode),
                COHORT,
                () -> ACTIVE,
                EXPECTED_ENVIRONMENT,
                httpClient,
                GONE_HOST_RETENTION,
                testingTicker);
        try {
            manager.refreshNodes(true);

            probeAnswer.set(_ -> {
                throw new ConnectException("Connection refused");
            });
            listedNodes.set(ImmutableSet.of());
            testingTicker.increment(5, SECONDS);
            manager.refreshNodes(true);
            testingTicker.increment(30, SECONDS);
            manager.refreshNodes(true);
            assertThat(manager.isGone(node.getHostAndPort())).isTrue();

            // relisting alone does not clear the retained host while it still refuses connections
            listedNodes.set(ImmutableSet.of(uri));
            testingTicker.increment(5, SECONDS);
            manager.refreshNodes(true);
            assertThat(manager.isGone(node.getHostAndPort())).isTrue();

            probeAnswer.set(_ -> serverInfoResponse(toServerInfo(restartedNode, ACTIVE, EXPECTED_ENVIRONMENT)));
            testingTicker.increment(5, SECONDS);
            manager.refreshNodes(true);
            assertThat(manager.getAllNodes().activeNodes()).containsExactlyInAnyOrder(currentNode, restartedNode);
            assertThat(manager.isGone(node.getHostAndPort())).isFalse();
        }
        finally {
            manager.stop();
        }
    }

    @Test
    void testRemembersDrainedStateOnlyFromExpectedVersion()
    {
        URI uri = URI.create("https://192.0.6.2");
        InternalNode node = new InternalNode("restarted", "restarted-instance", uri, currentNode.getNodeVersion(), false);
        InternalNode nextVersionNode = new InternalNode("restarted", "restarted-next-instance", uri, new NodeVersion("2"), false);
        AtomicReference<TestingHttpClient.Processor> probeAnswer = new AtomicReference<>();
        TestingHttpClient httpClient = new TestingHttpClient(request -> probeAnswer.get().handle(request));
        RemoteNodeState remoteNodeState = new RemoteNodeState(uri, EXPECTED_ENVIRONMENT, COHORT, httpClient, new TestingTicker());

        probeAnswer.set(_ -> serverInfoResponse(toServerInfo(node, ACTIVE, EXPECTED_ENVIRONMENT)));
        getFutureValue(remoteNodeState.asyncRefresh(true));
        assertThat(remoteNodeState.lastReportedDrainedOrShuttingDown()).isFalse();

        probeAnswer.set(_ -> serverInfoResponse(toServerInfo(node, DRAINED, EXPECTED_ENVIRONMENT)));
        getFutureValue(remoteNodeState.asyncRefresh(true));
        assertThat(remoteNodeState.lastReportedDrainedOrShuttingDown()).isTrue();

        // the drained process stops, and a process of the next version starts at the same address
        probeAnswer.set(_ -> {
            throw new ConnectException("Connection refused");
        });
        getFutureValue(remoteNodeState.asyncRefresh(true));
        assertThat(remoteNodeState.getState()).isEqualTo(GONE);
        assertThat(remoteNodeState.lastReportedDrainedOrShuttingDown()).isTrue();

        probeAnswer.set(_ -> serverInfoResponse(toServerInfo(nextVersionNode, ACTIVE, EXPECTED_ENVIRONMENT)));
        getFutureValue(remoteNodeState.asyncRefresh(true));
        assertThat(remoteNodeState.getState()).isEqualTo(INVALID);
        assertThat(remoteNodeState.lastReportedDrainedOrShuttingDown()).isTrue();

        // a drained node can become active again
        probeAnswer.set(_ -> serverInfoResponse(toServerInfo(node, ACTIVE, EXPECTED_ENVIRONMENT)));
        getFutureValue(remoteNodeState.asyncRefresh(true));
        assertThat(remoteNodeState.lastReportedDrainedOrShuttingDown()).isFalse();

        probeAnswer.set(_ -> serverInfoResponse(toServerInfo(node, SHUTTING_DOWN, EXPECTED_ENVIRONMENT)));
        getFutureValue(remoteNodeState.asyncRefresh(true));
        assertThat(remoteNodeState.lastReportedDrainedOrShuttingDown()).isTrue();

        probeAnswer.set(_ -> serverInfoResponse(toServerInfo(nextVersionNode, ACTIVE, EXPECTED_ENVIRONMENT)));
        getFutureValue(remoteNodeState.asyncRefresh(true));
        assertThat(remoteNodeState.getState()).isEqualTo(INVALID);
        assertThat(remoteNodeState.lastReportedDrainedOrShuttingDown()).isTrue();
    }

    private final class TestingNodeInventory
            implements NodeInventory
    {
        @GuardedBy("this")
        private Set<URI> nodes = ImmutableSet.of();

        public TestingNodeInventory()
        {
            announceNodes(activeNodes, inactiveNodes);
        }

        @SafeVarargs
        private synchronized void announceNodes(Set<InternalNode>... nodeSets)
        {
            ImmutableSet.Builder<URI> descriptors = ImmutableSet.builder();
            Stream.of(nodeSets)
                    .flatMap(Set::stream)
                    .map(InternalNode::getInternalUri)
                    .forEach(descriptors::add);

            // Add the invalid nodes
            invalidNodes.stream()
                    .map(InternalNode::getInternalUri)
                    .forEach(descriptors::add);

            this.nodes = descriptors.build();
        }

        @Override
        public synchronized Set<URI> getNodes()
        {
            return nodes;
        }
    }

    private static TestingResponse serverInfoResponse(ServerInfo serverInfo)
    {
        return new TestingResponse(
                OK,
                ImmutableListMultimap.of(CONTENT_TYPE, JSON_UTF_8.toString()),
                SERVER_INFO_JSON_CODEC.toJsonBytes(serverInfo));
    }

    private static InternalNode copy(InternalNode node)
    {
        return new InternalNode(
                node.getNodeIdentifier(),
                node.getInstanceId(),
                node.getInternalUri(),
                node.getNodeVersion(),
                node.isCoordinator());
    }

    private static ServerInfo toServerInfo(InternalNode inactiveNode, NodeState nodeState, String environment)
    {
        return toServerInfo(inactiveNode, nodeState, environment, Optional.empty());
    }

    private static ServerInfo toServerInfo(InternalNode inactiveNode, NodeState nodeState, String environment, Optional<String> cohort)
    {
        return toServerInfo(inactiveNode, nodeState, environment, cohort, false);
    }

    private static ServerInfo toServerInfo(InternalNode inactiveNode, NodeState nodeState, String environment, Optional<String> cohort, boolean starting)
    {
        return new ServerInfo(
                inactiveNode.getNodeIdentifier(),
                // a server running a different version may not report the instance id
                inactiveNode.getInstanceId().equals(UNKNOWN_INSTANCE_ID) ? Optional.empty() : Optional.of(inactiveNode.getInstanceId()),
                nodeState,
                inactiveNode.getNodeVersion(),
                cohort,
                environment,
                inactiveNode.isCoordinator(),
                Optional.of(COORDINATOR_ID).filter(_ -> inactiveNode.isCoordinator()),
                starting,
                Duration.ZERO);
    }
}
