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

import com.google.common.collect.ImmutableSet;
import io.trino.spi.HostAddress;

import java.util.Set;
import java.util.function.Consumer;
import java.util.stream.Stream;

import static com.google.common.base.MoreObjects.toStringHelper;
import static java.util.Objects.requireNonNull;

public interface InternalNodeManager
{
    default Set<InternalNode> getNodes(NodeState state)
    {
        return switch (state) {
            case ACTIVE -> getAllNodes().activeNodes();
            case INACTIVE -> getAllNodes().inactiveNodes();
            case DRAINING -> getAllNodes().drainingNodes();
            case DRAINED -> getAllNodes().drainedNodes();
            case SHUTTING_DOWN -> getAllNodes().shuttingDownNodes();
            case INVALID, GONE -> ImmutableSet.of();
        };
    }

    default NodesSnapshot getActiveNodesSnapshot()
    {
        return new NodesSnapshot(getAllNodes().activeNodes());
    }

    default Set<InternalNode> getCoordinators()
    {
        return getAllNodes().activeCoordinators();
    }

    AllNodes getAllNodes();

    /**
     * Returns the other coordinators of this cluster, which can belong to other cohorts. A coordinator that stopped responding, or
     * whose address refuses connections, stays in the set until the node is no longer announced.
     */
    Set<PeerCoordinator> getPeerCoordinators();

    /**
     * Returns the nodes of this cluster, including this node and the nodes that cannot run queries of this
     * coordinator because they belong to another cohort.
     */
    Set<CohortNode> getNodesOfAllCohorts();

    /**
     * Returns the given node as it is currently known. A node selected some time ago, for example
     * when a query started, may have been restarted since, and then it is known with a different
     * instance id. Returns the given node when it is no longer known.
     */
    default InternalNode getCurrentInstance(InternalNode node)
    {
        AllNodes allNodes = getAllNodes();
        if (allNodes.activeNodes().contains(node)) {
            return node;
        }
        return Stream.of(allNodes.activeNodes(), allNodes.inactiveNodes(), allNodes.drainingNodes(), allNodes.drainedNodes(), allNodes.shuttingDownNodes())
                .flatMap(Set::stream)
                .filter(candidate -> candidate.getNodeIdentifier().equals(node.getNodeIdentifier()) && candidate.getInternalUri().equals(node.getInternalUri()))
                .findFirst()
                .orElse(node);
    }

    /**
     * Returns true when the host is tracked as gone or was recently dropped as gone and its
     * retention deadline has not passed, and false once a node at that address is active.
     */
    boolean isGone(HostAddress hostAddress);

    boolean refreshNodes(boolean forceAndWait);

    void addNodeChangeListener(Consumer<AllNodes> listener);

    void removeNodeChangeListener(Consumer<AllNodes> listener);

    class NodesSnapshot
    {
        private final Set<InternalNode> allNodes;

        public NodesSnapshot(Set<InternalNode> allActiveNodes)
        {
            requireNonNull(allActiveNodes, "allActiveNodes is null");
            this.allNodes = ImmutableSet.copyOf(allActiveNodes);
        }

        public Set<InternalNode> getAllNodes()
        {
            return allNodes;
        }

        @Override
        public String toString()
        {
            return toStringHelper(this)
                    .add("allNodes", allNodes)
                    .toString();
        }
    }
}
