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
package io.trino.server.ui;

import com.google.inject.Inject;
import io.trino.dispatcher.DispatchManager;
import io.trino.execution.QueryState;
import io.trino.execution.scheduler.NodeSchedulerConfig;
import io.trino.memory.ClusterMemoryManager;
import io.trino.node.Cohort;
import io.trino.node.InternalNode;
import io.trino.node.InternalNodeManager;
import io.trino.node.NodeState;
import io.trino.server.BasicQueryInfo;
import io.trino.server.ha.PeerCoordinatorClient;

import java.util.HashSet;
import java.util.Optional;
import java.util.Set;

import static com.google.common.math.DoubleMath.roundToLong;
import static java.math.RoundingMode.HALF_UP;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.SECONDS;

public class ClusterStatsProvider
{
    private final InternalNodeManager nodeManager;
    private final Cohort cohort;
    private final DispatchManager dispatchManager;
    private final boolean isIncludeCoordinator;
    private final ClusterMemoryManager clusterMemoryManager;
    private final Optional<PeerCoordinatorClient> peerCoordinatorClient;

    @Inject
    public ClusterStatsProvider(
            NodeSchedulerConfig nodeSchedulerConfig,
            InternalNodeManager nodeManager,
            Cohort cohort,
            DispatchManager dispatchManager,
            ClusterMemoryManager clusterMemoryManager,
            Optional<PeerCoordinatorClient> peerCoordinatorClient)
    {
        this.isIncludeCoordinator = nodeSchedulerConfig.isIncludeCoordinator();
        this.nodeManager = requireNonNull(nodeManager, "nodeManager is null");
        this.cohort = requireNonNull(cohort, "cohort is null");
        this.dispatchManager = requireNonNull(dispatchManager, "dispatchManager is null");
        this.clusterMemoryManager = requireNonNull(clusterMemoryManager, "clusterMemoryManager is null");
        this.peerCoordinatorClient = requireNonNull(peerCoordinatorClient, "peerCoordinatorClient is null");
    }

    /**
     * Returns the statistics of the queries of all coordinators.
     */
    public ClusterStats getClusterStats()
    {
        ClusterStats stats = getLocalStats();
        if (peerCoordinatorClient.isPresent()) {
            Set<String> countedCohorts = new HashSet<>();
            countedCohorts.add(stats.cohort());
            for (ClusterStats peerStats : peerCoordinatorClient.get().getStats()) {
                stats = stats.withQueriesOf(peerStats);
                if (countedCohorts.add(peerStats.cohort())) {
                    stats = stats.withNodesOf(peerStats);
                }
            }
        }
        return stats;
    }

    /**
     * Returns the statistics of the queries of this coordinator.
     */
    public ClusterStats getLocalStats()
    {
        long runningQueries = 0;
        long blockedQueries = 0;
        long queuedQueries = 0;
        long activeNodes = nodeManager.getNodes(NodeState.ACTIVE).stream()
                .filter(node -> isIncludeCoordinator || !node.isCoordinator())
                .count();

        long activeCoordinators = nodeManager.getNodes(NodeState.ACTIVE).stream()
                .filter(InternalNode::isCoordinator)
                .count();
        long totalAvailableProcessors = clusterMemoryManager.getTotalAvailableProcessors();

        long runningDrivers = 0;
        double memoryReservation = 0;

        long totalInputRows = dispatchManager.getStats().getConsumedInputRows().getTotalCount();
        long totalInputBytes = dispatchManager.getStats().getConsumedInputBytes().getTotalCount();
        long totalCpuTimeSecs = dispatchManager.getStats().getConsumedCpuTimeSecs().getTotalCount();

        for (BasicQueryInfo query : dispatchManager.getQueries()) {
            if (query.getState() == QueryState.QUEUED) {
                queuedQueries++;
            }
            else if (query.getState() == QueryState.RUNNING) {
                if (query.getQueryStats().isFullyBlocked()) {
                    blockedQueries++;
                }
                else {
                    runningQueries++;
                }
            }

            if (!query.getState().isDone()) {
                totalInputBytes += query.getQueryStats().getPhysicalInputDataSize().toBytes() + query.getQueryStats().getInternalNetworkInputDataSize().toBytes();
                totalInputRows += query.getQueryStats().getProcessedInputPositions();
                totalCpuTimeSecs += roundToLong(query.getQueryStats().getTotalCpuTime().getValue(SECONDS), HALF_UP);

                memoryReservation += query.getQueryStats().getUserMemoryReservation().toBytes();
                runningDrivers += query.getQueryStats().getRunningDrivers();
            }
        }

        return new ClusterStats(
                cohort.id(),
                runningQueries,
                blockedQueries,
                queuedQueries,
                activeCoordinators,
                activeNodes,
                runningDrivers,
                totalAvailableProcessors,
                memoryReservation,
                totalInputRows,
                totalInputBytes,
                totalCpuTimeSecs);
    }
}
