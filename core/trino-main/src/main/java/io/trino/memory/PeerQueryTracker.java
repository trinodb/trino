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
package io.trino.memory;

import com.google.common.base.Ticker;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Maps;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.units.Duration;
import io.trino.execution.QueryIdGenerator;
import io.trino.execution.TaskId;
import io.trino.node.PeerCoordinator;
import io.trino.spi.QueryId;
import io.trino.spi.memory.MemoryPoolInfo;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Supplier;

import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.node.NodeState.GONE;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.NANOSECONDS;

/**
 * Tells apart the memory reservations of other live coordinators, which those coordinators manage,
 * from reservations that a dead coordinator left behind on the workers.
 */
class PeerQueryTracker
{
    private final String localCoordinatorId;
    private final Supplier<Set<PeerCoordinator>> peerCoordinators;
    private final long workerCleanupNanos;
    private final Ticker ticker;

    @GuardedBy("this")
    private Set<String> livePeers = ImmutableSet.of();

    @GuardedBy("this")
    private final Map<QueryId, Long> orphanedSince = new HashMap<>();

    /**
     * @param workerCleanupTimeout time the workers take to abort the tasks of a coordinator that is gone
     */
    PeerQueryTracker(String localCoordinatorId, Supplier<Set<PeerCoordinator>> peerCoordinators, Duration workerCleanupTimeout, Ticker ticker)
    {
        this.localCoordinatorId = requireNonNull(localCoordinatorId, "localCoordinatorId is null");
        this.peerCoordinators = requireNonNull(peerCoordinators, "peerCoordinators is null");
        this.workerCleanupNanos = workerCleanupTimeout.roundTo(NANOSECONDS);
        this.ticker = requireNonNull(ticker, "ticker is null");
    }

    synchronized void update(Set<QueryId> queriesWithReservations)
    {
        livePeers = peerCoordinators.get().stream()
                .filter(peer -> peer.state() != GONE)
                .map(PeerCoordinator::coordinatorId)
                .collect(toImmutableSet());

        Set<QueryId> orphanedQueries = queriesWithReservations.stream()
                .filter(this::isOrphaned)
                .collect(toImmutableSet());
        orphanedSince.keySet().retainAll(orphanedQueries);
        long now = ticker.read();
        for (QueryId queryId : orphanedQueries) {
            orphanedSince.putIfAbsent(queryId, now);
        }
    }

    synchronized boolean isOwnedByLivePeer(QueryId queryId)
    {
        return QueryIdGenerator.extractCoordinatorId(queryId)
                .filter(livePeers::contains)
                .isPresent();
    }

    /**
     * Removes the queries that the workers should have aborted by now, because their coordinator is gone.
     * No coordinator can free that memory, so the low memory killer must not wait for it. Memory that the
     * workers are still expected to free stays visible, which spares the queries of this coordinator.
     */
    synchronized MemoryInfo withoutAbandonedQueries(MemoryInfo memoryInfo)
    {
        long now = ticker.read();
        Set<QueryId> abandonedQueries = Maps.filterValues(orphanedSince, since -> now - since > workerCleanupNanos).keySet();
        if (abandonedQueries.isEmpty()) {
            return memoryInfo;
        }

        MemoryPoolInfo pool = memoryInfo.getPool();
        return new MemoryInfo(
                memoryInfo.getAvailableProcessors(),
                memoryInfo.getSystemCpuLoad(),
                new MemoryPoolInfo(
                        pool.getMaxBytes(),
                        pool.getReservedBytes(),
                        pool.getReservedRevocableBytes(),
                        Maps.filterKeys(pool.getQueryMemoryReservations(), queryId -> !abandonedQueries.contains(queryId)),
                        Maps.filterKeys(pool.getQueryMemoryAllocations(), queryId -> !abandonedQueries.contains(queryId)),
                        Maps.filterKeys(pool.getTaskMemoryReservations(), taskId -> !abandonedQueries.contains(TaskId.valueOf(taskId).queryId())),
                        Maps.filterKeys(pool.getTaskMemoryRevocableReservations(), taskId -> !abandonedQueries.contains(TaskId.valueOf(taskId).queryId()))));
    }

    @GuardedBy("this")
    private boolean isOrphaned(QueryId queryId)
    {
        Optional<String> owner = QueryIdGenerator.extractCoordinatorId(queryId);
        return owner.isPresent() && !owner.get().equals(localCoordinatorId) && !livePeers.contains(owner.get());
    }
}
