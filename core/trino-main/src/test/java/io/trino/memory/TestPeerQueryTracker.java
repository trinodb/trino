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

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.airlift.testing.TestingTicker;
import io.airlift.units.Duration;
import io.trino.node.Cohort;
import io.trino.node.InternalNode;
import io.trino.node.PeerCoordinator;
import io.trino.spi.NodeVersion;
import io.trino.spi.QueryId;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.memory.LowMemoryKillerTestingUtils.toNodeMemoryInfoList;
import static io.trino.memory.LowMemoryKillerTestingUtils.toRunningQueryInfoList;
import static io.trino.node.NodeState.ACTIVE;
import static io.trino.node.NodeState.GONE;
import static java.util.concurrent.TimeUnit.HOURS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;

class TestPeerQueryTracker
{
    private static final String LOCAL_QUERY = "20270101_000000_00000_aaaaa";
    private static final String PEER_QUERY = "20270101_000000_00000_bbbbb";

    @Test
    void testLowMemoryKillerSkipsQueryAbandonedByDeadCoordinator()
    {
        Map<String, Map<String, Long>> reservations = ImmutableMap.of(
                LOCAL_QUERY, ImmutableMap.of("worker", 2L),
                PEER_QUERY, ImmutableMap.of("worker", 8L));
        Set<QueryId> queries = ImmutableSet.of(new QueryId(LOCAL_QUERY), new QueryId(PEER_QUERY));
        List<MemoryInfo> memory = toNodeMemoryInfoList(10, reservations);

        InternalNode peerNode = new InternalNode("peer", "peer-instance", URI.create("http://192.0.2.1"), new NodeVersion("1"), true);
        AtomicReference<Set<PeerCoordinator>> peers = new AtomicReference<>(ImmutableSet.of(new PeerCoordinator(peerNode, "bbbbb", new Cohort(peerNode.getNodeVersion(), Optional.empty()), ACTIVE)));
        TestingTicker ticker = new TestingTicker();
        PeerQueryTracker tracker = new PeerQueryTracker("aaaaa", peers::get, new Duration(15, SECONDS), ticker);

        // the live peer kills its own query, no matter how long that takes
        tracker.update(queries);
        ticker.increment(1, HOURS);
        tracker.update(queries);
        assertThat(tracker.isOwnedByLivePeer(new QueryId(PEER_QUERY))).isTrue();
        assertThat(tracker.isOwnedByLivePeer(new QueryId(LOCAL_QUERY))).isFalse();
        assertThat(chooseQueryToKill(tracker, memory)).contains(new QueryId(PEER_QUERY));

        // the workers are about to free the memory of the dead peer
        peers.set(ImmutableSet.of(new PeerCoordinator(peerNode, "bbbbb", new Cohort(peerNode.getNodeVersion(), Optional.empty()), GONE)));
        tracker.update(queries);
        ticker.increment(15, SECONDS);
        tracker.update(queries);
        assertThat(tracker.isOwnedByLivePeer(new QueryId(PEER_QUERY))).isFalse();
        assertThat(chooseQueryToKill(tracker, memory)).contains(new QueryId(PEER_QUERY));

        // the workers did not free the memory
        ticker.increment(1, SECONDS);
        tracker.update(queries);
        assertThat(chooseQueryToKill(tracker, memory)).contains(new QueryId(LOCAL_QUERY));
    }

    private static Optional<QueryId> chooseQueryToKill(PeerQueryTracker tracker, List<MemoryInfo> memory)
    {
        return new TotalReservationOnBlockedNodesQueryLowMemoryKiller()
                .chooseTargetToKill(
                        toRunningQueryInfoList(ImmutableMap.of(LOCAL_QUERY, ImmutableMap.of("worker", 2L))),
                        memory.stream()
                                .map(tracker::withoutAbandonedQueries)
                                .collect(toImmutableList()))
                .map(KillTarget::getQuery);
    }
}
