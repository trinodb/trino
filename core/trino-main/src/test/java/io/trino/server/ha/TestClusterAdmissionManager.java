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

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.airlift.configuration.secrets.SecretsResolver;
import io.airlift.node.NodeInfo;
import io.airlift.testing.TestingTicker;
import io.airlift.units.Duration;
import io.trino.execution.QueryManagerConfig;
import io.trino.execution.resourcegroups.InternalResourceGroupManager;
import io.trino.execution.resourcegroups.LegacyResourceGroupConfigurationManager;
import io.trino.node.Cohort;
import io.trino.node.InternalNode;
import io.trino.node.NodeState;
import io.trino.node.PeerCoordinator;
import io.trino.server.ha.AdmissionDecisions.Decision;
import io.trino.server.ha.AdmissionReport.AdmissionRequest;
import io.trino.server.ha.AdmissionReport.ReportedQuery;
import io.trino.server.ha.AdmissionReport.ReportedState;
import io.trino.spi.NodeVersion;
import io.trino.spi.QueryId;
import io.trino.spi.resourcegroups.ResourceGroupId;
import io.trino.spi.resourcegroups.SelectionContext;
import io.trino.spi.resourcegroups.SelectionCriteria;
import io.trino.spi.session.ResourceEstimates;
import org.junit.jupiter.api.Test;
import org.weakref.jmx.MBeanExporter;
import org.weakref.jmx.testing.TestingMBeanServer;

import java.net.URI;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static io.trino.node.NodeState.ACTIVE;
import static io.trino.node.NodeState.GONE;
import static io.trino.server.ha.AdmissionDecisions.Decision.REJECT;
import static io.trino.server.ha.AdmissionDecisions.Decision.RUN;
import static io.trino.server.ha.AdmissionDecisions.Decision.WAIT;
import static io.trino.server.ha.AdmissionReport.ReportedState.FINISHED;
import static io.trino.server.ha.AdmissionReport.ReportedState.QUEUED;
import static io.trino.server.ha.AdmissionReport.ReportedState.RUNNING;
import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Coordinator "local" owns the admission, and "peer" reports to it. One query may run in the cluster, and one may wait.
 */
class TestClusterAdmissionManager
{
    private final TestingTicker ticker = new TestingTicker();
    private final AtomicLong clusterMemory = new AtomicLong();
    private Set<PeerCoordinator> peers = ImmutableSet.of(peer(ACTIVE));
    private final InternalResourceGroupManager<?> resourceGroupManager = new InternalResourceGroupManager<>(
            new CountingConfigurationManager(),
            _ -> {},
            new NodeInfo("test"),
            new MBeanExporter(new TestingMBeanServer()),
            new SecretsResolver(ImmutableMap.of()));
    private final ClusterAdmissionManager manager = new ClusterAdmissionManager(
            resourceGroupManager,
            "local",
            () -> peers,
            clusterMemory::set,
            new Duration(10, SECONDS),
            ticker);
    private final AtomicInteger selections = new AtomicInteger();
    private long sequence;

    @Test
    void testLimitsApplyToAllCoordinators()
    {
        report("peer");
        assertThat(report("local", query("a", QUEUED))).containsExactly(Map.entry("a", RUN));
        assertThat(report("peer", query("b", QUEUED), query("c", QUEUED))).containsExactly(Map.entry("b", WAIT), Map.entry("c", REJECT));

        report("local", query("a", FINISHED));
        assertThat(report("peer", query("b", QUEUED), query("c", QUEUED))).containsExactly(Map.entry("b", RUN), Map.entry("c", REJECT));
    }

    @Test
    void testSelectsGroupOnce()
    {
        report("local");
        report("peer", query("a", QUEUED));
        // the peer did not get the answer, and describes the query again
        report("peer", query("a", RUNNING));
        assertThat(selections).hasValue(1);
    }

    @Test
    void testNewOwnerWaitsForRunningQueries()
    {
        // the peer may run queries that the previous owner admitted
        assertThat(report("local", query("a", QUEUED))).containsExactly(Map.entry("a", WAIT));
        assertThat(report("peer", query("b", RUNNING))).containsExactly(Map.entry("b", RUN));
        assertThat(report("local", query("a", QUEUED))).containsExactly(Map.entry("a", WAIT));

        report("peer", query("b", FINISHED));
        assertThat(report("local", query("a", QUEUED))).containsExactly(Map.entry("a", RUN));
    }

    @Test
    void testOwnerThatJoinsWaitsForRunningQueries()
    {
        // the discovery does not show the other coordinators yet
        peers = ImmutableSet.of();
        report("local");
        ticker.increment(1, MINUTES);

        assertThat(report("peer", query("a", QUEUED))).containsExactly(Map.entry("a", WAIT));
        assertThat(report("other", query("b", RUNNING))).containsExactly(Map.entry("b", RUN));
        ticker.increment(7, SECONDS);
        assertThat(report("peer", query("a", QUEUED))).containsExactly(Map.entry("a", WAIT));
        report("other", query("b", FINISHED));
        assertThat(report("peer", query("a", QUEUED))).containsExactly(Map.entry("a", RUN));
    }

    @Test
    void testNewOwnerKeepsOrderAndUsage()
    {
        report("local", query("newer", QUEUED, 20, 0));
        report("peer", query("running", RUNNING, 5, 60_000), query("older", QUEUED, 10, 0));
        assertThat(report("peer", query("running", RUNNING, 5, 60_000), query("older", QUEUED, 10, 0)))
                .containsExactly(Map.entry("running", RUN), Map.entry("older", WAIT));
        assertThat(report("local", query("newer", QUEUED, 20, 0))).containsExactly(Map.entry("newer", REJECT));

        // the previous owner already counted the first minute
        report("peer", query("running", FINISHED, 5, 61_000));
        assertThat(resourceGroupManager.tryGetResourceGroupInfo(new ResourceGroupId("global")).orElseThrow().cpuUsage()).isEqualTo(new Duration(1, SECONDS));
    }

    @Test
    void testDecisionsAfterExpiredLeaseAreNewer()
            throws InterruptedException
    {
        report("local");
        report("peer", query("a", QUEUED));
        long version = manager.awaitDecisions("peer", -1).orElseThrow().version();
        ticker.increment(11, SECONDS);
        manager.checkLeases();
        assertThat(manager.awaitDecisions("peer", version)).isEmpty();

        report("peer");
        assertThat(manager.awaitDecisions("peer", version).orElseThrow().version()).isGreaterThan(version);
    }

    @Test
    void testReleasesQueriesOfLostCoordinator()
    {
        report("local");
        assertThat(report("peer", query("b", QUEUED))).containsExactly(Map.entry("b", RUN));
        ticker.increment(9, SECONDS);
        assertThat(report("local", query("a", QUEUED))).containsExactly(Map.entry("a", WAIT));
        ticker.increment(2, SECONDS);
        manager.checkLeases();
        assertThat(report("local", query("a", QUEUED))).containsExactly(Map.entry("a", RUN));
        report("local", query("a", FINISHED));

        // discovery notices a stopped process before its lease expires
        assertThat(report("peer", query("c", QUEUED))).containsExactly(Map.entry("c", RUN));
        peers = ImmutableSet.of(peer(GONE));
        manager.checkLeases();
        assertThat(report("local", query("d", QUEUED))).containsExactly(Map.entry("d", RUN));
    }

    @Test
    void testCountsMemoryOfAllCohorts()
    {
        report("local", "1", 100);
        report("peer", "1", 90);
        report("upgraded", "2", 30);
        assertThat(clusterMemory).hasValue(130);

        peers = ImmutableSet.of(peer(GONE));
        manager.checkLeases();
        assertThat(clusterMemory).hasValue(130);

        ticker.increment(11, SECONDS);
        report("local", "1", 110);
        manager.checkLeases();
        assertThat(clusterMemory).hasValue(110);
    }

    private Map<String, Decision> report(String coordinatorId, ReportedQuery... queries)
    {
        return report(coordinatorId, "1", 100, queries);
    }

    private Map<String, Decision> report(String coordinatorId, String cohort, long cohortMemoryBytes, ReportedQuery... queries)
    {
        return manager.report(new AdmissionReport(coordinatorId, cohort, cohortMemoryBytes, sequence++, List.of(queries))).queries().stream()
                .collect(toImmutableMap(decision -> decision.queryId().id(), AdmissionDecisions.QueryDecision::decision));
    }

    private static ReportedQuery query(String queryId, ReportedState state)
    {
        return query(queryId, state, 0, 0);
    }

    private static ReportedQuery query(String queryId, ReportedState state, long createTimeMillis, long cpuMillis)
    {
        SelectionCriteria criteria = new SelectionCriteria(
                false,
                "user",
                ImmutableSet.of(),
                "user",
                Optional.empty(),
                Optional.empty(),
                ImmutableSet.of(),
                new ResourceEstimates(Optional.empty(), Optional.empty(), Optional.empty()),
                "SELECT 1",
                Optional.empty());
        return new ReportedQuery(new QueryId(queryId), state, cpuMillis, 0, 0, Optional.of(AdmissionRequest.create(createTimeMillis, 1, criteria)));
    }

    private static PeerCoordinator peer(NodeState state)
    {
        return new PeerCoordinator(new InternalNode("peer", "instance", URI.create("http://192.0.2.1"), new NodeVersion("1"), true), "peer", new Cohort(new NodeVersion("1"), Optional.empty()), state);
    }

    private class CountingConfigurationManager
            extends LegacyResourceGroupConfigurationManager
    {
        CountingConfigurationManager()
        {
            super(new QueryManagerConfig().setMaxConcurrentQueries(1).setMaxQueuedQueries(1));
        }

        @Override
        public Optional<SelectionContext<VoidContext>> match(SelectionCriteria criteria)
        {
            selections.incrementAndGet();
            return super.match(criteria);
        }
    }
}
