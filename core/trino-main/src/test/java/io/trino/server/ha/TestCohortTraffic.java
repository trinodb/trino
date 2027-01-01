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
import io.trino.node.Cohort;
import io.trino.node.CohortNode;
import io.trino.node.InternalNode;
import io.trino.spi.NodeVersion;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static io.trino.node.NodeState.ACTIVE;
import static io.trino.node.NodeState.DRAINING;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.data.Offset.offset;

/**
 * Coordinator "old" receives 100 queries, and sends some of them to coordinator "new" of the other cohort.
 */
class TestCohortTraffic
{
    private static final Cohort OLD = new Cohort(new NodeVersion("old"), Optional.empty());
    private static final Cohort NEW = new Cohort(new NodeVersion("new"), Optional.empty());
    private static final InternalNode OLD_COORDINATOR = node("old", OLD, true);
    private static final InternalNode NEW_COORDINATOR = node("new", NEW, true);
    private static final String REJECTED = "rejected";

    private Set<CohortNode> nodes = nodes(1, 1);
    private final CohortTraffic traffic = new CohortTraffic(() -> nodes, OLD_COORDINATOR, OLD);
    private long updateTime;

    @Test
    void testFollowsWorkers()
    {
        nodes = nodes(9, 1);
        assertThat(route(true, Set.of())).isEqualTo(Map.of("old", 90, "new", 10));
        nodes = nodes(1, 3);
        assertThat(route(true, Set.of())).isEqualTo(Map.of("old", 25, "new", 75));
        nodes = nodes(0, 2);
        assertThat(route(true, Set.of())).isEqualTo(Map.of("new", 100));
        nodes = nodes(2, 0);
        assertThat(route(true, Set.of())).isEqualTo(Map.of("old", 100));
        // without workers, a query waits where it arrives
        nodes = nodes(0, 0);
        assertThat(route(true, Set.of())).isEqualTo(Map.of("old", 100));
    }

    @Test
    void testOperatorOverride()
    {
        nodes = nodes(2, 2);
        override(NEW, Optional.of(10), false);
        assertThat(route(true, Set.of())).isEqualTo(Map.of("old", 90, "new", 10));
        // weights that do not add up to 100 are relative
        override(OLD, Optional.of(40), false);
        assertThat(route(true, Set.of())).isEqualTo(Map.of("old", 80, "new", 20));

        override(OLD, Optional.empty(), true);
        assertThat(route(true, Set.of())).isEqualTo(Map.of("new", 100));
        // the operator's decision also holds when nothing else can run the query
        nodes = nodes(2, 0);
        assertThat(route(true, Set.of())).isEqualTo(Map.of(REJECTED, 100));

        override(OLD, Optional.empty(), false);
        override(NEW, Optional.empty(), false);
        nodes = nodes(2, 2);
        assertThat(route(true, Set.of())).isEqualTo(Map.of("old", 50, "new", 50));
    }

    @Test
    void testAvoidsUnusableCoordinators()
    {
        nodes = nodes(2, 2);
        assertThat(route(true, Set.of(NEW_COORDINATOR))).isEqualTo(Map.of("old", 100));
        // this coordinator shuts down
        assertThat(route(false, Set.of())).isEqualTo(Map.of("new", 100));
        assertThat(route(false, Set.of(NEW_COORDINATOR))).isEqualTo(Map.of(REJECTED, 100));
        // the workers that this cohort lost do not come back
        nodes = nodes(0, 2);
        assertThat(route(true, Set.of(NEW_COORDINATOR))).isEqualTo(Map.of(REJECTED, 100));
    }

    @Test
    void testAcceptsForwardedQueries()
    {
        assertThat(traffic.acceptsForwardedQueries()).isTrue();
        nodes = nodes(0, 2);
        assertThat(traffic.acceptsForwardedQueries()).isFalse();
        nodes = nodes(0, 0);
        assertThat(traffic.acceptsForwardedQueries()).isTrue();
        override(OLD, Optional.empty(), true);
        assertThat(traffic.acceptsForwardedQueries()).isFalse();
    }

    @Test
    void testLatestOverrideWins()
    {
        traffic.updateOverrides(ImmutableMap.of(NEW.id(), new CohortOverride(Optional.of(30), false, 20)));
        traffic.updateOverrides(ImmutableMap.of(NEW.id(), new CohortOverride(Optional.of(50), false, 10)));
        assertThat(traffic.getShares()).filteredOn(share -> share.cohort().equals(NEW))
                .singleElement()
                .satisfies(share -> assertThat(share.effectiveWeight()).isEqualTo(30, offset(0.001)));
    }

    private Map<String, Integer> route(boolean localAcceptsQueries, Set<InternalNode> unreachable)
    {
        Map<String, Integer> queries = new HashMap<>();
        for (int i = 0; i < 100; i++) {
            String cohort = traffic.chooseCoordinators(localAcceptsQueries, unreachable)
                    .map(coordinators -> coordinators.stream().findFirst().map(InternalNode::getNodeIdentifier).orElse(REJECTED))
                    .orElse("old");
            queries.merge(cohort, 1, Integer::sum);
        }
        return queries;
    }

    private void override(Cohort cohort, Optional<Integer> weight, boolean draining)
    {
        updateTime++;
        traffic.updateOverrides(ImmutableMap.of(cohort.id(), new CohortOverride(weight, draining, updateTime)));
    }

    private static Set<CohortNode> nodes(int oldWorkers, int newWorkers)
    {
        Set<CohortNode> nodes = new HashSet<>();
        nodes.add(new CohortNode(OLD_COORDINATOR, OLD, ACTIVE));
        nodes.add(new CohortNode(NEW_COORDINATOR, NEW, ACTIVE));
        // a worker that shuts down does not count
        nodes.add(new CohortNode(node("draining", OLD, false), OLD, DRAINING));
        addWorkers(nodes, OLD, oldWorkers);
        addWorkers(nodes, NEW, newWorkers);
        return ImmutableSet.copyOf(nodes);
    }

    private static void addWorkers(Set<CohortNode> nodes, Cohort cohort, int count)
    {
        for (int i = 0; i < count; i++) {
            nodes.add(new CohortNode(node(cohort.id() + "-worker-" + i, cohort, false), cohort, ACTIVE));
        }
    }

    private static InternalNode node(String name, Cohort cohort, boolean coordinator)
    {
        return new InternalNode(name, name, URI.create("http://" + name), cohort.version(), coordinator);
    }
}
