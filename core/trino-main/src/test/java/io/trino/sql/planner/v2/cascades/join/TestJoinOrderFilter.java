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
package io.trino.sql.planner.v2.cascades.join;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.sql.planner.v2.cascades.join.JoinHypergraph.Hyperedge;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static io.trino.sql.planner.v2.cascades.join.DPhyp.findJoinPairs;
import static org.assertj.core.api.Assertions.assertThat;

class TestJoinOrderFilter
{
    @Test
    void testKeepsJoinsOfCheapOrders()
    {
        for (int seed = 0; seed < 100; seed++) {
            Random random = new Random(seed);
            JoinHypergraph graph = randomGraph(random);
            List<JoinPair> pairs = findJoinPairs(graph, Integer.MAX_VALUE).orElseThrow();
            // Whole numbers have no rounding errors
            Map<JoinPair, Integer> costs = pairs.stream()
                    .collect(toImmutableMap(pair -> pair, _ -> 1 + random.nextInt(100)));

            Map<JoinPair, Integer> cheapestOrders = new HashMap<>();
            for (JoinOrder order : allOrders(pairs, (1L << graph.relationCount()) - 1)) {
                int cost = order.joins().stream().mapToInt(costs::get).sum();
                order.joins().forEach(pair -> cheapestOrders.merge(pair, cost, Math::min));
            }
            int cheapest = cheapestOrders.values().stream().mapToInt(cost -> cost).min().orElseThrow();

            JoinOrderFilter filter = new JoinOrderFilter(pairs, costs::get);
            assertThat(filter.cheapestOrderCost()).as("seed %s: %s", seed, graph)
                    .isEqualTo(cheapest);
            assertThat(filter.promisingJoins(1.5, Integer.MAX_VALUE)).as("seed %s: %s", seed, graph)
                    .isEqualTo(pairs.stream()
                            .filter(pair -> cheapestOrders.get(pair) <= 1.5 * cheapest)
                            .collect(toImmutableList()));
            int joinCount = graph.relationCount() - 1;
            assertThat(filter.promisingJoins(1.5, joinCount)).as("seed %s: %s", seed, graph)
                    .isEqualTo(pairs.stream()
                            .filter(pair -> cheapestOrders.get(pair) == cheapest)
                            .collect(toImmutableList()));
        }
    }

    @Test
    void testRelationsThatAreNotConnected()
    {
        JoinPair cheap = new JoinPair(0b00001, 0b00010);
        JoinPair expensive = new JoinPair(0b00010, 0b00100);
        JoinPair afterCheap = new JoinPair(0b00011, 0b00100);
        JoinPair afterExpensive = new JoinPair(0b00001, 0b00110);
        JoinPair other = new JoinPair(0b01000, 0b10000);
        Map<JoinPair, Integer> costs = ImmutableMap.of(cheap, 1, expensive, 10, afterCheap, 1, afterExpensive, 1, other, 1000);

        JoinOrderFilter filter = new JoinOrderFilter(ImmutableList.of(cheap, expensive, afterCheap, afterExpensive, other), costs::get);
        assertThat(filter.cheapestOrderCost()).isEqualTo(1002);
        // The cost of the other relations makes no difference
        assertThat(filter.promisingJoins(2, 2))
                .containsExactly(cheap, afterCheap, other);
    }

    private record JoinOrder(List<JoinPair> joins) {}

    private static List<JoinOrder> allOrders(List<JoinPair> pairs, long relations)
    {
        if (Long.bitCount(relations) == 1) {
            return ImmutableList.of(new JoinOrder(ImmutableList.of()));
        }
        ImmutableList.Builder<JoinOrder> orders = ImmutableList.builder();
        for (JoinPair pair : pairs) {
            if (pair.relations() == relations) {
                for (JoinOrder left : allOrders(pairs, pair.left())) {
                    for (JoinOrder right : allOrders(pairs, pair.right())) {
                        orders.add(new JoinOrder(ImmutableList.<JoinPair>builder()
                                .addAll(left.joins())
                                .addAll(right.joins())
                                .add(pair)
                                .build()));
                    }
                }
            }
        }
        return orders.build();
    }

    /**
     * Returns a graph that connects all relations.
     */
    private static JoinHypergraph randomGraph(Random random)
    {
        int relations = 2 + random.nextInt(4);
        ImmutableList.Builder<Hyperedge> edges = ImmutableList.builder();
        IntStream.range(1, relations).forEach(relation -> edges.add(new Hyperedge(1L << random.nextInt(relation), 1L << relation)));
        if (relations > 2 && random.nextBoolean()) {
            edges.add(new Hyperedge(0b011, 0b100));
        }
        return new JoinHypergraph(relations, edges.build(), ImmutableList.of());
    }
}
