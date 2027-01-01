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
import com.google.common.collect.ImmutableSet;
import io.trino.sql.planner.v2.cascades.join.JoinHypergraph.Hyperedge;
import io.trino.sql.planner.v2.cascades.join.JoinRequirements.ConflictRule;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.sql.planner.v2.cascades.join.DPhyp.findJoinPairs;
import static java.util.stream.Collectors.toCollection;
import static org.assertj.core.api.Assertions.assertThat;

class TestDPhyp
{
    @Test
    void testChain()
    {
        // (n³ - n) / 6
        assertThat(findAllJoinPairs(chain(2))).hasSize(1);
        assertThat(findAllJoinPairs(chain(5))).hasSize(20);
        assertThat(findAllJoinPairs(chain(10))).hasSize(165);
    }

    @Test
    void testCycle()
    {
        // (n³ - 2n² + n) / 2
        assertThat(findAllJoinPairs(cycle(5))).hasSize(40);
        assertThat(findAllJoinPairs(cycle(10))).hasSize(405);
    }

    @Test
    void testStar()
    {
        // (n - 1) * 2ⁿ⁻²
        assertThat(findAllJoinPairs(star(5))).hasSize(32);
        assertThat(findAllJoinPairs(star(10))).hasSize(2304);
    }

    @Test
    void testClique()
    {
        // (3ⁿ - 2ⁿ⁺¹ + 1) / 2
        assertThat(findAllJoinPairs(clique(5))).hasSize(90);
        assertThat(findAllJoinPairs(clique(8))).hasSize(3025);
    }

    @Test
    void testPredicateOnMoreThanTwoRelations()
    {
        // 0 + 1 = 2 + 3 can only be used after joining both of its sides
        JoinHypergraph graph = graph(4, ImmutableList.of(edge(0b0001, 0b0010), edge(0b0100, 0b1000), edge(0b0011, 0b1100)));
        assertThat(findAllJoinPairs(graph)).containsExactlyInAnyOrder(
                new JoinPair(0b0001, 0b0010),
                new JoinPair(0b0100, 0b1000),
                new JoinPair(0b0011, 0b1100));
    }

    @Test
    void testRelationsThatAreNotConnected()
    {
        assertThat(findAllJoinPairs(graph(3, ImmutableList.of(edge(0b001, 0b010))))).containsExactly(new JoinPair(0b001, 0b010));
    }

    @Test
    void testRandomGraphs()
    {
        for (int seed = 0; seed < 500; seed++) {
            JoinHypergraph graph = randomGraph(new Random(seed));
            List<JoinPair> pairs = findAllJoinPairs(graph);

            assertThat(pairs.stream().map(TestDPhyp::normalize)).as("seed %s: %s", seed, graph)
                    .doesNotHaveDuplicates();
            assertThat(pairs.stream().map(TestDPhyp::normalize).collect(toImmutableSet())).as("seed %s: %s", seed, graph)
                    .isEqualTo(allJoinPairs(graph));
            assertInputsComeFirst(graph, pairs);
        }
    }

    @Test
    void testLimit()
    {
        assertThat(findJoinPairs(clique(5), 90)).isPresent();
        assertThat(findJoinPairs(clique(5), 89)).isEmpty();
        // finding all pairs would take forever
        assertThat(findJoinPairs(clique(60), 10_000)).isEmpty();
        // the first relation has many predicates that each need two others, so there is almost nothing to join
        assertThat(findJoinPairs(graph(61, IntStream.range(0, 30)
                .mapToObj(predicate -> edge(1, 0b110L << (2 * predicate)))
                .collect(toImmutableList())), 10_000)).isEmpty();
    }

    private static List<JoinPair> findAllJoinPairs(JoinHypergraph graph)
    {
        return findJoinPairs(graph, Integer.MAX_VALUE).orElseThrow();
    }

    private static void assertInputsComeFirst(JoinHypergraph graph, List<JoinPair> pairs)
    {
        Set<Long> joined = new HashSet<>();
        IntStream.range(0, graph.relationCount()).forEach(relation -> joined.add(1L << relation));
        for (JoinPair pair : pairs) {
            assertThat(joined).contains(pair.left(), pair.right());
            joined.add(pair.relations());
        }
    }

    /**
     * Finds the same pairs by trying every split of every set of relations.
     */
    private static Set<JoinPair> allJoinPairs(JoinHypergraph graph)
    {
        ImmutableSet.Builder<JoinPair> pairs = ImmutableSet.builder();
        Set<Long> joined = new HashSet<>();
        IntStream.range(0, graph.relationCount()).forEach(relation -> joined.add(1L << relation));
        // every subset of a set is a smaller number
        for (long relations = 1; relations < 1L << graph.relationCount(); relations++) {
            for (long left = (relations - 1) & relations; left != 0; left = (left - 1) & relations) {
                long right = relations & ~left;
                if (left < right && joined.contains(left) && joined.contains(right) && graph.canJoin(new JoinPair(left, right))) {
                    pairs.add(new JoinPair(left, right));
                    joined.add(relations);
                }
            }
        }
        return pairs.build();
    }

    private static JoinPair normalize(JoinPair pair)
    {
        return new JoinPair(Math.min(pair.left(), pair.right()), Math.max(pair.left(), pair.right()));
    }

    private static JoinHypergraph chain(int relations)
    {
        return graph(relations, IntStream.range(1, relations)
                .mapToObj(relation -> edge(1L << (relation - 1), 1L << relation))
                .collect(toImmutableList()));
    }

    private static JoinHypergraph cycle(int relations)
    {
        return graph(relations, IntStream.range(0, relations)
                .mapToObj(relation -> edge(1L << relation, 1L << ((relation + 1) % relations)))
                .collect(toImmutableList()));
    }

    private static JoinHypergraph star(int relations)
    {
        return graph(relations, IntStream.range(1, relations)
                .mapToObj(relation -> edge(1, 1L << relation))
                .collect(toImmutableList()));
    }

    private static JoinHypergraph clique(int relations)
    {
        return graph(relations, IntStream.range(0, relations)
                .boxed()
                .flatMap(left -> IntStream.range(left + 1, relations).mapToObj(right -> edge(1L << left, 1L << right)))
                .collect(toImmutableList()));
    }

    private static JoinHypergraph randomGraph(Random random)
    {
        int relations = 4 + random.nextInt(4);
        List<Integer> shuffled = IntStream.range(0, relations).boxed().collect(toCollection(ArrayList::new));
        ImmutableList.Builder<Hyperedge> edges = ImmutableList.builder();
        for (int i = random.nextInt(2 * relations); i >= 0; i--) {
            // most predicates compare two relations
            int leftSize = random.nextInt(4) == 0 ? 2 : 1;
            int rightSize = random.nextInt(4) == 0 ? 2 : 1;
            Collections.shuffle(shuffled, random);
            edges.add(edge(relationSet(shuffled.subList(0, leftSize)), relationSet(shuffled.subList(leftSize, leftSize + rightSize))));
        }
        // the first relations have to be joined before an outer join
        List<JoinRequirements> outerJoins = random.nextBoolean() ? ImmutableList.of() : ImmutableList.of(new JoinRequirements(
                0b0011,
                0b0100,
                ImmutableList.of(new ConflictRule(0b1000, 0b0001L << random.nextInt(relations)))));
        outerJoins.forEach(join -> edges.add(edge(join.left(), join.right())));
        return new JoinHypergraph(relations, edges.build(), outerJoins);
    }

    private static JoinHypergraph graph(int relations, List<Hyperedge> edges)
    {
        return new JoinHypergraph(relations, edges, ImmutableList.of());
    }

    private static long relationSet(List<Integer> relations)
    {
        return relations.stream()
                .mapToLong(relation -> 1L << relation)
                .sum();
    }

    private static Hyperedge edge(long left, long right)
    {
        return new Hyperedge(left, right);
    }
}
