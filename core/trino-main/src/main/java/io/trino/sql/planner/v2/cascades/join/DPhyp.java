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
import it.unimi.dsi.fastutil.longs.LongOpenHashSet;
import it.unimi.dsi.fastutil.longs.LongSet;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static java.util.Objects.requireNonNull;

/**
 * Lists every way to join the relations of a {@link JoinHypergraph} without a cross product, whatever
 * the shape of the join tree. Joins that would change the result of the query are left out.
 * <p>
 * This is the algorithm from <i>Dynamic Programming Strikes Back</i> by Guido Moerkotte and Thomas
 * Neumann (SIGMOD 2008). It grows connected sets of relations along the edges of the graph, and for
 * each of them finds the connected sets next to it. The work is therefore proportional to the
 * number of valid joins, while a search over all subsets of the relations would mostly find
 * combinations that are not connected.
 * <p>
 * The number of joins depends on the shape of the graph. It is polynomial for a chain, but
 * exponential for a star or a clique, so the caller has to set a limit.
 */
final class DPhyp
{
    // Most sets of relations that are looked at turn out to be connected. This is only exceeded when many
    // predicates compare more than two relations.
    private static final long MAX_STEPS_PER_PAIR = 20;

    private final JoinHypergraph graph;
    private final int maxPairs;
    private final List<JoinPair> pairs = new ArrayList<>();
    // Sets of relations that can be joined with each other
    private final LongSet connectedSets = new LongOpenHashSet();

    private long steps;

    private DPhyp(JoinHypergraph graph, int maxPairs)
    {
        this.graph = requireNonNull(graph, "graph is null");
        this.maxPairs = maxPairs;
    }

    /**
     * Returns every pair of sets that can be joined, once and in either order. The joins that produce
     * the two sides of a pair always come before the pair. The result is empty if there are more than
     * {@code maxPairs}, or if finding them takes too long.
     */
    static Optional<List<JoinPair>> findJoinPairs(JoinHypergraph graph, int maxPairs)
    {
        DPhyp enumerator = new DPhyp(graph, maxPairs);
        enumerator.run();
        if (enumerator.isLimitExceeded()) {
            return Optional.empty();
        }
        return Optional.of(ImmutableList.copyOf(enumerator.pairs));
    }

    private boolean isLimitExceeded()
    {
        return pairs.size() > maxPairs || steps > maxPairs * MAX_STEPS_PER_PAIR;
    }

    private void run()
    {
        for (int relation = 0; relation < graph.relationCount(); relation++) {
            connectedSets.add(1L << relation);
        }
        for (int relation = graph.relationCount() - 1; relation >= 0; relation--) {
            long start = 1L << relation;
            findPartners(start);
            growLeft(start, upTo(start));
        }
    }

    /**
     * Grows a connected set into larger ones, and finds what each of them can be joined with.
     */
    private void growLeft(long left, long excluded)
    {
        long neighbors = graph.neighbors(left, excluded);
        for (long added = nextSubset(0, neighbors); added != 0 && !isLimitExceeded(); added = nextSubset(added, neighbors)) {
            if (connectedSets.contains(left | added)) {
                findPartners(left | added);
            }
        }
        for (long added = nextSubset(0, neighbors); added != 0 && !isLimitExceeded(); added = nextSubset(added, neighbors)) {
            growLeft(left | added, excluded | neighbors);
        }
    }

    /**
     * Finds the connected sets that the given one can be joined with. Relations before the first one of
     * the given set are left out, because they are the start of the same pair in the other order.
     */
    private void findPartners(long left)
    {
        long excluded = left | upTo(Long.lowestOneBit(left));
        long neighbors = graph.neighbors(left, excluded);
        for (long remaining = neighbors; remaining != 0 && !isLimitExceeded(); remaining &= ~Long.highestOneBit(remaining)) {
            long start = Long.highestOneBit(remaining);
            addPairIfAllowed(left, start);
            growRight(left, start, excluded | (upTo(start) & neighbors));
        }
    }

    /**
     * Grows the second set of a pair into larger ones.
     */
    private void growRight(long left, long right, long excluded)
    {
        long neighbors = graph.neighbors(right, excluded);
        for (long added = nextSubset(0, neighbors); added != 0 && !isLimitExceeded(); added = nextSubset(added, neighbors)) {
            if (connectedSets.contains(right | added)) {
                addPairIfAllowed(left, right | added);
            }
        }
        for (long added = nextSubset(0, neighbors); added != 0 && !isLimitExceeded(); added = nextSubset(added, neighbors)) {
            growRight(left, right | added, excluded | neighbors);
        }
    }

    private void addPairIfAllowed(long left, long right)
    {
        JoinPair pair = new JoinPair(left, right);
        if (graph.canJoin(pair)) {
            pairs.add(pair);
            connectedSets.add(pair.relations());
        }
    }

    /**
     * Returns the given relation and all relations before it.
     */
    private static long upTo(long relation)
    {
        return relation | (relation - 1);
    }

    /**
     * Returns the subset that follows {@code previous} when the non-empty subsets of a set are listed in
     * ascending order, or zero after the last one.
     */
    private long nextSubset(long previous, long set)
    {
        steps++;
        return (previous - set) & set;
    }
}
