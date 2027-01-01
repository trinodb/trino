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

import java.util.List;

import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.sql.planner.v2.cascades.join.RelationSets.intersects;
import static io.trino.sql.planner.v2.cascades.join.RelationSets.isSubset;

/**
 * The relations of a query and the predicates that connect them.
 * <p>
 * Relations are numbered from zero, and a set of relations is a bit mask.
 *
 * @param nonInnerJoins what the outer joins and semi joins of the query need. Each of them also has an edge.
 */
record JoinHypergraph(int relationCount, List<Hyperedge> edges, List<JoinRequirements> nonInnerJoins)
{
    static final int MAX_RELATIONS = Long.SIZE - 1;

    /**
     * A predicate that can be used to join any set of relations that includes all of {@code left} with
     * any set that includes all of {@code right}. A predicate on more than two relations, such as
     * {@code a.x + b.y < c.z}, needs some of them to be joined already.
     */
    record Hyperedge(long left, long right)
    {
        Hyperedge
        {
            checkArgument(left != 0 && right != 0, "edge has an empty side");
            checkArgument(!intersects(left, right), "sides of the edge overlap");
        }

        /**
         * Returns the far side of the edge, or zero if the edge does not start in the given relations.
         */
        long targetFrom(long relations)
        {
            if (isSubset(left, relations)) {
                return right;
            }
            if (isSubset(right, relations)) {
                return left;
            }
            return 0;
        }
    }

    JoinHypergraph
    {
        checkArgument(relationCount > 0 && relationCount <= MAX_RELATIONS, "invalid relationCount: %s", relationCount);
        edges = ImmutableList.copyOf(edges);
        nonInnerJoins = ImmutableList.copyOf(nonInnerJoins);
        edges.forEach(edge -> checkArgument(((edge.left() | edge.right()) >>> relationCount) == 0, "edge has an unknown relation: %s", edge));
    }

    /**
     * Returns whether a predicate connects two disjoint sets of relations, and the sets can be joined.
     */
    boolean canJoin(JoinPair pair)
    {
        return areConnected(pair.left(), pair.right()) && isAllowed(pair);
    }

    private boolean areConnected(long left, long right)
    {
        for (Hyperedge edge : edges) {
            long target = edge.targetFrom(left);
            if (target != 0 && isSubset(target, right)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Returns whether one join can do everything that the query does with the relations of a pair for the first time.
     */
    private boolean isAllowed(JoinPair pair)
    {
        boolean hasNonInnerJoin = false;
        for (JoinRequirements join : nonInnerJoins) {
            if (join.isFirstMetBy(pair)) {
                if (hasNonInnerJoin || !(join.allows(pair) || join.allows(pair.flip()))) {
                    return false;
                }
                hasNonInnerJoin = true;
            }
        }
        return true;
    }

    /**
     * Returns whether a cross product of two sets of relations is part of a valid plan. An outer join or semi
     * join has to come first if it needs any of the relations, unless they are all below the same side of it.
     */
    boolean canCrossJoin(JoinPair pair)
    {
        return nonInnerJoins.stream().allMatch(join ->
                isSubset(join.relations(), pair.left()) ||
                        isSubset(join.relations(), pair.right()) ||
                        isSubset(pair.relations(), join.left()) ||
                        isSubset(pair.relations(), join.right()) ||
                        !intersects(join.relations(), pair.relations()));
    }

    /**
     * Returns the relations that can be reached from a set of relations over one edge, without going
     * through {@code excluded}. An edge that leads to several relations is represented by the first of
     * them. That one alone may not be connected, but a set that grows from it can be.
     */
    long neighbors(long relations, long excluded)
    {
        long unavailable = relations | excluded;
        long neighbors = 0;
        for (Hyperedge edge : edges) {
            long target = edge.targetFrom(relations);
            if (!intersects(target, unavailable)) {
                neighbors |= Long.lowestOneBit(target);
            }
        }
        return neighbors;
    }
}
