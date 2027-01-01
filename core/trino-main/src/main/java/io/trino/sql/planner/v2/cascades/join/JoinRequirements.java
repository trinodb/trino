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
 * The relations that have to be on each side of a join to get the same rows as in the original query.
 * See {@link JoinConflictDetector}.
 *
 * @param left the relations that must be on the left side
 * @param right the relations that must be on the right side
 */
record JoinRequirements(long left, long right, List<ConflictRule> rules)
{
    /**
     * If any of {@code relations} are below the join, all the {@code required} ones have to be as well.
     */
    record ConflictRule(long relations, long required)
    {
        boolean allows(long joined)
        {
            return !intersects(relations, joined) || isSubset(required, joined);
        }
    }

    JoinRequirements
    {
        checkArgument(left != 0 && right != 0, "a side of the join has no relation");
        checkArgument(!intersects(left, right), "sides of the join overlap");
        rules = ImmutableList.copyOf(rules);
    }

    long relations()
    {
        return left | right;
    }

    /**
     * Returns whether the join of a pair is the one that has to do this join.
     */
    boolean isFirstMetBy(JoinPair pair)
    {
        return isSubset(relations(), pair.relations()) && !isSubset(relations(), pair.left()) && !isSubset(relations(), pair.right());
    }

    /**
     * Returns whether this join returns the right rows for a pair, with the sides of the pair in the given order.
     */
    boolean allows(JoinPair pair)
    {
        return isSubset(left, pair.left()) && isSubset(right, pair.right()) && rules.stream().allMatch(rule -> rule.allows(pair.relations()));
    }
}
