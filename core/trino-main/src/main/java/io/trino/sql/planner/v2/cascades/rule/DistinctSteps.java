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
package io.trino.sql.planner.v2.cascades.rule;

import io.trino.sql.planner.v2.cascades.InputGroup;
import io.trino.sql.planner.v2.cascades.Match;
import io.trino.sql.planner.v2.cascades.RuleContext;
import io.trino.sql.planner.v2.cascades.operator.LogicalAggregation;
import io.trino.sql.planner.v2.cascades.operator.LogicalJoin;
import io.trino.sql.planner.v2.cascades.property.SymbolSet;
import it.unimi.dsi.fastutil.ints.IntImmutableList;

import static io.trino.sql.planner.plan.JoinType.INNER;

/**
 * Recognizes distinct steps below a join.
 */
final class DistinctSteps
{
    private DistinctSteps() {}

    /**
     * Returns whether a join is a semi join in the form of an inner join, because one of its sides is a distinct step that
     * leaves at most one match for each row of the other side. Subqueries of IN and EXISTS come as such a join.
     */
    static boolean isSemiJoinWithDistinct(Match<LogicalJoin> match, RuleContext context)
    {
        LogicalJoin join = match.operator();
        return join.type() == INNER &&
                (isDistinctInput(match.input(0), join.leftKeys(), context) || isDistinctInput(match.input(1), join.rightKeys(), context));
    }

    private static boolean isDistinctInput(InputGroup input, IntImmutableList joinKeys, RuleContext context)
    {
        return context.matches(input, LogicalAggregation.class)
                .map(Match::operator)
                .anyMatch(aggregation -> isDistinct(aggregation) && leavesOneMatch(aggregation, joinKeys));
    }

    /**
     * Returns whether a distinct step leaves at most one row for each combination of values of the join keys.
     */
    static boolean leavesOneMatch(LogicalAggregation distinct, IntImmutableList joinKeys)
    {
        return SymbolSet.copyOf(joinKeys).containsAll(SymbolSet.copyOf(distinct.groupingKeys()));
    }

    static boolean isDistinct(LogicalAggregation aggregation)
    {
        return aggregation.isComplete() && aggregation.aggregations().isEmpty() && !aggregation.isGlobal() && aggregation.groupingSetCount() == 1;
    }
}
