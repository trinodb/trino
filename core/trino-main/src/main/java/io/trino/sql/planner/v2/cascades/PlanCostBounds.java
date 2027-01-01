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
package io.trino.sql.planner.v2.cascades;

import io.trino.sql.planner.v2.cascades.operator.PhysicalAggregation;
import io.trino.sql.planner.v2.cascades.operator.RemoteExchangeOperator;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Any;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Colocated;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Distributed;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Hash;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Replicated;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Scattered;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Single;
import io.trino.sql.planner.v2.cascades.property.InputGoals;
import io.trino.sql.planner.v2.cascades.property.LocalGroupingSpec.Grouped;
import io.trino.sql.planner.v2.cascades.property.OptimizationGoal;
import io.trino.sql.planner.v2.cascades.property.OrderingSpec.Unordered;
import io.trino.sql.planner.v2.cascades.property.PropertyPool;
import io.trino.sql.planner.v2.cascades.property.SymbolSet;
import it.unimi.dsi.fastutil.ints.IntImmutableList;
import it.unimi.dsi.fastutil.ints.IntList;

import java.util.Arrays;

import static java.lang.Double.POSITIVE_INFINITY;
import static java.util.Collections.nCopies;
import static java.util.Objects.requireNonNull;

/**
 * Computes what the plans of a group cost at least, if no operator ever needed an exchange. This is much closer to the
 * cost of the best plan than the cost of the leaves is, so a search that has a good plan already can skip most of the
 * others.
 * <p>
 * This relies on the cost model: an operator must be the cheapest when its inputs are spread over all tasks without
 * copies.
 * <p>
 * The groups must not change anymore.
 */
final class PlanCostBounds
{
    interface LocalCost
    {
        double localCost(Group group, GroupExpression expression, InputGoals inputGoals);
    }

    private static final double UNKNOWN = -1;

    private final CascadesMemo memo;
    private final LocalCost localCost;
    private final OptimizationGoal anyDistribution;
    private final OptimizationGoal distributed;
    private final OptimizationGoal distributedAndGrouped;
    private final double[] groupBounds;
    // Whether a group has an exchange of its own, that is not on top of another plan of the group
    private final boolean[] withExchange;

    PlanCostBounds(CascadesMemo memo, PropertyPool properties, LocalCost localCost)
    {
        this.memo = requireNonNull(memo, "memo is null");
        this.localCost = requireNonNull(localCost, "localCost is null");
        this.anyDistribution = properties.goalWithoutExchange(properties.properties(new Any()));
        this.distributed = properties.goal(properties.properties(new Distributed()));
        // The cost only depends on whether there is a grouping, and not on its symbols
        this.distributedAndGrouped = properties.goal(properties.properties(new Distributed(), new Unordered(), new Grouped(SymbolSet.of(0))));
        this.groupBounds = new double[memo.groupCount()];
        Arrays.fill(groupBounds, UNKNOWN);
        this.withExchange = new boolean[memo.groupCount()];
    }

    /**
     * Returns a cost that no plan of the group for a goal can be below.
     */
    double lowerBound(Group group, OptimizationGoal goal)
    {
        double lowerBound = lowerBound(group);
        if (!withExchange[group.id()] && isWithoutCopies(goal.properties().distribution())) {
            // Every plan for the goal is also one for this, or has an exchange on top of one
            lowerBound = Math.max(lowerBound, group.winners().lowerBound(anyDistribution));
        }
        return lowerBound;
    }

    private double lowerBound(Group group)
    {
        double known = groupBounds[group.id()];
        if (known != UNKNOWN) {
            return known;
        }
        double lowerBound = POSITIVE_INFINITY;
        IntList expressions = group.physicalExpressions();
        for (int i = 0; i < expressions.size(); i++) {
            GroupExpression expression = memo.expression(expressions.getInt(i));
            withExchange[group.id()] |= expression.operator() instanceof RemoteExchangeOperator;
            lowerBound = Math.min(lowerBound, lowerBound(group, expression));
        }
        // The search applies the same minimum to the cost of every plan
        lowerBound = Math.max(lowerBound, group.costLowerBound());
        groupBounds[group.id()] = lowerBound;
        return lowerBound;
    }

    private double lowerBound(Group group, GroupExpression expression)
    {
        IntImmutableList inputGroups = expression.inputGroups();
        double lowerBound = localCost.localCost(group, expression, new InputGoals(nCopies(inputGroups.size(), distributed)));
        if (expression.operator() instanceof PhysicalAggregation) {
            lowerBound = Math.min(lowerBound, localCost.localCost(group, expression, InputGoals.of(distributedAndGrouped)));
        }
        for (int i = 0; i < inputGroups.size(); i++) {
            lowerBound += lowerBound(memo.group(inputGroups.getInt(i)));
        }
        return lowerBound;
    }

    private static boolean isWithoutCopies(DistributionSpec distribution)
    {
        return switch (distribution) {
            case Any _, Single _, Scattered _, Hash _, Colocated _ -> true;
            case Replicated _ -> false;
        };
    }
}
