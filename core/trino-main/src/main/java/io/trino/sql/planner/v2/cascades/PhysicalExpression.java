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

import com.google.common.collect.ImmutableList;
import io.trino.sql.planner.v2.cascades.SearchTask.Alternative;
import io.trino.sql.planner.v2.cascades.cost.OperatorContext;
import io.trino.sql.planner.v2.cascades.operator.PhysicalOperator;
import io.trino.sql.planner.v2.cascades.property.OptimizationGoal;
import it.unimi.dsi.fastutil.ints.IntImmutableList;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static java.util.Objects.requireNonNull;

/**
 * An operator that the search considers for a group, and all ways to run it that have been derived so far.
 * <p>
 * The search comes back to a goal whenever another consumer can afford a more expensive plan than the last one. The ways
 * to run an operator, and what the operator costs without its inputs, do not depend on this limit, so they are derived once.
 */
final class PhysicalExpression
{
    private final PhysicalOperator operator;
    private final IntImmutableList inputGroups;
    private final OperatorContext context;
    // An operator rarely has more than a handful of goals
    private final List<GoalAlternatives> alternatives = new ArrayList<>(4);

    private record GoalAlternatives(int goalId, List<Alternative> alternatives) {}

    PhysicalExpression(PhysicalOperator operator, IntImmutableList inputGroups, OperatorContext context)
    {
        this.operator = requireNonNull(operator, "operator is null");
        this.inputGroups = requireNonNull(inputGroups, "inputGroups is null");
        this.context = requireNonNull(context, "context is null");
    }

    PhysicalOperator operator()
    {
        return operator;
    }

    IntImmutableList inputGroups()
    {
        return inputGroups;
    }

    OperatorContext context()
    {
        return context;
    }

    /**
     * Returns the ways to run the operator that reach a goal, or empty if they have not been derived yet.
     */
    Optional<List<Alternative>> alternatives(OptimizationGoal goal)
    {
        for (GoalAlternatives entry : alternatives) {
            if (entry.goalId() == goal.id()) {
                return Optional.of(entry.alternatives());
            }
        }
        return Optional.empty();
    }

    void setAlternatives(OptimizationGoal goal, List<Alternative> goalAlternatives)
    {
        alternatives.add(new GoalAlternatives(goal.id(), ImmutableList.copyOf(goalAlternatives)));
    }
}
