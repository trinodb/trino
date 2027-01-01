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
import io.trino.sql.planner.v2.cascades.Winner.Input;
import io.trino.sql.planner.v2.cascades.operator.PhysicalOperator;
import io.trino.sql.planner.v2.cascades.property.OptimizationGoal;

import java.util.List;
import java.util.OptionalInt;

import static java.util.Objects.requireNonNull;

/**
 * One step of a {@link CascadesSearchEngine}.
 * <p>
 * A task that needs the result of others puts itself back onto the stack, in a state that says how
 * to continue, and then puts the others on top.
 */
sealed interface SearchTask
{
    /**
     * Finds the cheapest plan for a goal of a group, if it costs less than a limit.
     */
    record OptimizeGroup(int group, OptimizationGoal goal, double limit, Phase phase)
            implements SearchTask
    {
        enum Phase
        {
            /**
             * Optimize the group for simpler goals, whose plans also reach this one.
             */
            SIMPLIFY,
            /**
             * Look at the operators that can reach the goal themselves.
             */
            OPTIMIZE_EXPRESSIONS,
            /**
             * Record that the search for this goal is complete.
             */
            FINISH,
        }

        public OptimizeGroup
        {
            requireNonNull(goal, "goal is null");
            requireNonNull(phase, "phase is null");
        }
    }

    /**
     * Looks at every way to run an operator that can reach a goal.
     *
     * @param group the group that has the operator, or whose rows an enforcer changes
     */
    record OptimizeExpression(int group, OptimizationGoal goal, double limit, PhysicalExpression expression)
            implements SearchTask
    {
        public OptimizeExpression
        {
            requireNonNull(goal, "goal is null");
            requireNonNull(expression, "expression is null");
        }
    }

    /**
     * Finds the cost of one way to run an operator, by optimizing its inputs one after the other. This
     * ends early if the total cannot be less than the limit.
     *
     * @param pendingInput the input that has just been optimized
     */
    record OptimizeInputs(int group, OptimizationGoal goal, double limit, Alternative alternative, OptionalInt pendingInput)
            implements SearchTask
    {
        public OptimizeInputs
        {
            requireNonNull(goal, "goal is null");
            requireNonNull(alternative, "alternative is null");
            requireNonNull(pendingInput, "pendingInput is null");
        }
    }

    /**
     * One way to run an operator.
     *
     * @param localCost the cost of the operator without its inputs
     */
    record Alternative(PhysicalOperator operator, List<Input> inputs, double localCost)
    {
        public Alternative
        {
            requireNonNull(operator, "operator is null");
            inputs = ImmutableList.copyOf(inputs);
        }
    }
}
