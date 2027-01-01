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
package io.trino.sql.planner.v2.cascades.property;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.Lists;

import java.util.List;

/**
 * One way to run an operator, as the goals that its inputs are optimized for. For example, a join has one of these to copy the
 * build side to every task, and another one to partition both sides.
 *
 * @param goals the goal for each input of the operator
 */
public record InputGoals(List<OptimizationGoal> goals)
{
    private static final InputGoals NONE = new InputGoals(ImmutableList.of());

    public InputGoals
    {
        goals = ImmutableList.copyOf(goals);
    }

    /**
     * Returns the way to run an operator without inputs.
     */
    public static InputGoals none()
    {
        return NONE;
    }

    public static InputGoals of(OptimizationGoal... goals)
    {
        return new InputGoals(ImmutableList.copyOf(goals));
    }

    public OptimizationGoal goal(int input)
    {
        return goals.get(input);
    }

    /**
     * Returns the properties that the operator requires from each input.
     */
    public List<PhysicalPropertySet> properties()
    {
        return Lists.transform(goals, OptimizationGoal::properties);
    }

    /**
     * Returns the distribution that the operator requires from an input.
     */
    public DistributionSpec distribution(int input)
    {
        return goals.get(input).properties().distribution();
    }
}
