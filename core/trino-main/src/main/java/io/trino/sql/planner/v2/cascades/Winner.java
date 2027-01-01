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
import io.trino.sql.planner.v2.cascades.operator.PhysicalOperator;
import io.trino.sql.planner.v2.cascades.property.OptimizationGoal;
import io.trino.sql.planner.v2.cascades.property.PhysicalPropertySet;

import java.util.List;

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

/**
 * The cheapest plan found so far for one goal of one group.
 * <p>
 * The plan is described one level deep: an operator, and for each input the group and goal whose
 * own winner supplies it.
 *
 * @param delivered the properties the plan has, which can be more than the goal asked for
 * @param cost the cost of the whole plan, including its inputs
 */
public record Winner(PhysicalOperator operator, List<Input> inputs, PhysicalPropertySet delivered, double cost)
{
    public record Input(int group, OptimizationGoal goal)
    {
        public Input
        {
            requireNonNull(goal, "goal is null");
        }
    }

    public Winner
    {
        requireNonNull(operator, "operator is null");
        inputs = ImmutableList.copyOf(requireNonNull(inputs, "inputs is null"));
        requireNonNull(delivered, "delivered is null");
        checkArgument(cost >= 0 && cost < Double.POSITIVE_INFINITY, "cost must be finite and not negative: %s", cost);
    }
}
