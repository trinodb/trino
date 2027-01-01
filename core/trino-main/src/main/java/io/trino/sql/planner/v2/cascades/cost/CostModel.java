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
package io.trino.sql.planner.v2.cascades.cost;

import io.trino.sql.planner.v2.cascades.operator.PhysicalOperator;
import io.trino.sql.planner.v2.cascades.property.InputGoals;

/**
 * Says how expensive a plan is. The cost of a plan is the sum of the local costs of its operators.
 * <p>
 * The search relies on three rules to discard plans without missing the best one:
 * <ul>
 *     <li>A local cost is finite, and that of a leaf is never negative. Other operators can save work below them,
 *     but the search does not let a plan cost less than its leaves.</li>
 *     <li>A local cost depends on nothing but the arguments. In particular, it cannot depend on which
 *     plan was chosen for an input, only on the goal that plan was chosen for.</li>
 *     <li>An operator is never cheaper than when its inputs are spread over all tasks without copies. The search takes the
 *     cost of that as a lower bound.</li>
 * </ul>
 */
public interface CostModel
{
    /**
     * Returns the cost of running an operator, without the cost of its inputs. This is negative if the
     * operator saves more work below it than it does.
     *
     * @param inputGoals the way to run the operator, from {@link InputGoalDeriver#inputGoals}
     */
    double localCost(PhysicalOperator operator, InputGoals inputGoals, OperatorContext context);
}
