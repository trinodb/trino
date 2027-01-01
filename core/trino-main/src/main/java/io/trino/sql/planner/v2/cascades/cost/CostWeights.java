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

import static com.google.common.base.Preconditions.checkArgument;

/**
 * How much each resource in a {@link LocalCost} contributes to the cost of a plan.
 */
record CostWeights(double cpu, double memory, double network, double spill)
{
    CostWeights
    {
        checkArgument(cpu >= 0 && memory >= 0 && network >= 0 && spill >= 0, "weights must not be negative");
    }

    double apply(LocalCost cost)
    {
        double result = cost.cpu() * cpu + cost.memoryInBytes() * memory + cost.networkInBytes() * network + cost.spillInBytes() * spill;
        // Estimates can overflow. Such a plan is as bad as it gets, but the search needs finite costs.
        return Math.min(result, Double.MAX_VALUE / 1e6);
    }
}
