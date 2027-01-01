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
package io.trino.sql.planner.v2;

import io.trino.sql.planner.optimizations.PlanOptimizer;

import static java.util.Objects.requireNonNull;

/**
 * What the V2 optimizer does before and after the search of a {@link CascadesOptimizer}. A stage visits the plan a fixed number
 * of times, and never repeats its work until nothing changes.
 *
 * @param normalizer returns a plan that the search accepts. Subqueries are joins, predicates and columns are pushed down
 *         as far as possible, connectors have been offered everything they can do, and every symbol is defined once.
 *         The plan has no exchanges, and all aggregations have a single step.
 * @param finalizer accepts what the search returns, which has all remote exchanges. Adds local exchanges, dynamic filters
 *         and the number of partitions, so that the plan can be executed. Beginning
 *         a write is not a part of it, because that changes more than the plan.
 */
public record V2OptimizerStages(PlanOptimizer normalizer, PlanOptimizer finalizer)
{
    public V2OptimizerStages
    {
        requireNonNull(normalizer, "normalizer is null");
        requireNonNull(finalizer, "finalizer is null");
    }
}
