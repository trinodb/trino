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

import io.trino.sql.planner.v2.cascades.property.LocalGroupingSpec.Ungrouped;
import io.trino.sql.planner.v2.cascades.property.OrderingSpec.Unordered;

import java.util.HashMap;
import java.util.Map;

import static java.util.Objects.requireNonNull;

/**
 * Creates the {@link PhysicalPropertySet}s and {@link OptimizationGoal}s of one query, with exactly
 * one instance for each distinct value.
 * <p>
 * A query needs few distinct goals, but the search looks them up all the time. Within a pool, comparing
 * their ids is enough.
 */
public final class PropertyPool
{
    private final Map<PhysicalPropertySet, Goals> pool = new HashMap<>();

    public PhysicalPropertySet properties(DistributionSpec distribution)
    {
        return properties(distribution, new Unordered(), new Ungrouped());
    }

    public PhysicalPropertySet properties(DistributionSpec distribution, OrderingSpec ordering)
    {
        return properties(distribution, ordering, new Ungrouped());
    }

    public PhysicalPropertySet properties(DistributionSpec distribution, OrderingSpec ordering, LocalGroupingSpec grouping)
    {
        return goals(new PhysicalPropertySet(distribution, ordering, grouping)).withExchange().properties();
    }

    /**
     * Returns the goal to deliver the given properties in any way, including with a remote exchange.
     */
    public OptimizationGoal goal(PhysicalPropertySet properties)
    {
        return goals(properties).withExchange();
    }

    /**
     * Returns the goal to deliver the given properties without adding a remote exchange on top.
     */
    public OptimizationGoal goalWithoutExchange(PhysicalPropertySet properties)
    {
        return goals(properties).withoutExchange();
    }

    private Goals goals(PhysicalPropertySet properties)
    {
        return pool.computeIfAbsent(properties, key -> {
            int id = pool.size() * 2;
            return new Goals(new OptimizationGoal(id, key, true), new OptimizationGoal(id + 1, key, false));
        });
    }

    private record Goals(OptimizationGoal withExchange, OptimizationGoal withoutExchange)
    {
        private Goals
        {
            requireNonNull(withExchange, "withExchange is null");
            requireNonNull(withoutExchange, "withoutExchange is null");
        }
    }
}
