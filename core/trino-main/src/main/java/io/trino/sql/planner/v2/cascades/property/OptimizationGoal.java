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

import static java.util.Objects.requireNonNull;

/**
 * What the search is asked to find for a group: the cheapest plan that delivers some properties.
 * <p>
 * A goal can also rule out a remote exchange at the top of the plan. The input of a remote exchange
 * is always optimized for such a goal. Feeding one exchange directly into another is never useful,
 * and ruling it out keeps goals from depending on each other: without it, the best single-task plan
 * would need the best distributed plan (to gather it), which would need the best single-task plan
 * (to redistribute it).
 * <p>
 * Goals come from a {@link PropertyPool}, which has only one instance of each.
 */
public final class OptimizationGoal
{
    private final int id;
    private final PhysicalPropertySet properties;
    private final boolean exchangeAllowed;

    OptimizationGoal(int id, PhysicalPropertySet properties, boolean exchangeAllowed)
    {
        this.id = id;
        this.properties = requireNonNull(properties, "properties is null");
        this.exchangeAllowed = exchangeAllowed;
    }

    /**
     * Returns a number that identifies the goal within its {@link PropertyPool}.
     */
    public int id()
    {
        return id;
    }

    public PhysicalPropertySet properties()
    {
        return properties;
    }

    public boolean exchangeAllowed()
    {
        return exchangeAllowed;
    }

    @Override
    public String toString()
    {
        return exchangeAllowed ? properties.toString() : properties + " without exchange";
    }
}
