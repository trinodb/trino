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

import static java.util.Objects.requireNonNull;

/**
 * The physical properties of a relation, either required by a consumer or delivered by a plan.
 * <p>
 * How rows are spread over the drivers <i>within</i> a task is deliberately not modeled here.
 * Local exchanges are added after the search, by {@code LocalExchangePlacement}.
 */
public record PhysicalPropertySet(DistributionSpec distribution, OrderingSpec ordering, LocalGroupingSpec grouping)
{
    public PhysicalPropertySet
    {
        requireNonNull(distribution, "distribution is null");
        requireNonNull(ordering, "ordering is null");
        requireNonNull(grouping, "grouping is null");
    }

    /**
     * Returns whether nothing is known, or asked, about the order of the rows within a task.
     */
    public boolean isArbitraryOrder()
    {
        return ordering instanceof Unordered && grouping instanceof Ungrouped;
    }

    /**
     * Returns whether a relation with these properties can be used where {@code required} is asked for.
     *
     * @param constraints what is known about the rows of the relation
     */
    public boolean satisfies(PhysicalPropertySet required, RowConstraints constraints)
    {
        return distribution.satisfies(required.distribution, constraints) &&
                ordering.satisfies(required.ordering, constraints) &&
                (grouping.satisfies(required.grouping, constraints) || ordering.satisfies(required.grouping, constraints));
    }
}
