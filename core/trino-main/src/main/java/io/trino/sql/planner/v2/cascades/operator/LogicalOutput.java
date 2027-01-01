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
package io.trino.sql.planner.v2.cascades.operator;

import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.v2.cascades.property.OrderingSpec;

import static java.util.Objects.requireNonNull;

/**
 * Returns the rows of a query, either to the client or to a node that finishes the query, such as the one that
 * commits a write. This is where the {@code ORDER BY} of a query becomes a requirement.
 */
public record LogicalOutput(PlanNode node, Consumer consumer, OrderingSpec ordering)
        implements LogicalOperator
{
    public enum Consumer
    {
        CLIENT,
        /**
         * A node that runs on the coordinator, in a stage of its own.
         */
        COORDINATOR,
    }

    public LogicalOutput
    {
        requireNonNull(node, "node is null");
        requireNonNull(consumer, "consumer is null");
        requireNonNull(ordering, "ordering is null");
    }

    @Override
    public String toString()
    {
        return "LogicalOutput[%s, %s]".formatted(consumer, ordering);
    }
}
