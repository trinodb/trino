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

import io.trino.sql.planner.PartitioningScheme;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Hash;

import java.util.Optional;

import static java.util.Objects.requireNonNull;

/**
 * Writes rows to a table.
 *
 * @param exchange the partitioning of the exchange that sends the rows to the tasks that write. If it is
 *         empty, the rows are written by the tasks that have them.
 * @param acceptedDistribution the distribution of rows that do not need the exchange
 */
public record LogicalTableWriter(PlanNode node, Optional<PartitioningScheme> exchange, Optional<Hash> acceptedDistribution)
        implements LogicalOperator
{
    public LogicalTableWriter
    {
        requireNonNull(node, "node is null");
        requireNonNull(exchange, "exchange is null");
        requireNonNull(acceptedDistribution, "acceptedDistribution is null");
    }

    @Override
    public String toString()
    {
        return "LogicalTableWriter[%s]".formatted(node.getClass().getSimpleName());
    }
}
