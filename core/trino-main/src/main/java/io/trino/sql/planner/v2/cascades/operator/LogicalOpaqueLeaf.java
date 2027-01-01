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
import io.trino.sql.planner.v2.cascades.property.DistributionSpec;

import static java.util.Objects.requireNonNull;

/**
 * A node without an input that the optimizer does not look inside of.
 *
 * @param distribution where the node produces its rows
 */
public record LogicalOpaqueLeaf(PlanNode node, DistributionSpec distribution)
        implements LogicalOperator
{
    public LogicalOpaqueLeaf
    {
        requireNonNull(node, "node is null");
        requireNonNull(distribution, "distribution is null");
    }

    @Override
    public String toString()
    {
        return "LogicalOpaqueLeaf[%s]".formatted(node.getClass().getSimpleName());
    }
}
