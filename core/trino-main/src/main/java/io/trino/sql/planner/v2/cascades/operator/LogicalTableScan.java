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

import io.trino.sql.planner.plan.TableScanNode;

import static java.util.Objects.requireNonNull;

/**
 * Reads a table.
 * <p>
 * A connector can return the rows of each split in some order, but a task reads several splits at the
 * same time, so this says nothing about the order of the rows of a task.
 */
public record LogicalTableScan(TableScanNode node)
        implements LogicalOperator
{
    public LogicalTableScan
    {
        requireNonNull(node, "node is null");
    }

    @Override
    public String toString()
    {
        return "LogicalTableScan[%s]".formatted(node.getTable().connectorHandle());
    }
}
