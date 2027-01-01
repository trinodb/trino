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

import io.trino.sql.planner.plan.ValuesNode;

import static java.util.Objects.requireNonNull;

/**
 * Produces rows that are part of the query.
 */
public record LogicalValues(ValuesNode node)
        implements LogicalOperator
{
    public LogicalValues
    {
        requireNonNull(node, "node is null");
    }

    @Override
    public String toString()
    {
        return "LogicalValues[%s]".formatted(node.getOutputSymbols());
    }
}
