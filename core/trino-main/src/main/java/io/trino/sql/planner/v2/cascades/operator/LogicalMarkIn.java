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

import io.trino.sql.planner.plan.SemiJoinNode;
import io.trino.sql.planner.v2.cascades.property.SymbolTable;

/**
 * Adds a symbol to each row of the first input, the source, that says whether its key is in the
 * second input, the filtering source. As for {@code IN}, the symbol is null when the answer is unknown.
 * <p>
 * This returns every row of the source. A {@link LogicalJoin} of a semi type returns only the rows with a match, and
 * one of a mark type treats an unknown answer like one without a match.
 */
public record LogicalMarkIn(int sourceKey, int filteringSourceKey, int match)
        implements LogicalOperator
{
    public static LogicalMarkIn from(SemiJoinNode node, SymbolTable symbols)
    {
        return new LogicalMarkIn(
                symbols.id(node.getSourceJoinSymbol()),
                symbols.id(node.getFilteringSourceJoinSymbol()),
                symbols.id(node.getSemiJoinOutput()));
    }
}
