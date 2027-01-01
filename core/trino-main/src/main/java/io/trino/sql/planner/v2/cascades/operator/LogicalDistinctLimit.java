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

import io.trino.sql.planner.plan.DistinctLimitNode;
import io.trino.sql.planner.v2.cascades.property.SymbolTable;
import it.unimi.dsi.fastutil.ints.IntImmutableList;

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

/**
 * Returns an arbitrary number of the distinct rows. A partial step returns that many for each driver, which can be the same
 * ones.
 *
 * @param distinctSymbols the columns to compare and return
 */
public record LogicalDistinctLimit(long count, IntImmutableList distinctSymbols, boolean partial)
        implements LogicalOperator
{
    public LogicalDistinctLimit
    {
        checkArgument(count >= 0, "count is negative: %s", count);
        requireNonNull(distinctSymbols, "distinctSymbols is null");
    }

    public static LogicalDistinctLimit from(DistinctLimitNode node, SymbolTable symbols)
    {
        return new LogicalDistinctLimit(node.getLimit(), symbols.ids(node.getDistinctSymbols()), node.isPartial());
    }

    public LogicalDistinctLimit partialStep()
    {
        return new LogicalDistinctLimit(count, distinctSymbols, true);
    }
}
