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
package io.trino.sql.planner.v2.cascades.join;

import io.trino.sql.ir.Expression;
import io.trino.sql.planner.plan.JoinType;
import io.trino.sql.planner.v2.cascades.operator.LogicalMarkIn;
import io.trino.sql.planner.v2.cascades.property.SymbolSet;
import it.unimi.dsi.fastutil.ints.IntImmutableList;

import java.util.Optional;

import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.sql.planner.plan.JoinType.FULL;
import static io.trino.sql.planner.plan.JoinType.LEFT;
import static io.trino.sql.planner.plan.JoinType.LEFT_ANTI;
import static io.trino.sql.planner.plan.JoinType.LEFT_MARK;
import static io.trino.sql.planner.plan.JoinType.LEFT_SEMI;
import static java.util.Objects.requireNonNull;

/**
 * An outer join or semi join of a {@link JoinIsland}. In contrast to an inner join, it matters what is
 * joined before it.
 */
sealed interface NonInnerJoin
{
    JoinRequirements requirements();

    /**
     * Returns the symbols of the inputs that the join needs.
     */
    SymbolSet symbols();

    /**
     * @param filterSymbols the symbols that the filter uses
     */
    record OuterJoin(JoinType type, IntImmutableList leftKeys, IntImmutableList rightKeys, Optional<Expression> filter, SymbolSet filterSymbols, JoinRequirements requirements)
            implements NonInnerJoin
    {
        public OuterJoin
        {
            checkArgument(type == LEFT || type == FULL, "not a left or full join: %s", type);
            requireNonNull(leftKeys, "leftKeys is null");
            requireNonNull(rightKeys, "rightKeys is null");
            requireNonNull(filter, "filter is null");
            requireNonNull(filterSymbols, "filterSymbols is null");
            requireNonNull(requirements, "requirements is null");
        }

        @Override
        public SymbolSet symbols()
        {
            return SymbolSet.copyOf(leftKeys)
                    .union(SymbolSet.copyOf(rightKeys))
                    .union(filterSymbols);
        }
    }

    /**
     * A join that only returns the left rows with a match, or only those without, or each left row once with the
     * columns of one of its matches. The right side is a single relation.
     *
     * @param filterSymbols the symbols that the filter uses
     */
    record DirectSemiJoin(JoinType type, IntImmutableList leftKeys, IntImmutableList rightKeys, Optional<Expression> filter, SymbolSet filterSymbols, JoinRequirements requirements)
            implements NonInnerJoin
    {
        public DirectSemiJoin
        {
            checkArgument(type == LEFT_SEMI || type == LEFT_ANTI || type == LEFT_MARK, "not a left semi, anti or mark join: %s", type);
            requireNonNull(leftKeys, "leftKeys is null");
            requireNonNull(rightKeys, "rightKeys is null");
            requireNonNull(filter, "filter is null");
            requireNonNull(filterSymbols, "filterSymbols is null");
            requireNonNull(requirements, "requirements is null");
        }

        @Override
        public SymbolSet symbols()
        {
            return SymbolSet.copyOf(leftKeys)
                    .union(SymbolSet.copyOf(rightKeys))
                    .union(filterSymbols);
        }
    }

    /**
     * A join that returns all left rows, with a column that has whether there is a match.
     */
    record MarkIn(LogicalMarkIn operator, JoinRequirements requirements)
            implements NonInnerJoin
    {
        public MarkIn
        {
            requireNonNull(operator, "operator is null");
            requireNonNull(requirements, "requirements is null");
        }

        @Override
        public SymbolSet symbols()
        {
            return SymbolSet.of(operator.sourceKey(), operator.filteringSourceKey());
        }
    }
}
