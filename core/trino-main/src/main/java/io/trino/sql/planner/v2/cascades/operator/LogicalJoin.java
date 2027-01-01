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

import io.trino.sql.ir.Expression;
import io.trino.sql.planner.plan.JoinType;
import io.trino.sql.planner.v2.cascades.property.SymbolSet;
import it.unimi.dsi.fastutil.ints.IntImmutableList;

import java.util.Optional;

import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.sql.planner.plan.JoinType.FULL;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.plan.JoinType.LEFT;
import static io.trino.sql.planner.plan.JoinType.LEFT_ANTI;
import static io.trino.sql.planner.plan.JoinType.LEFT_MARK;
import static io.trino.sql.planner.plan.JoinType.LEFT_SEMI;
import static io.trino.sql.planner.plan.JoinType.RIGHT;
import static io.trino.sql.planner.plan.JoinType.RIGHT_ANTI;
import static io.trino.sql.planner.plan.JoinType.RIGHT_MARK;
import static io.trino.sql.planner.plan.JoinType.RIGHT_SEMI;
import static java.util.Objects.requireNonNull;

/**
 * Joins two inputs on pairs of equal keys and an optional filter. A semi or anti join only returns the rows of
 * one of them.
 *
 * @param leftKeys the join keys from the left input
 * @param rightKeys the join keys from the right input, in the same order
 * @param outputSymbols the symbols of the inputs that the join returns, which are only those that are still needed
 */
public record LogicalJoin(
        JoinType type,
        IntImmutableList leftKeys,
        IntImmutableList rightKeys,
        Optional<Expression> filter,
        SymbolSet outputSymbols,
        boolean maySkipOutputDuplicates)
        implements LogicalOperator
{
    public LogicalJoin
    {
        requireNonNull(type, "type is null");
        requireNonNull(leftKeys, "leftKeys is null");
        requireNonNull(rightKeys, "rightKeys is null");
        requireNonNull(filter, "filter is null");
        requireNonNull(outputSymbols, "outputSymbols is null");
        checkArgument(leftKeys.size() == rightKeys.size(), "different number of left and right keys");
    }

    /**
     * Returns whether every left row has to be compared to every right row.
     */
    public boolean isWithoutKeys()
    {
        return leftKeys.isEmpty();
    }

    public LogicalJoin withoutFilter()
    {
        return new LogicalJoin(type, leftKeys, rightKeys, Optional.empty(), outputSymbols, maySkipOutputDuplicates);
    }

    public LogicalJoin withOutputSymbols(SymbolSet newOutputSymbols)
    {
        return new LogicalJoin(type, leftKeys, rightKeys, filter, newOutputSymbols, maySkipOutputDuplicates);
    }

    /**
     * Returns the join that produces the same rows with the two inputs swapped.
     */
    public LogicalJoin flip()
    {
        JoinType flippedType = switch (type) {
            case INNER -> INNER;
            case LEFT -> RIGHT;
            case RIGHT -> LEFT;
            case FULL -> FULL;
            case LEFT_SEMI -> RIGHT_SEMI;
            case LEFT_ANTI -> RIGHT_ANTI;
            case RIGHT_SEMI -> LEFT_SEMI;
            case RIGHT_ANTI -> LEFT_ANTI;
            case LEFT_MARK -> RIGHT_MARK;
            case RIGHT_MARK -> LEFT_MARK;
        };
        return new LogicalJoin(flippedType, rightKeys, leftKeys, filter, outputSymbols, maySkipOutputDuplicates);
    }
}
