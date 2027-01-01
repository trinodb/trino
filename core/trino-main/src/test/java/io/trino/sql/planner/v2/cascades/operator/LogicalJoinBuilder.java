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

import com.google.common.collect.ImmutableList;
import io.trino.sql.ir.Expression;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.JoinType;
import io.trino.sql.planner.v2.cascades.property.SymbolTable;

import java.util.List;
import java.util.Optional;

import static java.util.Objects.requireNonNull;

/**
 * Creates joins of two inputs on one pair of keys. Without anything else, a join has no filter, and returns no symbols.
 */
public final class LogicalJoinBuilder
{
    private final SymbolTable symbols;
    private final JoinType type;
    private final Symbol leftKey;
    private final Symbol rightKey;
    private Optional<Expression> filter = Optional.empty();
    private List<Symbol> outputSymbols = ImmutableList.of();

    private LogicalJoinBuilder(SymbolTable symbols, JoinType type, Symbol leftKey, Symbol rightKey)
    {
        this.symbols = requireNonNull(symbols, "symbols is null");
        this.type = requireNonNull(type, "type is null");
        this.leftKey = requireNonNull(leftKey, "leftKey is null");
        this.rightKey = requireNonNull(rightKey, "rightKey is null");
    }

    public static LogicalJoinBuilder join(SymbolTable symbols, JoinType type, Symbol leftKey, Symbol rightKey)
    {
        return new LogicalJoinBuilder(symbols, type, leftKey, rightKey);
    }

    public LogicalJoinBuilder filter(Expression filter)
    {
        this.filter = Optional.of(filter);
        return this;
    }

    public LogicalJoinBuilder output(Symbol... outputSymbols)
    {
        this.outputSymbols = ImmutableList.copyOf(outputSymbols);
        return this;
    }

    public LogicalJoin build()
    {
        return new LogicalJoin(
                type,
                symbols.ids(ImmutableList.of(leftKey)),
                symbols.ids(ImmutableList.of(rightKey)),
                filter,
                symbols.set(outputSymbols),
                false);
    }
}
