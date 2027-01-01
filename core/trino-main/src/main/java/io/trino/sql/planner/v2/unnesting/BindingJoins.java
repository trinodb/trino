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
package io.trino.sql.planner.v2.unnesting;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.spi.type.Type;
import io.trino.sql.ir.Coalesce;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.IsNull;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.optimizations.SymbolMapper;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.JoinNode.EquiJoinClause;
import io.trino.sql.planner.plan.JoinType;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.v2.analysis.ValueIdentity;

import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.Set;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.ir.ComparisonOperator.IDENTICAL;
import static io.trino.sql.ir.IrExpressions.canNonNullValuesCompareNull;
import static io.trino.sql.ir.IrUtils.combineConjuncts;
import static io.trino.sql.planner.optimizations.SymbolMapper.symbolMapper;
import static io.trino.sql.planner.plan.JoinType.FULL;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.v2.analysis.ValueIdentity.areValuesEqualToThemselves;

/**
 * Joins plans on the binding of their rows. Unlike in a normal join, a null matches a null, unless
 * {@link BindingDomain#keyMatch} tells that there are none.
 */
final class BindingJoins
{
    private BindingJoins() {}

    /**
     * @param plan one side of a join
     * @param keys the columns with the binding, in the order of {@link SubqueryBindings#columns()}
     * @param outputs columns of the plan that the join returns
     */
    record Side(PlanNode plan, List<Symbol> keys, List<Symbol> outputs)
    {
        Side
        {
            keys = ImmutableList.copyOf(keys);
            // A column can be a key and an output
            outputs = ImmutableSet.copyOf(outputs).asList();
        }
    }

    /**
     * Joins all rows that have the same binding, and match the other conditions.
     *
     * @param nonNullKeys keys that are never null on their side of the join
     */
    static JoinNode join(JoinType type, Side left, Side right, BindingDomain bindings, Set<Symbol> nonNullKeys, List<EquiJoinClause> otherCriteria, Expression filter, UnnestingContext context)
    {
        ImmutableList.Builder<EquiJoinClause> criteria = ImmutableList.<EquiJoinClause>builder()
                .addAll(otherCriteria);
        ImmutableList.Builder<Expression> conditions = ImmutableList.builder();
        ImmutableMap.Builder<Symbol, Expression> leftColumns = ImmutableMap.builder();
        ImmutableMap.Builder<Symbol, Expression> rightColumns = ImmutableMap.builder();
        for (int i = 0; i < bindings.columns().size(); i++) {
            Symbol leftKey = left.keys().get(i);
            Symbol rightKey = right.keys().get(i);
            switch (bindings.keyMatch(i)) {
                case DETERMINED -> {}
                case CONDITION -> {
                    if (type == FULL) {
                        criteria.add(new EquiJoinClause(leftKey, rightKey));
                    }
                    else {
                        // A hash join on a condition would send all rows that it is true for to one worker
                        conditions.add(leftKey.toSymbolReference());
                    }
                }
                case EQUAL -> criteria.add(new EquiJoinClause(leftKey, rightKey));
                case IDENTICAL -> {
                    Type keyType = leftKey.type();
                    Optional<Constant> replacement = ValueIdentity.anyValue(keyType);
                    if ((nonNullKeys.contains(leftKey) || nonNullKeys.contains(rightKey)) && areValuesEqualToThemselves(keyType) && !canNonNullValuesCompareNull(keyType)) {
                        criteria.add(new EquiJoinClause(leftKey, rightKey));
                    }
                    else if (replacement.isPresent()) {
                        // A hash join does not match nulls, so replace them, and compare separately what was null
                        criteria.add(new EquiJoinClause(
                                addColumn(leftColumns, "key", new Coalesce(leftKey.toSymbolReference(), replacement.get()), context),
                                addColumn(rightColumns, "key", new Coalesce(rightKey.toSymbolReference(), replacement.get()), context)));
                        criteria.add(new EquiJoinClause(
                                addColumn(leftColumns, "key_is_null", new IsNull(leftKey.toSymbolReference()), context),
                                addColumn(rightColumns, "key_is_null", new IsNull(rightKey.toSymbolReference()), context)));
                    }
                    else {
                        conditions.add(context.comparison(IDENTICAL, leftKey.toSymbolReference(), rightKey.toSymbolReference()));
                    }
                }
            }
        }
        if (type == FULL && !conditions.build().isEmpty()) {
            throw new UnsupportedSubqueryException("Full join on a correlated column that cannot be hashed with nulls");
        }
        conditions.add(filter);
        return new JoinNode(
                context.nextId(),
                type,
                context.append(left.plan(), leftColumns.buildOrThrow()),
                context.append(right.plan(), rightColumns.buildOrThrow()),
                criteria.build(),
                left.outputs(),
                right.outputs(),
                false,
                joinFilter(combineConjuncts(conditions.build())),
                Optional.empty(),
                Optional.empty(),
                ImmutableMap.of(),
                Optional.empty());
    }

    private static Symbol addColumn(ImmutableMap.Builder<Symbol, Expression> columns, String name, Expression expression, UnnestingContext context)
    {
        Symbol symbol = context.symbolAllocator().newSymbol(name, expression.type());
        columns.put(symbol, expression);
        return symbol;
    }

    static PlanNode crossJoin(PlanNode left, PlanNode right, UnnestingContext context)
    {
        return joinOnFilter(INNER, left, right, TRUE, context);
    }

    static PlanNode joinOnFilter(JoinType type, PlanNode left, PlanNode right, Expression filter, UnnestingContext context)
    {
        return new JoinNode(
                context.nextId(),
                type,
                left,
                right,
                ImmutableList.of(),
                left.getOutputSymbols(),
                right.getOutputSymbols(),
                false,
                joinFilter(filter),
                Optional.empty(),
                Optional.empty(),
                ImmutableMap.of(),
                Optional.empty());
    }

    private static Optional<Expression> joinFilter(Expression condition)
    {
        if (condition.equals(TRUE)) {
            return Optional.empty();
        }
        return Optional.of(condition);
    }

    static SymbolMapper keyMapper(List<Symbol> from, List<Symbol> to)
    {
        ImmutableMap.Builder<Symbol, Symbol> mapping = ImmutableMap.builder();
        for (int i = 0; i < from.size(); i++) {
            mapping.put(from.get(i), to.get(i));
        }
        return symbolMapper(mapping.buildOrThrow());
    }

    static List<Symbol> withoutColumns(Collection<Symbol> symbols, Set<Symbol> excluded)
    {
        return symbols.stream()
                .filter(symbol -> !excluded.contains(symbol))
                .collect(toImmutableList());
    }
}
