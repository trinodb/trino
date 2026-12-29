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
package io.trino.sql.ir.optimizer.rule;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import io.trino.Session;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Match;
import io.trino.sql.ir.MatchClause;
import io.trino.sql.ir.optimizer.IrOptimizerRule;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolAllocator;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static io.trino.sql.planner.DeterminismEvaluator.isDeterministic;

/// Flatten a Match nested in the default of another Match on the same operand. E.g.,
/// - `Match(x, [When(=a, r1)], Match(x, [When(=b, r2)], d)) -> Match(x, [When(=a, r1), When(=b, r2)], d)`
///
/// The inner Match is reached exactly when no outer clause matches, so appending its clauses
/// preserves both the result and which predicates get evaluated. The flattened Match evaluates
/// the operand once rather than twice, so the operand must be deterministic.
public class FlattenMatch
        implements IrOptimizerRule
{
    @Override
    public Set<Class<? extends Expression>> expressionTypes()
    {
        return ImmutableSet.of(Match.class);
    }

    @Override
    public Optional<Expression> apply(Expression expression, Session session, SymbolAllocator symbolAllocator, Map<Symbol, Expression> bindings)
    {
        if (!(expression instanceof Match(Expression operand, _, Match nestedDefault))
                || !nestedDefault.operand().equals(operand)
                || !isDeterministic(operand)) {
            return Optional.empty();
        }

        ImmutableList.Builder<MatchClause> clauses = ImmutableList.builder();
        Expression current = expression;
        while (current instanceof Match(Expression currentOperand, List<MatchClause> currentClauses, Expression defaultValue) && currentOperand.equals(operand)) {
            clauses.addAll(currentClauses);
            current = defaultValue;
        }

        return Optional.of(new Match(operand, clauses.build(), current));
    }
}
