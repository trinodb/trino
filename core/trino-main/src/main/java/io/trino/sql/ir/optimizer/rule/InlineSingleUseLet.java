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

import io.trino.Session;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Lambda;
import io.trino.sql.ir.Let;
import io.trino.sql.ir.Match;
import io.trino.sql.ir.MatchClause;
import io.trino.sql.ir.optimizer.IrOptimizerRule;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolAllocator;
import io.trino.sql.planner.SymbolsExtractor;

import java.util.Map;
import java.util.Optional;

import static io.trino.sql.planner.ExpressionSymbolInliner.inlineSymbols;

/// Inline a [Let] whose bound symbol is referenced once in the body outside any [Lambda],
/// substituting the value for the reference. When a binding ends up used only once (e.g. after
/// branch or filter simplification), inlining removes the indirection without duplicating evaluation.
public class InlineSingleUseLet
        implements IrOptimizerRule
{
    @Override
    public Optional<Expression> apply(Expression expression, Session session, SymbolAllocator symbolAllocator, Map<Symbol, Expression> bindings)
    {
        if (expression instanceof Let(Symbol name, Expression value, Expression body) &&
                SymbolsExtractor.extractAll(body).stream().filter(name::equals).count() == 1 &&
                !referencedInLambda(body, name)) {
            return Optional.of(inlineSymbols(symbol -> symbol.equals(name) ? value : symbol.toSymbolReference(), body));
        }
        return Optional.empty();
    }

    private static boolean referencedInLambda(Expression expression, Symbol target)
    {
        if (expression instanceof Lambda) {
            return SymbolsExtractor.extractAll(expression).contains(target);
        }
        if (expression instanceof Let let) {
            return referencedInLambda(let.value(), target) ||
                    (!let.name().equals(target) && referencedInLambda(let.body(), target));
        }
        if (expression instanceof Match match) {
            if (referencedInLambda(match.operand(), target) || referencedInLambda(match.defaultValue(), target)) {
                return true;
            }
            for (MatchClause clause : match.clauses()) {
                // MatchCodeGenerator substitutes Bind captures at every use in the clause body,
                // so treat the entire clause predicate (Lambda or Bind) as a lambda position.
                if (SymbolsExtractor.extractAll(clause.predicate()).contains(target) || referencedInLambda(clause.result(), target)) {
                    return true;
                }
            }
            return false;
        }
        for (Expression child : expression.children()) {
            if (referencedInLambda(child, target)) {
                return true;
            }
        }
        return false;
    }
}
