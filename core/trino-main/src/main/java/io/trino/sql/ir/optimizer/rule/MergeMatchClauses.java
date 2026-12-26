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
import io.trino.Session;
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.DefaultTraversalVisitor;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.ExpressionRewriter;
import io.trino.sql.ir.ExpressionTreeRewriter;
import io.trino.sql.ir.Lambda;
import io.trino.sql.ir.Let;
import io.trino.sql.ir.Match;
import io.trino.sql.ir.MatchClause;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.optimizer.IrOptimizerRule;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolAllocator;
import io.trino.type.CharVarcharCoercion;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;

import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.sql.ir.IrExpressions.mayFail;
import static io.trino.sql.ir.IrUtils.or;
import static java.util.Objects.requireNonNull;

/// Merge Match clauses that produce the same result. E.g.,
/// - `Match(x, [When(p1, r1), When(p2, r1), When(p3, r2)], d) -> Match(x, [When(Or(p1, p2), r1), When(p3, r2)], d)`
/// - `Match(x, [When(p1, r), When(p2, d)], d) -> Match(x, [When(p1, r)], d)`
/// - `Match(x, [When(p, d)], d) -> d`
///
/// Only adjacent clauses whose predicates cannot fail are merged: merging past a clause with a
/// different result would change which clause wins when both predicates match, and combining
/// fallible predicates into an `OR` would expose them to downstream rewriters (such as OR
/// normalization or common predicate extraction) that do not preserve clause evaluation order.
/// Trailing clauses whose result equals the default are dropped only when their predicates cannot
/// fail; removing the last clause additionally requires the operand to not fail, since it is no
/// longer evaluated. Adjacent clauses with capture-desugared (Bind-wrapped) predicates are left
/// unmerged.
public class MergeMatchClauses
        implements IrOptimizerRule
{
    private final PlannerContext plannerContext;

    public MergeMatchClauses(PlannerContext plannerContext)
    {
        this.plannerContext = requireNonNull(plannerContext, "plannerContext is null");
    }

    @Override
    public Optional<Expression> apply(Expression expression, Session session, SymbolAllocator symbolAllocator, Map<Symbol, Expression> bindings)
    {
        if (!(expression instanceof Match(Expression operand, List<MatchClause> matchClauses, Expression defaultValue))) {
            return Optional.empty();
        }

        CharVarcharCoercion charVarcharCoercion = getCharVarcharCoercion(session);
        boolean changed = false;

        List<MatchClause> clauses = new ArrayList<>(matchClauses);
        while (!clauses.isEmpty()) {
            MatchClause last = clauses.getLast();
            if (!last.result().equals(defaultValue) ||
                    !canDropPredicate(last, charVarcharCoercion)) {
                break;
            }
            if (clauses.size() == 1 && mayFail(plannerContext, charVarcharCoercion, operand)) {
                break;
            }
            clauses.removeLast();
            changed = true;
        }

        if (clauses.isEmpty()) {
            return Optional.of(defaultValue);
        }

        ImmutableList.Builder<MatchClause> merged = ImmutableList.builderWithExpectedSize(clauses.size());
        int index = 0;
        while (index < clauses.size()) {
            MatchClause clause = clauses.get(index);
            int start = index;
            index++;
            if (canMergeClause(clause, charVarcharCoercion)) {
                while (index < clauses.size() &&
                        clauses.get(index).result().equals(clause.result()) &&
                        canMergeClause(clauses.get(index), charVarcharCoercion)) {
                    index++;
                }
            }

            if (index - start == 1) {
                merged.add(clause);
            }
            else {
                merged.add(new MatchClause(mergePredicates(clauses.subList(start, index), symbolAllocator), clause.result()));
                changed = true;
            }
        }

        if (!changed) {
            return Optional.empty();
        }

        return Optional.of(new Match(operand, merged.build(), defaultValue));
    }

    private boolean canDropPredicate(MatchClause clause, CharVarcharCoercion charVarcharCoercion)
    {
        if (clause.bind() != null &&
                clause.bind().values().stream().anyMatch(value -> mayFail(plannerContext, charVarcharCoercion, value))) {
            return false;
        }
        return !mayFail(plannerContext, charVarcharCoercion, clause.lambda().body());
    }

    private boolean canMergeClause(MatchClause clause, CharVarcharCoercion charVarcharCoercion)
    {
        return clause.bind() == null && !mayFail(plannerContext, charVarcharCoercion, clause.lambda().body());
    }

    private static Lambda mergePredicates(List<MatchClause> clauses, SymbolAllocator symbolAllocator)
    {
        Lambda first = clauses.getFirst().lambda();
        Symbol parameter = getOnlyElement(first.arguments());

        boolean needsFreshParameter = false;
        for (MatchClause clause : clauses.subList(1, clauses.size())) {
            Lambda lambda = clause.lambda();
            Symbol clauseParameter = getOnlyElement(lambda.arguments());
            if (!clauseParameter.equals(parameter) && referencesOrBinds(lambda.body(), parameter.name())) {
                needsFreshParameter = true;
                break;
            }
        }

        if (needsFreshParameter) {
            Set<String> usedNames = new HashSet<>();
            for (MatchClause clause : clauses) {
                collectNames(clause.lambda(), usedNames);
            }
            do {
                parameter = symbolAllocator.newSymbol("match", parameter.type());
            }
            while (usedNames.contains(parameter.name()));
        }

        List<Expression> disjuncts = new ArrayList<>(clauses.size());
        for (MatchClause clause : clauses) {
            Lambda lambda = clause.lambda();
            disjuncts.add(replaceParameter(lambda.body(), getOnlyElement(lambda.arguments()), parameter));
        }

        return new Lambda(ImmutableList.of(parameter), or(disjuncts));
    }

    private static boolean referencesOrBinds(Expression expression, String name)
    {
        AtomicBoolean found = new AtomicBoolean(false);
        new DefaultTraversalVisitor<Void>()
        {
            @Override
            protected Void visitReference(Reference node, Void context)
            {
                if (node.name().equals(name)) {
                    found.set(true);
                }
                return null;
            }

            @Override
            protected Void visitLambda(Lambda node, Void context)
            {
                if (node.arguments().stream().anyMatch(argument -> argument.name().equals(name))) {
                    found.set(true);
                }
                return super.visitLambda(node, context);
            }

            @Override
            protected Void visitLet(Let node, Void context)
            {
                if (node.name().name().equals(name)) {
                    found.set(true);
                }
                return super.visitLet(node, context);
            }
        }.process(expression, null);
        return found.get();
    }

    private static void collectNames(Expression expression, Set<String> names)
    {
        new DefaultTraversalVisitor<Void>()
        {
            @Override
            protected Void visitReference(Reference node, Void context)
            {
                names.add(node.name());
                return null;
            }

            @Override
            protected Void visitLambda(Lambda node, Void context)
            {
                for (Symbol argument : node.arguments()) {
                    names.add(argument.name());
                }
                return super.visitLambda(node, context);
            }

            @Override
            protected Void visitLet(Let node, Void context)
            {
                names.add(node.name().name());
                return super.visitLet(node, context);
            }
        }.process(expression, null);
    }

    private static Expression replaceParameter(Expression body, Symbol from, Symbol to)
    {
        if (from.equals(to)) {
            return body;
        }

        return ExpressionTreeRewriter.rewriteWith(new ExpressionRewriter<>()
        {
            @Override
            public Expression rewriteReference(Reference node, Void context, ExpressionTreeRewriter<Void> treeRewriter)
            {
                if (node.name().equals(from.name())) {
                    return to.toSymbolReference();
                }
                return node;
            }

            @Override
            public Expression rewriteLambda(Lambda node, Void context, ExpressionTreeRewriter<Void> treeRewriter)
            {
                if (node.arguments().stream().anyMatch(argument -> argument.name().equals(from.name()))) {
                    return node;
                }
                return null;
            }

            @Override
            public Expression rewriteLet(Let node, Void context, ExpressionTreeRewriter<Void> treeRewriter)
            {
                Expression value = treeRewriter.rewrite(node.value(), context);
                Expression rewrittenBody = node.name().name().equals(from.name())
                        ? node.body()
                        : treeRewriter.rewrite(node.body(), context);
                if (value == node.value() && rewrittenBody == node.body()) {
                    return node;
                }
                return new Let(node.name(), value, rewrittenBody);
            }
        }, body);
    }
}
