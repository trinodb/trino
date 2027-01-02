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
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.ExpressionRewriter;
import io.trino.sql.ir.ExpressionTreeRewriter;
import io.trino.sql.ir.FieldReference;
import io.trino.sql.ir.IrExpressions.Comparison;
import io.trino.sql.ir.Logical;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.optimizer.IrOptimizerRule;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolAllocator;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.sql.DynamicFilters.isDynamicFilter;
import static io.trino.sql.ir.IrExpressions.matchComparison;
import static io.trino.sql.ir.IrExpressions.mayFail;
import static io.trino.sql.ir.IrUtils.combineConjuncts;
import static io.trino.sql.ir.IrUtils.extractConjuncts;
import static io.trino.sql.ir.Logical.Operator.AND;
import static io.trino.sql.planner.DeterminismEvaluator.isDeterministic;
import static java.util.Objects.requireNonNull;

/// Substitutes column equalities against constants into sibling AND conjuncts so deterministic
/// expressions can be evaluated. For example, {@code s = '' AND length(s) >= 3} becomes
/// {@code s = '' AND length('') >= 3}, which later folds to {@code false}.
public class PropagateConstantEqualityInConjuncts
        implements IrOptimizerRule
{
    private final PlannerContext context;

    public PropagateConstantEqualityInConjuncts(PlannerContext context)
    {
        this.context = requireNonNull(context, "context is null");
    }

    @Override
    public Optional<Expression> apply(Expression expression, Session session, SymbolAllocator symbolAllocator, Map<Symbol, Expression> bindings)
    {
        if (!(expression instanceof Logical(Logical.Operator operator, List<Expression> _) && operator == AND)) {
            return Optional.empty();
        }

        List<Expression> conjuncts = extractConjuncts(expression);
        Map<Expression, Constant> constantBindings = extractConstantBindings(conjuncts);
        if (constantBindings.isEmpty()) {
            return Optional.empty();
        }

        boolean changed = false;
        List<Expression> rewrittenConjuncts = new ArrayList<>(conjuncts.size());
        for (Expression conjunct : conjuncts) {
            if (isConstantEqualityBinding(conjunct) || !shouldSubstituteIntoConjunct(conjunct) || !isDeterministic(conjunct) || mayFail(context, getCharVarcharCoercion(session), conjunct)) {
                rewrittenConjuncts.add(conjunct);
                continue;
            }

            Expression rewritten = substituteBindings(conjunct, constantBindings);
            if (!rewritten.equals(conjunct)) {
                changed = true;
                rewrittenConjuncts.add(rewritten);
            }
            else {
                rewrittenConjuncts.add(conjunct);
            }
        }

        if (!changed) {
            return Optional.empty();
        }

        return Optional.of(combineConjuncts(rewrittenConjuncts));
    }

    private static Map<Expression, Constant> extractConstantBindings(List<Expression> conjuncts)
    {
        Map<Expression, Constant> bindings = new LinkedHashMap<>();
        for (Expression conjunct : conjuncts) {
            extractConstantBinding(conjunct).ifPresent(binding -> {
                Constant existing = bindings.get(binding.key());
                if (existing == null) {
                    bindings.put(binding.key(), binding.value());
                }
                else if (!existing.equals(binding.value())) {
                    bindings.remove(binding.key());
                }
            });
        }
        return bindings;
    }

    private static Optional<ConstantBinding> extractConstantBinding(Expression conjunct)
    {
        if (matchComparison(conjunct) instanceof Comparison.Equal(Expression left, Expression right)) {
            if (right instanceof Constant constant && isBindableExpression(left) && constant.value() != null) {
                return Optional.of(new ConstantBinding(left, constant));
            }
            if (left instanceof Constant constant && isBindableExpression(right) && constant.value() != null) {
                return Optional.of(new ConstantBinding(right, constant));
            }
        }
        return Optional.empty();
    }

    private static boolean shouldSubstituteIntoConjunct(Expression conjunct)
    {
        if (isDynamicFilter(conjunct)) {
            return false;
        }

        if (!(matchComparison(conjunct) instanceof Comparison comparison)) {
            return true;
        }

        Expression left = comparison.left();
        Expression right = comparison.right();
        if (comparison instanceof Comparison.Equal) {
            if (isBindableExpression(left) && isBindableExpression(right)) {
                return false;
            }
            if (left instanceof Constant || right instanceof Constant) {
                return false;
            }
        }

        return !isBindableExpression(left) && !isBindableExpression(right);
    }

    private static boolean isConstantEqualityBinding(Expression conjunct)
    {
        return extractConstantBinding(conjunct).isPresent();
    }

    private static boolean isBindableExpression(Expression expression)
    {
        return expression instanceof Reference || expression instanceof FieldReference;
    }

    private static Expression substituteBindings(Expression expression, Map<Expression, Constant> bindings)
    {
        ExpressionTreeRewriter<Void> rewriter = new ExpressionTreeRewriter<>(
                new ExpressionRewriter<>()
                {
                    @Override
                    public Expression rewriteReference(Reference reference, Void context, ExpressionTreeRewriter<Void> treeRewriter)
                    {
                        Constant constant = bindings.get(reference);
                        return constant == null ? reference : constant;
                    }

                    @Override
                    public Expression rewriteSubscript(FieldReference reference, Void context, ExpressionTreeRewriter<Void> treeRewriter)
                    {
                        FieldReference rewritten = (FieldReference) treeRewriter.defaultRewrite(reference, context);
                        Constant constant = bindings.get(rewritten);
                        return constant == null ? rewritten : constant;
                    }
                });

        return rewriter.rewrite(expression, null);
    }

    private record ConstantBinding(Expression key, Constant value) {}
}
