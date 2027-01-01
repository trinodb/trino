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
package io.trino.sql.planner.rewrite;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMultimap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Sets;
import io.trino.metadata.Metadata;
import io.trino.metadata.ResolvedFunction;
import io.trino.spi.type.Type;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.ComparisonOperator;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.ExpressionRewriter;
import io.trino.sql.ir.ExpressionTreeRewriter;
import io.trino.sql.ir.In;
import io.trino.sql.ir.IrExpressions;
import io.trino.sql.ir.IrExpressions.Comparison;
import io.trino.sql.ir.Logical;
import io.trino.sql.planner.DeterminismEvaluator;
import io.trino.type.CharVarcharCoercion;

import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.spi.type.TypeUtils.containsTypeWithNaN;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN_OR_EQUAL;
import static io.trino.sql.ir.IrExpressions.comparison;
import static io.trino.sql.ir.IrExpressions.matchComparison;
import static io.trino.sql.ir.IrUtils.and;
import static io.trino.sql.ir.IrUtils.combinePredicates;
import static io.trino.sql.ir.IrUtils.extractPredicates;
import static io.trino.sql.ir.IrUtils.or;
import static io.trino.sql.ir.Logical.Operator.AND;
import static io.trino.sql.planner.DeterminismEvaluator.isDeterministic;
import static io.trino.type.BooleanOperators.NOT_FUNCTION_NAME;
import static java.util.stream.Collectors.toList;

/**
 * Brings the logical operators of a predicate into the form that the rest of the optimizer expects.
 */
public final class PredicateNormalization
{
    private PredicateNormalization() {}

    public static Expression pushDownNegations(Metadata metadata, CharVarcharCoercion charVarcharCoercion, Expression expression)
    {
        return ExpressionTreeRewriter.rewriteWith(new NegationVisitor(metadata, charVarcharCoercion), expression);
    }

    private static class NegationVisitor
            extends ExpressionRewriter<Void>
    {
        private final Metadata metadata;
        private final CharVarcharCoercion charVarcharCoercion;

        NegationVisitor(Metadata metadata, CharVarcharCoercion charVarcharCoercion)
        {
            this.metadata = metadata;
            this.charVarcharCoercion = charVarcharCoercion;
        }

        @Override
        public Expression rewriteCall(Call node, Void context, ExpressionTreeRewriter<Void> treeRewriter)
        {
            if (node.function().name().equals(builtinFunctionName(NOT_FUNCTION_NAME))) {
                ResolvedFunction function = node.function();
                Expression argument = node.arguments().getFirst();

                if (matchComparison(argument) instanceof IrExpressions.Comparison comparison && !(comparison instanceof IrExpressions.Comparison.Identical)) {
                    ComparisonOperator operator = comparison.operator();
                    Expression left = comparison.left();
                    Expression right = comparison.right();
                    Type leftType = left.type();
                    Type rightType = right.type();
                    if ((containsTypeWithNaN(leftType) || containsTypeWithNaN(rightType)) && (
                            operator == LESS_THAN_OR_EQUAL ||
                                    operator == LESS_THAN)) {
                        return new Call(function, ImmutableList.of(comparison(metadata, charVarcharCoercion, operator, treeRewriter.rewrite(left, context), treeRewriter.rewrite(right, context))));
                    }
                    return comparison(metadata, charVarcharCoercion, operator.negate(), treeRewriter.rewrite(left, context), treeRewriter.rewrite(right, context));
                }

                if (argument instanceof Logical child) {
                    List<Expression> predicates = extractPredicates(child);
                    List<Expression> negatedPredicates = predicates.stream().map(predicate -> treeRewriter.rewrite((Expression) new Call(function, ImmutableList.of(predicate)), context)).collect(toImmutableList());
                    return combinePredicates(child.operator().flip(), negatedPredicates);
                }
                if (argument instanceof Call child && child.function().name().equals(builtinFunctionName(NOT_FUNCTION_NAME))) {
                    return treeRewriter.rewrite(child.arguments().getFirst(), context);
                }

                return new Call(function, ImmutableList.of(treeRewriter.rewrite(argument, context)));
            }

            return node;
        }
    }

    public static Expression normalizeOrExpression(Expression expression)
    {
        return ExpressionTreeRewriter.rewriteWith(new OrVisitor(), expression);
    }

    private static class OrVisitor
            extends ExpressionRewriter<Void>
    {
        @Override
        public Expression rewriteLogical(Logical node, Void context, ExpressionTreeRewriter<Void> treeRewriter)
        {
            List<Expression> terms = node.terms().stream()
                    .map(expression -> treeRewriter.rewrite(expression, context))
                    .collect(toImmutableList());

            if (node.operator() == AND) {
                return and(terms);
            }

            ImmutableList.Builder<In> inPredicateBuilder = ImmutableList.builder();
            ImmutableSet.Builder<Expression> expressionToSkipBuilder = ImmutableSet.builder();
            ImmutableList.Builder<Expression> othersExpressionBuilder = ImmutableList.builder();
            groupDeterministicComparisonAndInPredicate(terms).forEach((expression, values) -> {
                if (values.size() > 1) {
                    inPredicateBuilder.add(new In(expression, mergeDeterministicToInListExpression(values)));
                    expressionToSkipBuilder.add(expression);
                }
            });

            Set<Expression> expressionToSkip = expressionToSkipBuilder.build();
            for (Expression expression : terms) {
                if (!isDeterministic(expression)) {
                    othersExpressionBuilder.add(expression);
                }
                else if (matchComparison(expression) instanceof Comparison.Equal(Expression left, _)) {
                    if (!expressionToSkip.contains(left)) {
                        othersExpressionBuilder.add(expression);
                    }
                }
                else if (expression instanceof In in) {
                    if (!expressionToSkip.contains(in.value())) {
                        othersExpressionBuilder.add(expression);
                    }
                }
                else {
                    othersExpressionBuilder.add(expression);
                }
            }

            return or(ImmutableList.<Expression>builder()
                    .addAll(othersExpressionBuilder.build())
                    .addAll(inPredicateBuilder.build())
                    .build());
        }

        private List<Expression> mergeDeterministicToInListExpression(Collection<Expression> expressions)
        {
            LinkedHashSet<Expression> expressionValues = new LinkedHashSet<>();
            for (Expression expression : expressions) {
                if (matchComparison(expression) instanceof Comparison.Equal(_, Expression right)) {
                    expressionValues.add(right);
                }
                else if (expression instanceof In in) {
                    expressionValues.addAll(in.valueList());
                }
                else {
                    throw new IllegalStateException("Unexpected expression: " + expression);
                }
            }

            return ImmutableList.copyOf(expressionValues);
        }

        private Map<Expression, Collection<Expression>> groupDeterministicComparisonAndInPredicate(List<Expression> terms)
        {
            ImmutableMultimap.Builder<Expression, Expression> expressionBuilder = ImmutableMultimap.builder();
            for (Expression expression : terms) {
                if (!isDeterministic(expression)) {
                    continue;
                }
                if (matchComparison(expression) instanceof Comparison.Equal(Expression left, _)) {
                    expressionBuilder.put(left, expression);
                }
                else if (expression instanceof In in) {
                    expressionBuilder.put(in.value(), in);
                }
            }

            return expressionBuilder.build().asMap();
        }
    }

    /**
     * Moves the predicates that all terms share out of the terms: {@code (A & B) | (A & C)} becomes {@code A & (B | C)}.
     */
    public static Expression extractCommonPredicates(Expression expression)
    {
        return ExpressionTreeRewriter.rewriteWith(new CommonPredicateVisitor(), expression);
    }

    /**
     * Applies the boolean distributive property.
     * <p>
     * For example:
     * {@code ( A & B ) | ( C & D ) => ( A | C ) & ( A | D ) & ( B | C ) & ( B | D)}
     * <p>
     * Returns the original expression if the expression is non-deterministic or if the distribution will
     * expand the expression by too much.
     */
    public static Expression distributeIfPossible(Logical expression)
    {
        if (!isDeterministic(expression)) {
            // Do not distribute boolean expressions if there are any non-deterministic elements
            // TODO: This can be optimized further if non-deterministic elements are not repeated
            return expression;
        }
        List<Set<Expression>> subPredicates = getSubPredicates(expression).stream()
                .map(ImmutableSet::copyOf)
                .collect(toList());

        int originalBaseExpressions = subPredicates.stream()
                .mapToInt(Set::size)
                .sum();

        int newBaseExpressions;
        try {
            newBaseExpressions = Math.multiplyExact(subPredicates.stream()
                    .mapToInt(Set::size)
                    .reduce(Math::multiplyExact)
                    .orElseThrow(), subPredicates.size());
        }
        catch (ArithmeticException e) {
            // Integer overflow from multiplication means there are too many expressions
            return expression;
        }

        if (newBaseExpressions > originalBaseExpressions * 2) {
            // Do not distribute boolean expressions if it would create 2x more base expressions
            // (e.g. A, B, C, D from the above example). This is just an arbitrary heuristic to
            // avoid cross product expression explosion.
            return expression;
        }

        Set<List<Expression>> crossProduct = Sets.cartesianProduct(subPredicates);

        return combinePredicates(
                expression.operator().flip(),
                crossProduct.stream()
                        .map(expressions -> combinePredicates(expression.operator(), expressions))
                        .collect(toImmutableList()));
    }

    private static List<List<Expression>> getSubPredicates(Logical expression)
    {
        return extractPredicates(expression.operator(), expression).stream()
                .map(predicate -> predicate instanceof Logical logical ?
                        extractPredicates(logical) : ImmutableList.of(predicate))
                .collect(toImmutableList());
    }

    /**
     * Moves the common predicates out of each term, but not out of the terms together
     */
    private static Expression simplifyTerms(Logical expression)
    {
        return combinePredicates(
                expression.operator(),
                extractPredicates(expression.operator(), expression).stream()
                        .map(PredicateNormalization::extractCommonPredicates)
                        .collect(toImmutableList()));
    }

    private static class CommonPredicateVisitor
            extends ExpressionRewriter<Void>
    {
        @Override
        public Expression rewriteLogical(Logical node, Void context, ExpressionTreeRewriter<Void> treeRewriter)
        {
            Expression expression = simplifyTerms(node);
            if (!(expression instanceof Logical logical)) {
                return expression;
            }

            return extractCommonPredicatesOfTerms(logical);
        }
    }

    private static Expression extractCommonPredicatesOfTerms(Logical node)
    {
        List<List<Expression>> subPredicates = getSubPredicates(node);

        Set<Expression> mutableCommonPredicates = new LinkedHashSet<>();
        if (!subPredicates.isEmpty()) {
            mutableCommonPredicates.addAll(filterDeterministicPredicates(subPredicates.getFirst()));
            for (int index = 1; index < subPredicates.size() && !mutableCommonPredicates.isEmpty(); index++) {
                mutableCommonPredicates.retainAll(filterDeterministicPredicates(subPredicates.get(index)));
            }
        }
        Set<Expression> commonPredicates = ImmutableSet.copyOf(mutableCommonPredicates);

        List<List<Expression>> uncorrelatedSubPredicates = subPredicates.stream()
                .map(predicateList -> removeAll(predicateList, commonPredicates))
                .collect(toImmutableList());

        Logical.Operator flippedOperator = node.operator().flip();

        List<Expression> uncorrelatedPredicates = uncorrelatedSubPredicates.stream()
                .map(predicate -> combinePredicates(flippedOperator, predicate))
                .collect(toImmutableList());
        Expression combinedUncorrelatedPredicates = combinePredicates(node.operator(), uncorrelatedPredicates);

        return combinePredicates(flippedOperator, ImmutableList.<Expression>builder()
                .addAll(commonPredicates)
                .add(combinedUncorrelatedPredicates)
                .build());
    }

    private static Set<Expression> filterDeterministicPredicates(List<Expression> predicates)
    {
        return predicates.stream()
                .filter(DeterminismEvaluator::isDeterministic)
                .collect(toImmutableSet());
    }

    private static <T> List<T> removeAll(Collection<T> collection, Collection<T> elementsToRemove)
    {
        return collection.stream()
                .filter(element -> !elementsToRemove.contains(element))
                .collect(toImmutableList());
    }
}
