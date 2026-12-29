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
package io.trino.sql.planner.iterative.rule;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Sets;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.ExpressionRewriter;
import io.trino.sql.ir.ExpressionSet;
import io.trino.sql.ir.ExpressionTreeRewriter;
import io.trino.sql.ir.Logical;
import io.trino.sql.planner.DeterminismEvaluator;

import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.sql.ir.IrUtils.combinePredicates;
import static io.trino.sql.ir.IrUtils.extractPredicates;
import static io.trino.sql.ir.Logical.Operator.AND;
import static io.trino.sql.ir.Logical.Operator.OR;
import static java.util.stream.Collectors.toList;

public final class ExtractCommonPredicatesExpressionRewriter
{
    // Below this threshold, linear scan avoids allocating and hashing a per-branch HashSet.
    private static final int LINEAR_INTERSECTION_THRESHOLD = 4;

    public static Expression extractCommonPredicates(Expression expression)
    {
        return ExpressionTreeRewriter.rewriteWith(new Visitor(), expression, NodeContext.ROOT_NODE);
    }

    private ExtractCommonPredicatesExpressionRewriter() {}

    private static class Visitor
            extends ExpressionRewriter<NodeContext>
    {
        private final DeterminismEvaluator determinismEvaluator = DeterminismEvaluator.caching();

        @Override
        protected Expression rewriteExpression(Expression node, NodeContext context, ExpressionTreeRewriter<NodeContext> treeRewriter)
        {
            if (context.isRootNode()) {
                return treeRewriter.rewrite(node, NodeContext.NOT_ROOT_NODE);
            }

            return null;
        }

        @Override
        public Expression rewriteLogical(Logical node, NodeContext context, ExpressionTreeRewriter<NodeContext> treeRewriter)
        {
            List<Expression> extracted = extractPredicates(node);
            ImmutableList.Builder<Expression> rewrittenBuilder = null;
            for (int i = 0; i < extracted.size(); i++) {
                Expression subExpression = extracted.get(i);
                Expression rewritten = treeRewriter.rewrite(subExpression, NodeContext.NOT_ROOT_NODE);
                if (rewritten != subExpression) {
                    if (rewrittenBuilder == null) {
                        rewrittenBuilder = ImmutableList.builderWithExpectedSize(extracted.size());
                        for (int j = 0; j < i; j++) {
                            rewrittenBuilder.add(extracted.get(j));
                        }
                    }
                    rewrittenBuilder.add(rewritten);
                }
                else if (rewrittenBuilder != null) {
                    rewrittenBuilder.add(subExpression);
                }
            }
            List<Expression> rewrittenTerms = rewrittenBuilder != null ? rewrittenBuilder.build() : extracted;
            Expression expression = combinePredicates(node.operator(), rewrittenTerms, determinismEvaluator::evaluate);
            // Keep the original instance when nothing changed so ExpressionTreeRewriter sees no change.
            if (expression instanceof Logical combined
                    && combined.operator() == node.operator()
                    && sameElementsByIdentity(node.terms(), combined.terms())) {
                expression = node;
            }

            if (!(expression instanceof Logical logical)) {
                return expression;
            }

            Expression simplified = extractCommonPredicates(logical);

            // Prefer AND LogicalBinaryExpression at the root if possible
            if (context.isRootNode() && simplified instanceof Logical value && value.operator() == OR) {
                Expression distributed = distributeIfPossible(value);
                if (logical.operator() == AND && distributed instanceof Logical result && result.operator() == AND) {
                    // Factoring a root AND only to distribute it back into an AND is ineffective
                    // and may reorder predicates.
                    return logical;
                }
                return distributed;
            }

            return simplified;
        }

        private Expression extractCommonPredicates(Logical node)
        {
            List<List<Expression>> subPredicates = getSubPredicates(node);
            Set<Expression> commonPredicates = findCommonDeterministicPredicates(subPredicates);
            if (commonPredicates.isEmpty()) {
                return node;
            }

            List<List<Expression>> uncorrelatedSubPredicates = subPredicates.stream()
                    .map(predicateList -> removeAll(predicateList, commonPredicates))
                    .collect(toImmutableList());

            Logical.Operator flippedOperator = node.operator().flip();

            List<Expression> uncorrelatedPredicates = uncorrelatedSubPredicates.stream()
                    .map(predicate -> combinePredicates(flippedOperator, predicate, determinismEvaluator::evaluate))
                    .collect(toImmutableList());
            Expression combinedUncorrelatedPredicates = combinePredicates(node.operator(), uncorrelatedPredicates, determinismEvaluator::evaluate);

            return combinePredicates(
                    flippedOperator,
                    ImmutableList.<Expression>builder()
                            .addAll(commonPredicates)
                            .add(combinedUncorrelatedPredicates)
                            .build(),
                    determinismEvaluator::evaluate);
        }

        private Set<Expression> findCommonDeterministicPredicates(List<List<Expression>> subPredicates)
        {
            if (subPredicates.isEmpty()) {
                return ImmutableSet.of();
            }

            int minIndex = 0;
            int minSize = subPredicates.getFirst().size();
            for (int i = 1; i < subPredicates.size(); i++) {
                int size = subPredicates.get(i).size();
                if (size < minSize) {
                    minSize = size;
                    minIndex = i;
                }
            }

            if (minSize == 0) {
                return ImmutableSet.of();
            }

            if (minSize == 1) {
                Expression candidate = subPredicates.get(minIndex).getFirst();
                for (int i = 0; i < subPredicates.size(); i++) {
                    if (i != minIndex && !subPredicates.get(i).contains(candidate)) {
                        return ImmutableSet.of();
                    }
                }
                return determinismEvaluator.evaluate(candidate) ? ImmutableSet.of(candidate) : ImmutableSet.of();
            }

            ExpressionSet candidates = ExpressionSet.ordered(subPredicates.get(minIndex));

            for (int i = 0; i < subPredicates.size() && !candidates.isEmpty(); i++) {
                if (i == minIndex) {
                    continue;
                }
                List<Expression> branch = subPredicates.get(i);
                if (candidates.size() <= LINEAR_INTERSECTION_THRESHOLD) {
                    candidates.removeIf(candidate -> !branch.contains(candidate));
                }
                else {
                    Set<Expression> branchSet = new HashSet<>();
                    for (Expression predicate : branch) {
                        if (candidates.containsClass(predicate)) {
                            branchSet.add(predicate);
                        }
                    }
                    candidates.retainAll(branchSet);
                }
            }

            if (candidates.isEmpty()) {
                return ImmutableSet.of();
            }

            candidates.removeIf(predicate -> !determinismEvaluator.evaluate(predicate));
            if (candidates.isEmpty()) {
                return ImmutableSet.of();
            }

            if (minIndex == 0) {
                return candidates.toImmutableSet();
            }

            ImmutableSet.Builder<Expression> ordered = ImmutableSet.builderWithExpectedSize(candidates.size());
            for (Expression predicate : subPredicates.getFirst()) {
                if (candidates.contains(predicate)) {
                    ordered.add(predicate);
                }
            }
            return ordered.build();
        }

        private static List<List<Expression>> getSubPredicates(Logical expression)
        {
            List<Expression> terms = extractPredicates(expression);
            ImmutableList.Builder<List<Expression>> result = ImmutableList.builderWithExpectedSize(terms.size());
            for (Expression predicate : terms) {
                if (predicate instanceof Logical logical) {
                    result.add(extractPredicates(logical));
                }
                else {
                    result.add(ImmutableList.of(predicate));
                }
            }
            return result.build();
        }

        private static boolean sameElementsByIdentity(List<Expression> left, List<Expression> right)
        {
            if (left.size() != right.size()) {
                return false;
            }
            for (int i = 0; i < left.size(); i++) {
                if (left.get(i) != right.get(i)) {
                    return false;
                }
            }
            return true;
        }

        /**
         * Applies the boolean distributive property.
         * <p>
         * For example:
         * ( A & B ) | ( C & D ) => ( A | C ) & ( A | D ) & ( B | C ) & ( B | D)
         * <p>
         * Returns the original expression if the expression is non-deterministic or if the distribution will
         * expand the expression by too much.
         */
        private Expression distributeIfPossible(Logical expression)
        {
            if (!determinismEvaluator.evaluate(expression)) {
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
                            .map(expressions -> combinePredicates(expression.operator(), expressions, determinismEvaluator::evaluate))
                            .collect(toImmutableList()),
                    determinismEvaluator::evaluate);
        }

        private static <T> List<T> removeAll(Collection<T> collection, Collection<T> elementsToRemove)
        {
            return collection.stream()
                    .filter(element -> !elementsToRemove.contains(element))
                    .collect(toImmutableList());
        }
    }

    private enum NodeContext
    {
        ROOT_NODE,
        NOT_ROOT_NODE;

        boolean isRootNode()
        {
            return this == ROOT_NODE;
        }
    }
}
