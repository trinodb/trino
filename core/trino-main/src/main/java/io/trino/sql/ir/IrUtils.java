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
package io.trino.sql.ir;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.Iterables;
import com.google.common.graph.SuccessorsFunction;
import com.google.common.graph.Traverser;
import io.trino.spi.type.Type;
import io.trino.sql.planner.DeterminismEvaluator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolsExtractor;
import jakarta.annotation.Nullable;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Deque;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.stream.Stream;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Predicates.not;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Streams.stream;
import static io.trino.sql.ir.Booleans.FALSE;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.ir.Cast.Kind.REINTERPRET;
import static io.trino.sql.planner.DeterminismEvaluator.isDeterministic;
import static java.util.Objects.requireNonNull;
import static java.util.stream.Collectors.toList;

public final class IrUtils
{
    private IrUtils() {}

    static void validateType(Type expected, Expression expression)
    {
        checkArgument(expected.equals(expression.type()), "Expected '%s' type but found '%s' for expression: %s", expected, expression.type(), expression);
    }

    public static List<Expression> extractConjuncts(Expression expression)
    {
        return extractPredicates(Logical.Operator.AND, expression);
    }

    public static List<Expression> extractDisjuncts(Expression expression)
    {
        return extractPredicates(Logical.Operator.OR, expression);
    }

    /// Returns {@code expression.terms()} itself when {@code expression} has no nested child
    /// with the same operator; callers such as {@code FlattenLogical} rely on reference equality
    /// to detect no-ops.
    public static List<Expression> extractPredicates(Logical expression)
    {
        return extractPredicates(expression.operator(), expression);
    }

    /// Returns {@code logical.terms()} itself when {@code expression} is already flat for
    /// {@code operator}; callers such as {@code FlattenLogical} rely on reference equality to
    /// detect no-ops.
    public static List<Expression> extractPredicates(Logical.Operator operator, Expression expression)
    {
        if (!(expression instanceof Logical logical && logical.operator() == operator)) {
            return ImmutableList.of(expression);
        }

        if (!hasSameOperatorChild(logical)) {
            return logical.terms();
        }

        Deque<Expression> stack = new ArrayDeque<>();
        List<Expression> terms = logical.terms();
        for (int i = terms.size() - 1; i >= 0; i--) {
            stack.push(terms.get(i));
        }

        ImmutableList.Builder<Expression> resultBuilder = ImmutableList.builder();
        while (!stack.isEmpty()) {
            Expression current = stack.pop();
            if (current instanceof Logical nested && nested.operator() == operator) {
                List<Expression> nestedTerms = nested.terms();
                for (int i = nestedTerms.size() - 1; i >= 0; i--) {
                    stack.push(nestedTerms.get(i));
                }
            }
            else {
                resultBuilder.add(current);
            }
        }
        return resultBuilder.build();
    }

    private static boolean hasSameOperatorChild(Logical logical)
    {
        for (Expression term : logical.terms()) {
            if (term instanceof Logical child && child.operator() == logical.operator()) {
                return true;
            }
        }
        return false;
    }

    public static Expression and(Expression... expressions)
    {
        return and(Arrays.asList(expressions));
    }

    public static Expression and(Collection<Expression> expressions)
    {
        return logicalExpression(Logical.Operator.AND, expressions);
    }

    public static Expression or(Expression... expressions)
    {
        return or(Arrays.asList(expressions));
    }

    public static Expression or(Collection<Expression> expressions)
    {
        return logicalExpression(Logical.Operator.OR, expressions);
    }

    public static Expression logicalExpression(Logical.Operator operator, Collection<Expression> expressions)
    {
        requireNonNull(operator, "operator is null");
        requireNonNull(expressions, "expressions is null");

        if (expressions.isEmpty()) {
            return switch (operator) {
                case AND -> TRUE;
                case OR -> FALSE;
            };
        }

        if (expressions.size() == 1) {
            return Iterables.getOnlyElement(expressions);
        }

        return new Logical(operator, ImmutableList.copyOf(expressions));
    }

    public static Expression combinePredicates(Logical.Operator operator, Collection<Expression> expressions)
    {
        if (operator == Logical.Operator.AND) {
            return combineConjuncts(expressions);
        }

        return combineDisjuncts(expressions);
    }

    public static Expression combineConjuncts(Expression... expressions)
    {
        return combineConjuncts(Arrays.asList(expressions));
    }

    public static Expression combineConjuncts(Collection<Expression> expressions)
    {
        return combineConjuncts(expressions, true);
    }

    public static Expression combineConjunctsWithDuplicates(Collection<Expression> expressions)
    {
        return combineConjuncts(expressions, false);
    }

    private static Expression combineConjuncts(Collection<Expression> expressions, boolean deduplicate)
    {
        requireNonNull(expressions, "expressions is null");

        List<Expression> conjuncts = expressions.stream()
                .flatMap(e -> extractConjuncts(e).stream())
                .filter(e -> !e.equals(TRUE))
                .collect(toList());

        if (deduplicate) {
            conjuncts = removeDuplicates(conjuncts);
        }

        if (conjuncts.contains(FALSE)) {
            return FALSE;
        }

        return and(conjuncts);
    }

    public static Expression combineDisjuncts(Expression... expressions)
    {
        return combineDisjuncts(Arrays.asList(expressions));
    }

    public static Expression combineDisjuncts(Collection<Expression> expressions)
    {
        return combineDisjunctsWithDefault(expressions, FALSE);
    }

    public static Expression combineDisjunctsWithDefault(Collection<Expression> expressions, Expression emptyDefault)
    {
        requireNonNull(expressions, "expressions is null");

        List<Expression> disjuncts = expressions.stream()
                .flatMap(e -> extractDisjuncts(e).stream())
                .filter(e -> !e.equals(FALSE))
                .collect(toList());

        disjuncts = removeDuplicates(disjuncts);

        if (disjuncts.contains(TRUE)) {
            return TRUE;
        }

        return disjuncts.isEmpty() ? emptyDefault : or(disjuncts);
    }

    public static Expression filterDeterministicConjuncts(Expression expression)
    {
        return filterConjuncts(expression, DeterminismEvaluator::isDeterministic);
    }

    public static Expression filterNonDeterministicConjuncts(Expression expression)
    {
        return filterConjuncts(expression, not(DeterminismEvaluator::isDeterministic));
    }

    public static Expression filterConjuncts(Expression expression, Predicate<Expression> predicate)
    {
        List<Expression> conjuncts = extractConjuncts(expression).stream()
                .filter(predicate)
                .collect(toList());

        return combineConjuncts(conjuncts);
    }

    @SafeVarargs
    public static Function<Expression, Expression> expressionOrNullSymbols(Predicate<Symbol>... nullSymbolScopes)
    {
        return expression -> {
            ImmutableList.Builder<Expression> resultDisjunct = ImmutableList.builder();
            resultDisjunct.add(expression);

            for (Predicate<Symbol> nullSymbolScope : nullSymbolScopes) {
                List<Symbol> symbols = SymbolsExtractor.extractUnique(expression).stream()
                        .filter(nullSymbolScope)
                        .collect(toImmutableList());

                if (symbols.isEmpty()) {
                    continue;
                }

                ImmutableList.Builder<Expression> nullConjuncts = ImmutableList.builder();
                for (Symbol symbol : symbols) {
                    nullConjuncts.add(new IsNull(symbol.toSymbolReference()));
                }

                resultDisjunct.add(and(nullConjuncts.build()));
            }

            return or(resultDisjunct.build());
        };
    }

    /// Removes occurrences of {@code redundantTerm} (if non-null) and duplicate deterministic
    /// expressions while preserving relative order. Returns {@code expressions} itself when
    /// nothing is removed.
    public static List<Expression> removeRedundantTerms(
            List<Expression> expressions,
            @Nullable Expression redundantTerm,
            Predicate<Expression> isDeterministic)
    {
        // Binary AND/OR is the common case in nested boolean trees; compare directly without allocating a set.
        if (expressions.size() == 2) {
            Expression first = expressions.get(0);
            Expression second = expressions.get(1);
            boolean firstRedundant = redundantTerm != null && first.equals(redundantTerm);
            boolean secondRedundant = redundantTerm != null && second.equals(redundantTerm);
            if (firstRedundant && !secondRedundant) {
                return ImmutableList.of(second);
            }
            if (secondRedundant && !firstRedundant) {
                return ImmutableList.of(first);
            }
            if (!firstRedundant) {
                if (first.equals(second) && isDeterministic.test(first)) {
                    return ImmutableList.of(first);
                }
                return expressions;
            }
        }

        ExpressionSet seenDeterministic = null;
        ImmutableList.Builder<Expression> result = null;

        int lastIndex = expressions.size() - 1;
        for (int i = 0; i <= lastIndex; i++) {
            Expression expression = expressions.get(i);
            boolean redundant = redundantTerm != null && expression.equals(redundantTerm);
            boolean duplicate = !redundant && seenDeterministic != null && seenDeterministic.contains(expression);
            if (redundant || duplicate) {
                if (result == null) {
                    result = ImmutableList.builderWithExpectedSize(expressions.size() - 1);
                    for (int j = 0; j < i; j++) {
                        result.add(expressions.get(j));
                    }
                }
            }
            else {
                if (result != null) {
                    result.add(expression);
                }
                if (i < lastIndex && isDeterministic.test(expression)) {
                    if (seenDeterministic == null) {
                        seenDeterministic = new ExpressionSet();
                    }
                    seenDeterministic.add(expression);
                }
            }
        }

        return result != null ? result.build() : expressions;
    }

    /**
     * Removes duplicate deterministic expressions. Preserves the relative order
     * of the expressions in the list.
     */
    private static List<Expression> removeDuplicates(List<Expression> expressions)
    {
        Set<Expression> seenDeterministic = new HashSet<>();
        ImmutableList.Builder<Expression> result = ImmutableList.builder();
        for (Expression expression : expressions) {
            if (!isDeterministic(expression) || seenDeterministic.add(expression)) {
                result.add(expression);
            }
        }
        return result.build();
    }

    /// Returns the expression without outer casts that keep the representation of its value.
    public static Expression stripReinterpret(Expression expression)
    {
        Expression current = expression;
        while (current instanceof Cast cast && cast.kind() == REINTERPRET) {
            current = cast.expression();
        }
        return current;
    }

    /// Splits a chain of field references into the expression that it starts with and the fields, from the outermost row inward.
    public static FieldPath collectFieldPath(Expression expression)
    {
        List<Integer> reversedFields = new ArrayList<>();
        Expression base = expression;
        while (base instanceof FieldReference nested) {
            reversedFields.add(nested.field());
            base = nested.base();
        }
        return new FieldPath(base, ImmutableList.copyOf(reversedFields.reversed()));
    }

    public record FieldPath(Expression base, List<Integer> fields) {}

    public static Stream<Expression> preOrder(Expression node)
    {
        return stream(
                Traverser.forTree((SuccessorsFunction<Expression>) Expression::children)
                        .depthFirstPreOrder(requireNonNull(node, "node is null")));
    }
}
