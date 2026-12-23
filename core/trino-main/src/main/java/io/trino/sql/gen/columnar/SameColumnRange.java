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
package io.trino.sql.gen.columnar;

import com.google.common.collect.ImmutableList;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.IrExpressions.Comparison;
import io.trino.sql.ir.Logical;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import jakarta.annotation.Nullable;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static io.trino.spi.type.TypeUtils.isDirectLongComparisonValidType;
import static io.trino.sql.ir.IrExpressions.matchComparison;
import static io.trino.sql.ir.Logical.Operator.AND;
import static java.util.Objects.requireNonNull;

/**
 * A lower and an upper bound on the same direct-long-comparable column inside a conjunction are evaluated as one
 * columnar kernel. Evaluated separately, the second bound is a gather pass through the positions the first one kept;
 * fused, both bounds are checked in one pass over the active positions with a single shifted signed-long comparison.
 * <p>
 * Only types eligible for direct {@code long} comparison qualify (signed integers, dates, times, short timestamps, and
 * short decimals). Floating-point, variable-width, and other object-backed types stay separate because evaluating two
 * comparisons per row regresses when one bound rejects most rows.
 */
final class SameColumnRange
{
    private SameColumnRange() {}

    record Range(Reference reference, Object lowValue, boolean lowInclusive, Object highValue, boolean highInclusive)
    {
        Range
        {
            requireNonNull(reference, "reference is null");
            requireNonNull(lowValue, "lowValue is null");
            requireNonNull(highValue, "highValue is null");
        }
    }

    /**
     * Replaces each lower bound and upper bound over the same eligible reference by a two-term AND of the two
     * comparisons, placed where the earlier of the two stood. Other terms are left in place.
     */
    static List<Expression> fuseTerms(List<Expression> terms)
    {
        Expression[] rewritten = terms.toArray(new Expression[0]);
        boolean[] consumed = new boolean[rewritten.length];
        Map<Symbol, Integer> pendingLower = new HashMap<>();
        Map<Symbol, Integer> pendingUpper = new HashMap<>();
        for (int i = 0; i < rewritten.length; i++) {
            Bound bound = matchBound(rewritten[i]);
            if (bound == null) {
                continue;
            }
            Symbol symbol = Symbol.from(bound.reference());
            if (bound.lower()) {
                Integer partner = pendingUpper.remove(symbol);
                if (partner == null) {
                    pendingLower.putIfAbsent(symbol, i);
                }
                else {
                    rewritten[partner] = Logical.and(rewritten[i], rewritten[partner]);
                    consumed[i] = true;
                }
            }
            else {
                Integer partner = pendingLower.remove(symbol);
                if (partner == null) {
                    pendingUpper.putIfAbsent(symbol, i);
                }
                else {
                    rewritten[partner] = Logical.and(rewritten[partner], rewritten[i]);
                    consumed[i] = true;
                }
            }
        }

        ImmutableList.Builder<Expression> result = ImmutableList.builderWithExpectedSize(rewritten.length);
        for (int i = 0; i < rewritten.length; i++) {
            if (!consumed[i]) {
                result.add(rewritten[i]);
            }
        }
        return result.build();
    }

    /**
     * Whether the expression is a two-term AND of a lower bound followed by an upper bound on the same eligible column.
     */
    static boolean isFusedRange(Expression expression)
    {
        return matchFusedRange(expression) != null;
    }

    /**
     * Matches a two-term AND of a lower bound followed by an upper bound on the same eligible column.
     */
    @Nullable
    static Range matchFusedRange(Expression expression)
    {
        if (!(expression instanceof Logical logical) || logical.operator() != AND || logical.terms().size() != 2) {
            return null;
        }
        Bound first = matchBound(logical.terms().get(0));
        Bound second = matchBound(logical.terms().get(1));
        if (first == null || second == null || !first.lower() || second.lower() || !first.reference().equals(second.reference())) {
            return null;
        }
        return new Range(first.reference(), first.constantValue(), first.inclusive(), second.constantValue(), second.inclusive());
    }

    private record Bound(Reference reference, Object constantValue, boolean lower, boolean inclusive) {}

    // comparisons are canonical: greater-than forms arrive as less-than with flipped operands, so a constant
    // on the left is a lower bound of the reference and a constant on the right is an upper bound
    @Nullable
    private static Bound matchBound(Expression expression)
    {
        Comparison comparison = matchComparison(expression);
        boolean inclusive;
        switch (comparison) {
            case Comparison.LessThan _ -> inclusive = false;
            case Comparison.LessThanOrEqual _ -> inclusive = true;
            case null, default -> {
                return null;
            }
        }
        Reference reference;
        Constant constant;
        boolean lower;
        if (comparison.left() instanceof Constant left && comparison.right() instanceof Reference right) {
            constant = left;
            reference = right;
            lower = true;
        }
        else if (comparison.left() instanceof Reference left && comparison.right() instanceof Constant right) {
            reference = left;
            constant = right;
            lower = false;
        }
        else {
            return null;
        }
        if (constant.value() == null
                || !reference.type().equals(constant.type())
                || !isDirectLongComparisonValidType(reference.type())) {
            return null;
        }
        return new Bound(reference, constant.value(), lower, inclusive);
    }
}
