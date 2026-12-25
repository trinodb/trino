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
import jakarta.annotation.Nullable;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static io.trino.spi.type.TypeUtils.isDirectLongComparisonValidType;
import static io.trino.sql.gen.variant.VariantPaths.isVariantPathCast;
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

    record Range(Reference reference, Constant low, boolean lowInclusive, Constant high, boolean highInclusive)
    {
        Range
        {
            requireNonNull(reference, "reference is null");
            requireNonNull(low, "low is null");
            requireNonNull(high, "high is null");
        }
    }

    /**
     * Replaces each lower bound and upper bound over the same eligible column by a two-term AND of the two
     * comparisons, placed where the earlier of the two stood. Other terms are left in place.
     * <p>
     * A cast of a variant field is a column when the variant is shredded, so its bounds are paired to be evaluated
     * together, see {@link ShreddedVariantFilterEvaluator}. With only two terms they already are, and pairing them
     * would create the same AND without end, because {@link #isFusedRange} does not match bounds of a cast.
     */
    static List<Expression> fuseTerms(List<Expression> terms)
    {
        Expression[] rewritten = terms.toArray(new Expression[0]);
        boolean[] consumed = new boolean[rewritten.length];
        Map<Expression, Integer> pendingLower = new HashMap<>();
        Map<Expression, Integer> pendingUpper = new HashMap<>();
        boolean fuseVariantCasts = terms.size() > 2;
        for (int i = 0; i < rewritten.length; i++) {
            Bound bound = matchBound(rewritten[i], fuseVariantCasts);
            if (bound == null) {
                continue;
            }
            Expression column = bound.column();
            if (bound.lower()) {
                Integer partner = pendingUpper.remove(column);
                if (partner == null) {
                    pendingLower.putIfAbsent(column, i);
                }
                else {
                    rewritten[partner] = Logical.and(rewritten[i], rewritten[partner]);
                    consumed[i] = true;
                }
            }
            else {
                Integer partner = pendingLower.remove(column);
                if (partner == null) {
                    pendingUpper.putIfAbsent(column, i);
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
        Bound first = matchBound(logical.terms().get(0), false);
        Bound second = matchBound(logical.terms().get(1), false);
        if (first == null || second == null || !first.lower() || second.lower() || !first.column().equals(second.column())) {
            return null;
        }
        return new Range((Reference) first.column(), first.constant(), first.inclusive(), second.constant(), second.inclusive());
    }

    private record Bound(Expression column, Constant constant, boolean lower, boolean inclusive) {}

    // comparisons are canonical: greater-than forms arrive as less-than with flipped operands, so a constant
    // on the left is a lower bound of the column and a constant on the right is an upper bound
    @Nullable
    private static Bound matchBound(Expression expression, boolean allowVariantCast)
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
        Expression column;
        Constant constant;
        boolean lower;
        if (comparison.left() instanceof Constant left && isColumn(comparison.right(), allowVariantCast)) {
            constant = left;
            column = comparison.right();
            lower = true;
        }
        else if (isColumn(comparison.left(), allowVariantCast) && comparison.right() instanceof Constant right) {
            column = comparison.left();
            constant = right;
            lower = false;
        }
        else {
            return null;
        }
        if (constant.value() == null
                || !column.type().equals(constant.type())
                || !isDirectLongComparisonValidType(column.type())) {
            return null;
        }
        return new Bound(column, constant, lower, inclusive);
    }

    private static boolean isColumn(Expression expression, boolean allowVariantCast)
    {
        return expression instanceof Reference || (allowVariantCast && isVariantPathCast(expression));
    }
}
