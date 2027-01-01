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
package io.trino.sql.planner;

import com.google.common.collect.ArrayListMultimap;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ListMultimap;
import io.trino.Session;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.FloatingPointValueSet;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.predicate.ValueSet;
import io.trino.spi.type.Type;
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.IrExpressions.Comparison;
import io.trino.sql.ir.Reference;

import java.util.ArrayDeque;
import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.Queue;

import static io.trino.spi.type.TypeUtils.isStructural;
import static io.trino.sql.ir.IrExpressions.matchComparison;
import static io.trino.sql.ir.IrUtils.combineConjuncts;

/**
 * Infers bounds of columns from comparisons with columns that have bounds. For example, {@code a < b AND b <= 5} means
 * that {@code a < 5}, which can skip data of the table that has {@code a} without reading {@code b}.
 * <p>
 * A predicate that is true for a row has compared neither a null nor not a number, so the result holds for floating point
 * types as well.
 */
public final class InequalityInference
{
    private InequalityInference() {}

    /**
     * Returns the bounds that follow from some conjuncts and that none of them has. If the conjuncts contradict each other,
     * no row passes all of them.
     */
    public static TupleDomain<Symbol> inferBounds(PlannerContext plannerContext, Session session, Collection<Expression> conjuncts)
    {
        ListMultimap<Symbol, Inequality> inequalities = ArrayListMultimap.create();
        for (Expression conjunct : conjuncts) {
            findInequality(conjunct).ifPresent(inequality -> {
                inequalities.put(inequality.smaller(), inequality);
                inequalities.put(inequality.larger(), inequality);
            });
        }
        if (inequalities.isEmpty()) {
            return TupleDomain.all();
        }
        TupleDomain<Symbol> knownDomains = DomainTranslator.getExtractionResult(plannerContext, session, combineConjuncts(conjuncts)).tupleDomain();
        if (knownDomains.isNone()) {
            return TupleDomain.none();
        }

        Map<Symbol, Range> knownBounds = new HashMap<>();
        for (Entry<Symbol, Domain> knownDomain : knownDomains.getDomains().orElseThrow().entrySet()) {
            Symbol symbol = knownDomain.getKey();
            if (!inequalities.containsKey(symbol)) {
                continue;
            }
            ValueSet values = knownDomain.getValue().getValues();
            if (values instanceof FloatingPointValueSet floatingPoint) {
                if (floatingPoint.isAllOrderedValues()) {
                    continue;
                }
                // Not a number passes no comparison
                values = new FloatingPointValueSet(floatingPoint.getOrderedValues(), false);
            }
            if (values.isNone()) {
                return TupleDomain.none();
            }
            knownBounds.put(symbol, values.getRanges().getSpan());
        }
        // Bounds are always those of some column, so there are only so many times that they can change
        Map<Symbol, Range> bounds = new HashMap<>(knownBounds);
        Queue<Symbol> changed = new ArrayDeque<>(knownBounds.keySet());
        while (!changed.isEmpty()) {
            Symbol symbol = changed.remove();
            for (Inequality inequality : inequalities.get(symbol)) {
                Symbol other = inequality.other(symbol);
                Range otherBounds = bounds.getOrDefault(other, Range.all(other.type()));
                Optional<Range> inferred = inequality.boundsOfOther(symbol, bounds.get(symbol)).intersect(otherBounds);
                if (inferred.isEmpty()) {
                    return TupleDomain.none();
                }
                if (!inferred.get().equals(otherBounds)) {
                    bounds.put(other, inferred.get());
                    changed.add(other);
                }
            }
        }

        ImmutableMap.Builder<Symbol, Domain> inferredBounds = ImmutableMap.builder();
        bounds.forEach((symbol, range) -> {
            Range newBounds = withoutKnownBounds(range, knownBounds.getOrDefault(symbol, Range.all(symbol.type())));
            if (!newBounds.isAll()) {
                inferredBounds.put(symbol, Domain.create(ValueSet.ofRanges(newBounds), false));
            }
        });
        return TupleDomain.withColumnDomains(inferredBounds.buildOrThrow());
    }

    private static Optional<Inequality> findInequality(Expression conjunct)
    {
        if (!(matchComparison(conjunct) instanceof Comparison comparison)
                || !(comparison.left() instanceof Reference left)
                || !(comparison.right() instanceof Reference right)
                || !left.type().equals(right.type())
                || !left.type().isOrderable()
                || isStructural(left.type())
                || left.equals(right)) {
            return Optional.empty();
        }
        return switch (comparison.operator()) {
            case LESS_THAN -> Optional.of(new Inequality(Symbol.from(left), Symbol.from(right), true));
            case LESS_THAN_OR_EQUAL -> Optional.of(new Inequality(Symbol.from(left), Symbol.from(right), false));
            case GREATER_THAN -> Optional.of(new Inequality(Symbol.from(right), Symbol.from(left), true));
            case GREATER_THAN_OR_EQUAL -> Optional.of(new Inequality(Symbol.from(right), Symbol.from(left), false));
            case EQUAL, NOT_EQUAL, IDENTICAL -> Optional.empty();
        };
    }

    private static Range withoutKnownBounds(Range bounds, Range knownBounds)
    {
        Type type = bounds.getType();
        boolean newLowerBound = !bounds.isLowUnbounded() && !lowerBound(bounds, false).equals(lowerBound(knownBounds, false));
        boolean newUpperBound = !bounds.isHighUnbounded() && !upperBound(bounds, false).equals(upperBound(knownBounds, false));
        if (newLowerBound && newUpperBound) {
            return bounds;
        }
        if (newLowerBound) {
            return lowerBound(bounds, false);
        }
        if (newUpperBound) {
            return upperBound(bounds, false);
        }
        return Range.all(type);
    }

    private static Range lowerBound(Range range, boolean strict)
    {
        if (range.isLowUnbounded()) {
            return Range.all(range.getType());
        }
        if (strict || !range.isLowInclusive()) {
            return Range.greaterThan(range.getType(), range.getLowBoundedValue());
        }
        return Range.greaterThanOrEqual(range.getType(), range.getLowBoundedValue());
    }

    private static Range upperBound(Range range, boolean strict)
    {
        if (range.isHighUnbounded()) {
            return Range.all(range.getType());
        }
        if (strict || !range.isHighInclusive()) {
            return Range.lessThan(range.getType(), range.getHighBoundedValue());
        }
        return Range.lessThanOrEqual(range.getType(), range.getHighBoundedValue());
    }

    /**
     * @param strict whether the columns are never equal
     */
    private record Inequality(Symbol smaller, Symbol larger, boolean strict)
    {
        Symbol other(Symbol symbol)
        {
            return symbol.equals(smaller) ? larger : smaller;
        }

        Range boundsOfOther(Symbol symbol, Range bounds)
        {
            return symbol.equals(smaller) ? lowerBound(bounds, strict) : upperBound(bounds, strict);
        }
    }
}
