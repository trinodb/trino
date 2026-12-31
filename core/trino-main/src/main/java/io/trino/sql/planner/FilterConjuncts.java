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

import io.trino.Session;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.TupleDomain;
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.Expression;
import io.trino.sql.planner.DomainTranslator.ExtractionResult;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.sql.DynamicFilters.isDynamicFilter;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.ir.IrExpressions.mayFail;
import static io.trino.sql.ir.IrUtils.combineConjuncts;
import static io.trino.sql.ir.IrUtils.extractConjuncts;
import static io.trino.sql.planner.DeterminismEvaluator.isDeterministic;

/// Keep the executable predicate alongside its domain. A nontrivial remainder means
/// the domain alone is insufficient, even when the entire domain is enforced.
/// The remainder itself is only equivalent to the original *in conjunction* with
/// the domain, and either part can be much larger than the original expression.
public final class FilterConjuncts
{
    private final PlannerContext plannerContext;
    private final Session session;
    private final List<Conjunct> conjuncts;
    private final TupleDomain<Symbol> tupleDomain;

    public FilterConjuncts(PlannerContext plannerContext, Session session, Expression predicate)
    {
        this.plannerContext = plannerContext;
        this.session = session;
        conjuncts = extractConjuncts(predicate).stream()
                .map(expression -> {
                    if (isDynamicFilter(expression) || !isDeterministic(expression)) {
                        return new Conjunct(expression, TupleDomain.all(), false);
                    }
                    ExtractionResult result = DomainTranslator.getExtractionResult(plannerContext, session, expression);
                    return new Conjunct(expression, result.tupleDomain(), result.remainingExpression().equals(TRUE));
                })
                .collect(toImmutableList());
        tupleDomain = TupleDomain.intersect(conjuncts.stream().map(Conjunct::domain).collect(toImmutableList()));
    }

    // Use only where the strongest guard can be evaluated before any failing expressions.
    List<Conjunct> nonRedundantConjuncts()
    {
        if (conjuncts.size() == 1 || tupleDomain.isNone() || tupleDomain.isAll()) {
            return conjuncts;
        }

        // If a single infallible conjunct already describes the entire intersection
        // for its column, keep that conjunct as the guard. This also handles bounds
        // subsumed by a discrete set, without comparing every pair of predicates.
        Map<Symbol, Expression> strongest = new HashMap<>();
        Map<Symbol, Domain> domains = tupleDomain.getDomains().orElseThrow();
        for (Conjunct conjunct : conjuncts) {
            if (conjunct.exact() && conjunct.domain().getDomains().orElseThrow().size() == 1) {
                var entry = getOnlyElement(conjunct.domain().getDomains().orElseThrow().entrySet());
                if (entry.getValue().equals(domains.get(entry.getKey())) && !mayFail(plannerContext, getCharVarcharCoercion(session), conjunct.expression())) {
                    strongest.putIfAbsent(entry.getKey(), conjunct.expression());
                }
            }
        }
        if (strongest.isEmpty()) {
            return conjuncts;
        }
        return conjuncts.stream()
                .filter(conjunct -> !conjunct.exact() || conjunct.domain().getDomains().orElseThrow().keySet().stream()
                        .anyMatch(symbol -> !strongest.containsKey(symbol) || strongest.get(symbol).equals(conjunct.expression())))
                .collect(toImmutableList());
    }

    public TupleDomain<Symbol> tupleDomain()
    {
        return tupleDomain;
    }

    /// The caller has established that the source enforces this symbol's entire domain.
    public Expression remainingPredicate(Symbol enforcedSymbol)
    {
        TupleDomain<Symbol> enforced = tupleDomain.filter((symbol, _) -> symbol.equals(enforcedSymbol));
        // The extracted domains used to precede the remainder. Keep safe
        // predicates ahead of expressions they can protect from failure.
        List<Expression> guards = new ArrayList<>();
        List<Expression> remaining = new ArrayList<>();
        for (Conjunct conjunct : conjuncts) {
            if (conjunct.isEnforcedBy(enforced)) {
                continue;
            }
            if (conjunct.exact() && !mayFail(plannerContext, getCharVarcharCoercion(session), conjunct.expression())) {
                guards.add(conjunct.expression());
            }
            else {
                remaining.add(conjunct.expression());
            }
        }
        return combineConjuncts(combineConjuncts(guards), combineConjuncts(remaining));
    }

    record Conjunct(Expression expression, TupleDomain<Symbol> domain, boolean exact)
    {
        public boolean isEnforcedBy(TupleDomain<Symbol> enforced)
        {
            return exact && domain.contains(enforced);
        }
    }
}
