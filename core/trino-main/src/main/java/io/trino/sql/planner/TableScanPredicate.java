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

import com.google.common.collect.ImmutableBiMap;
import io.trino.Session;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.TupleDomain;
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.planner.FilterConjuncts.Conjunct;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.type.CharVarcharCoercion;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.sql.DynamicFilters.isDynamicFilter;
import static io.trino.sql.ir.Booleans.FALSE;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.ir.IrExpressions.mayFail;
import static io.trino.sql.ir.IrUtils.combineConjuncts;
import static io.trino.sql.ir.IrUtils.extractConjuncts;
import static io.trino.sql.planner.DeterminismEvaluator.isDeterministic;

/// Separates constraints for the connector from the IR the engine must evaluate.
public final class TableScanPredicate
{
    private final PlannerContext plannerContext;
    private final CharVarcharCoercion charVarcharCoercion;
    private final List<Conjunct> conjuncts;
    private final Expression connectorPredicate;
    private final Map<ColumnHandle, Symbol> assignments;
    private final TupleDomain<ColumnHandle> previouslyEnforced;
    private final TupleDomain<ColumnHandle> constraint;

    public TableScanPredicate(PlannerContext plannerContext, Session session, Expression predicate, TableScanNode scan)
    {
        this.plannerContext = plannerContext;
        charVarcharCoercion = getCharVarcharCoercion(session);
        FilterConjuncts predicates = new FilterConjuncts(plannerContext, session, predicate);
        conjuncts = predicates.nonRedundantConjuncts(plannerContext, session);
        assignments = ImmutableBiMap.copyOf(scan.getAssignments()).inverse();
        previouslyEnforced = scan.getEnforcedConstraint();
        constraint = predicates.tupleDomain().transformKeys(scan.getAssignments()::get).intersect(previouslyEnforced);

        // Offer the entire original conjunct when its domain is insufficient. That way
        // a connector can enforce the expression independently of the pruning domain.
        connectorPredicate = combineConjuncts(conjuncts.stream()
                .filter(conjunct -> !conjunct.exact())
                .map(Conjunct::expression)
                .filter(TableScanPredicate::pushable)
                .collect(toImmutableList()));
    }

    private static boolean pushable(Expression expression)
    {
        return !isDynamicFilter(expression) && isDeterministic(expression);
    }

    public TupleDomain<ColumnHandle> constraint()
    {
        return constraint;
    }

    public Expression enginePredicate()
    {
        Expression deterministic = combineConjuncts(conjuncts.stream()
                .map(Conjunct::expression)
                .filter(TableScanPredicate::pushable)
                .collect(toImmutableList()));
        // Keep the predicate used for partition pruning cheap to evaluate.
        return combineConjuncts(deterministic, toPredicate(constraint.simplify().transformKeys(assignments::get)));
    }

    public Expression connectorPredicate()
    {
        return connectorPredicate;
    }

    public boolean hasEnforcedConjunct()
    {
        TupleDomain<Symbol> enforced = previouslyEnforced.transformKeys(assignments::get);
        return conjuncts.stream().anyMatch(conjunct -> conjunct.isEnforcedBy(enforced));
    }

    public Expression remainingPredicate()
    {
        return remainingPredicate(previouslyEnforced.transformKeys(assignments::get), TupleDomain.all(), connectorPredicate);
    }

    public Expression remainingPredicate(TupleDomain<ColumnHandle> remainingFilter, Expression remainingExpression)
    {
        if (constraint.isNone() || remainingFilter.isNone()) {
            return FALSE;
        }

        Map<ColumnHandle, Domain> requested = constraint.getDomains().orElseThrow();
        Map<ColumnHandle, Domain> remaining = remainingFilter.getDomains().orElseThrow();
        TupleDomain<ColumnHandle> enforced = constraint.filter((column, _) -> !remaining.containsKey(column));
        // Preserve previously enforced constraints the new scan dropped, and any
        // domains the connector changed or added. Neither has a matching IR conjunct.
        TupleDomain<ColumnHandle> additional = previouslyEnforced.filter((column, _) -> remaining.containsKey(column))
                .intersect(remainingFilter.filter((column, domain) -> !domain.equals(requested.get(column))));
        return remainingPredicate(enforced.transformKeys(assignments::get), additional.transformKeys(assignments::get), remainingExpression);
    }

    private Expression remainingPredicate(
            TupleDomain<Symbol> enforced,
            TupleDomain<Symbol> additionalConstraints,
            Expression remainingExpression)
    {
        // When the connector consumes a subset, retain the original IR for each
        // remaining conjunct, including expressions that could not be translated.
        Set<Expression> consumed = Set.of();
        boolean rewritten = false;
        if (!remainingExpression.equals(connectorPredicate)) {
            consumed = new HashSet<>(extractConjuncts(connectorPredicate));
            if (!remainingExpression.equals(TRUE)) {
                List<Expression> remaining = extractConjuncts(remainingExpression);
                rewritten = !consumed.containsAll(remaining);
                if (!rewritten) {
                    remaining.forEach(consumed::remove);
                }
            }
        }

        List<Expression> dynamicFilters = new ArrayList<>();
        List<Expression> guards = new ArrayList<>();
        List<Expression> nonDeterministicGuards = new ArrayList<>();
        List<Expression> residuals = new ArrayList<>();
        List<TupleDomain<Symbol>> requiredDomains = new ArrayList<>();
        requiredDomains.add(additionalConstraints);
        boolean precedingMayFail = false;
        for (Conjunct conjunct : conjuncts) {
            Expression expression = conjunct.expression();
            if (isDynamicFilter(expression)) {
                dynamicFilters.add(expression);
                continue;
            }
            if (conjunct.isEnforcedBy(enforced)) {
                continue;
            }
            if (consumed.contains(expression)) {
                // A connector rewrite can depend on the engine checking the remaining domain.
                requiredDomains.add(conjunct.domain());
                continue;
            }

            boolean mayFail = mayFail(plannerContext, charVarcharCoercion, expression);
            if (conjunct.exact() && !mayFail) {
                guards.add(expression);
                continue;
            }
            // These used to run after the simple column constraints but before the
            // residual. Keep the infallible ones there, as they can guard a cast.
            if (!mayFail && !isDeterministic(expression)) {
                nonDeterministicGuards.add(expression);
                continue;
            }
            // A domain used to run before any potentially failing expression. It can
            // guard an earlier conjunct or a separate branch of this very conjunct.
            if (!conjunct.domain().isAll() && (precedingMayFail || (mayFail && (rewritten || !hasSingleInput(expression))))) {
                requiredDomains.add(conjunct.domain());
                if (conjunct.exact()) {
                    continue;
                }
            }
            residuals.add(expression);
            precedingMayFail |= mayFail;
        }
        if (rewritten) {
            residuals.add(remainingExpression);
        }

        TupleDomain<Symbol> required = TupleDomain.intersect(requiredDomains)
                .filter((symbol, domain) -> !domain.contains(enforced.getDomain(symbol, symbol.type())));
        return combineConjuncts(
                combineConjuncts(dynamicFilters),
                toPredicate(required),
                combineConjuncts(guards),
                combineConjuncts(nonDeterministicGuards),
                combineConjuncts(residuals));
    }

    private Expression toPredicate(TupleDomain<Symbol> domain)
    {
        return new DomainTranslator(plannerContext.getMetadata()).toPredicate(charVarcharCoercion, domain);
    }

    // A chain of operations on a column with constant arguments has no independent
    // branch that could fail before the predicate tests the column. A failure in
    // the chain itself (e.g. a malformed date) can surface when no connector or
    // other conjunct has rejected the row.
    private static boolean hasSingleInput(Expression expression)
    {
        List<? extends Expression> inputs = expression.children().stream()
                .filter(child -> !(child instanceof Constant))
                .limit(2)
                .toList();
        return inputs.isEmpty() || (inputs.size() == 1 && hasSingleInput(inputs.getFirst()));
    }
}
