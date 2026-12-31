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
import io.trino.operator.scalar.InHalfOpenRangesFunction;
import io.trino.spi.block.Block;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.SortedRangeSet;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.type.ArrayType;
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.planner.FilterConjuncts.Conjunct;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.type.CharVarcharCoercion;

import java.util.ArrayList;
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
        conjuncts = predicates.nonRedundantConjuncts();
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

    public Expression deterministicPredicate()
    {
        return combineConjuncts(conjuncts.stream()
                .map(Conjunct::expression)
                .filter(TableScanPredicate::pushable)
                .collect(toImmutableList()));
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
        // Preserve the original order, including untranslatable and non-deterministic
        // conjuncts, when the connector consumes a subset of the offered conjuncts.
        Set<Expression> remaining = Set.copyOf(extractConjuncts(remainingExpression));
        boolean rewritten = !remainingExpression.equals(TRUE) &&
                !remainingExpression.equals(connectorPredicate) &&
                !Set.copyOf(extractConjuncts(connectorPredicate)).containsAll(remaining);

        List<Expression> dynamicFilters = new ArrayList<>();
        List<Expression> guards = new ArrayList<>();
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
            if (!conjunct.exact() && isDeterministic(expression) && (rewritten || !remaining.contains(expression))) {
                // A connector rewrite can depend on the engine checking the remaining domain.
                requiredDomains.add(conjunct.domain());
                continue;
            }

            boolean mayFail = mayFail(plannerContext, charVarcharCoercion, expression);
            if (conjunct.exact() && !mayFail) {
                guards.add(expression);
                continue;
            }
            // The domain can exclude inputs on which this very expression
            // fails, as well as protect an earlier conjunct that can fail.
            if (mayFail || precedingMayFail) {
                requiredDomains.add(conjunct.domain());
                if (conjunct.exact()) {
                    // The guard itself enforces the entire predicate.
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
                domainPredicate(required),
                combineConjuncts(guards),
                combineConjuncts(residuals));
    }

    private Expression domainPredicate(TupleDomain<Symbol> required)
    {
        if (required.isNone()) {
            return FALSE;
        }
        DomainTranslator translator = new DomainTranslator(plannerContext.getMetadata());
        List<Expression> predicates = new ArrayList<>();
        required.getDomains().orElseThrow().forEach((symbol, domain) -> {
            if (!domain.isNullAllowed() && domain.getValues() instanceof SortedRangeSet ranges && hasHalfOpenRanges(ranges)) {
                ArrayType boundsType = new ArrayType(symbol.type());
                predicates.add(new Call(
                        plannerContext.getMetadata().resolveBuiltinFunction(charVarcharCoercion, InHalfOpenRangesFunction.NAME, List.of(symbol.type(), boundsType)),
                        List.of(symbol.toSymbolReference(), new Constant(boundsType, ranges.getSortedRanges()))));
            }
            else {
                predicates.add(translator.toPredicate(charVarcharCoercion, domain, symbol.toSymbolReference()));
            }
        });
        return combineConjuncts(predicates);
    }

    private static boolean hasHalfOpenRanges(SortedRangeSet ranges)
    {
        if (ranges.getRangeCount() < 2 || ranges.isDiscreteSet()) {
            return false;
        }
        Block bounds = ranges.getSortedRanges();
        boolean[] inclusive = ranges.getInclusive();
        for (int i = 0; i < inclusive.length; i++) {
            if (!bounds.isNull(i) && inclusive[i] != (i % 2 == 0)) {
                return false;
            }
        }
        return true;
    }
}
