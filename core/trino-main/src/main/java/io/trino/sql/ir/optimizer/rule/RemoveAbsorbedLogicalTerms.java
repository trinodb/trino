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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import io.trino.Session;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Logical;
import io.trino.sql.ir.optimizer.IrOptimizerRule;
import io.trino.sql.planner.DeterminismEvaluator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolAllocator;
import it.unimi.dsi.fastutil.ints.IntArrayList;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.google.common.base.Preconditions.checkState;
import static io.trino.sql.planner.DeterminismEvaluator.isDeterministic;

/// Apply the absorption laws of boolean algebra, which hold in three-valued logic.
///
/// While `ExtractCommonPredicatesExpressionRewriter` already handles cases where every term shares
/// a common sub-term (such as `a OR (a AND b) -> a`), this rule also absorbs composite terms when
/// unrelated terms are present (e.g., `(a AND b) OR (a AND b AND c) OR d -> (a AND b) OR d`) and
/// absorbs one level up after common-predicate extraction (e.g., `x AND (z OR v OR x) -> x`).
///
/// In general, a composite term is absorbed when the sub-terms of another term are a subset of
/// its own sub-terms. The shared sub-terms must be deterministic so both occurrences evaluate to
/// the same value. Each kept absorber is placed at the earliest position among itself and the
/// terms it absorbs so intervening terms do not move ahead of it.
///
/// Only terms sharing a sub-term are compared (via the rarest sub-term of each candidate
/// absorber), and composite-vs-composite subset checks are capped to avoid quadratic planning
/// time on large expressions.
public class RemoveAbsorbedLogicalTerms
        implements IrOptimizerRule
{
    // Bound composite-vs-composite subset checks per rule invocation since IrExpressionOptimizer
    // applies rules bottom-up and re-applies them after changes. 10_000 covers all pairs for up
    // to ~100 overlapping composite terms while keeping dense BI predicates sub-millisecond.
    private static final int MAX_COMPOSITE_COMPARISONS = 10_000;

    @Override
    public Optional<Expression> apply(Expression expression, Session session, SymbolAllocator symbolAllocator, Map<Symbol, Expression> bindings)
    {
        if (!(expression instanceof Logical(Logical.Operator operator, List<Expression> terms))) {
            return Optional.empty();
        }

        Logical.Operator innerOperator = operator.flip();

        boolean hasComposite = false;
        for (Expression term : terms) {
            if (term instanceof Logical inner && inner.operator() == innerOperator) {
                hasComposite = true;
                break;
            }
        }
        if (!hasComposite) {
            return Optional.empty();
        }

        // Index only composite terms by their sub-terms, since non-composite terms can only be
        // absorbed by equal terms (handled by RemoveRedundantLogicalTerms).
        @SuppressWarnings("unchecked")
        Set<Expression>[] compositeSubTerms = new Set[terms.size()];
        Map<Expression, IntArrayList> occurrences = new HashMap<>();
        for (int i = 0; i < terms.size(); i++) {
            if (terms.get(i) instanceof Logical inner && inner.operator() == innerOperator) {
                Set<Expression> subTerms = ImmutableSet.copyOf(inner.terms());
                compositeSubTerms[i] = subTerms;
                for (Expression subTerm : subTerms) {
                    occurrences.computeIfAbsent(subTerm, _ -> new IntArrayList()).add(i);
                }
            }
        }

        boolean[] absorbed = new boolean[terms.size()];
        int[] targetPosition = new int[terms.size()];
        for (int i = 0; i < terms.size(); i++) {
            targetPosition[i] = i;
        }
        int absorbedCount = 0;

        // Pass 1: single-term absorbers (O(total sub-terms))
        for (int j = 0; j < terms.size(); j++) {
            if (compositeSubTerms[j] != null) {
                continue;
            }
            Expression term = terms.get(j);
            IntArrayList candidates = occurrences.get(term);
            if (candidates == null || !isDeterministic(term)) {
                continue;
            }
            for (int idx = 0; idx < candidates.size(); idx++) {
                int i = candidates.getInt(idx);
                if (!absorbed[i]) {
                    absorbed[i] = true;
                    absorbedCount++;
                    targetPosition[j] = Math.min(targetPosition[j], targetPosition[i]);
                }
            }
        }

        // Pass 2: composite absorbers, scanning only candidates from the absorber's rarest sub-term
        int comparisons = 0;
        for (int j = 0; j < terms.size() && comparisons < MAX_COMPOSITE_COMPARISONS; j++) {
            Set<Expression> absorber = compositeSubTerms[j];
            if (absorber == null || absorbed[j]) {
                continue;
            }

            IntArrayList rarest = null;
            for (Expression subTerm : absorber) {
                IntArrayList list = occurrences.get(subTerm);
                if (list == null || list.size() <= 1) {
                    rarest = null;
                    break;
                }
                if (rarest == null || list.size() < rarest.size()) {
                    rarest = list;
                }
            }
            if (rarest == null || !absorber.stream().allMatch(DeterminismEvaluator::isDeterministic)) {
                continue;
            }

            for (int idx = 0; idx < rarest.size() && comparisons < MAX_COMPOSITE_COMPARISONS; idx++) {
                int i = rarest.getInt(idx);
                if (i == j || absorbed[i]) {
                    continue;
                }
                Set<Expression> target = compositeSubTerms[i];
                if (target.size() < absorber.size() || (target.size() == absorber.size() && j > i)) {
                    // terms with equal sub-term sets absorb each other; keep the first one
                    continue;
                }
                comparisons++;
                if (target.containsAll(absorber)) {
                    absorbed[i] = true;
                    absorbedCount++;
                    targetPosition[j] = Math.min(targetPosition[j], targetPosition[i]);
                }
            }
        }

        if (absorbedCount == 0) {
            return Optional.empty();
        }

        Expression[] placed = new Expression[terms.size()];
        for (int i = 0; i < terms.size(); i++) {
            if (!absorbed[i]) {
                checkState(placed[targetPosition[i]] == null, "Duplicate target position %s", targetPosition[i]);
                placed[targetPosition[i]] = terms.get(i);
            }
        }

        ImmutableList.Builder<Expression> remaining = ImmutableList.builderWithExpectedSize(terms.size() - absorbedCount);
        for (Expression term : placed) {
            if (term != null) {
                remaining.add(term);
            }
        }

        List<Expression> newTerms = remaining.build();
        if (newTerms.size() == 1) {
            return Optional.of(newTerms.getFirst());
        }

        return Optional.of(new Logical(operator, newTerms));
    }
}
