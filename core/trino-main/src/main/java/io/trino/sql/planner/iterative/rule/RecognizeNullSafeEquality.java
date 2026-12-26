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
import io.trino.Session;
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.IrExpressions.Comparison;
import io.trino.sql.ir.IsNull;
import io.trino.sql.ir.Logical;
import io.trino.sql.planner.iterative.Rule;
import io.trino.type.CharVarcharCoercion;
import it.unimi.dsi.fastutil.ints.IntArrayList;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.sql.ir.ComparisonOperator.IDENTICAL;
import static io.trino.sql.ir.IrExpressions.comparison;
import static io.trino.sql.ir.IrExpressions.matchComparison;
import static io.trino.sql.ir.IrExpressions.mayFail;
import static io.trino.sql.ir.IrUtils.and;
import static io.trino.sql.ir.IrUtils.extractConjuncts;
import static io.trino.sql.ir.IrUtils.extractDisjuncts;
import static io.trino.sql.ir.IrUtils.or;
import static io.trino.sql.ir.Logical.Operator.AND;
import static io.trino.sql.ir.Logical.Operator.OR;
import static io.trino.sql.planner.DeterminismEvaluator.isDeterministic;
import static java.util.Objects.requireNonNull;

/**
 * Recognize null-safe equality patterns in filter and join predicates and rewrite them to
 * {@code a IS NOT DISTINCT FROM b}, exposing them to dynamic filtering and domain translation.
 */
public class RecognizeNullSafeEquality
        extends ExpressionRewriteRuleSet
{
    public RecognizeNullSafeEquality(PlannerContext plannerContext)
    {
        super(createRewrite(plannerContext));
    }

    @Override
    public Set<Rule<?>> rules()
    {
        return ImmutableSet.of(
                filterExpressionRewrite(),
                joinExpressionRewrite());
    }

    private static ExpressionRewriter createRewrite(PlannerContext plannerContext)
    {
        requireNonNull(plannerContext, "plannerContext is null");
        return (expression, context) -> rewrite(plannerContext, context.getSession(), expression);
    }

    private static Expression rewrite(PlannerContext plannerContext, Session session, Expression predicate)
    {
        if (!containsDisjunction(predicate)) {
            return predicate;
        }

        CharVarcharCoercion charVarcharCoercion = getCharVarcharCoercion(session);
        List<Expression> originalConjuncts = extractConjuncts(predicate);
        List<Expression> conjuncts = new ArrayList<>(originalConjuncts.size());
        boolean changed = false;

        // Pass 1: recognize a = b OR (a IS NULL AND b IS NULL) within each disjunction conjunct
        for (Expression conjunct : originalConjuncts) {
            Expression rewritten = rewriteDisjunction(plannerContext, charVarcharCoercion, conjunct);
            if (rewritten != conjunct) {
                changed = true;
            }
            conjuncts.add(rewritten);
        }

        // Pass 2: recognize distributed (R OR a = b OR a IS NULL) AND (R OR a = b OR b IS NULL)
        if (conjuncts.size() >= 2 && rewriteDistributedConjuncts(plannerContext, charVarcharCoercion, conjuncts)) {
            changed = true;
        }

        if (!changed) {
            return predicate;
        }

        return and(conjuncts);
    }

    private static boolean containsDisjunction(Expression expression)
    {
        if (expression instanceof Logical(Logical.Operator operator, List<Expression> terms)) {
            if (operator == OR) {
                return true;
            }
            for (Expression term : terms) {
                if (containsDisjunction(term)) {
                    return true;
                }
            }
        }
        return false;
    }

    private static Expression rewriteDisjunction(PlannerContext plannerContext, CharVarcharCoercion charVarcharCoercion, Expression conjunct)
    {
        if (!(conjunct instanceof Logical logical) || logical.operator() != OR) {
            return conjunct;
        }

        List<Expression> disjuncts = extractDisjuncts(logical);
        boolean hasNullPair = false;
        for (Expression term : disjuncts) {
            if (isAnyNullPair(term)) {
                hasNullPair = true;
                break;
            }
        }
        if (!hasNullPair) {
            return conjunct;
        }

        List<Expression> terms = new ArrayList<>(disjuncts);
        boolean changed = false;

        for (int i = 0; i < terms.size(); i++) {
            if (!(matchComparison(terms.get(i)) instanceof Comparison.Equal(Expression left, Expression right)) ||
                    !isEligibleOperands(plannerContext, charVarcharCoercion, left, right)) {
                continue;
            }
            for (int j = 0; j < terms.size(); j++) {
                if (j != i && isNullPair(terms.get(j), left, right)) {
                    int first = Math.min(i, j);
                    int second = Math.max(i, j);
                    terms.set(first, comparison(plannerContext.getMetadata(), charVarcharCoercion, IDENTICAL, left, right));
                    terms.remove(second);
                    if (j < i) {
                        i--;
                    }
                    changed = true;
                    break;
                }
            }
        }

        if (!changed) {
            return conjunct;
        }

        return or(terms);
    }

    private static boolean rewriteDistributedConjuncts(PlannerContext plannerContext, CharVarcharCoercion charVarcharCoercion, List<Expression> conjuncts)
    {
        int disjunctionCount = 0;
        for (Expression conjunct : conjuncts) {
            if (conjunct instanceof Logical logical && logical.operator() == OR) {
                disjunctionCount++;
            }
        }
        if (disjunctionCount < 2) {
            return false;
        }

        // Stage 1: collect candidate (nullOperand, otherOperand) pairs per disjunction without
        // materializing remaining-term sets.
        List<CnfCandidate> candidates = null;
        Set<OperandPair> pairs = null;

        for (int c = 0; c < conjuncts.size(); c++) {
            if (!(conjuncts.get(c) instanceof Logical logical) || logical.operator() != OR) {
                continue;
            }

            List<Expression> disjuncts = extractDisjuncts(logical);
            Map<Expression, IntArrayList> nullIndicesByOperand = null;
            for (int i = 0; i < disjuncts.size(); i++) {
                if (disjuncts.get(i) instanceof IsNull(Expression nullArg)) {
                    if (nullIndicesByOperand == null) {
                        nullIndicesByOperand = new HashMap<>();
                    }
                    nullIndicesByOperand.computeIfAbsent(nullArg, _ -> new IntArrayList()).add(i);
                }
            }
            if (nullIndicesByOperand == null) {
                continue;
            }

            for (int eqIndex = 0; eqIndex < disjuncts.size(); eqIndex++) {
                if (!(matchComparison(disjuncts.get(eqIndex)) instanceof Comparison.Equal(Expression left, Expression right)) ||
                        left.equals(right)) {
                    continue;
                }

                IntArrayList leftNulls = nullIndicesByOperand.get(left);
                IntArrayList rightNulls = nullIndicesByOperand.get(right);
                if (leftNulls == null && rightNulls == null) {
                    continue;
                }
                // A disjunction containing both `a IS NULL` and `b IS NULL` matches when either
                // side is null, not null-safe equality.
                if (leftNulls != null && rightNulls != null) {
                    continue;
                }
                if (!isEligibleOperands(plannerContext, charVarcharCoercion, left, right)) {
                    continue;
                }

                if (candidates == null) {
                    candidates = new ArrayList<>();
                    pairs = new HashSet<>();
                }

                Expression nullOperand;
                Expression otherOperand;
                IntArrayList nullIndices;
                if (leftNulls != null) {
                    nullOperand = left;
                    otherOperand = right;
                    nullIndices = leftNulls;
                }
                else {
                    nullOperand = right;
                    otherOperand = left;
                    nullIndices = rightNulls;
                }

                OperandPair pair = new OperandPair(nullOperand, otherOperand);
                pairs.add(pair);
                for (int idx = 0; idx < nullIndices.size(); idx++) {
                    candidates.add(new CnfCandidate(c, disjuncts, eqIndex, nullIndices.getInt(idx), left, right, pair));
                }
            }
        }

        if (candidates == null) {
            return false;
        }

        // Stage 2: only build remaining-term sets for candidates whose mirrored pair appears in
        // another conjunct.
        Map<CnfKey, CnfCandidate> pending = null;
        boolean[] consumed = new boolean[conjuncts.size()];
        boolean[] removed = new boolean[conjuncts.size()];
        boolean changed = false;

        for (CnfCandidate candidate : candidates) {
            int c = candidate.conjunctIndex();
            if (consumed[c]) {
                continue;
            }

            OperandPair mirror = candidate.pair().mirror();
            if (!pairs.contains(mirror)) {
                continue;
            }

            List<Expression> disjuncts = candidate.disjuncts();
            ImmutableSet.Builder<Expression> remainingBuilder = ImmutableSet.builder();
            boolean allDeterministic = true;
            for (int k = 0; k < disjuncts.size(); k++) {
                if (k == candidate.eqIndex() || k == candidate.nullIndex()) {
                    continue;
                }
                Expression remainingTerm = disjuncts.get(k);
                if (!isDeterministic(remainingTerm)) {
                    allDeterministic = false;
                    break;
                }
                remainingBuilder.add(remainingTerm);
            }
            if (!allDeterministic) {
                continue;
            }
            Set<Expression> remaining = remainingBuilder.build();

            if (pending == null) {
                pending = new HashMap<>();
            }

            CnfKey partnerKey = new CnfKey(mirror, remaining);
            CnfCandidate partner = pending.get(partnerKey);
            if (partner != null && !consumed[partner.conjunctIndex()]) {
                pending.remove(partnerKey);
                Expression identical = comparison(plannerContext.getMetadata(), charVarcharCoercion, IDENTICAL, partner.left(), partner.right());
                conjuncts.set(partner.conjunctIndex(), replaceWithIdentical(partner.disjuncts(), partner.eqIndex(), partner.nullIndex(), identical));
                consumed[partner.conjunctIndex()] = true;
                consumed[c] = true;
                removed[c] = true;
                changed = true;
            }
            else {
                CnfKey key = new CnfKey(candidate.pair(), remaining);
                CnfCandidate existing = pending.get(key);
                if (existing == null || consumed[existing.conjunctIndex()]) {
                    pending.put(key, candidate);
                }
            }
        }

        if (!changed) {
            return false;
        }

        ImmutableList.Builder<Expression> remainingConjuncts = ImmutableList.builderWithExpectedSize(conjuncts.size());
        for (int c = 0; c < conjuncts.size(); c++) {
            if (!removed[c]) {
                remainingConjuncts.add(conjuncts.get(c));
            }
        }
        conjuncts.clear();
        conjuncts.addAll(remainingConjuncts.build());
        return true;
    }

    private static Expression replaceWithIdentical(List<Expression> disjuncts, int eqIndex, int nullIndex, Expression identical)
    {
        int first = Math.min(eqIndex, nullIndex);
        int second = Math.max(eqIndex, nullIndex);
        ImmutableList.Builder<Expression> terms = ImmutableList.builderWithExpectedSize(disjuncts.size() - 1);
        for (int i = 0; i < disjuncts.size(); i++) {
            if (i == first) {
                terms.add(identical);
            }
            else if (i != second) {
                terms.add(disjuncts.get(i));
            }
        }
        return or(terms.build());
    }

    // The original and rewritten forms differ when exactly one side is null (null vs false),
    // which is equivalent in filter and join predicate context. Constant operands are skipped so
    // SimplifyExpressions can fold `const IS NULL` to a plain `=` or `IS NULL`. Types that
    // declare their own IDENTICAL operator (such as types with NaN, structural types with nested
    // nulls, or plugin types with custom IDENTICAL semantics) are excluded because `=` and
    // `IS NOT DISTINCT FROM` can disagree on non-null values for those types. Both operands must
    // be deterministic and non-failing because `IS NOT DISTINCT FROM` evaluates both sides eagerly
    // without short-circuiting on null.
    private static boolean isEligibleOperands(PlannerContext plannerContext, CharVarcharCoercion charVarcharCoercion, Expression left, Expression right)
    {
        return !(left instanceof Constant) &&
                !(right instanceof Constant) &&
                left.type().getTypeOperatorDeclaration(plannerContext.getTypeOperators()).getIdenticalOperators().isEmpty() &&
                right.type().getTypeOperatorDeclaration(plannerContext.getTypeOperators()).getIdenticalOperators().isEmpty() &&
                isDeterministic(left) &&
                isDeterministic(right) &&
                !mayFail(plannerContext, charVarcharCoercion, left) &&
                !mayFail(plannerContext, charVarcharCoercion, right);
    }

    private static boolean isAnyNullPair(Expression expression)
    {
        if (!(expression instanceof Logical logical) || logical.operator() != AND) {
            return false;
        }
        List<Expression> conjuncts = extractConjuncts(expression);
        return conjuncts.size() == 2 && conjuncts.get(0) instanceof IsNull && conjuncts.get(1) instanceof IsNull;
    }

    private static boolean isNullPair(Expression expression, Expression left, Expression right)
    {
        if (!(expression instanceof Logical logical) || logical.operator() != AND) {
            return false;
        }
        List<Expression> conjuncts = extractConjuncts(expression);
        if (conjuncts.size() != 2 || !(conjuncts.get(0) instanceof IsNull(Expression first)) || !(conjuncts.get(1) instanceof IsNull(Expression second))) {
            return false;
        }
        return (first.equals(left) && second.equals(right)) || (first.equals(right) && second.equals(left));
    }

    private record OperandPair(Expression nullOperand, Expression otherOperand)
    {
        OperandPair mirror()
        {
            return new OperandPair(/* nullOperand= */ otherOperand, /* otherOperand= */ nullOperand);
        }
    }

    private record CnfKey(OperandPair pair, Set<Expression> remainingTerms) {}

    private record CnfCandidate(
            int conjunctIndex,
            List<Expression> disjuncts,
            int eqIndex,
            int nullIndex,
            Expression left,
            Expression right,
            OperandPair pair) {}
}
