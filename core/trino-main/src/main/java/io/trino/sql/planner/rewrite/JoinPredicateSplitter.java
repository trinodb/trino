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
package io.trino.sql.planner.rewrite;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Sets;
import io.trino.Session;
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.IrExpressions;
import io.trino.sql.ir.IrExpressions.Comparison;
import io.trino.sql.planner.EqualityInference;
import io.trino.sql.planner.EqualityInference.EqualityPartition;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.JoinNode.EquiJoinClause;
import io.trino.sql.planner.plan.SemiJoinNode;
import io.trino.type.CharVarcharCoercion;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Stream;

import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.SystemSessionProperties.isUnsafePushdownAllowed;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.IrExpressions.comparison;
import static io.trino.sql.ir.IrUtils.combineConjuncts;
import static io.trino.sql.ir.IrUtils.extractConjuncts;
import static io.trino.sql.ir.IrUtils.filterConjuncts;
import static io.trino.sql.ir.IrUtils.filterDeterministicConjuncts;
import static io.trino.sql.planner.DeterminismEvaluator.isDeterministic;
import static io.trino.sql.planner.SymbolsExtractor.extractUnique;
import static java.util.Objects.requireNonNull;

/**
 * Splits the predicate above a join and the condition of the join into the predicates that each side can apply, and what is
 * left for the join. The equalities between the sides also carry a predicate from one side to the other. This only decides
 * where a predicate can go. Moving it is up to the caller.
 * <p>
 * An effective predicate is what already holds for all rows of a side. It is not repeated for that side.
 */
public final class JoinPredicateSplitter
{
    private final PlannerContext plannerContext;
    private final CharVarcharCoercion charVarcharCoercion;
    private final boolean allowUnsafePushdown;

    public JoinPredicateSplitter(PlannerContext plannerContext, Session session)
    {
        this.plannerContext = requireNonNull(plannerContext, "plannerContext is null");
        this.charVarcharCoercion = getCharVarcharCoercion(session);
        this.allowUnsafePushdown = isUnsafePushdownAllowed(session);
    }

    /**
     * Returns the criteria and the filter of the join as one predicate
     */
    public Expression extractJoinPredicate(JoinNode join)
    {
        ImmutableList.Builder<Expression> conjuncts = ImmutableList.builder();
        for (EquiJoinClause clause : join.getCriteria()) {
            conjuncts.add(clause.toExpression(plannerContext.getMetadata(), charVarcharCoercion));
        }
        join.getFilter().ifPresent(conjuncts::add);
        return combineConjuncts(conjuncts.build());
    }

    /**
     * Whether evaluating the expression for more rows than the query asks for could fail a query that should succeed
     */
    public boolean isUnsafeToPushDown(Expression expression)
    {
        return !allowUnsafePushdown && mayFail(expression);
    }

    /**
     * Whether the comparison has one side of the join on each of its sides
     */
    public static boolean comparesJoinSides(Comparison comparison, Collection<Symbol> leftSymbols, Collection<Symbol> rightSymbols)
    {
        Set<Symbol> first = extractUnique(comparison.left());
        Set<Symbol> second = extractUnique(comparison.right());
        if (first.isEmpty() || second.isEmpty()) {
            return false;
        }
        return (leftSymbols.containsAll(first) && rightSymbols.containsAll(second)) ||
                (rightSymbols.containsAll(first) && leftSymbols.containsAll(second));
    }

    /**
     * Splits the predicates of an inner join.
     */
    public JoinPredicates splitInnerJoin(
            Expression inheritedPredicate,
            Expression leftEffectivePredicate,
            Expression rightEffectivePredicate,
            Expression joinPredicate,
            Collection<Symbol> leftSymbols,
            Collection<Symbol> rightSymbols)
    {
        return splitInnerJoin(
                inheritedPredicate,
                leftEffectivePredicate,
                rightEffectivePredicate,
                joinPredicate,
                leftSymbols,
                rightSymbols,
                (_, rewritten) -> new StraddlingConjunct(ImmutableList.of(), ImmutableList.of(), ImmutableList.of(rewritten)));
    }

    /**
     * Splits the predicates of an inner join.
     *
     * @param straddlingSplitter splits a conjunct that neither side can evaluate alone
     */
    public JoinPredicates splitInnerJoin(
            Expression inheritedPredicate,
            Expression leftEffectivePredicate,
            Expression rightEffectivePredicate,
            Expression joinPredicate,
            Collection<Symbol> leftSymbols,
            Collection<Symbol> rightSymbols,
            StraddlingConjunctSplitter straddlingSplitter)
    {
        checkArgument(leftSymbols.containsAll(extractUnique(leftEffectivePredicate)), "leftEffectivePredicate must only contain symbols from leftSymbols");
        checkArgument(rightSymbols.containsAll(extractUnique(rightEffectivePredicate)), "rightEffectivePredicate must only contain symbols from rightSymbols");

        List<Expression> nonDeterministic = new ArrayList<>();
        List<Expression> candidates = new ArrayList<>();
        List<Expression> residuals = new ArrayList<>();
        List<Expression> unsafe = new ArrayList<>();
        for (Expression predicate : List.of(joinPredicate, inheritedPredicate)) {
            for (Expression conjunct : extractConjuncts(predicate)) {
                if (!isDeterministic(conjunct)) {
                    nonDeterministic.add(conjunct);
                }
                // Unsafe pushdown keeps may-fail conjuncts in their original position
                else if (isUnsafeToPushDown(conjunct)) {
                    unsafe.add(conjunct);
                }
                else if (isInferenceCandidate(conjunct)) {
                    candidates.add(conjunct);
                }
                else {
                    residuals.add(conjunct);
                }
            }
        }

        List<Expression> leftCandidates = new ArrayList<>();
        List<Expression> leftResiduals = new ArrayList<>();
        classifyEffectivePredicate(leftEffectivePredicate, leftCandidates, leftResiduals);

        List<Expression> rightCandidates = new ArrayList<>();
        List<Expression> rightResiduals = new ArrayList<>();
        classifyEffectivePredicate(rightEffectivePredicate, rightCandidates, rightResiduals);

        Set<Symbol> leftScope = ImmutableSet.copyOf(leftSymbols);
        Set<Symbol> rightScope = ImmutableSet.copyOf(rightSymbols);
        Set<Symbol> joinScope = Sets.union(leftScope, rightScope);

        EqualityInference allInference = inferEqualities(ImmutableList.<Expression>builder()
                .addAll(candidates)
                .addAll(leftCandidates)
                .addAll(rightCandidates)
                .build());
        EqualityInference inferenceWithoutLeft = allInference;
        if (!leftCandidates.isEmpty()) {
            inferenceWithoutLeft = inferEqualities(ImmutableList.<Expression>builder()
                    .addAll(candidates)
                    .addAll(rightCandidates)
                    .build());
        }
        EqualityInference inferenceWithoutRight = allInference;
        if (!rightCandidates.isEmpty()) {
            inferenceWithoutRight = inferEqualities(ImmutableList.<Expression>builder()
                    .addAll(candidates)
                    .addAll(leftCandidates)
                    .build());
        }

        ImmutableList.Builder<Expression> leftConjuncts = ImmutableList.<Expression>builder()
                .addAll(inferenceWithoutLeft.generateScopeEqualities(leftScope));
        rewriteAll(rightResiduals.stream(), allInference, leftScope).forEach(leftConjuncts::add);

        ImmutableList.Builder<Expression> rightConjuncts = ImmutableList.<Expression>builder()
                .addAll(inferenceWithoutRight.generateScopeEqualities(rightScope));
        rewriteAll(leftResiduals.stream(), allInference, rightScope).forEach(rightConjuncts::add);

        ImmutableList.Builder<Expression> joinConjuncts = ImmutableList.<Expression>builder()
                .addAll(allInference.generateEqualitiesPartitionedBy(leftScope).scopeStraddlingEqualities())
                .addAll(nonDeterministic);

        for (Expression conjunct : residuals) {
            Expression left = allInference.rewrite(conjunct, leftScope);
            if (left != null) {
                leftConjuncts.add(left);
            }
            Expression right = allInference.rewrite(conjunct, rightScope);
            if (right != null) {
                rightConjuncts.add(right);
            }
            // The join only has to evaluate what neither side can
            if (left == null && right == null) {
                StraddlingConjunct split = straddlingSplitter.split(conjunct, allInference.rewrite(conjunct, joinScope));
                leftConjuncts.addAll(split.left());
                rightConjuncts.addAll(split.right());
                joinConjuncts.addAll(split.join());
            }
        }

        // A conjunct that can fail must not run for rows that the join would drop, so it moves only if the join has no condition
        boolean joinDropsRows = !combineConjuncts(joinConjuncts.build()).equals(TRUE);
        for (Expression conjunct : unsafe) {
            Expression left = null;
            Expression right = null;
            if (!joinDropsRows) {
                left = allInference.rewrite(conjunct, leftScope);
                if (left != null) {
                    leftConjuncts.add(left);
                }
                right = allInference.rewrite(conjunct, rightScope);
                if (right != null) {
                    rightConjuncts.add(right);
                }
            }
            if (left == null && right == null) {
                joinConjuncts.add(allInference.rewrite(conjunct, joinScope));
                joinDropsRows = true;
            }
        }

        return new JoinPredicates(
                combineConjuncts(leftConjuncts.build()),
                combineConjuncts(rightConjuncts.build()),
                combineConjuncts(joinConjuncts.build()),
                TRUE);
    }

    /**
     * Splits the predicates of a join that returns all rows of its outer side, which is the left side of the result.
     */
    public JoinPredicates splitOuterJoin(
            Expression inheritedPredicate,
            Expression outerEffectivePredicate,
            Expression innerEffectivePredicate,
            Expression joinPredicate,
            Collection<Symbol> outerSymbols,
            Collection<Symbol> innerSymbols)
    {
        return splitOuterJoin(inheritedPredicate, outerEffectivePredicate, innerEffectivePredicate, joinPredicate, outerSymbols, innerSymbols, _ -> ImmutableList.of());
    }

    /**
     * Splits the predicates of a join that returns all rows of its outer side, which is the left side of the result.
     *
     * @param innerConditions returns what a conjunct that stays in the join requires from the rows of the inner side
     */
    public JoinPredicates splitOuterJoin(
            Expression inheritedPredicate,
            Expression outerEffectivePredicate,
            Expression innerEffectivePredicate,
            Expression joinPredicate,
            Collection<Symbol> outerSymbols,
            Collection<Symbol> innerSymbols,
            Function<Expression, List<Expression>> innerConditions)
    {
        checkArgument(outerSymbols.containsAll(extractUnique(outerEffectivePredicate)), "outerEffectivePredicate must only contain symbols from outerSymbols");
        checkArgument(innerSymbols.containsAll(extractUnique(innerEffectivePredicate)), "innerEffectivePredicate must only contain symbols from innerSymbols");

        ImmutableList.Builder<Expression> outerConjuncts = ImmutableList.builder();
        ImmutableList.Builder<Expression> innerConjuncts = ImmutableList.builder();
        ImmutableList.Builder<Expression> joinConjuncts = ImmutableList.builder();
        ImmutableList.Builder<Expression> postJoinConjuncts = ImmutableList.builder();

        // Strip out non-deterministic conjuncts
        extractConjuncts(inheritedPredicate).stream()
                .filter(conjunct -> !isDeterministic(conjunct))
                .forEach(postJoinConjuncts::add);
        extractConjuncts(joinPredicate).stream()
                .filter(conjunct -> !isDeterministic(conjunct))
                .forEach(joinConjuncts::add);
        inheritedPredicate = filterDeterministicConjuncts(inheritedPredicate);
        outerEffectivePredicate = filterDeterministicConjuncts(outerEffectivePredicate);
        innerEffectivePredicate = filterDeterministicConjuncts(innerEffectivePredicate);
        joinPredicate = filterDeterministicConjuncts(joinPredicate);

        Set<Symbol> outerScope = ImmutableSet.copyOf(outerSymbols);
        Set<Symbol> innerScope = ImmutableSet.copyOf(innerSymbols);

        EqualityPartition inheritedEqualities = inferEqualities(inheritedPredicate).generateEqualitiesPartitionedBy(outerScope);
        Expression outerEqualities = combineConjuncts(inheritedEqualities.scopeEqualities());
        EqualityInference outerInference = inferEqualities(inheritedPredicate, outerEffectivePredicate);
        EqualityInference matchInference = inferEqualities(outerEqualities, outerEffectivePredicate, innerEffectivePredicate, joinPredicate);

        // Push outer and join equalities into the inner side. For example:
        // SELECT * FROM nation LEFT OUTER JOIN region ON nation.regionkey = region.regionkey and nation.name = region.name WHERE nation.name = 'blah'
        EqualityInference matchInferenceWithoutInner = inferEqualities(outerEqualities, outerEffectivePredicate, joinPredicate);
        innerConjuncts.addAll(matchInferenceWithoutInner.generateScopeEqualities(innerScope));

        // TODO: we can further improve simplifying the equalities by considering other relationships from the outer side
        EqualityPartition joinEqualities = inferEqualities(joinPredicate).generateEqualitiesPartitionedBy(innerScope);
        innerConjuncts.addAll(joinEqualities.scopeEqualities());
        joinConjuncts.addAll(joinEqualities.scopeComplementEqualities());
        joinConjuncts.addAll(joinEqualities.scopeStraddlingEqualities());

        outerConjuncts.addAll(inheritedEqualities.scopeEqualities());
        postJoinConjuncts.addAll(inheritedEqualities.scopeComplementEqualities());
        postJoinConjuncts.addAll(inheritedEqualities.scopeStraddlingEqualities());

        nonInferrableConjuncts(inheritedPredicate).forEach(conjunct -> {
            Expression outer = outerInference.rewrite(conjunct, outerScope);
            if (outer == null) {
                postJoinConjuncts.add(conjunct);
                return;
            }
            outerConjuncts.add(outer);
            // The inner side can only use a conjunct that filters the outer side, because the others also see the rows of nulls
            Expression inner = matchInference.rewrite(outer, innerScope);
            if (inner != null) {
                innerConjuncts.add(inner);
            }
        });

        rewriteAll(nonInferrableConjuncts(outerEffectivePredicate), matchInference, innerScope).forEach(innerConjuncts::add);

        nonInferrableConjuncts(joinPredicate).forEach(conjunct -> {
            Expression inner = matchInference.rewrite(conjunct, innerScope);
            if (inner != null) {
                innerConjuncts.add(inner);
            }
            else {
                joinConjuncts.add(conjunct);
                innerConjuncts.addAll(innerConditions.apply(conjunct));
            }
        });

        return new JoinPredicates(
                combineConjuncts(outerConjuncts.build()),
                combineConjuncts(innerConjuncts.build()),
                combineConjuncts(joinConjuncts.build()),
                combineConjuncts(postJoinConjuncts.build()));
    }

    /**
     * Splits the predicates of a semi or anti join that only returns columns of its outer side.
     */
    public JoinPredicates splitSemiOrAntiJoin(
            Expression inheritedPredicate,
            Expression outerEffectivePredicate,
            Expression innerEffectivePredicate,
            Expression joinPredicate,
            Collection<Symbol> outerSymbols,
            Collection<Symbol> innerSymbols)
    {
        return splitSemiOrAntiJoin(inheritedPredicate, outerEffectivePredicate, innerEffectivePredicate, joinPredicate, outerSymbols, innerSymbols, _ -> ImmutableList.of());
    }

    /**
     * Splits the predicates of a semi or anti join like the ones of an outer join, except for conjuncts that may fail. They
     * stay where they are, so that they are evaluated for the same rows as before.
     *
     * @param innerConditions returns what a conjunct that stays in the join requires from the rows of the inner side
     */
    public JoinPredicates splitSemiOrAntiJoin(
            Expression inheritedPredicate,
            Expression outerEffectivePredicate,
            Expression innerEffectivePredicate,
            Expression joinPredicate,
            Collection<Symbol> outerSymbols,
            Collection<Symbol> innerSymbols,
            Function<Expression, List<Expression>> innerConditions)
    {
        JoinPredicates split = splitOuterJoin(
                safeConjuncts(inheritedPredicate),
                safeConjuncts(outerEffectivePredicate),
                safeConjuncts(innerEffectivePredicate),
                safeConjuncts(joinPredicate),
                outerSymbols,
                innerSymbols,
                innerConditions);
        return new JoinPredicates(
                split.left(),
                split.right(),
                combineConjuncts(split.join(), filterConjuncts(joinPredicate, this::isUnsafeToPushDown)),
                combineConjuncts(split.postJoin(), filterConjuncts(inheritedPredicate, this::isUnsafeToPushDown)));
    }

    private Expression safeConjuncts(Expression predicate)
    {
        return filterConjuncts(predicate, conjunct -> !isUnsafeToPushDown(conjunct));
    }

    /**
     * Splits the predicate over a semi join that requires a match. The left side of the result is the source, and the right
     * side is the filtering source.
     */
    public JoinPredicates splitFilteringSemiJoin(
            SemiJoinNode node,
            Expression inheritedPredicate,
            Expression sourceEffectivePredicate,
            Expression filteringSourceEffectivePredicate)
    {
        Expression deterministicInheritedPredicate = filterDeterministicConjuncts(inheritedPredicate);
        sourceEffectivePredicate = filterDeterministicConjuncts(sourceEffectivePredicate);
        filteringSourceEffectivePredicate = filterDeterministicConjuncts(filteringSourceEffectivePredicate);
        Expression joinPredicate = comparison(
                plannerContext.getMetadata(),
                charVarcharCoercion,
                EQUAL,
                node.getSourceJoinSymbol().toSymbolReference(),
                node.getFilteringSourceJoinSymbol().toSymbolReference());

        ImmutableList.Builder<Expression> sourceConjuncts = ImmutableList.builder();
        ImmutableList.Builder<Expression> filteringSourceConjuncts = ImmutableList.builder();
        ImmutableList.Builder<Expression> postJoinConjuncts = ImmutableList.builder();

        Set<Symbol> sourceScope = ImmutableSet.copyOf(node.getSource().getOutputSymbols());
        Set<Symbol> filteringSourceScope = ImmutableSet.copyOf(node.getFilteringSource().getOutputSymbols());

        EqualityInference allInference = inferEqualities(deterministicInheritedPredicate, sourceEffectivePredicate, filteringSourceEffectivePredicate, joinPredicate);
        EqualityInference inferenceWithoutSource = inferEqualities(deterministicInheritedPredicate, filteringSourceEffectivePredicate, joinPredicate);
        EqualityInference inferenceWithoutFilteringSource = inferEqualities(deterministicInheritedPredicate, sourceEffectivePredicate, joinPredicate);

        // Since each source row is reflected exactly once in the output, ok to push non-deterministic predicates down
        nonInferrableConjuncts(inheritedPredicate).forEach(conjunct -> {
            Expression source = allInference.rewrite(conjunct, sourceScope);
            if (source != null) {
                sourceConjuncts.add(source);
            }
            else {
                postJoinConjuncts.add(conjunct);
            }
        });

        // We cannot push non-deterministic predicates to filtering side. Each filtering side row have to be
        // logically reevaluated for each source row.
        rewriteAll(nonInferrableConjuncts(deterministicInheritedPredicate), allInference, filteringSourceScope).forEach(filteringSourceConjuncts::add);

        // Move the effective predicate of each side to the other one
        rewriteAll(nonInferrableConjuncts(filteringSourceEffectivePredicate), allInference, sourceScope).forEach(sourceConjuncts::add);
        rewriteAll(nonInferrableConjuncts(sourceEffectivePredicate), allInference, filteringSourceScope).forEach(filteringSourceConjuncts::add);

        // Add equalities from the inference back in
        sourceConjuncts.addAll(inferenceWithoutSource.generateScopeEqualities(sourceScope));
        filteringSourceConjuncts.addAll(inferenceWithoutFilteringSource.generateScopeEqualities(filteringSourceScope));

        return new JoinPredicates(
                combineConjuncts(sourceConjuncts.build()),
                combineConjuncts(filteringSourceConjuncts.build()),
                joinPredicate,
                combineConjuncts(postJoinConjuncts.build()));
    }

    private void classifyEffectivePredicate(Expression predicate, List<Expression> candidates, List<Expression> residuals)
    {
        for (Expression conjunct : extractConjuncts(predicate)) {
            if (mayFail(conjunct) || !isDeterministic(conjunct)) {
                continue;
            }
            if (isInferenceCandidate(conjunct)) {
                candidates.add(conjunct);
            }
            else {
                residuals.add(conjunct);
            }
        }
    }

    /**
     * Returns the conjuncts that can be written in terms of the scope
     */
    private static Stream<Expression> rewriteAll(Stream<Expression> conjuncts, EqualityInference inference, Set<Symbol> scope)
    {
        return conjuncts
                .map(conjunct -> inference.rewrite(conjunct, scope))
                .filter(Objects::nonNull);
    }

    private EqualityInference inferEqualities(Expression... predicates)
    {
        return new EqualityInference(plannerContext, charVarcharCoercion, predicates);
    }

    private EqualityInference inferEqualities(Collection<Expression> predicates)
    {
        return new EqualityInference(plannerContext, charVarcharCoercion, predicates);
    }

    private Stream<Expression> nonInferrableConjuncts(Expression predicate)
    {
        return EqualityInference.nonInferrableConjuncts(plannerContext, charVarcharCoercion, predicate);
    }

    private boolean isInferenceCandidate(Expression expression)
    {
        return EqualityInference.isInferenceCandidate(plannerContext, charVarcharCoercion, expression);
    }

    private boolean mayFail(Expression expression)
    {
        return IrExpressions.mayFail(plannerContext, charVarcharCoercion, expression);
    }

    /**
     * Splits a conjunct of an inner join that uses columns of both sides
     */
    @FunctionalInterface
    public interface StraddlingConjunctSplitter
    {
        /**
         * @param rewritten the conjunct in the columns that the equalities of the join prefer
         */
        StraddlingConjunct split(Expression conjunct, Expression rewritten);
    }

    /**
     * @param left what the conjunct requires from the rows of the left side
     * @param right what the conjunct requires from the rows of the right side
     * @param join what the join has to evaluate
     */
    public record StraddlingConjunct(List<Expression> left, List<Expression> right, List<Expression> join)
    {
        public StraddlingConjunct
        {
            left = ImmutableList.copyOf(left);
            right = ImmutableList.copyOf(right);
            join = ImmutableList.copyOf(join);
        }
    }

    /**
     * @param left the predicate for the rows of the left side
     * @param right the predicate for the rows of the right side
     * @param join the condition of the join
     * @param postJoin the predicate that stays above the join
     */
    public record JoinPredicates(Expression left, Expression right, Expression join, Expression postJoin)
    {
        public JoinPredicates
        {
            requireNonNull(left, "left is null");
            requireNonNull(right, "right is null");
            requireNonNull(join, "join is null");
            requireNonNull(postJoin, "postJoin is null");
        }

        public JoinPredicates swapSides()
        {
            return new JoinPredicates(right, left, join, postJoin);
        }
    }
}
