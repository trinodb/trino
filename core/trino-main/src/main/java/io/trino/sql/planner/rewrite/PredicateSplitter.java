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
import io.trino.Session;
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.Expression;
import io.trino.sql.planner.EqualityInference;
import io.trino.sql.planner.EqualityInference.EqualityPartition;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.type.CharVarcharCoercion;

import java.util.Set;
import java.util.function.Predicate;
import java.util.stream.Stream;

import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.sql.ir.IrUtils.combineConjuncts;
import static io.trino.sql.ir.IrUtils.extractConjuncts;
import static io.trino.sql.ir.IrUtils.filterDeterministicConjuncts;
import static io.trino.sql.planner.DeterminismEvaluator.isDeterministic;
import static io.trino.sql.planner.EqualityInference.extractDistinguishingSymbols;
import static io.trino.sql.planner.SymbolsExtractor.extractUnique;
import static java.util.Objects.requireNonNull;

/**
 * Splits a predicate over the output of a plan node into the predicates that the sources of the node can apply, and the
 * rest, which has to stay above it. This only decides where a predicate can go. Moving it is up to the caller.
 * <p>
 * These splits also move conjuncts that can fail, while {@link JoinPredicateSplitter#splitInnerJoin} holds them back if the
 * join can drop rows.
 */
public final class PredicateSplitter
{
    private final PlannerContext plannerContext;
    private final CharVarcharCoercion charVarcharCoercion;

    public PredicateSplitter(PlannerContext plannerContext, Session session)
    {
        this.plannerContext = requireNonNull(plannerContext, "plannerContext is null");
        this.charVarcharCoercion = getCharVarcharCoercion(session);
    }

    /**
     * Splits the predicate over an aggregation without an empty grouping set. The source can apply what only uses the
     * grouping keys.
     */
    public SplitPredicate splitAtAggregation(AggregationNode node, Expression predicate)
    {
        checkArgument(!node.hasEmptyGroupingSet(), "aggregation returns a row for an empty grouping set");
        Set<Symbol> groupingKeys = ImmutableSet.copyOf(node.getGroupingKeys());
        return splitByScope(
                predicate,
                groupingKeys,
                // aggregation operator synthesizes outputs for group ids corresponding to the global grouping set (i.e., ()), so we
                // need to preserve any predicates that evaluate the group id to run after the aggregation
                // TODO: we should be able to infer if conditions on grouping() correspond to global grouping sets to determine whether
                // we need to do this for each specific case
                conjunct -> node.getGroupIdSymbol().isPresent() && extractUnique(conjunct).contains(node.getGroupIdSymbol().get()),
                // 0.0 and -0.0 share a group, so a conjunct that tells them apart, as 1 / k does,
                // must see the key of the group rather than the key of each input row.
                // Other types whose equal values differ are left as they were.
                conjunct -> extractDistinguishingSymbols(conjunct).stream()
                        .filter(groupingKeys::contains)
                        .noneMatch(symbol -> symbol.type().equals(DOUBLE) || symbol.type().equals(REAL)));
    }

    /**
     * Splits the predicate over a node that returns none or all of the rows with the same values in some columns of its
     * source, like the replicated columns of an unnest.
     *
     * @param scope the columns that a predicate below the node can use
     */
    public SplitPredicate splitByScope(Expression predicate, Set<Symbol> scope)
    {
        return splitByScope(predicate, scope, _ -> false, _ -> true);
    }

    /**
     * @param mustStay tells which conjuncts cannot move, even if they only use the scope
     * @param canApplyBelow tells whether a conjunct written in terms of the scope has the same result below the node
     */
    private SplitPredicate splitByScope(Expression predicate, Set<Symbol> scope, Predicate<Expression> mustStay, Predicate<Expression> canApplyBelow)
    {
        ImmutableList.Builder<Expression> below = ImmutableList.builder();
        ImmutableList.Builder<Expression> above = ImmutableList.builder();

        extractConjuncts(predicate).stream()
                .filter(conjunct -> !isDeterministic(conjunct))
                .forEach(above::add);

        EqualityInference inference = inferEqualities(predicate);
        EqualityPartition equalities = inference.generateEqualitiesPartitionedBy(scope);
        equalities.scopeEqualities().forEach(equality -> {
            if (canApplyBelow.test(equality)) {
                below.add(equality);
            }
            else {
                above.add(equality);
            }
        });
        above.addAll(equalities.scopeComplementEqualities());
        above.addAll(equalities.scopeStraddlingEqualities());

        nonInferrableConjuncts(filterDeterministicConjuncts(predicate)).forEach(conjunct -> {
            Expression rewritten = mustStay.test(conjunct) ? null : inference.rewrite(conjunct, scope);
            if (rewritten != null && canApplyBelow.test(rewritten)) {
                below.add(rewritten);
            }
            else {
                above.add(conjunct);
            }
        });
        return new SplitPredicate(combineConjuncts(below.build()), combineConjuncts(above.build()));
    }

    /**
     * Splits the predicate over a semi join that returns each row of its source once, with or without a match. Because of
     * that, a random conjunct can move to the source as well.
     */
    public SplitPredicate splitMarkingSemiJoin(Expression predicate, Set<Symbol> sourceSymbols)
    {
        // TODO: see if there are predicates that can be inferred from the semi join output
        ImmutableList.Builder<Expression> below = ImmutableList.builder();
        ImmutableList.Builder<Expression> above = ImmutableList.builder();

        EqualityInference inference = inferEqualities(predicate);
        nonInferrableConjuncts(predicate).forEach(conjunct -> {
            Expression rewritten = inference.rewrite(conjunct, sourceSymbols);
            if (rewritten != null) {
                below.add(rewritten);
            }
            else {
                above.add(conjunct);
            }
        });

        EqualityPartition equalities = inference.generateEqualitiesPartitionedBy(sourceSymbols);
        below.addAll(equalities.scopeEqualities());
        above.addAll(equalities.scopeComplementEqualities());
        above.addAll(equalities.scopeStraddlingEqualities());
        return new SplitPredicate(combineConjuncts(below.build()), combineConjuncts(above.build()));
    }

    private EqualityInference inferEqualities(Expression... predicates)
    {
        return new EqualityInference(plannerContext, charVarcharCoercion, predicates);
    }

    private Stream<Expression> nonInferrableConjuncts(Expression predicate)
    {
        return EqualityInference.nonInferrableConjuncts(plannerContext, charVarcharCoercion, predicate);
    }

    /**
     * @param below the predicate for the rows of the source
     * @param above the predicate that stays above the node
     */
    public record SplitPredicate(Expression below, Expression above)
    {
        public SplitPredicate
        {
            requireNonNull(below, "below is null");
            requireNonNull(above, "above is null");
        }
    }
}
