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
package io.trino.sql.planner.v2.normalization;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import io.trino.Session;
import io.trino.spi.predicate.TupleDomain;
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.IrUtils;
import io.trino.sql.ir.Logical;
import io.trino.sql.planner.DomainTranslator;
import io.trino.sql.planner.DomainTranslator.ExtractionResult;
import io.trino.sql.planner.InequalityInference;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.rewrite.JoinPredicateSplitter;
import io.trino.sql.planner.rewrite.JoinPredicateSplitter.JoinPredicates;
import io.trino.sql.planner.rewrite.JoinPredicateSplitter.StraddlingConjunct;
import io.trino.sql.planner.rewrite.StoredColumns;
import io.trino.type.CharVarcharCoercion;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.function.Predicate;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.ir.IrExpressions.mayFail;
import static io.trino.sql.ir.IrUtils.combineConjuncts;
import static io.trino.sql.ir.IrUtils.combineDisjuncts;
import static io.trino.sql.ir.IrUtils.extractConjuncts;
import static io.trino.sql.ir.IrUtils.extractDisjuncts;
import static io.trino.sql.ir.Logical.Operator.OR;
import static io.trino.sql.planner.DeterminismEvaluator.isDeterministic;
import static io.trino.sql.planner.SymbolsExtractor.extractUnique;
import static io.trino.sql.planner.rewrite.StoredColumns.storedColumnDomains;
import static io.trino.sql.planner.rewrite.StoredColumns.storedTables;
import static io.trino.sql.planner.v2.normalization.PredicatePlacement.onlyUses;
import static io.trino.util.MoreLists.filteredCopy;
import static java.util.Objects.requireNonNull;

/**
 * Finds conditions for one side of a join that follow from conditions over both of its sides.
 * <p>
 * The conditions over both sides still decide about each pair of rows. What this adds only drops rows of a side that would
 * not be part of any result.
 */
final class JoinSidePredicates
{
    private final PlannerContext plannerContext;
    private final Session session;
    private final CharVarcharCoercion charVarcharCoercion;
    private final ExpressionPipeline expressions;
    private final JoinPredicateSplitter joinSplitter;

    JoinSidePredicates(NormalizationContext context, JoinPredicateSplitter joinSplitter)
    {
        this.plannerContext = context.plannerContext();
        this.session = context.session();
        this.charVarcharCoercion = getCharVarcharCoercion(session);
        this.expressions = context.expressions();
        this.joinSplitter = requireNonNull(joinSplitter, "joinSplitter is null");
    }

    /**
     * Splits a conjunct of an inner join that neither side can evaluate alone
     */
    StraddlingConjunct splitStraddlingConjunct(Expression conjunct, Expression rewritten, PlanNode left, PlanNode right)
    {
        // The domains accept every row the conjunct accepts, so each side can be filtered by the domains of its columns, e.g.
        // (a.x = 1 AND b.y = 2) OR (a.x = 3 AND b.y = 4) OR (a.x = 5 AND b.y = 6) gives a.x IN (1, 3, 5) and b.y IN (2, 4, 6)
        TupleDomain<Symbol> domains = DomainTranslator.getExtractionResult(plannerContext, session, conjunct).tupleDomain();
        TupleDomain<Symbol> leftDomains = storedColumnDomains(domains, left);
        TupleDomain<Symbol> rightDomains = storedColumnDomains(domains, right);
        List<Expression> leftPredicates = new ArrayList<>(sidePredicates(conjunct, left, leftDomains));
        List<Expression> rightPredicates = new ArrayList<>(sidePredicates(conjunct, right, rightDomains));
        List<Expression> joinPredicates = new ArrayList<>();

        Set<Symbol> leftSymbols = ImmutableSet.copyOf(left.getOutputSymbols());
        Set<Symbol> rightSymbols = ImmutableSet.copyOf(right.getOutputSymbols());
        // An OR of both sides can become an AND with terms that use only one side
        for (Expression term : extractConjuncts(expressions.simplify(rewritten))) {
            Set<Symbol> symbols = extractUnique(term);
            if (leftSymbols.containsAll(symbols)) {
                if (!isImplied(term, leftDomains)) {
                    leftPredicates.add(term);
                }
            }
            else if (rightSymbols.containsAll(symbols)) {
                if (!isImplied(term, rightDomains)) {
                    rightPredicates.add(term);
                }
            }
            else {
                joinPredicates.add(term);
            }
        }
        return new StraddlingConjunct(leftPredicates, rightPredicates, joinPredicates);
    }

    /**
     * Returns what a condition that stays in an outer join requires from the rows of its inner side
     */
    List<Expression> innerConditions(Expression conjunct, PlanNode inner)
    {
        if (joinSplitter.isUnsafeToPushDown(conjunct)) {
            return ImmutableList.of();
        }
        // A row of the inner side that fails for every term of an OR has no match
        return tablePredicates(conjunct, inner);
    }

    /**
     * Returns what a conjunct over both sides of a join requires from the rows of one side
     *
     * @param domains the domains that the conjunct has for the columns of the side
     */
    private List<Expression> sidePredicates(Expression conjunct, PlanNode joinSide, TupleDomain<Symbol> domains)
    {
        ImmutableList.Builder<Expression> predicates = ImmutableList.builder();
        TupleDomain<Symbol> remainingDomains = domains;
        for (Expression predicate : tablePredicates(conjunct, joinSide)) {
            if (isImplied(predicate, domains)) {
                continue;
            }
            predicates.add(predicate);
            // Filtering by a domain that follows from the predicate drops no rows, but the estimate would count it as another filter
            TupleDomain<Symbol> impliedDomains = DomainTranslator.getExtractionResult(plannerContext, session, predicate).tupleDomain();
            remainingDomains = remainingDomains.filter((symbol, domain) -> !domain.contains(impliedDomains.getDomain(symbol, symbol.type())));
        }
        return predicates.add(toPredicate(remainingDomains)).build();
    }

    /**
     * Returns what an OR requires from the single tables below a join. A row that passes the OR passes one of its terms, so
     * it also passes the conditions of this term that only use one of the tables, e.g.
     * (a.x = 1 AND a.y = 2 AND b.z = 3) OR (a.x = 4 AND a.y = 5 AND b.z = 6) gives (a.x = 1 AND a.y = 2) OR (a.x = 4 AND a.y = 5).
     * Nothing follows for a table if one of the terms has no condition on it.
     * <p>
     * A condition on several tables of the side is left out. It would stay at a join in the middle, where the estimate counts
     * it in addition to the OR above. As for {@link StoredColumns#storedColumnDomains}, so is a condition on a computed column.
     */
    private List<Expression> tablePredicates(Expression conjunct, PlanNode joinSide)
    {
        if (!(conjunct instanceof Logical disjunction) || disjunction.operator() != OR) {
            return ImmutableList.of();
        }
        List<List<Expression>> terms = extractDisjuncts(disjunction).stream()
                .map(IrUtils::extractConjuncts)
                .collect(toImmutableList());
        ImmutableList.Builder<Expression> predicates = ImmutableList.builder();
        for (PlanNode table : storedTables(joinSide)) {
            Predicate<Expression> usesOnlyTable = onlyUses(table.getOutputSymbols());
            List<Expression> conditions = terms.stream()
                    .map(term -> combineConjuncts(filteredCopy(term, condition -> !extractUnique(condition).isEmpty() && usesOnlyTable.test(condition))))
                    .collect(toImmutableList());
            if (!conditions.contains(TRUE)) {
                predicates.add(expressions.simplify(combineDisjuncts(conditions)));
            }
        }
        return predicates.build();
    }

    /**
     * Whether every row in the domains passes the predicate
     */
    private boolean isImplied(Expression predicate, TupleDomain<Symbol> domains)
    {
        if (domains.isAll()) {
            return false;
        }
        ExtractionResult extraction = DomainTranslator.getExtractionResult(plannerContext, session, predicate);
        return extraction.remainingExpression().equals(TRUE) && extraction.tupleDomain().contains(domains);
    }

    /**
     * Returns the bounds of columns that follow from comparisons with other columns
     */
    private TupleDomain<Symbol> inferBounds(Expression... predicates)
    {
        List<Expression> conjuncts = extractConjuncts(combineConjuncts(predicates)).stream()
                .filter(conjunct -> isDeterministic(conjunct) && !mayFail(plannerContext, charVarcharCoercion, conjunct))
                .collect(toImmutableList());
        return InequalityInference.inferBounds(plannerContext, session, conjuncts);
    }

    /**
     * Adds the bounds that the columns of one side have because of comparisons with columns of the other side
     */
    JoinPredicates addBounds(
            JoinNode join,
            JoinPredicates predicates,
            Expression leftEffectivePredicate,
            Expression rightEffectivePredicate,
            Expression joinPredicate,
            Expression inheritedPredicate)
    {
        TupleDomain<Symbol> bounds = switch (join.getType()) {
            case INNER -> inferBounds(leftEffectivePredicate, rightEffectivePredicate, joinPredicate, inheritedPredicate);
            // What the outer side is filtered by holds for the matches as well
            case LEFT, LEFT_MARK, LEFT_SEMI, LEFT_ANTI -> inferBounds(leftEffectivePredicate, rightEffectivePredicate, joinPredicate, predicates.left());
            case RIGHT, RIGHT_MARK, RIGHT_SEMI, RIGHT_ANTI -> inferBounds(leftEffectivePredicate, rightEffectivePredicate, joinPredicate, predicates.right());
            case FULL -> TupleDomain.all();
        };
        // Only the matches of an outer join pass its condition
        Expression left = switch (join.getType()) {
            case INNER, RIGHT, RIGHT_MARK, RIGHT_SEMI, RIGHT_ANTI -> addBounds(predicates.left(), bounds, leftEffectivePredicate, join.getLeft());
            case LEFT, LEFT_MARK, LEFT_SEMI, LEFT_ANTI, FULL -> predicates.left();
        };
        Expression right = switch (join.getType()) {
            case INNER, LEFT, LEFT_MARK, LEFT_SEMI, LEFT_ANTI -> addBounds(predicates.right(), bounds, rightEffectivePredicate, join.getRight());
            case RIGHT, RIGHT_MARK, RIGHT_SEMI, RIGHT_ANTI, FULL -> predicates.right();
        };
        return new JoinPredicates(left, right, predicates.join(), predicates.postJoin());
    }

    /**
     * Adds the bounds that a join side only has because of the other side
     */
    private Expression addBounds(Expression predicate, TupleDomain<Symbol> bounds, Expression effectivePredicate, PlanNode joinSide)
    {
        TupleDomain<Symbol> newBounds = storedColumnDomains(bounds, joinSide);
        if (newBounds.isAll()) {
            return predicate;
        }
        TupleDomain<Symbol> ownBounds = inferBounds(effectivePredicate, predicate);
        return combineConjuncts(predicate, toPredicate(newBounds.filter((symbol, domain) -> !domain.contains(ownBounds.getDomain(symbol, symbol.type())))));
    }

    private Expression toPredicate(TupleDomain<Symbol> domains)
    {
        if (domains.isAll()) {
            return TRUE;
        }
        return new DomainTranslator(plannerContext.getMetadata()).toPredicate(charVarcharCoercion, domains);
    }
}
