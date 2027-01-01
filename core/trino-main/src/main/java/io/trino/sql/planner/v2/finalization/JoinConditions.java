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
package io.trino.sql.planner.v2.finalization;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import io.trino.Session;
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.IrExpressions.Comparison;
import io.trino.sql.ir.IrExpressions.Comparison.Equal;
import io.trino.sql.ir.IrExpressions.Comparison.Identical;
import io.trino.sql.ir.IrExpressions.Comparison.LessThan;
import io.trino.sql.ir.IrExpressions.Comparison.LessThanOrEqual;
import io.trino.sql.ir.IrExpressions.Comparison.NotEqual;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolAllocator;
import io.trino.sql.planner.SymbolsExtractor;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.JoinNode.EquiJoinClause;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.collect.Sets.intersection;
import static com.google.common.collect.Sets.union;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.ir.IrExpressions.comparison;
import static io.trino.sql.ir.IrExpressions.matchComparison;
import static io.trino.sql.ir.IrUtils.combineConjuncts;
import static io.trino.sql.ir.IrUtils.extractConjuncts;
import static io.trino.sql.planner.DeterminismEvaluator.isDeterministic;
import static io.trino.sql.planner.SymbolsExtractor.extractUnique;
import static io.trino.sql.planner.plan.ChildReplacer.replaceChildren;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.v2.analysis.ExpressionFailure.isUnsafeToPushDown;
import static io.trino.sql.planner.v2.normalization.ProjectionCleanup.mergeProjections;
import static java.util.Objects.requireNonNull;

/**
 * Computes what a join condition compares below the join.
 * <p>
 * A join can only use an equality as a key if it compares columns. An inequality can only look up a range of the sorted
 * build side, or become a dynamic filter, if the build side of it is a column. The search decides which tables are on
 * which side of a join, so this has to come after it.
 * <p>
 * An equality that may fail, like one with a cast of a string to a number, stays in the condition if the join has a key.
 * The join then only evaluates the condition for rows with the same key, while below the join, an operand could fail for
 * any row. Without another key, a join compares all rows of both sides anyway, and is much faster with keys, so all of its
 * equalities become keys then, like in the default optimizer. The operand of an inequality is always computed below the join,
 * also like in the default optimizer, because a lookup in the sorted build side and a dynamic filter are worth more than an
 * error that depends on which side is the build side.
 */
final class JoinConditions
{
    private final PlannerContext plannerContext;
    private final Session session;
    private final SymbolAllocator symbolAllocator;
    private final PlanNodeIdAllocator idAllocator;

    JoinConditions(PlannerContext plannerContext, Session session, SymbolAllocator symbolAllocator, PlanNodeIdAllocator idAllocator)
    {
        this.plannerContext = requireNonNull(plannerContext, "plannerContext is null");
        this.session = requireNonNull(session, "session is null");
        this.symbolAllocator = requireNonNull(symbolAllocator, "symbolAllocator is null");
        this.idAllocator = requireNonNull(idAllocator, "idAllocator is null");
    }

    PlanNode projectOperands(PlanNode node)
    {
        PlanNode result = replaceChildren(node, node.getSources().stream()
                .map(this::projectOperands)
                .collect(toImmutableList()));
        return switch (result) {
            // Above an outer join, an operand has to be computed from the nulls that the join adds
            case FilterNode filter when filter.getSource() instanceof JoinNode join && join.getType() == INNER -> projectOperands(filter, join);
            // A semi join would compute the operands for rows without a match, where they can fail
            case JoinNode join when join.getFilter().isPresent() && !join.getType().isSemiOrAnti() -> projectOperands(join, join.getFilter().get());
            default -> result;
        };
    }

    private PlanNode projectOperands(FilterNode filter, JoinNode join)
    {
        Operands operands = new Operands(join, !join.getCriteria().isEmpty() || join.getFilter().isPresent());
        Expression predicate = operands.project(filter.getPredicate());
        if (operands.isEmpty()) {
            return filter;
        }
        PlanNode source = operands.join(extractUnique(predicate), join.getFilter());
        if (!predicate.equals(TRUE)) {
            source = new FilterNode(filter.getId(), source, predicate);
        }
        return mergeProjections(new ProjectNode(idAllocator.getNextId(), source, Assignments.identity(filter.getOutputSymbols())));
    }

    private JoinNode projectOperands(JoinNode join, Expression joinFilter)
    {
        Operands operands = new Operands(join, !join.getCriteria().isEmpty());
        Expression newFilter = operands.project(joinFilter);
        if (operands.isEmpty()) {
            return join;
        }
        return operands.join(ImmutableSet.of(), Optional.of(newFilter).filter(expression -> !expression.equals(TRUE)));
    }

    private static boolean readsOnly(Expression operand, Set<Symbol> columns)
    {
        Set<Symbol> symbols = extractUnique(operand);
        return !symbols.isEmpty() && columns.containsAll(symbols);
    }

    /**
     * The operands of the conditions of a join that are computed below it
     */
    private final class Operands
    {
        private final JoinNode join;
        private final Set<Symbol> probeSymbols;
        private final Set<Symbol> buildSymbols;
        private final boolean dropsRowsFirst;
        private final Map<Expression, Symbol> probeOperands = new LinkedHashMap<>();
        private final Map<Expression, Symbol> buildOperands = new LinkedHashMap<>();
        private final List<EquiJoinClause> newCriteria = new ArrayList<>();

        /**
         * @param dropsRowsFirst whether the predicate is not evaluated for all pairs of rows
         */
        private Operands(JoinNode join, boolean dropsRowsFirst)
        {
            this.join = requireNonNull(join, "join is null");
            this.probeSymbols = ImmutableSet.copyOf(join.getLeft().getOutputSymbols());
            this.buildSymbols = ImmutableSet.copyOf(join.getRight().getOutputSymbols());
            this.dropsRowsFirst = dropsRowsFirst;
        }

        private boolean isEmpty()
        {
            return buildOperands.isEmpty() && newCriteria.isEmpty();
        }

        /**
         * Returns what is left of the predicate, which reads the columns of the operands
         */
        private Expression project(Expression predicate)
        {
            List<Expression> conjuncts = extractConjuncts(predicate);
            boolean keepsUnsafeEqualities = dropsRowsFirst || conjuncts.stream().anyMatch(conjunct -> isEquality(conjunct) && !isUnsafe(conjunct));
            ImmutableList.Builder<Expression> remaining = ImmutableList.builder();
            for (Expression conjunct : conjuncts) {
                projectConjunct(conjunct, keepsUnsafeEqualities).ifPresent(remaining::add);
            }
            return combineConjuncts(remaining.build());
        }

        private boolean isEquality(Expression conjunct)
        {
            return matchComparison(conjunct) instanceof Equal equal && isDeterministic(conjunct) && (isProbeLeft(equal) || isProbeRight(equal));
        }

        private boolean isProbeLeft(Comparison comparison)
        {
            return readsOnly(comparison.left(), probeSymbols) && readsOnly(comparison.right(), buildSymbols);
        }

        private boolean isProbeRight(Comparison comparison)
        {
            return readsOnly(comparison.right(), probeSymbols) && readsOnly(comparison.left(), buildSymbols);
        }

        private boolean isUnsafe(Expression expression)
        {
            return isUnsafeToPushDown(plannerContext, session, expression);
        }

        private Optional<Expression> projectConjunct(Expression conjunct, boolean keepsUnsafeEqualities)
        {
            if (!(matchComparison(conjunct) instanceof Comparison comparison) || !isDeterministic(conjunct)) {
                return Optional.of(conjunct);
            }
            boolean probeIsLeft = isProbeLeft(comparison);
            if (!probeIsLeft && !isProbeRight(comparison)) {
                return Optional.of(conjunct);
            }
            Expression left = comparison.left();
            Expression right = comparison.right();
            return switch (comparison) {
                case Equal _ when keepsUnsafeEqualities && isUnsafe(conjunct) -> Optional.of(conjunct);
                case Equal _ -> {
                    if (probeIsLeft) {
                        addCriterion(left, right);
                    }
                    else {
                        addCriterion(right, left);
                    }
                    yield Optional.empty();
                }
                case LessThan _, LessThanOrEqual _ -> {
                    if (probeIsLeft) {
                        right = column(right, buildOperands).toSymbolReference();
                    }
                    else {
                        left = column(left, buildOperands).toSymbolReference();
                    }
                    yield Optional.of(comparison(plannerContext.getMetadata(), getCharVarcharCoercion(session), comparison.operator(), left, right));
                }
                case Identical _, NotEqual _ -> Optional.of(conjunct);
            };
        }

        private void addCriterion(Expression probe, Expression build)
        {
            newCriteria.add(new EquiJoinClause(column(probe, probeOperands), column(build, buildOperands)));
        }

        private Symbol column(Expression operand, Map<Expression, Symbol> operands)
        {
            if (operand instanceof Reference reference) {
                return Symbol.from(reference);
            }
            return operands.computeIfAbsent(operand, symbolAllocator::newSymbol);
        }

        /**
         * @param readAbove columns that are read above the join, in addition to its outputs
         */
        private JoinNode join(Set<Symbol> readAbove, Optional<Expression> filter)
        {
            List<EquiJoinClause> criteria = ImmutableSet.<EquiJoinClause>builder()
                    .addAll(join.getCriteria())
                    .addAll(newCriteria)
                    .build().asList();
            Set<Symbol> filterSymbols = filter.map(SymbolsExtractor::extractUnique).orElse(ImmutableSet.of());
            List<Symbol> probeOutputs = join.getLeftOutputSymbols();
            List<Symbol> buildOutputs = ImmutableSet.<Symbol>builder()
                    .addAll(join.getRightOutputSymbols())
                    .addAll(intersection(ImmutableSet.copyOf(buildOperands.values()), readAbove))
                    .build().asList();
            return new JoinNode(
                    join.getId(),
                    join.getType(),
                    withOperands(join.getLeft(), probeOperands, union(ImmutableSet.copyOf(probeOutputs), union(filterSymbols, columns(criteria, EquiJoinClause::getLeft)))),
                    withOperands(join.getRight(), buildOperands, union(ImmutableSet.copyOf(buildOutputs), union(filterSymbols, columns(criteria, EquiJoinClause::getRight)))),
                    criteria,
                    probeOutputs,
                    buildOutputs,
                    join.isMaySkipOutputDuplicates(),
                    filter,
                    join.getDistributionType(),
                    join.isSpillable(),
                    join.getDynamicFilters(),
                    join.getReorderJoinStatsAndCost());
        }

        private static Set<Symbol> columns(List<EquiJoinClause> criteria, Function<EquiJoinClause, Symbol> side)
        {
            return criteria.stream()
                    .map(side)
                    .collect(toImmutableSet());
        }

        private PlanNode withOperands(PlanNode source, Map<Expression, Symbol> operands, Set<Symbol> neededSymbols)
        {
            if (operands.isEmpty()) {
                return source;
            }
            Assignments.Builder assignments = Assignments.builder()
                    .putIdentities(intersection(ImmutableSet.copyOf(source.getOutputSymbols()), neededSymbols));
            operands.forEach((operand, column) -> assignments.put(column, operand));
            return new ProjectNode(idAllocator.getNextId(), source, assignments.build());
        }
    }
}
