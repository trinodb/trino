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
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Coalesce;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.IsNull;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.DeterminismEvaluator;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolsExtractor;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.AggregationNode.Aggregation;
import io.trino.sql.planner.plan.AssignUniqueId;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.JoinType;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;

import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.function.Predicate;
import java.util.function.UnaryOperator;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.sql.ir.Booleans.FALSE;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.ir.IrExpressions.constantNull;
import static io.trino.sql.ir.IrUtils.combineConjuncts;
import static io.trino.sql.ir.IrUtils.extractConjuncts;
import static io.trino.sql.planner.plan.AggregationNode.Step.SINGLE;
import static io.trino.sql.planner.plan.JoinNode.DistributionType.REPLICATED;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.plan.JoinType.LEFT;
import static io.trino.sql.planner.plan.JoinType.LEFT_ANTI;
import static io.trino.sql.planner.plan.JoinType.LEFT_SEMI;
import static io.trino.sql.planner.plan.JoinType.RIGHT;
import static io.trino.sql.planner.plan.JoinType.RIGHT_ANTI;
import static io.trino.sql.planner.plan.JoinType.RIGHT_SEMI;
import static io.trino.sql.planner.rewrite.AggregationFilterPushdown.isGroupedBoolOr;
import static io.trino.type.BooleanOperators.NOT_FUNCTION_NAME;

/**
 * Plans EXISTS and NOT EXISTS as semi and anti joins, in place of the joins and aggregations that decorrelation
 * expresses them with. The kept side is the side of the join whose rows the subquery tests, and the matched side is the
 * subquery.
 */
public final class DirectSemiJoinRewrites
{
    private DirectSemiJoinRewrites() {}

    /**
     * A side of a join seen as the one to keep
     */
    public record JoinSide(JoinNode join, boolean left)
    {
        private PlanNode keptSource()
        {
            return left ? join.getLeft() : join.getRight();
        }

        public PlanNode matchedSource()
        {
            return left ? join.getRight() : join.getLeft();
        }

        public List<Symbol> keptOutputs()
        {
            return left ? join.getLeftOutputSymbols() : join.getRightOutputSymbols();
        }

        public List<Symbol> matchedOutputs()
        {
            return left ? join.getRightOutputSymbols() : join.getLeftOutputSymbols();
        }

        public Set<Symbol> matchedKeys()
        {
            return join.getCriteria().stream()
                    .map(left ? JoinNode.EquiJoinClause::getRight : JoinNode.EquiJoinClause::getLeft)
                    .collect(toImmutableSet());
        }

        /**
         * Whether a semi or anti join that keeps this side can replace the join. A replicated right side
         * has a copy in each task, and each would emit its own.
         */
        public boolean isConvertible()
        {
            return !join.getCriteria().isEmpty() &&
                    join.getFilter().map(DeterminismEvaluator::isDeterministic).orElse(true) &&
                    (left || !join.getDistributionType().equals(Optional.of(REPLICATED)));
        }

        public JoinNode toSemiJoin(PlanNode matchedSource, Set<Symbol> outputs)
        {
            return replaceJoin(left ? LEFT_SEMI : RIGHT_SEMI, matchedSource, outputs);
        }

        private JoinNode toAntiJoin(Set<Symbol> outputs)
        {
            return replaceJoin(left ? LEFT_ANTI : RIGHT_ANTI, matchedSource(), outputs);
        }

        private JoinNode replaceJoin(JoinType type, PlanNode matchedSource, Set<Symbol> outputs)
        {
            List<Symbol> keptOutputs = keptOutputs().stream()
                    .filter(outputs::contains)
                    .collect(toImmutableList());
            return new JoinNode(
                    join.getId(),
                    type,
                    left ? join.getLeft() : matchedSource,
                    left ? matchedSource : join.getRight(),
                    join.getCriteria(),
                    left ? keptOutputs : ImmutableList.of(),
                    left ? ImmutableList.of() : keptOutputs,
                    false, // Each kept row is output once, whatever duplicates the consumer allowed
                    join.getFilter(),
                    join.getDistributionType(),
                    join.isSpillable(),
                    join.getDynamicFilters(),
                    Optional.empty());
        }
    }

    /**
     * The side a semi or anti join keeps, or the row-preserving side of a LEFT or RIGHT join
     */
    public static Optional<JoinSide> keptSide(JoinNode join)
    {
        JoinType type = join.getType();
        if (type == LEFT || type.outputsOnlyLeft()) {
            return Optional.of(new JoinSide(join, true));
        }
        if (type == RIGHT || type.outputsOnlyRight()) {
            return Optional.of(new JoinSide(join, false));
        }
        return Optional.empty();
    }

    /**
     * A conjunct that is TRUE when a symbol is NULL, with the conjuncts beside it
     *
     * @param passesFalse whether the conjunct is also TRUE when the symbol is FALSE
     */
    private record NullTest(Symbol symbol, boolean passesFalse, List<Expression> otherConjuncts)
    {
        public NullTest
        {
            otherConjuncts = ImmutableList.copyOf(otherConjuncts);
        }

        /**
         * The first test among the conjuncts whose symbol satisfies the predicate
         */
        public static Optional<NullTest> find(Expression predicate, Predicate<NullTest> matches)
        {
            List<Expression> conjuncts = extractConjuncts(predicate);
            for (int i = 0; i < conjuncts.size(); i++) {
                Expression conjunct = conjuncts.get(i);
                Symbol symbol;
                boolean passesFalse;
                if (conjunct instanceof IsNull(Reference reference)) {
                    symbol = Symbol.from(reference);
                    passesFalse = false;
                }
                else if (conjunct instanceof Call call &&
                        call.function().name().equals(builtinFunctionName(NOT_FUNCTION_NAME)) &&
                        call.arguments().getFirst() instanceof Coalesce(List<Expression> operands) &&
                        operands.size() == 2 &&
                        operands.getFirst() instanceof Reference reference &&
                        operands.getLast().equals(FALSE)) {
                    symbol = Symbol.from(reference);
                    passesFalse = true;
                }
                else {
                    continue;
                }
                List<Expression> otherConjuncts = ImmutableList.<Expression>builder()
                        .addAll(conjuncts.subList(0, i))
                        .addAll(conjuncts.subList(i + 1, conjuncts.size()))
                        .build();
                NullTest test = new NullTest(symbol, passesFalse, otherConjuncts);
                if (matches.test(test)) {
                    return Optional.of(test);
                }
            }
            return Optional.empty();
        }

        public PlanNode applyOtherConjuncts(FilterNode filter, PlanNode source)
        {
            if (otherConjuncts.isEmpty()) {
                return source;
            }
            return new FilterNode(filter.getId(), source, combineConjuncts(otherConjuncts));
        }

        public Set<Symbol> otherSymbols()
        {
            return SymbolsExtractor.extractUnique(otherConjuncts);
        }
    }

    /**
     * Whether the symbol is the constant TRUE in every row of the node
     */
    private static boolean isAlwaysTrue(Symbol symbol, PlanNode node, UnaryOperator<PlanNode> resolver)
    {
        return findConstant(symbol, node, resolver).filter(TRUE::equals).isPresent();
    }

    private static boolean isNonNullConstant(Symbol symbol, PlanNode node, UnaryOperator<PlanNode> resolver)
    {
        return findConstant(symbol, node, resolver).filter(constant -> constant.value() != null).isPresent();
    }

    private static Optional<Constant> findConstant(Symbol symbol, PlanNode node, UnaryOperator<PlanNode> resolver)
    {
        return switch (resolver.apply(node)) {
            case ProjectNode project -> switch (project.getAssignments().get(symbol)) {
                case Constant constant -> Optional.of(constant);
                case Reference reference -> findConstant(Symbol.from(reference), project.getSource(), resolver);
                case null, default -> Optional.empty();
            };
            case FilterNode filter -> findConstant(symbol, filter.getSource(), resolver);
            default -> Optional.empty();
        };
    }

    /**
     * Whether the symbol holds a different value in each row of the node, because it is an assigned
     * unique id and nothing above the assignment can repeat a row
     */
    private static boolean isUniqueId(Symbol symbol, PlanNode node, UnaryOperator<PlanNode> resolver)
    {
        return switch (resolver.apply(node)) {
            case AssignUniqueId assign -> assign.getIdColumn().equals(symbol) || isUniqueId(symbol, assign.getSource(), resolver);
            case ProjectNode project -> project.getAssignments().get(symbol) instanceof Reference reference &&
                    isUniqueId(Symbol.from(reference), project.getSource(), resolver);
            case FilterNode filter -> isUniqueId(symbol, filter.getSource(), resolver);
            case JoinNode join when join.getType().isSemiOrAnti() -> isUniqueId(symbol, keptSide(join).orElseThrow().keptSource(), resolver);
            default -> false;
        };
    }

    /**
     * Whether each group of the keys, computed by the projections over the join, holds the matches of one
     * row of the kept side
     */
    private static boolean groupsByKeptRow(Collection<Symbol> groupingKeys, ProjectChain projects, JoinSide side, UnaryOperator<PlanNode> resolver)
    {
        Set<Symbol> keys = ImmutableSet.copyOf(groupingKeys);
        return projects.restrictOutputs(keys).isDeterministic() &&
                side.keptOutputs().containsAll(projects.sourceSymbols(keys)) &&
                keys.stream()
                        .map(projects::traceToSource)
                        .flatMap(Optional::stream)
                        .anyMatch(symbol -> isUniqueId(symbol, side.keptSource(), resolver));
    }

    public static boolean isDistinct(AggregationNode aggregation)
    {
        return aggregation.getStep() == SINGLE &&
                aggregation.getGroupIdSymbol().isEmpty() &&
                aggregation.producesDistinctRows();
    }

    /**
     * Adds symbols that are NULL in every row
     */
    private static PlanNode appendNulls(PlanNode source, Collection<Symbol> symbols, PlanNodeIdAllocator idAllocator)
    {
        if (symbols.isEmpty()) {
            return source;
        }
        Assignments.Builder assignments = Assignments.builder()
                .putIdentities(source.getOutputSymbols());
        symbols.forEach(symbol -> assignments.put(symbol, constantNull(symbol.type())));
        return new ProjectNode(idAllocator.getNextId(), source, assignments.build());
    }

    /**
     * Replaces an outer join whose matches are all filtered out with an anti join.
     * <p>
     * Transforms:
     * <pre>{@code
     * - Filter (NOT coalesce(marker, false) AND predicate)
     *    - Join LEFT on (a = b)
     *       - source producing symbol a
     *       - Project (marker := TRUE)
     *          - subquery producing symbol b
     * }</pre>
     * <p>
     * Into:
     * <pre>{@code
     * - Filter (predicate)
     *    - Project (marker := NULL)
     *       - Join LEFT_ANTI on (a = b)
     *          - source
     *          - Project (marker := TRUE)
     *             - subquery
     * }</pre>
     */
    public static Optional<PlanNode> outerJoinToAntiJoin(FilterNode filter, UnaryOperator<PlanNode> resolver, PlanNodeIdAllocator idAllocator)
    {
        ProjectChain projects = ProjectChain.from(filter.getSource(), resolver);
        if (!(projects.source() instanceof JoinNode join) || (join.getType() != LEFT && join.getType() != RIGHT)) {
            return Optional.empty();
        }
        JoinSide side = keptSide(join).orElseThrow();
        if (!side.isConvertible()) {
            return Optional.empty();
        }

        Optional<NullTest> test = NullTest.find(filter.getPredicate(), candidate -> projects.traceToSource(candidate.symbol())
                .filter(symbol -> passesOnlyUnmatchedRows(candidate, symbol, side, resolver))
                .isPresent());
        if (test.isEmpty() || !side.keptOutputs().containsAll(projects.sourceSymbols(test.get().otherSymbols()))) {
            return Optional.empty();
        }

        // The symbols of the matched side are NULL in every row without a match
        PlanNode antiJoin = appendNulls(side.toAntiJoin(ImmutableSet.copyOf(side.keptOutputs())), side.matchedOutputs(), idAllocator);
        return Optional.of(test.get().applyOtherConjuncts(filter, projects.rebaseOn(antiJoin)));
    }

    private static boolean passesOnlyUnmatchedRows(NullTest test, Symbol symbol, JoinSide side, UnaryOperator<PlanNode> resolver)
    {
        if (!side.matchedOutputs().contains(symbol)) {
            return false;
        }
        if (test.passesFalse()) {
            return isAlwaysTrue(symbol, side.matchedSource(), resolver);
        }
        // A key that is equal to another is not NULL
        return side.matchedKeys().contains(symbol) || isNonNullConstant(symbol, side.matchedSource(), resolver);
    }

    /**
     * Replaces an outer join, an aggregation that finds the rows of its row-preserving side with a
     * match, and a filter that drops them with an anti join.
     * <p>
     * Transforms:
     * <pre>{@code
     * - Filter (NOT coalesce(matched, false) AND predicate)
     *    - Aggregation (matched := bool_or(marker)) group by (a, c, unique)
     *       - Join LEFT on (a = b), filter
     *          - AssignUniqueId (unique)
     *             - source producing symbols a, c
     *          - Project (marker := TRUE)
     *             - subquery producing symbol b
     * }</pre>
     * <p>
     * Into:
     * <pre>{@code
     * - Filter (predicate)
     *    - Project (matched := NULL)
     *       - Join LEFT_ANTI on (a = b), filter
     *          - AssignUniqueId (unique)
     *             - source
     *          - Project (marker := TRUE)
     *             - subquery
     * }</pre>
     */
    public static Optional<PlanNode> boolOrToAntiJoin(FilterNode filter, UnaryOperator<PlanNode> resolver, PlanNodeIdAllocator idAllocator)
    {
        ProjectChain projects = ProjectChain.from(filter.getSource(), resolver);
        if (!(projects.source() instanceof AggregationNode aggregation) || !isGroupedBoolOr(aggregation) || aggregation.getGroupIdSymbol().isPresent()) {
            return Optional.empty();
        }
        ProjectChain groupedProjects = ProjectChain.from(aggregation.getSource(), resolver);
        if (!(groupedProjects.source() instanceof JoinNode join) || (join.getType() != LEFT && join.getType() != RIGHT)) {
            return Optional.empty();
        }
        JoinSide side = keptSide(join).orElseThrow();
        if (!side.isConvertible() || !groupsByKeptRow(aggregation.getGroupingKeys(), groupedProjects, side, resolver)) {
            return Optional.empty();
        }

        // The marker is TRUE in each match and NULL in a row without one, so bool_or is TRUE for a group with
        // a match and NULL for the others
        Aggregation boolOr = getOnlyElement(aggregation.getAggregations().values());
        boolean marksMatches = groupedProjects.traceToSource(Symbol.from(getOnlyElement(boolOr.getArguments())))
                .filter(marker -> side.matchedOutputs().contains(marker) && isAlwaysTrue(marker, side.matchedSource(), resolver))
                .isPresent();
        if (!marksMatches) {
            return Optional.empty();
        }
        Symbol matched = getOnlyElement(aggregation.getAggregations().keySet());
        Optional<NullTest> test = NullTest.find(filter.getPredicate(), candidate -> projects.traceToSource(candidate.symbol()).equals(Optional.of(matched)));
        if (test.isEmpty() || projects.sourceSymbols(test.get().otherSymbols()).contains(matched)) {
            return Optional.empty();
        }

        Set<Symbol> keys = ImmutableSet.copyOf(aggregation.getGroupingKeys());
        PlanNode antiJoin = groupedProjects.restrictOutputs(keys)
                .rebaseOn(side.toAntiJoin(groupedProjects.sourceSymbols(keys)));
        return Optional.of(test.get().applyOtherConjuncts(
                filter,
                projects.rebaseOn(appendNulls(antiJoin, ImmutableList.of(matched), idAllocator))));
    }

    /**
     * Replaces an inner join that is deduplicated back to the rows of one side with a semi join.
     * <p>
     * Transforms:
     * <pre>{@code
     * - Aggregation distinct (a, c, unique)
     *    - Join INNER on (a = b), filter
     *       - AssignUniqueId (unique)
     *          - source producing symbols a, c
     *       - subquery producing symbol b
     * }</pre>
     * <p>
     * Into:
     * <pre>{@code
     * - Join LEFT_SEMI on (a = b), filter
     *    - AssignUniqueId (unique)
     *       - source
     *    - subquery
     * }</pre>
     */
    public static Optional<PlanNode> distinctToSemiJoin(AggregationNode distinct, UnaryOperator<PlanNode> resolver)
    {
        if (!isDistinct(distinct)) {
            return Optional.empty();
        }
        ProjectChain projects = ProjectChain.from(distinct.getSource(), resolver);
        if (!(projects.source() instanceof JoinNode join) || join.getType() != INNER) {
            return Optional.empty();
        }

        Set<Symbol> keys = ImmutableSet.copyOf(distinct.getGroupingKeys());
        for (JoinSide side : ImmutableList.of(new JoinSide(join, true), new JoinSide(join, false))) {
            if (side.isConvertible() && groupsByKeptRow(keys, projects, side, resolver)) {
                return Optional.of(projects.restrictOutputs(keys)
                        .rebaseOn(side.toSemiJoin(side.matchedSource(), projects.sourceSymbols(keys))));
            }
        }
        return Optional.empty();
    }
}
