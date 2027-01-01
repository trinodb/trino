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
package io.trino.sql.planner.v2.unnesting;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableListMultimap;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Sets;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.IrUtils;
import io.trino.sql.planner.DeterminismEvaluator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolsExtractor;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.ApplyNode;
import io.trino.sql.planner.plan.AssignUniqueId;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.CorrelatedJoinNode;
import io.trino.sql.planner.plan.DistinctLimitNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.JoinType;
import io.trino.sql.planner.plan.LimitNode;
import io.trino.sql.planner.plan.MarkDistinctNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.RowNumberNode;
import io.trino.sql.planner.plan.SampleNode;
import io.trino.sql.planner.plan.SemiJoinNode;
import io.trino.sql.planner.plan.SortNode;
import io.trino.sql.planner.plan.TopNNode;
import io.trino.sql.planner.plan.TopNRankingNode;
import io.trino.sql.planner.plan.UnionNode;
import io.trino.sql.planner.plan.UnnestNode;
import io.trino.sql.planner.plan.WindowNode;

import java.util.List;
import java.util.Optional;
import java.util.Set;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.sql.ir.IrUtils.combineConjuncts;
import static io.trino.sql.planner.DeterminismEvaluator.isDeterministic;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.plan.JoinType.LEFT;
import static io.trino.sql.planner.plan.JoinType.RIGHT;
import static io.trino.sql.planner.v2.analysis.RepeatablePlans.findUnrepeatable;
import static io.trino.sql.planner.v2.analysis.SecurityBarriers.isSecurityBarrier;
import static java.util.Objects.requireNonNull;

/**
 * Finds the part of an outer query that tells which bindings it has.
 * <p>
 * The values are read a second time for this, next to the outer query itself. That is only right if the second time
 * returns every value that the first one returned. A limit without an order, for example, can keep other rows each
 * time. The rows that a limit reads are a safe replacement, because they contain those it keeps.
 */
final class BindingSource
{
    private final UnnestingContext context;

    private BindingSource(UnnestingContext context)
    {
        this.context = requireNonNull(context, "context is null");
    }

    /**
     * Returns a plan that outputs the columns with all combinations of values that they have in the outer query, in
     * any number of rows.
     *
     * @param exact whether the plan must not return any other combination of values
     * @throws UnsupportedSubqueryException if there is no such plan
     */
    static PlanNode find(PlanNode outerQuery, Set<Symbol> columns, boolean exact, UnnestingContext context)
    {
        return new BindingSource(context).find(outerQuery, columns, exact);
    }

    private PlanNode find(PlanNode node, Set<Symbol> columns, boolean exact)
    {
        return switch (node) {
            case ProjectNode project -> findInProject(project, columns, exact);
            case FilterNode filter when isSecurityBarrier(filter) -> findRepeatable(filter, columns);
            case FilterNode filter -> findInFilter(filter, columns, exact);
            case JoinNode join -> findInJoin(join, columns, exact);
            case UnionNode union -> findInUnion(union, columns, exact);
            case UnnestNode unnest -> findInUnnest(unnest, columns, exact);
            // These return the columns of all rows of their first source
            case SortNode _, WindowNode _, MarkDistinctNode _, AssignUniqueId _ -> findInSource(node, columns, exact);
            case SemiJoinNode _, ApplyNode _ -> findInSource(node, columns, exact);
            case CorrelatedJoinNode join when join.getType() == LEFT || (join.getType() == INNER && !exact) -> findInSource(join, columns, exact);
            case AggregationNode aggregation when isGroupedBy(aggregation, columns) -> findInSource(aggregation, columns, exact);
            // These return some rows of their source
            case RowNumberNode rowNumber when !exact || rowNumber.getMaxRowCountPerPartition().isEmpty() -> findInSource(rowNumber, columns, exact);
            case LimitNode _, DistinctLimitNode _, TopNNode _, TopNRankingNode _, SampleNode _ when !exact -> findInSource(node, columns, false);
            default -> findRepeatable(node, columns);
        };
    }

    private PlanNode findInSource(PlanNode node, Set<Symbol> columns, boolean exact)
    {
        PlanNode source = node.getSources().getFirst();
        if (returns(source, columns)) {
            return find(source, columns, exact);
        }
        return findRepeatable(node, columns);
    }

    private static PlanNode findRepeatable(PlanNode node, Set<Symbol> columns)
    {
        Optional<PlanNode> unrepeatable = findUnrepeatable(node, columns);
        if (unrepeatable.isPresent()) {
            throw cannotReadTwice(unrepeatable.get());
        }
        return node;
    }

    private PlanNode findInProject(ProjectNode project, Set<Symbol> columns, boolean exact)
    {
        Assignments assignments = project.getAssignments().filter(columns);
        if (!assignments.expressions().stream().allMatch(DeterminismEvaluator::isDeterministic)) {
            throw cannotReadTwice(project);
        }
        // The rows that a narrower source would add could make the projection fail
        boolean exactSource = exact || assignments.expressions().stream().anyMatch(context::mayFail);
        PlanNode source = find(project.getSource(), SymbolsExtractor.extractUnique(assignments.expressions()), exactSource);
        // A condition above the projection must not read a column that the projection gives another value
        boolean changesColumn = source.getOutputSymbols().stream()
                .anyMatch(symbol -> project.getAssignments().outputs().contains(symbol) && !project.getAssignments().isIdentity(symbol));
        return assignments.isIdentity() && !changesColumn ? source : context.project(source, assignments);
    }

    private PlanNode findInFilter(FilterNode filter, Set<Symbol> columns, boolean exact)
    {
        if (exact) {
            Expression predicate = filter.getPredicate();
            if (!isDeterministic(predicate)) {
                throw cannotReadTwice(filter);
            }
            return context.filter(find(filter.getSource(), Sets.union(columns, SymbolsExtractor.extractUnique(predicate)), true), predicate);
        }
        PlanNode source = find(filter.getSource(), columns, false);
        return context.filter(source, combineConjuncts(safeConjuncts(Optional.of(filter.getPredicate()), ImmutableList.of(source), columns)));
    }

    /**
     * Returns the conditions that can be evaluated for rows that the outer query does not have.
     *
     * @param sources return the same values for the columns each time, but maybe not for their other outputs
     */
    private List<Expression> safeConjuncts(Optional<Expression> predicate, List<PlanNode> sources, Set<Symbol> columns)
    {
        ImmutableList.Builder<Expression> conjuncts = ImmutableList.builder();
        Set<Symbol> repeatable = columns;
        for (Expression conjunct : predicate.map(IrUtils::extractConjuncts).orElse(ImmutableList.of())) {
            Set<Symbol> required = ImmutableSet.copyOf(Sets.union(repeatable, SymbolsExtractor.extractUnique(conjunct)));
            if (isDeterministic(conjunct) &&
                    !context.mayFail(conjunct) &&
                    sources.stream().flatMap(source -> source.getOutputSymbols().stream()).collect(toImmutableSet()).containsAll(required) &&
                    sources.stream().allMatch(source -> findUnrepeatable(source, returnedBy(source, required)).isEmpty())) {
                conjuncts.add(conjunct);
                repeatable = required;
            }
        }
        return conjuncts.build();
    }

    private PlanNode findInJoin(JoinNode join, Set<Symbol> columns, boolean exact)
    {
        JoinType type = join.getType();
        if (type.isSemiOrAnti()) {
            throw cannotReadTwice(join);
        }
        // An outer join returns all rows of one side, and an inner join only some
        if (returns(join.getLeft(), columns) && (type == LEFT || (type == INNER && !exact))) {
            return find(join.getLeft(), columns, exact);
        }
        if (returns(join.getRight(), columns) && (type == RIGHT || (type == INNER && !exact))) {
            return find(join.getRight(), columns, exact);
        }

        boolean exactJoin = exact || type != INNER;
        if (exactJoin && !join.getFilter().map(DeterminismEvaluator::isDeterministic).orElse(true)) {
            throw cannotReadTwice(join);
        }
        Set<Symbol> required = ImmutableSet.<Symbol>builder()
                .addAll(columns)
                .addAll(join.getCriteria().stream()
                        .flatMap(clause -> ImmutableList.of(clause.getLeft(), clause.getRight()).stream())
                        .iterator())
                .addAll(exactJoin ? SymbolsExtractor.extractUnique(join.getFilter().stream().collect(toImmutableList())) : ImmutableSet.of())
                .build();
        // An additional row on one side of an outer join can match a row that had no match
        PlanNode left = find(join.getLeft(), returnedBy(join.getLeft(), required), exactJoin);
        PlanNode right = find(join.getRight(), returnedBy(join.getRight(), required), exactJoin);
        return replaceSources(join, left, right, required, exactJoin);
    }

    private PlanNode replaceSources(JoinNode join, PlanNode left, PlanNode right, Set<Symbol> columns, boolean exact)
    {
        Optional<Expression> filter = join.getFilter();
        if (!exact) {
            List<Expression> conjuncts = safeConjuncts(filter, ImmutableList.of(left, right), columns);
            filter = Optional.of(conjuncts)
                    .filter(expressions -> !expressions.isEmpty())
                    .map(expressions -> combineConjuncts(expressions));
        }
        return new JoinNode(
                context.nextId(),
                join.getType(),
                left,
                right,
                join.getCriteria(),
                left.getOutputSymbols(),
                right.getOutputSymbols(),
                false,
                filter,
                Optional.empty(),
                Optional.empty(),
                ImmutableMap.of(),
                Optional.empty());
    }

    private PlanNode findInUnion(UnionNode union, Set<Symbol> columns, boolean exact)
    {
        List<Symbol> outputs = ImmutableList.copyOf(columns);
        ImmutableList.Builder<PlanNode> sources = ImmutableList.builder();
        for (int i = 0; i < union.getSources().size(); i++) {
            int index = i;
            sources.add(find(
                    union.getSources().get(i),
                    outputs.stream()
                            .map(output -> union.getSymbolMapping().get(output).get(index))
                            .collect(toImmutableSet()),
                    exact));
        }
        ImmutableListMultimap.Builder<Symbol, Symbol> mapping = ImmutableListMultimap.builder();
        outputs.forEach(output -> mapping.putAll(output, union.getSymbolMapping().get(output)));
        return new UnionNode(context.nextId(), sources.build(), mapping.build(), outputs);
    }

    private PlanNode findInUnnest(UnnestNode unnest, Set<Symbol> columns, boolean exact)
    {
        boolean replicated = unnest.getReplicateSymbols().containsAll(columns);
        if (replicated && (unnest.getJoinType() == LEFT || !exact)) {
            return find(unnest.getSource(), columns, exact);
        }
        Set<Symbol> replicateSymbols = Sets.intersection(ImmutableSet.copyOf(unnest.getReplicateSymbols()), columns);
        Set<Symbol> required = ImmutableSet.<Symbol>builder()
                .addAll(replicateSymbols)
                .addAll(unnest.getMappings().stream().map(UnnestNode.Mapping::getInput).iterator())
                .build();
        PlanNode source = find(unnest.getSource(), required, exact);
        return new UnnestNode(context.nextId(), source, ImmutableList.copyOf(replicateSymbols), unnest.getMappings(), unnest.getOrdinalitySymbol(), unnest.getJoinType());
    }

    private static UnsupportedSubqueryException cannotReadTwice(PlanNode node)
    {
        return new UnsupportedSubqueryException("Correlated columns cannot be read twice from " + node.getClass().getSimpleName());
    }

    private static boolean isGroupedBy(AggregationNode aggregation, Set<Symbol> columns)
    {
        return aggregation.getGroupingSetCount() == 1 &&
                !aggregation.hasEmptyGroupingSet() &&
                aggregation.getGroupingKeys().containsAll(columns);
    }

    private static boolean returns(PlanNode node, Set<Symbol> columns)
    {
        return ImmutableSet.copyOf(node.getOutputSymbols()).containsAll(columns);
    }

    private static Set<Symbol> returnedBy(PlanNode node, Set<Symbol> columns)
    {
        return Sets.intersection(ImmutableSet.copyOf(node.getOutputSymbols()), columns).immutableCopy();
    }
}
