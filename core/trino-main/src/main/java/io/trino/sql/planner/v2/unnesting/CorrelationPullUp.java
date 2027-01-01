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
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.IsNull;
import io.trino.sql.ir.Row;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolsExtractor;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.EnforceSingleRowNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.JoinNode.EquiJoinClause;
import io.trino.sql.planner.plan.LimitNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.SortNode;
import io.trino.sql.planner.plan.TopNNode;
import io.trino.sql.planner.plan.ValuesNode;

import java.util.Collection;
import java.util.IdentityHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Predicate;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.Iterables.getOnlyElement;
import static com.google.common.collect.Sets.union;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.IrExpressions.constantNull;
import static io.trino.sql.ir.IrExpressions.ifExpression;
import static io.trino.sql.ir.IrUtils.combineConjuncts;
import static io.trino.sql.ir.IrUtils.extractConjuncts;
import static io.trino.sql.planner.DeterminismEvaluator.isDeterministic;
import static io.trino.sql.planner.plan.ChildReplacer.replaceChildren;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.v2.analysis.Correlations.isCorrelated;
import static io.trino.sql.planner.v2.analysis.ExpressionFailure.isCheck;
import static io.trino.sql.planner.v2.unnesting.UnnestingContext.inline;
import static java.util.Collections.newSetFromMap;
import static java.util.Objects.requireNonNull;

/**
 * Splits a subquery into a {@link PulledUpCorrelation}.
 */
final class CorrelationPullUp
{
    private final CorrelatedNodes correlatedNodes;
    private final Set<Symbol> correlation;
    private final UnnestingContext context;
    // A dependent join tries to pull up again from each node that it moves through
    private final Set<PlanNode> failed = newSetFromMap(new IdentityHashMap<>());

    CorrelationPullUp(CorrelatedNodes correlatedNodes, UnnestingContext context)
    {
        this.correlatedNodes = requireNonNull(correlatedNodes, "correlatedNodes is null");
        this.correlation = correlatedNodes.columns();
        this.context = requireNonNull(context, "context is null");
    }

    /**
     * Pulls up everything that depends on the outer query, or returns empty if that would change the result.
     */
    Optional<PulledUpCorrelation> pullUp(PlanNode node)
    {
        if (!correlatedNodes.isCorrelated(node)) {
            return Optional.of(new PulledUpCorrelation(node, ImmutableList.of(), ImmutableMap.of()));
        }
        if (failed.contains(node)) {
            return Optional.empty();
        }
        Optional<PulledUpCorrelation> pulledUp = pullUpCorrelated(node);
        if (pulledUp.isEmpty()) {
            failed.add(node);
        }
        return pulledUp;
    }

    private Optional<PulledUpCorrelation> pullUpCorrelated(PlanNode node)
    {
        return switch (node) {
            case FilterNode filter -> pullUp(filter.getSource()).map(source -> pullUpFilter(filter, source));
            case ProjectNode project -> pullUp(project.getSource())
                    .flatMap(source -> pullUpProject(project, source, assignment -> mustStayAbove(assignment.getValue(), source)));
            case JoinNode join when join.getType() == INNER -> pullUp(join.getLeft())
                    .flatMap(left -> pullUp(join.getRight()).map(right -> pullUpJoin(join, left, right)));
            case ValuesNode values when values.getRowCount() == 1 -> pullUpRow(values);
            default -> Optional.empty();
        };
    }

    /**
     * Pulls up the columns that read the outer query or that may fail from the top of a subquery, so that they can be
     * computed after the join, only for the rows that it returns, unless the condition of the join reads them. Returns
     * empty if there are no such columns.
     */
    Optional<PulledUpCorrelation> pullUpColumns(PlanNode subquery)
    {
        return Optional.of(pullUpColumns(subquery, ImmutableSet.of()))
                .filter(pulledUp -> !pulledUp.columns().isEmpty());
    }

    /**
     * @param required columns that a node above reads, so they must stay below it
     */
    private PulledUpCorrelation pullUpColumns(PlanNode node, Set<Symbol> required)
    {
        return switch (node) {
            case ProjectNode project -> {
                Set<Symbol> requiredInputs = SymbolsExtractor.extractUnique(project.getAssignments().filter(required).expressions());
                yield pullUpProject(
                        project,
                        pullUpColumns(project.getSource(), requiredInputs),
                        assignment -> !required.contains(assignment.getKey()) && (isCorrelated(assignment.getValue(), correlation) || context.mayFail(assignment.getValue())))
                        .orElseGet(() -> withoutColumns(project));
            }
            case EnforceSingleRowNode enforce -> pullUpThroughSingleRow(enforce, pullUpColumns(enforce.getSource(), required));
            case SortNode sort -> pullUpThroughSource(sort, sort.getOrderingScheme().orderBy(), required);
            case TopNNode topN -> pullUpThroughSource(topN, topN.getOrderingScheme().orderBy(), required);
            case LimitNode limit -> pullUpThroughSource(
                    limit,
                    union(
                            limit.getTiesResolvingScheme().map(ordering -> ImmutableSet.copyOf(ordering.orderBy())).orElse(ImmutableSet.of()),
                            ImmutableSet.copyOf(limit.getPreSortedInputs())),
                    required);
            default -> withoutColumns(node);
        };
    }

    private static PulledUpCorrelation withoutColumns(PlanNode node)
    {
        return new PulledUpCorrelation(node, ImmutableList.of(), ImmutableMap.of());
    }

    private PulledUpCorrelation pullUpThroughSource(PlanNode node, Collection<Symbol> orderBy, Set<Symbol> required)
    {
        PulledUpCorrelation source = pullUpColumns(getOnlyElement(node.getSources()), ImmutableSet.<Symbol>builder()
                .addAll(required)
                .addAll(orderBy)
                .build());
        return new PulledUpCorrelation(replaceChildren(node, ImmutableList.of(source.source())), ImmutableList.of(), source.columns());
    }

    private PulledUpCorrelation pullUpThroughSingleRow(EnforceSingleRowNode enforce, PulledUpCorrelation source)
    {
        if (source.columns().isEmpty()) {
            return withoutColumns(enforce);
        }
        // The columns are null if there is no row
        Symbol marker = context.symbolAllocator().newSymbol("has_row", BOOLEAN);
        PlanNode marked = context.append(source.source(), ImmutableMap.of(marker, TRUE));
        return new PulledUpCorrelation(
                replaceChildren(enforce, ImmutableList.of(marked)),
                ImmutableList.of(),
                source.columns().entrySet().stream()
                        .collect(toImmutableMap(
                                Map.Entry::getKey,
                                column -> ifExpression(new IsNull(marker.toSymbolReference()), constantNull(column.getKey().type()), column.getValue()))));
    }

    /**
     * Returns whether an expression must be evaluated above the predicates that were pulled up.
     */
    private boolean mustStayAbove(Expression expression, PulledUpCorrelation source)
    {
        // Each row of the outer query has its own random values. The predicates can protect an expression from values that it fails for.
        return isCorrelated(expression, correlation) || !isDeterministic(expression) || (!source.predicates().isEmpty() && context.mayFail(expression));
    }

    private PulledUpCorrelation pullUpFilter(FilterNode filter, PulledUpCorrelation source)
    {
        return addPredicates(source, ImmutableList.of(filter.getPredicate()));
    }

    private PulledUpCorrelation addPredicates(PulledUpCorrelation source, List<Expression> predicates)
    {
        List<Expression> conjuncts = predicates.stream()
                .flatMap(predicate -> extractConjuncts(inline(source.columns(), predicate)).stream())
                .collect(toImmutableList());
        // The filter can be the result of merging a check with the filter below it. The check must not see the rows
        // that the other conjuncts drop.
        boolean hasCorrelated = conjuncts.stream().anyMatch(conjunct -> mustStayAbove(conjunct, source));
        ImmutableList.Builder<Expression> correlated = ImmutableList.builder();
        correlated.addAll(source.predicates());
        ImmutableList.Builder<Expression> uncorrelated = ImmutableList.builder();
        for (Expression conjunct : conjuncts) {
            if (mustStayAbove(conjunct, source) || (hasCorrelated && isCheck(conjunct))) {
                correlated.add(conjunct);
            }
            else {
                uncorrelated.add(conjunct);
            }
        }
        return new PulledUpCorrelation(
                context.filter(source.source(), combineConjuncts(uncorrelated.build())),
                correlated.build(),
                source.columns());
    }

    /**
     * @param staysAbove returns whether a column must be computed above the source, given its expression over the source
     */
    private Optional<PulledUpCorrelation> pullUpProject(ProjectNode project, PulledUpCorrelation source, Predicate<Map.Entry<Symbol, Expression>> staysAbove)
    {
        Assignments.Builder uncorrelated = Assignments.builder();
        ImmutableMap.Builder<Symbol, Expression> correlated = ImmutableMap.builder();
        Set<Symbol> required = new LinkedHashSet<>(SymbolsExtractor.extractUnique(source.predicates()));
        for (Map.Entry<Symbol, Expression> assignment : project.getAssignments().entrySet()) {
            Expression expression = inline(source.columns(), assignment.getValue());
            if (!staysAbove.test(Map.entry(assignment.getKey(), expression))) {
                uncorrelated.put(assignment.getKey(), expression);
                continue;
            }
            // Nodes above could read it more than once
            if (!isDeterministic(expression)) {
                return Optional.empty();
            }
            correlated.put(assignment.getKey(), expression);
            required.addAll(SymbolsExtractor.extractUnique(expression));
        }
        Assignments columns = uncorrelated.build();
        Set<Symbol> computed = columns.outputs();
        if (required.stream().anyMatch(symbol -> computed.contains(symbol) && !columns.isIdentity(symbol))) {
            // What is above the source reads the column as it was below the projection
            return Optional.empty();
        }
        required.stream()
                .filter(symbol -> !correlation.contains(symbol) && !computed.contains(symbol))
                .forEach(uncorrelated::putIdentity);
        return Optional.of(new PulledUpCorrelation(context.project(source.source(), uncorrelated.build()), source.predicates(), correlated.buildOrThrow()));
    }

    private PulledUpCorrelation pullUpJoin(JoinNode join, PulledUpCorrelation left, PulledUpCorrelation right)
    {
        ImmutableList.Builder<EquiJoinClause> criteria = ImmutableList.builder();
        ImmutableList.Builder<Expression> predicates = ImmutableList.builder();
        for (EquiJoinClause clause : join.getCriteria()) {
            if (left.columns().containsKey(clause.getLeft()) || right.columns().containsKey(clause.getRight())) {
                predicates.add(context.comparison(EQUAL, clause.getLeft().toSymbolReference(), clause.getRight().toSymbolReference()));
            }
            else {
                criteria.add(clause);
            }
        }
        join.getFilter().ifPresent(predicates::add);

        PlanNode source = new JoinNode(
                context.nextId(),
                INNER,
                left.source(),
                right.source(),
                criteria.build(),
                left.source().getOutputSymbols(),
                right.source().getOutputSymbols(),
                false,
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                ImmutableMap.of(),
                Optional.empty());
        return addPredicates(
                new PulledUpCorrelation(
                        source,
                        ImmutableList.<Expression>builder()
                                .addAll(left.predicates())
                                .addAll(right.predicates())
                                .build(),
                        ImmutableMap.<Symbol, Expression>builder()
                                .putAll(left.columns())
                                .putAll(right.columns())
                                // Both sides can return the same column of the outer query
                                .buildKeepingLast()),
                predicates.build());
    }

    private Optional<PulledUpCorrelation> pullUpRow(ValuesNode values)
    {
        if (!(values.getRows().orElseThrow().getFirst() instanceof Row(List<Expression> items, _)) || !items.stream().allMatch(item -> isDeterministic(item))) {
            return Optional.empty();
        }
        ImmutableMap.Builder<Symbol, Expression> columns = ImmutableMap.builder();
        for (int i = 0; i < items.size(); i++) {
            columns.put(values.getOutputSymbols().get(i), items.get(i));
        }
        return Optional.of(new PulledUpCorrelation(new ValuesNode(context.nextId(), 1), ImmutableList.of(), columns.buildOrThrow()));
    }
}
