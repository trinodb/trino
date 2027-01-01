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
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.FieldReference;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.OrderingScheme;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolsExtractor;
import io.trino.sql.planner.plan.AssignUniqueId;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.DataOrganizationSpecification;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.LimitNode;
import io.trino.sql.planner.plan.MarkDistinctNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.RowNumberNode;
import io.trino.sql.planner.plan.SemiJoinNode;
import io.trino.sql.planner.plan.SortNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.TopNNode;
import io.trino.sql.planner.plan.TopNRankingNode;
import io.trino.sql.planner.plan.UnionNode;
import io.trino.sql.planner.plan.UnnestNode;
import io.trino.sql.planner.plan.WindowNode;
import io.trino.sql.planner.rewrite.ProjectionRewrites;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.sql.ir.IrUtils.preOrder;
import static io.trino.sql.planner.ExpressionExtractor.extractExpressionsNonRecursive;
import static io.trino.sql.planner.ExpressionNodeInliner.replaceExpression;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static io.trino.sql.planner.plan.ChildReplacer.replaceChildren;
import static io.trino.sql.planner.rewrite.Dereferences.extractRowSubscripts;
import static io.trino.sql.planner.rewrite.Dereferences.getBase;

/**
 * Reads the used fields of a row next to the table scan, so the other fields are neither read nor carried through the plan.
 * <p>
 * The walk goes from the root to the tables. A projection that reads fields of a row hands them to a projection
 * below its source, which is visited next. The whole row stops there, unless something else still uses it.
 */
final class DereferencePushdown
{
    private final NormalizationContext context;

    private DereferencePushdown(NormalizationContext context)
    {
        this.context = context;
    }

    static PlanNode pushDereferences(PlanNode plan, NormalizationContext context)
    {
        if (!readsFields(plan)) {
            return plan;
        }
        return new DereferencePushdown(context).push(plan);
    }

    private static boolean readsFields(PlanNode plan)
    {
        return searchFrom(plan)
                .where(node -> extractExpressionsNonRecursive(node).stream()
                        .anyMatch(expression -> preOrder(expression).anyMatch(FieldReference.class::isInstance)))
                .matches();
    }

    private PlanNode push(PlanNode node)
    {
        PlanNode current = switch (node) {
            case FilterNode filter when filter.getSource() instanceof TableScanNode -> extractFromFilter(filter).orElse(filter);
            case ProjectNode project when project.getSource() instanceof UnionNode union -> ProjectionRewrites.pushThroughUnion(project, union, true, context.symbolAllocator(), context.idAllocator()).orElse(project);
            case ProjectNode project -> pushThroughSource(project).orElse(project);
            default -> node;
        };

        return replaceChildren(current, current.getSources().stream()
                .map(this::push)
                .collect(toImmutableList()));
    }

    /**
     * The connector can only use a predicate on a field if the table scan returns that field as a column.
     */
    private Optional<PlanNode> extractFromFilter(FilterNode filter)
    {
        Set<FieldReference> dereferences = extractRowSubscripts(ImmutableList.of(filter.getPredicate()), true);
        if (dereferences.isEmpty()) {
            return Optional.empty();
        }
        Assignments fields = Assignments.of(dereferences, context.symbolAllocator());
        PlanNode source = filter.getSource();
        return Optional.of(new ProjectNode(
                context.nextId(),
                new FilterNode(
                        context.nextId(),
                        new ProjectNode(
                                context.nextId(),
                                source,
                                Assignments.builder()
                                        .putIdentities(source.getOutputSymbols())
                                        .putAll(fields)
                                        .build()),
                        replaceExpression(filter.getPredicate(), invert(fields))),
                Assignments.identity(filter.getOutputSymbols())));
    }

    private Optional<PlanNode> pushThroughSource(ProjectNode project)
    {
        PlanNode source = project.getSource();
        if (source instanceof ProjectNode inner) {
            return moveIntoProject(project, inner);
        }
        Optional<Set<Symbol>> keys = extractKeys(source);
        if (keys.isEmpty()) {
            return Optional.empty();
        }

        List<Expression> sourceExpressions = extractSourceExpressions(source);
        Set<Symbol> inputs = source.getSources().stream()
                .flatMap(input -> input.getOutputSymbols().stream())
                .collect(toImmutableSet());
        Set<FieldReference> dereferences = extractRowSubscripts(
                ImmutableList.<Expression>builder()
                        .addAll(project.getAssignments().expressions())
                        .addAll(sourceExpressions)
                        .build(),
                false).stream()
                .filter(dereference -> !keys.get().contains(getBase(dereference)) && inputs.contains(getBase(dereference)))
                .collect(toImmutableSet());
        if (dereferences.isEmpty()) {
            return Optional.empty();
        }

        Assignments fields = Assignments.of(dereferences, context.symbolAllocator());
        Map<Expression, Reference> replacements = invert(fields);
        Assignments assignments = project.getAssignments().rewrite(expression -> replaceExpression(expression, replacements));

        // A row that is only used for these fields is not needed anymore
        Set<Symbol> unusedRows = new HashSet<>();
        dereferences.forEach(dereference -> unusedRows.add(getBase(dereference)));
        unusedRows.removeAll(SymbolsExtractor.extractUnique(assignments.expressions()));
        sourceExpressions.forEach(expression -> unusedRows.removeAll(SymbolsExtractor.extractUnique(replaceExpression(expression, replacements))));

        List<PlanNode> newInputs = source.getSources().stream()
                .map(input -> addFields(input, fields, unusedRows))
                .collect(toImmutableList());
        return Optional.of(new ProjectNode(
                context.nextId(),
                rewriteSource(source, newInputs, assignments, fields, unusedRows, replacements),
                assignments));
    }

    /**
     * Reads the fields in the inner projection. A new projection below it would only have to move again.
     */
    private Optional<PlanNode> moveIntoProject(ProjectNode project, ProjectNode inner)
    {
        Set<FieldReference> dereferences = extractRowSubscripts(project.getAssignments().expressions(), false).stream()
                .filter(dereference -> inner.getAssignments().isIdentity(getBase(dereference)))
                .collect(toImmutableSet());
        if (dereferences.isEmpty()) {
            return Optional.empty();
        }

        Assignments fields = Assignments.of(dereferences, context.symbolAllocator());
        Map<Expression, Reference> replacements = invert(fields);
        Assignments assignments = project.getAssignments().rewrite(expression -> replaceExpression(expression, replacements));
        Set<Symbol> usedSymbols = SymbolsExtractor.extractUnique(assignments.expressions());
        return Optional.of(new ProjectNode(
                context.nextId(),
                new ProjectNode(
                        inner.getId(),
                        inner.getSource(),
                        Assignments.builder()
                                .putAll(inner.getAssignments().filter(usedSymbols::contains))
                                .putAll(fields)
                                .build()),
                assignments));
    }

    private PlanNode addFields(PlanNode input, Assignments fields, Set<Symbol> unusedRows)
    {
        Set<Symbol> inputSymbols = ImmutableSet.copyOf(input.getOutputSymbols());
        Assignments.Builder assignments = Assignments.builder();
        boolean changed = false;
        for (Map.Entry<Symbol, Expression> field : fields.entrySet()) {
            if (inputSymbols.contains(getBase((FieldReference) field.getValue()))) {
                assignments.put(field.getKey(), field.getValue());
                changed = true;
            }
        }
        if (!changed) {
            return input;
        }
        inputSymbols.stream()
                .filter(symbol -> !unusedRows.contains(symbol))
                .forEach(assignments::putIdentity);
        return new ProjectNode(context.nextId(), input, assignments.build());
    }

    private static PlanNode rewriteSource(
            PlanNode source,
            List<PlanNode> inputs,
            Assignments outputs,
            Assignments fields,
            Set<Symbol> unusedRows,
            Map<Expression, Reference> replacements)
    {
        return switch (source) {
            case FilterNode filter -> new FilterNode(filter.getId(), inputs.getFirst(), replaceExpression(filter.getPredicate(), replacements));
            case JoinNode join -> {
                Set<Symbol> usedSymbols = SymbolsExtractor.extractUnique(outputs.expressions());
                yield new JoinNode(
                        join.getId(),
                        join.getType(),
                        inputs.get(0),
                        inputs.get(1),
                        join.getCriteria(),
                        inputs.get(0).getOutputSymbols().stream().filter(usedSymbols::contains).collect(toImmutableList()),
                        inputs.get(1).getOutputSymbols().stream().filter(usedSymbols::contains).collect(toImmutableList()),
                        join.isMaySkipOutputDuplicates(),
                        join.getFilter().map(filter -> replaceExpression(filter, replacements)),
                        join.getDistributionType(),
                        join.isSpillable(),
                        join.getDynamicFilters(),
                        join.getReorderJoinStatsAndCost());
            }
            case UnnestNode unnest -> new UnnestNode(
                    unnest.getId(),
                    inputs.getFirst(),
                    ImmutableList.<Symbol>builder()
                            .addAll(unnest.getReplicateSymbols().stream()
                                    .filter(symbol -> !unusedRows.contains(symbol))
                                    .iterator())
                            .addAll(fields.outputs())
                            .build(),
                    unnest.getMappings(),
                    unnest.getOrdinalitySymbol(),
                    unnest.getJoinType());
            case WindowNode window -> new WindowNode(
                    window.getId(),
                    inputs.getFirst(),
                    window.getSpecification(),
                    window.getWindowFunctions().entrySet().stream()
                            .collect(toImmutableMap(Map.Entry::getKey, entry -> new WindowNode.Function(
                                    entry.getValue().getResolvedFunction(),
                                    entry.getValue().getArguments().stream()
                                            .map(argument -> replaceExpression(argument, replacements))
                                            .collect(toImmutableList()),
                                    entry.getValue().getOrderingScheme(),
                                    entry.getValue().getFrame(),
                                    entry.getValue().isIgnoreNulls(),
                                    entry.getValue().isDistinct()))),
                    window.getPrePartitionedInputs(),
                    window.getPreSortedOrderPrefix());
            default -> source.replaceChildren(inputs);
        };
    }

    /**
     * Returns the expressions of the node that can read fields of a row
     */
    private static List<Expression> extractSourceExpressions(PlanNode node)
    {
        return switch (node) {
            case FilterNode filter -> ImmutableList.of(filter.getPredicate());
            case JoinNode join -> join.getFilter().map(ImmutableList::of).orElse(ImmutableList.of());
            case WindowNode window -> window.getWindowFunctions().values().stream()
                    .flatMap(function -> function.getArguments().stream())
                    .collect(toImmutableList());
            default -> ImmutableList.of();
        };
    }

    /**
     * Returns the inputs that the node itself uses. The node needs the whole row of them, so reading a field below the
     * node would only add a column. The result is empty for a node that does not pass its input through.
     */
    private static Optional<Set<Symbol>> extractKeys(PlanNode node)
    {
        return switch (node) {
            case FilterNode _, AssignUniqueId _ -> Optional.of(ImmutableSet.of());
            case JoinNode join -> Optional.of(join.getCriteria().stream()
                    .flatMap(clause -> ImmutableList.of(clause.getLeft(), clause.getRight()).stream())
                    .collect(toImmutableSet()));
            case SemiJoinNode semiJoin -> Optional.of(ImmutableSet.of(semiJoin.getSourceJoinSymbol()));
            case UnnestNode unnest -> Optional.of(unnest.getMappings().stream()
                    .map(UnnestNode.Mapping::getInput)
                    .collect(toImmutableSet()));
            case LimitNode limit -> Optional.of(ImmutableSet.<Symbol>builder()
                    .addAll(limit.getTiesResolvingScheme().map(OrderingScheme::orderBy).orElse(ImmutableList.of()))
                    .addAll(limit.getPreSortedInputs())
                    .build());
            case SortNode sort -> Optional.of(ImmutableSet.copyOf(sort.getOrderingScheme().orderBy()));
            case TopNNode topN -> Optional.of(ImmutableSet.copyOf(topN.getOrderingScheme().orderBy()));
            case MarkDistinctNode markDistinct -> Optional.of(ImmutableSet.copyOf(markDistinct.getDistinctSymbols()));
            case RowNumberNode rowNumber -> Optional.of(ImmutableSet.copyOf(rowNumber.getPartitionBy()));
            case TopNRankingNode ranking -> Optional.of(extractKeys(ranking.getSpecification()));
            case WindowNode window -> Optional.of(ImmutableSet.<Symbol>builder()
                    .addAll(extractKeys(window.getSpecification()))
                    .addAll(window.getWindowFunctions().values().stream()
                            .flatMap(function -> function.getOrderingScheme().stream())
                            .flatMap(orderingScheme -> orderingScheme.orderBy().stream())
                            .iterator())
                    .build());
            default -> Optional.empty();
        };
    }

    private static Set<Symbol> extractKeys(DataOrganizationSpecification specification)
    {
        return ImmutableSet.<Symbol>builder()
                .addAll(specification.partitionBy())
                .addAll(specification.orderingScheme().map(OrderingScheme::orderBy).orElse(ImmutableList.of()))
                .build();
    }

    private static Map<Expression, Reference> invert(Assignments assignments)
    {
        Map<Expression, Reference> inverse = new HashMap<>();
        assignments.assignments().forEach((symbol, expression) -> inverse.put(expression, symbol.toSymbolReference()));
        return inverse;
    }
}
