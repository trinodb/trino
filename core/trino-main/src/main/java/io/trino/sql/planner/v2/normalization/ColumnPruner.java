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
import com.google.common.collect.ImmutableListMultimap;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.Session;
import io.trino.metadata.Metadata;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.Row;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolsExtractor;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.AggregationNode.Aggregation;
import io.trino.sql.planner.plan.ApplyNode;
import io.trino.sql.planner.plan.AssignUniqueId;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.CorrelatedJoinNode;
import io.trino.sql.planner.plan.DistinctLimitNode;
import io.trino.sql.planner.plan.EnforceSingleRowNode;
import io.trino.sql.planner.plan.ExceptNode;
import io.trino.sql.planner.plan.ExchangeNode;
import io.trino.sql.planner.plan.ExplainAnalyzeNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.GroupIdNode;
import io.trino.sql.planner.plan.IntersectNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.LimitNode;
import io.trino.sql.planner.plan.MarkDistinctNode;
import io.trino.sql.planner.plan.MergeWriterNode;
import io.trino.sql.planner.plan.OffsetNode;
import io.trino.sql.planner.plan.OutputNode;
import io.trino.sql.planner.plan.PatternRecognitionNode;
import io.trino.sql.planner.plan.PatternRecognitionNode.Measure;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.RowNumberNode;
import io.trino.sql.planner.plan.SampleNode;
import io.trino.sql.planner.plan.SemiJoinNode;
import io.trino.sql.planner.plan.SetOperationNode;
import io.trino.sql.planner.plan.SortNode;
import io.trino.sql.planner.plan.SpatialJoinNode;
import io.trino.sql.planner.plan.TableExecuteNode;
import io.trino.sql.planner.plan.TableFunctionNode.PassThroughColumn;
import io.trino.sql.planner.plan.TableFunctionNode.PassThroughSpecification;
import io.trino.sql.planner.plan.TableFunctionProcessorNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.TableWriterNode;
import io.trino.sql.planner.plan.TopNNode;
import io.trino.sql.planner.plan.TopNRankingNode;
import io.trino.sql.planner.plan.UnionNode;
import io.trino.sql.planner.plan.UnnestNode;
import io.trino.sql.planner.plan.ValuesNode;
import io.trino.sql.planner.plan.WindowNode;
import io.trino.sql.planner.rewrite.TableScans;
import io.trino.sql.planner.rowpattern.ExpressionAndValuePointers;

import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterables.getOnlyElement;
import static com.google.common.collect.Maps.filterKeys;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.planner.optimizations.QueryCardinalityUtil.extractTotalCardinality;
import static io.trino.sql.planner.plan.AggregationNode.Step.SINGLE;
import static io.trino.sql.planner.plan.ChildReplacer.replaceChildren;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.plan.JoinType.LEFT;
import static io.trino.sql.planner.plan.JoinType.RIGHT;
import static io.trino.sql.planner.plan.RowsPerMatch.WINDOW;
import static io.trino.sql.planner.plan.SkipToPosition.PAST_LAST;
import static io.trino.util.MoreLists.filteredCopy;
import static java.lang.Math.max;
import static java.util.Objects.requireNonNull;

/**
 * Drops the columns that nothing reads, and the nodes that only computed such columns.
 * <p>
 * This is one walk from the root to the leaves. A node receives the set of the columns that its parent reads, drops the
 * outputs that are not in the set, and hands each of its inputs the set of the columns that it still reads. A node that
 * cannot drop an output, like a filter, gets a projection above it, so that a join or an exchange never carries the column.
 */
public final class ColumnPruner
{
    private final Metadata metadata;
    private final Session session;
    private final PlanNodeIdAllocator idAllocator;
    private final Map<Symbol, Integer> ids = new HashMap<>();
    // The columns read by the subquery that the walk is in, which includes columns of the query around it
    private SymbolSet read = new SymbolSet(4);

    private ColumnPruner(Metadata metadata, Session session, PlanNodeIdAllocator idAllocator)
    {
        this.metadata = requireNonNull(metadata, "metadata is null");
        this.session = requireNonNull(session, "session is null");
        this.idAllocator = requireNonNull(idAllocator, "idAllocator is null");
    }

    static PlanNode pruneColumns(PlanNode plan, NormalizationContext context)
    {
        return pruneColumns(plan, context.metadata(), context.session(), context.idAllocator());
    }

    public static PlanNode pruneColumns(PlanNode plan, Metadata metadata, Session session, PlanNodeIdAllocator idAllocator)
    {
        ColumnPruner pruner = new ColumnPruner(metadata, session, idAllocator);
        SymbolSet required = new SymbolSet(4);
        pruner.addAll(required, plan.getOutputSymbols());
        return pruner.prune(plan, required);
    }

    /**
     * Returns a plan that has all the required columns, but can have more
     */
    private PlanNode prune(PlanNode node, SymbolSet required)
    {
        return switch (node) {
            case OutputNode output -> pruneSource(output, required(output.getOutputSymbols()));
            case ExplainAnalyzeNode explain -> pruneSource(explain, required(explain.getActualOutputs()));
            case ProjectNode project -> pruneProject(project, required);
            case FilterNode filter -> {
                SymbolSet inputs = new SymbolSet(required);
                addReferences(inputs, filter.getPredicate());
                yield pruneSource(filter, inputs);
            }
            case JoinNode join -> pruneJoin(join, required);
            case SemiJoinNode semiJoin -> pruneSemiJoin(semiJoin, required);
            case SpatialJoinNode spatialJoin -> pruneSpatialJoin(spatialJoin, required);
            case AggregationNode aggregation -> pruneAggregation(aggregation, required);
            case GroupIdNode groupId -> pruneGroupId(groupId, required);
            case MarkDistinctNode markDistinct -> pruneMarkDistinct(markDistinct, required);
            case WindowNode window -> pruneWindow(window, required);
            case RowNumberNode rowNumber -> pruneRowNumber(rowNumber, required);
            case TopNRankingNode topNRanking -> {
                SymbolSet inputs = without(required, topNRanking.getRankingSymbol());
                addAll(inputs, topNRanking.getPartitionBy());
                addAll(inputs, topNRanking.getOrderingScheme().orderBy());
                yield pruneSource(topNRanking, inputs);
            }
            case PatternRecognitionNode patternRecognition -> prunePatternRecognition(patternRecognition, required);
            case TopNNode topN -> {
                SymbolSet inputs = new SymbolSet(required);
                addAll(inputs, topN.getOrderingScheme().orderBy());
                yield pruneSource(topN, inputs);
            }
            case SortNode sort -> {
                SymbolSet inputs = new SymbolSet(required);
                addAll(inputs, sort.getOrderingScheme().orderBy());
                yield pruneSource(sort, inputs);
            }
            case LimitNode limit -> {
                SymbolSet inputs = new SymbolSet(required);
                limit.getTiesResolvingScheme().ifPresent(orderingScheme -> addAll(inputs, orderingScheme.orderBy()));
                addAll(inputs, limit.getPreSortedInputs());
                yield pruneSource(limit, inputs);
            }
            case DistinctLimitNode distinctLimit -> pruneSource(distinctLimit, required(distinctLimit.getOutputSymbols()));
            case OffsetNode _, SampleNode _, EnforceSingleRowNode _ -> pruneSource(node, required);
            case AssignUniqueId assignUniqueId -> contains(required, assignUniqueId.getIdColumn()) ?
                    pruneSource(assignUniqueId, without(required, assignUniqueId.getIdColumn())) :
                    prune(assignUniqueId.getSource(), required);
            case UnionNode union -> pruneUnion(union, required);
            case ExchangeNode exchange -> pruneExchange(exchange);
            case IntersectNode _, ExceptNode _ -> pruneSetOperation((SetOperationNode) node);
            case ApplyNode apply -> pruneApply(apply, required);
            case CorrelatedJoinNode correlatedJoin -> pruneCorrelatedJoin(correlatedJoin, required);
            case UnnestNode unnest -> pruneUnnest(unnest, required);
            case TableFunctionProcessorNode tableFunction -> pruneTableFunction(tableFunction, required);
            case TableScanNode tableScan -> TableScans.pruneColumns(tableScan, ImmutableSet.copyOf(keep(tableScan.getOutputSymbols(), required)), metadata, session);
            case ValuesNode values -> pruneValues(values, required);
            case TableWriterNode writer -> pruneTableWriter(writer);
            case TableExecuteNode execute -> {
                SymbolSet inputs = required(execute.getColumns());
                execute.getPartitioningScheme().ifPresent(scheme -> addAll(inputs, scheme.getPartitioning().getColumns()));
                yield pruneSource(execute, inputs);
            }
            case MergeWriterNode writer -> pruneSource(writer, required(writer.getProjectedSymbols()));
            // The other nodes read all the columns of their sources
            default -> replaceChildren(node, node.getSources().stream()
                    .map(source -> prune(source, required(source.getOutputSymbols())))
                    .collect(toImmutableList()));
        };
    }

    /**
     * Returns a plan that has exactly the required columns that the given plan has
     */
    private PlanNode pruneExactly(PlanNode node, SymbolSet required)
    {
        PlanNode pruned = prune(node, required);
        List<Symbol> outputs = pruned.getOutputSymbols();
        List<Symbol> kept = keep(outputs, required);
        if (kept == outputs) {
            return pruned;
        }
        return new ProjectNode(idAllocator.getNextId(), pruned, Assignments.identity(kept));
    }

    private PlanNode pruneSource(PlanNode node, SymbolSet required)
    {
        PlanNode source = getOnlyElement(node.getSources());
        PlanNode newSource = pruneExactly(source, required);
        return newSource == source ? node : node.replaceChildren(ImmutableList.of(newSource));
    }

    private PlanNode pruneProject(ProjectNode project, SymbolSet required)
    {
        Assignments assignments = project.getAssignments();
        SymbolSet inputs = new SymbolSet(required.size());
        int kept = 0;
        boolean identity = true;
        for (Map.Entry<Symbol, Expression> assignment : assignments.entrySet()) {
            if (contains(required, assignment.getKey())) {
                kept++;
                addReferences(inputs, assignment.getValue());
                identity &= assignment.getValue() instanceof Reference reference && reference.name().equals(assignment.getKey().name());
            }
        }

        PlanNode source = prune(project.getSource(), inputs);
        if (identity && source.getOutputSymbols().size() == kept) {
            return source;
        }
        if (kept == assignments.size()) {
            return source == project.getSource() ? project : new ProjectNode(project.getId(), source, assignments);
        }
        return new ProjectNode(project.getId(), source, assignments.filter(symbol -> contains(required, symbol)));
    }

    private PlanNode pruneJoin(JoinNode join, SymbolSet required)
    {
        SymbolSet inputs = new SymbolSet(required);
        for (JoinNode.EquiJoinClause clause : join.getCriteria()) {
            add(inputs, clause.getLeft());
            add(inputs, clause.getRight());
        }
        join.getFilter().ifPresent(filter -> addReferences(inputs, filter));

        PlanNode left = pruneExactly(join.getLeft(), inputs);
        PlanNode right = pruneExactly(join.getRight(), inputs);
        List<Symbol> leftOutputs = keep(join.getLeftOutputSymbols(), required);
        List<Symbol> rightOutputs = keep(join.getRightOutputSymbols(), required);
        if (left == join.getLeft() && right == join.getRight() && leftOutputs == join.getLeftOutputSymbols() && rightOutputs == join.getRightOutputSymbols()) {
            return join;
        }
        return new JoinNode(
                join.getId(),
                join.getType(),
                left,
                right,
                join.getCriteria(),
                leftOutputs,
                rightOutputs,
                join.isMaySkipOutputDuplicates(),
                join.getFilter(),
                join.getDistributionType(),
                join.isSpillable(),
                join.getDynamicFilters(),
                join.getReorderJoinStatsAndCost());
    }

    private PlanNode pruneSemiJoin(SemiJoinNode semiJoin, SymbolSet required)
    {
        if (!contains(required, semiJoin.getSemiJoinOutput())) {
            return prune(semiJoin.getSource(), required);
        }
        SymbolSet inputs = without(required, semiJoin.getSemiJoinOutput());
        add(inputs, semiJoin.getSourceJoinSymbol());
        return replaceChildren(semiJoin, ImmutableList.of(
                pruneExactly(semiJoin.getSource(), inputs),
                pruneExactly(semiJoin.getFilteringSource(), required(ImmutableList.of(semiJoin.getFilteringSourceJoinSymbol())))));
    }

    private PlanNode pruneSpatialJoin(SpatialJoinNode spatialJoin, SymbolSet required)
    {
        SymbolSet inputs = new SymbolSet(required);
        addReferences(inputs, spatialJoin.getFilter());
        spatialJoin.getLeftPartitionSymbol().ifPresent(symbol -> add(inputs, symbol));
        spatialJoin.getRightPartitionSymbol().ifPresent(symbol -> add(inputs, symbol));

        PlanNode left = pruneExactly(spatialJoin.getLeft(), inputs);
        PlanNode right = pruneExactly(spatialJoin.getRight(), inputs);
        List<Symbol> outputs = keep(spatialJoin.getOutputSymbols(), required);
        if (left == spatialJoin.getLeft() && right == spatialJoin.getRight() && outputs == spatialJoin.getOutputSymbols()) {
            return spatialJoin;
        }
        return new SpatialJoinNode(
                spatialJoin.getId(),
                spatialJoin.getType(),
                left,
                right,
                outputs,
                spatialJoin.getFilter(),
                spatialJoin.getLeftPartitionSymbol(),
                spatialJoin.getRightPartitionSymbol(),
                spatialJoin.getKdbTree());
    }

    private PlanNode pruneAggregation(AggregationNode aggregation, SymbolSet required)
    {
        Map<Symbol, Aggregation> aggregations = keep(aggregation.getAggregations(), required);
        if (aggregations.isEmpty() && aggregation.getStep() == SINGLE && aggregation.hasSingleGlobalAggregation()) {
            // A global aggregation has one row, whatever its input is
            return new ValuesNode(aggregation.getId(), 1);
        }

        SymbolSet inputs = required(aggregation.getGroupingKeys());
        for (Aggregation function : aggregations.values()) {
            for (Expression argument : function.getArguments()) {
                addReferences(inputs, argument);
            }
            function.getFilter().ifPresent(symbol -> add(inputs, symbol));
            function.getMask().ifPresent(symbol -> add(inputs, symbol));
            function.getOrderingScheme().ifPresent(orderingScheme -> addAll(inputs, orderingScheme.orderBy()));
        }
        PlanNode source = pruneExactly(aggregation.getSource(), inputs);
        if (source == aggregation.getSource() && aggregations == aggregation.getAggregations()) {
            return aggregation;
        }
        return AggregationNode.builderFrom(aggregation)
                .setSource(source)
                .setAggregations(aggregations)
                .build();
    }

    private PlanNode pruneGroupId(GroupIdNode groupId, SymbolSet required)
    {
        List<Symbol> arguments = keep(groupId.getAggregationArguments(), required);
        SymbolSet inputs = required(arguments);
        addAll(inputs, groupId.getGroupingColumns().values());
        PlanNode source = pruneExactly(groupId.getSource(), inputs);
        if (source == groupId.getSource() && arguments == groupId.getAggregationArguments()) {
            return groupId;
        }
        return new GroupIdNode(groupId.getId(), source, groupId.getGroupingSets(), groupId.getGroupingColumns(), arguments, groupId.getGroupIdSymbol());
    }

    private PlanNode pruneMarkDistinct(MarkDistinctNode markDistinct, SymbolSet required)
    {
        if (!contains(required, markDistinct.getMarkerSymbol())) {
            return prune(markDistinct.getSource(), required);
        }
        SymbolSet inputs = without(required, markDistinct.getMarkerSymbol());
        addAll(inputs, markDistinct.getDistinctSymbols());
        return pruneSource(markDistinct, inputs);
    }

    private PlanNode pruneWindow(WindowNode window, SymbolSet required)
    {
        Map<Symbol, WindowNode.Function> functions = keep(window.getWindowFunctions(), required);
        if (functions.isEmpty()) {
            return prune(window.getSource(), required);
        }

        SymbolSet inputs = new SymbolSet(required);
        for (Symbol symbol : functions.keySet()) {
            inputs.remove(id(symbol));
        }
        for (WindowNode.Function function : functions.values()) {
            addAll(inputs, SymbolsExtractor.extractUnique(function));
        }
        addAll(inputs, window.getPartitionBy());
        window.getOrderingScheme().ifPresent(orderingScheme -> addAll(inputs, orderingScheme.orderBy()));

        PlanNode source = pruneExactly(window.getSource(), inputs);
        if (source == window.getSource() && functions == window.getWindowFunctions()) {
            return window;
        }
        return new WindowNode(window.getId(), source, window.getSpecification(), functions, window.getPrePartitionedInputs(), window.getPreSortedOrderPrefix());
    }

    private PlanNode pruneRowNumber(RowNumberNode rowNumber, SymbolSet required)
    {
        if (!contains(required, rowNumber.getRowNumberSymbol())) {
            if (rowNumber.getMaxRowCountPerPartition().isEmpty()) {
                return prune(rowNumber.getSource(), required);
            }
            // A limit may return other rows than the first ones
            if (rowNumber.getPartitionBy().isEmpty() && !rowNumber.isOrderSensitive()) {
                return new LimitNode(rowNumber.getId(), pruneExactly(rowNumber.getSource(), required), rowNumber.getMaxRowCountPerPartition().get(), false);
            }
        }
        SymbolSet inputs = without(required, rowNumber.getRowNumberSymbol());
        addAll(inputs, rowNumber.getPartitionBy());
        return pruneSource(rowNumber, inputs);
    }

    private PlanNode prunePatternRecognition(PatternRecognitionNode node, SymbolSet required)
    {
        Map<Symbol, WindowNode.Function> functions = keep(node.getWindowFunctions(), required);
        Map<Symbol, Measure> measures = keep(node.getMeasures(), required);
        boolean passesAllRows = node.getRowsPerMatch() == WINDOW || (node.getRowsPerMatch().isUnmatchedRows() && node.getSkipToPosition() == PAST_LAST);
        if (functions.isEmpty() && measures.isEmpty() && passesAllRows) {
            return prune(node.getSource(), required);
        }

        SymbolSet inputs = new SymbolSet(required.size());
        for (Symbol symbol : node.getSource().getOutputSymbols()) {
            if (contains(required, symbol)) {
                add(inputs, symbol);
            }
        }
        addAll(inputs, node.getPartitionBy());
        node.getOrderingScheme().ifPresent(orderingScheme -> addAll(inputs, orderingScheme.orderBy()));
        node.getCommonBaseFrame().flatMap(WindowNode.Frame::getEndValue).ifPresent(symbol -> add(inputs, symbol));
        for (WindowNode.Function function : functions.values()) {
            addAll(inputs, SymbolsExtractor.extractUnique(function));
        }
        for (Measure measure : measures.values()) {
            addAll(inputs, measure.getExpressionAndValuePointers().getInputSymbols());
        }
        for (ExpressionAndValuePointers definition : node.getVariableDefinitions().values()) {
            addAll(inputs, definition.getInputSymbols());
        }

        PlanNode source = pruneExactly(node.getSource(), inputs);
        if (source == node.getSource() && functions == node.getWindowFunctions() && measures == node.getMeasures()) {
            return node;
        }
        return new PatternRecognitionNode(
                node.getId(),
                source,
                node.getSpecification(),
                node.getPrePartitionedInputs(),
                node.getPreSortedOrderPrefix(),
                functions,
                measures,
                node.getCommonBaseFrame(),
                node.getRowsPerMatch(),
                node.getSkipToLabels(),
                node.getSkipToPosition(),
                node.isInitial(),
                node.getPattern(),
                node.getVariableDefinitions());
    }

    private PlanNode pruneUnion(UnionNode union, SymbolSet required)
    {
        List<Symbol> outputs = keep(union.getOutputSymbols(), required);
        ImmutableList.Builder<PlanNode> newSources = ImmutableList.builderWithExpectedSize(union.getSources().size());
        for (int i = 0; i < union.getSources().size(); i++) {
            SymbolSet inputs = new SymbolSet(required.size());
            for (Symbol output : outputs) {
                add(inputs, union.getSymbolMapping().get(output).get(i));
            }
            newSources.add(pruneExactly(union.getSources().get(i), inputs));
        }
        List<PlanNode> sources = newSources.build();
        if (outputs == union.getOutputSymbols()) {
            return replaceChildren(union, sources);
        }
        ImmutableListMultimap.Builder<Symbol, Symbol> outputToInputs = ImmutableListMultimap.builder();
        for (Symbol output : outputs) {
            outputToInputs.putAll(output, union.getSymbolMapping().get(output));
        }
        return new UnionNode(union.getId(), sources, outputToInputs.build(), outputs);
    }

    /**
     * The search has decided which columns an exchange returns. All readers of a shared plan need the same ones.
     */
    private PlanNode pruneExchange(ExchangeNode exchange)
    {
        ImmutableList.Builder<PlanNode> sources = ImmutableList.builderWithExpectedSize(exchange.getSources().size());
        for (int i = 0; i < exchange.getSources().size(); i++) {
            sources.add(pruneExactly(exchange.getSources().get(i), required(exchange.getInputs().get(i))));
        }
        return replaceChildren(exchange, sources.build());
    }

    /**
     * An intersection or a difference compares all of its columns
     */
    private PlanNode pruneSetOperation(SetOperationNode node)
    {
        ImmutableList.Builder<PlanNode> sources = ImmutableList.builderWithExpectedSize(node.getSources().size());
        for (int i = 0; i < node.getSources().size(); i++) {
            sources.add(pruneExactly(node.getSources().get(i), required(node.sourceOutputLayout(i))));
        }
        return replaceChildren(node, sources.build());
    }

    private PlanNode pruneApply(ApplyNode apply, SymbolSet required)
    {
        Map<Symbol, ApplyNode.SetExpression> assignments = keep(apply.getSubqueryAssignments(), required);
        if (assignments.isEmpty()) {
            return prune(apply.getInput(), required);
        }

        SymbolSet assignmentInputs = new SymbolSet(required.size());
        for (ApplyNode.SetExpression assignment : assignments.values()) {
            addAll(assignmentInputs, assignment.inputs());
        }
        PrunedSubquery subquery = pruneSubquery(apply.getSubquery(), assignmentInputs, apply.getCorrelation());
        SymbolSet inputs = new SymbolSet(required);
        inputs.addAll(assignmentInputs);
        addAll(inputs, subquery.correlation());
        for (Symbol symbol : assignments.keySet()) {
            inputs.remove(id(symbol));
        }
        PlanNode input = pruneExactly(apply.getInput(), inputs);
        if (input == apply.getInput() && subquery.plan() == apply.getSubquery() && subquery.correlation() == apply.getCorrelation() && assignments == apply.getSubqueryAssignments()) {
            return apply;
        }
        return new ApplyNode(apply.getId(), input, subquery.plan(), assignments, subquery.correlation(), apply.getOriginSubquery());
    }

    private PlanNode pruneCorrelatedJoin(CorrelatedJoinNode join, SymbolSet required)
    {
        PlanNode input = join.getInput();
        PlanNode subquery = join.getSubquery();
        boolean alwaysMatches = join.getFilter().equals(TRUE);
        if (!containsAny(required, subquery.getOutputSymbols())) {
            if ((join.getType() == INNER && alwaysMatches && extractTotalCardinality(subquery).isScalar()) || (join.getType() == LEFT && extractTotalCardinality(subquery).isAtMostScalar())) {
                return prune(input, required);
            }
        }

        SymbolSet inputs = new SymbolSet(required);
        addReferences(inputs, join.getFilter());
        PrunedSubquery prunedSubquery = pruneSubquery(subquery, inputs, join.getCorrelation());
        if (prunedSubquery.correlation().isEmpty() && !containsAny(required, input.getOutputSymbols())) {
            if ((join.getType() == INNER && alwaysMatches && extractTotalCardinality(input).isScalar()) || (join.getType() == RIGHT && extractTotalCardinality(input).isAtMostScalar())) {
                return prunedSubquery.plan();
            }
        }

        addAll(inputs, prunedSubquery.correlation());
        PlanNode prunedInput = pruneExactly(input, inputs);
        if (prunedInput == input && prunedSubquery.plan() == subquery && prunedSubquery.correlation() == join.getCorrelation()) {
            return join;
        }
        return new CorrelatedJoinNode(join.getId(), prunedInput, prunedSubquery.plan(), prunedSubquery.correlation(), join.getType(), join.getFilter(), join.getOriginSubquery());
    }

    /**
     * @param correlation the columns of the query around the subquery that the subquery still reads
     */
    private record PrunedSubquery(PlanNode plan, List<Symbol> correlation) {}

    private PrunedSubquery pruneSubquery(PlanNode subquery, SymbolSet required, List<Symbol> correlation)
    {
        SymbolSet readOutside = read;
        read = new SymbolSet(readOutside.size());
        PlanNode plan = pruneExactly(subquery, required);
        List<Symbol> readCorrelation = keep(correlation, read);
        readOutside.addAll(read);
        read = readOutside;
        return new PrunedSubquery(plan, readCorrelation);
    }

    private PlanNode pruneUnnest(UnnestNode unnest, SymbolSet required)
    {
        List<Symbol> replicateSymbols = keep(unnest.getReplicateSymbols(), required);
        Optional<Symbol> ordinalitySymbol = unnest.getOrdinalitySymbol().filter(symbol -> contains(required, symbol));
        SymbolSet inputs = required(replicateSymbols);
        for (UnnestNode.Mapping mapping : unnest.getMappings()) {
            add(inputs, mapping.getInput());
        }
        PlanNode source = pruneExactly(unnest.getSource(), inputs);
        if (source == unnest.getSource() && replicateSymbols == unnest.getReplicateSymbols() && ordinalitySymbol.equals(unnest.getOrdinalitySymbol())) {
            return unnest;
        }
        return new UnnestNode(unnest.getId(), source, replicateSymbols, unnest.getMappings(), ordinalitySymbol, unnest.getJoinType());
    }

    private PlanNode pruneTableFunction(TableFunctionProcessorNode node, SymbolSet required)
    {
        if (node.getSource().isEmpty()) {
            return node;
        }
        SymbolSet inputs = new SymbolSet(required.size());
        ImmutableList.Builder<PassThroughSpecification> passThroughSpecifications = ImmutableList.builder();
        for (PassThroughSpecification specification : node.getPassThroughSpecifications()) {
            List<PassThroughColumn> columns = filteredCopy(specification.columns(), column -> contains(required, column.symbol()));
            columns.forEach(column -> add(inputs, column.symbol()));
            passThroughSpecifications.add(new PassThroughSpecification(specification.declaredAsPassThrough(), columns));
        }
        node.getRequiredSymbols().forEach(symbols -> addAll(inputs, symbols));
        node.getSpecification().ifPresent(specification -> {
            addAll(inputs, specification.partitionBy());
            specification.orderingScheme().ifPresent(orderingScheme -> addAll(inputs, orderingScheme.orderBy()));
        });
        Optional<Map<Symbol, Symbol>> markerSymbols = node.getMarkerSymbols()
                .map(mapping -> ImmutableMap.copyOf(filterKeys(mapping, symbol -> contains(inputs, symbol))));
        markerSymbols.ifPresent(mapping -> addAll(inputs, mapping.values()));
        return new TableFunctionProcessorNode(
                node.getId(),
                node.getName(),
                node.getProperOutputs(),
                Optional.of(pruneExactly(node.getSource().get(), inputs)),
                node.isPruneWhenEmpty(),
                passThroughSpecifications.build(),
                node.getRequiredSymbols(),
                markerSymbols,
                node.getSpecification(),
                node.getPrePartitioned(),
                node.getPreSorted(),
                node.getHandle());
    }

    private PlanNode pruneValues(ValuesNode values, SymbolSet required)
    {
        ValuesNode pruned = pruneValueColumns(values, required);
        // The values of a subquery can be columns of the query around it
        pruned.getRows().ifPresent(rows -> rows.forEach(row -> addReferences(read, row)));
        return pruned;
    }

    private ValuesNode pruneValueColumns(ValuesNode values, SymbolSet required)
    {
        List<Symbol> outputs = keep(values.getOutputSymbols(), required);
        if (outputs == values.getOutputSymbols()) {
            return values;
        }
        if (outputs.isEmpty()) {
            return new ValuesNode(values.getId(), values.getRowCount());
        }
        List<Expression> rows = values.getRows().orElseThrow();
        if (!rows.stream().allMatch(Row.class::isInstance)) {
            return values;
        }
        ImmutableList.Builder<Expression> newRows = ImmutableList.builderWithExpectedSize(rows.size());
        for (Expression row : rows) {
            ImmutableList.Builder<Expression> items = ImmutableList.builderWithExpectedSize(outputs.size());
            for (int i = 0; i < values.getOutputSymbols().size(); i++) {
                if (contains(required, values.getOutputSymbols().get(i))) {
                    items.add(((Row) row).items().get(i));
                }
            }
            newRows.add(new Row(items.build()));
        }
        return new ValuesNode(values.getId(), outputs, newRows.build());
    }

    private PlanNode pruneTableWriter(TableWriterNode writer)
    {
        SymbolSet inputs = required(writer.getColumns());
        writer.getPartitioningScheme().ifPresent(scheme -> addAll(inputs, scheme.getPartitioning().getColumns()));
        writer.getStatisticsAggregation().ifPresent(statistics -> {
            addAll(inputs, statistics.getGroupingSymbols());
            statistics.getAggregations().values().forEach(aggregation -> addAll(inputs, SymbolsExtractor.extractUnique(aggregation)));
        });
        return pruneSource(writer, inputs);
    }

    private int id(Symbol symbol)
    {
        Integer id = ids.get(symbol);
        if (id == null) {
            id = ids.size();
            ids.put(symbol, id);
        }
        return id;
    }

    private boolean contains(SymbolSet symbols, Symbol symbol)
    {
        return symbols.contains(id(symbol));
    }

    private boolean containsAny(SymbolSet symbols, List<Symbol> candidates)
    {
        for (Symbol candidate : candidates) {
            if (contains(symbols, candidate)) {
                return true;
            }
        }
        return false;
    }

    private void add(SymbolSet symbols, Symbol symbol)
    {
        int id = id(symbol);
        symbols.add(id);
        read.add(id);
    }

    private void addAll(SymbolSet symbols, Iterable<Symbol> added)
    {
        for (Symbol symbol : added) {
            add(symbols, symbol);
        }
    }

    private void addReferences(SymbolSet symbols, Expression expression)
    {
        if (expression instanceof Reference reference) {
            add(symbols, Symbol.from(reference));
            return;
        }
        for (Expression child : expression.children()) {
            addReferences(symbols, child);
        }
    }

    private SymbolSet required(Iterable<Symbol> symbols)
    {
        SymbolSet required = new SymbolSet(4);
        addAll(required, symbols);
        return required;
    }

    private SymbolSet without(SymbolSet symbols, Symbol symbol)
    {
        SymbolSet result = new SymbolSet(symbols);
        result.remove(id(symbol));
        return result;
    }

    /**
     * Returns the list itself when it keeps all the symbols
     */
    private List<Symbol> keep(List<Symbol> symbols, SymbolSet required)
    {
        for (Symbol symbol : symbols) {
            if (!contains(required, symbol)) {
                return filteredCopy(symbols, candidate -> contains(required, candidate));
            }
        }
        return symbols;
    }

    /**
     * Returns the map itself when it keeps all the entries
     */
    private <T> Map<Symbol, T> keep(Map<Symbol, T> entries, SymbolSet required)
    {
        for (Symbol symbol : entries.keySet()) {
            if (!contains(required, symbol)) {
                return ImmutableMap.copyOf(filterKeys(entries, candidate -> contains(required, candidate)));
            }
        }
        return entries;
    }

    /**
     * A set of symbol ids, with one bit for each symbol of the plan
     */
    private static final class SymbolSet
    {
        private long[] words;

        private SymbolSet(int words)
        {
            this.words = new long[words];
        }

        private SymbolSet(SymbolSet other)
        {
            this.words = other.words.clone();
        }

        private int size()
        {
            return words.length;
        }

        private void add(int id)
        {
            int word = id >> 6;
            if (word >= words.length) {
                words = Arrays.copyOf(words, max(word + 1, words.length * 2));
            }
            words[word] |= 1L << id;
        }

        private void addAll(SymbolSet other)
        {
            if (other.words.length > words.length) {
                words = Arrays.copyOf(words, other.words.length);
            }
            for (int word = 0; word < other.words.length; word++) {
                words[word] |= other.words[word];
            }
        }

        private void remove(int id)
        {
            int word = id >> 6;
            if (word < words.length) {
                words[word] &= ~(1L << id);
            }
        }

        private boolean contains(int id)
        {
            int word = id >> 6;
            return word < words.length && (words[word] & (1L << id)) != 0;
        }
    }
}
