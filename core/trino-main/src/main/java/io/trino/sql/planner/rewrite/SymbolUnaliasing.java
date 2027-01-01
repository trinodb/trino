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
import com.google.common.collect.ImmutableListMultimap;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.ListMultimap;
import io.trino.cost.PlanNodeStatsEstimate;
import io.trino.spi.connector.ColumnHandle;
import io.trino.sql.DynamicFilters;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.Row;
import io.trino.sql.planner.DeterminismEvaluator;
import io.trino.sql.planner.NodeAndMappings;
import io.trino.sql.planner.OrderingScheme;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolAllocator;
import io.trino.sql.planner.optimizations.SymbolMapper;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.ApplyNode;
import io.trino.sql.planner.plan.AssignUniqueId;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.CorrelatedJoinNode;
import io.trino.sql.planner.plan.DataOrganizationSpecification;
import io.trino.sql.planner.plan.DistinctLimitNode;
import io.trino.sql.planner.plan.DynamicFilterId;
import io.trino.sql.planner.plan.EnforceSingleRowNode;
import io.trino.sql.planner.plan.ExceptNode;
import io.trino.sql.planner.plan.ExchangeNode;
import io.trino.sql.planner.plan.ExplainAnalyzeNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.GroupIdNode;
import io.trino.sql.planner.plan.IndexJoinNode;
import io.trino.sql.planner.plan.IndexSourceNode;
import io.trino.sql.planner.plan.IntersectNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.LimitNode;
import io.trino.sql.planner.plan.MarkDistinctNode;
import io.trino.sql.planner.plan.MergeProcessorNode;
import io.trino.sql.planner.plan.MergeWriterNode;
import io.trino.sql.planner.plan.OffsetNode;
import io.trino.sql.planner.plan.OutputNode;
import io.trino.sql.planner.plan.PatternRecognitionNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.PlanVisitor;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.RemoteSourceNode;
import io.trino.sql.planner.plan.RowNumberNode;
import io.trino.sql.planner.plan.SampleNode;
import io.trino.sql.planner.plan.SemiJoinNode;
import io.trino.sql.planner.plan.SimplePlanRewriter;
import io.trino.sql.planner.plan.SimpleTableExecuteNode;
import io.trino.sql.planner.plan.SortNode;
import io.trino.sql.planner.plan.SpatialJoinNode;
import io.trino.sql.planner.plan.StatisticsWriterNode;
import io.trino.sql.planner.plan.TableDeleteNode;
import io.trino.sql.planner.plan.TableExecuteNode;
import io.trino.sql.planner.plan.TableFinishNode;
import io.trino.sql.planner.plan.TableFunctionNode;
import io.trino.sql.planner.plan.TableFunctionNode.PassThroughColumn;
import io.trino.sql.planner.plan.TableFunctionNode.PassThroughSpecification;
import io.trino.sql.planner.plan.TableFunctionNode.TableArgumentProperties;
import io.trino.sql.planner.plan.TableFunctionProcessorNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.TableUpdateNode;
import io.trino.sql.planner.plan.TableWriterNode;
import io.trino.sql.planner.plan.TopNNode;
import io.trino.sql.planner.plan.TopNRankingNode;
import io.trino.sql.planner.plan.UnionNode;
import io.trino.sql.planner.plan.UnnestNode;
import io.trino.sql.planner.plan.ValuesNode;
import io.trino.sql.planner.plan.WindowNode;

import java.util.AbstractMap.SimpleEntry;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.IntStream;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.collect.Streams.forEachPair;
import static io.trino.sql.DynamicFilters.getDescriptor;
import static io.trino.sql.DynamicFilters.replaceDynamicFilterId;
import static io.trino.sql.ir.IrUtils.combineConjuncts;
import static io.trino.sql.ir.IrUtils.extractConjuncts;
import static io.trino.sql.planner.optimizations.SymbolMapper.symbolMapper;
import static io.trino.sql.planner.optimizations.SymbolMapper.symbolReallocator;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.plan.SimplePlanRewriter.rewriteWith;
import static io.trino.type.TypeUtils.equalValuesAreIndistinguishable;
import static java.util.Objects.requireNonNull;

/**
 * Re-maps symbol references that are just aliases of each other (e.g., due to projections like {@code $0 := $1})
 * <p>
 * E.g.,
 * <p>
 * {@code Output[$0, $1] -> Project[$0 := $2, $1 := $3 * 100] -> Aggregate[$2, $3 := sum($4)] -> ...}
 * <p>
 * gets rewritten as
 * <p>
 * {@code Output[$2, $1] -> Project[$2, $1 := $3 * 100] -> Aggregate[$2, $3 := sum($4)] -> ...}
 */
public final class SymbolUnaliasing
{
    private SymbolUnaliasing() {}

    /**
     * Replaces symbols that are only other names of a symbol with that symbol, except that the columns of the queries around
     * a subquery stay apart from the output of the subquery.
     * Also removes the projections that only gave other names to symbols, and the equal columns of a union.
     */
    public static PlanNode unaliasSymbols(PlanNode plan)
    {
        return unaliasSymbols(plan, Mode.SIMPLIFY, true);
    }

    /**
     * Replaces symbols that are only other names of a symbol with that symbol.
     * Unlike {@link #unaliasSymbols}, keeps every projection and every column of a union.
     *
     * @param keepOuterColumnsApart whether the columns of the queries around a subquery stay apart from the output of the subquery
     */
    public static PlanNode unaliasSymbolsKeepingNodes(PlanNode plan, boolean keepOuterColumnsApart)
    {
        return unaliasSymbols(plan, Mode.KEEP_NODES, keepOuterColumnsApart);
    }

    private static PlanNode unaliasSymbols(PlanNode plan, Mode mode, boolean keepOuterColumnsApart)
    {
        requireNonNull(plan, "plan is null");

        Visitor visitor = new Visitor(mode, keepOuterColumnsApart, SymbolMapper::symbolMapper);
        PlanAndMappings result = plan.accept(visitor, UnaliasContext.EMPTY);
        return updateDynamicFilterIds(result.root(), visitor.dynamicFilterIdMap());
    }

    /**
     * Replaces all symbols in the plan with new symbols.
     * The returned plan has different output than the original plan. Also, the order of symbols might change during symbol replacement.
     * Symbols in the list `fields` are replaced maintaining the order so they might be used to match original symbols with their replacements.
     * Replacing symbols helps avoid collisions when symbols or parts of the plan are reused.
     * Like {@link #unaliasSymbols}, this removes projections and columns of a union that are redundant.
     */
    public static NodeAndMappings reallocateSymbols(PlanNode plan, List<Symbol> fields, SymbolAllocator symbolAllocator)
    {
        return reallocateSymbols(plan, fields, symbolAllocator, Mode.SIMPLIFY);
    }

    /**
     * Replaces all symbols in the plan with new symbols.
     * Unlike {@link #reallocateSymbols}, keeps every projection and every column of a union.
     */
    public static NodeAndMappings reallocateSymbolsKeepingNodes(PlanNode plan, List<Symbol> fields, SymbolAllocator symbolAllocator)
    {
        return reallocateSymbols(plan, fields, symbolAllocator, Mode.KEEP_NODES);
    }

    private static NodeAndMappings reallocateSymbols(PlanNode plan, List<Symbol> fields, SymbolAllocator symbolAllocator, Mode mode)
    {
        requireNonNull(plan, "plan is null");
        requireNonNull(fields, "fields is null");
        requireNonNull(symbolAllocator, "symbolAllocator is null");

        Visitor visitor = new Visitor(mode, true, mapping -> symbolReallocator(mapping, symbolAllocator));
        PlanAndMappings result = plan.accept(visitor, UnaliasContext.EMPTY);
        return new NodeAndMappings(updateDynamicFilterIds(result.root(), visitor.dynamicFilterIdMap()), symbolMapper(result.mappings()).map(fields));
    }

    private static PlanNode updateDynamicFilterIds(PlanNode plan, Map<DynamicFilterId, DynamicFilterId> dynamicFilterIdMap)
    {
        if (dynamicFilterIdMap.isEmpty()) {
            return plan;
        }
        return rewriteWith(new DynamicFilterVisitor(dynamicFilterIdMap), plan);
    }

    private enum Mode
    {
        /**
         * Only replaces symbols.
         */
        KEEP_NODES,
        /**
         * Also removes what is redundant once the symbols are replaced.
         */
        SIMPLIFY,
    }

    private static class Visitor
            extends PlanVisitor<PlanAndMappings, UnaliasContext>
    {
        private final Mode mode;
        private final boolean keepOuterColumnsApart;
        private final Function<Map<Symbol, Symbol>, SymbolMapper> mapperProvider;
        private final Map<DynamicFilterId, DynamicFilterId> dynamicFilterIdMap = new HashMap<>();
        // right key to left key of earlier inner joins that kept both keys
        private final Map<Symbol, Symbol> equalKeys = new HashMap<>();

        public Visitor(Mode mode, boolean keepOuterColumnsApart, Function<Map<Symbol, Symbol>, SymbolMapper> mapperProvider)
        {
            this.mode = requireNonNull(mode, "mode is null");
            this.keepOuterColumnsApart = keepOuterColumnsApart;
            this.mapperProvider = requireNonNull(mapperProvider, "mapperProvider is null");
        }

        private SymbolMapper symbolMapper(Map<Symbol, Symbol> mappings)
        {
            return mapperProvider.apply(mappings);
        }

        public Map<DynamicFilterId, DynamicFilterId> dynamicFilterIdMap()
        {
            return ImmutableMap.copyOf(dynamicFilterIdMap);
        }

        @Override
        protected PlanAndMappings visitPlan(PlanNode node, UnaliasContext context)
        {
            throw new UnsupportedOperationException("Unsupported plan node " + node.getClass().getSimpleName());
        }

        @Override
        public PlanAndMappings visitAggregation(AggregationNode node, UnaliasContext context)
        {
            PlanAndMappings rewrittenSource = node.getSource().accept(this, context);
            Map<Symbol, Symbol> mapping = new HashMap<>(rewrittenSource.mappings());
            SymbolMapper mapper = symbolMapper(mapping);

            AggregationNode rewrittenAggregation = mapper.map(node, rewrittenSource.root());

            return new PlanAndMappings(rewrittenAggregation, mapping);
        }

        @Override
        public PlanAndMappings visitGroupId(GroupIdNode node, UnaliasContext context)
        {
            PlanAndMappings rewrittenSource = node.getSource().accept(this, context);
            Map<Symbol, Symbol> mapping = new HashMap<>(rewrittenSource.mappings());
            SymbolMapper mapper = symbolMapper(mapping);

            GroupIdNode rewrittenGroupId = mapper.map(node, rewrittenSource.root());

            return new PlanAndMappings(rewrittenGroupId, mapping);
        }

        @Override
        public PlanAndMappings visitExplainAnalyze(ExplainAnalyzeNode node, UnaliasContext context)
        {
            PlanAndMappings rewrittenSource = node.getSource().accept(this, context);
            Map<Symbol, Symbol> mapping = new HashMap<>(rewrittenSource.mappings());
            SymbolMapper mapper = symbolMapper(mapping);

            Symbol newOutputSymbol = mapper.map(node.getOutputSymbol());
            List<Symbol> actualOutputs = mapper.map(node.getActualOutputs());

            return new PlanAndMappings(
                    new ExplainAnalyzeNode(node.getId(), rewrittenSource.root(), newOutputSymbol, actualOutputs, node.isVerbose()),
                    mapping);
        }

        @Override
        public PlanAndMappings visitMarkDistinct(MarkDistinctNode node, UnaliasContext context)
        {
            PlanAndMappings rewrittenSource = node.getSource().accept(this, context);
            Map<Symbol, Symbol> mapping = new HashMap<>(rewrittenSource.mappings());
            SymbolMapper mapper = symbolMapper(mapping);

            Symbol newMarkerSymbol = mapper.map(node.getMarkerSymbol());
            List<Symbol> newDistinctSymbols = mapper.mapAndDistinct(node.getDistinctSymbols());

            return new PlanAndMappings(
                    new MarkDistinctNode(
                            node.getId(),
                            rewrittenSource.root(),
                            newMarkerSymbol,
                            newDistinctSymbols),
                    mapping);
        }

        @Override
        public PlanAndMappings visitUnnest(UnnestNode node, UnaliasContext context)
        {
            PlanAndMappings rewrittenSource = node.getSource().accept(this, context);
            Map<Symbol, Symbol> mapping = new HashMap<>(rewrittenSource.mappings());
            SymbolMapper mapper = symbolMapper(mapping);

            List<Symbol> newReplicateSymbols = mapper.mapAndDistinct(node.getReplicateSymbols());

            ImmutableList.Builder<UnnestNode.Mapping> newMappings = ImmutableList.builder();
            for (UnnestNode.Mapping unnestMapping : node.getMappings()) {
                newMappings.add(new UnnestNode.Mapping(mapper.map(unnestMapping.getInput()), mapper.map(unnestMapping.getOutputs())));
            }

            Optional<Symbol> newOrdinalitySymbol = node.getOrdinalitySymbol().map(mapper::map);

            return new PlanAndMappings(
                    new UnnestNode(
                            node.getId(),
                            rewrittenSource.root(),
                            newReplicateSymbols,
                            newMappings.build(),
                            newOrdinalitySymbol,
                            node.getJoinType()),
                    mapping);
        }

        @Override
        public PlanAndMappings visitWindow(WindowNode node, UnaliasContext context)
        {
            PlanAndMappings rewrittenSource = node.getSource().accept(this, context);
            Map<Symbol, Symbol> mapping = new HashMap<>(rewrittenSource.mappings());
            SymbolMapper mapper = symbolMapper(mapping);

            WindowNode rewrittenWindow = mapper.map(node, rewrittenSource.root());

            return new PlanAndMappings(rewrittenWindow, mapping);
        }

        @Override
        public PlanAndMappings visitPatternRecognition(PatternRecognitionNode node, UnaliasContext context)
        {
            PlanAndMappings rewrittenSource = node.getSource().accept(this, context);
            Map<Symbol, Symbol> mapping = new HashMap<>(rewrittenSource.mappings());
            SymbolMapper mapper = symbolMapper(mapping);

            PatternRecognitionNode rewrittenPatternRecognition = mapper.map(node, rewrittenSource.root());

            return new PlanAndMappings(rewrittenPatternRecognition, mapping);
        }

        @Override
        public PlanAndMappings visitTableFunction(TableFunctionNode node, UnaliasContext context)
        {
            Map<Symbol, Symbol> mapping = new HashMap<>(context.correlationMapping());
            SymbolMapper mapper = symbolMapper(mapping);

            List<Symbol> newProperOutputs = mapper.map(node.getProperOutputs());

            ImmutableList.Builder<PlanNode> newSources = ImmutableList.builder();
            ImmutableList.Builder<TableArgumentProperties> newTableArgumentProperties = ImmutableList.builder();

            for (int i = 0; i < node.getSources().size(); i++) {
                PlanAndMappings newSource = node.getSources().get(i).accept(this, context);
                newSources.add(newSource.root());

                SymbolMapper inputMapper = symbolMapper(new HashMap<>(newSource.mappings()));
                TableArgumentProperties properties = node.getTableArgumentProperties().get(i);
                Optional<DataOrganizationSpecification> newSpecification = properties.specification().map(inputMapper::mapAndDistinct);
                PassThroughSpecification newPassThroughSpecification = new PassThroughSpecification(
                        properties.passThroughSpecification().declaredAsPassThrough(),
                        properties.passThroughSpecification().columns().stream()
                                .map(column -> new PassThroughColumn(
                                        inputMapper.map(column.symbol()),
                                        column.isPartitioningColumn()))
                                .collect(toImmutableList()));
                newTableArgumentProperties.add(new TableArgumentProperties(
                        properties.argumentName(),
                        properties.rowSemantics(),
                        properties.pruneWhenEmpty(),
                        newPassThroughSpecification,
                        inputMapper.map(properties.requiredColumns()),
                        newSpecification));
            }

            return new PlanAndMappings(
                    new TableFunctionNode(
                            node.getId(),
                            node.getName(),
                            node.getFunctionCatalog(),
                            node.getArguments(),
                            newProperOutputs,
                            newSources.build(),
                            newTableArgumentProperties.build(),
                            node.getCopartitioningLists(),
                            node.getHandle()),
                    mapping);
        }

        @Override
        public PlanAndMappings visitTableFunctionProcessor(TableFunctionProcessorNode node, UnaliasContext context)
        {
            if (node.getSource().isEmpty()) {
                Map<Symbol, Symbol> mapping = new HashMap<>(context.correlationMapping());
                SymbolMapper mapper = symbolMapper(mapping);
                return new PlanAndMappings(
                        new TableFunctionProcessorNode(
                                node.getId(),
                                node.getName(),
                                mapper.map(node.getProperOutputs()),
                                Optional.empty(),
                                node.isPruneWhenEmpty(),
                                ImmutableList.of(),
                                ImmutableList.of(),
                                Optional.empty(),
                                Optional.empty(),
                                ImmutableSet.of(),
                                0,
                                node.getHandle()),
                        mapping);
            }

            PlanAndMappings rewrittenSource = node.getSource().orElseThrow().accept(this, context);
            Map<Symbol, Symbol> mapping = new HashMap<>(rewrittenSource.mappings());
            SymbolMapper mapper = symbolMapper(mapping);

            TableFunctionProcessorNode rewrittenTableFunctionProcessor = mapper.map(node, rewrittenSource.root());

            return new PlanAndMappings(rewrittenTableFunctionProcessor, mapping);
        }

        @Override
        public PlanAndMappings visitTableScan(TableScanNode node, UnaliasContext context)
        {
            Map<Symbol, Symbol> mapping = new HashMap<>(context.correlationMapping());
            SymbolMapper mapper = symbolMapper(mapping);

            List<Symbol> newOutputs = mapper.map(node.getOutputSymbols());

            Optional<PlanNodeStatsEstimate> statistics = node.getStatistics();
            PlanNodeStatsEstimate.Builder newStatistics = PlanNodeStatsEstimate.builder();
            statistics.ifPresent(stats -> newStatistics.setOutputRowCount(stats.getOutputRowCount()));
            Map<Symbol, ColumnHandle> newAssignments = new HashMap<>();
            node.getAssignments().forEach((symbol, handle) -> {
                Symbol newSymbol = mapper.map(symbol);
                newAssignments.put(newSymbol, handle);
                statistics.ifPresent(stats -> newStatistics.addSymbolStatistics(newSymbol, stats.getSymbolStatistics(symbol)));
            });
            // The new assignments can have another order, which is visible in the plan
            if (mode == Mode.SIMPLIFY && newAssignments.equals(node.getAssignments())) {
                return new PlanAndMappings(node, mapping);
            }

            return new PlanAndMappings(
                    new TableScanNode(
                            node.getId(),
                            node.getTable(),
                            newOutputs,
                            newAssignments,
                            node.getEnforcedConstraint(),
                            statistics.isPresent() ? Optional.of(newStatistics.build()) : Optional.empty(),
                            node.isUpdateTarget(),
                            node.getUseConnectorNodePartitioning()),
                    mapping);
        }

        @Override
        public PlanAndMappings visitRemoteSource(RemoteSourceNode node, UnaliasContext context)
        {
            Map<Symbol, Symbol> mapping = new HashMap<>(context.correlationMapping());
            SymbolMapper mapper = symbolMapper(mapping);

            List<Symbol> newOutputs = mapper.mapAndDistinct(node.getOutputSymbols());
            Optional<OrderingScheme> newOrderingScheme = node.getOrderingScheme().map(mapper::map);

            return new PlanAndMappings(
                    new RemoteSourceNode(
                            node.getId(),
                            node.getSourceFragmentIds(),
                            newOutputs,
                            newOrderingScheme,
                            node.getExchangeType(),
                            node.getRetryPolicy()),
                    mapping);
        }

        @Override
        public PlanAndMappings visitOffset(OffsetNode node, UnaliasContext context)
        {
            PlanAndMappings rewrittenSource = node.getSource().accept(this, context);

            return new PlanAndMappings(
                    node.replaceChildren(ImmutableList.of(rewrittenSource.root())),
                    rewrittenSource.mappings());
        }

        @Override
        public PlanAndMappings visitLimit(LimitNode node, UnaliasContext context)
        {
            PlanAndMappings rewrittenSource = node.getSource().accept(this, context);
            Map<Symbol, Symbol> mapping = new HashMap<>(rewrittenSource.mappings());
            SymbolMapper mapper = symbolMapper(mapping);

            LimitNode rewrittenLimit = mapper.map(node, rewrittenSource.root());

            return new PlanAndMappings(rewrittenLimit, mapping);
        }

        @Override
        public PlanAndMappings visitDistinctLimit(DistinctLimitNode node, UnaliasContext context)
        {
            PlanAndMappings rewrittenSource = node.getSource().accept(this, context);
            Map<Symbol, Symbol> mapping = new HashMap<>(rewrittenSource.mappings());
            SymbolMapper mapper = symbolMapper(mapping);

            DistinctLimitNode rewrittenDistinctLimit = mapper.map(node, rewrittenSource.root());

            return new PlanAndMappings(rewrittenDistinctLimit, mapping);
        }

        @Override
        public PlanAndMappings visitSample(SampleNode node, UnaliasContext context)
        {
            PlanAndMappings rewrittenSource = node.getSource().accept(this, context);

            return new PlanAndMappings(
                    node.replaceChildren(ImmutableList.of(rewrittenSource.root())),
                    rewrittenSource.mappings());
        }

        @Override
        public PlanAndMappings visitValues(ValuesNode node, UnaliasContext context)
        {
            Map<Symbol, Symbol> mapping = new HashMap<>(context.correlationMapping());
            SymbolMapper mapper = symbolMapper(mapping);

            // nothing to map: no output symbols and no expressions
            if (node.getRows().isEmpty()) {
                return new PlanAndMappings(node, mapping);
            }

            // if any of ValuesNode's rows is specified by expression other than Row, we cannot reason about individual fields
            if (node.getRows().get().stream().anyMatch(row -> !(row instanceof Row))) {
                List<Expression> newRows = node.getRows().get().stream()
                        .map(mapper::map)
                        .collect(toImmutableList());
                List<Symbol> newOutputs = node.getOutputSymbols().stream()
                        .map(mapper::map)
                        .distinct()
                        .collect(toImmutableList());
                checkState(newOutputs.size() == node.getOutputSymbols().size(), "duplicate output symbol in Values");
                return new PlanAndMappings(
                        new ValuesNode(node.getId(), newOutputs, newRows),
                        mapping);
            }

            ImmutableList.Builder<SimpleEntry<Symbol, List<Expression>>> rewrittenAssignmentsBuilder = ImmutableList.builder();
            for (int i = 0; i < node.getOutputSymbols().size(); i++) {
                ImmutableList.Builder<Expression> expressionsBuilder = ImmutableList.builder();
                for (Expression row : node.getRows().get()) {
                    expressionsBuilder.add(mapper.map(((Row) row).items().get(i)));
                }
                rewrittenAssignmentsBuilder.add(new SimpleEntry<>(mapper.map(node.getOutputSymbols().get(i)), expressionsBuilder.build()));
            }
            List<SimpleEntry<Symbol, List<Expression>>> rewrittenAssignments = rewrittenAssignmentsBuilder.build();

            // prune duplicate outputs and corresponding expressions. assert that duplicate outputs result from same input expressions
            Map<Symbol, List<Expression>> deduplicateAssignments = rewrittenAssignments.stream()
                    .collect(toImmutableMap(SimpleEntry::getKey, SimpleEntry::getValue, (previous, current) -> {
                        checkState(previous.equals(current), "different expressions mapped to the same output symbol");
                        return previous;
                    }));

            List<Symbol> newOutputs = ImmutableList.copyOf(deduplicateAssignments.keySet());

            List<ImmutableList.Builder<Expression>> newRows = new ArrayList<>(node.getRowCount());
            for (int i = 0; i < node.getRowCount(); i++) {
                newRows.add(ImmutableList.builder());
            }
            for (List<Expression> expressions : deduplicateAssignments.values()) {
                for (int i = 0; i < expressions.size(); i++) {
                    newRows.get(i).add(expressions.get(i));
                }
            }

            return new PlanAndMappings(
                    new ValuesNode(
                            node.getId(),
                            newOutputs,
                            newRows.stream()
                                    .map(ImmutableList.Builder::build)
                                    .map(Row::new)
                                    .collect(toImmutableList())),
                    mapping);
        }

        @Override
        public PlanAndMappings visitTableDelete(TableDeleteNode node, UnaliasContext context)
        {
            Map<Symbol, Symbol> mapping = new HashMap<>(context.correlationMapping());
            SymbolMapper mapper = symbolMapper(mapping);

            Symbol newOutput = mapper.map(node.getOutput());

            return new PlanAndMappings(
                    new TableDeleteNode(node.getId(), node.getTarget(), newOutput),
                    mapping);
        }

        @Override
        public PlanAndMappings visitTableUpdate(TableUpdateNode node, UnaliasContext context)
        {
            Map<Symbol, Symbol> mapping = new HashMap<>(context.correlationMapping());
            SymbolMapper mapper = symbolMapper(mapping);

            Symbol newOutput = mapper.map(node.getOutput());

            return new PlanAndMappings(
                    new TableUpdateNode(node.getId(), node.getTarget(), newOutput),
                    mapping);
        }

        @Override
        public PlanAndMappings visitTableExecute(TableExecuteNode node, UnaliasContext context)
        {
            PlanAndMappings rewrittenSource = node.getSource().accept(this, context);
            Map<Symbol, Symbol> mapping = new HashMap<>(rewrittenSource.mappings());
            SymbolMapper mapper = symbolMapper(mapping);

            TableExecuteNode rewrittenTableExecute = mapper.map(node, rewrittenSource.root());

            return new PlanAndMappings(rewrittenTableExecute, mapping);
        }

        @Override
        public PlanAndMappings visitSimpleTableExecuteNode(SimpleTableExecuteNode node, UnaliasContext context)
        {
            Map<Symbol, Symbol> mapping = new HashMap<>(context.correlationMapping());
            SymbolMapper mapper = symbolMapper(mapping);

            return new PlanAndMappings(
                    new SimpleTableExecuteNode(
                            node.getId(),
                            mapper.map(node.getOutputSymbols()),
                            node.getExecuteHandle()),
                    mapping);
        }

        @Override
        public PlanAndMappings visitMergeWriter(MergeWriterNode node, UnaliasContext context)
        {
            PlanAndMappings rewrittenSource = node.getSource().accept(this, context);
            Map<Symbol, Symbol> mapping = new HashMap<>(rewrittenSource.mappings());
            SymbolMapper mapper = symbolMapper(mapping);

            MergeWriterNode rewrittenMerge = mapper.map(node, rewrittenSource.root());

            return new PlanAndMappings(rewrittenMerge, mapping);
        }

        @Override
        public PlanAndMappings visitMergeProcessor(MergeProcessorNode node, UnaliasContext context)
        {
            PlanAndMappings rewrittenSource = node.getSource().accept(this, context);
            Map<Symbol, Symbol> mapping = new HashMap<>(rewrittenSource.mappings());
            SymbolMapper mapper = symbolMapper(mapping);

            MergeProcessorNode mergeProcessorNode = mapper.map(node, rewrittenSource.root());

            return new PlanAndMappings(mergeProcessorNode, mapping);
        }

        @Override
        public PlanAndMappings visitStatisticsWriterNode(StatisticsWriterNode node, UnaliasContext context)
        {
            PlanAndMappings rewrittenSource = node.getSource().accept(this, context);
            Map<Symbol, Symbol> mapping = new HashMap<>(rewrittenSource.mappings());
            SymbolMapper mapper = symbolMapper(mapping);

            StatisticsWriterNode rewrittenStatisticsWriter = mapper.map(node, rewrittenSource.root());

            return new PlanAndMappings(rewrittenStatisticsWriter, mapping);
        }

        @Override
        public PlanAndMappings visitTableWriter(TableWriterNode node, UnaliasContext context)
        {
            PlanAndMappings rewrittenSource = node.getSource().accept(this, context);
            Map<Symbol, Symbol> mapping = new HashMap<>(rewrittenSource.mappings());
            SymbolMapper mapper = symbolMapper(mapping);

            TableWriterNode rewrittenTableWriter = mapper.map(node, rewrittenSource.root());

            return new PlanAndMappings(rewrittenTableWriter, mapping);
        }

        @Override
        public PlanAndMappings visitTableFinish(TableFinishNode node, UnaliasContext context)
        {
            PlanAndMappings rewrittenSource = node.getSource().accept(this, context);
            Map<Symbol, Symbol> mapping = new HashMap<>(rewrittenSource.mappings());
            SymbolMapper mapper = symbolMapper(mapping);

            TableFinishNode rewrittenTableFinish = mapper.map(node, rewrittenSource.root());

            return new PlanAndMappings(rewrittenTableFinish, mapping);
        }

        @Override
        public PlanAndMappings visitRowNumber(RowNumberNode node, UnaliasContext context)
        {
            PlanAndMappings rewrittenSource = node.getSource().accept(this, context);
            Map<Symbol, Symbol> mapping = new HashMap<>(rewrittenSource.mappings());
            SymbolMapper mapper = symbolMapper(mapping);

            RowNumberNode rewrittenRowNumber = mapper.map(node, rewrittenSource.root());

            return new PlanAndMappings(rewrittenRowNumber, mapping);
        }

        @Override
        public PlanAndMappings visitTopNRanking(TopNRankingNode node, UnaliasContext context)
        {
            PlanAndMappings rewrittenSource = node.getSource().accept(this, context);
            Map<Symbol, Symbol> mapping = new HashMap<>(rewrittenSource.mappings());
            SymbolMapper mapper = symbolMapper(mapping);

            TopNRankingNode rewrittenTopNRanking = mapper.map(node, rewrittenSource.root());

            return new PlanAndMappings(rewrittenTopNRanking, mapping);
        }

        @Override
        public PlanAndMappings visitTopN(TopNNode node, UnaliasContext context)
        {
            PlanAndMappings rewrittenSource = node.getSource().accept(this, context);
            Map<Symbol, Symbol> mapping = new HashMap<>(rewrittenSource.mappings());
            SymbolMapper mapper = symbolMapper(mapping);

            TopNNode rewrittenTopN = mapper.map(node, rewrittenSource.root());

            return new PlanAndMappings(rewrittenTopN, mapping);
        }

        @Override
        public PlanAndMappings visitSort(SortNode node, UnaliasContext context)
        {
            PlanAndMappings rewrittenSource = node.getSource().accept(this, context);
            Map<Symbol, Symbol> mapping = new HashMap<>(rewrittenSource.mappings());
            SymbolMapper mapper = symbolMapper(mapping);

            OrderingScheme newOrderingScheme = mapper.map(node.getOrderingScheme());

            return new PlanAndMappings(
                    new SortNode(node.getId(), rewrittenSource.root(), newOrderingScheme, node.isPartial()),
                    mapping);
        }

        @Override
        public PlanAndMappings visitFilter(FilterNode node, UnaliasContext context)
        {
            PlanAndMappings rewrittenSource = node.getSource().accept(this, context);
            Map<Symbol, Symbol> mapping = new HashMap<>(rewrittenSource.mappings());
            SymbolMapper mapper = symbolMapper(mapping);

            Expression newPredicate = mapper.map(node.getPredicate());

            return new PlanAndMappings(
                    new FilterNode(node.getId(), rewrittenSource.root(), newPredicate),
                    mapping);
        }

        @Override
        public PlanAndMappings visitProject(ProjectNode node, UnaliasContext context)
        {
            PlanAndMappings rewrittenSource = node.getSource().accept(this, context);

            // Assignment of a form `s -> x` establishes new semantics for symbol s.
            // It is possible though that symbol `s` is present in the source plan, and represents the same or different semantics.
            // As a consequence, any symbol mapping derived from the source plan involving symbol `s` becomes potentially invalid,
            // e.g. `s -> y` or `y -> s` refer to the old semantics of symbol `s`.
            // In such case, the underlying mappings are only used to map projection assignments' values to ensure consistency with the source plan.
            // They aren't used to map projection outputs to avoid:
            // - errors from duplicate assignments
            // - incorrect results from mixed semantics of symbols
            // Also, the underlying mappings aren't passed up the plan, and new mappings aren't derived from projection assignments
            // (with the exception for "deduplicating" mappings for repeated assignments).
            // This can be thought of as a "cut-off" at the point of potentially changed semantics.
            // Note: the issue of ambiguous symbols does not apply to symbols involved in context (correlation) mapping.
            // Those symbols are supposed to represent constant semantics throughout the plan.

            Assignments assignments = node.getAssignments();
            boolean ambiguousSymbolsPresent = redefinesMappedSymbol(assignments, rewrittenSource.mappings(), context.correlationMapping());
            // a reassigned symbol no longer holds the join key it was recorded for
            equalKeys.entrySet().removeIf(entry -> redefines(assignments, entry.getKey()) || redefines(assignments, entry.getValue()));

            Map<Symbol, Symbol> mapping = new HashMap<>(rewrittenSource.mappings());
            SymbolMapper mapper = symbolMapper(mapping);

            // canonicalize and deduplicate ProjectNode assignments
            Map<Symbol, Expression> deduplicateAssignments = new LinkedHashMap<>();
            for (Entry<Symbol, Expression> assignment : node.getAssignments().entrySet()) {
                Symbol output = ambiguousSymbolsPresent ? assignment.getKey() : mapper.map(assignment.getKey());
                Expression expression = mapper.map(assignment.getValue());
                Expression previous = deduplicateAssignments.putIfAbsent(output, expression);
                checkState(previous == null || previous.equals(expression), "Symbol %s already has assignment %s, while adding %s", output, previous, expression);
            }

            // derive new mappings for ProjectNode output symbols
            Map<Symbol, Symbol> newMapping = mappingFromAssignments(deduplicateAssignments, ambiguousSymbolsPresent, context.correlation());

            Map<Symbol, Symbol> outputMapping = new HashMap<>();
            outputMapping.putAll(ambiguousSymbolsPresent ? context.correlationMapping() : mapping);
            outputMapping.putAll(newMapping);

            mapper = symbolMapper(outputMapping);

            // build new Assignments with canonical outputs
            // duplicate entries will be removed by the Builder
            Assignments.Builder newAssignments = Assignments.builder();
            for (Entry<Symbol, Expression> assignment : deduplicateAssignments.entrySet()) {
                newAssignments.put(mapper.map(assignment.getKey()), assignment.getValue());
            }

            ProjectNode project = new ProjectNode(node.getId(), rewrittenSource.root(), newAssignments.build());
            // Nothing is left of a projection that only gave other names to symbols
            boolean redundant = mode == Mode.SIMPLIFY && project.isIdentity() && ImmutableSet.copyOf(project.getOutputSymbols()).equals(ImmutableSet.copyOf(rewrittenSource.root().getOutputSymbols()));
            return new PlanAndMappings(redundant ? rewrittenSource.root() : project, outputMapping);
        }

        /**
         * Whether the projection gives a new meaning to a symbol that the source mapping uses
         */
        private static boolean redefinesMappedSymbol(Assignments assignments, Map<Symbol, Symbol> sourceMapping, Map<Symbol, Symbol> correlationMapping)
        {
            if (sourceMapping.isEmpty()) {
                return false;
            }
            Set<Symbol> mappedSymbols = new HashSet<>(sourceMapping.keySet());
            mappedSymbols.addAll(sourceMapping.values());
            mappedSymbols.removeAll(correlationMapping.keySet());
            mappedSymbols.removeAll(correlationMapping.values());
            for (Symbol output : assignments.outputs()) {
                if (mappedSymbols.contains(output) && !assignments.isIdentity(output)) {
                    return true;
                }
            }
            return false;
        }

        private static boolean redefines(Assignments assignments, Symbol symbol)
        {
            return assignments.outputs().contains(symbol) && !assignments.isIdentity(symbol);
        }

        private Map<Symbol, Symbol> mappingFromAssignments(Map<Symbol, Expression> assignments, boolean ambiguousSymbolsPresent, Set<Symbol> correlation)
        {
            Map<Symbol, Symbol> newMapping = new HashMap<>();
            Map<Expression, Symbol> inputsToOutputs = new HashMap<>();
            for (Entry<Symbol, Expression> assignment : assignments.entrySet()) {
                // A column of the query around the subquery keeps its name there, even if the subquery also has it under another name
                if (correlation.contains(assignment.getKey())) {
                    continue;
                }
                Expression expression = assignment.getValue();
                // 1. for trivial symbol projection, map output symbol to input symbol
                // If the assignment potentially introduces a reused (ambiguous) symbol, do not map output to input
                // to avoid mixing semantics. Input symbols represent semantics as in the source plan,
                // while output symbols represent newly established semantics.
                // A subquery without rows makes its output null, so the output is not the same as the column of the query around it.
                if (expression instanceof Reference reference && !ambiguousSymbolsPresent && !(keepOuterColumnsApart && correlation.contains(Symbol.from(reference)))) {
                    Symbol value = Symbol.from(reference);
                    if (!assignment.getKey().equals(value)) {
                        newMapping.put(assignment.getKey(), value);
                    }
                }
                // 2. map same deterministic expressions within a projection into the same symbol
                // omit NullLiterals since those have ambiguous types
                else if (DeterminismEvaluator.isDeterministic(expression)) {
                    Symbol previous = inputsToOutputs.get(expression);
                    if (previous == null) {
                        inputsToOutputs.put(expression, assignment.getKey());
                    }
                    else {
                        newMapping.put(assignment.getKey(), previous);
                    }
                }
            }
            return newMapping;
        }

        @Override
        public PlanAndMappings visitOutput(OutputNode node, UnaliasContext context)
        {
            PlanAndMappings rewrittenSource = node.getSource().accept(this, context);
            Map<Symbol, Symbol> mapping = new HashMap<>(rewrittenSource.mappings());
            SymbolMapper mapper = symbolMapper(mapping);

            List<Symbol> newOutputs = mapper.map(node.getOutputSymbols());

            return new PlanAndMappings(
                    new OutputNode(node.getId(), rewrittenSource.root(), node.getColumnNames(), newOutputs, node.isOrderSensitive()),
                    mapping);
        }

        @Override
        public PlanAndMappings visitEnforceSingleRow(EnforceSingleRowNode node, UnaliasContext context)
        {
            PlanAndMappings rewrittenSource = node.getSource().accept(this, context);

            return new PlanAndMappings(
                    node.replaceChildren(ImmutableList.of(rewrittenSource.root())),
                    rewrittenSource.mappings());
        }

        @Override
        public PlanAndMappings visitAssignUniqueId(AssignUniqueId node, UnaliasContext context)
        {
            PlanAndMappings rewrittenSource = node.getSource().accept(this, context);
            Map<Symbol, Symbol> mapping = new HashMap<>(rewrittenSource.mappings());
            SymbolMapper mapper = symbolMapper(mapping);

            Symbol newUnique = mapper.map(node.getIdColumn());

            return new PlanAndMappings(
                    new AssignUniqueId(node.getId(), rewrittenSource.root(), newUnique),
                    mapping);
        }

        @Override
        public PlanAndMappings visitApply(ApplyNode node, UnaliasContext context)
        {
            // it is assumed that apart from correlation (and possibly outer correlation), symbols are distinct between Input and Subquery
            // rewrite Input
            PlanAndMappings rewrittenInput = node.getInput().accept(this, context);
            Map<Symbol, Symbol> inputMapping = new HashMap<>(rewrittenInput.mappings());
            SymbolMapper mapper = symbolMapper(inputMapping);

            // rewrite correlation with mapping from Input
            List<Symbol> rewrittenCorrelation = mapper.mapAndDistinct(node.getCorrelation());

            // extract new mappings for correlation symbols to apply in Subquery
            Set<Symbol> correlationSymbols = ImmutableSet.copyOf(node.getCorrelation());
            Map<Symbol, Symbol> correlationMapping = new HashMap<>();
            for (Entry<Symbol, Symbol> entry : inputMapping.entrySet()) {
                if (correlationSymbols.contains(entry.getKey())) {
                    correlationMapping.put(entry.getKey(), mapper.map(entry.getKey()));
                }
            }

            Map<Symbol, Symbol> mappingForSubquery = new HashMap<>();
            mappingForSubquery.putAll(context.correlationMapping());
            mappingForSubquery.putAll(correlationMapping);

            // rewrite Subquery
            PlanAndMappings rewrittenSubquery = node.getSubquery().accept(this, context.forSubquery(mappingForSubquery, rewrittenCorrelation));

            // unify mappings from Input and Subquery to rewrite Subquery assignments
            Map<Symbol, Symbol> resultMapping = new HashMap<>();
            resultMapping.putAll(rewrittenInput.mappings());
            resultMapping.putAll(rewrittenSubquery.mappings());
            mapper = symbolMapper(resultMapping);

            ImmutableList.Builder<Entry<Symbol, ApplyNode.SetExpression>> rewrittenAssignments = ImmutableList.builder();
            for (Entry<Symbol, ApplyNode.SetExpression> assignment : node.getSubqueryAssignments().entrySet()) {
                rewrittenAssignments.add(new SimpleEntry<>(mapper.map(assignment.getKey()), mapper.map(assignment.getValue())));
            }

            // deduplicate assignments
            Map<Symbol, ApplyNode.SetExpression> deduplicateAssignments = rewrittenAssignments.build().stream()
                    .distinct()
                    .collect(toImmutableMap(Entry::getKey, Entry::getValue));

            mapper = symbolMapper(resultMapping);

            // build new Assignments with canonical outputs
            // duplicate entries will be removed by the Builder
            ImmutableMap.Builder<Symbol, ApplyNode.SetExpression> newAssignments = ImmutableMap.builder();
            for (Entry<Symbol, ApplyNode.SetExpression> assignment : deduplicateAssignments.entrySet()) {
                newAssignments.put(mapper.map(assignment.getKey()), assignment.getValue());
            }

            return new PlanAndMappings(
                    new ApplyNode(node.getId(), rewrittenInput.root(), rewrittenSubquery.root(), newAssignments.buildOrThrow(), rewrittenCorrelation, node.getOriginSubquery()),
                    resultMapping);
        }

        @Override
        public PlanAndMappings visitCorrelatedJoin(CorrelatedJoinNode node, UnaliasContext context)
        {
            // it is assumed that apart from correlation (and possibly outer correlation), symbols are distinct between left and right CorrelatedJoin source
            // rewrite Input
            PlanAndMappings rewrittenInput = node.getInput().accept(this, context);
            Map<Symbol, Symbol> inputMapping = new HashMap<>(rewrittenInput.mappings());
            SymbolMapper mapper = symbolMapper(inputMapping);

            // rewrite correlation with mapping from Input
            List<Symbol> rewrittenCorrelation = mapper.mapAndDistinct(node.getCorrelation());

            // extract new mappings for correlation symbols to apply in Subquery
            Set<Symbol> correlationSymbols = ImmutableSet.copyOf(node.getCorrelation());
            Map<Symbol, Symbol> correlationMapping = new HashMap<>();
            for (Entry<Symbol, Symbol> entry : inputMapping.entrySet()) {
                if (correlationSymbols.contains(entry.getKey())) {
                    correlationMapping.put(entry.getKey(), mapper.map(entry.getKey()));
                }
            }

            Map<Symbol, Symbol> mappingForSubquery = new HashMap<>();
            mappingForSubquery.putAll(context.correlationMapping());
            mappingForSubquery.putAll(correlationMapping);

            // rewrite Subquery
            PlanAndMappings rewrittenSubquery = node.getSubquery().accept(this, context.forSubquery(mappingForSubquery, rewrittenCorrelation));

            // unify mappings from Input and Subquery
            Map<Symbol, Symbol> resultMapping = new HashMap<>();
            resultMapping.putAll(rewrittenInput.mappings());
            resultMapping.putAll(rewrittenSubquery.mappings());

            // rewrite filter with unified mapping
            mapper = symbolMapper(resultMapping);
            Expression newFilter = mapper.map(node.getFilter());

            return new PlanAndMappings(
                    new CorrelatedJoinNode(node.getId(), rewrittenInput.root(), rewrittenSubquery.root(), rewrittenCorrelation, node.getType(), newFilter, node.getOriginSubquery()),
                    resultMapping);
        }

        @Override
        public PlanAndMappings visitJoin(JoinNode node, UnaliasContext context)
        {
            // it is assumed that symbols are distinct between left and right join source. Only symbols from outer correlation might be the exception
            PlanAndMappings rewrittenLeft = node.getLeft().accept(this, context);
            PlanAndMappings rewrittenRight = node.getRight().accept(this, context);

            // unify mappings from left and right join source
            Map<Symbol, Symbol> unifiedMapping = new HashMap<>();
            unifiedMapping.putAll(rewrittenLeft.mappings());
            unifiedMapping.putAll(rewrittenRight.mappings());

            SymbolMapper mapper = symbolMapper(unifiedMapping);

            ImmutableList.Builder<JoinNode.EquiJoinClause> builder = ImmutableList.builder();
            for (JoinNode.EquiJoinClause clause : node.getCriteria()) {
                builder.add(new JoinNode.EquiJoinClause(
                        comparedKey(mapper.map(clause.getLeft()), rewrittenLeft.root()),
                        comparedKey(mapper.map(clause.getRight()), rewrittenRight.root())));
            }
            List<JoinNode.EquiJoinClause> newCriteria = builder.build();

            Optional<Expression> newFilter = node.getFilter().map(mapper::map);

            // rewrite dynamic filters
            Map<Symbol, DynamicFilterId> canonicalDynamicFilters = new HashMap<>();
            ImmutableMap.Builder<DynamicFilterId, Symbol> filtersBuilder = ImmutableMap.builder();
            for (Entry<DynamicFilterId, Symbol> entry : node.getDynamicFilters().entrySet()) {
                Symbol canonical = comparedKey(mapper.map(entry.getValue()), rewrittenRight.root());
                DynamicFilterId canonicalDynamicFilterId = canonicalDynamicFilters.putIfAbsent(canonical, entry.getKey());
                if (canonicalDynamicFilterId == null) {
                    filtersBuilder.put(entry.getKey(), canonical);
                }
                else {
                    dynamicFilterIdMap.put(entry.getKey(), canonicalDynamicFilterId);
                }
            }
            Map<DynamicFilterId, Symbol> newDynamicFilters = filtersBuilder.buildOrThrow();

            // derive new mappings from inner join equi criteria
            Map<Symbol, Symbol> newMapping = new HashMap<>();
            if (node.getType() == INNER) {
                for (JoinNode.EquiJoinClause clause : newCriteria) {
                    if (equalValuesAreIndistinguishable(clause.getRight().type())) {
                        // Map right equi-condition symbol to left symbol. This helps to
                        // reuse join node partitioning better as partitioning properties are
                        // only derived from probe side symbols
                        newMapping.put(clause.getRight(), clause.getLeft());
                    }
                    else {
                        // Equal values of some types can still be told apart, as 0.0 and -0.0 can,
                        // so keep the right symbol for such types. A join compares its keys, so a
                        // later join on such a right key can use the left key
                        equalKeys.put(clause.getRight(), clause.getLeft());
                    }
                }
            }

            Map<Symbol, Symbol> outputMapping = new HashMap<>();
            outputMapping.putAll(unifiedMapping);
            outputMapping.putAll(newMapping);

            mapper = symbolMapper(outputMapping);
            List<Symbol> canonicalOutputs = mapper.mapAndDistinct(node.getOutputSymbols());
            List<Symbol> newLeftOutputSymbols = retainAll(canonicalOutputs, rewrittenLeft.root().getOutputSymbols());
            List<Symbol> newRightOutputSymbols = retainAll(canonicalOutputs, rewrittenRight.root().getOutputSymbols());

            return new PlanAndMappings(
                    new JoinNode(
                            node.getId(),
                            node.getType(),
                            rewrittenLeft.root(),
                            rewrittenRight.root(),
                            newCriteria,
                            newLeftOutputSymbols,
                            newRightOutputSymbols,
                            node.isMaySkipOutputDuplicates(),
                            newFilter,
                            node.getDistributionType(),
                            node.isSpillable(),
                            newDynamicFilters,
                            node.getReorderJoinStatsAndCost()),
                    outputMapping);
        }

        private Symbol comparedKey(Symbol key, PlanNode source)
        {
            // the left key of an earlier inner join that equals this key, when the source outputs it
            Symbol equalKey = equalKeys.getOrDefault(key, key);
            if (source.getOutputSymbols().contains(equalKey)) {
                return equalKey;
            }
            return key;
        }

        private static List<Symbol> retainAll(List<Symbol> symbols, List<Symbol> retained)
        {
            Set<Symbol> retainedSet = new HashSet<>(retained);
            ImmutableList.Builder<Symbol> result = ImmutableList.builderWithExpectedSize(symbols.size());
            for (Symbol symbol : symbols) {
                if (retainedSet.contains(symbol)) {
                    result.add(symbol);
                }
            }
            return result.build();
        }

        @Override
        public PlanAndMappings visitSemiJoin(SemiJoinNode node, UnaliasContext context)
        {
            // it is assumed that symbols are distinct between SemiJoin source and filtering source. Only symbols from outer correlation might be the exception
            PlanAndMappings rewrittenSource = node.getSource().accept(this, context);
            PlanAndMappings rewrittenFilteringSource = node.getFilteringSource().accept(this, context);

            Map<Symbol, Symbol> outputMapping = new HashMap<>();
            outputMapping.putAll(rewrittenSource.mappings());
            outputMapping.putAll(rewrittenFilteringSource.mappings());

            SymbolMapper mapper = symbolMapper(outputMapping);

            Symbol newSourceJoinSymbol = mapper.map(node.getSourceJoinSymbol());
            Symbol newFilteringSourceJoinSymbol = mapper.map(node.getFilteringSourceJoinSymbol());
            Symbol newSemiJoinOutput = mapper.map(node.getSemiJoinOutput());

            return new PlanAndMappings(
                    new SemiJoinNode(
                            node.getId(),
                            rewrittenSource.root(),
                            rewrittenFilteringSource.root(),
                            newSourceJoinSymbol,
                            newFilteringSourceJoinSymbol,
                            newSemiJoinOutput,
                            node.getDistributionType(),
                            node.getDynamicFilterId()),
                    outputMapping);
        }

        @Override
        public PlanAndMappings visitSpatialJoin(SpatialJoinNode node, UnaliasContext context)
        {
            // it is assumed that symbols are distinct between left and right SpatialJoin source. Only symbols from outer correlation might be the exception
            PlanAndMappings rewrittenLeft = node.getLeft().accept(this, context);
            PlanAndMappings rewrittenRight = node.getRight().accept(this, context);

            Map<Symbol, Symbol> outputMapping = new HashMap<>();
            outputMapping.putAll(rewrittenLeft.mappings());
            outputMapping.putAll(rewrittenRight.mappings());

            SymbolMapper mapper = symbolMapper(outputMapping);

            List<Symbol> newOutputSymbols = mapper.mapAndDistinct(node.getOutputSymbols());
            Expression newFilter = mapper.map(node.getFilter());
            Optional<Symbol> newLeftPartitionSymbol = node.getLeftPartitionSymbol().map(mapper::map);
            Optional<Symbol> newRightPartitionSymbol = node.getRightPartitionSymbol().map(mapper::map);

            return new PlanAndMappings(
                    new SpatialJoinNode(node.getId(), node.getType(), rewrittenLeft.root(), rewrittenRight.root(), newOutputSymbols, newFilter, newLeftPartitionSymbol, newRightPartitionSymbol, node.getKdbTree()),
                    outputMapping);
        }

        @Override
        public PlanAndMappings visitExchange(ExchangeNode node, UnaliasContext context)
        {
            List<PlanAndMappings> sources = node.getSources().stream()
                    .map(source -> source.accept(this, context))
                    .collect(toImmutableList());
            ImmutableList.Builder<List<Symbol>> newInputs = ImmutableList.builder();
            forEachPair(sources.stream(), node.getInputs().stream(), (source, symbols) -> newInputs.add(symbolMapper(new HashMap<>(source.mappings())).map(symbols)));
            List<List<Symbol>> inputs = newInputs.build();

            Map<Symbol, Symbol> mapping = new HashMap<>(context.correlationMapping());
            SymbolMapper mapper = symbolMapper(mapping);
            List<Symbol> outputs = node.getOutputSymbols();
            if (mode == Mode.KEEP_NODES) {
                outputs = mapper.map(outputs);
                if (sources.size() == 1) {
                    forEachPair(outputs.stream(), inputs.getFirst().stream(), (output, input) -> {
                        // With a mapping to itself, the symbol would count as ambiguous if a projection above gives it a new meaning
                        if (!output.equals(input)) {
                            mapping.put(output, input);
                        }
                    });
                }
            }
            else if (sources.size() == 1) {
                // The columns are the ones of the source
                mapping.putAll(sources.getFirst().mappings());
                forEachPair(outputs.stream(), inputs.getFirst().stream(), mapping::put);
            }
            Map<List<Symbol>, Symbol> columns = unifyEqualColumns(outputs, inputs, mapping, mapper);

            return new PlanAndMappings(
                    new ExchangeNode(
                            node.getId(),
                            node.getType(),
                            node.getScope(),
                            mapper.map(node.getPartitioningScheme(), ImmutableList.copyOf(columns.values())),
                            sources.stream()
                                    .map(PlanAndMappings::root)
                                    .collect(toImmutableList()),
                            IntStream.range(0, sources.size())
                                    .mapToObj(source -> columns.keySet().stream().map(symbols -> symbols.get(source)).collect(toImmutableList()))
                                    .collect(toImmutableList()),
                            node.getOrderingScheme().map(mapper::map),
                            node.isSharedRead()),
                    mapping);
        }

        /**
         * Maps columns that have the same inputs, and so are equal, to the first of them.
         *
         * @param inputs the inputs of the outputs for each source
         * @return the remaining outputs by their inputs
         */
        private static Map<List<Symbol>, Symbol> unifyEqualColumns(List<Symbol> outputs, List<List<Symbol>> inputs, Map<Symbol, Symbol> mapping, SymbolMapper mapper)
        {
            Map<List<Symbol>, Symbol> columns = new LinkedHashMap<>();
            for (int i = 0; i < outputs.size(); i++) {
                int column = i;
                Symbol first = columns.putIfAbsent(inputs.stream().map(symbols -> symbols.get(column)).collect(toImmutableList()), outputs.get(i));
                if (first != null) {
                    // With a mapping to itself, the symbol would count as ambiguous
                    Symbol canonical = mapper.map(first);
                    if (!outputs.get(i).equals(canonical)) {
                        mapping.put(outputs.get(i), canonical);
                    }
                }
            }
            return columns;
        }

        @Override
        public PlanAndMappings visitIndexJoin(IndexJoinNode node, UnaliasContext context)
        {
            PlanAndMappings probe = node.getProbeSource().accept(this, context);
            PlanAndMappings index = node.getIndexSource().accept(this, context);

            Map<Symbol, Symbol> mapping = new HashMap<>(probe.mappings());
            mapping.putAll(index.mappings());
            SymbolMapper mapper = symbolMapper(mapping);
            List<IndexJoinNode.EquiJoinClause> criteria = node.getCriteria().stream()
                    .map(clause -> new IndexJoinNode.EquiJoinClause(mapper.map(clause.getProbe()), mapper.map(clause.getIndex())))
                    .collect(toImmutableList());

            return new PlanAndMappings(new IndexJoinNode(node.getId(), node.getType(), probe.root(), index.root(), criteria), mapping);
        }

        @Override
        public PlanAndMappings visitIndexSource(IndexSourceNode node, UnaliasContext context)
        {
            Map<Symbol, Symbol> mapping = new HashMap<>(context.correlationMapping());
            SymbolMapper mapper = symbolMapper(mapping);

            Set<Symbol> newLookupSymbols = node.getLookupSymbols().stream()
                    .map(mapper::map)
                    .collect(toImmutableSet());
            List<Symbol> newOutputSymbols = mapper.mapAndDistinct(node.getOutputSymbols());

            Map<Symbol, ColumnHandle> newAssignments = new HashMap<>();
            node.getAssignments().entrySet()
                    .forEach(assignment -> newAssignments.put(mapper.map(assignment.getKey()), assignment.getValue()));

            return new PlanAndMappings(
                    new IndexSourceNode(node.getId(), node.getIndexHandle(), node.getTableHandle(), newLookupSymbols, newOutputSymbols, newAssignments),
                    mapping);
        }

        @Override
        public PlanAndMappings visitUnion(UnionNode node, UnaliasContext context)
        {
            List<PlanAndMappings> rewrittenSources = node.getSources().stream()
                    .map(source -> source.accept(this, context))
                    .collect(toImmutableList());

            List<SymbolMapper> inputMappers = rewrittenSources.stream()
                    .map(source -> symbolMapper(new HashMap<>(source.mappings())))
                    .collect(toImmutableList());

            Map<Symbol, Symbol> mapping = new HashMap<>(context.correlationMapping());
            SymbolMapper outputMapper = symbolMapper(mapping);
            if (mode == Mode.SIMPLIFY) {
                List<List<Symbol>> inputs = IntStream.range(0, inputMappers.size())
                        .mapToObj(source -> inputMappers.get(source).map(node.sourceOutputLayout(source)))
                        .collect(toImmutableList());
                unifyEqualColumns(node.getOutputSymbols(), inputs, mapping, outputMapper);
            }

            ListMultimap<Symbol, Symbol> newOutputToInputs = rewriteOutputToInputsMap(node.getSymbolMapping(), outputMapper, inputMappers);
            List<Symbol> newOutputs = outputMapper.mapAndDistinct(node.getOutputSymbols());

            return new PlanAndMappings(
                    new UnionNode(
                            node.getId(),
                            rewrittenSources.stream()
                                    .map(PlanAndMappings::root)
                                    .collect(toImmutableList()),
                            newOutputToInputs,
                            newOutputs),
                    mapping);
        }

        @Override
        public PlanAndMappings visitIntersect(IntersectNode node, UnaliasContext context)
        {
            List<PlanAndMappings> rewrittenSources = node.getSources().stream()
                    .map(source -> source.accept(this, context))
                    .collect(toImmutableList());

            List<SymbolMapper> inputMappers = rewrittenSources.stream()
                    .map(source -> symbolMapper(new HashMap<>(source.mappings())))
                    .collect(toImmutableList());

            Map<Symbol, Symbol> mapping = new HashMap<>(context.correlationMapping());
            SymbolMapper outputMapper = symbolMapper(mapping);

            ListMultimap<Symbol, Symbol> newOutputToInputs = rewriteOutputToInputsMap(node.getSymbolMapping(), outputMapper, inputMappers);
            List<Symbol> newOutputs = outputMapper.mapAndDistinct(node.getOutputSymbols());

            return new PlanAndMappings(
                    new IntersectNode(
                            node.getId(),
                            rewrittenSources.stream()
                                    .map(PlanAndMappings::root)
                                    .collect(toImmutableList()),
                            newOutputToInputs,
                            newOutputs,
                            node.isDistinct()),
                    mapping);
        }

        @Override
        public PlanAndMappings visitExcept(ExceptNode node, UnaliasContext context)
        {
            List<PlanAndMappings> rewrittenSources = node.getSources().stream()
                    .map(source -> source.accept(this, context))
                    .collect(toImmutableList());

            List<SymbolMapper> inputMappers = rewrittenSources.stream()
                    .map(source -> symbolMapper(new HashMap<>(source.mappings())))
                    .collect(toImmutableList());

            Map<Symbol, Symbol> mapping = new HashMap<>(context.correlationMapping());
            SymbolMapper outputMapper = symbolMapper(mapping);

            ListMultimap<Symbol, Symbol> newOutputToInputs = rewriteOutputToInputsMap(node.getSymbolMapping(), outputMapper, inputMappers);
            List<Symbol> newOutputs = outputMapper.mapAndDistinct(node.getOutputSymbols());

            return new PlanAndMappings(
                    new ExceptNode(
                            node.getId(),
                            rewrittenSources.stream()
                                    .map(PlanAndMappings::root)
                                    .collect(toImmutableList()),
                            newOutputToInputs,
                            newOutputs,
                            node.isDistinct()),
                    mapping);
        }

        private ListMultimap<Symbol, Symbol> rewriteOutputToInputsMap(ListMultimap<Symbol, Symbol> oldMapping, SymbolMapper outputMapper, List<SymbolMapper> inputMappers)
        {
            ImmutableListMultimap.Builder<Symbol, Symbol> newMappingBuilder = ImmutableListMultimap.builder();
            Set<Symbol> addedSymbols = new HashSet<>();
            for (Entry<Symbol, Collection<Symbol>> entry : oldMapping.asMap().entrySet()) {
                Symbol rewrittenOutput = outputMapper.map(entry.getKey());
                if (addedSymbols.add(rewrittenOutput)) {
                    List<Symbol> inputs = ImmutableList.copyOf(entry.getValue());
                    ImmutableList.Builder<Symbol> rewrittenInputs = ImmutableList.builder();
                    for (int i = 0; i < inputs.size(); i++) {
                        rewrittenInputs.add(inputMappers.get(i).map(inputs.get(i)));
                    }
                    newMappingBuilder.putAll(rewrittenOutput, rewrittenInputs.build());
                }
            }
            return newMappingBuilder.build();
        }
    }

    /**
     * @param correlationMapping how the correlation symbols have been mapped in the subplan that provides them. All their occurrences in
     *         the correlated subquery must be mapped accordingly. It covers the correlation symbols from all levels of nesting.
     * @param correlation the columns that the subquery can use of the queries around it, after the mapping
     */
    private record UnaliasContext(Map<Symbol, Symbol> correlationMapping, Set<Symbol> correlation)
    {
        private static final UnaliasContext EMPTY = new UnaliasContext(ImmutableMap.of(), ImmutableSet.of());

        private UnaliasContext
        {
            requireNonNull(correlationMapping, "correlationMapping is null");
            requireNonNull(correlation, "correlation is null");
        }

        private UnaliasContext forSubquery(Map<Symbol, Symbol> correlationMapping, List<Symbol> correlation)
        {
            return new UnaliasContext(
                    correlationMapping,
                    ImmutableSet.<Symbol>builder()
                            .addAll(this.correlation)
                            .addAll(correlation)
                            .build());
        }
    }

    private record PlanAndMappings(PlanNode root, Map<Symbol, Symbol> mappings)
    {
        private PlanAndMappings
        {
            requireNonNull(root, "root is null");
            requireNonNull(mappings, "mappings is null");
        }
    }

    private static class DynamicFilterVisitor
            extends SimplePlanRewriter<Void>
    {
        private final Map<DynamicFilterId, DynamicFilterId> dynamicFilterIdMap;

        private DynamicFilterVisitor(Map<DynamicFilterId, DynamicFilterId> dynamicFilterIdMap)
        {
            this.dynamicFilterIdMap = requireNonNull(dynamicFilterIdMap, "dynamicFilterIdMap is null");
        }

        @Override
        public PlanNode visitFilter(FilterNode node, RewriteContext<Void> context)
        {
            PlanNode rewrittenSource = context.rewrite(node.getSource());
            Expression rewrittenPredicate = updateDynamicFilterIds(dynamicFilterIdMap, node.getPredicate());

            if (rewrittenSource == node.getSource() && rewrittenPredicate == node.getPredicate()) {
                return node;
            }
            return new FilterNode(node.getId(), rewrittenSource, rewrittenPredicate);
        }

        private Expression updateDynamicFilterIds(Map<DynamicFilterId, DynamicFilterId> dynamicFilterIdMap, Expression predicate)
        {
            List<Expression> conjuncts = extractConjuncts(predicate);
            boolean updated = false;
            ImmutableList.Builder<Expression> newConjuncts = ImmutableList.builder();
            for (Expression conjunct : conjuncts) {
                Optional<DynamicFilters.Descriptor> descriptor = getDescriptor(conjunct);
                if (descriptor.isEmpty()) {
                    // not DF
                    newConjuncts.add(conjunct);
                    continue;
                }
                DynamicFilterId mappedId = dynamicFilterIdMap.get(descriptor.get().getId());
                Expression newConjunct = conjunct;
                if (mappedId != null) {
                    // DF was remapped
                    newConjunct = replaceDynamicFilterId((Call) conjunct, mappedId);
                    updated = true;
                }
                newConjuncts.add(newConjunct);
            }
            if (updated) {
                return combineConjuncts(newConjuncts.build());
            }
            return predicate;
        }
    }
}
