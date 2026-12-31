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
package io.trino.sql.planner.optimizations;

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
import io.trino.sql.planner.PartitioningScheme;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolAllocator;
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
import io.trino.util.LookupSet;
import jakarta.annotation.Nullable;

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

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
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
public class UnaliasSymbolReferences
        implements PlanOptimizer
{
    @Override
    public PlanNode optimize(PlanNode plan, Context context)
    {
        requireNonNull(plan, "plan is null");

        Visitor visitor = new Visitor(SymbolMapper::symbolMapper);
        PlanAndMappings result = plan.accept(visitor, UnaliasContext.empty());
        return updateDynamicFilterIds(result.getRoot(), visitor.getDynamicFilterIdMap());
    }

    /**
     * Replace all symbols in the plan with new symbols.
     * The returned plan has different output than the original plan. Also, the order of symbols might change during symbol replacement.
     * Symbols in the list `fields` are replaced maintaining the order so they might be used to match original symbols with their replacements.
     * Replacing symbols helps avoid collisions when symbols or parts of the plan are reused.
     */
    public NodeAndMappings reallocateSymbols(PlanNode plan, List<Symbol> fields, SymbolAllocator symbolAllocator)
    {
        requireNonNull(plan, "plan is null");
        requireNonNull(fields, "fields is null");
        requireNonNull(symbolAllocator, "symbolAllocator is null");

        Visitor visitor = new Visitor(mapping -> symbolReallocator(mapping, symbolAllocator));
        PlanAndMappings result = plan.accept(visitor, UnaliasContext.empty());
        return new NodeAndMappings(
                updateDynamicFilterIds(result.getRoot(), visitor.getDynamicFilterIdMap()),
                symbolMapper(result.getMappings().map()).map(fields));
    }

    private PlanNode updateDynamicFilterIds(PlanNode resultNode, Map<DynamicFilterId, DynamicFilterId> dynamicFilterIdMap)
    {
        if (!dynamicFilterIdMap.isEmpty()) {
            resultNode = rewriteWith(new DynamicFilterVisitor(dynamicFilterIdMap), resultNode);
        }
        return resultNode;
    }

    private static class Visitor
            extends PlanVisitor<PlanAndMappings, UnaliasContext>
    {
        private final Function<Map<Symbol, Symbol>, SymbolMapper> mapperProvider;
        private final Map<DynamicFilterId, DynamicFilterId> dynamicFilterIdMap = new HashMap<>();
        // right key to left key of earlier inner joins that kept both keys
        private final Map<Symbol, Symbol> equalKeys = new HashMap<>();

        public Visitor(Function<Map<Symbol, Symbol>, SymbolMapper> mapperProvider)
        {
            this.mapperProvider = requireNonNull(mapperProvider, "mapperProvider is null");
        }

        // Join, exchange and project rewrites rely on this mapper seeing subsequent writes to the mapping.
        private SymbolMapper symbolMapper(SymbolMapping mappings)
        {
            return mapperProvider.apply(mappings.map());
        }

        public Map<DynamicFilterId, DynamicFilterId> getDynamicFilterIdMap()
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
            SymbolMapping mapping = rewrittenSource.getMappings();
            SymbolMapper mapper = symbolMapper(mapping);

            AggregationNode rewrittenAggregation = mapper.map(node, rewrittenSource.getRoot());

            return new PlanAndMappings(rewrittenAggregation, mapping);
        }

        @Override
        public PlanAndMappings visitGroupId(GroupIdNode node, UnaliasContext context)
        {
            PlanAndMappings rewrittenSource = node.getSource().accept(this, context);
            SymbolMapping mapping = rewrittenSource.getMappings();
            SymbolMapper mapper = symbolMapper(mapping);

            GroupIdNode rewrittenGroupId = mapper.map(node, rewrittenSource.getRoot());

            return new PlanAndMappings(rewrittenGroupId, mapping);
        }

        @Override
        public PlanAndMappings visitExplainAnalyze(ExplainAnalyzeNode node, UnaliasContext context)
        {
            PlanAndMappings rewrittenSource = node.getSource().accept(this, context);
            SymbolMapping mapping = rewrittenSource.getMappings();
            SymbolMapper mapper = symbolMapper(mapping);

            Symbol newOutputSymbol = mapper.map(node.getOutputSymbol());
            List<Symbol> actualOutputs = mapper.map(node.getActualOutputs());

            return new PlanAndMappings(
                    new ExplainAnalyzeNode(node.getId(), rewrittenSource.getRoot(), newOutputSymbol, actualOutputs, node.isVerbose()),
                    mapping);
        }

        @Override
        public PlanAndMappings visitMarkDistinct(MarkDistinctNode node, UnaliasContext context)
        {
            PlanAndMappings rewrittenSource = node.getSource().accept(this, context);
            SymbolMapping mapping = rewrittenSource.getMappings();
            SymbolMapper mapper = symbolMapper(mapping);

            Symbol newMarkerSymbol = mapper.map(node.getMarkerSymbol());
            List<Symbol> newDistinctSymbols = mapper.mapAndDistinct(node.getDistinctSymbols());

            return new PlanAndMappings(
                    new MarkDistinctNode(
                            node.getId(),
                            rewrittenSource.getRoot(),
                            newMarkerSymbol,
                            newDistinctSymbols),
                    mapping);
        }

        @Override
        public PlanAndMappings visitUnnest(UnnestNode node, UnaliasContext context)
        {
            PlanAndMappings rewrittenSource = node.getSource().accept(this, context);
            SymbolMapping mapping = rewrittenSource.getMappings();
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
                            rewrittenSource.getRoot(),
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
            SymbolMapping mapping = rewrittenSource.getMappings();
            SymbolMapper mapper = symbolMapper(mapping);

            WindowNode rewrittenWindow = mapper.map(node, rewrittenSource.getRoot());

            return new PlanAndMappings(rewrittenWindow, mapping);
        }

        @Override
        public PlanAndMappings visitPatternRecognition(PatternRecognitionNode node, UnaliasContext context)
        {
            PlanAndMappings rewrittenSource = node.getSource().accept(this, context);
            SymbolMapping mapping = rewrittenSource.getMappings();
            SymbolMapper mapper = symbolMapper(mapping);

            PatternRecognitionNode rewrittenPatternRecognition = mapper.map(node, rewrittenSource.getRoot());

            return new PlanAndMappings(rewrittenPatternRecognition, mapping);
        }

        @Override
        public PlanAndMappings visitTableFunction(TableFunctionNode node, UnaliasContext context)
        {
            SymbolMapping mapping = context.copyCorrelationMapping();
            SymbolMapper mapper = symbolMapper(mapping);

            List<Symbol> newProperOutputs = mapper.map(node.getProperOutputs());

            ImmutableList.Builder<PlanNode> newSources = ImmutableList.builder();
            ImmutableList.Builder<TableArgumentProperties> newTableArgumentProperties = ImmutableList.builder();

            for (int i = 0; i < node.getSources().size(); i++) {
                PlanAndMappings newSource = node.getSources().get(i).accept(this, context);
                newSources.add(newSource.getRoot());

                SymbolMapper inputMapper = symbolMapper(newSource.getMappings());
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
                SymbolMapping mapping = context.copyCorrelationMapping();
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
            SymbolMapping mapping = rewrittenSource.getMappings();
            SymbolMapper mapper = symbolMapper(mapping);

            TableFunctionProcessorNode rewrittenTableFunctionProcessor = mapper.map(node, rewrittenSource.getRoot());

            return new PlanAndMappings(rewrittenTableFunctionProcessor, mapping);
        }

        @Override
        public PlanAndMappings visitTableScan(TableScanNode node, UnaliasContext context)
        {
            SymbolMapping mapping = context.copyCorrelationMapping();
            SymbolMapper mapper = symbolMapper(mapping);
            if (mapper.isKnownIdentity() && node.getStatistics().isEmpty()) {
                return new PlanAndMappings(node, mapping);
            }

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
        public PlanAndMappings visitExchange(ExchangeNode node, UnaliasContext context)
        {
            ImmutableList.Builder<PlanNode> rewrittenChildren = ImmutableList.builder();
            ImmutableList.Builder<List<Symbol>> rewrittenInputsBuilder = ImmutableList.builder();

            // rewrite child and map corresponding input list accordingly to the child's mapping
            for (int i = 0; i < node.getSources().size(); i++) {
                PlanAndMappings rewrittenChild = node.getSources().get(i).accept(this, context);
                rewrittenChildren.add(rewrittenChild.getRoot());
                SymbolMapper mapper = symbolMapper(rewrittenChild.getMappings());
                rewrittenInputsBuilder.add(mapper.map(node.getInputs().get(i)));
            }
            List<List<Symbol>> rewrittenInputs = rewrittenInputsBuilder.build();

            // canonicalize ExchangeNode outputs
            SymbolMapping mapping = context.copyCorrelationMapping();
            SymbolMapper mapper = symbolMapper(mapping);
            List<Symbol> rewrittenOutputs = mapper.map(node.getOutputSymbols());

            // sanity check: assert that duplicate outputs result from same inputs
            Map<Symbol, List<Symbol>> outputsToInputs = new HashMap<>();
            for (int i = 0; i < rewrittenOutputs.size(); i++) {
                ImmutableList.Builder<Symbol> inputsBuilder = ImmutableList.builder();
                for (List<Symbol> inputs : rewrittenInputs) {
                    inputsBuilder.add(inputs.get(i));
                }
                List<Symbol> inputs = inputsBuilder.build();
                List<Symbol> previous = outputsToInputs.put(rewrittenOutputs.get(i), inputs);
                checkState(previous == null || inputs.equals(previous), "different inputs mapped to the same output symbol");
            }

            // derive new mappings for ExchangeNode output symbols
            // 1. for a single ExchangeNode source, map outputs to inputs
            if (rewrittenInputs.size() == 1) {
                for (int i = 0; i < rewrittenOutputs.size(); i++) {
                    Symbol output = rewrittenOutputs.get(i);
                    Symbol input = rewrittenInputs.get(0).get(i);
                    if (!output.equals(input)) {
                        mapping.put(output, input);
                    }
                }
            }
            else {
                // 2. for multiple ExchangeNode sources, if different output symbols result from the same lists of canonical input symbols, map all those outputs to the same symbol
                Map<List<Symbol>, Symbol> inputsToOutputs = new HashMap<>();
                for (int i = 0; i < rewrittenOutputs.size(); i++) {
                    ImmutableList.Builder<Symbol> inputsBuilder = ImmutableList.builder();
                    for (List<Symbol> inputs : rewrittenInputs) {
                        inputsBuilder.add(inputs.get(i));
                    }
                    List<Symbol> inputs = inputsBuilder.build();
                    Symbol previous = inputsToOutputs.get(inputs);
                    if (previous == null || rewrittenOutputs.get(i).equals(previous)) {
                        inputsToOutputs.put(inputs, rewrittenOutputs.get(i));
                    }
                    else {
                        mapping.put(rewrittenOutputs.get(i), previous);
                    }
                }
            }

            // deduplicate outputs and prune input symbols lists accordingly
            List<List<Symbol>> newInputs = new ArrayList<>();
            for (int i = 0; i < node.getInputs().size(); i++) {
                newInputs.add(new ArrayList<>());
            }
            ImmutableList.Builder<Symbol> newOutputs = ImmutableList.builder();
            Set<Symbol> addedOutputs = new HashSet<>();
            for (int i = 0; i < rewrittenOutputs.size(); i++) {
                Symbol output = mapper.map(rewrittenOutputs.get(i));
                if (addedOutputs.add(output)) {
                    newOutputs.add(output);
                    for (int j = 0; j < rewrittenInputs.size(); j++) {
                        newInputs.get(j).add(rewrittenInputs.get(j).get(i));
                    }
                }
            }

            // rewrite PartitioningScheme
            PartitioningScheme newPartitioningScheme = mapper.map(node.getPartitioningScheme(), newOutputs.build());

            // rewrite OrderingScheme
            Optional<OrderingScheme> newOrderingScheme = node.getOrderingScheme().map(mapper::map);

            return new PlanAndMappings(
                    new ExchangeNode(
                            node.getId(),
                            node.getType(),
                            node.getScope(),
                            newPartitioningScheme,
                            rewrittenChildren.build(),
                            newInputs,
                            newOrderingScheme),
                    mapping);
        }

        @Override
        public PlanAndMappings visitRemoteSource(RemoteSourceNode node, UnaliasContext context)
        {
            SymbolMapping mapping = context.copyCorrelationMapping();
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
                    node.replaceChildren(ImmutableList.of(rewrittenSource.getRoot())),
                    rewrittenSource.getMappings());
        }

        @Override
        public PlanAndMappings visitLimit(LimitNode node, UnaliasContext context)
        {
            PlanAndMappings rewrittenSource = node.getSource().accept(this, context);
            SymbolMapping mapping = rewrittenSource.getMappings();
            SymbolMapper mapper = symbolMapper(mapping);

            LimitNode rewrittenLimit = mapper.map(node, rewrittenSource.getRoot());

            return new PlanAndMappings(rewrittenLimit, mapping);
        }

        @Override
        public PlanAndMappings visitDistinctLimit(DistinctLimitNode node, UnaliasContext context)
        {
            PlanAndMappings rewrittenSource = node.getSource().accept(this, context);
            SymbolMapping mapping = rewrittenSource.getMappings();
            SymbolMapper mapper = symbolMapper(mapping);

            DistinctLimitNode rewrittenDistinctLimit = mapper.map(node, rewrittenSource.getRoot());

            return new PlanAndMappings(rewrittenDistinctLimit, mapping);
        }

        @Override
        public PlanAndMappings visitSample(SampleNode node, UnaliasContext context)
        {
            PlanAndMappings rewrittenSource = node.getSource().accept(this, context);

            return new PlanAndMappings(
                    node.replaceChildren(ImmutableList.of(rewrittenSource.getRoot())),
                    rewrittenSource.getMappings());
        }

        @Override
        public PlanAndMappings visitValues(ValuesNode node, UnaliasContext context)
        {
            SymbolMapping mapping = context.copyCorrelationMapping();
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
            SymbolMapping mapping = context.copyCorrelationMapping();
            SymbolMapper mapper = symbolMapper(mapping);

            Symbol newOutput = mapper.map(node.getOutput());

            return new PlanAndMappings(
                    new TableDeleteNode(node.getId(), node.getTarget(), newOutput),
                    mapping);
        }

        @Override
        public PlanAndMappings visitTableUpdate(TableUpdateNode node, UnaliasContext context)
        {
            SymbolMapping mapping = context.copyCorrelationMapping();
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
            SymbolMapping mapping = rewrittenSource.getMappings();
            SymbolMapper mapper = symbolMapper(mapping);

            TableExecuteNode rewrittenTableExecute = mapper.map(node, rewrittenSource.getRoot());

            return new PlanAndMappings(rewrittenTableExecute, mapping);
        }

        @Override
        public PlanAndMappings visitSimpleTableExecuteNode(SimpleTableExecuteNode node, UnaliasContext context)
        {
            SymbolMapping mapping = context.copyCorrelationMapping();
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
            SymbolMapping mapping = rewrittenSource.getMappings();
            SymbolMapper mapper = symbolMapper(mapping);

            MergeWriterNode rewrittenMerge = mapper.map(node, rewrittenSource.getRoot());

            return new PlanAndMappings(rewrittenMerge, mapping);
        }

        @Override
        public PlanAndMappings visitMergeProcessor(MergeProcessorNode node, UnaliasContext context)
        {
            PlanAndMappings rewrittenSource = node.getSource().accept(this, context);
            SymbolMapping mapping = rewrittenSource.getMappings();
            SymbolMapper mapper = symbolMapper(mapping);

            MergeProcessorNode mergeProcessorNode = mapper.map(node, rewrittenSource.getRoot());

            return new PlanAndMappings(mergeProcessorNode, mapping);
        }

        @Override
        public PlanAndMappings visitStatisticsWriterNode(StatisticsWriterNode node, UnaliasContext context)
        {
            PlanAndMappings rewrittenSource = node.getSource().accept(this, context);
            SymbolMapping mapping = rewrittenSource.getMappings();
            SymbolMapper mapper = symbolMapper(mapping);

            StatisticsWriterNode rewrittenStatisticsWriter = mapper.map(node, rewrittenSource.getRoot());

            return new PlanAndMappings(rewrittenStatisticsWriter, mapping);
        }

        @Override
        public PlanAndMappings visitTableWriter(TableWriterNode node, UnaliasContext context)
        {
            PlanAndMappings rewrittenSource = node.getSource().accept(this, context);
            SymbolMapping mapping = rewrittenSource.getMappings();
            SymbolMapper mapper = symbolMapper(mapping);

            TableWriterNode rewrittenTableWriter = mapper.map(node, rewrittenSource.getRoot());

            return new PlanAndMappings(rewrittenTableWriter, mapping);
        }

        @Override
        public PlanAndMappings visitTableFinish(TableFinishNode node, UnaliasContext context)
        {
            PlanAndMappings rewrittenSource = node.getSource().accept(this, context);
            SymbolMapping mapping = rewrittenSource.getMappings();
            SymbolMapper mapper = symbolMapper(mapping);

            TableFinishNode rewrittenTableFinish = mapper.map(node, rewrittenSource.getRoot());

            return new PlanAndMappings(rewrittenTableFinish, mapping);
        }

        @Override
        public PlanAndMappings visitRowNumber(RowNumberNode node, UnaliasContext context)
        {
            PlanAndMappings rewrittenSource = node.getSource().accept(this, context);
            SymbolMapping mapping = rewrittenSource.getMappings();
            SymbolMapper mapper = symbolMapper(mapping);

            RowNumberNode rewrittenRowNumber = mapper.map(node, rewrittenSource.getRoot());

            return new PlanAndMappings(rewrittenRowNumber, mapping);
        }

        @Override
        public PlanAndMappings visitTopNRanking(TopNRankingNode node, UnaliasContext context)
        {
            PlanAndMappings rewrittenSource = node.getSource().accept(this, context);
            SymbolMapping mapping = rewrittenSource.getMappings();
            SymbolMapper mapper = symbolMapper(mapping);

            TopNRankingNode rewrittenTopNRanking = mapper.map(node, rewrittenSource.getRoot());

            return new PlanAndMappings(rewrittenTopNRanking, mapping);
        }

        @Override
        public PlanAndMappings visitTopN(TopNNode node, UnaliasContext context)
        {
            PlanAndMappings rewrittenSource = node.getSource().accept(this, context);
            SymbolMapping mapping = rewrittenSource.getMappings();
            SymbolMapper mapper = symbolMapper(mapping);

            TopNNode rewrittenTopN = mapper.map(node, rewrittenSource.getRoot());

            return new PlanAndMappings(rewrittenTopN, mapping);
        }

        @Override
        public PlanAndMappings visitSort(SortNode node, UnaliasContext context)
        {
            PlanAndMappings rewrittenSource = node.getSource().accept(this, context);
            SymbolMapping mapping = rewrittenSource.getMappings();
            SymbolMapper mapper = symbolMapper(mapping);

            OrderingScheme newOrderingScheme = mapper.map(node.getOrderingScheme());

            return new PlanAndMappings(
                    new SortNode(node.getId(), rewrittenSource.getRoot(), newOrderingScheme, node.isPartial()),
                    mapping);
        }

        @Override
        public PlanAndMappings visitFilter(FilterNode node, UnaliasContext context)
        {
            PlanAndMappings rewrittenSource = node.getSource().accept(this, context);
            SymbolMapping mapping = rewrittenSource.getMappings();
            SymbolMapper mapper = symbolMapper(mapping);

            Expression newPredicate = mapper.map(node.getPredicate());

            return new PlanAndMappings(
                    new FilterNode(node.getId(), rewrittenSource.getRoot(), newPredicate),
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
            SymbolMapping mapping = rewrittenSource.getMappings();
            boolean ambiguousSymbolsPresent = false;
            if (!mapping.isEmpty()) {
                for (Symbol output : assignments.outputs()) {
                    if (!assignments.isIdentity(output) && mapping.containsSymbol(output) && !context.containsCorrelationSymbol(output)) {
                        ambiguousSymbolsPresent = true;
                        break;
                    }
                }
            }

            // A reassigned symbol no longer holds the join key it was recorded for.
            if (!equalKeys.isEmpty()) {
                equalKeys.entrySet().removeIf(entry -> isReassigned(assignments, entry.getKey()) || isReassigned(assignments, entry.getValue()));
            }

            SymbolMapper mapper = symbolMapper(mapping);

            // Canonicalize assignments before deriving any new mappings from this projection.
            Map<Symbol, Expression> deduplicateAssignments = LinkedHashMap.newLinkedHashMap(assignments.size());
            for (Entry<Symbol, Expression> assignment : assignments.entrySet()) {
                Symbol output = ambiguousSymbolsPresent ? assignment.getKey() : mapper.map(assignment.getKey());
                Expression expression = mapper.map(assignment.getValue());
                checkArgument(output.type().equals(expression.type()), "Types don't match: %s vs %s, for %s and %s", output.type(), expression.type(), output, expression);
                Expression previous = deduplicateAssignments.putIfAbsent(output, expression);
                if (previous != null && !previous.equals(expression)) {
                    throw new IllegalArgumentException("Multiple entries with same key: " + output + "=" + previous + " and " + output + "=" + expression);
                }
            }

            // derive new mappings for ProjectNode output symbols
            SymbolMapping outputMapping = ambiguousSymbolsPresent ? context.copyCorrelationMapping() : mapping;
            addMappingsFromAssignments(deduplicateAssignments, ambiguousSymbolsPresent, outputMapping);

            mapper = symbolMapper(outputMapping);

            // build new Assignments with canonical outputs
            // duplicate entries will be removed by the Builder
            Assignments.Builder newAssignments = Assignments.builder();
            for (Entry<Symbol, Expression> assignment : deduplicateAssignments.entrySet()) {
                newAssignments.put(mapper.map(assignment.getKey()), assignment.getValue());
            }

            return new PlanAndMappings(
                    new ProjectNode(node.getId(), rewrittenSource.getRoot(), newAssignments.build()),
                    outputMapping);
        }

        private static boolean isReassigned(Assignments assignments, Symbol symbol)
        {
            return assignments.outputs().contains(symbol) && !assignments.isIdentity(symbol);
        }

        private void addMappingsFromAssignments(Map<Symbol, Expression> assignments, boolean ambiguousSymbolsPresent, SymbolMapping outputMapping)
        {
            Map<Expression, Symbol> inputsToOutputs = new HashMap<>();
            for (Entry<Symbol, Expression> assignment : assignments.entrySet()) {
                Expression expression = assignment.getValue();
                // 1. for trivial symbol projection, map output symbol to input symbol
                // If the assignment potentially introduces a reused (ambiguous) symbol, do not map output to input
                // to avoid mixing semantics. Input symbols represent semantics as in the source plan,
                // while output symbols represent newly established semantics.
                if (expression instanceof Reference reference && !ambiguousSymbolsPresent) {
                    Symbol value = Symbol.from(reference);
                    if (!assignment.getKey().equals(value)) {
                        outputMapping.put(assignment.getKey(), value);
                    }
                }
                // 2. map same deterministic expressions within a projection into the same symbol
                else if (DeterminismEvaluator.isDeterministic(expression)) {
                    Symbol previous = inputsToOutputs.putIfAbsent(expression, assignment.getKey());
                    if (previous != null) {
                        outputMapping.put(assignment.getKey(), previous);
                    }
                }
            }
        }

        @Override
        public PlanAndMappings visitOutput(OutputNode node, UnaliasContext context)
        {
            PlanAndMappings rewrittenSource = node.getSource().accept(this, context);
            SymbolMapping mapping = rewrittenSource.getMappings();
            SymbolMapper mapper = symbolMapper(mapping);

            List<Symbol> newOutputs = mapper.map(node.getOutputSymbols());

            return new PlanAndMappings(
                    new OutputNode(node.getId(), rewrittenSource.getRoot(), node.getColumnNames(), newOutputs, node.isOrderSensitive()),
                    mapping);
        }

        @Override
        public PlanAndMappings visitEnforceSingleRow(EnforceSingleRowNode node, UnaliasContext context)
        {
            PlanAndMappings rewrittenSource = node.getSource().accept(this, context);

            return new PlanAndMappings(
                    node.replaceChildren(ImmutableList.of(rewrittenSource.getRoot())),
                    rewrittenSource.getMappings());
        }

        @Override
        public PlanAndMappings visitAssignUniqueId(AssignUniqueId node, UnaliasContext context)
        {
            PlanAndMappings rewrittenSource = node.getSource().accept(this, context);
            SymbolMapping mapping = rewrittenSource.getMappings();
            SymbolMapper mapper = symbolMapper(mapping);

            Symbol newUnique = mapper.map(node.getIdColumn());

            return new PlanAndMappings(
                    new AssignUniqueId(node.getId(), rewrittenSource.getRoot(), newUnique),
                    mapping);
        }

        @Override
        public PlanAndMappings visitApply(ApplyNode node, UnaliasContext context)
        {
            // it is assumed that apart from correlation (and possibly outer correlation), symbols are distinct between Input and Subquery
            // rewrite Input
            PlanAndMappings rewrittenInput = node.getInput().accept(this, context);
            SymbolMapping inputMapping = rewrittenInput.getMappings();
            SymbolMapper mapper = symbolMapper(inputMapping);

            // rewrite correlation with mapping from Input
            List<Symbol> rewrittenCorrelation = mapper.mapAndDistinct(node.getCorrelation());

            // extract new mappings for correlation symbols to apply in Subquery
            UnaliasContext subqueryContext = createSubqueryContext(context, inputMapping, mapper, node.getCorrelation());

            // rewrite Subquery
            PlanAndMappings rewrittenSubquery = node.getSubquery().accept(this, subqueryContext);

            // unify mappings from Input and Subquery to rewrite Subquery assignments
            SymbolMapping resultMapping = SymbolMapping.merge(inputMapping, rewrittenSubquery.getMappings());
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
                    new ApplyNode(node.getId(), rewrittenInput.getRoot(), rewrittenSubquery.getRoot(), newAssignments.buildOrThrow(), rewrittenCorrelation, node.getOriginSubquery()),
                    resultMapping);
        }

        @Override
        public PlanAndMappings visitCorrelatedJoin(CorrelatedJoinNode node, UnaliasContext context)
        {
            // it is assumed that apart from correlation (and possibly outer correlation), symbols are distinct between left and right CorrelatedJoin source
            // rewrite Input
            PlanAndMappings rewrittenInput = node.getInput().accept(this, context);
            SymbolMapping inputMapping = rewrittenInput.getMappings();
            SymbolMapper mapper = symbolMapper(inputMapping);

            // rewrite correlation with mapping from Input
            List<Symbol> rewrittenCorrelation = mapper.mapAndDistinct(node.getCorrelation());

            // extract new mappings for correlation symbols to apply in Subquery
            UnaliasContext subqueryContext = createSubqueryContext(context, inputMapping, mapper, node.getCorrelation());

            // rewrite Subquery
            PlanAndMappings rewrittenSubquery = node.getSubquery().accept(this, subqueryContext);

            // unify mappings from Input and Subquery
            SymbolMapping resultMapping = SymbolMapping.merge(inputMapping, rewrittenSubquery.getMappings());

            // rewrite filter with unified mapping
            mapper = symbolMapper(resultMapping);
            Expression newFilter = mapper.map(node.getFilter());

            return new PlanAndMappings(
                    new CorrelatedJoinNode(node.getId(), rewrittenInput.getRoot(), rewrittenSubquery.getRoot(), rewrittenCorrelation, node.getType(), newFilter, node.getOriginSubquery()),
                    resultMapping);
        }

        private static UnaliasContext createSubqueryContext(UnaliasContext parentContext, SymbolMapping inputMapping, SymbolMapper inputMapper, List<Symbol> correlation)
        {
            if (correlation.isEmpty() || inputMapping.isEmpty()) {
                return parentContext;
            }
            SymbolMapping mappingForSubquery = null;
            for (Symbol correlationSymbol : correlation) {
                if (inputMapping.containsKey(correlationSymbol)) {
                    if (mappingForSubquery == null) {
                        mappingForSubquery = parentContext.copyCorrelationMapping();
                    }
                    mappingForSubquery.put(correlationSymbol, inputMapper.map(correlationSymbol));
                }
            }
            if (mappingForSubquery == null) {
                return parentContext;
            }
            return new UnaliasContext(mappingForSubquery);
        }

        @Override
        public PlanAndMappings visitJoin(JoinNode node, UnaliasContext context)
        {
            // it is assumed that symbols are distinct between left and right join source. Only symbols from outer correlation might be the exception
            PlanAndMappings rewrittenLeft = node.getLeft().accept(this, context);
            PlanAndMappings rewrittenRight = node.getRight().accept(this, context);

            // unify mappings from left and right join source
            SymbolMapping outputMapping = SymbolMapping.merge(rewrittenLeft.getMappings(), rewrittenRight.getMappings());
            SymbolMapper mapper = symbolMapper(outputMapping);

            LookupSet<Symbol> leftOutputSymbols = LookupSet.copyOf(rewrittenLeft.getRoot().getOutputSymbols());
            LookupSet<Symbol> rightOutputSymbols = LookupSet.copyOf(rewrittenRight.getRoot().getOutputSymbols());

            ImmutableList.Builder<JoinNode.EquiJoinClause> builder = ImmutableList.builderWithExpectedSize(node.getCriteria().size());
            for (JoinNode.EquiJoinClause clause : node.getCriteria()) {
                builder.add(new JoinNode.EquiJoinClause(
                        comparedKey(mapper.map(clause.getLeft()), leftOutputSymbols),
                        comparedKey(mapper.map(clause.getRight()), rightOutputSymbols)));
            }
            List<JoinNode.EquiJoinClause> newCriteria = builder.build();

            Optional<Expression> newFilter = node.getFilter().map(mapper::map);

            // rewrite dynamic filters
            Map<DynamicFilterId, Symbol> newDynamicFilters;
            if (node.getDynamicFilters().isEmpty()) {
                newDynamicFilters = ImmutableMap.of();
            }
            else {
                Map<Symbol, DynamicFilterId> canonicalDynamicFilters = HashMap.newHashMap(node.getDynamicFilters().size());
                ImmutableMap.Builder<DynamicFilterId, Symbol> filtersBuilder = ImmutableMap.builderWithExpectedSize(node.getDynamicFilters().size());
                for (Entry<DynamicFilterId, Symbol> entry : node.getDynamicFilters().entrySet()) {
                    Symbol canonical = comparedKey(mapper.map(entry.getValue()), rightOutputSymbols);
                    DynamicFilterId canonicalDynamicFilterId = canonicalDynamicFilters.putIfAbsent(canonical, entry.getKey());
                    if (canonicalDynamicFilterId == null) {
                        filtersBuilder.put(entry.getKey(), canonical);
                    }
                    else {
                        dynamicFilterIdMap.put(entry.getKey(), canonicalDynamicFilterId);
                    }
                }
                newDynamicFilters = filtersBuilder.buildOrThrow();
            }

            // derive new mappings from inner join equi criteria
            if (node.getType() == INNER) {
                for (JoinNode.EquiJoinClause clause : newCriteria) {
                    if (equalValuesAreIndistinguishable(clause.getRight().type())) {
                        // Map right equi-condition symbol to left symbol. This helps to
                        // reuse join node partitioning better as partitioning properties are
                        // only derived from probe side symbols
                        outputMapping.put(clause.getRight(), clause.getLeft());
                    }
                    else {
                        // Equal values of some types can still be told apart, as 0.0 and -0.0 can,
                        // so keep the right symbol for such types. A join compares its keys, so a
                        // later join on such a right key can use the left key
                        equalKeys.put(clause.getRight(), clause.getLeft());
                    }
                }
            }

            List<Symbol> outputSymbols = node.getOutputSymbols();
            Set<Symbol> seenOutputs = HashSet.newHashSet(outputSymbols.size());
            ImmutableList.Builder<Symbol> newLeftOutputSymbols = ImmutableList.builderWithExpectedSize(node.getLeftOutputSymbols().size());
            ImmutableList.Builder<Symbol> newRightOutputSymbols = ImmutableList.builderWithExpectedSize(node.getRightOutputSymbols().size());
            for (Symbol symbol : outputSymbols) {
                Symbol canonical = mapper.map(symbol);
                if (seenOutputs.add(canonical)) {
                    if (leftOutputSymbols.contains(canonical)) {
                        newLeftOutputSymbols.add(canonical);
                    }
                    if (rightOutputSymbols.contains(canonical)) {
                        newRightOutputSymbols.add(canonical);
                    }
                }
            }

            return new PlanAndMappings(
                    new JoinNode(
                            node.getId(),
                            node.getType(),
                            rewrittenLeft.getRoot(),
                            rewrittenRight.getRoot(),
                            newCriteria,
                            newLeftOutputSymbols.build(),
                            newRightOutputSymbols.build(),
                            node.isMaySkipOutputDuplicates(),
                            newFilter,
                            node.getDistributionType(),
                            node.isSpillable(),
                            newDynamicFilters,
                            node.getReorderJoinStatsAndCost()),
                    outputMapping);
        }

        private Symbol comparedKey(Symbol key, LookupSet<Symbol> sourceOutputSymbols)
        {
            // the left key of an earlier inner join that equals this key, when the source outputs it
            Symbol equalKey = equalKeys.get(key);
            if (equalKey != null && sourceOutputSymbols.contains(equalKey)) {
                return equalKey;
            }
            return key;
        }

        @Override
        public PlanAndMappings visitSemiJoin(SemiJoinNode node, UnaliasContext context)
        {
            // it is assumed that symbols are distinct between SemiJoin source and filtering source. Only symbols from outer correlation might be the exception
            PlanAndMappings rewrittenSource = node.getSource().accept(this, context);
            PlanAndMappings rewrittenFilteringSource = node.getFilteringSource().accept(this, context);

            SymbolMapping outputMapping = SymbolMapping.merge(rewrittenSource.getMappings(), rewrittenFilteringSource.getMappings());
            SymbolMapper mapper = symbolMapper(outputMapping);

            Symbol newSourceJoinSymbol = mapper.map(node.getSourceJoinSymbol());
            Symbol newFilteringSourceJoinSymbol = mapper.map(node.getFilteringSourceJoinSymbol());
            Symbol newSemiJoinOutput = mapper.map(node.getSemiJoinOutput());

            return new PlanAndMappings(
                    new SemiJoinNode(
                            node.getId(),
                            rewrittenSource.getRoot(),
                            rewrittenFilteringSource.getRoot(),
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

            SymbolMapping outputMapping = SymbolMapping.merge(rewrittenLeft.getMappings(), rewrittenRight.getMappings());
            SymbolMapper mapper = symbolMapper(outputMapping);

            List<Symbol> newOutputSymbols = mapper.mapAndDistinct(node.getOutputSymbols());
            Expression newFilter = mapper.map(node.getFilter());
            Optional<Symbol> newLeftPartitionSymbol = node.getLeftPartitionSymbol().map(mapper::map);
            Optional<Symbol> newRightPartitionSymbol = node.getRightPartitionSymbol().map(mapper::map);

            return new PlanAndMappings(
                    new SpatialJoinNode(node.getId(), node.getType(), rewrittenLeft.getRoot(), rewrittenRight.getRoot(), newOutputSymbols, newFilter, newLeftPartitionSymbol, newRightPartitionSymbol, node.getKdbTree()),
                    outputMapping);
        }

        @Override
        public PlanAndMappings visitIndexJoin(IndexJoinNode node, UnaliasContext context)
        {
            // it is assumed that symbols are distinct between probeSource and indexSource. Only symbols from outer correlation might be the exception
            PlanAndMappings rewrittenProbe = node.getProbeSource().accept(this, context);
            PlanAndMappings rewrittenIndex = node.getIndexSource().accept(this, context);

            SymbolMapping outputMapping = SymbolMapping.merge(rewrittenProbe.getMappings(), rewrittenIndex.getMappings());
            SymbolMapper mapper = symbolMapper(outputMapping);

            // canonicalize index join criteria
            ImmutableList.Builder<IndexJoinNode.EquiJoinClause> builder = ImmutableList.builder();
            for (IndexJoinNode.EquiJoinClause clause : node.getCriteria()) {
                builder.add(new IndexJoinNode.EquiJoinClause(mapper.map(clause.getProbe()), mapper.map(clause.getIndex())));
            }
            List<IndexJoinNode.EquiJoinClause> newEquiCriteria = builder.build();

            return new PlanAndMappings(
                    new IndexJoinNode(node.getId(), node.getType(), rewrittenProbe.getRoot(), rewrittenIndex.getRoot(), newEquiCriteria),
                    outputMapping);
        }

        @Override
        public PlanAndMappings visitIndexSource(IndexSourceNode node, UnaliasContext context)
        {
            SymbolMapping mapping = context.copyCorrelationMapping();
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
                    .map(source -> symbolMapper(source.getMappings()))
                    .collect(toImmutableList());

            SymbolMapping mapping = context.copyCorrelationMapping();
            SymbolMapper outputMapper = symbolMapper(mapping);

            ListMultimap<Symbol, Symbol> newOutputToInputs = rewriteOutputToInputsMap(node.getSymbolMapping(), outputMapper, inputMappers);
            List<Symbol> newOutputs = outputMapper.mapAndDistinct(node.getOutputSymbols());

            return new PlanAndMappings(
                    new UnionNode(
                            node.getId(),
                            rewrittenSources.stream()
                                    .map(PlanAndMappings::getRoot)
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
                    .map(source -> symbolMapper(source.getMappings()))
                    .collect(toImmutableList());

            SymbolMapping mapping = context.copyCorrelationMapping();
            SymbolMapper outputMapper = symbolMapper(mapping);

            ListMultimap<Symbol, Symbol> newOutputToInputs = rewriteOutputToInputsMap(node.getSymbolMapping(), outputMapper, inputMappers);
            List<Symbol> newOutputs = outputMapper.mapAndDistinct(node.getOutputSymbols());

            return new PlanAndMappings(
                    new IntersectNode(
                            node.getId(),
                            rewrittenSources.stream()
                                    .map(PlanAndMappings::getRoot)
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
                    .map(source -> symbolMapper(source.getMappings()))
                    .collect(toImmutableList());

            SymbolMapping mapping = context.copyCorrelationMapping();
            SymbolMapper outputMapper = symbolMapper(mapping);

            ListMultimap<Symbol, Symbol> newOutputToInputs = rewriteOutputToInputsMap(node.getSymbolMapping(), outputMapper, inputMappers);
            List<Symbol> newOutputs = outputMapper.mapAndDistinct(node.getOutputSymbols());

            return new PlanAndMappings(
                    new ExceptNode(
                            node.getId(),
                            rewrittenSources.stream()
                                    .map(PlanAndMappings::getRoot)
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

    private static final class SymbolMapping
    {
        private final Map<Symbol, Symbol> map;
        // Superset of values that are not keys. Overwrites can leave stale entries, so verify hits against the map.
        // symbolReallocator writes directly to the map, but also maps each new symbol to itself,
        // so those symbols are always found as keys.
        @Nullable
        private Set<Symbol> values;

        private SymbolMapping(Map<Symbol, Symbol> map, @Nullable Set<Symbol> values)
        {
            this.map = map;
            this.values = values;
        }

        public static SymbolMapping empty()
        {
            return new SymbolMapping(new HashMap<>(), null);
        }

        public static SymbolMapping copyOf(SymbolMapping other)
        {
            if (other.map.isEmpty()) {
                return empty();
            }
            return new SymbolMapping(
                    new HashMap<>(other.map),
                    other.values == null ? null : new HashSet<>(other.values));
        }

        public Map<Symbol, Symbol> map()
        {
            return map;
        }

        public boolean isEmpty()
        {
            return map.isEmpty();
        }

        public boolean containsKey(Symbol symbol)
        {
            return map.containsKey(symbol);
        }

        public boolean containsSymbol(Symbol symbol)
        {
            if (map.isEmpty()) {
                return false;
            }
            if (map.containsKey(symbol)) {
                return true;
            }
            return values != null && values.contains(symbol) && map.containsValue(symbol);
        }

        public void put(Symbol from, Symbol to)
        {
            map.put(from, to);
            if (!from.equals(to)) {
                if (values == null) {
                    values = new HashSet<>();
                }
                values.add(to);
            }
        }

        /// Merges the mappings, giving `second` precedence for keys present in both.
        /// Takes ownership of both arguments and may modify and return either one.
        /// After the merge, use only the result. Discard both inputs and any [SymbolMapper] built from them.
        public static SymbolMapping merge(SymbolMapping first, SymbolMapping second)
        {
            if (first.map.isEmpty()) {
                return second;
            }
            if (second.map.isEmpty()) {
                return first;
            }

            if (first.map.size() >= second.map.size()) {
                first.map.putAll(second.map);
                first.values = mergeValues(first.values, second.values);
                return first;
            }
            for (Entry<Symbol, Symbol> entry : first.map.entrySet()) {
                second.map.putIfAbsent(entry.getKey(), entry.getValue());
            }
            second.values = mergeValues(second.values, first.values);
            return second;
        }

        @Nullable
        private static Set<Symbol> mergeValues(@Nullable Set<Symbol> first, @Nullable Set<Symbol> second)
        {
            if (first == null) {
                return second;
            }
            if (second == null) {
                return first;
            }
            if (first.size() >= second.size()) {
                first.addAll(second);
                return first;
            }
            second.addAll(first);
            return second;
        }
    }

    private static class UnaliasContext
    {
        private static final UnaliasContext EMPTY = new UnaliasContext(new SymbolMapping(ImmutableMap.of(), null));

        // Correlation mapping is a record of how correlation symbols have been mapped in the subplan which provides them.
        // All occurrences of correlation symbols within the correlated subquery must be remapped accordingly.
        // In case of nested correlation, correlationMappings has required mappings for correlation symbols from all levels of nesting.
        private final SymbolMapping correlationMapping;

        public UnaliasContext(SymbolMapping correlationMapping)
        {
            this.correlationMapping = requireNonNull(correlationMapping, "correlationMapping is null");
        }

        public static UnaliasContext empty()
        {
            return EMPTY;
        }

        public SymbolMapping copyCorrelationMapping()
        {
            return SymbolMapping.copyOf(correlationMapping);
        }

        public boolean containsCorrelationSymbol(Symbol symbol)
        {
            return correlationMapping.containsSymbol(symbol);
        }
    }

    private static class PlanAndMappings
    {
        private final PlanNode root;
        private final SymbolMapping mappings;

        public PlanAndMappings(PlanNode root, SymbolMapping mappings)
        {
            this.root = requireNonNull(root, "root is null");
            this.mappings = requireNonNull(mappings, "mappings is null");
        }

        public PlanNode getRoot()
        {
            return root;
        }

        public SymbolMapping getMappings()
        {
            return mappings;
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
            return new FilterNode(
                    node.getId(),
                    rewrittenSource,
                    rewrittenPredicate);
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
