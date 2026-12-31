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
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.spi.connector.SortOrder;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.ExpressionRewriter;
import io.trino.sql.ir.ExpressionTreeRewriter;
import io.trino.sql.ir.Lambda;
import io.trino.sql.ir.Let;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.OrderingScheme;
import io.trino.sql.planner.PartitioningScheme;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolAllocator;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.AggregationNode.Aggregation;
import io.trino.sql.planner.plan.ApplyNode;
import io.trino.sql.planner.plan.DataOrganizationSpecification;
import io.trino.sql.planner.plan.DistinctLimitNode;
import io.trino.sql.planner.plan.GroupIdNode;
import io.trino.sql.planner.plan.LimitNode;
import io.trino.sql.planner.plan.MergeProcessorNode;
import io.trino.sql.planner.plan.MergeWriterNode;
import io.trino.sql.planner.plan.PatternRecognitionNode;
import io.trino.sql.planner.plan.PatternRecognitionNode.Measure;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.RowNumberNode;
import io.trino.sql.planner.plan.StatisticAggregations;
import io.trino.sql.planner.plan.StatisticsWriterNode;
import io.trino.sql.planner.plan.TableExecuteNode;
import io.trino.sql.planner.plan.TableFinishNode;
import io.trino.sql.planner.plan.TableFunctionNode.PassThroughColumn;
import io.trino.sql.planner.plan.TableFunctionNode.PassThroughSpecification;
import io.trino.sql.planner.plan.TableFunctionProcessorNode;
import io.trino.sql.planner.plan.TableWriterNode;
import io.trino.sql.planner.plan.TopNNode;
import io.trino.sql.planner.plan.TopNRankingNode;
import io.trino.sql.planner.plan.WindowNode;
import io.trino.sql.planner.rowpattern.AggregationValuePointer;
import io.trino.sql.planner.rowpattern.ClassifierValuePointer;
import io.trino.sql.planner.rowpattern.ExpressionAndValuePointers;
import io.trino.sql.planner.rowpattern.MatchNumberValuePointer;
import io.trino.sql.planner.rowpattern.ScalarValuePointer;
import io.trino.sql.planner.rowpattern.ValuePointer;
import io.trino.sql.planner.rowpattern.ir.IrLabel;
import jakarta.annotation.Nullable;

import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Verify.verify;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static io.trino.sql.planner.plan.AggregationNode.groupingSets;
import static java.util.Objects.requireNonNull;

public class SymbolMapper
{
    private final Function<Symbol, Symbol> mappingFunction;
    @Nullable
    private final Map<Symbol, Symbol> identityCheckMap;
    @Nullable
    private ExpressionTreeRewriter<Void> expressionTreeRewriter;

    public SymbolMapper(Function<Symbol, Symbol> mappingFunction)
    {
        this(mappingFunction, null);
    }

    private SymbolMapper(Function<Symbol, Symbol> mappingFunction, @Nullable Map<Symbol, Symbol> identityCheckMap)
    {
        this.mappingFunction = requireNonNull(mappingFunction, "mappingFunction is null");
        this.identityCheckMap = identityCheckMap;
    }

    public static SymbolMapper symbolMapper(Map<Symbol, Symbol> mapping)
    {
        requireNonNull(mapping, "mapping is null");
        return new SymbolMapper(symbol -> resolve(mapping, symbol, mapping.get(symbol)), mapping);
    }

    public static SymbolMapper symbolReallocator(Map<Symbol, Symbol> mapping, SymbolAllocator symbolAllocator)
    {
        requireNonNull(mapping, "mapping is null");
        requireNonNull(symbolAllocator, "symbolAllocator is null");
        return new SymbolMapper(symbol -> {
            Symbol firstHop = mapping.get(symbol);
            if (firstHop == null) {
                Symbol newSymbol = symbolAllocator.newSymbol(symbol);
                mapping.put(symbol, newSymbol);
                // do not remap the symbol further
                mapping.put(newSymbol, newSymbol);
                return newSymbol;
            }
            Symbol target = resolve(mapping, symbol, firstHop);
            // Do not reallocate the terminal symbol on a subsequent lookup.
            if (!target.equals(symbol)) {
                mapping.putIfAbsent(target, target);
            }
            return target;
        }, null);
    }

    private static Symbol resolve(Map<Symbol, Symbol> mapping, Symbol start, @Nullable Symbol next)
    {
        // A later join can remap an intermediate symbol, so keep every link intact.
        Symbol current = start;
        int remaining = mapping.size();
        while (next != null && !next.equals(current)) {
            if (remaining-- == 0) {
                throw new IllegalStateException("Cycle detected while resolving symbol " + start);
            }
            current = next;
            next = mapping.get(current);
        }
        return current;
    }

    // Only an empty backing map guarantees identity, and only until the next write.
    boolean isKnownIdentity()
    {
        return identityCheckMap != null && identityCheckMap.isEmpty();
    }

    // Return the canonical mapping for the symbol.
    public Symbol map(Symbol symbol)
    {
        return mappingFunction.apply(symbol);
    }

    public ApplyNode.SetExpression map(ApplyNode.SetExpression expression)
    {
        return switch (expression) {
            case ApplyNode.Exists exists -> exists;
            case ApplyNode.In in -> new ApplyNode.In(map(in.value()), map(in.reference()));
            case ApplyNode.QuantifiedComparison comparison -> new ApplyNode.QuantifiedComparison(
                    comparison.operator(),
                    comparison.quantifier(),
                    map(comparison.value()),
                    map(comparison.reference()));
        };
    }

    public List<Symbol> map(List<Symbol> symbols)
    {
        if (symbols.isEmpty()) {
            return ImmutableList.of();
        }
        if (isKnownIdentity()) {
            return ImmutableList.copyOf(symbols);
        }
        ImmutableList.Builder<Symbol> result = ImmutableList.builderWithExpectedSize(symbols.size());
        for (Symbol symbol : symbols) {
            result.add(map(symbol));
        }
        return result.build();
    }

    public List<Symbol> mapAndDistinct(Collection<Symbol> symbols)
    {
        int size = symbols.size();
        if (size == 0) {
            return ImmutableList.of();
        }
        ImmutableList.Builder<Symbol> result = ImmutableList.builderWithExpectedSize(size);
        Set<Symbol> seen = HashSet.newHashSet(size);
        for (Symbol symbol : symbols) {
            Symbol mapped = map(symbol);
            if (seen.add(mapped)) {
                result.add(mapped);
            }
        }
        return result.build();
    }

    private Set<Symbol> mapSet(Set<Symbol> symbols)
    {
        if (symbols.isEmpty()) {
            return ImmutableSet.of();
        }
        if (isKnownIdentity()) {
            return ImmutableSet.copyOf(symbols);
        }
        ImmutableSet.Builder<Symbol> result = ImmutableSet.builderWithExpectedSize(symbols.size());
        for (Symbol symbol : symbols) {
            result.add(map(symbol));
        }
        return result.build();
    }

    private List<Expression> mapExpressions(List<Expression> expressions)
    {
        if (expressions.isEmpty()) {
            return ImmutableList.of();
        }
        if (isKnownIdentity()) {
            return ImmutableList.copyOf(expressions);
        }
        ImmutableList.Builder<Expression> result = ImmutableList.builderWithExpectedSize(expressions.size());
        for (Expression expression : expressions) {
            result.add(map(expression));
        }
        return result.build();
    }

    public Expression map(Expression expression)
    {
        if (isKnownIdentity() || expression instanceof Constant) {
            return expression;
        }
        if (expression instanceof Reference reference) {
            return mapReference(reference);
        }
        ExpressionTreeRewriter<Void> rewriter = this.expressionTreeRewriter;
        if (rewriter == null) {
            rewriter = createExpressionTreeRewriter();
            this.expressionTreeRewriter = rewriter;
        }
        return rewriter.rewrite(expression, null);
    }

    private Reference mapReference(Reference reference)
    {
        Symbol original = Symbol.from(reference);
        Symbol canonical = map(original);
        if (canonical.equals(original)) {
            return reference;
        }
        return canonical.toSymbolReference();
    }

    private ExpressionTreeRewriter<Void> createExpressionTreeRewriter()
    {
        return new ExpressionTreeRewriter<>(new ExpressionRewriter<>()
        {
            @Override
            public Expression rewriteReference(Reference node, Void context, ExpressionTreeRewriter<Void> treeRewriter)
            {
                return mapReference(node);
            }

            @Override
            public Expression rewriteLambda(Lambda node, Void context, ExpressionTreeRewriter<Void> treeRewriter)
            {
                List<Symbol> arguments = map(node.arguments());

                Expression body = treeRewriter.rewrite(node.body(), context);
                if (!arguments.equals(node.arguments()) || body != node.body()) {
                    return new Lambda(arguments, body);
                }

                return node;
            }

            @Override
            public Expression rewriteLet(Let node, Void context, ExpressionTreeRewriter<Void> treeRewriter)
            {
                // The bound name is a binder and must be mapped like the references to it in the body.
                Symbol name = map(node.name());
                Expression value = treeRewriter.rewrite(node.value(), context);
                Expression body = treeRewriter.rewrite(node.body(), context);
                if (!name.equals(node.name()) || value != node.value() || body != node.body()) {
                    return new Let(name, value, body);
                }

                return node;
            }
        });
    }

    public AggregationNode map(AggregationNode node, PlanNode source)
    {
        return map(node, source, node.getId());
    }

    public AggregationNode map(AggregationNode node, PlanNode source, PlanNodeId newNodeId)
    {
        ImmutableMap.Builder<Symbol, Aggregation> aggregations = ImmutableMap.builder();
        for (Entry<Symbol, Aggregation> entry : node.getAggregations().entrySet()) {
            aggregations.put(map(entry.getKey()), map(entry.getValue()));
        }

        return AggregationNode.builderFrom(node)
                .setId(newNodeId)
                .setSource(source)
                .setAggregations(aggregations.buildOrThrow())
                .setGroupingSets(groupingSets(
                        mapAndDistinct(node.getGroupingKeys()),
                        node.getGroupingSetCount(),
                        node.getGlobalGroupingSets()))
                .setPreGroupedSymbols(mapAndDistinct(node.getPreGroupedSymbols()))
                .setGroupIdSymbol(node.getGroupIdSymbol().map(this::map))
                .build();
    }

    public Aggregation map(Aggregation aggregation)
    {
        return new Aggregation(
                aggregation.getResolvedFunction(),
                mapExpressions(aggregation.getArguments()),
                aggregation.isDistinct(),
                aggregation.getFilter().map(this::map),
                aggregation.getOrderingScheme().map(this::map),
                aggregation.getMask().map(this::map));
    }

    public GroupIdNode map(GroupIdNode node, PlanNode source)
    {
        Map<Symbol, Symbol> newGroupingMappings = new LinkedHashMap<>();
        ImmutableList.Builder<List<Symbol>> newGroupingSets = ImmutableList.builder();

        for (List<Symbol> groupingSet : node.getGroupingSets()) {
            Set<Symbol> newGroupingSet = new LinkedHashSet<>();
            for (Symbol output : groupingSet) {
                Symbol newOutput = map(output);
                newGroupingMappings.putIfAbsent(
                        newOutput,
                        map(node.getGroupingColumns().get(output)));
                newGroupingSet.add(newOutput);
            }
            newGroupingSets.add(ImmutableList.copyOf(newGroupingSet));
        }

        return new GroupIdNode(
                node.getId(),
                source,
                newGroupingSets.build(),
                newGroupingMappings,
                mapAndDistinct(node.getAggregationArguments()),
                map(node.getGroupIdSymbol()));
    }

    public WindowNode map(WindowNode node, PlanNode source)
    {
        ImmutableMap.Builder<Symbol, WindowNode.Function> newFunctions = ImmutableMap.builderWithExpectedSize(node.getWindowFunctions().size());
        node.getWindowFunctions().forEach((symbol, function) -> {
            List<Expression> newArguments = mapExpressions(function.getArguments());
            WindowNode.Frame newFrame = map(function.getFrame());
            Optional<OrderingScheme> newOrderingScheme = function.getOrderingScheme().map(this::map);

            newFunctions.put(map(symbol), new WindowNode.Function(function.getResolvedFunction(), newArguments, newOrderingScheme, newFrame, function.isIgnoreNulls(), function.isDistinct()));
        });

        SpecificationWithPreSortedPrefix newSpecification = mapAndDistinct(node.getSpecification(), node.getPreSortedOrderPrefix());

        return new WindowNode(
                node.getId(),
                source,
                newSpecification.specification(),
                newFunctions.buildOrThrow(),
                mapSet(node.getPrePartitionedInputs()),
                newSpecification.preSorted());
    }

    private WindowNode.Frame map(WindowNode.Frame frame)
    {
        return new WindowNode.Frame(
                frame.getType(),
                frame.getStartType(),
                frame.getStartValue().map(this::map),
                frame.getSortKeyCoercedForFrameStartComparison().map(this::map),
                frame.getEndType(),
                frame.getEndValue().map(this::map),
                frame.getSortKeyCoercedForFrameEndComparison().map(this::map),
                frame.getExclusion());
    }

    private SpecificationWithPreSortedPrefix mapAndDistinct(DataOrganizationSpecification specification, int preSorted)
    {
        Optional<OrderingSchemeWithPreSortedPrefix> newOrderingScheme = specification.orderingScheme()
                .map(orderingScheme -> map(orderingScheme, preSorted));

        return new SpecificationWithPreSortedPrefix(
                new DataOrganizationSpecification(
                        mapAndDistinct(specification.partitionBy()),
                        newOrderingScheme.map(OrderingSchemeWithPreSortedPrefix::orderingScheme)),
                newOrderingScheme.map(OrderingSchemeWithPreSortedPrefix::preSorted).orElse(preSorted));
    }

    public DataOrganizationSpecification mapAndDistinct(DataOrganizationSpecification specification)
    {
        return new DataOrganizationSpecification(
                mapAndDistinct(specification.partitionBy()),
                specification.orderingScheme().map(this::map));
    }

    public PatternRecognitionNode map(PatternRecognitionNode node, PlanNode source)
    {
        SpecificationWithPreSortedPrefix newSpecification = mapAndDistinct(node.getSpecification(), node.getPreSortedOrderPrefix());

        ImmutableMap.Builder<Symbol, WindowNode.Function> newFunctions = ImmutableMap.builderWithExpectedSize(node.getWindowFunctions().size());
        node.getWindowFunctions().forEach((symbol, function) -> {
            List<Expression> newArguments = mapExpressions(function.getArguments());
            WindowNode.Frame newFrame = map(function.getFrame());
            verify(function.getOrderingScheme().isEmpty());

            newFunctions.put(map(symbol), new WindowNode.Function(function.getResolvedFunction(), newArguments, Optional.empty(), newFrame, function.isIgnoreNulls(), function.isDistinct()));
        });

        ImmutableMap.Builder<Symbol, Measure> newMeasures = ImmutableMap.builderWithExpectedSize(node.getMeasures().size());
        node.getMeasures().forEach((symbol, measure) -> {
            ExpressionAndValuePointers newExpression = map(measure.getExpressionAndValuePointers());
            newMeasures.put(map(symbol), new Measure(newExpression, measure.getType()));
        });

        ImmutableMap.Builder<IrLabel, ExpressionAndValuePointers> newVariableDefinitions = ImmutableMap.builderWithExpectedSize(node.getVariableDefinitions().size());
        node.getVariableDefinitions().forEach((label, expression) -> newVariableDefinitions.put(label, map(expression)));

        return new PatternRecognitionNode(
                node.getId(),
                source,
                newSpecification.specification(),
                mapSet(node.getPrePartitionedInputs()),
                newSpecification.preSorted(),
                newFunctions.buildOrThrow(),
                newMeasures.buildOrThrow(),
                node.getCommonBaseFrame().map(this::map),
                node.getRowsPerMatch(),
                node.getSkipToLabels(),
                node.getSkipToPosition(),
                node.isInitial(),
                node.getPattern(),
                newVariableDefinitions.buildOrThrow());
    }

    private ExpressionAndValuePointers map(ExpressionAndValuePointers expressionAndValuePointers)
    {
        // Map the input symbols of ValuePointers, which are produced by the source node. Assignment
        // symbols are synthetic and only referenced by the expression, so both are left alone.
        // Aggregation arguments go through map(Expression), which also renames references to the
        // classifier and match-number symbols, so those fields are mapped alongside to stay
        // consistent with the arguments.
        ImmutableList.Builder<ExpressionAndValuePointers.Assignment> newAssignments = ImmutableList.builder();
        for (ExpressionAndValuePointers.Assignment assignment : expressionAndValuePointers.getAssignments()) {
            ValuePointer newPointer = switch (assignment.valuePointer()) {
                case ClassifierValuePointer pointer -> pointer;
                case MatchNumberValuePointer pointer -> pointer;
                case ScalarValuePointer pointer -> new ScalarValuePointer(pointer.getLogicalIndexPointer(), map(pointer.getInputSymbol()));
                case AggregationValuePointer pointer -> new AggregationValuePointer(
                        pointer.getFunction(),
                        pointer.getSetDescriptor(),
                        mapExpressions(pointer.getArguments()),
                        pointer.getClassifierSymbol().map(this::map),
                        pointer.getMatchNumberSymbol().map(this::map));
            };

            newAssignments.add(new ExpressionAndValuePointers.Assignment(assignment.symbol(), newPointer));
        }

        return new ExpressionAndValuePointers(expressionAndValuePointers.getExpression(), newAssignments.build());
    }

    public TableFunctionProcessorNode map(TableFunctionProcessorNode node, PlanNode source)
    {
        // rewrite and deduplicate pass-through specifications
        // note: Potentially, pass-through symbols from different sources might be recognized as semantically identical, and rewritten
        // to the same symbol. Currently, we retrieve the first occurrence of a symbol, and skip all the following occurrences.
        // For better performance, we could pick the occurrence with "isPartitioningColumn" property, since the pass-through mechanism
        // is more efficient for partitioning columns which are guaranteed to be constant within partition.
        // TODO choose a partitioning column to be retrieved while deduplicating
        ImmutableList.Builder<PassThroughSpecification> newPassThroughSpecifications = ImmutableList.builder();
        Set<Symbol> newPassThroughSymbols = new HashSet<>();
        for (PassThroughSpecification specification : node.getPassThroughSpecifications()) {
            ImmutableList.Builder<PassThroughColumn> newColumns = ImmutableList.builder();
            for (PassThroughColumn column : specification.columns()) {
                Symbol newSymbol = map(column.symbol());
                if (newPassThroughSymbols.add(newSymbol)) {
                    newColumns.add(new PassThroughColumn(newSymbol, column.isPartitioningColumn()));
                }
            }
            newPassThroughSpecifications.add(new PassThroughSpecification(specification.declaredAsPassThrough(), newColumns.build()));
        }

        // rewrite required symbols without deduplication. the table function expects specific input layout
        List<List<Symbol>> newRequiredSymbols = node.getRequiredSymbols().stream()
                .map(this::map)
                .collect(toImmutableList());

        // rewrite and deduplicate marker mapping
        Optional<Map<Symbol, Symbol>> newMarkerSymbols = node.getMarkerSymbols()
                .map(mapping -> mapping.entrySet().stream()
                        .collect(toImmutableMap(
                                entry -> map(entry.getKey()),
                                entry -> map(entry.getValue()),
                                (first, second) -> {
                                    checkState(first.equals(second), "Ambiguous marker symbols: %s and %s", first, second);
                                    return first;
                                })));

        // rewrite and deduplicate specification
        Optional<SpecificationWithPreSortedPrefix> newSpecification = node.getSpecification().map(specification -> mapAndDistinct(specification, node.getPreSorted()));

        return new TableFunctionProcessorNode(
                node.getId(),
                node.getName(),
                map(node.getProperOutputs()),
                Optional.of(source),
                node.isPruneWhenEmpty(),
                newPassThroughSpecifications.build(),
                newRequiredSymbols,
                newMarkerSymbols,
                newSpecification.map(SpecificationWithPreSortedPrefix::specification),
                mapSet(node.getPrePartitioned()),
                newSpecification.map(SpecificationWithPreSortedPrefix::preSorted).orElse(node.getPreSorted()),
                node.getHandle());
    }

    public LimitNode map(LimitNode node, PlanNode source)
    {
        return new LimitNode(
                node.getId(),
                source,
                node.getCount(),
                node.getTiesResolvingScheme().map(this::map),
                node.isPartial(),
                map(node.getPreSortedInputs()));
    }

    public OrderingSchemeWithPreSortedPrefix map(OrderingScheme orderingScheme, int preSorted)
    {
        ImmutableList.Builder<Symbol> newSymbols = ImmutableList.builderWithExpectedSize(orderingScheme.orderBy().size());
        ImmutableMap.Builder<Symbol, SortOrder> newOrderings = ImmutableMap.builderWithExpectedSize(orderingScheme.orderBy().size());
        int newPreSorted = preSorted;

        Set<Symbol> added = HashSet.newHashSet(orderingScheme.orderBy().size());

        for (int i = 0; i < orderingScheme.orderBy().size(); i++) {
            Symbol symbol = orderingScheme.orderBy().get(i);
            Symbol canonical = map(symbol);
            if (added.add(canonical)) {
                newSymbols.add(canonical);
                newOrderings.put(canonical, orderingScheme.ordering(symbol));
            }
            else if (i < preSorted) {
                newPreSorted--;
            }
        }

        return new OrderingSchemeWithPreSortedPrefix(new OrderingScheme(newSymbols.build(), newOrderings.buildOrThrow()), newPreSorted);
    }

    public OrderingScheme map(OrderingScheme orderingScheme)
    {
        return map(orderingScheme, 0).orderingScheme();
    }

    public DistinctLimitNode map(DistinctLimitNode node, PlanNode source)
    {
        return new DistinctLimitNode(
                node.getId(),
                source,
                node.getLimit(),
                node.isPartial(),
                mapAndDistinct(node.getDistinctSymbols()));
    }

    public StatisticsWriterNode map(StatisticsWriterNode node, PlanNode source)
    {
        return new StatisticsWriterNode(
                node.getId(),
                source,
                node.getTarget(),
                map(node.getRowCountSymbol()),
                node.isRowCountEnabled(),
                node.getDescriptor().map(this::map));
    }

    public TableWriterNode map(TableWriterNode node, PlanNode source)
    {
        return map(node, source, node.getId());
    }

    public TableWriterNode map(TableWriterNode node, PlanNode source, PlanNodeId newId)
    {
        // Intentionally does not use mapAndDistinct on columns as that would remove columns
        return new TableWriterNode(
                newId,
                source,
                node.getTarget(),
                map(node.getRowCountSymbol()),
                map(node.getFragmentSymbol()),
                map(node.getColumns()),
                node.getColumnNames(),
                node.getPartitioningScheme().map(partitioningScheme -> map(partitioningScheme, source.getOutputSymbols())),
                node.getStatisticsAggregation().map(this::map),
                node.getStatisticsAggregationDescriptor().map(descriptor -> descriptor.map(this::map)));
    }

    public TableExecuteNode map(TableExecuteNode node, PlanNode source)
    {
        return map(node, source, node.getId());
    }

    public TableExecuteNode map(TableExecuteNode node, PlanNode source, PlanNodeId newId)
    {
        // Intentionally does not use mapAndDistinct on columns as that would remove columns
        return new TableExecuteNode(
                newId,
                source,
                node.getTarget(),
                map(node.getRowCountSymbol()),
                map(node.getFragmentSymbol()),
                map(node.getColumns()),
                node.getColumnNames(),
                node.getPartitioningScheme().map(partitioningScheme -> map(partitioningScheme, source.getOutputSymbols())));
    }

    public MergeWriterNode map(MergeWriterNode node, PlanNode source)
    {
        return map(node, source, node.getId());
    }

    public MergeWriterNode map(MergeWriterNode node, PlanNode source, PlanNodeId newId)
    {
        // Intentionally does not use mapAndDistinct on columns as that would remove columns
        List<Symbol> newOutputs = map(node.getOutputSymbols());

        return new MergeWriterNode(
                newId,
                source,
                node.getTarget(),
                map(node.getProjectedSymbols()),
                node.getPartitioningScheme().map(partitioningScheme -> map(partitioningScheme, source.getOutputSymbols())),
                newOutputs);
    }

    public MergeProcessorNode map(MergeProcessorNode node, PlanNode source)
    {
        List<Symbol> newOutputs = map(node.getOutputSymbols());

        return new MergeProcessorNode(
                node.getId(),
                source,
                node.getTarget(),
                map(node.getRowIdSymbol()),
                map(node.getMergeRowSymbol()),
                map(node.getDataColumnSymbols()),
                map(node.getRedistributionColumnSymbols()),
                newOutputs);
    }

    public PartitioningScheme map(PartitioningScheme scheme, List<Symbol> sourceLayout)
    {
        return new PartitioningScheme(
                scheme.getPartitioning().translate(this::map),
                mapAndDistinct(sourceLayout),
                scheme.isReplicateNullsAndAny(),
                scheme.getBucketToPartition(),
                scheme.getBucketCount(),
                scheme.getPartitionCount());
    }

    public TableFinishNode map(TableFinishNode node, PlanNode source)
    {
        return new TableFinishNode(
                node.getId(),
                source,
                node.getTarget(),
                map(node.getOutputSymbols()),
                node.getStatisticsAggregation().map(this::map),
                node.getStatisticsAggregationDescriptor().map(descriptor -> descriptor.map(this::map)));
    }

    private StatisticAggregations map(StatisticAggregations statisticAggregations)
    {
        Map<Symbol, Aggregation> aggregations = statisticAggregations.getAggregations().entrySet().stream()
                .collect(toImmutableMap(entry -> map(entry.getKey()), entry -> map(entry.getValue())));
        return new StatisticAggregations(aggregations, mapAndDistinct(statisticAggregations.getGroupingSymbols()));
    }

    public RowNumberNode map(RowNumberNode node, PlanNode source)
    {
        return new RowNumberNode(
                node.getId(),
                source,
                mapAndDistinct(node.getPartitionBy()),
                node.isOrderSensitive(),
                map(node.getRowNumberSymbol()),
                node.getMaxRowCountPerPartition());
    }

    public TopNRankingNode map(TopNRankingNode node, PlanNode source)
    {
        return new TopNRankingNode(
                node.getId(),
                source,
                mapAndDistinct(node.getSpecification()),
                node.getRankingType(),
                map(node.getRankingSymbol()),
                node.getMaxRankingPerPartition(),
                node.isPartial());
    }

    public TopNNode map(TopNNode node, PlanNode source)
    {
        return map(node, source, node.getId());
    }

    public TopNNode map(TopNNode node, PlanNode source, PlanNodeId nodeId)
    {
        return new TopNNode(
                nodeId,
                source,
                node.getCount(),
                map(node.getOrderingScheme()),
                node.getStep());
    }

    private record OrderingSchemeWithPreSortedPrefix(OrderingScheme orderingScheme, int preSorted)
    {
        private OrderingSchemeWithPreSortedPrefix(OrderingScheme orderingScheme, int preSorted)
        {
            this.orderingScheme = requireNonNull(orderingScheme, "orderingScheme is null");
            this.preSorted = preSorted;
        }
    }

    private record SpecificationWithPreSortedPrefix(DataOrganizationSpecification specification, int preSorted)
    {
        private SpecificationWithPreSortedPrefix(DataOrganizationSpecification specification, int preSorted)
        {
            this.specification = requireNonNull(specification, "specification is null");
            this.preSorted = preSorted;
        }
    }

    public static Builder builder()
    {
        return new Builder();
    }

    public static class Builder
    {
        private final ImmutableMap.Builder<Symbol, Symbol> mappings = ImmutableMap.builder();

        public void put(Symbol from, Symbol to)
        {
            mappings.put(from, to);
        }

        public SymbolMapper build()
        {
            return SymbolMapper.symbolMapper(mappings.buildOrThrow());
        }
    }
}
