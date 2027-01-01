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

import com.google.common.collect.ImmutableBiMap;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.Session;
import io.trino.metadata.TableProperties;
import io.trino.metadata.TableProperties.TablePartitioning;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConstantProperty;
import io.trino.spi.connector.LocalProperty;
import io.trino.spi.predicate.NullableValue;
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.IrExpressions.Comparison;
import io.trino.sql.ir.IsNull;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.DomainTranslator;
import io.trino.sql.planner.OrderingScheme;
import io.trino.sql.planner.Partitioning.ArgumentBinding;
import io.trino.sql.planner.PartitioningHandle;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.AssignUniqueId;
import io.trino.sql.planner.plan.DataOrganizationSpecification;
import io.trino.sql.planner.plan.DistinctLimitNode;
import io.trino.sql.planner.plan.DynamicFilterSourceNode;
import io.trino.sql.planner.plan.EnforceSingleRowNode;
import io.trino.sql.planner.plan.ExchangeNode;
import io.trino.sql.planner.plan.ExplainAnalyzeNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.GroupIdNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.JoinNode.EquiJoinClause;
import io.trino.sql.planner.plan.LimitNode;
import io.trino.sql.planner.plan.MarkDistinctNode;
import io.trino.sql.planner.plan.MergeProcessorNode;
import io.trino.sql.planner.plan.MergeWriterNode;
import io.trino.sql.planner.plan.OutputNode;
import io.trino.sql.planner.plan.PatternRecognitionNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.RemoteSourceNode;
import io.trino.sql.planner.plan.RowNumberNode;
import io.trino.sql.planner.plan.RowsPerMatch;
import io.trino.sql.planner.plan.SampleNode;
import io.trino.sql.planner.plan.SemiJoinNode;
import io.trino.sql.planner.plan.SimpleTableExecuteNode;
import io.trino.sql.planner.plan.SortNode;
import io.trino.sql.planner.plan.SpatialJoinNode;
import io.trino.sql.planner.plan.StatisticsWriterNode;
import io.trino.sql.planner.plan.TableDeleteNode;
import io.trino.sql.planner.plan.TableExecuteNode;
import io.trino.sql.planner.plan.TableFinishNode;
import io.trino.sql.planner.plan.TableFunctionProcessorNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.TableUpdateNode;
import io.trino.sql.planner.plan.TableWriterNode;
import io.trino.sql.planner.plan.TopNNode;
import io.trino.sql.planner.plan.TopNRankingNode;
import io.trino.sql.planner.plan.UnnestNode;
import io.trino.sql.planner.plan.ValuesNode;
import io.trino.sql.planner.plan.WindowNode;

import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.SystemSessionProperties.isSpillEnabled;
import static io.trino.metadata.GlobalFunctionCatalog.isBuiltinFunctionName;
import static io.trino.spi.predicate.TupleDomain.extractFixedValues;
import static io.trino.sql.ir.IrExpressions.matchComparison;
import static io.trino.sql.ir.IrUtils.extractConjuncts;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_ARBITRARY_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.SCALED_WRITER_ROUND_ROBIN_DISTRIBUTION;
import static io.trino.sql.planner.plan.ExchangeNode.Scope.REMOTE;
import static io.trino.sql.planner.plan.ExchangeNode.Type.GATHER;
import static io.trino.sql.planner.plan.SkipToPosition.PAST_LAST;
import static io.trino.type.BooleanOperators.NOT_FUNCTION_NAME;
import static java.util.Objects.requireNonNull;

/**
 * Derives the streams that an operator produces from the streams that it reads.
 * <p>
 * The validation of the final plan derives the order of the rows on its own, to check the operators that depend on it.
 * It must find at least what is found here.
 */
final class StreamDeriver
{
    private final PlannerContext plannerContext;
    private final Session session;
    private final boolean spillEnabled;

    StreamDeriver(PlannerContext plannerContext, Session session)
    {
        this.plannerContext = requireNonNull(plannerContext, "plannerContext is null");
        this.session = requireNonNull(session, "session is null");
        this.spillEnabled = isSpillEnabled(session);
    }

    Streams derive(PlanNode node, List<Streams> sources)
    {
        return switch (node) {
            // Leaves
            case TableScanNode scan -> scan(scan);
            case ValuesNode _, TableDeleteNode _, TableUpdateNode _, SimpleTableExecuteNode _ -> Streams.single().withSingleNode(true);
            case RemoteSourceNode remoteSource -> remote(remoteSource.getOrderingScheme()).withSingleNode(remoteSource.getExchangeType() == GATHER);

            // Operators that keep their input rows, or drop some of them
            case SampleNode _, LimitNode _, RowNumberNode _, MarkDistinctNode _, SemiJoinNode _, DynamicFilterSourceNode _ -> sources.getFirst();
            case OutputNode output -> restrict(getOnlyElement(sources), output.getOutputSymbols());
            case FilterNode filter -> filter(filter, getOnlyElement(sources));
            case ProjectNode project -> project(project, getOnlyElement(sources));
            case AssignUniqueId assignUniqueId -> assignUniqueId(assignUniqueId, getOnlyElement(sources));
            case GroupIdNode groupId -> groupId(groupId, getOnlyElement(sources));
            case UnnestNode unnest -> unnest(unnest, getOnlyElement(sources));

            // Operators that order or group rows
            case SortNode sort -> {
                Streams source = getOnlyElement(sources);
                yield source.withOrdered(source.isSingle()).withOrganization(OrganizedRows.sortedBy(sort.getOrderingScheme()));
            }
            case TopNNode topN when topN.getStep() == TopNNode.Step.PARTIAL -> getOnlyElement(sources).withOrganization(OrganizedRows.sortedBy(topN.getOrderingScheme()));
            case TopNNode topN -> {
                Streams source = getOnlyElement(sources);
                yield Streams.singleOrdered()
                        .withSingleNode(source.singleNode())
                        .withConstants(source.constants())
                        .withOrganization(OrganizedRows.sortedBy(topN.getOrderingScheme()));
            }
            case TopNRankingNode ranking -> getOnlyElement(sources).withOrganization(OrganizedRows.groupedBy(ranking.getPartitionBy())
                    .then(OrganizedRows.sortedBy(ranking.getOrderingScheme())));
            case DistinctLimitNode distinctLimit -> getOnlyElement(sources).withOrganization(OrganizedRows.groupedBy(distinctLimit.getDistinctSymbols()));
            case AggregationNode aggregation -> {
                // A partial step can return a group more than once, when it runs out of memory
                OrganizedRows organization = aggregation.getStep().isOutputPartial() ? OrganizedRows.none() : OrganizedRows.groupedBy(aggregation.getGroupingKeys());
                yield restrict(getOnlyElement(sources), aggregation.getGroupingKeys()).withOrganization(organization);
            }
            case WindowNode window -> window(window, getOnlyElement(sources));
            case PatternRecognitionNode patternRecognition -> patternRecognition(patternRecognition, getOnlyElement(sources));
            case TableFunctionProcessorNode function -> tableFunction(function, sources);

            // Operators with rows of their own
            case EnforceSingleRowNode _ -> Streams.single().withSingleNode(getOnlyElement(sources).singleNode());
            case ExplainAnalyzeNode _, StatisticsWriterNode _, TableFinishNode _ -> getOnlyElement(sources).withoutColumns().withSingleNode(true);
            case TableWriterNode _, TableExecuteNode _, MergeWriterNode _, MergeProcessorNode _ -> getOnlyElement(sources).withoutColumns();

            // Operators that combine several inputs
            case ExchangeNode exchange -> exchange(exchange, sources);
            case JoinNode join -> join(join, sources.get(0), sources.get(1));
            case SpatialJoinNode join -> restrict(sources.get(0), join.getOutputSymbols());
            default -> throw new IllegalArgumentException("Unexpected node: " + node.getClass().getName());
        };
    }

    private Streams scan(TableScanNode node)
    {
        TableProperties properties = plannerContext.getMetadata().getTableProperties(session, node.getTable());
        if (properties.getPredicate().isAll() && properties.getTablePartitioning().isEmpty() && properties.getLocalProperties().isEmpty()) {
            return Streams.multiple(Optional.empty());
        }

        Map<ColumnHandle, Symbol> symbols = ImmutableBiMap.copyOf(node.getAssignments()).inverse();
        Map<ColumnHandle, NullableValue> fixedValues = extractFixedValues(properties.getPredicate()).orElse(ImmutableMap.of());

        ImmutableSet.Builder<ColumnHandle> constantColumns = ImmutableSet.builder();
        ImmutableMap.Builder<Symbol, NullableValue> constants = ImmutableMap.builder();
        ImmutableList.Builder<LocalProperty<ColumnHandle>> organization = ImmutableList.builder();
        fixedValues.forEach((column, value) -> {
            if (!value.isNull()) {
                constantColumns.add(column);
                organization.add(new ConstantProperty<>(column));
                Symbol symbol = symbols.get(column);
                if (symbol != null) {
                    constants.put(symbol, value);
                }
            }
        });
        organization.addAll(properties.getLocalProperties());

        Set<ColumnHandle> constantColumnSet = constantColumns.build();
        return Streams.multiple(properties.getTablePartitioning().flatMap(partitioning -> splitPartitioning(partitioning, symbols, constantColumnSet)))
                .withConstants(constants.buildOrThrow())
                .withOrganization(OrganizedRows.of(organization.build(), column -> Optional.ofNullable(symbols.get(column))));
    }

    /**
     * Returns the columns that decide which split of a table a row is in. A driver reads one split at a time.
     */
    private static Optional<List<Symbol>> splitPartitioning(TablePartitioning partitioning, Map<ColumnHandle, Symbol> symbols, Set<ColumnHandle> constantColumns)
    {
        if (!partitioning.singleSplitPerPartition()) {
            return Optional.empty();
        }
        ImmutableList.Builder<Symbol> result = ImmutableList.builder();
        for (ColumnHandle column : ImmutableSet.copyOf(partitioning.partitioningColumns())) {
            if (constantColumns.contains(column)) {
                continue;
            }
            Symbol symbol = symbols.get(column);
            if (symbol == null) {
                return Optional.empty();
            }
            result.add(symbol);
        }
        List<Symbol> columns = result.build();
        // The connector may not know that a value is constant, and then can have several splits for it
        return columns.isEmpty() ? Optional.empty() : Optional.of(columns);
    }

    private static Streams remote(Optional<OrderingScheme> orderingScheme)
    {
        return orderingScheme
                .map(ordering -> Streams.singleOrdered().withOrganization(OrganizedRows.sortedBy(ordering)))
                .orElseGet(() -> Streams.fixed(Optional.empty()));
    }

    private Streams filter(FilterNode node, Streams source)
    {
        if (!canFixValue(extractConjuncts(node.getPredicate()))) {
            return source;
        }
        // The other conjuncts can contradict the ones that fix a value
        Map<Symbol, NullableValue> fixedValues = extractFixedValues(DomainTranslator.getExtractionResult(plannerContext, session, node.getPredicate()).tupleDomain())
                .orElse(ImmutableMap.of());
        if (fixedValues.isEmpty()) {
            return source;
        }
        return source.withConstants(ImmutableMap.<Symbol, NullableValue>builderWithExpectedSize(source.constants().size() + fixedValues.size())
                .putAll(source.constants())
                .putAll(fixedValues)
                .buildKeepingLast());
    }

    /**
     * Returns whether conditions can only be true for one value of a column. This is much cheaper to find out than the
     * value, and most conditions do not fix one.
     */
    private static boolean canFixValue(List<Expression> conditions)
    {
        Set<Constant> bounds = new HashSet<>();
        for (Expression condition : conditions) {
            if (canFixValue(condition)) {
                return true;
            }
            // A range from a value to the same value
            if (matchComparison(condition) instanceof Comparison.LessThanOrEqual(Expression left, Expression right)) {
                if ((left instanceof Constant lower && !bounds.add(lower)) || (right instanceof Constant upper && !bounds.add(upper))) {
                    return true;
                }
            }
        }
        return false;
    }

    private static boolean canFixValue(Expression condition)
    {
        return switch (condition) {
            case Reference _, IsNull _ -> true;
            case Call call when isBuiltinFunctionName(call.function().name()) && call.function().name().functionName().equals(NOT_FUNCTION_NAME) -> call.arguments().getFirst() instanceof Reference;
            case Call call -> switch (matchComparison(call)) {
                case Comparison.Equal(Expression left, Expression right) -> left instanceof Constant || right instanceof Constant;
                case Comparison.Identical(Expression left, Expression right) -> left instanceof Constant || right instanceof Constant;
                case null, default -> false;
            };
            default -> false;
        };
    }

    private static Streams project(ProjectNode node, Streams source)
    {
        Map<Symbol, Symbol> names = new HashMap<>();
        Map<Symbol, NullableValue> literals = new HashMap<>();
        node.getAssignments().forEach((output, expression) -> {
            if (expression instanceof Reference reference) {
                names.put(Symbol.from(reference), output);
            }
            else if (expression instanceof Constant constant) {
                literals.put(output, new NullableValue(constant.type(), constant.value()));
            }
        });
        Streams result = source.translate(column -> Optional.ofNullable(names.get(column)));
        if (literals.isEmpty()) {
            return result;
        }
        literals.putAll(result.constants());
        return result.withConstants(literals);
    }

    private static Streams assignUniqueId(AssignUniqueId node, Streams source)
    {
        // The id fixes the values of all other columns
        ImmutableList.Builder<LocalProperty<Symbol>> dependentColumns = ImmutableList.builder();
        node.getSource().getOutputSymbols().forEach(column -> dependentColumns.add(new ConstantProperty<>(column)));
        Streams result = source.withOrganization(source.organization()
                .then(OrganizedRows.groupedBy(ImmutableList.of(node.getIdColumn())))
                .then(OrganizedRows.of(dependentColumns.build())));
        if (result.partitionedOn().isPresent()) {
            return result;
        }
        return result.withPartitionedOn(Optional.of(ImmutableList.of(node.getIdColumn())));
    }

    private static Streams groupId(GroupIdNode node, Streams source)
    {
        // The other grouping columns are null in the rows of some grouping sets
        Map<Symbol, Symbol> names = new HashMap<>();
        Set<Symbol> commonGroupingColumns = node.getCommonGroupingColumns();
        node.getGroupingColumns().forEach((output, input) -> {
            if (commonGroupingColumns.contains(output)) {
                names.putIfAbsent(input, output);
            }
        });
        node.getAggregationArguments().forEach(argument -> names.putIfAbsent(argument, argument));
        return source.translate(column -> Optional.ofNullable(names.get(column)));
    }

    private static Streams unnest(UnnestNode node, Streams source)
    {
        return switch (node.getJoinType()) {
            case INNER, LEFT -> restrict(source, node.getReplicateSymbols());
            // Rows without a match have nulls in all columns of the source
            case RIGHT, FULL -> restrict(source, node.getReplicateSymbols())
                    .withOrdered(false)
                    .withConstants(ImmutableMap.of())
                    .withOrganization(OrganizedRows.none());
            case LEFT_SEMI, LEFT_ANTI, RIGHT_SEMI, RIGHT_ANTI, LEFT_MARK, RIGHT_MARK -> throw new IllegalArgumentException("Unexpected type of unnest: " + node.getJoinType());
        };
    }

    private static Streams window(WindowNode node, Streams source)
    {
        if (isOrganized(node.getPartitionBy(), node.getPrePartitionedInputs(), node.getOrderingScheme(), node.getPreSortedOrderPrefix())) {
            return source;
        }
        return source.withOrganization(source.organization().leadingGroups(node.getPrePartitionedInputs())
                .then(OrganizedRows.groupedBy(node.getPartitionBy()))
                .then(node.getOrderingScheme().map(OrganizedRows::sortedBy).orElse(OrganizedRows.none())));
    }

    private static Streams patternRecognition(PatternRecognitionNode node, Streams source)
    {
        // Matches that overlap can repeat rows out of order
        boolean keepsOrder = node.getRowsPerMatch().isOneRow() || node.getSkipToPosition() == PAST_LAST;
        Streams result = restrict(source, node.getOutputSymbols()).withOrdered(source.ordered() && keepsOrder);
        if (isOrganized(node.getPartitionBy(), node.getPrePartitionedInputs(), node.getOrderingScheme(), node.getPreSortedOrderPrefix())
                && (keepsOrder || node.getRowsPerMatch() == RowsPerMatch.WINDOW)) {
            return result;
        }
        OrganizedRows organization = result.organization().leadingGroups(node.getPrePartitionedInputs())
                .then(OrganizedRows.groupedBy(node.getPartitionBy()));
        if (keepsOrder && node.getOrderingScheme().isPresent()) {
            Set<Symbol> outputs = ImmutableSet.copyOf(node.getOutputSymbols());
            organization = organization.then(OrganizedRows.sortedBy(node.getOrderingScheme().get())
                    .translate(column -> outputs.contains(column) ? Optional.of(column) : Optional.empty()));
        }
        return result.withOrganization(organization);
    }

    private static Streams tableFunction(TableFunctionProcessorNode node, List<Streams> sources)
    {
        if (node.getSource().isEmpty()) {
            return Streams.single();
        }
        // The function can add rows of nulls and reorder the rows of a partition, so only the partitions stay
        Streams source = getOnlyElement(sources);
        List<Symbol> partitionBy = node.getSpecification().map(DataOrganizationSpecification::partitionBy).orElse(ImmutableList.of());
        OrganizedRows organization = source.organization().leadingGroups(node.getPrePartitioned())
                .then(OrganizedRows.groupedBy(partitionBy));
        return restrict(source.withConstants(ImmutableMap.of()).withOrganization(organization), node.getOutputSymbols())
                .withSingleNode(false)
                .withOrdered(false);
    }

    private static boolean isOrganized(List<Symbol> partitionBy, Set<Symbol> prePartitioned, Optional<OrderingScheme> orderingScheme, int preSortedPrefix)
    {
        return prePartitioned.containsAll(partitionBy)
                && (orderingScheme.isEmpty() || preSortedPrefix == orderingScheme.get().orderBy().size());
    }

    private static Streams exchange(ExchangeNode node, List<Streams> sources)
    {
        if (node.getScope() == REMOTE) {
            return remote(node.getOrderingScheme())
                    .withSingleNode(node.getType() == GATHER)
                    .withConstants(commonConstants(node, sources));
        }

        Streams result;
        if (node.getOrderingScheme().isPresent()) {
            result = Streams.singleOrdered().withOrganization(OrganizedRows.sortedBy(node.getOrderingScheme().get()));
        }
        else {
            result = switch (node.getType()) {
                case GATHER -> Streams.single();
                case REPLICATE -> Streams.multiple(Optional.empty());
                case REPARTITION -> Streams.fixed(localPartitioning(node));
            };
            if (sources.size() == 1 && sources.getFirst().isSingle() && sources.getFirst().singleNode()) {
                // The rows of each stream are still in the order of the one stream that was read
                result = result.withOrganization(sources.getFirst().organization().translate(inputToOutput(node, 0)));
            }
        }
        return result
                .withSingleNode(sources.stream().anyMatch(Streams::singleNode))
                .withConstants(commonConstants(node, sources));
    }

    private static Optional<List<Symbol>> localPartitioning(ExchangeNode node)
    {
        PartitioningHandle handle = node.getPartitioningScheme().getPartitioning().getHandle();
        if (handle.equals(FIXED_ARBITRARY_DISTRIBUTION) || handle.equals(SCALED_WRITER_ROUND_ROBIN_DISTRIBUTION)) {
            // The values in a row do not decide where it goes
            return Optional.empty();
        }
        return Optional.of(node.getPartitioningScheme().getPartitioning().getArguments().stream()
                .map(ArgumentBinding::getColumn)
                .collect(toImmutableList()));
    }

    private static Map<Symbol, NullableValue> commonConstants(ExchangeNode node, List<Streams> sources)
    {
        Map<Symbol, NullableValue> result = null;
        for (int i = 0; i < sources.size(); i++) {
            Map<Symbol, NullableValue> constants = sources.get(i).constants();
            if (constants.isEmpty()) {
                return ImmutableMap.of();
            }
            Function<Symbol, Optional<Symbol>> inputToOutput = inputToOutput(node, i);
            Map<Symbol, NullableValue> translated = new HashMap<>();
            constants.forEach((column, value) -> {
                // Whether the sources agree on a value can only be told for comparable types
                if (sources.size() == 1 || value.getType().isComparable()) {
                    inputToOutput.apply(column).ifPresent(output -> translated.put(output, value));
                }
            });
            if (result == null) {
                result = translated;
            }
            else {
                result.entrySet().retainAll(translated.entrySet());
            }
        }
        return requireNonNull(result, "exchange has no sources");
    }

    private static Function<Symbol, Optional<Symbol>> inputToOutput(ExchangeNode node, int source)
    {
        List<Symbol> inputs = node.getInputs().get(source);
        List<Symbol> outputs = node.getOutputSymbols();
        return column -> {
            int index = inputs.lastIndexOf(column);
            return index < 0 ? Optional.empty() : Optional.of(outputs.get(index));
        };
    }

    private Streams join(JoinNode node, Streams probe, Streams build)
    {
        List<Symbol> outputs = node.getOutputSymbols();
        boolean mayLoseOrder = spillEnabled && node.isSpillable().orElseThrow(() -> new IllegalArgumentException("spillable not yet set"));
        return switch (node.getType()) {
            case INNER -> {
                Function<Symbol, Optional<Symbol>> translator = column -> outputOrEqualOutput(outputs, node.getCriteria(), column);
                Streams result = probe.translate(translator);
                Map<Symbol, NullableValue> constants = new HashMap<>(result.constants());
                build.constants().forEach((column, value) -> translator.apply(column).ifPresent(output -> constants.put(output, value)));
                OrganizedRows organization = result.organization();
                if (node.isCrossJoin()) {
                    // The probe is read once for each page of the build
                    organization = OrganizedRows.none();
                }
                else if (spillEnabled) {
                    organization = organization.withoutOrder();
                }
                yield result
                        .withOrdered(result.ordered() && !mayLoseOrder)
                        .withConstants(constants)
                        .withOrganization(organization);
            }
            case LEFT, LEFT_SEMI, LEFT_ANTI, LEFT_MARK -> {
                Streams result = restrict(probe, outputs);
                yield result
                        .withOrdered(result.ordered() && !mayLoseOrder)
                        .withOrganization(spillEnabled ? result.organization().withoutOrder() : result.organization());
            }
            // The build rows without a match come from one more stream
            case RIGHT, RIGHT_SEMI, RIGHT_ANTI, RIGHT_MARK -> Streams.multiple(Optional.empty())
                    .withSingleNode(build.singleNode())
                    .withConstants(restrict(build, outputs).constants());
            case FULL -> Streams.multiple(Optional.empty()).withSingleNode(probe.singleNode());
        };
    }

    private static Optional<Symbol> outputOrEqualOutput(List<Symbol> outputs, List<EquiJoinClause> criteria, Symbol column)
    {
        if (outputs.contains(column)) {
            return Optional.of(column);
        }
        for (EquiJoinClause clause : criteria) {
            if (clause.getLeft().equals(column) && outputs.contains(clause.getRight())) {
                return Optional.of(clause.getRight());
            }
            if (clause.getRight().equals(column) && outputs.contains(clause.getLeft())) {
                return Optional.of(clause.getLeft());
            }
        }
        return Optional.empty();
    }

    private static Streams restrict(Streams streams, Collection<Symbol> columns)
    {
        return streams.translate(column -> columns.contains(column) ? Optional.of(column) : Optional.empty());
    }
}
