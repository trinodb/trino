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
package io.trino.sql.planner.v2.analysis;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Sets;
import io.trino.metadata.ResolvedFunction;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.IntegerType;
import io.trino.spi.type.SmallintType;
import io.trino.spi.type.TinyintType;
import io.trino.spi.type.Type;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.DeterminismEvaluator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolsExtractor;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.AggregationNode.Aggregation;
import io.trino.sql.planner.plan.ApplyNode;
import io.trino.sql.planner.plan.AssignUniqueId;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.CorrelatedJoinNode;
import io.trino.sql.planner.plan.DataOrganizationSpecification;
import io.trino.sql.planner.plan.EnforceSingleRowNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.GroupIdNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.JoinNode.EquiJoinClause;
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
import io.trino.sql.planner.plan.ValuesNode;
import io.trino.sql.planner.plan.WindowNode;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.metadata.GlobalFunctionCatalog.isBuiltinFunctionName;
import static io.trino.sql.planner.DeterminismEvaluator.isDeterministic;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static io.trino.sql.planner.plan.TopNRankingNode.RankingType.ROW_NUMBER;
import static io.trino.sql.planner.plan.WindowNode.Frame.DEFAULT_FRAME;
import static io.trino.sql.planner.v2.analysis.SecurityBarriers.isSecurityBarrier;
import static io.trino.sql.planner.v2.analysis.ValueIdentity.areEqualValuesIdentical;

/**
 * Knows which plans return the same rows every time they run.
 */
public final class RepeatablePlans
{
    private RepeatablePlans() {}

    /**
     * Returns a node because of which a plan can return other rows each time it runs, when only looking at some of its
     * columns. An aggregation of floating point numbers is one, because its result depends on the order of its input.
     */
    public static Optional<PlanNode> findUnrepeatable(PlanNode plan, Set<Symbol> columns)
    {
        // The ids differ each time, but nothing else does if they only tell rows apart
        Set<Symbol> uniqueIds = searchFrom(plan)
                .where(AssignUniqueId.class::isInstance)
                .findAll().stream()
                .map(node -> ((AssignUniqueId) node).getIdColumn())
                .collect(toImmutableSet());
        if (columns.stream().anyMatch(uniqueIds::contains)) {
            return Optional.of(plan);
        }
        return findUnrepeatable(plan, columns, uniqueIds);
    }

    private static Optional<PlanNode> findUnrepeatable(PlanNode node, Set<Symbol> columns, Set<Symbol> uniqueIds)
    {
        Optional<Set<Symbol>> required = findRequiredColumns(node, columns, uniqueIds);
        if (required.isEmpty()) {
            return Optional.of(node);
        }
        return node.getSources().stream()
                .map(source -> findUnrepeatable(source, Sets.intersection(ImmutableSet.copyOf(source.getOutputSymbols()), required.get()).immutableCopy(), uniqueIds))
                .flatMap(Optional::stream)
                .findFirst();
    }

    /**
     * Returns the columns of the sources that tell which values a node returns for some of its columns, or empty if
     * the values can differ for the same sources.
     */
    private static Optional<Set<Symbol>> findRequiredColumns(PlanNode node, Set<Symbol> columns, Set<Symbol> uniqueIds)
    {
        ImmutableSet.Builder<Symbol> required = ImmutableSet.<Symbol>builder()
                .addAll(columns);
        boolean repeatable = switch (node) {
            // The tables of internal catalogs show the state of the cluster. A table that the query changes must only be read once.
            case TableScanNode scan -> !scan.getTable().catalogHandle().getType().isInternal() && !scan.isUpdateTarget();
            case ValuesNode values -> values.getRows().stream().flatMap(List::stream).allMatch(DeterminismEvaluator::isDeterministic);
            case FilterNode filter when isSecurityBarrier(filter) -> true;
            case FilterNode filter -> addInputs(required, ImmutableList.of(filter.getPredicate()), uniqueIds);
            case ProjectNode project -> {
                Assignments assignments = project.getAssignments().filter(columns);
                required.addAll(assignments.expressions().stream()
                        .filter(Reference.class::isInstance)
                        .map(Symbol::from)
                        .iterator());
                yield addInputs(
                        required,
                        assignments.expressions().stream()
                                .filter(expression -> !(expression instanceof Reference))
                                .collect(toImmutableList()),
                        uniqueIds);
            }
            case JoinNode join -> {
                for (EquiJoinClause clause : join.getCriteria()) {
                    required.add(clause.getLeft(), clause.getRight());
                }
                yield addInputs(required, join.getFilter().stream().collect(toImmutableList()), uniqueIds);
            }
            case SemiJoinNode join -> {
                required.add(join.getSourceJoinSymbol(), join.getFilteringSourceJoinSymbol());
                yield true;
            }
            case CorrelatedJoinNode join -> {
                required.addAll(join.getCorrelation());
                yield addInputs(required, ImmutableList.of(join.getFilter()), uniqueIds);
            }
            case ApplyNode apply -> {
                required.addAll(apply.getCorrelation());
                apply.getSubqueryAssignments().values().forEach(expression -> required.addAll(expression.inputs()));
                yield true;
            }
            case AggregationNode aggregation -> {
                required.addAll(aggregation.getGroupingKeys());
                boolean repeatableAggregations = true;
                for (Map.Entry<Symbol, Aggregation> entry : aggregation.getAggregations().entrySet()) {
                    if (columns.contains(entry.getKey())) {
                        required.addAll(SymbolsExtractor.extractUnique(entry.getValue()));
                        repeatableAggregations &= isRepeatable(entry.getValue(), uniqueIds);
                    }
                }
                // The group has one of the values that are equal, and not always the same one
                yield repeatableAggregations && aggregation.getGroupingKeys().stream()
                        .filter(columns::contains)
                        .allMatch(key -> areEqualValuesIdentical(key.type()));
            }
            case GroupIdNode groupId -> {
                required.addAll(groupId.getGroupingColumns().values());
                yield true;
            }
            case WindowNode window -> {
                addColumns(required, window.getSpecification());
                boolean repeatableFunctions = true;
                for (Map.Entry<Symbol, WindowNode.Function> entry : window.getWindowFunctions().entrySet()) {
                    if (columns.contains(entry.getKey())) {
                        required.addAll(SymbolsExtractor.extractUnique(entry.getValue()));
                        Set<Symbol> otherColumns = Sets.difference(columns, window.getWindowFunctions().keySet());
                        repeatableFunctions &= isRepeatable(entry.getValue()) ||
                                (isRowNumber(entry.getValue()) && window.getWindowFunctions().size() == 1 && isDeterminedBy(otherColumns, window.getSpecification()));
                    }
                }
                yield repeatableFunctions;
            }
            case TopNRankingNode ranking -> {
                addColumns(required, ranking.getSpecification());
                // Any of the rows that are equal in the order can be the next one
                yield ranking.getRankingType() != ROW_NUMBER || isDeterminedBy(Sets.difference(columns, ImmutableSet.of(ranking.getRankingSymbol())), ranking.getSpecification());
            }
            case TopNNode topN -> {
                required.addAll(topN.getOrderingScheme().orderBy());
                yield isDeterminedBy(columns, new DataOrganizationSpecification(ImmutableList.of(), Optional.of(topN.getOrderingScheme())));
            }
            case RowNumberNode rowNumber -> {
                required.addAll(rowNumber.getPartitionBy());
                boolean allRows = rowNumber.getMaxRowCountPerPartition().isEmpty() && !columns.contains(rowNumber.getRowNumberSymbol());
                yield allRows || isDeterminedBy(
                        Sets.difference(columns, ImmutableSet.of(rowNumber.getRowNumberSymbol())),
                        new DataOrganizationSpecification(rowNumber.getPartitionBy(), Optional.empty()));
            }
            case MarkDistinctNode markDistinct -> {
                // Any of the rows that are equal in the distinct columns can be the one with the mark
                Set<Symbol> distinctColumns = ImmutableSet.copyOf(markDistinct.getDistinctSymbols());
                required.addAll(distinctColumns);
                yield !columns.contains(markDistinct.getMarkerSymbol()) || isDeterminedBy(
                        Sets.difference(columns, ImmutableSet.of(markDistinct.getMarkerSymbol())),
                        new DataOrganizationSpecification(markDistinct.getDistinctSymbols(), Optional.empty()));
            }
            case UnnestNode unnest -> {
                unnest.getMappings().forEach(mapping -> required.add(mapping.getInput()));
                yield true;
            }
            case UnionNode union -> {
                columns.forEach(column -> required.addAll(union.getSymbolMapping().get(column)));
                yield true;
            }
            case AssignUniqueId _, EnforceSingleRowNode _, SortNode _ -> true;
            default -> false;
        };
        if (!repeatable) {
            return Optional.empty();
        }
        // The subquery of these returns the columns that they compare
        if (node instanceof CorrelatedJoinNode || node instanceof ApplyNode) {
            required.addAll(node.getSources().getLast().getOutputSymbols());
        }
        return Optional.of(required.build());
    }

    private static boolean addInputs(ImmutableSet.Builder<Symbol> inputs, List<Expression> expressions, Set<Symbol> uniqueIds)
    {
        inputs.addAll(SymbolsExtractor.extractUnique(expressions));
        return expressions.stream().allMatch(expression -> isRepeatable(expression, uniqueIds));
    }

    private static void addColumns(ImmutableSet.Builder<Symbol> columns, DataOrganizationSpecification specification)
    {
        columns.addAll(specification.partitionBy());
        specification.orderingScheme().ifPresent(ordering -> columns.addAll(ordering.orderBy()));
    }

    /**
     * Returns whether rows with the same partition and position in the order have the same values in all columns.
     */
    private static boolean isDeterminedBy(Set<Symbol> columns, DataOrganizationSpecification specification)
    {
        ImmutableSet.Builder<Symbol> specified = ImmutableSet.builder();
        addColumns(specified, specification);
        return specified.build().containsAll(columns) && columns.stream().allMatch(column -> areEqualValuesIdentical(column.type()));
    }

    private static boolean isRowNumber(WindowNode.Function function)
    {
        return isBuiltinFunctionName(function.getResolvedFunction().name()) && function.getResolvedFunction().name().functionName().equals("row_number");
    }

    private static boolean isRepeatable(Expression expression, Set<Symbol> uniqueIds)
    {
        return isDeterministic(expression) && SymbolsExtractor.extractAll(expression).stream().noneMatch(uniqueIds::contains);
    }

    private static boolean isRepeatable(Aggregation aggregation, Set<Symbol> uniqueIds)
    {
        return aggregation.getArguments().stream().allMatch(argument -> isRepeatable(argument, uniqueIds)) &&
                isIndependentOfInputOrder(aggregation.getResolvedFunction());
    }

    private static boolean isRepeatable(WindowNode.Function function)
    {
        ResolvedFunction resolvedFunction = function.getResolvedFunction();
        // Rows with the same order are in the same frame
        return function.getFrame().equals(DEFAULT_FRAME) && isBuiltinFunctionName(resolvedFunction.name()) &&
                switch (resolvedFunction.name().functionName()) {
                    case "rank", "dense_rank" -> true;
                    default -> isIndependentOfInputOrder(resolvedFunction);
                };
    }

    private static boolean isIndependentOfInputOrder(ResolvedFunction function)
    {
        if (!isBuiltinFunctionName(function.name())) {
            return false;
        }
        List<Type> arguments = function.signature().getArgumentTypes();
        return switch (function.name().functionName()) {
            case "count", "count_if", "bool_and", "bool_or", "every" -> true;
            case "min", "max" -> arguments.size() == 1 && areEqualValuesIdentical(getOnlyElement(arguments));
            case "sum" -> isExactNumber(getOnlyElement(arguments));
            // The average of integers adds them up as floating point numbers
            case "avg" -> getOnlyElement(arguments) instanceof DecimalType;
            default -> false;
        };
    }

    private static boolean isExactNumber(Type type)
    {
        return switch (type) {
            case TinyintType _, SmallintType _, IntegerType _, BigintType _, DecimalType _ -> true;
            default -> false;
        };
    }
}
