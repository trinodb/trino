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
package io.trino.sql.planner;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import io.trino.spi.connector.ColumnHandle;
import io.trino.sql.ir.Expression;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.AggregationNode.Aggregation;
import io.trino.sql.planner.plan.AggregationNode.InputLimit;
import io.trino.sql.planner.plan.EnforceSingleRowNode;
import io.trino.sql.planner.plan.ExchangeNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.GroupIdNode;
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
import io.trino.sql.planner.plan.ValuesNode;
import io.trino.sql.planner.plan.WindowNode;

import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.sql.planner.DeterminismEvaluator.isDeterministic;

/**
 * Compares plan nodes that may be copies of each other, typically from an inlined common table expression.
 */
public final class PlanNodeMatcher
{
    private PlanNodeMatcher() {}

    /**
     * Returns which symbols have the same values in two plans that compute the same rows, or empty if the plans are not known to do so.
     * Any plan that is the same as another one can also be copied with {@link PlanCopier}.
     */
    public static Optional<SymbolMapping> findSameSymbols(PlanNode left, PlanNode right)
    {
        SymbolMapping mapping = new SymbolMapping();
        if (!isSamePlan(left, right, mapping) || mapping.hasUnmappedSymbols()) {
            return Optional.empty();
        }
        return Optional.of(mapping);
    }

    private static boolean isSamePlan(PlanNode left, PlanNode right, SymbolMapping mapping)
    {
        List<PlanNode> leftSources = left.getSources();
        List<PlanNode> rightSources = right.getSources();
        if (left.getClass() != right.getClass() || leftSources.size() != rightSources.size()) {
            return false;
        }
        for (int i = 0; i < leftSources.size(); i++) {
            if (!isSamePlan(leftSources.get(i), rightSources.get(i), mapping)) {
                return false;
            }
        }
        return isSameOperation(left, right, mapping);
    }

    /**
     * Returns whether two nodes do the same to their sources, so that the results are equal if the sources are. A node that
     * may return another result when it runs again is not the same as any other.
     * <p>
     * Dynamic filters that a join produces are not compared.
     *
     * @param mapping the symbols of the sources. This adds those that the nodes define.
     */
    public static boolean isSameOperation(PlanNode left, PlanNode right, SymbolMapping mapping)
    {
        if (left.getClass() != right.getClass()) {
            return false;
        }
        return switch (left) {
            case TableScanNode node -> matchTableScan(node, (TableScanNode) right, mapping);
            case FilterNode node -> isDeterministic(node.getPredicate()) && mapping.mapper().map(node.getPredicate()).equals(((FilterNode) right).getPredicate());
            case ProjectNode node -> matchProject(node, (ProjectNode) right, mapping);
            case JoinNode node -> matchJoin(node, (JoinNode) right, mapping);
            case SemiJoinNode node -> matchSemiJoin(node, (SemiJoinNode) right, mapping);
            case AggregationNode node -> matchAggregation(node, (AggregationNode) right, mapping);
            case ExchangeNode node -> matchExchange(node, (ExchangeNode) right, mapping);
            case WindowNode node -> matchWindow(node, (WindowNode) right, mapping);
            case TopNRankingNode node -> matchTopNRanking(node, (TopNRankingNode) right, mapping);
            case RowNumberNode node -> matchRowNumber(node, (RowNumberNode) right, mapping);
            case TopNNode node -> node.getCount() == ((TopNNode) right).getCount() &&
                    node.getStep() == ((TopNNode) right).getStep() &&
                    mapping.mapper().map(node.getOrderingScheme()).equals(((TopNNode) right).getOrderingScheme());
            case LimitNode node -> matchLimit(node, (LimitNode) right, mapping);
            case SortNode node -> node.isPartial() == ((SortNode) right).isPartial() &&
                    mapping.mapper().map(node.getOrderingScheme()).equals(((SortNode) right).getOrderingScheme());
            case MarkDistinctNode node -> mapping.map(node.getDistinctSymbols()).equals(((MarkDistinctNode) right).getDistinctSymbols()) &&
                    mapping.bind(node.getMarkerSymbol(), ((MarkDistinctNode) right).getMarkerSymbol());
            case ValuesNode node -> matchValues(node, (ValuesNode) right, mapping);
            case EnforceSingleRowNode _ -> true;
            case UnionNode node -> matchUnion(node, (UnionNode) right, mapping);
            case GroupIdNode node -> matchGroupId(node, (GroupIdNode) right, mapping);
            default -> false;
        };
    }

    private static boolean matchTableScan(TableScanNode left, TableScanNode right, SymbolMapping mapping)
    {
        if (!left.getTable().equals(right.getTable()) ||
                !left.getEnforcedConstraint().equals(right.getEnforcedConstraint()) ||
                left.isUpdateTarget() != right.isUpdateTarget() ||
                !left.getUseConnectorNodePartitioning().equals(right.getUseConnectorNodePartitioning()) ||
                left.getOutputSymbols().size() != right.getOutputSymbols().size()) {
            return false;
        }
        Map<ColumnHandle, Symbol> rightColumns = new HashMap<>();
        for (Symbol symbol : right.getOutputSymbols()) {
            if (rightColumns.put(right.getAssignments().get(symbol), symbol) != null) {
                return false;
            }
        }
        for (Symbol symbol : left.getOutputSymbols()) {
            Symbol rightSymbol = rightColumns.get(left.getAssignments().get(symbol));
            if (rightSymbol == null || !mapping.bind(symbol, rightSymbol)) {
                return false;
            }
        }
        return true;
    }

    private static boolean matchProject(ProjectNode left, ProjectNode right, SymbolMapping mapping)
    {
        Map<Symbol, Expression> leftAssignments = left.getAssignments().assignments();
        Map<Symbol, Expression> rightAssignments = right.getAssignments().assignments();
        if (leftAssignments.size() != rightAssignments.size()) {
            return false;
        }
        Set<Symbol> matched = new HashSet<>();
        for (Map.Entry<Symbol, Expression> entry : leftAssignments.entrySet()) {
            if (!isDeterministic(entry.getValue())) {
                return false;
            }
            Expression expression = mapping.mapper().map(entry.getValue());
            Optional<Symbol> rightSymbol = rightAssignments.entrySet().stream()
                    .filter(rightEntry -> !matched.contains(rightEntry.getKey()) &&
                            rightEntry.getKey().type().equals(entry.getKey().type()) &&
                            rightEntry.getValue().equals(expression))
                    .map(Map.Entry::getKey)
                    .findFirst();
            if (rightSymbol.isEmpty() || !mapping.bind(entry.getKey(), rightSymbol.get())) {
                return false;
            }
            matched.add(rightSymbol.get());
        }
        return true;
    }

    private static boolean matchJoin(JoinNode left, JoinNode right, SymbolMapping mapping)
    {
        if (left.getType() != right.getType() ||
                !left.getDistributionType().equals(right.getDistributionType()) ||
                left.isMaySkipOutputDuplicates() != right.isMaySkipOutputDuplicates() ||
                !left.isSpillable().equals(right.isSpillable())) {
            return false;
        }
        List<JoinNode.EquiJoinClause> criteria = left.getCriteria().stream()
                .map(clause -> new JoinNode.EquiJoinClause(mapping.map(clause.getLeft()), mapping.map(clause.getRight())))
                .collect(toImmutableList());
        if (!criteria.equals(right.getCriteria())) {
            return false;
        }
        if (left.getFilter().isPresent() != right.getFilter().isPresent()) {
            return false;
        }
        if (left.getFilter().isPresent() &&
                (!isDeterministic(left.getFilter().get()) || !mapping.mapper().map(left.getFilter().get()).equals(right.getFilter().get()))) {
            return false;
        }
        return ImmutableSet.copyOf(mapping.map(left.getLeftOutputSymbols())).equals(ImmutableSet.copyOf(right.getLeftOutputSymbols())) &&
                ImmutableSet.copyOf(mapping.map(left.getRightOutputSymbols())).equals(ImmutableSet.copyOf(right.getRightOutputSymbols()));
    }

    private static boolean matchSemiJoin(SemiJoinNode left, SemiJoinNode right, SymbolMapping mapping)
    {
        return mapping.map(left.getSourceJoinSymbol()).equals(right.getSourceJoinSymbol()) &&
                mapping.map(left.getFilteringSourceJoinSymbol()).equals(right.getFilteringSourceJoinSymbol()) &&
                left.getDistributionType().equals(right.getDistributionType()) &&
                mapping.bind(left.getSemiJoinOutput(), right.getSemiJoinOutput());
    }

    private static boolean matchAggregation(AggregationNode left, AggregationNode right, SymbolMapping mapping)
    {
        if (left.getStep() != right.getStep() ||
                left.getGroupingSetCount() != right.getGroupingSetCount() ||
                !left.getGlobalGroupingSets().equals(right.getGlobalGroupingSets()) ||
                left.isInputReducingAggregation() != right.isInputReducingAggregation() ||
                !mapping.map(left.getGroupingKeys()).equals(right.getGroupingKeys()) ||
                !mapping.map(left.getPreGroupedSymbols()).equals(right.getPreGroupedSymbols()) ||
                !left.getGroupIdSymbol().map(mapping::map).equals(right.getGroupIdSymbol()) ||
                // the limit lets the aggregation return wrong results for the groups that its consumer drops
                !left.getInputLimit().map(limit -> new InputLimit(mapping.map(limit.key()), limit.sortOrder(), limit.count())).equals(right.getInputLimit()) ||
                left.getAggregations().size() != right.getAggregations().size()) {
            return false;
        }
        Set<Symbol> matched = new HashSet<>();
        for (Map.Entry<Symbol, Aggregation> entry : left.getAggregations().entrySet()) {
            Aggregation aggregation = mapping.mapper().map(entry.getValue());
            if (!aggregation.getResolvedFunction().deterministic() || !aggregation.getArguments().stream().allMatch(DeterminismEvaluator::isDeterministic)) {
                return false;
            }
            Optional<Symbol> rightSymbol = right.getAggregations().entrySet().stream()
                    .filter(rightEntry -> !matched.contains(rightEntry.getKey()) && rightEntry.getValue().equals(aggregation))
                    .map(Map.Entry::getKey)
                    .findFirst();
            if (rightSymbol.isEmpty() || !mapping.bind(entry.getKey(), rightSymbol.get())) {
                return false;
            }
            matched.add(rightSymbol.get());
        }
        return true;
    }

    private static boolean matchExchange(ExchangeNode left, ExchangeNode right, SymbolMapping mapping)
    {
        if (left.getScope() != right.getScope() || left.getType() != right.getType()) {
            return false;
        }
        for (int i = 0; i < left.getInputs().size(); i++) {
            if (!mapping.map(left.getInputs().get(i)).equals(right.getInputs().get(i))) {
                return false;
            }
        }
        if (!mapping.bind(left.getOutputSymbols(), right.getOutputSymbols())) {
            return false;
        }
        return left.getOrderingScheme().map(mapping.mapper()::map).equals(right.getOrderingScheme()) &&
                matchPartitioningSchemes(left.getPartitioningScheme(), right.getPartitioningScheme(), mapping);
    }

    static boolean matchPartitioningSchemes(PartitioningScheme left, PartitioningScheme right, SymbolMapping mapping)
    {
        return mapping.map(left.getOutputLayout()).equals(right.getOutputLayout()) &&
                left.getPartitioning().translate(mapping::map).equals(right.getPartitioning()) &&
                left.isReplicateNullsAndAny() == right.isReplicateNullsAndAny() &&
                left.getBucketCount().equals(right.getBucketCount()) &&
                left.getPartitionCount().equals(right.getPartitionCount()) &&
                left.getBucketToPartition().isPresent() == right.getBucketToPartition().isPresent() &&
                (left.getBucketToPartition().isEmpty() || Arrays.equals(left.getBucketToPartition().get(), right.getBucketToPartition().get()));
    }

    private static boolean matchWindow(WindowNode left, WindowNode right, SymbolMapping mapping)
    {
        if (left.getWindowFunctions().size() != right.getWindowFunctions().size() ||
                left.getPreSortedOrderPrefix() != right.getPreSortedOrderPrefix()) {
            return false;
        }
        List<Symbol> leftOutputs = ImmutableList.copyOf(left.getWindowFunctions().keySet());
        List<Symbol> rightOutputs = ImmutableList.copyOf(right.getWindowFunctions().keySet());
        if (!mapping.bind(leftOutputs, rightOutputs)) {
            return false;
        }
        WindowNode mapped = mapping.mapper().map(left, left.getSource());
        return mapped.getSpecification().equals(right.getSpecification()) &&
                mapped.getPrePartitionedInputs().equals(right.getPrePartitionedInputs()) &&
                mapped.getWindowFunctions().equals(right.getWindowFunctions()) &&
                left.getWindowFunctions().values().stream()
                        .allMatch(function -> function.getResolvedFunction().deterministic() &&
                                function.getArguments().stream().allMatch(DeterminismEvaluator::isDeterministic));
    }

    private static boolean matchTopNRanking(TopNRankingNode left, TopNRankingNode right, SymbolMapping mapping)
    {
        return left.getRankingType() == right.getRankingType() &&
                left.getMaxRankingPerPartition() == right.getMaxRankingPerPartition() &&
                left.isPartial() == right.isPartial() &&
                mapping.mapper().mapAndDistinct(left.getSpecification()).equals(right.getSpecification()) &&
                mapping.bind(left.getRankingSymbol(), right.getRankingSymbol());
    }

    private static boolean matchRowNumber(RowNumberNode left, RowNumberNode right, SymbolMapping mapping)
    {
        return left.isOrderSensitive() == right.isOrderSensitive() &&
                left.getMaxRowCountPerPartition().equals(right.getMaxRowCountPerPartition()) &&
                mapping.map(left.getPartitionBy()).equals(right.getPartitionBy()) &&
                mapping.bind(left.getRowNumberSymbol(), right.getRowNumberSymbol());
    }

    private static boolean matchLimit(LimitNode left, LimitNode right, SymbolMapping mapping)
    {
        return left.getCount() == right.getCount() &&
                left.isPartial() == right.isPartial() &&
                left.getTiesResolvingScheme().map(mapping.mapper()::map).equals(right.getTiesResolvingScheme()) &&
                mapping.map(left.getPreSortedInputs()).equals(right.getPreSortedInputs());
    }

    private static boolean matchValues(ValuesNode left, ValuesNode right, SymbolMapping mapping)
    {
        if (left.getRowCount() != right.getRowCount() || left.getRows().isPresent() != right.getRows().isPresent()) {
            return false;
        }
        if (left.getRows().isPresent()) {
            List<Expression> leftRows = left.getRows().get();
            if (!leftRows.stream().allMatch(DeterminismEvaluator::isDeterministic) ||
                    !leftRows.stream().map(mapping.mapper()::map).collect(toImmutableList()).equals(right.getRows().get())) {
                return false;
            }
        }
        return mapping.bind(left.getOutputSymbols(), right.getOutputSymbols());
    }

    private static boolean matchUnion(UnionNode left, UnionNode right, SymbolMapping mapping)
    {
        for (int i = 0; i < left.getSources().size(); i++) {
            if (!mapping.map(left.sourceOutputLayout(i)).equals(right.sourceOutputLayout(i))) {
                return false;
            }
        }
        return mapping.bind(left.getOutputSymbols(), right.getOutputSymbols());
    }

    private static boolean matchGroupId(GroupIdNode left, GroupIdNode right, SymbolMapping mapping)
    {
        if (left.getGroupingColumns().size() != right.getGroupingColumns().size() ||
                !mapping.map(left.getAggregationArguments()).equals(right.getAggregationArguments())) {
            return false;
        }
        Set<Symbol> matched = new HashSet<>();
        for (Map.Entry<Symbol, Symbol> entry : left.getGroupingColumns().entrySet()) {
            Symbol input = mapping.map(entry.getValue());
            Optional<Symbol> rightOutput = right.getGroupingColumns().entrySet().stream()
                    .filter(rightEntry -> !matched.contains(rightEntry.getKey()) && rightEntry.getValue().equals(input))
                    .map(Map.Entry::getKey)
                    .findFirst();
            if (rightOutput.isEmpty() || !mapping.bind(entry.getKey(), rightOutput.get())) {
                return false;
            }
            matched.add(rightOutput.get());
        }
        List<List<Symbol>> groupingSets = left.getGroupingSets().stream()
                .map(mapping::map)
                .collect(toImmutableList());
        return groupingSets.equals(right.getGroupingSets()) &&
                mapping.bind(left.getGroupIdSymbol(), right.getGroupIdSymbol());
    }
}
