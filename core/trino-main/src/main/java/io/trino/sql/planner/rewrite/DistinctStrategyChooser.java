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

import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Sets;
import io.trino.Session;
import io.trino.cost.PlanNodeStatsEstimate;
import io.trino.cost.StatsProvider;
import io.trino.cost.TaskCountEstimator;
import io.trino.metadata.Metadata;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.DeterminismEvaluator;
import io.trino.sql.planner.OptimizerConfig.DistinctAggregationsStrategy;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.GroupIdNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.UnionNode;

import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.function.UnaryOperator;

import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.SystemSessionProperties.distinctAggregationsStrategy;
import static io.trino.SystemSessionProperties.getTaskConcurrency;
import static io.trino.sql.planner.DeterminismEvaluator.isDeterministic;
import static io.trino.sql.planner.OptimizerConfig.DistinctAggregationsStrategy.AUTOMATIC;
import static io.trino.sql.planner.OptimizerConfig.DistinctAggregationsStrategy.MARK_DISTINCT;
import static io.trino.sql.planner.OptimizerConfig.DistinctAggregationsStrategy.PRE_AGGREGATE;
import static io.trino.sql.planner.OptimizerConfig.DistinctAggregationsStrategy.SINGLE_STEP;
import static io.trino.sql.planner.OptimizerConfig.DistinctAggregationsStrategy.SPLIT_TO_SUBQUERIES;
import static io.trino.sql.planner.optimizations.PartialAggregationUtil.isExchangeAbovePartialAggregationNearlyFree;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static java.lang.Double.NaN;
import static java.lang.Double.POSITIVE_INFINITY;
import static java.lang.Double.isNaN;
import static java.lang.Math.min;

/**
 * Controls which implementation of distinct aggregation should be used for particular {@link AggregationNode}
 */
public final class DistinctStrategyChooser
{
    private static final int MARK_DISTINCT_MAX_OUTPUT_ROW_COUNT_MULTIPLIER = 8;

    private static final int PRE_AGGREGATE_MAX_OUTPUT_ROW_COUNT_MULTIPLIER = MARK_DISTINCT_MAX_OUTPUT_ROW_COUNT_MULTIPLIER * 8;

    private static final double MAX_JOIN_GROUPING_KEYS_SIZE = 100 * 1024 * 1024; // 100 MB

    private DistinctStrategyChooser() {}

    public static DistinctAggregationsStrategy chooseStrategy(
            AggregationNode aggregationNode,
            UnaryOperator<PlanNode> resolver,
            Metadata metadata,
            Session session,
            TaskCountEstimator taskCountEstimator,
            StatsProvider statsProvider)
    {
        DistinctAggregationsStrategy distinctAggregationsStrategy = distinctAggregationsStrategy(session);

        if (distinctAggregationsStrategy != AUTOMATIC) {
            if (distinctAggregationsStrategy == MARK_DISTINCT && DistinctAggregations.canUseMarkDistinct(aggregationNode)) {
                return MARK_DISTINCT;
            }
            if (prefersPreAggregate(aggregationNode, distinctAggregationsStrategy)) {
                return PRE_AGGREGATE;
            }
            if (distinctAggregationsStrategy == SPLIT_TO_SUBQUERIES && DistinctAggregations.isAggregationCandidateForSplittingToSubqueries(aggregationNode) && isAggregationSourceSupportedForSubqueries(aggregationNode.getSource(), resolver, metadata, session)) {
                return SPLIT_TO_SUBQUERIES;
            }
            // in case strategy is chosen by the session property, but we cannot use it, lets fallback to single-step
            return SINGLE_STEP;
        }
        double numberOfDistinctValues = getMinDistinctValueCountEstimate(aggregationNode, resolver, statsProvider);
        int maxNumberOfConcurrentThreadsForAggregation = taskCountEstimator.estimateHashedTaskCount(session) * getTaskConcurrency(session);

        // use single_step if it can be parallelized
        // small numberOfDistinctValues reduces the distinct aggregation parallelism, also because the partitioning may be skewed.
        // this makes query to underutilize the cluster CPU but also to possibly concentrate memory on few nodes.
        // single_step alternatives should increase the parallelism at a cost of CPU.
        if (!aggregationNode.getGroupingKeys().isEmpty() && // global distinct aggregation is computed using a single thread. Strategies other than single_step will help parallelize the execution.
                !isNaN(numberOfDistinctValues) && // if the estimate is unknown, use alternatives to avoid query failure
                (numberOfDistinctValues > PRE_AGGREGATE_MAX_OUTPUT_ROW_COUNT_MULTIPLIER * maxNumberOfConcurrentThreadsForAggregation ||
                        (numberOfDistinctValues > MARK_DISTINCT_MAX_OUTPUT_ROW_COUNT_MULTIPLIER * maxNumberOfConcurrentThreadsForAggregation &&
                                // if the NDV and the number of grouping keys is small, pre-aggregate is faster than single_step at a cost of CPU
                                aggregationNode.getGroupingKeys().size() > 2))) {
            // even with big numberOfDistinctValues, a skewed grouping key makes a single thread process most of the single_step input.
            // mark-distinct spreads the skewed group, because it partitions the input by the distinct argument too.
            // with a single set of distinct arguments, it shuffles the input once, the same as single_step,
            // so its only additional shuffle is the one above the partial aggregation.
            // it also keeps the grouping key in memory once per distinct row instead of once per group,
            // the same as a lone distinct aggregation, which is rewritten to a group by on the grouping key and the distinct argument.
            if (DistinctAggregations.canUseMarkDistinct(aggregationNode) &&
                    MixedDistinctAggregations.distinctAggregationsUniqueArgumentCount(aggregationNode) == 1 &&
                    isFilteredAndProjectedTableScan(aggregationNode.getSource(), resolver) &&
                    isExchangeAbovePartialAggregationNearlyFree(aggregationNode, session, metadata, statsProvider, maxNumberOfConcurrentThreadsForAggregation)) {
                return MARK_DISTINCT;
            }
            return SINGLE_STEP;
        }

        if (DistinctAggregations.isAggregationCandidateForSplittingToSubqueries(aggregationNode) && shouldSplitAggregationToSubqueries(aggregationNode, resolver, metadata, session, statsProvider)) {
            // for simple distinct aggregations on top of table scan it makes sense to split the aggregation into multiple subqueries,
            // so each can become an aggregation over the distinct rows and use other single column optimizations
            return SPLIT_TO_SUBQUERIES;
        }

        if (prefersPreAggregate(aggregationNode, distinctAggregationsStrategy)) {
            return PRE_AGGREGATE;
        }
        else if (DistinctAggregations.canUseMarkDistinct(aggregationNode)) {
            return MARK_DISTINCT;
        }

        // if no strategy found, use single_step by default
        return SINGLE_STEP;
    }

    // Other sources may already be partitioned on the grouping key, so there is no skew left to avoid,
    // or, like a join, may later be pushed into the connector together with the aggregation, which mark-distinct would prevent.
    private static boolean isFilteredAndProjectedTableScan(PlanNode source, UnaryOperator<PlanNode> resolver)
    {
        return searchFrom(source, resolver)
                .whereIsInstanceOfAny(TableScanNode.class)
                .recurseOnlyWhen(node -> node instanceof FilterNode || node instanceof ProjectNode)
                .matches();
    }

    /**
     * Tests whether pre-aggregate is used for the aggregation, unless the automatic strategy finds that the aggregation can be parallelized
     * without it, or can be split to subqueries.
     */
    static boolean prefersPreAggregate(AggregationNode aggregationNode, DistinctAggregationsStrategy strategy)
    {
        return switch (strategy) {
            case PRE_AGGREGATE -> MixedDistinctAggregations.canUsePreAggregate(aggregationNode);
            // mark-distinct is better than pre-aggregate if the number of group-by keys is bigger than 2
            // because group-by keys are added to every grouping set and this makes partial aggregation behave badly
            // masks of non-distinct aggregations do not prevent mark-distinct, which keeps less state than a pre-aggregation by the distinct values
            case AUTOMATIC -> MixedDistinctAggregations.canUsePreAggregate(aggregationNode)
                    && (MixedDistinctAggregations.noMasks(aggregationNode) || MixedDistinctAggregations.hasMaskedDistinct(aggregationNode))
                    && aggregationNode.getGroupingKeys().size() <= 2;
            case SINGLE_STEP, MARK_DISTINCT, SPLIT_TO_SUBQUERIES -> false;
        };
    }

    private static double getMinDistinctValueCountEstimate(AggregationNode aggregationNode, UnaryOperator<PlanNode> resolver, StatsProvider statsProvider)
    {
        PlanNodeStatsEstimate sourceStats = statsProvider.getStats(aggregationNode.getSource());
        if (aggregationNode.getGroupingSetCount() == 1) {
            return getMaxDistinctValuesCount(aggregationNode.getGroupingKeys(), sourceStats);
        }

        Optional<GroupIdNode> groupIdNode = searchFrom(aggregationNode.getSource(), resolver)
                .whereIsInstanceOfAny(GroupIdNode.class)
                .recurseOnlyWhen(node -> node instanceof FilterNode || (node instanceof ProjectNode projectNode && projectNode.getAssignments().isIdentity()))
                .findFirst()
                .map(GroupIdNode.class::cast);
        if (groupIdNode.isEmpty()) {
            return NaN;
        }

        double minDistinctValuesCount = POSITIVE_INFINITY;
        for (List<Symbol> groupingSet : groupIdNode.get().getGroupingSets()) {
            double distinctValuesCount = getMaxDistinctValuesCount(groupingSet, sourceStats);
            if (isNaN(distinctValuesCount)) {
                return NaN;
            }
            minDistinctValuesCount = min(minDistinctValuesCount, distinctValuesCount);
        }
        return minDistinctValuesCount;
    }

    private static double getMaxDistinctValuesCount(List<Symbol> groupingKeys, PlanNodeStatsEstimate sourceStats)
    {
        // NDV stats for multiple grouping keys are unreliable, let's pick a conservative lower bound by taking maximum NDV for all grouping keys.
        // this assumes that grouping keys are 100% correlated.
        // in the case of a lower correlation, the NDV can only be higher.
        return groupingKeys
                .stream()
                .filter(symbol -> !isNaN(sourceStats.getSymbolStatistics(symbol).getDistinctValuesCount()))
                .map(symbol -> sourceStats.getSymbolStatistics(symbol).getDistinctValuesCount())
                .max(Double::compareTo).orElse(NaN);
    }

    // Since, to avoid degradation caused by multiple table scans, we want to split to sub-queries only if we are confident
    // it brings big benefits, we are fairly conservative in the decision below.
    private static boolean shouldSplitAggregationToSubqueries(
            AggregationNode aggregationNode,
            UnaryOperator<PlanNode> resolver,
            Metadata metadata,
            Session session,
            StatsProvider statsProvider)
    {
        if (!isAggregationSourceSupportedForSubqueries(aggregationNode.getSource(), resolver, metadata, session)) {
            // only table scan, union, deterministic filter and project are supported
            return false;
        }

        if (searchFrom(aggregationNode.getSource(), resolver).whereIsInstanceOfAny(UnionNode.class).matches()) {
            // supporting union with auto decision is complex
            return false;
        }

        // skip if the source has a filter with low selectivity, as the scan and filter can
        // be the main bottleneck in this case, and we want to avoid duplicating this effort.
        if (searchFrom(aggregationNode.getSource(), resolver)
                .where(node -> node instanceof FilterNode filterNode && isSelective(filterNode, statsProvider))
                .matches()) {
            return false;
        }

        if (isAdditionalReadOverheadTooExpensive(aggregationNode, resolver, statsProvider)) {
            return false;
        }

        if (aggregationNode.hasSingleGlobalAggregation()) {
            return true;
        }

        PlanNodeStatsEstimate stats = statsProvider.getStats(aggregationNode);
        double groupingKeysSizeInBytes = stats.getOutputSizeInBytes(aggregationNode.getGroupingKeys());

        // estimated group by result size is big so that both calculating aggregation multiple times and join would be inefficient
        return !(isNaN(groupingKeysSizeInBytes) || groupingKeysSizeInBytes > MAX_JOIN_GROUPING_KEYS_SIZE);
    }

    private static boolean isAdditionalReadOverheadTooExpensive(AggregationNode aggregationNode, UnaryOperator<PlanNode> resolver, StatsProvider statsProvider)
    {
        Set<Symbol> distinctInputs = aggregationNode.getAggregations()
                .values().stream()
                .filter(AggregationNode.Aggregation::isDistinct)
                .flatMap(aggregation -> aggregation.getArguments().stream())
                .filter(Reference.class::isInstance)
                .map(Symbol::from)
                .collect(toImmutableSet());

        TableScanNode tableScanNode = (TableScanNode) searchFrom(aggregationNode.getSource(), resolver).whereIsInstanceOfAny(TableScanNode.class).findOnlyElement();
        Set<Symbol> additionalColumns = Sets.difference(ImmutableSet.copyOf(tableScanNode.getOutputSymbols()), distinctInputs);

        // Group by columns need to read N times, where N is number of sub-queries.
        // Distinct columns are read once.
        double singleTableScanDataSize = statsProvider.getStats(tableScanNode).getOutputSizeInBytes(tableScanNode.getOutputSymbols());
        double additionalColumnsDataSize = statsProvider.getStats(tableScanNode).getOutputSizeInBytes(additionalColumns);
        long subqueryCount = MixedDistinctAggregations.distinctAggregationsUniqueArgumentCount(aggregationNode);
        double distinctInputDataSize = singleTableScanDataSize - additionalColumnsDataSize;
        double subqueriesTotalDataSize = additionalColumnsDataSize * subqueryCount + distinctInputDataSize;

        return isNaN(subqueriesTotalDataSize) ||
                isNaN(singleTableScanDataSize) ||
                // we would read more than 50% more data
                subqueriesTotalDataSize / singleTableScanDataSize > 1.5;
    }

    private static boolean isSelective(FilterNode filterNode, StatsProvider statsProvider)
    {
        double filterOutputRowCount = statsProvider.getStats(filterNode).getOutputRowCount();
        double filterSourceRowCount = statsProvider.getStats(filterNode.getSource()).getOutputRowCount();
        return filterOutputRowCount / filterSourceRowCount < 0.5;
    }

    // Only table scan, union, deterministic filter and project are supported.
    // The function that copies the plan for DistinctAggregations.splitToSubqueries must support all supported nodes here.
    // Additionally, we should split the table scan only if reading single columns is efficient in the given connector.
    private static boolean isAggregationSourceSupportedForSubqueries(PlanNode source, UnaryOperator<PlanNode> resolver, Metadata metadata, Session session)
    {
        if (searchFrom(source, resolver)
                .where(node -> !(node instanceof TableScanNode
                        || (node instanceof FilterNode filterNode && isDeterministic(filterNode.getPredicate()))
                        || (node instanceof ProjectNode projectNode && projectNode.getAssignments().expressions().stream().allMatch(DeterminismEvaluator::isDeterministic))
                        || node instanceof UnionNode))
                .findFirst()
                .isPresent()) {
            return false;
        }

        List<PlanNode> tableScans = searchFrom(source, resolver)
                .whereIsInstanceOfAny(TableScanNode.class)
                .findAll();

        if (tableScans.isEmpty()) {
            // at least one table scan is expected
            return false;
        }

        return tableScans.stream()
                .allMatch(tableScanNode -> metadata.allowSplittingReadIntoMultipleSubQueries(session, ((TableScanNode) tableScanNode).getTable()));
    }
}
