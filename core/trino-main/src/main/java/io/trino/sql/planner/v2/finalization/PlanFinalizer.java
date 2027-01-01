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

import io.airlift.units.DataSize;
import io.trino.Session;
import io.trino.cost.CachingStatsProvider;
import io.trino.cost.StatsCalculator;
import io.trino.cost.StatsProvider;
import io.trino.cost.TaskCountEstimator;
import io.trino.sql.PlannerContext;
import io.trino.sql.planner.GroupIdInputPartitioning;
import io.trino.sql.planner.optimizations.PlanOptimizer;
import io.trino.sql.planner.plan.PlanNode;

import java.util.function.Predicate;

import static io.trino.SystemSessionProperties.isEnableDynamicFiltering;
import static io.trino.SystemSessionProperties.isOptimizeDuplicateInsensitiveJoins;
import static io.trino.sql.planner.rewrite.SymbolUnaliasing.unaliasSymbols;
import static io.trino.sql.planner.v2.V2OptimizerSessionProperties.isLimitAggregationInput;
import static io.trino.sql.planner.v2.finalization.DuplicateInsensitiveJoins.skipDuplicates;
import static io.trino.sql.planner.v2.finalization.NeighborCleanup.cleanUp;
import static io.trino.sql.planner.v2.finalization.PartitionCount.limitPartitionCount;
import static io.trino.sql.planner.v2.normalization.ColumnPruner.pruneColumns;
import static java.util.Objects.requireNonNull;

/**
 * Turns the plan that the search has chosen into one that can run. It adds what does not depend on cost: dynamic filters,
 * local exchanges, the number of partitions of the remote exchanges, and columns for the conditions of joins. It also lets
 * operators do less work if the plan above them does not need all of it.
 */
public final class PlanFinalizer
        implements PlanOptimizer
{
    private final PlannerContext plannerContext;
    private final StatsCalculator statsCalculator;
    private final TaskCountEstimator taskCountEstimator;
    private final GroupIdInputPartitioning groupIdInputPartitioning;
    private final Predicate<Session> isV2Execution;

    /**
     * @param maxPartialAggregationMemory the memory that a partial aggregation can use before it returns its groups
     * @param isV2Execution whether the V2 engine runs the query, which can skip input rows of an aggregation
     */
    public PlanFinalizer(
            PlannerContext plannerContext,
            StatsCalculator statsCalculator,
            TaskCountEstimator taskCountEstimator,
            DataSize maxPartialAggregationMemory,
            Predicate<Session> isV2Execution)
    {
        this.plannerContext = requireNonNull(plannerContext, "plannerContext is null");
        this.statsCalculator = requireNonNull(statsCalculator, "statsCalculator is null");
        this.taskCountEstimator = requireNonNull(taskCountEstimator, "taskCountEstimator is null");
        this.groupIdInputPartitioning = new GroupIdInputPartitioning(taskCountEstimator, maxPartialAggregationMemory);
        this.isV2Execution = requireNonNull(isV2Execution, "isV2Execution is null");
    }

    @Override
    public PlanNode optimize(PlanNode plan, Context context)
    {
        Session session = context.session();
        StatsProvider statistics = new CachingStatsProvider(statsCalculator, session, context.tableStatsProvider(), context.runtimeInfoProvider());

        PlanNode result = limitPartitionCount(plan, session, statistics, context.runtimeInfoProvider(), taskCountEstimator);
        GroupingSetSplitting groupingSets = new GroupingSetSplitting(plannerContext, session, context.symbolAllocator(), context.idAllocator(), statistics, groupIdInputPartitioning);
        result = groupingSets.split(result);
        // Equal columns have different names after the search, for example if it turned an outer join into an inner join
        result = unaliasSymbols(result);
        if (isOptimizeDuplicateInsensitiveJoins(session)) {
            result = skipDuplicates(result);
        }
        result = pruneColumns(result, plannerContext.getMetadata(), session, context.idAllocator());
        result = cleanUp(result);
        result = new JoinConditions(plannerContext, session, context.symbolAllocator(), context.idAllocator()).projectOperands(result);
        if (isEnableDynamicFiltering(session)) {
            // An inner join can filter more tables than an outer join
            result = new OuterJoinReduction(plannerContext, session, context.idAllocator()).reduce(result);
            result = new DynamicFilterWiring(plannerContext, session, context.idAllocator()).wire(result);
        }
        result = new LocalExchangePlacement(plannerContext, session, context.symbolAllocator(), context.idAllocator(), statistics, groupIdInputPartitioning, groupingSets.aggregationsWithFewGroups()).place(result);
        // Must see the final steps of the aggregations, and which of them are streaming
        if (isLimitAggregationInput(session) && isV2Execution.test(session)) {
            result = new InputLimitPlacement(plannerContext.getTypeOperators()).place(result);
        }
        return result;
    }
}
