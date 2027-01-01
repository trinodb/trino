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
package io.trino.sql.planner.v2;

import com.google.common.collect.ImmutableList;
import com.google.inject.Inject;
import io.trino.Session;
import io.trino.cost.ScalarStatsCalculator;
import io.trino.cost.StatsCalculator;
import io.trino.cost.TaskCountEstimator;
import io.trino.execution.TaskManagerConfig;
import io.trino.operator.index.IndexManager;
import io.trino.split.PageSourceManager;
import io.trino.split.SplitManager;
import io.trino.sql.PlannerContext;
import io.trino.sql.planner.NodePartitioningManager;
import io.trino.sql.planner.OptimizerTuning;
import io.trino.sql.planner.optimizations.BeginTableWrite;
import io.trino.sql.planner.optimizations.PlanOptimizer;
import io.trino.sql.planner.v2.analysis.SecurityBarrierStatsCalculator;
import io.trino.sql.planner.v2.cascades.CascadesRules;
import io.trino.sql.planner.v2.cascades.rule.DefaultCascadesRules;
import io.trino.sql.planner.v2.finalization.PlanFinalizer;
import io.trino.sql.planner.v2.normalization.PlanNormalizer;

import java.util.List;
import java.util.function.Predicate;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static java.util.Objects.requireNonNull;

/**
 * Creates the V2 optimizer that searches for the cheapest plan with a {@link CascadesPlanOptimizer}.
 */
public class CascadesOptimizerFactory
        implements V2OptimizerFactory
{
    // The engine cannot run a join that returns the rows of only one side yet, so a subquery becomes a SemiJoinNode
    private static final Predicate<Session> DIRECT_SEMI_JOINS = _ -> false;
    // What only the V2 engine can run is not in the plan, so that any engine can run it
    private static final Predicate<Session> V2_EXECUTION = _ -> false;

    private final PlannerContext plannerContext;
    private final TaskManagerConfig taskManagerConfig;
    private final SplitManager splitManager;
    private final PageSourceManager pageSourceManager;
    private final StatsCalculator statsCalculator;
    private final ScalarStatsCalculator scalarStatsCalculator;
    private final TaskCountEstimator taskCountEstimator;
    private final NodePartitioningManager nodePartitioningManager;
    private final IndexManager indexManager;

    @Inject
    public CascadesOptimizerFactory(
            PlannerContext plannerContext,
            TaskManagerConfig taskManagerConfig,
            SplitManager splitManager,
            PageSourceManager pageSourceManager,
            StatsCalculator statsCalculator,
            ScalarStatsCalculator scalarStatsCalculator,
            TaskCountEstimator taskCountEstimator,
            NodePartitioningManager nodePartitioningManager,
            IndexManager indexManager)
    {
        this.plannerContext = requireNonNull(plannerContext, "plannerContext is null");
        this.taskManagerConfig = requireNonNull(taskManagerConfig, "taskManagerConfig is null");
        this.splitManager = requireNonNull(splitManager, "splitManager is null");
        this.pageSourceManager = requireNonNull(pageSourceManager, "pageSourceManager is null");
        this.statsCalculator = new SecurityBarrierStatsCalculator(statsCalculator);
        this.scalarStatsCalculator = requireNonNull(scalarStatsCalculator, "scalarStatsCalculator is null");
        this.taskCountEstimator = requireNonNull(taskCountEstimator, "taskCountEstimator is null");
        this.nodePartitioningManager = requireNonNull(nodePartitioningManager, "nodePartitioningManager is null");
        this.indexManager = requireNonNull(indexManager, "indexManager is null");
    }

    @Override
    public List<PlanOptimizer> createOptimizers(List<PlanOptimizer> defaultOptimizers)
    {
        PlanOptimizer normalizer = new PlanNormalizer(
                plannerContext,
                statsCalculator,
                scalarStatsCalculator,
                taskCountEstimator,
                nodePartitioningManager,
                splitManager,
                pageSourceManager,
                DIRECT_SEMI_JOINS,
                V2_EXECUTION,
                OptimizerTuning.DEFAULT.topNMinDeferredSizePerRow());
        PlanOptimizer finalizer = new PlanFinalizer(plannerContext, statsCalculator, taskCountEstimator, taskManagerConfig.getMaxPartialAggregationMemoryUsage(), V2_EXECUTION);
        PlanOptimizer cascades = new CascadesPlanOptimizer(
                plannerContext,
                statsCalculator,
                taskCountEstimator,
                nodePartitioningManager,
                indexManager,
                new CascadesRules(DefaultCascadesRules.defaultRules(plannerContext)),
                new V2OptimizerStages(normalizer, finalizer),
                defaultOptimizers.stream()
                        .filter(optimizer -> !(optimizer instanceof BeginTableWrite))
                        .collect(toImmutableList()));
        // EXPLAIN looks for the optimizer that begins a write and skips it, so it cannot be a part of another one
        return ImmutableList.<PlanOptimizer>builder()
                .add(cascades)
                .addAll(defaultOptimizers.stream()
                        .filter(BeginTableWrite.class::isInstance)
                        .iterator())
                .build();
    }
}
