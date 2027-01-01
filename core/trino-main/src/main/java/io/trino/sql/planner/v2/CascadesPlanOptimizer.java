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
import io.airlift.units.Duration;
import io.opentelemetry.api.trace.Span;
import io.trino.Session;
import io.trino.cost.StatsCalculator;
import io.trino.cost.TaskCountEstimator;
import io.trino.operator.index.IndexManager;
import io.trino.spi.TrinoException;
import io.trino.sql.PlannerContext;
import io.trino.sql.planner.NodePartitioningManager;
import io.trino.sql.planner.optimizations.IndexJoinOptimizer;
import io.trino.sql.planner.optimizations.PlanOptimizer;
import io.trino.sql.planner.plan.IndexJoinNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.TableFunctionNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.v2.cascades.CascadesRules;
import io.trino.sql.planner.v2.cascades.SearchStatistics;
import io.trino.sql.planner.v2.cascades.cost.CascadesSettings;
import io.trino.tracing.TrinoAttributes;

import java.util.List;
import java.util.function.BooleanSupplier;

import static io.trino.SystemSessionProperties.getQueryMaxMemoryPerNode;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.sql.planner.LogicalPlanner.optimizerSpan;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static io.trino.sql.planner.v2.V2OptimizerSessionProperties.getV2OptimizerTimeout;
import static io.trino.sql.planner.v2.analysis.SecurityBarriers.checkSecurityBarriers;
import static io.trino.sql.planner.v2.analysis.SecurityBarriers.containsSecurityBarrier;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.NANOSECONDS;

/**
 * Turns a logical plan into a plan that can be executed, using a {@link CascadesOptimizer} between the two {@link V2OptimizerStages}.
 * <p>
 * A query that the optimizer does not support is recognized before the search starts, and planned by
 * the default optimizers as if this one did not exist. An error during the search is a bug. It fails
 * the query instead of being hidden by a fallback.
 */
public class CascadesPlanOptimizer
        implements PlanOptimizer
{
    private final PlannerContext plannerContext;
    private final TaskCountEstimator taskCountEstimator;
    private final IndexManager indexManager;
    private final IndexJoinOptimizer indexJoinOptimizer;
    private final CascadesOptimizer optimizer;
    private final V2OptimizerStages stages;
    private final List<PlanOptimizer> defaultOptimizers;

    /**
     * @param rules the rules that the search applies
     * @param stages what happens before and after the search
     * @param defaultOptimizers plan the queries that are not supported, from the plan that the normalizer would have got
     */
    public CascadesPlanOptimizer(
            PlannerContext plannerContext,
            StatsCalculator statsCalculator,
            TaskCountEstimator taskCountEstimator,
            NodePartitioningManager nodePartitioningManager,
            IndexManager indexManager,
            CascadesRules rules,
            V2OptimizerStages stages,
            List<PlanOptimizer> defaultOptimizers)
    {
        this.plannerContext = requireNonNull(plannerContext, "plannerContext is null");
        this.taskCountEstimator = requireNonNull(taskCountEstimator, "taskCountEstimator is null");
        this.indexManager = requireNonNull(indexManager, "indexManager is null");
        this.indexJoinOptimizer = new IndexJoinOptimizer(plannerContext);
        this.optimizer = new CascadesOptimizer(plannerContext, statsCalculator, nodePartitioningManager, taskCountEstimator, rules);
        this.stages = requireNonNull(stages, "stages is null");
        this.defaultOptimizers = ImmutableList.copyOf(defaultOptimizers);
    }

    @Override
    public PlanNode optimize(PlanNode plan, Context context)
    {
        Session session = context.session();
        boolean mayUseIndexes = mayUseIndexes(plan);
        PlanNode normalizedPlan = stages.normalizer().optimize(plan, context);
        if (mayUseIndexes && canUseIndexJoin(normalizedPlan, context)) {
            return fallBack(plan, "Index join", context);
        }

        // The engine cannot run a join that returns the rows of only one side yet
        CascadesSettings settings = CascadesSettings.from(session, taskCountEstimator, getQueryMaxMemoryPerNode(session), false);
        CascadesPlan result = optimizer.optimize(
                normalizedPlan,
                settings,
                context,
                timeout(getV2OptimizerTimeout(session)));
        recordSearch(result.statistics(), context);
        PlanNode optimizedPlan = stages.finalizer().optimize(result.plan(), context);
        checkSecurityBarriers(plan, optimizedPlan, plannerContext.getMetadata(), session);
        return optimizedPlan;
    }

    /**
     * Returns whether a query reads from a connector that can look up rows in an index. Few connectors can, and the plan for
     * all others is not searched for joins that would use one.
     *
     * @param plan the plan before it is normalized. The normalizer adds no other catalogs.
     */
    private boolean mayUseIndexes(PlanNode plan)
    {
        return searchFrom(plan)
                .where(node -> switch (node) {
                    case TableScanNode scan -> indexManager.supportsIndexes(scan.getTable().catalogHandle());
                    // Can become the scan of a table
                    case TableFunctionNode function -> indexManager.supportsIndexes(function.getHandle().catalogHandle());
                    default -> false;
                })
                .matches();
    }

    /**
     * Returns whether the default optimizer would look up the rows of a join in an index of a connector. The search has no
     * operator for that, and reading the whole table instead could take much longer.
     * <p>
     * The plan must be normalized, because only then the joins have their keys and the filters are next to the scans. The
     * default optimizer starts again from the original plan, so for these queries the work of the normalizer is lost.
     * <p>
     * This looks at the joins in the order of the query. The default optimizer orders them first, so it can still end up
     * without an index join for a query that this leaves to it.
     */
    private boolean canUseIndexJoin(PlanNode normalizedPlan, Context context)
    {
        boolean hasJoinKeys = searchFrom(normalizedPlan)
                .where(node -> node instanceof JoinNode join && !join.getCriteria().isEmpty())
                .matches();
        return hasJoinKeys && searchFrom(indexJoinOptimizer.optimize(IndexJoinCandidates.prepare(normalizedPlan, context.idAllocator()), context))
                .whereIsInstanceOfAny(IndexJoinNode.class)
                .matches();
    }

    private PlanNode fallBack(PlanNode plan, String reason, Context context)
    {
        if (containsSecurityBarrier(plan)) {
            throw new TrinoException(NOT_SUPPORTED, "The V2 optimizer does not support this query, and the security barrier for row filters needs it: " + reason);
        }
        recordFallback(reason, context);
        PlanNode result = plan;
        for (PlanOptimizer defaultOptimizer : defaultOptimizers) {
            try (var _ = optimizerSpan(plannerContext.getTracer(), defaultOptimizer)) {
                result = defaultOptimizer.optimize(result, context);
            }
        }
        return result;
    }

    private static BooleanSupplier timeout(Duration timeout)
    {
        long start = System.nanoTime();
        long nanos = timeout.roundTo(NANOSECONDS);
        return () -> System.nanoTime() - start >= nanos;
    }

    private static void recordFallback(String reason, Context context)
    {
        context.planOptimizersStatsCollector().recordV2OptimizerFallback(reason);
        Span.current()
                .setAttribute(TrinoAttributes.OPTIMIZER_ENGINE, "default")
                .setAttribute(TrinoAttributes.OPTIMIZER_FALLBACK, reason);
    }

    private static void recordSearch(SearchStatistics statistics, Context context)
    {
        context.planOptimizersStatsCollector().recordV2OptimizerSearch(statistics);
        Span.current()
                .setAttribute(TrinoAttributes.OPTIMIZER_ENGINE, "v2")
                .setAttribute(TrinoAttributes.OPTIMIZER_GROUPS_CREATED, (long) statistics.groupsCreated())
                .setAttribute(TrinoAttributes.OPTIMIZER_EXPRESSIONS_CREATED, (long) statistics.expressionsCreated())
                .setAttribute(TrinoAttributes.OPTIMIZER_TASKS_EXECUTED, statistics.tasksExecuted())
                .setAttribute(TrinoAttributes.OPTIMIZER_PRUNED_BRANCHES, statistics.prunedBranches())
                .setAttribute(TrinoAttributes.OPTIMIZER_TIMED_OUT, statistics.timedOut());
    }
}
