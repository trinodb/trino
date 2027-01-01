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
package io.trino.sql.planner.v2.normalization;

import io.trino.Session;
import io.trino.cost.TaskCountEstimator;
import io.trino.sql.planner.OptimizerConfig.DistinctAggregationsStrategy;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.AggregationNode.Aggregation;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.rewrite.DerivedAggregations;
import io.trino.sql.planner.rewrite.DerivedGroupingKeys;
import io.trino.sql.planner.rewrite.DirectSemiJoinRewrites;
import io.trino.sql.planner.rewrite.DistinctAggregations;
import io.trino.sql.planner.rewrite.DistinctStrategyChooser;
import io.trino.sql.planner.rewrite.MetadataQueries;
import io.trino.sql.planner.rewrite.MixedDistinctAggregations;
import io.trino.sql.planner.rewrite.SymbolUnaliasing;

import java.util.Optional;
import java.util.function.UnaryOperator;

import static io.trino.SystemSessionProperties.distinctAggregationsStrategy;
import static io.trino.sql.planner.OptimizerConfig.DistinctAggregationsStrategy.AUTOMATIC;
import static io.trino.sql.planner.OptimizerConfig.DistinctAggregationsStrategy.MARK_DISTINCT;
import static io.trino.sql.planner.OptimizerConfig.DistinctAggregationsStrategy.PRE_AGGREGATE;
import static io.trino.sql.planner.PlanCopier.copyWithNewIds;
import static io.trino.sql.planner.plan.AggregationNode.Step.SINGLE;
import static io.trino.sql.planner.v2.V2OptimizerSessionProperties.isRemoveDerivedGroupingKeys;
import static java.util.Objects.requireNonNull;

/**
 * Replaces an aggregation with aggregations that need less work, or that the engine has an operator for.
 */
final class AggregationLowering
{
    private final PlanSimplifier simplifier;
    private final TaskCountEstimator taskCountEstimator;
    private final NormalizationContext context;
    private final Session session;
    private final boolean directSemiJoins;
    private final boolean derivedGroupingKeys;

    /**
     * @param directSemiJoins whether a distinct aggregation can become a semi join that only V2 execution supports
     */
    AggregationLowering(PlanSimplifier simplifier, TaskCountEstimator taskCountEstimator, boolean directSemiJoins, NormalizationContext context)
    {
        this.simplifier = requireNonNull(simplifier, "simplifier is null");
        this.taskCountEstimator = requireNonNull(taskCountEstimator, "taskCountEstimator is null");
        this.context = requireNonNull(context, "context is null");
        this.session = context.session();
        this.directSemiJoins = directSemiJoins;
        this.derivedGroupingKeys = isRemoveDerivedGroupingKeys(session);
    }

    Optional<PlanNode> lower(AggregationNode aggregation)
    {
        if (aggregation.getStep() != SINGLE) {
            return Optional.empty();
        }
        return MetadataQueries.replaceTableScan(aggregation, context.metadata(), session, context.idAllocator(), context::tableProperties)
                .or(() -> lowerDistinct(aggregation))
                .or(() -> derivedGroupingKeys ? DerivedGroupingKeys.removeDerivedGroupingKeys(aggregation, UnaryOperator.identity(), context.idAllocator()) : Optional.empty())
                .or(() -> DerivedAggregations.deriveDecimalAverages(aggregation, context.metadata(), session, context.symbolAllocator(), context.idAllocator()))
                .or(() -> DerivedAggregations.deriveOffsetSums(aggregation, UnaryOperator.identity(), context.metadata(), session, context.symbolAllocator(), context.idAllocator()))
                .or(() -> DerivedAggregations.deriveStandardDeviations(aggregation, context.metadata(), session, context.idAllocator()))
                .or(() -> directSemiJoins ? DirectSemiJoinRewrites.distinctToSemiJoin(aggregation, UnaryOperator.identity()) : Optional.empty());
    }

    private Optional<PlanNode> lowerDistinct(AggregationNode aggregation)
    {
        if (aggregation.getAggregations().values().stream().noneMatch(Aggregation::isDistinct)) {
            return Optional.empty();
        }
        DistinctAggregationsStrategy strategy = chooseDistinctStrategy(aggregation);
        // With all distinct aggregations over one input, aggregating the distinct rows first, as for a lone distinct aggregation,
        // does the work of the marker or the copies of the input rows in an aggregation that can start before the exchange
        if ((strategy == MARK_DISTINCT || strategy == PRE_AGGREGATE) && distinctAggregationsStrategy(session) == AUTOMATIC) {
            Optional<PlanNode> distinctRowsFirst = MixedDistinctAggregations.aggregateDistinctRowsFirst(aggregation, context.plannerContext(), session, context.symbolAllocator(), context.idAllocator());
            if (distinctRowsFirst.isPresent()) {
                return distinctRowsFirst;
            }
        }
        return switch (strategy) {
            case SPLIT_TO_SUBQUERIES -> DistinctAggregations.splitToSubqueries(
                    aggregation,
                    context.metadata(),
                    session,
                    context.symbolAllocator(),
                    context.idAllocator(),
                    (plan, symbols) -> SymbolUnaliasing.reallocateSymbols(copyWithNewIds(plan, context.idAllocator()), symbols, context.symbolAllocator()));
            case PRE_AGGREGATE -> MixedDistinctAggregations.preAggregate(aggregation, context.plannerContext(), session, context.symbolAllocator(), context.idAllocator(), true)
                    // The rows that no aggregation uses are filtered out below the new aggregation
                    .map(preAggregated -> PredicatePlacement.placePredicates(simplifier.simplify(preAggregated), simplifier, context));
            case MARK_DISTINCT -> DistinctAggregations.markDistinct(aggregation, context.symbolAllocator(), context.idAllocator());
            case SINGLE_STEP, AUTOMATIC -> Optional.empty();
        };
    }

    private DistinctAggregationsStrategy chooseDistinctStrategy(AggregationNode aggregation)
    {
        return DistinctStrategyChooser.chooseStrategy(
                aggregation,
                UnaryOperator.identity(),
                context.metadata(),
                session,
                taskCountEstimator,
                context.statsProvider());
    }
}
