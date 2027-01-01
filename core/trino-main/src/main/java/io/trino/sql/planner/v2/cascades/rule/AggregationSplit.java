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
package io.trino.sql.planner.v2.cascades.rule;

import io.trino.sql.PlannerContext;
import io.trino.sql.planner.AggregationSteps;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.v2.cascades.RuleContext;
import io.trino.sql.planner.v2.cascades.operator.LogicalAggregation;

import java.util.Optional;

import static io.trino.sql.planner.plan.AggregationNode.Step.FINAL;
import static io.trino.sql.planner.plan.AggregationNode.Step.PARTIAL;
import static java.util.Objects.requireNonNull;

/**
 * The two steps of an aggregation.
 */
record AggregationSplit(LogicalAggregation partialStep, LogicalAggregation finalStep)
{
    AggregationSplit
    {
        requireNonNull(partialStep, "partialStep is null");
        requireNonNull(finalStep, "finalStep is null");
    }

    /**
     * Splits an aggregation, or returns empty if one of its functions only works in a single step.
     */
    static Optional<AggregationSplit> split(LogicalAggregation aggregation, PlannerContext plannerContext, RuleContext context)
    {
        if (!AggregationNode.isDecomposable(aggregation.aggregations().values(), context.session(), plannerContext.getMetadata())) {
            return Optional.empty();
        }
        AggregationSteps steps = AggregationSteps.split(aggregation.aggregations(), plannerContext, context.session(), context.symbolAllocator())
                .withSharedStates();
        return Optional.of(new AggregationSplit(aggregation.withStep(PARTIAL, steps.partialStep()), aggregation.withStep(FINAL, steps.finalStep())));
    }
}
