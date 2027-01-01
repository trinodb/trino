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

import com.google.common.collect.ImmutableList;
import io.trino.sql.PlannerContext;
import io.trino.sql.planner.v2.cascades.LogicalPlan;
import io.trino.sql.planner.v2.cascades.Match;
import io.trino.sql.planner.v2.cascades.RuleContext;
import io.trino.sql.planner.v2.cascades.TransformationRule;
import io.trino.sql.planner.v2.cascades.operator.LogicalAggregation;

import java.util.List;

import static io.trino.sql.planner.plan.AggregationNode.Step.SINGLE;
import static io.trino.sql.planner.v2.cascades.LogicalPlan.plan;
import static io.trino.sql.planner.v2.cascades.rule.AggregationSplit.split;
import static java.util.Objects.requireNonNull;

/**
 * Splits an aggregation into a partial step, which reduces the rows before they are exchanged, and
 * a final step.
 * <p>
 * When some, but not all, of the grouping sets are empty, only a split aggregation can run on many
 * tasks. Every task then produces a partial result for the empty grouping sets, and one of them
 * combines these into the row that must be there even without any input.
 */
final class SplitAggregation
        implements TransformationRule<LogicalAggregation>
{
    private final PlannerContext plannerContext;

    SplitAggregation(PlannerContext plannerContext)
    {
        this.plannerContext = requireNonNull(plannerContext, "plannerContext is null");
    }

    @Override
    public Class<LogicalAggregation> operatorType()
    {
        return LogicalAggregation.class;
    }

    @Override
    public List<LogicalPlan> apply(Match<LogicalAggregation> match, RuleContext context)
    {
        LogicalAggregation aggregation = match.operator();
        boolean distributedOnlyWhenSplit = aggregation.hasGlobalGroupingSet() && !aggregation.isGlobal();
        if (aggregation.step() != SINGLE || !(context.settings().partialAggregation() || distributedOnlyWhenSplit)) {
            return ImmutableList.of();
        }

        return split(aggregation, plannerContext, context)
                .map(steps -> ImmutableList.<LogicalPlan>of(plan(steps.finalStep(), plan(steps.partialStep(), match.input()))))
                .orElse(ImmutableList.of());
    }
}
