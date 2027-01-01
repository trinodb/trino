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

import io.trino.cost.PlanNodeStatsEstimate;
import io.trino.cost.StatsCalculator;
import io.trino.sql.planner.plan.PlanNode;

import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.sql.planner.v2.analysis.SecurityBarriers.isSecurityBarrier;
import static java.util.Objects.requireNonNull;

/**
 * Knows that a security barrier returns all its input rows. For other calculators it is a filter that they cannot estimate.
 */
public record SecurityBarrierStatsCalculator(StatsCalculator delegate)
        implements StatsCalculator
{
    public SecurityBarrierStatsCalculator
    {
        requireNonNull(delegate, "delegate is null");
    }

    @Override
    public PlanNodeStatsEstimate calculateStats(PlanNode node, Context context)
    {
        if (isSecurityBarrier(node)) {
            return context.statsProvider().getStats(getOnlyElement(node.getSources()));
        }
        return delegate.calculateStats(node, context);
    }
}
