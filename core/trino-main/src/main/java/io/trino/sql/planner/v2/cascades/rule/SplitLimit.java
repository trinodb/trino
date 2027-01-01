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
import io.trino.sql.planner.v2.cascades.LogicalPlan;
import io.trino.sql.planner.v2.cascades.Match;
import io.trino.sql.planner.v2.cascades.RuleContext;
import io.trino.sql.planner.v2.cascades.TransformationRule;
import io.trino.sql.planner.v2.cascades.operator.LogicalLimit;
import io.trino.sql.planner.v2.cascades.property.OrderingSpec.Sorted;

import java.util.List;

import static io.trino.sql.planner.v2.cascades.LogicalPlan.plan;

/**
 * Limits the rows of each task before the limit over all tasks, so that few rows are exchanged.
 */
final class SplitLimit
        implements TransformationRule<LogicalLimit>
{
    @Override
    public Class<LogicalLimit> operatorType()
    {
        return LogicalLimit.class;
    }

    @Override
    public List<LogicalPlan> apply(Match<LogicalLimit> match, RuleContext context)
    {
        LogicalLimit limit = match.operator();
        // The first rows of a sorted input are found by a merge, which stops reading once it has enough
        if (limit.partial() || limit.inputOrdering() instanceof Sorted) {
            return ImmutableList.of();
        }
        LogicalLimit partial = new LogicalLimit(limit.count(), true, limit.inputOrdering());
        return ImmutableList.of(plan(limit, plan(partial, match.input())));
    }
}
