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
package io.trino.cost;

import io.trino.cost.StatsCalculator.Context;
import io.trino.matching.Pattern;
import io.trino.sql.planner.plan.Patterns;
import io.trino.sql.planner.plan.WindowNode;

import java.util.Optional;

public class WindowStatsRule
        implements ComposableStatsCalculator.Rule<WindowNode>
{
    private static final Pattern<WindowNode> PATTERN = Patterns.window();

    @Override
    public Pattern<WindowNode> getPattern()
    {
        return PATTERN;
    }

    @Override
    public Optional<PlanNodeStatsEstimate> calculate(WindowNode node, Context context)
    {
        // a window function outputs one value per input row, and its values are left unknown
        return Optional.of(context.statsProvider().getStats(node.getSource()));
    }
}
