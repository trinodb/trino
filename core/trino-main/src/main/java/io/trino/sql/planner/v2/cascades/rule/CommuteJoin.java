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
import io.trino.sql.planner.v2.cascades.cost.CascadesSettings;
import io.trino.sql.planner.v2.cascades.operator.LogicalJoin;

import java.util.List;

import static io.trino.sql.planner.v2.cascades.LogicalPlan.plan;

/**
 * Swaps the inputs of a join, so that either of them can be the build side.
 */
final class CommuteJoin
        implements TransformationRule<LogicalJoin>
{
    @Override
    public Class<LogicalJoin> operatorType()
    {
        return LogicalJoin.class;
    }

    @Override
    public boolean isEnabled(CascadesSettings settings)
    {
        return !settings.keepJoinSides();
    }

    @Override
    public List<LogicalPlan> apply(Match<LogicalJoin> match, RuleContext context)
    {
        return ImmutableList.of(plan(match.operator().flip(), match.input(1), match.input(0)));
    }
}
