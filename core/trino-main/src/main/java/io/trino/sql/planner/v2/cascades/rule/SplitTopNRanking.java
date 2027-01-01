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
import io.trino.sql.planner.v2.cascades.operator.LogicalTopNRanking;

import java.util.List;

import static io.trino.sql.planner.v2.cascades.LogicalPlan.plan;

/**
 * Adds a partial ranking, which drops rows on each task before they are exchanged.
 */
final class SplitTopNRanking
        implements TransformationRule<LogicalTopNRanking>
{
    @Override
    public Class<LogicalTopNRanking> operatorType()
    {
        return LogicalTopNRanking.class;
    }

    @Override
    public List<LogicalPlan> apply(Match<LogicalTopNRanking> match, RuleContext context)
    {
        LogicalTopNRanking ranking = match.operator();
        if (ranking.partial()) {
            return ImmutableList.of();
        }
        return ImmutableList.of(plan(ranking, plan(ranking.partialStep(), match.input())));
    }
}
