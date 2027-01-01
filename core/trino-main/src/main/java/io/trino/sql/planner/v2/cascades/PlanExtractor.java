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
package io.trino.sql.planner.v2.cascades;

import com.google.common.collect.Lists;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.v2.cascades.property.InputGoals;
import io.trino.sql.planner.v2.cascades.property.OptimizationGoal;

import java.util.List;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static java.util.Objects.requireNonNull;

/**
 * Builds the plan that a search has found.
 */
public final class PlanExtractor
{
    private final CascadesMemo memo;
    private final PlanNodeTranslator translator;

    public PlanExtractor(CascadesMemo memo, PlanNodeTranslator translator)
    {
        this.memo = requireNonNull(memo, "memo is null");
        this.translator = requireNonNull(translator, "translator is null");
    }

    public PlanNode extract(int group, OptimizationGoal goal)
    {
        Winner winner = memo.group(group).winners().winner(goal)
                .orElseThrow(() -> new IllegalArgumentException("No plan for group %s with goal %s".formatted(group, goal)));
        List<PlanNode> inputs = winner.inputs().stream()
                .map(input -> extract(input.group(), input.goal()))
                .collect(toImmutableList());
        return translator.toPlanNode(winner.operator(), new InputGoals(Lists.transform(winner.inputs(), Winner.Input::goal)), memo.group(group).properties(), inputs);
    }
}
