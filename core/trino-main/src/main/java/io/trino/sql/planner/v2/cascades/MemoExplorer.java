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

import com.google.common.collect.ImmutableList;
import io.trino.sql.planner.v2.cascades.CascadesRules.IndexedRule;
import io.trino.sql.planner.v2.cascades.ExplorationTask.ApplyRule;
import io.trino.sql.planner.v2.cascades.ExplorationTask.ExploreExpression;
import io.trino.sql.planner.v2.cascades.ExplorationTask.ExploreGroup;
import io.trino.sql.planner.v2.cascades.cost.CascadesSettings;
import io.trino.sql.planner.v2.cascades.cost.CostModel;
import io.trino.sql.planner.v2.cascades.cost.DynamicFilterEstimator;
import io.trino.sql.planner.v2.cascades.operator.LogicalOperator;
import io.trino.sql.planner.v2.cascades.property.PropertyPool;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.OptionalInt;

import static java.util.Objects.requireNonNull;

/**
 * Fills the groups of a {@link CascadesMemo} with all alternatives, by applying the rules of a {@link CascadesRules}.
 * <p>
 * When time runs out, this no longer looks for alternatives of alternatives. It still finds a way to run every logical
 * expression that the memo has, so there is always a plan.
 */
public final class MemoExplorer
{
    private final CascadesMemo memo;
    private final CascadesRules rules;
    private final RuleApplier ruleApplier;
    private final SearchClock clock;
    private final GroupCosts costs;

    private final Deque<ExplorationTask> tasks = new ArrayDeque<>();
    // Set when time has run out
    private OptionalInt expressionsBeforeTimeout = OptionalInt.empty();

    public MemoExplorer(
            CascadesMemo memo,
            PropertyPool properties,
            CascadesSettings settings,
            CostModel costModel,
            DynamicFilterEstimator dynamicFilterEstimator,
            CascadesRules rules,
            RuleApplier ruleApplier,
            SearchClock clock)
    {
        this.memo = requireNonNull(memo, "memo is null");
        this.rules = requireNonNull(rules, "rules is null");
        this.ruleApplier = requireNonNull(ruleApplier, "ruleApplier is null");
        this.clock = requireNonNull(clock, "clock is null");
        // The bounds of a group come from its leaves, which have no inputs that could be partitioned
        this.costs = new GroupCosts(memo, properties, settings, costModel, dynamicFilterEstimator, ImmutableList.of());
    }

    /**
     * Adds all alternatives to a group and those below it.
     */
    public void explore(int groupId)
    {
        tasks.push(new ExploreGroup(groupId));
        while (!tasks.isEmpty()) {
            clock.countStep();
            if (clock.timedOut() && expressionsBeforeTimeout.isEmpty()) {
                expressionsBeforeTimeout = OptionalInt.of(memo.expressionCount());
            }
            switch (tasks.pop()) {
                case ExploreGroup(int group) -> exploreGroup(memo.group(group));
                case ExploreExpression(int expression) -> exploreExpression(expression);
                case ApplyRule(int expression, IndexedRule rule) -> applyRule(expression, rule);
            }
        }
    }

    private void exploreGroup(Group group)
    {
        if (group.isExplored()) {
            return;
        }
        // Rules can add expressions at any time, so this looks for the next one again after each of them
        for (int expression : group.logicalExpressions()) {
            if (!memo.expression(expression).isExplored()) {
                tasks.push(new ExploreGroup(group.id()));
                tasks.push(new ExploreExpression(expression));
                return;
            }
        }
        group.setExplored();
        costs.deriveBounds(group);
    }

    private void exploreExpression(int expressionId)
    {
        GroupExpression expression = memo.expression(expressionId);
        expression.setExplored();
        // The last task on the stack runs first
        for (IndexedRule rule : rules.rulesFor((LogicalOperator) expression.operator()).reversed()) {
            tasks.push(new ApplyRule(expressionId, rule));
        }
        for (int inputGroup : expression.inputGroups()) {
            if (!memo.group(inputGroup).isExplored()) {
                tasks.push(new ExploreGroup(inputGroup));
            }
        }
    }

    private void applyRule(int expressionId, IndexedRule indexedRule)
    {
        // An implementation rule still has to run, as nothing else gives the group of a new expression a plan
        if (expressionsBeforeTimeout.isPresent() && expressionId >= expressionsBeforeTimeout.orElseThrow() && indexedRule.rule() instanceof TransformationRule<?>) {
            return;
        }
        // The application of another rule can merge groups, and remove expressions that become redundant
        if (memo.containsExpression(expressionId)) {
            ruleApplier.apply(indexedRule, expressionId);
        }
    }
}
