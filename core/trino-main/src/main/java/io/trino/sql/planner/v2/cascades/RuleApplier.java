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

import io.trino.sql.planner.v2.cascades.CascadesRules.IndexedRule;
import io.trino.sql.planner.v2.cascades.LogicalPlan.Operation;
import io.trino.sql.planner.v2.cascades.operator.LogicalOperator;
import io.trino.sql.planner.v2.cascades.operator.PhysicalOperator;

import java.util.List;

import static java.util.Objects.requireNonNull;

/**
 * Applies rules to the expressions of the memo, and adds what they return. This does the bookkeeping
 * that a rule does not have to know about.
 */
public final class RuleApplier
{
    private final MemoBuilder memo;
    private final RuleContext context;

    public RuleApplier(MemoBuilder memo, RuleContext context)
    {
        this.memo = requireNonNull(memo, "memo is null");
        this.context = requireNonNull(context, "context is null");
    }

    /**
     * Applies a rule to an expression, unless this has already been done or the query does not use the rule.
     */
    public void apply(IndexedRule indexedRule, int expressionId)
    {
        GroupExpression expression = memo.memo().expression(expressionId);
        if (!indexedRule.rule().isEnabled(context.settings()) || !expression.markRuleApplied(indexedRule.index())) {
            return;
        }
        int group = memo.memo().groupOf(expressionId);
        switch (indexedRule.rule()) {
            case TransformationRule<?> rule -> apply(rule, expressionId).forEach(plan -> addAlternative(plan, group, indexedRule.index()));
            case ImplementationRule<?> rule -> apply(rule, expressionId).forEach(operator -> memo.addImplementation(operator, group, expression.inputGroups().toIntArray()));
        }
    }

    private <T extends LogicalOperator> List<LogicalPlan> apply(TransformationRule<T> rule, int expressionId)
    {
        return rule.apply(context.match(expressionId, rule.operatorType()), context);
    }

    private <T extends LogicalOperator> List<PhysicalOperator> apply(ImplementationRule<T> rule, int expressionId)
    {
        return rule.apply(context.match(expressionId, rule.operatorType()), context);
    }

    private void addAlternative(LogicalPlan plan, int group, int ruleIndex)
    {
        switch (plan) {
            case InputGroup input -> memo.memo().merge(group, input.id());
            // Applying the rule to its own result would at best find the original again, and at worst never end
            case Operation(LogicalOperator operator, List<LogicalPlan> inputs) -> memo.addAlternative(operator, group, context.groups(inputs))
                    .ifPresent(added -> memo.memo().expression(added).markRuleApplied(ruleIndex));
        }
    }
}
