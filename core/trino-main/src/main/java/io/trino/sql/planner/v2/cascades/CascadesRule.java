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

import io.trino.sql.planner.v2.cascades.cost.CascadesSettings;
import io.trino.sql.planner.v2.cascades.operator.LogicalAggregation;
import io.trino.sql.planner.v2.cascades.operator.LogicalOperator;

/**
 * Adds alternatives to the search.
 * <p>
 * Unlike an {@link io.trino.sql.planner.iterative.Rule}, a rule here never replaces anything, and does
 * not need to know whether its result is better. The search compares the costs. The exception is a plan that returns more
 * partial results of an aggregation than another one, see {@link LogicalAggregation}.
 * <p>
 * A rule describes what it found by returning it. It does not change the memo, other than by
 * {@link RuleContext#outputRowCount estimating} a plan that it is about to return, nor does it have to
 * check whether an alternative is already known. To add a rule, implement {@link TransformationRule}
 * or {@link ImplementationRule}, and add it to a {@code DefaultCascadesRules}. A rule must be
 * stateless, as all queries share it.
 */
public sealed interface CascadesRule<T extends LogicalOperator>
        permits TransformationRule, ImplementationRule
{
    /**
     * Returns the operators that the rule is applied to.
     */
    Class<T> operatorType();

    /**
     * Returns whether a query with the given settings can use the rule. The rule is not applied to any operator of a query
     * for which it is not enabled.
     */
    default boolean isEnabled(CascadesSettings settings)
    {
        return true;
    }
}
