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

import io.trino.sql.planner.v2.cascades.operator.LogicalAggregation;
import io.trino.sql.planner.v2.cascades.operator.LogicalOperator;

import java.util.List;

/**
 * Finds other logical plans that produce the same rows as an operator. For example, this is all it
 * takes to swap the inputs of a join:
 * <pre>{@code
 * public List<LogicalPlan> apply(Match<LogicalJoin> match, RuleContext context)
 * {
 *     return ImmutableList.of(plan(match.operator().flip(), match.input(1), match.input(0)));
 * }
 * }</pre>
 * Running out of time does not keep a rule from being applied to the operators that are already there, so
 * the number of alternatives must not grow with the size of the query. Looking for join orders is not up
 * to rules for this reason.
 */
public non-sealed interface TransformationRule<T extends LogicalOperator>
        extends CascadesRule<T>
{
    /**
     * Returns plans with the same rows and output symbols as the matched operator. The result is
     * empty if the rule does not apply. A plan for the rows of a partial step may return other partial results, as explained
     * at {@link LogicalAggregation}.
     * <p>
     * A plan can also be one of the inputs, when the operator turns out to do nothing. This merges two
     * groups of the memo, which is expensive in a large query, so a rule should rather not add such an
     * operator in the first place.
     * <p>
     * The rule is not applied to the plans it returns, so it should return all alternatives at once.
     * It is applied to any other operators below them.
     */
    List<LogicalPlan> apply(Match<T> match, RuleContext context);
}
