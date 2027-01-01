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

import static java.util.Objects.requireNonNull;

/**
 * One step of a {@link MemoExplorer}.
 * <p>
 * A task that needs the result of others puts itself back onto the stack, and then puts the others on top.
 */
sealed interface ExplorationTask
{
    /**
     * Applies all rules to a group and everything below it.
     */
    record ExploreGroup(int group)
            implements ExplorationTask {}

    /**
     * Applies all rules to a logical expression, after they have been applied to its inputs.
     */
    record ExploreExpression(int expression)
            implements ExplorationTask {}

    /**
     * Applies one rule to one logical expression, unless this has already been done.
     */
    record ApplyRule(int expression, IndexedRule rule)
            implements ExplorationTask
    {
        public ApplyRule
        {
            requireNonNull(rule, "rule is null");
        }
    }
}
