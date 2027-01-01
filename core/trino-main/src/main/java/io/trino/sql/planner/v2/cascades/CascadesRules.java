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

import io.trino.sql.planner.v2.cascades.operator.LogicalOperator;

import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static io.trino.sql.planner.v2.cascades.GroupExpression.MAX_RULES;
import static java.util.Objects.requireNonNull;
import static java.util.function.Function.identity;

/**
 * The rules that the search applies, in this order.
 */
public final class CascadesRules
{
    private final Map<Class<?>, List<IndexedRule>> rules;

    /**
     * @param index the position of the rule in the list, which is how an expression remembers
     *         that the rule has been applied to it
     */
    public record IndexedRule(int index, CascadesRule<?> rule)
    {
        public IndexedRule
        {
            requireNonNull(rule, "rule is null");
        }
    }

    /**
     * @param rules at most {@link GroupExpression#MAX_RULES}
     */
    public CascadesRules(List<CascadesRule<?>> rules)
    {
        checkArgument(rules.size() <= MAX_RULES, "%s rules are more than the limit of %s", rules.size(), MAX_RULES);
        List<IndexedRule> indexedRules = IntStream.range(0, rules.size())
                .mapToObj(index -> new IndexedRule(index, rules.get(index)))
                .collect(toImmutableList());
        this.rules = Stream.of(LogicalOperator.class.getPermittedSubclasses())
                .collect(toImmutableMap(identity(), operatorType -> indexedRules.stream()
                        .filter(rule -> rule.rule().operatorType().isAssignableFrom(operatorType))
                        .collect(toImmutableList())));
    }

    /**
     * Returns the rules for an operator.
     */
    List<IndexedRule> rulesFor(LogicalOperator operator)
    {
        return rules.get(operator.getClass());
    }
}
