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
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.v2.cascades.operator.LogicalLimit;
import io.trino.sql.planner.v2.cascades.property.OrderingSpec.Unordered;
import io.trino.sql.planner.v2.cascades.rule.CascadesRuleTester;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.function.Function;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.planner.v2.cascades.LogicalPlan.plan;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TestRuleApplier
{
    private static final Symbol SYMBOL = new Symbol(BIGINT, "symbol");

    @Test
    void testRuleThatMatchesTwoOperators()
    {
        CascadesRuleTester tester = new CascadesRuleTester();
        InputGroup limits = tester.input(limit(10), tester.input(limit(5), tester.input(SYMBOL)));

        tester.explore(new MergeLimits(), limits);

        assertThat(tester.operators(limits)).containsExactly(limit(5));
    }

    @Test
    void testRuleThatRemovesOperator()
    {
        CascadesRuleTester tester = new CascadesRuleTester();
        InputGroup input = tester.input(SYMBOL);
        InputGroup limit = tester.input(limit(10), input);

        tester.explore(limitRule(Match::input), limit);

        // the limit is now the same as its input
        assertThat(tester.operators(limit)).isEqualTo(tester.operators(input));
    }

    @Test
    void testRuleIsNotAppliedToItsResult()
    {
        CascadesRuleTester tester = new CascadesRuleTester();
        InputGroup limit = tester.input(limit(10), tester.input(SYMBOL));
        TransformationRule<LogicalLimit> rule = limitRule(match -> plan(limit(match.operator().count() + 1), match.input()));

        tester.explore(rule, limit);
        tester.explore(rule, limit);

        assertThat(tester.operators(limit)).containsExactly(limit(10), limit(11));
    }

    @Test
    void testRuleThatChangesOutput()
    {
        CascadesRuleTester tester = new CascadesRuleTester();
        InputGroup other = tester.input(new Symbol(BIGINT, "other"));
        InputGroup limit = tester.input(limit(10), tester.input(SYMBOL));

        assertThatThrownBy(() -> tester.explore(limitRule(match -> plan(match.operator(), other)), limit))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageStartingWith("alternative has different output symbols than its group");
    }

    /**
     * Replaces a limit on top of another one with the smaller of the two.
     */
    private static class MergeLimits
            implements TransformationRule<LogicalLimit>
    {
        @Override
        public Class<LogicalLimit> operatorType()
        {
            return LogicalLimit.class;
        }

        @Override
        public List<LogicalPlan> apply(Match<LogicalLimit> match, RuleContext context)
        {
            return context.matches(match.input(), LogicalLimit.class)
                    .map(input -> plan(limit(Math.min(match.operator().count(), input.operator().count())), input.input()))
                    .collect(toImmutableList());
        }
    }

    private static TransformationRule<LogicalLimit> limitRule(Function<Match<LogicalLimit>, LogicalPlan> transformation)
    {
        return new TransformationRule<>()
        {
            @Override
            public Class<LogicalLimit> operatorType()
            {
                return LogicalLimit.class;
            }

            @Override
            public List<LogicalPlan> apply(Match<LogicalLimit> match, RuleContext context)
            {
                return ImmutableList.of(transformation.apply(match));
            }
        };
    }

    private static LogicalLimit limit(long count)
    {
        return new LogicalLimit(count, false, new Unordered());
    }
}
