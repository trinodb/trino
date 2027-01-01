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
import io.trino.Session;
import io.trino.sql.planner.SymbolAllocator;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.v2.cascades.LogicalPlan.Operation;
import io.trino.sql.planner.v2.cascades.cost.CascadesSettings;
import io.trino.sql.planner.v2.cascades.operator.LogicalOperator;
import io.trino.sql.planner.v2.cascades.operator.LogicalProject;
import io.trino.sql.planner.v2.cascades.property.SymbolTable;

import java.util.List;
import java.util.stream.Stream;

import static java.util.Objects.requireNonNull;

/**
 * What a rule can use besides the operator it is applied to.
 */
public final class RuleContext
{
    private final MemoBuilder memoBuilder;
    private final CascadesMemo memo;
    private final CascadesSettings settings;
    private final Session session;
    private final SymbolAllocator symbolAllocator;

    /**
     * An operator that produces an input of a rule.
     *
     * @param assignments what is computed above the operator. A symbol that is not in there comes from the operator.
     */
    public record MatchBelowProjection<T extends LogicalOperator>(Assignments assignments, Match<T> match)
    {
        public MatchBelowProjection
        {
            requireNonNull(assignments, "assignments is null");
            requireNonNull(match, "match is null");
        }
    }

    public RuleContext(MemoBuilder memoBuilder, CascadesSettings settings, Session session, SymbolAllocator symbolAllocator)
    {
        this.memoBuilder = requireNonNull(memoBuilder, "memoBuilder is null");
        this.memo = memoBuilder.memo();
        this.settings = requireNonNull(settings, "settings is null");
        this.session = requireNonNull(session, "session is null");
        this.symbolAllocator = requireNonNull(symbolAllocator, "symbolAllocator is null");
    }

    /**
     * Returns every known way to compute an input that ends with an operator of the given type. This is
     * how a rule matches more than one operator.
     * <p>
     * All rules have already been applied to the input, unless the search ran out of time. An alternative
     * that only turns up when a rule proves two groups to be the same can also be missing.
     */
    public <T extends LogicalOperator> Stream<Match<T>> matches(InputGroup input, Class<T> operatorType)
    {
        return memo.group(input.id()).logicalExpressions().intStream()
                .filter(expression -> operatorType.isInstance(memo.expression(expression).operator()))
                .mapToObj(expression -> match(expression, operatorType));
    }

    /**
     * Returns every known way to compute an input that ends with an operator of the given type, or with such an operator
     * and a projection of its rows.
     */
    public <T extends LogicalOperator> Stream<MatchBelowProjection<T>> matchesBelowProjection(InputGroup input, Class<T> operatorType)
    {
        return Stream.concat(
                matches(input, operatorType)
                        .map(match -> new MatchBelowProjection<>(Assignments.of(), match)),
                matches(input, LogicalProject.class)
                        .flatMap(project -> matches(project.input(), operatorType)
                                .map(match -> new MatchBelowProjection<>(project.operator().assignments(), match))));
    }

    <T extends LogicalOperator> Match<T> match(int expressionId, Class<T> operatorType)
    {
        GroupExpression expression = memo.expression(expressionId);
        ImmutableList.Builder<InputGroup> inputs = ImmutableList.builderWithExpectedSize(expression.inputGroups().size());
        for (int input : expression.inputGroups()) {
            inputs.add(new InputGroup(input, memo.group(input).properties()));
        }
        return new Match<>(
                operatorType.cast(expression.operator()),
                inputs.build(),
                memo.group(memo.groupOf(expressionId)).properties());
    }

    /**
     * Estimates how many rows a plan returns. This adds the inputs of the plan to the memo, so it is meant for a
     * plan that the rule is going to use.
     */
    public double outputRowCount(LogicalPlan plan)
    {
        return switch (plan) {
            case InputGroup input -> input.properties().outputRowCount();
            case Operation(LogicalOperator operator, List<LogicalPlan> inputs) -> memoBuilder.deriveProperties(operator, groups(inputs)).outputRowCount();
        };
    }

    /**
     * Returns the groups that produce the rows of the given plans, creating them if necessary.
     */
    int[] groups(List<LogicalPlan> plans)
    {
        int[] groups = new int[plans.size()];
        for (int i = 0; i < groups.length; i++) {
            groups[i] = group(plans.get(i));
        }
        return groups;
    }

    private int group(LogicalPlan plan)
    {
        return switch (plan) {
            case InputGroup input -> input.id();
            case Operation(LogicalOperator operator, List<LogicalPlan> inputs) -> memoBuilder.group(operator, groups(inputs));
        };
    }

    public SymbolTable symbols()
    {
        return memoBuilder.symbols();
    }

    public CascadesSettings settings()
    {
        return settings;
    }

    public Session session()
    {
        return session;
    }

    public SymbolAllocator symbolAllocator()
    {
        return symbolAllocator;
    }
}
