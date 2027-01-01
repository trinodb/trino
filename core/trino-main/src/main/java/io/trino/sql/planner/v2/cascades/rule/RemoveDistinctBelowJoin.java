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
import com.google.common.collect.ImmutableSet;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.v2.cascades.LogicalPlan;
import io.trino.sql.planner.v2.cascades.Match;
import io.trino.sql.planner.v2.cascades.RuleContext;
import io.trino.sql.planner.v2.cascades.TransformationRule;
import io.trino.sql.planner.v2.cascades.cost.CascadesSettings;
import io.trino.sql.planner.v2.cascades.operator.LogicalAggregation;
import io.trino.sql.planner.v2.cascades.operator.LogicalJoin;
import io.trino.sql.planner.v2.cascades.operator.LogicalProject;

import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.sql.planner.plan.JoinType.LEFT;
import static io.trino.sql.planner.plan.JoinType.LEFT_MARK;
import static io.trino.sql.planner.plan.JoinType.LEFT_SEMI;
import static io.trino.sql.planner.v2.cascades.LogicalPlan.plan;
import static io.trino.sql.planner.v2.cascades.rule.DistinctSteps.isDistinct;
import static io.trino.sql.planner.v2.cascades.rule.DistinctSteps.leavesOneMatch;
import static io.trino.sql.planner.v2.cascades.rule.JoinFilters.isSameForEqualRows;

/**
 * Leaves out the distinct step of a subquery whose rows are only used to look for a match:
 * <pre>
 *     orders inner join on order_id = id      orders left semi join on order_id = id
 *       orders                          -->     orders
 *       distinct id                             returns
 *         returns
 * </pre>
 * An outer join whose subquery only marks the rows with a match, as for {@code EXISTS(...) OR ...}, becomes a mark
 * join, which outputs each row of the other side once, marked when it has a match:
 * <pre>
 *     customer left join on id = customer_id         customer left mark join on id = customer_id
 *       customer                                        customer
 *       project (has_row := TRUE, customer_id)   -->    project (has_row := TRUE, customer_id)
 *         distinct customer_id                            sales
 *           sales
 * </pre>
 * Whether the step is worth it depends on how many duplicates there are. It is always on the right side here, as
 * every join is also there with its sides swapped.
 */
final class RemoveDistinctBelowJoin
        implements TransformationRule<LogicalJoin>
{
    @Override
    public Class<LogicalJoin> operatorType()
    {
        return LogicalJoin.class;
    }

    @Override
    public boolean isEnabled(CascadesSettings settings)
    {
        return settings.directSemiJoins();
    }

    @Override
    public List<LogicalPlan> apply(Match<LogicalJoin> match, RuleContext context)
    {
        LogicalJoin join = match.operator();
        // Each duplicate would be another chance to pass the filter
        if (!isSameForEqualRows(join, match.input(1), context.symbols())) {
            return ImmutableList.of();
        }
        return Stream.concat(belowSemiJoin(match, context), belowMarkJoin(match, context))
                .collect(toImmutableList());
    }

    private static Stream<LogicalPlan> belowSemiJoin(Match<LogicalJoin> match, RuleContext context)
    {
        LogicalJoin join = match.operator();
        if (join.outputSymbols().intersects(match.input(1).properties().outputSymbols())) {
            return Stream.of();
        }
        return context.matches(match.input(1), LogicalAggregation.class)
                .filter(distinct -> isDistinct(distinct.operator()))
                .flatMap(distinct -> withoutDuplicates(join, distinct.operator()).stream()
                        .map(semiJoin -> plan(semiJoin, match.input(0), distinct.input())));
    }

    /**
     * A mark join outputs constants of the right side, and the keys it matches on, which come through the projection
     * unchanged from the distinct step. Every match gives the same constants, so the join only needs to know whether
     * there is one, and the rows below the distinct step have the same keys.
     */
    private static Stream<LogicalPlan> belowMarkJoin(Match<LogicalJoin> match, RuleContext context)
    {
        LogicalJoin join = match.operator();
        if (join.type() != LEFT && join.type() != LEFT_MARK) {
            return Stream.of();
        }
        return context.matches(match.input(1), LogicalProject.class)
                .filter(project -> marksMatches(project.operator(), ImmutableSet.copyOf(context.symbols().symbols(join.outputSymbols()))))
                .flatMap(project -> context.matches(project.input(), LogicalAggregation.class)
                        .filter(distinct -> isDistinct(distinct.operator()))
                        // Before, each left row of an outer join must have at most one match
                        .filter(distinct -> join.type() == LEFT_MARK || leavesOneMatch(distinct.operator(), join.rightKeys()))
                        .map(distinct -> plan(
                                new LogicalJoin(LEFT_MARK, join.leftKeys(), join.rightKeys(), join.filter(), join.outputSymbols(), false),
                                match.input(0),
                                plan(project.operator(), distinct.input()))));
    }

    /**
     * Whether a projection computes only constants and passes symbols through, and the join outputs only the constants
     * of it. Two keys can be equal and still differ, like timestamps in two time zones, so the join must not output a key
     * that its matches could each give differently.
     */
    private static boolean marksMatches(LogicalProject project, Set<Symbol> joinOutputs)
    {
        return project.assignments().entrySet().stream()
                .allMatch(assignment -> switch (assignment.getValue()) {
                    case Constant _ -> true;
                    case Reference _ -> !joinOutputs.contains(assignment.getKey());
                    default -> false;
                });
    }

    /**
     * Returns a join that does not repeat the rows of its left side if there are duplicates on the right side.
     */
    private static Optional<LogicalJoin> withoutDuplicates(LogicalJoin join, LogicalAggregation distinct)
    {
        return switch (join.type()) {
            // Each left row must have at most one match before
            case INNER -> leavesOneMatch(distinct, join.rightKeys()) ?
                    Optional.of(new LogicalJoin(LEFT_SEMI, join.leftKeys(), join.rightKeys(), join.filter(), join.outputSymbols(), false)) :
                    Optional.empty();
            case LEFT_SEMI, LEFT_ANTI -> Optional.of(join);
            case LEFT, RIGHT, FULL, RIGHT_SEMI, RIGHT_ANTI, LEFT_MARK, RIGHT_MARK -> Optional.empty();
        };
    }
}
