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
import com.google.common.collect.Maps;
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.v2.cascades.InputGroup;
import io.trino.sql.planner.v2.cascades.LogicalPlan;
import io.trino.sql.planner.v2.cascades.Match;
import io.trino.sql.planner.v2.cascades.RuleContext;
import io.trino.sql.planner.v2.cascades.TransformationRule;
import io.trino.sql.planner.v2.cascades.cost.CascadesSettings;
import io.trino.sql.planner.v2.cascades.operator.LogicalAggregation;
import io.trino.sql.planner.v2.cascades.operator.LogicalJoin;
import io.trino.sql.planner.v2.cascades.operator.LogicalProject;
import io.trino.sql.planner.v2.cascades.property.SymbolSet;
import io.trino.sql.planner.v2.cascades.property.SymbolTable;

import java.util.List;
import java.util.Optional;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.sql.planner.DeterminismEvaluator.isDeterministic;
import static io.trino.sql.planner.plan.AggregationNode.Step.PARTIAL;
import static io.trino.sql.planner.plan.JoinType.LEFT;
import static io.trino.sql.planner.plan.JoinType.RIGHT;
import static io.trino.sql.planner.v2.analysis.ExpressionFailure.isUnsafeToPushDown;
import static io.trino.sql.planner.v2.cascades.LogicalPlan.plan;
import static io.trino.sql.planner.v2.cascades.rule.DistinctSteps.isSemiJoinWithDistinct;
import static io.trino.sql.planner.v2.cascades.rule.JoinFilters.isSameForEqualRows;
import static java.util.Objects.requireNonNull;

/**
 * Runs the partial step of an aggregation before a join, so that the join has fewer rows to look up. The
 * step groups by the join key instead of the columns of the other side:
 * <pre>
 *     sum(sales) by year                      sum(partial sales) by year
 *       join on date_id = id          -->       join on date_id = id
 *         sales                                   partial sum(sales) by date_id
 *         dates                                     sales
 *                                                 dates
 * </pre>
 * This works for one side of a join if the aggregations only read columns of that side. It is always the
 * left side here, as every join is also there with its sides swapped.
 */
final class PushPartialAggregationThroughJoin
        implements TransformationRule<LogicalAggregation>
{
    // With less than this to combine, the partial results go to the next step as they are
    private static final double MIN_REDUCTION = 1.25;

    private final PlannerContext plannerContext;

    PushPartialAggregationThroughJoin(PlannerContext plannerContext)
    {
        this.plannerContext = requireNonNull(plannerContext, "plannerContext is null");
    }

    @Override
    public Class<LogicalAggregation> operatorType()
    {
        return LogicalAggregation.class;
    }

    @Override
    public boolean isEnabled(CascadesSettings settings)
    {
        return settings.partialAggregationThroughJoin();
    }

    @Override
    public List<LogicalPlan> apply(Match<LogicalAggregation> match, RuleContext context)
    {
        LogicalAggregation aggregation = match.operator();
        if (aggregation.step() != PARTIAL || aggregation.groupingSetCount() > 1) {
            return ImmutableList.of();
        }
        return context.matchesBelowProjection(match.input(), LogicalJoin.class)
                .flatMap(join -> pushDown(match, join.assignments(), join.match(), context))
                .collect(toImmutableList());
    }

    /**
     * @param assignments what is computed between the join and the aggregation
     */
    private Stream<LogicalPlan> pushDown(Match<LogicalAggregation> match, Assignments assignments, Match<LogicalJoin> joinMatch, RuleContext context)
    {
        SymbolTable symbols = context.symbols();
        LogicalAggregation aggregation = match.operator();
        LogicalJoin join = joinMatch.operator();
        boolean keepsLeftRows = switch (join.type()) {
            case INNER, LEFT, LEFT_SEMI, LEFT_ANTI -> true;
            // This adds rows with nulls. The aggregations skip them, and they skip the nulls that the rows have for the partial results.
            case RIGHT -> skipsNulls(aggregation, joinMatch.input(0).properties().outputSymbols(), symbols);
            // The rows that this adds from the right side are not in any of the groups
            case FULL -> false;
            // The left rows are not in the result
            case RIGHT_SEMI, RIGHT_ANTI -> false;
            // A partial step below would need to know that a group shares its mark
            case LEFT_MARK, RIGHT_MARK -> false;
        };
        if (!keepsLeftRows) {
            return Stream.empty();
        }

        Side left = new Side(joinMatch.input(0), assignments, symbols);
        Side right = new Side(joinMatch.input(1), assignments, symbols);
        SymbolSet groupingKeys = SymbolSet.copyOf(aggregation.groupingKeys());
        SymbolSet leftGroupingKeys = left.computable(groupingKeys);
        SymbolSet rightGroupingKeys = groupingKeys.subtract(leftGroupingKeys);
        SymbolSet arguments = aggregation.aggregations().values().stream()
                .map(symbols::referencedBy)
                .reduce(SymbolSet.empty(), SymbolSet::union);
        if (!left.computable(arguments).equals(arguments) || !right.computable(rightGroupingKeys).equals(rightGroupingKeys)) {
            return Stream.empty();
        }
        // The join can drop the rows that an expression fails for. The default optimizer accepts this for an inner join,
        // but not for the join of a subquery with IN or EXISTS, which can also be an inner join here.
        boolean mayFail = assignments.filter(symbols.symbols(arguments.union(groupingKeys))).assignments().values().stream()
                .anyMatch(expression -> isUnsafeToPushDown(plannerContext, context.session(), expression));
        if (mayFail && (join.type().isSemiOrAnti() || isSemiJoinWithDistinct(joinMatch, context))) {
            return Stream.empty();
        }
        // A left row without a match gets nulls from the join, which an expression can turn into something else
        if (join.type() == LEFT && !right.input().properties().outputSymbols().containsAll(rightGroupingKeys)) {
            return Stream.empty();
        }
        if (join.type() == RIGHT && !left.input().properties().outputSymbols().containsAll(leftGroupingKeys)) {
            return Stream.empty();
        }

        // The partial step would keep or drop all rows of a group at once
        if (!isSameForEqualRows(join, left.input(), symbols)) {
            return Stream.empty();
        }

        SymbolSet joinSymbols = SymbolSet.copyOf(join.leftKeys())
                .union(SymbolSet.copyOf(join.rightKeys()))
                .union(join.filter().map(symbols::referencedBy).orElse(SymbolSet.empty()));
        SymbolSet leftJoinSymbols = joinSymbols.intersect(left.input().properties().outputSymbols());
        SymbolSet rightJoinSymbols = joinSymbols.subtract(leftJoinSymbols);
        SymbolSet pushedKeys = leftGroupingKeys.union(leftJoinSymbols);
        // Without keys, the partial step would return a row even if there is no input. With more keys than before,
        // it rarely leaves fewer rows, and there would be a lot more plans to look at.
        if (pushedKeys.isEmpty() || pushedKeys.size() > groupingKeys.size()) {
            return Stream.empty();
        }

        LogicalAggregation pushedAggregation = LogicalAggregation.groupBy(PARTIAL, pushedKeys.toList(), aggregation.aggregations());
        LogicalPlan pushed = plan(pushedAggregation, left.compute(arguments.union(pushedKeys)));
        LogicalPlan joined = plan(
                join.withOutputSymbols(match.properties().outputSymbols()),
                pushed,
                right.compute(rightGroupingKeys.union(rightJoinSymbols)));
        // If every pushed key is also a key of the query, there is nothing left to combine
        if (groupingKeys.containsAll(pushedKeys)) {
            return Stream.of(joined);
        }
        return combineAboveJoin(match, pushed, joined, context).stream();
    }

    /**
     * Combines the partial results of a group above the join, where that is worth it.
     * <p>
     * This decides on the number of rows, which no other rule does. The search cannot, because all plans for the
     * partial results have the same estimate, see {@link LogicalAggregation}. Without a step above the join, it would not
     * see what the additional rows cost in the exchange above, and always choose the plan without one.
     *
     * @param pushed the partial step below the join
     * @param joined the join on top of it, with several rows for a group of the query
     */
    private static Optional<LogicalPlan> combineAboveJoin(Match<LogicalAggregation> match, LogicalPlan pushed, LogicalPlan joined, RuleContext context)
    {
        LogicalAggregation intermediateStep = match.operator().intermediateStep();
        double joinedRows = context.outputRowCount(joined);
        double groupRows = match.properties().outputRowCount();
        // The pushed step has already combined the rows next to each other. If the join returns more rows than it gets, it has
        // repeated some of them, and these are next to each other again. Otherwise, only a step that keeps all groups in memory
        // helps. How many rows it returns does not depend on the pushed step, so this is estimated for the input of the query.
        boolean joinRepeatsRows = joinedRows > context.outputRowCount(pushed) * MIN_REDUCTION;
        double combinedRows = joinRepeatsRows ? groupRows : context.outputRowCount(plan(intermediateStep, match.input()));
        if (joinedRows > combinedRows * MIN_REDUCTION) {
            return Optional.of(plan(intermediateStep, joined));
        }
        if (joinedRows > groupRows * MIN_REDUCTION) {
            // Another step does not help, and the exchange above would get more rows than it does now
            return Optional.empty();
        }
        return Optional.of(joined);
    }

    /**
     * Whether every aggregation skips a row that has nulls in all the columns
     */
    private static boolean skipsNulls(LogicalAggregation aggregation, SymbolSet columns, SymbolTable symbols)
    {
        return aggregation.aggregations().values().stream()
                .allMatch(function -> IntStream.range(0, function.getArguments().size())
                        .filter(argument -> !function.getResolvedFunction().functionNullability().isArgumentNullable(argument))
                        .mapToObj(function.getArguments()::get)
                        .anyMatch(argument -> argument instanceof Reference reference && columns.contains(symbols.id(Symbol.from(reference)))));
    }

    /**
     * An input of the join, which can also compute some of what is computed after the join.
     */
    private record Side(InputGroup input, Assignments assignments, SymbolTable symbols)
    {
        private Side
        {
            requireNonNull(input, "input is null");
            requireNonNull(assignments, "assignments is null");
            requireNonNull(symbols, "symbols is null");
        }

        SymbolSet computable(SymbolSet requested)
        {
            return symbols.set(symbols.symbols(requested).stream()
                    .filter(symbol -> isComputable(expression(symbol)))
                    .collect(toImmutableList()));
        }

        LogicalPlan compute(SymbolSet requested)
        {
            if (input.properties().outputSymbols().containsAll(requested)) {
                return input;
            }
            return plan(new LogicalProject(new Assignments(Maps.toMap(symbols.symbols(requested), this::expression))), input);
        }

        private boolean isComputable(Expression expression)
        {
            return isDeterministic(expression) && input.properties().outputSymbols().containsAll(symbols.referencedBy(expression));
        }

        private Expression expression(Symbol symbol)
        {
            return assignments.assignments().getOrDefault(symbol, symbol.toSymbolReference());
        }
    }
}
