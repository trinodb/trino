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
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolsExtractor;
import io.trino.sql.planner.v2.cascades.InputGroup;
import io.trino.sql.planner.v2.cascades.LogicalPlan;
import io.trino.sql.planner.v2.cascades.Match;
import io.trino.sql.planner.v2.cascades.RuleContext;
import io.trino.sql.planner.v2.cascades.TransformationRule;
import io.trino.sql.planner.v2.cascades.operator.LogicalAggregation;
import io.trino.sql.planner.v2.cascades.operator.LogicalGroupId;
import io.trino.sql.planner.v2.cascades.property.SymbolTable;

import java.util.List;
import java.util.Optional;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.sql.planner.plan.AggregationNode.Step.PARTIAL;
import static io.trino.sql.planner.v2.cascades.LogicalPlan.plan;

/**
 * Aggregates the rows before they are copied for each grouping set. The largest grouping set often leaves far
 * fewer rows, and the smaller ones can then start from these:
 * <pre>
 *     sum(sales) by rollup(year, month, day)          sum(partial sales) by rollup(year, month, day)
 *       copy for each grouping set            -->     copy for each grouping set
 *         sales                                           partial sum(sales) by year, month, day
 *                                                           sales
 * </pre>
 */
final class PushPartialAggregationThroughGroupId
        implements TransformationRule<LogicalAggregation>
{
    @Override
    public Class<LogicalAggregation> operatorType()
    {
        return LogicalAggregation.class;
    }

    @Override
    public List<LogicalPlan> apply(Match<LogicalAggregation> match, RuleContext context)
    {
        if (match.operator().step() != PARTIAL || match.operator().isGlobal()) {
            return ImmutableList.of();
        }
        return context.matches(match.input(), LogicalGroupId.class)
                .flatMap(groupId -> pushDown(match.operator(), groupId.operator(), groupId.input(), context).stream())
                .collect(toImmutableList());
    }

    private static Optional<LogicalPlan> pushDown(LogicalAggregation aggregation, LogicalGroupId groupId, InputGroup input, RuleContext context)
    {
        // A grouping column is null in the copies for some grouping sets, so an aggregation of it needs these copies
        boolean aggregatesCopies = aggregation.aggregations().values().stream()
                .map(SymbolsExtractor::extractUnique)
                .anyMatch(arguments -> !groupId.aggregationArguments().containsAll(arguments));
        if (aggregatesCopies) {
            return Optional.empty();
        }

        SymbolTable symbols = context.symbols();
        // The other keys, such as the argument of a DISTINCT aggregation, are the same in all copies
        List<Symbol> otherKeys = groupId.aggregationArguments().stream()
                .filter(argument -> aggregation.groupingKeys().contains(symbols.id(argument)))
                .collect(toImmutableList());
        List<Symbol> pushedKeys = Stream.concat(groupId.usedGroupingColumns().stream().map(groupId.groupingColumns()::get), otherKeys.stream())
                .distinct()
                .collect(toImmutableList());
        LogicalAggregation pushedAggregation = LogicalAggregation.groupBy(PARTIAL, symbols.ids(pushedKeys), aggregation.aggregations());
        LogicalGroupId copyPartialResults = groupId.withAggregationArguments(ImmutableList.<Symbol>builder()
                .addAll(otherKeys)
                .addAll(aggregation.aggregations().keySet())
                .build());
        return Optional.of(plan(aggregation.intermediateStep(), plan(copyPartialResults, plan(pushedAggregation, input))));
    }
}
