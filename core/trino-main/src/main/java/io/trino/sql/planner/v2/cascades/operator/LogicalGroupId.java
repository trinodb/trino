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
package io.trino.sql.planner.v2.cascades.operator;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.GroupIdNode;

import java.util.List;
import java.util.Map;
import java.util.Set;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static java.util.Objects.requireNonNull;

/**
 * Returns a copy of every row for each grouping set. A copy has nulls in the grouping columns that are not in its set, so
 * that an aggregation above can group all copies by the same columns.
 *
 * @param groupingSets the grouping columns of each set
 * @param groupingColumns the column of the input that each grouping column has the values of
 * @param aggregationArguments the columns of the input that are the same in all copies of a row
 * @param groupId the column with the position of the grouping set
 */
public record LogicalGroupId(List<List<Symbol>> groupingSets, Map<Symbol, Symbol> groupingColumns, List<Symbol> aggregationArguments, Symbol groupId)
        implements LogicalOperator
{
    public LogicalGroupId
    {
        groupingSets = groupingSets.stream()
                .map(ImmutableList::copyOf)
                .collect(toImmutableList());
        groupingColumns = ImmutableMap.copyOf(groupingColumns);
        aggregationArguments = ImmutableList.copyOf(aggregationArguments);
        requireNonNull(groupId, "groupId is null");
        checkArgument(!groupingSets.isEmpty(), "groupingSets is empty");
        for (List<Symbol> groupingSet : groupingSets) {
            checkArgument(groupingColumns.keySet().containsAll(groupingSet), "a column of %s has no values", groupingSet);
        }
    }

    public static LogicalGroupId from(GroupIdNode node)
    {
        return new LogicalGroupId(node.getGroupingSets(), node.getGroupingColumns(), node.getAggregationArguments(), node.getGroupIdSymbol());
    }

    /**
     * Returns the grouping columns that are in at least one of the grouping sets.
     */
    public Set<Symbol> usedGroupingColumns()
    {
        return groupingSets.stream()
                .flatMap(List::stream)
                .collect(toImmutableSet());
    }

    /**
     * Returns the grouping columns that are in all grouping sets. Only these have the values of the input in every copy.
     */
    public Set<Symbol> commonGroupingColumns()
    {
        return groupingSets.getFirst().stream()
                .filter(column -> groupingSets.stream().allMatch(groupingSet -> groupingSet.contains(column)))
                .collect(toImmutableSet());
    }

    public List<Symbol> outputSymbols()
    {
        return ImmutableList.<Symbol>builder()
                .addAll(usedGroupingColumns())
                .addAll(aggregationArguments)
                .add(groupId)
                .build();
    }

    public LogicalGroupId withAggregationArguments(List<Symbol> aggregationArguments)
    {
        return new LogicalGroupId(groupingSets, groupingColumns, aggregationArguments, groupId);
    }
}
