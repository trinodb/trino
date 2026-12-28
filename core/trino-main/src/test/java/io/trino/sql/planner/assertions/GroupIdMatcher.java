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
package io.trino.sql.planner.assertions;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.GroupIdNode;
import io.trino.sql.planner.plan.PlanNode;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static com.google.common.base.MoreObjects.toStringHelper;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.sql.planner.assertions.MatchResult.NO_MATCH;
import static io.trino.sql.planner.assertions.MatchResult.match;
import static java.util.stream.Collectors.toCollection;

public class GroupIdMatcher
        implements Matcher
{
    private final List<List<String>> groupingSets;
    // tracks how each grouping set column is derived from an input column
    private final Map<String, String> groupingColumns;
    private final List<String> aggregationArguments;
    private final String groupIdSymbol;

    public GroupIdMatcher(List<List<String>> groupingSets, Map<String, String> groupingColumns, List<String> aggregationArguments, String groupIdSymbol)
    {
        this.groupingSets = groupingSets;
        this.groupingColumns = ImmutableMap.copyOf(groupingColumns);
        this.aggregationArguments = aggregationArguments;
        this.groupIdSymbol = groupIdSymbol;
    }

    @Override
    public boolean shapeMatches(PlanNode node)
    {
        return node instanceof GroupIdNode;
    }

    @Override
    public MatchResult detailMatches(PlanNode node, MatchContext context)
    {
        checkState(shapeMatches(node), "Plan testing framework error: shapeMatches returned false in detailMatches in %s", this.getClass().getName());

        GroupIdNode groupIdNode = (GroupIdNode) node;
        List<List<Symbol>> actualGroupingSets = groupIdNode.getGroupingSets();
        List<Symbol> actualAggregationArguments = groupIdNode.getAggregationArguments();

        if (actualGroupingSets.size() != groupingSets.size()) {
            return NO_MATCH;
        }

        SymbolAliases.Builder newAliases = SymbolAliases.builder()
                .put(groupIdSymbol, groupIdNode.getGroupIdSymbol().toSymbolReference());
        Map<String, Symbol> matchedNewSymbols = new HashMap<>();
        for (int i = 0; i < actualGroupingSets.size(); i++) {
            List<String> expectedGroupingSet = groupingSets.get(i);
            List<Symbol> actualGroupingSet = actualGroupingSets.get(i);
            if (!AggregationMatcher.matches(
                    expectedGroupingSet.stream().map(symbol -> groupingColumns.getOrDefault(symbol, symbol)).collect(toImmutableList()),
                    actualGroupingSet.stream().map(symbol -> groupIdNode.getGroupingColumns().getOrDefault(symbol, symbol)).collect(toImmutableList()),
                    context.symbolAliases())) {
                return NO_MATCH;
            }
            List<Symbol> remainingActualNewSymbols = actualGroupingSet.stream()
                    .filter(actualSymbol -> !groupIdNode.getGroupingColumns().getOrDefault(actualSymbol, actualSymbol).equals(actualSymbol))
                    .collect(toCollection(ArrayList::new));
            ImmutableSet.Builder<Symbol> resolvedExpectedSymbols = ImmutableSet.builder();
            List<String> unboundRenames = new ArrayList<>();
            for (String expectedGroupingSetSymbol : expectedGroupingSet) {
                String expectedInputAlias = groupingColumns.get(expectedGroupingSetSymbol);
                if (expectedInputAlias == null || expectedInputAlias.equals(expectedGroupingSetSymbol)) {
                    resolvedExpectedSymbols.add(context.symbolAliases().getSymbol(expectedGroupingSetSymbol));
                    continue;
                }
                Symbol alreadyMatched = matchedNewSymbols.get(expectedGroupingSetSymbol);
                if (alreadyMatched == null) {
                    unboundRenames.add(expectedGroupingSetSymbol);
                    continue;
                }
                if (!remainingActualNewSymbols.remove(alreadyMatched)) {
                    return NO_MATCH;
                }
                resolvedExpectedSymbols.add(alreadyMatched);
            }
            for (String expectedGroupingSetSymbol : unboundRenames) {
                Symbol expectedInputSymbol = context.symbolAliases().getSymbol(groupingColumns.get(expectedGroupingSetSymbol));
                Optional<Symbol> matchedActualSymbol = remainingActualNewSymbols.stream()
                        .filter(candidate -> !matchedNewSymbols.containsValue(candidate) && groupIdNode.getGroupingColumns().get(candidate).equals(expectedInputSymbol))
                        .findFirst();
                if (matchedActualSymbol.isEmpty()) {
                    return NO_MATCH;
                }
                Symbol matched = matchedActualSymbol.get();
                remainingActualNewSymbols.remove(matched);
                matchedNewSymbols.put(expectedGroupingSetSymbol, matched);
                newAliases.put(expectedGroupingSetSymbol, matched.toSymbolReference());
                resolvedExpectedSymbols.add(matched);
            }
            if (!resolvedExpectedSymbols.build().equals(ImmutableSet.copyOf(actualGroupingSet))) {
                return NO_MATCH;
            }
        }

        if (!AggregationMatcher.matches(aggregationArguments, actualAggregationArguments, context.symbolAliases())) {
            return NO_MATCH;
        }

        return match(newAliases.build());
    }

    @Override
    public String toString()
    {
        return toStringHelper(this)
                .add("groupingSets", groupingSets)
                .add("aggregationArguments", aggregationArguments)
                .add("groupIdSymbol", groupIdSymbol)
                .toString();
    }
}
