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
package io.trino.execution.v2;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.AggregationNode.Aggregation;
import io.trino.sql.planner.plan.AggregationNode.Step;
import io.trino.sql.planner.plan.ExchangeNode;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_HASH_DISTRIBUTION;
import static java.util.Objects.requireNonNull;

/// A final aggregation and the local hash exchange below it, which one [RadixAggregation] computes together
///
/// @param columns the outputs of the source of the exchange with the keys and then the states of the aggregations
/// @param stateChannels for each output of the exchange, its index in the columns, which is that of a key, or the number of keys plus that of an aggregation
record RadixAggregationPlan(
        AggregationNode aggregation,
        ExchangeNode exchange,
        RadixAggregationLayout layout,
        List<Symbol> columns,
        List<Integer> stateChannels)
{
    RadixAggregationPlan
    {
        requireNonNull(aggregation, "aggregation is null");
        requireNonNull(exchange, "exchange is null");
        requireNonNull(layout, "layout is null");
        columns = ImmutableList.copyOf(columns);
        stateChannels = ImmutableList.copyOf(stateChannels);
    }

    static Optional<RadixAggregationPlan> find(AggregationNode node)
    {
        if (node.getStep() != Step.FINAL ||
                node.getGroupingKeys().isEmpty() ||
                node.getGroupingSetCount() != 1 ||
                node.hasEmptyGroupingSet() ||
                node.getGroupIdSymbol().isPresent() ||
                !node.getPreGroupedSymbols().isEmpty() ||
                !(node.getSource() instanceof ExchangeNode exchange) ||
                exchange.getScope() != ExchangeNode.Scope.LOCAL ||
                exchange.getType() != ExchangeNode.Type.REPARTITION ||
                exchange.getSources().size() != 1 ||
                exchange.getOrderingScheme().isPresent() ||
                exchange.getPartitioningScheme().isReplicateNullsAndAny() ||
                !exchange.getPartitioningScheme().getPartitioning().getHandle().equals(FIXED_HASH_DISTRIBUTION) ||
                // Each result is one group and leaves on any stream. So an operator above may rely on streams that are
                // partitioned by all of the keys, but not by some of them.
                !exchange.getPartitioningScheme().getPartitioning().getColumns().equals(ImmutableSet.copyOf(node.getGroupingKeys()))) {
            return Optional.empty();
        }

        List<Symbol> outputs = new ArrayList<>(node.getGroupingKeys());
        for (Aggregation aggregation : node.getAggregations().values()) {
            if (aggregation.getArguments().size() != 1 || !(aggregation.getArguments().getFirst() instanceof Reference reference) || aggregation.getMask().isPresent()) {
                return Optional.empty();
            }
            outputs.add(Symbol.from(reference));
        }
        // Every column of the exchange has exactly one use
        List<Integer> stateChannels = exchange.getOutputSymbols().stream().map(outputs::indexOf).collect(toImmutableList());
        if (stateChannels.contains(-1) || outputs.size() != stateChannels.size() || new HashSet<>(outputs).size() != outputs.size()) {
            return Optional.empty();
        }
        List<Symbol> inputs = getOnlyElement(exchange.getInputs());
        return RadixAggregationLayout.create(node, outputs.stream().skip(node.getGroupingKeys().size()).map(Symbol::type).collect(toImmutableList()))
                .map(layout -> new RadixAggregationPlan(
                        node,
                        exchange,
                        layout,
                        outputs.stream()
                                .map(symbol -> inputs.get(exchange.getOutputSymbols().indexOf(symbol)))
                                .collect(toImmutableList()),
                        stateChannels));
    }
}
