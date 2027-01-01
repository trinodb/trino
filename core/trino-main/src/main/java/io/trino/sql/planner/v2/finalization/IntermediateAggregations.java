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
package io.trino.sql.planner.v2.finalization;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.sql.planner.AggregationSteps;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.AggregationNode.Aggregation;
import io.trino.sql.planner.plan.ExchangeNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;

import java.util.Map;
import java.util.Optional;

import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.sql.planner.plan.AggregationNode.Step.FINAL;
import static io.trino.sql.planner.plan.AggregationNode.Step.INTERMEDIATE;
import static io.trino.sql.planner.plan.AggregationNode.Step.PARTIAL;
import static io.trino.sql.planner.plan.ExchangeNode.Scope.LOCAL;
import static io.trino.sql.planner.plan.ExchangeNode.Scope.REMOTE;
import static io.trino.sql.planner.plan.ExchangeNode.Type.GATHER;
import static io.trino.sql.planner.plan.ExchangeNode.gatheringExchange;
import static io.trino.sql.planner.plan.ExchangeNode.roundRobinExchange;
import static java.util.Objects.requireNonNull;

/**
 * Combines the partial results of an aggregation without groups in several steps, so that the single driver of the final
 * step gets few of them. This matters if there are many drivers, and combining two results is expensive.
 * <pre>
 *     final                      final
 *       remote gather              local gather
 *         partial          -->       intermediate, one for each driver
 *                                      local round robin
 *                                        remote gather
 *                                          intermediate, one for each task
 *                                            local gather
 *                                              partial
 * </pre>
 */
final class IntermediateAggregations
{
    private final PlanNodeIdAllocator idAllocator;
    private final boolean parallel;

    /**
     * @param parallel whether a task has several drivers
     */
    IntermediateAggregations(PlanNodeIdAllocator idAllocator, boolean parallel)
    {
        this.idAllocator = requireNonNull(idAllocator, "idAllocator is null");
        this.parallel = parallel;
    }

    /**
     * Returns the plan of an aggregation with additional steps, or the same plan if it is not an aggregation without groups
     * that reads partial results of other tasks.
     */
    AggregationNode addSteps(AggregationNode aggregation)
    {
        if (aggregation.getStep() != FINAL || !aggregation.getGroupingKeys().isEmpty() || aggregation.hasOrderings()) {
            return aggregation;
        }
        PlanNode partialResults = aggregation.getSource();
        if (parallel && partialResults instanceof ExchangeNode exchange && isLocalGatherOfSameSymbols(exchange)) {
            // This exchange is for the driver of the final step, which now reads the results of the intermediate step
            partialResults = getOnlyElement(exchange.getSources());
        }
        Optional<PlanNode> combined = combineInTasks(partialResults, false);
        if (combined.isEmpty()) {
            return aggregation;
        }
        PlanNode source = combined.get();
        if (parallel) {
            source = gatheringExchange(idAllocator.getNextId(), LOCAL, new AggregationNode(
                    idAllocator.getNextId(),
                    roundRobinExchange(idAllocator.getNextId(), LOCAL, source),
                    combineStates(aggregation.getAggregations()),
                    aggregation.getGroupingSets(),
                    ImmutableList.of(),
                    INTERMEDIATE,
                    aggregation.getGroupIdSymbol()));
        }
        return (AggregationNode) aggregation.replaceChildren(ImmutableList.of(source));
    }

    private static boolean isLocalGatherOfSameSymbols(ExchangeNode exchange)
    {
        return exchange.getScope() == LOCAL
                && exchange.getType() == GATHER
                && exchange.getSources().size() == 1
                && getOnlyElement(exchange.getInputs()).equals(exchange.getOutputSymbols());
    }

    /**
     * Returns the plan with an intermediate step above each partial step, or empty if it has anything other than partial
     * results of other tasks.
     *
     * @param remote whether there is a remote exchange above the node
     */
    private Optional<PlanNode> combineInTasks(PlanNode node, boolean remote)
    {
        return switch (node) {
            case AggregationNode partial when partial.getStep() == PARTIAL && remote -> Optional.of(AggregationNode.builderFrom(partial)
                    .setId(idAllocator.getNextId())
                    .setSource(gatheringExchange(idAllocator.getNextId(), LOCAL, partial))
                    .setAggregations(partial.getAggregations().entrySet().stream()
                            .collect(toImmutableMap(Map.Entry::getKey, entry -> AggregationSteps.combineStates(entry.getKey(), entry.getValue()))))
                    .setStep(INTERMEDIATE)
                    .build());
            case ProjectNode _ -> combineInSources(node, remote);
            // The copies of a shared plan must stay the same
            case ExchangeNode exchange when !exchange.isSharedRead() -> combineInSources(node, remote || exchange.getScope() == REMOTE);
            default -> Optional.empty();
        };
    }

    private Optional<PlanNode> combineInSources(PlanNode node, boolean remote)
    {
        ImmutableList.Builder<PlanNode> sources = ImmutableList.builder();
        for (PlanNode source : node.getSources()) {
            Optional<PlanNode> combined = combineInTasks(source, remote);
            if (combined.isEmpty()) {
                return Optional.empty();
            }
            sources.add(combined.get());
        }
        return Optional.of(node.replaceChildren(sources.build()));
    }

    /**
     * Returns the aggregations that combine the states that a final step reads into states with the same names.
     */
    private static Map<Symbol, Aggregation> combineStates(Map<Symbol, Aggregation> finalStep)
    {
        ImmutableMap.Builder<Symbol, Aggregation> combined = ImmutableMap.builder();
        for (Aggregation aggregation : finalStep.values()) {
            Symbol state = Symbol.from(aggregation.getArguments().getFirst());
            combined.put(state, AggregationSteps.combineStates(state, aggregation));
        }
        // Aggregations that share a state combine it in the same way
        return combined.buildKeepingLast();
    }
}
