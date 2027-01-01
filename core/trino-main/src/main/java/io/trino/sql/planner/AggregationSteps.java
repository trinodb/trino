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
package io.trino.sql.planner;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.Session;
import io.trino.metadata.ResolvedAggregationFunctionMetadata;
import io.trino.metadata.ResolvedFunction;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Lambda;
import io.trino.sql.planner.optimizations.SymbolMapper;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.AggregationNode.Aggregation;

import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static io.trino.sql.planner.SharedAggregationStates.findSharedStates;
import static io.trino.sql.planner.optimizations.SymbolMapper.symbolMapper;
import static io.trino.sql.planner.plan.AggregationNode.Step.FINAL;
import static io.trino.sql.planner.plan.AggregationNode.Step.PARTIAL;
import static io.trino.sql.planner.plan.AggregationNode.Step.SINGLE;

/**
 * The aggregations of the two steps of a split aggregation.
 *
 * @param partialStep aggregates the input into intermediate states
 * @param finalStep combines the intermediate states into the result
 */
public record AggregationSteps(Map<Symbol, Aggregation> partialStep, Map<Symbol, Aggregation> finalStep)
{
    public AggregationSteps
    {
        partialStep = ImmutableMap.copyOf(partialStep);
        finalStep = ImmutableMap.copyOf(finalStep);
    }

    /**
     * Splits aggregations that are all decomposable.
     */
    public static AggregationSteps split(Map<Symbol, Aggregation> aggregations, PlannerContext plannerContext, Session session, SymbolAllocator symbolAllocator)
    {
        ImmutableMap.Builder<Symbol, Aggregation> partialStep = ImmutableMap.builder();
        ImmutableMap.Builder<Symbol, Aggregation> finalStep = ImmutableMap.builder();
        for (Entry<Symbol, Aggregation> entry : aggregations.entrySet()) {
            Aggregation originalAggregation = entry.getValue();
            ResolvedFunction resolvedFunction = originalAggregation.getResolvedFunction();
            ResolvedAggregationFunctionMetadata functionMetadata = plannerContext.getMetadata().getAggregationFunctionMetadata(session, resolvedFunction);
            List<Type> intermediateTypes = functionMetadata.intermediateTypes().stream()
                    .map(plannerContext.getTypeManager()::getType)
                    .collect(toImmutableList());
            Type intermediateType = intermediateTypes.size() == 1 ? intermediateTypes.get(0) : RowType.anonymous(intermediateTypes);
            Symbol intermediateSymbol = symbolAllocator.newSymbol(resolvedFunction.signature().getName().functionName(), intermediateType);

            checkState(originalAggregation.getOrderingScheme().isEmpty(), "Aggregate with ORDER BY does not support partial aggregation");
            partialStep.put(
                    intermediateSymbol,
                    new Aggregation(
                            resolvedFunction,
                            originalAggregation.getArguments(),
                            originalAggregation.isDistinct(),
                            originalAggregation.getFilter(),
                            originalAggregation.getOrderingScheme(),
                            originalAggregation.getMask()));

            // rewrite final aggregation in terms of intermediate function
            finalStep.put(entry.getKey(), combineStates(intermediateSymbol, originalAggregation));
        }

        return new AggregationSteps(partialStep.buildOrThrow(), finalStep.buildOrThrow());
    }

    /**
     * Returns the aggregation of an intermediate or final step.
     *
     * @param state the intermediate states to combine
     * @param aggregation any step of the same aggregation
     */
    public static Aggregation combineStates(Symbol state, Aggregation aggregation)
    {
        return new Aggregation(
                aggregation.getResolvedFunction(),
                ImmutableList.<Expression>builder()
                        .add(state.toSymbolReference())
                        .addAll(aggregation.getArguments().stream()
                                .filter(Lambda.class::isInstance)
                                .iterator())
                        .build(),
                false,
                Optional.empty(),
                Optional.empty(),
                Optional.empty());
    }

    /**
     * Returns an aggregation that does the work of both steps at once. The partial step is only useful if it reduces the
     * rows of an exchange.
     */
    public static AggregationNode mergeSteps(AggregationNode finalStep, AggregationNode partialStep)
    {
        checkArgument(finalStep.getStep() == FINAL, "not a final step: %s", finalStep.getStep());
        checkArgument(partialStep.getStep() == PARTIAL, "not a partial step: %s", partialStep.getStep());
        return AggregationNode.builderFrom(partialStep)
                .setId(finalStep.getId())
                .setAggregations(finalStep.getAggregations().entrySet().stream()
                        .collect(toImmutableMap(Entry::getKey, entry -> mergeSteps(entry.getValue(), partialStep.getAggregations()))))
                .setStep(SINGLE)
                .setIsInputReducingAggregation(false)
                .build();
    }

    private static Aggregation mergeSteps(Aggregation finalStep, Map<Symbol, Aggregation> partialSteps)
    {
        Aggregation partialStep = partialSteps.get(Symbol.from(finalStep.getArguments().getFirst()));
        // Functions that share a state only differ in the final step
        return new Aggregation(
                finalStep.getResolvedFunction(),
                partialStep.getArguments(),
                partialStep.isDistinct(),
                partialStep.getFilter(),
                partialStep.getOrderingScheme(),
                partialStep.getMask());
    }

    /**
     * Lets aggregations that have the same intermediate state read one copy of it, for example the variance and the
     * standard deviation of a column.
     */
    public AggregationSteps withSharedStates()
    {
        Map<Symbol, Symbol> sharedStates = findSharedStates(partialStep);
        if (sharedStates.isEmpty()) {
            return this;
        }
        SymbolMapper mapper = symbolMapper(sharedStates);
        return new AggregationSteps(
                partialStep.entrySet().stream()
                        .filter(entry -> !sharedStates.containsKey(entry.getKey()))
                        .collect(toImmutableMap(Entry::getKey, Entry::getValue)),
                finalStep.entrySet().stream()
                        .collect(toImmutableMap(Entry::getKey, entry -> mapper.map(entry.getValue()))));
    }
}
