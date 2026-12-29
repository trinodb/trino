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
package io.trino.operator.aggregation;

import com.google.common.collect.ImmutableList;
import io.trino.operator.AggregationMetrics;
import io.trino.operator.aggregation.AccumulatorFactory.RawInputFunction;
import io.trino.operator.aggregation.state.FlatStateFactory;
import io.trino.spi.function.AggregationImplementation.AccumulatorStateDescriptor;
import io.trino.spi.function.GroupedAccumulatorState;
import io.trino.spi.type.Type;
import io.trino.sql.planner.plan.AggregationNode.Step;

import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.function.IntUnaryOperator;
import java.util.function.Supplier;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.util.MoreLists.mappedCopy;
import static java.util.Objects.requireNonNull;

public class AggregatorFactory
{
    private final AccumulatorFactory accumulatorFactory;
    private final Step step;
    private final Type intermediateType;
    private final Type finalType;
    private final List<Integer> inputChannels;
    private final OptionalInt maskChannel;
    private final boolean spillable;
    private final List<Supplier<Supplier<Object>>> lambdaProviderFactories;
    private final List<Supplier<Object>> lambdaProviders;

    public AggregatorFactory(
            AccumulatorFactory accumulatorFactory,
            Step step,
            Type intermediateType,
            Type finalType,
            List<Integer> inputChannels,
            OptionalInt maskChannel,
            boolean spillable,
            List<Supplier<Supplier<Object>>> lambdaProviderFactories)
    {
        this.accumulatorFactory = requireNonNull(accumulatorFactory, "accumulatorFactory is null");
        this.step = requireNonNull(step, "step is null");
        this.intermediateType = requireNonNull(intermediateType, "intermediateType is null");
        this.finalType = requireNonNull(finalType, "finalType is null");
        this.inputChannels = ImmutableList.copyOf(requireNonNull(inputChannels, "inputChannels is null"));
        this.maskChannel = requireNonNull(maskChannel, "maskChannel is null");
        this.spillable = spillable;
        this.lambdaProviderFactories = ImmutableList.copyOf(requireNonNull(lambdaProviderFactories, "lambdaProviderFactories is null"));
        this.lambdaProviders = lambdaProviderFactories.stream()
                .map(Supplier::get)
                .collect(toImmutableList());

        checkArgument(step.isInputRaw() || inputChannels.size() == 1, "expected 1 input channel for intermediate aggregation");
    }

    /**
     * Returns a copy with its own lambda providers. A lambda provider can hold mutable
     * function instances, so each operator must use its own copy.
     */
    public AggregatorFactory duplicate()
    {
        return new AggregatorFactory(accumulatorFactory, step, intermediateType, finalType, inputChannels, maskChannel, spillable, lambdaProviderFactories);
    }

    public AggregatorFactory mapInputChannels(IntUnaryOperator mapping)
    {
        return new AggregatorFactory(
                accumulatorFactory,
                step,
                intermediateType,
                finalType,
                mappedCopy(inputChannels, mapping::applyAsInt),
                maskChannel.isPresent() ? OptionalInt.of(mapping.applyAsInt(maskChannel.orElseThrow())) : OptionalInt.empty(),
                spillable,
                lambdaProviderFactories);
    }

    public Type getOutputType()
    {
        // Note: this must match Aggregator#getType() and GroupedAggregator#getType()
        return step.isOutputPartial() ? intermediateType : finalType;
    }

    public Aggregator createAggregator()
    {
        Supplier<Accumulator> accumulatorSupplier;
        if (step.isInputRaw()) {
            accumulatorSupplier = () -> accumulatorFactory.createAccumulator(lambdaProviders);
        }
        else {
            accumulatorSupplier = () -> accumulatorFactory.createIntermediateAccumulator(lambdaProviders);
        }
        return new Aggregator(accumulatorSupplier, step, intermediateType, finalType, inputChannels, maskChannel, accumulatorFactory.createAggregationMaskBuilder());
    }

    public GroupedAggregator createGroupedAggregator(AggregationMetrics metrics)
    {
        return createGroupedAggregator(metrics, Optional.empty());
    }

    /**
     * Creates a grouped aggregator whose accumulator uses the given states, or states from its
     * state factories when empty.
     */
    public GroupedAggregator createGroupedAggregator(AggregationMetrics metrics, Optional<List<GroupedAccumulatorState>> states)
    {
        GroupedAccumulator accumulator = createGroupedAccumulator(step, states);
        return new GroupedAggregator(accumulator, step, intermediateType, finalType, inputChannels, maskChannel, accumulatorFactory.createAggregationMaskBuilder(), metrics);
    }

    public GroupedAggregator createUnspillGroupedAggregator(Step step, int inputChannel, AggregationMetrics metrics, Optional<List<GroupedAccumulatorState>> states)
    {
        GroupedAccumulator accumulator = createGroupedAccumulator(step, states);
        return new GroupedAggregator(accumulator, step, intermediateType, finalType, ImmutableList.of(inputChannel), maskChannel, accumulatorFactory.createAggregationMaskBuilder(), metrics);
    }

    private GroupedAccumulator createGroupedAccumulator(Step step, Optional<List<GroupedAccumulatorState>> states)
    {
        if (states.isPresent()) {
            return accumulatorFactory.createGroupedAccumulator(lambdaProviders, states.get());
        }
        if (step.isInputRaw()) {
            return accumulatorFactory.createGroupedAccumulator(lambdaProviders);
        }
        return accumulatorFactory.createGroupedIntermediateAccumulator(lambdaProviders);
    }

    /**
     * Returns the flat factories of the accumulator's states, in the order the accumulator takes
     * them, or empty if the accumulator does not accept states or any state cannot live in a
     * flat row.
     */
    public Optional<List<FlatStateFactory<?>>> getFlatStateFactories()
    {
        Optional<List<AccumulatorStateDescriptor<?>>> descriptors = accumulatorFactory.getAccumulatorStateDescriptors();
        if (descriptors.isEmpty() || descriptors.get().isEmpty()) {
            return Optional.empty();
        }
        ImmutableList.Builder<FlatStateFactory<?>> factories = ImmutableList.builder();
        for (AccumulatorStateDescriptor<?> descriptor : descriptors.get()) {
            if (!(descriptor.getFactory() instanceof FlatStateFactory<?> flatStateFactory)) {
                return Optional.empty();
            }
            factories.add(flatStateFactory);
        }
        return Optional.of(factories.build());
    }

    /**
     * Returns the input function of the accumulator for a caller that adds raw input to the
     * aggregator's states itself (see {@link AccumulatorFactory#getRawInputFunction()}).
     */
    public Optional<RawInputFunction> getRawInputFunction()
    {
        return accumulatorFactory.getRawInputFunction();
    }

    public boolean hasMaskChannel()
    {
        return maskChannel.isPresent();
    }

    public boolean isSpillable()
    {
        return spillable;
    }
}
