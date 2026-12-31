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

import com.google.common.base.Suppliers;
import com.google.common.collect.ImmutableList;
import io.trino.spi.function.AggregationImplementation.AccumulatorStateDescriptor;
import io.trino.spi.function.GroupedAccumulatorState;

import java.lang.reflect.Constructor;
import java.util.List;
import java.util.Optional;
import java.util.function.Supplier;

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

public class CompiledAccumulatorFactory
        implements AccumulatorFactory
{
    private final Constructor<? extends Accumulator> accumulatorConstructor;
    private final Constructor<? extends GroupedAccumulator> groupedAccumulatorConstructor;
    // generated on first use, as only hash aggregations that store their states flat need it
    private final Supplier<Constructor<? extends GroupedAccumulator>> groupedAccumulatorWithStatesConstructor;
    private final List<AccumulatorStateDescriptor<?>> stateDescriptors;
    private final Optional<RawInputFunction> rawInputFunction;
    private final List<Class<?>> lambdaInterfaces;
    private final Constructor<? extends AggregationMaskBuilder> maskBuilderConstructor;

    public CompiledAccumulatorFactory(
            Constructor<? extends Accumulator> accumulatorConstructor,
            Constructor<? extends GroupedAccumulator> groupedAccumulatorConstructor,
            Supplier<Constructor<? extends GroupedAccumulator>> groupedAccumulatorWithStatesConstructor,
            List<AccumulatorStateDescriptor<?>> stateDescriptors,
            Optional<RawInputFunction> rawInputFunction,
            List<Class<?>> lambdaInterfaces,
            Constructor<? extends AggregationMaskBuilder> maskBuilderConstructor)
    {
        this.accumulatorConstructor = requireNonNull(accumulatorConstructor, "accumulatorConstructor is null");
        this.groupedAccumulatorConstructor = requireNonNull(groupedAccumulatorConstructor, "groupedAccumulatorConstructor is null");
        requireNonNull(groupedAccumulatorWithStatesConstructor, "groupedAccumulatorWithStatesConstructor is null");
        this.groupedAccumulatorWithStatesConstructor = Suppliers.memoize(groupedAccumulatorWithStatesConstructor::get);
        this.stateDescriptors = ImmutableList.copyOf(requireNonNull(stateDescriptors, "stateDescriptors is null"));
        this.rawInputFunction = requireNonNull(rawInputFunction, "rawInputFunction is null");
        this.lambdaInterfaces = ImmutableList.copyOf(requireNonNull(lambdaInterfaces, "lambdaInterfaces is null"));
        this.maskBuilderConstructor = requireNonNull(maskBuilderConstructor, "maskBuilderConstructor is null");
    }

    @Override
    public List<Class<?>> getLambdaInterfaces()
    {
        return lambdaInterfaces;
    }

    @Override
    public Accumulator createAccumulator(List<Supplier<Object>> lambdaProviders)
    {
        try {
            return accumulatorConstructor.newInstance(lambdaProviders);
        }
        catch (ReflectiveOperationException e) {
            throw new RuntimeException(e);
        }
    }

    @Override
    public Accumulator createIntermediateAccumulator(List<Supplier<Object>> lambdaProviders)
    {
        try {
            return accumulatorConstructor.newInstance(lambdaProviders);
        }
        catch (ReflectiveOperationException e) {
            throw new RuntimeException(e);
        }
    }

    @Override
    public GroupedAccumulator createGroupedAccumulator(List<Supplier<Object>> lambdaProviders)
    {
        try {
            return groupedAccumulatorConstructor.newInstance(lambdaProviders);
        }
        catch (ReflectiveOperationException e) {
            throw new RuntimeException(e);
        }
    }

    @Override
    public GroupedAccumulator createGroupedIntermediateAccumulator(List<Supplier<Object>> lambdaProviders)
    {
        try {
            return groupedAccumulatorConstructor.newInstance(lambdaProviders);
        }
        catch (ReflectiveOperationException e) {
            throw new RuntimeException(e);
        }
    }

    @Override
    public Optional<List<AccumulatorStateDescriptor<?>>> getAccumulatorStateDescriptors()
    {
        return Optional.of(stateDescriptors);
    }

    @Override
    public GroupedAccumulator createGroupedAccumulator(List<Supplier<Object>> lambdaProviders, List<GroupedAccumulatorState> states)
    {
        requireNonNull(states, "states is null");
        checkArgument(states.size() == stateDescriptors.size(), "Expected %s states, but got %s", stateDescriptors.size(), states.size());
        for (int i = 0; i < states.size(); i++) {
            Class<?> stateInterface = stateDescriptors.get(i).getStateInterface();
            checkArgument(stateInterface.isInstance(states.get(i)), "State %s is not a %s: %s", i, stateInterface.getName(), states.get(i).getClass().getName());
        }
        try {
            return groupedAccumulatorWithStatesConstructor.get().newInstance(lambdaProviders, states);
        }
        catch (ReflectiveOperationException e) {
            throw new RuntimeException(e);
        }
    }

    @Override
    public Optional<RawInputFunction> getRawInputFunction()
    {
        return rawInputFunction;
    }

    @Override
    public AggregationMaskBuilder createAggregationMaskBuilder()
    {
        try {
            return maskBuilderConstructor.newInstance();
        }
        catch (ReflectiveOperationException e) {
            throw new RuntimeException(e);
        }
    }
}
