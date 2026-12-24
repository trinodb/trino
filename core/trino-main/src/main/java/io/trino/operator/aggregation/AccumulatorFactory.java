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

import io.trino.spi.function.AggregationImplementation.AccumulatorStateDescriptor;
import io.trino.spi.function.GroupedAccumulatorState;

import java.lang.invoke.MethodHandle;
import java.util.List;
import java.util.Optional;
import java.util.function.Supplier;

import static java.util.Objects.requireNonNull;

public interface AccumulatorFactory
{
    List<Class<?>> getLambdaInterfaces();

    Accumulator createAccumulator(List<Supplier<Object>> lambdaProviders);

    Accumulator createIntermediateAccumulator(List<Supplier<Object>> lambdaProviders);

    GroupedAccumulator createGroupedAccumulator(List<Supplier<Object>> lambdaProviders);

    GroupedAccumulator createGroupedIntermediateAccumulator(List<Supplier<Object>> lambdaProviders);

    /**
     * Returns the descriptors of the accumulator's states, in the order
     * {@link #createGroupedAccumulator(List, List)} takes the states, or empty if the
     * grouped accumulator cannot be created with caller-supplied states.
     */
    default Optional<List<AccumulatorStateDescriptor<?>>> getAccumulatorStateDescriptors()
    {
        return Optional.empty();
    }

    /**
     * Creates a grouped accumulator over caller-supplied states instead of states from the state
     * factories, for raw and intermediate input alike. Only supported when
     * {@link #getAccumulatorStateDescriptors()} is present.
     */
    default GroupedAccumulator createGroupedAccumulator(List<Supplier<Object>> lambdaProviders, List<GroupedAccumulatorState> states)
    {
        throw new UnsupportedOperationException("Accumulator does not take its states from the caller");
    }

    /**
     * Returns the input function of the accumulator for a caller that adds raw input to its states
     * itself, or empty if the accumulator does not support that.
     */
    default Optional<RawInputFunction> getRawInputFunction()
    {
        return Optional.empty();
    }

    AggregationMaskBuilder createAggregationMaskBuilder();

    /**
     * An input function that adds raw input to the accumulator's states without the accumulator.
     *
     * @param aggregation the signature of the aggregation, for messages
     * @param function the input function, which takes the states of
     *         {@link #getAccumulatorStateDescriptors()}, typed {@code AccumulatorState}, then a
     *         {@code ValueBlock} and a position for each argument; the caller skips the positions
     *         the aggregation mask does not select, as the accumulator does
     */
    record RawInputFunction(String aggregation, MethodHandle function)
    {
        public RawInputFunction
        {
            requireNonNull(aggregation, "aggregation is null");
            requireNonNull(function, "function is null");
        }
    }
}
