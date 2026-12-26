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

import java.util.List;
import java.util.Optional;
import java.util.function.Supplier;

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

    AggregationMaskBuilder createAggregationMaskBuilder();
}
