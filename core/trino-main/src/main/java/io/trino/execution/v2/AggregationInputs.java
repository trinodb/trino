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

import com.google.common.primitives.Ints;
import io.trino.operator.aggregation.AggregatorFactory;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.IntUnaryOperator;

import static io.trino.util.MoreLists.mappedCopy;

/// The dense page an aggregation reads. It loads each key, argument and mask once, without
/// requesting unrelated columns from the batch.
///
/// @param channels the batch channel of each dense channel
/// @param keyChannels the dense channel of each grouping key
/// @param aggregatorFactories the factories, reading dense channels
record AggregationInputs(int[] channels, List<Integer> keyChannels, List<AggregatorFactory> aggregatorFactories)
{
    static AggregationInputs create(List<Integer> groupByChannels, List<AggregatorFactory> aggregatorFactories)
    {
        Map<Integer, Integer> channels = new LinkedHashMap<>();
        IntUnaryOperator remap = channel -> channels.computeIfAbsent(channel, _ -> channels.size());
        List<Integer> keyChannels = mappedCopy(groupByChannels, remap::applyAsInt);
        List<AggregatorFactory> factories = mappedCopy(aggregatorFactories, factory -> factory.mapInputChannels(remap));
        return new AggregationInputs(Ints.toArray(channels.keySet()), keyChannels, factories);
    }
}
