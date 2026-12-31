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

import com.google.common.collect.ImmutableSet;
import io.airlift.units.DataSize;
import io.trino.execution.v2.spill.SpillStorage;
import io.trino.operator.FlatHashStrategyCompiler;
import io.trino.operator.aggregation.AggregatorFactory;
import io.trino.operator.aggregation.builder.FusedAggregationCompiler;
import io.trino.spi.type.Type;
import io.trino.sql.planner.plan.AggregationNode.Step;
import io.trino.sql.planner.plan.PlanNodeId;
import jakarta.annotation.Nullable;

import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;

/// Hash aggregations without global grouping sets, partial aggregation bypass or detached input.
final class TestingHashAggregation
{
    private static final FusedAggregationCompiler FUSED_AGGREGATION_COMPILER = new FusedAggregationCompiler();

    private TestingHashAggregation() {}

    static OperatorFactory hashAggregation(
            int operatorId,
            PlanNodeId planNodeId,
            List<Type> groupByTypes,
            List<Integer> groupByChannels,
            Step step,
            List<AggregatorFactory> aggregatorFactories,
            int expectedGroups,
            DataSize maxPartialMemory,
            FlatHashStrategyCompiler hashStrategyCompiler)
    {
        return hashAggregation(operatorId, planNodeId, groupByTypes, groupByChannels, step, aggregatorFactories, expectedGroups, maxPartialMemory, hashStrategyCompiler, null);
    }

    static OperatorFactory hashAggregation(
            int operatorId,
            PlanNodeId planNodeId,
            List<Type> groupByTypes,
            List<Integer> groupByChannels,
            Step step,
            List<AggregatorFactory> aggregatorFactories,
            int expectedGroups,
            DataSize maxPartialMemory,
            FlatHashStrategyCompiler hashStrategyCompiler,
            @Nullable SpillStorage spillStorage)
    {
        return HashAggregationOperator.createOperatorFactory(
                operatorId,
                planNodeId,
                groupByTypes,
                groupByChannels,
                ImmutableSet.of(),
                OptionalInt.empty(),
                step,
                aggregatorFactories,
                expectedGroups,
                maxPartialMemory,
                hashStrategyCompiler,
                FUSED_AGGREGATION_COMPILER,
                spillStorage,
                Optional.empty(),
                false);
    }
}
