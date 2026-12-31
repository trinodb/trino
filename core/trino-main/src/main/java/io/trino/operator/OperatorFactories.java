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
package io.trino.operator;

import io.trino.operator.join.JoinBridgeManager;
import io.trino.operator.join.LookupSourceFactory;
import io.trino.operator.join.nonspilling.JoinProbe;
import io.trino.operator.join.nonspilling.PartitionedLookupSourceFactory;
import io.trino.operator.join.spilling.JoinProbe.JoinProbeFactory;
import io.trino.operator.join.spilling.LookupJoinOperatorFactory;
import io.trino.spi.type.Type;
import io.trino.spiller.PartitioningSpillerFactory;
import io.trino.sql.planner.plan.PlanNodeId;

import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.operator.WorkProcessorOperatorAdapter.createAdapterOperatorFactory;

public final class OperatorFactories
{
    private OperatorFactories() {}

    public static OperatorFactory join(
            JoinOperatorType joinType,
            boolean finishOnEmptyBuild,
            int operatorId,
            PlanNodeId planNodeId,
            JoinBridgeManager<? extends PartitionedLookupSourceFactory> lookupSourceFactory,
            boolean hasFilter,
            List<Type> probeTypes,
            List<Integer> probeJoinChannel,
            Optional<List<Integer>> probeOutputChannelsOptional,
            NullSafeHashCompiler hashCompiler)
    {
        return join(joinType, finishOnEmptyBuild, operatorId, planNodeId, lookupSourceFactory, hasFilter, probeTypes, probeJoinChannel, probeOutputChannelsOptional, hashCompiler, false);
    }

    /// With `bloomFilter` the join requests the Bloom filter of its build keys for the partitioner of its probe side.
    public static OperatorFactory join(
            JoinOperatorType joinType,
            boolean finishOnEmptyBuild,
            int operatorId,
            PlanNodeId planNodeId,
            JoinBridgeManager<? extends PartitionedLookupSourceFactory> lookupSourceFactory,
            boolean hasFilter,
            List<Type> probeTypes,
            List<Integer> probeJoinChannel,
            Optional<List<Integer>> probeOutputChannelsOptional,
            NullSafeHashCompiler hashCompiler,
            boolean bloomFilter)
    {
        List<Integer> probeOutputChannels = probeOutputChannelsOptional.orElseGet(() -> rangeList(probeTypes.size()));
        List<Type> probeOutputChannelTypes = probeOutputChannels.stream()
                .map(probeTypes::get)
                .collect(toImmutableList());
        List<Type> hashTypes = probeJoinChannel.stream()
                .map(probeTypes::get)
                .collect(toImmutableList());
        InterpretedHashGenerator hashGenerator = InterpretedHashGenerator.createPagePrefixHashGenerator(hashTypes, hashCompiler);

        return createAdapterOperatorFactory(new io.trino.operator.join.nonspilling.LookupJoinOperatorFactory(
                operatorId,
                planNodeId,
                lookupSourceFactory,
                probeTypes,
                probeOutputChannelTypes,
                lookupSourceFactory.getBuildOutputTypes(),
                joinType,
                finishOnEmptyBuild,
                new JoinProbe.JoinProbeFactory(probeOutputChannels, probeJoinChannel, hasFilter, hashGenerator),
                bloomFilter ? Optional.of(RuntimeConstraintRequest.bloomFilter(planNodeId, probeJoinChannel)) : Optional.empty()));
    }

    public static OperatorFactory spillingJoin(
            JoinOperatorType joinType,
            boolean finishOnEmptyBuild,
            int operatorId,
            PlanNodeId planNodeId,
            JoinBridgeManager<? extends LookupSourceFactory> lookupSourceFactory,
            List<Type> probeTypes,
            List<Integer> probeJoinChannel,
            Optional<List<Integer>> probeOutputChannelsOptional,
            OptionalInt totalOperatorsCount,
            PartitioningSpillerFactory partitioningSpillerFactory,
            NullSafeHashCompiler hashCompiler)
    {
        List<Integer> probeOutputChannels = probeOutputChannelsOptional.orElseGet(() -> rangeList(probeTypes.size()));
        List<Type> probeOutputChannelTypes = probeOutputChannels.stream()
                .map(probeTypes::get)
                .collect(toImmutableList());

        return createAdapterOperatorFactory(new LookupJoinOperatorFactory(
                operatorId,
                planNodeId,
                lookupSourceFactory,
                probeTypes,
                probeOutputChannelTypes,
                lookupSourceFactory.getBuildOutputTypes(),
                joinType,
                finishOnEmptyBuild,
                new JoinProbeFactory(probeOutputChannels.stream().mapToInt(i -> i).toArray(), probeJoinChannel),
                hashCompiler,
                totalOperatorsCount,
                probeJoinChannel,
                partitioningSpillerFactory));
    }

    private static List<Integer> rangeList(int endExclusive)
    {
        return IntStream.range(0, endExclusive)
                .boxed()
                .collect(toImmutableList());
    }
}
