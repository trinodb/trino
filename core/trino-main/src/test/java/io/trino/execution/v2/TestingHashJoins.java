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
import io.trino.execution.v2.HashJoin.SortedSearchSpec;
import io.trino.execution.v2.spill.SpillStorage;
import io.trino.operator.FlatHashStrategyCompiler;
import io.trino.operator.join.InternalJoinFilterFunction;
import io.trino.operator.join.JoinFilterFunction;
import io.trino.operator.join.JoinType;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.type.Type;
import io.trino.sql.gen.JoinFilterFunctionCompiler.DirectJoinFilterFunctionFactory;
import io.trino.sql.gen.JoinFilterFunctionCompiler.JoinFilterFunctionFactory;
import io.trino.sql.planner.plan.PlanNodeId;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import jakarta.annotation.Nullable;

import java.util.List;
import java.util.Optional;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.operator.join.JoinType.INNER;

/// Hash joins and probes with the defaults most tests use
final class TestingHashJoins
{
    private TestingHashJoins() {}

    static HashJoin hashJoin(
            FlatHashStrategyCompiler strategyCompiler,
            int partitionCount,
            List<Type> buildTypes,
            int buildJoinChannel,
            List<Integer> buildOutputChannels)
    {
        return hashJoin(strategyCompiler, partitionCount, buildTypes, buildJoinChannel, buildOutputChannels, Optional.empty());
    }

    static HashJoin hashJoin(
            FlatHashStrategyCompiler strategyCompiler,
            int partitionCount,
            List<Type> buildTypes,
            int buildJoinChannel,
            List<Integer> buildOutputChannels,
            Optional<JoinDomainCollector> collector)
    {
        return hashJoin(strategyCompiler, partitionCount, buildTypes, buildJoinChannel, buildOutputChannels, collector, Optional.empty());
    }

    static HashJoin hashJoin(
            FlatHashStrategyCompiler strategyCompiler,
            int partitionCount,
            List<Type> buildTypes,
            int buildJoinChannel,
            List<Integer> buildOutputChannels,
            Optional<JoinDomainCollector> collector,
            Optional<JoinFilterFunctionFactory> filterFunctionFactory)
    {
        return hashJoin(strategyCompiler, partitionCount, buildTypes, ImmutableList.of(buildJoinChannel), buildOutputChannels, collector, filterFunctionFactory);
    }

    static HashJoin hashJoin(
            FlatHashStrategyCompiler strategyCompiler,
            int partitionCount,
            List<Type> buildTypes,
            List<Integer> buildJoinChannels,
            List<Integer> buildOutputChannels,
            Optional<JoinDomainCollector> collector,
            Optional<JoinFilterFunctionFactory> filterFunctionFactory)
    {
        return hashJoin(strategyCompiler, partitionCount, buildTypes, buildJoinChannels, buildOutputChannels, collector, filterFunctionFactory, false);
    }

    static HashJoin hashJoin(
            FlatHashStrategyCompiler strategyCompiler,
            int partitionCount,
            List<Type> buildTypes,
            List<Integer> buildJoinChannels,
            List<Integer> buildOutputChannels,
            Optional<JoinDomainCollector> collector,
            Optional<JoinFilterFunctionFactory> filterFunctionFactory,
            boolean outer)
    {
        return hashJoin(strategyCompiler, partitionCount, buildTypes, buildJoinChannels, buildOutputChannels, collector, filterFunctionFactory, outer, Optional.empty());
    }

    /// A join filter reads every build channel
    static HashJoin hashJoin(
            FlatHashStrategyCompiler strategyCompiler,
            int partitionCount,
            List<Type> buildTypes,
            List<Integer> buildJoinChannels,
            List<Integer> buildOutputChannels,
            Optional<JoinDomainCollector> collector,
            Optional<JoinFilterFunctionFactory> filterFunctionFactory,
            boolean outer,
            Optional<SpillStorage> spillStorage)
    {
        List<Integer> buildFilterChannels = filterFunctionFactory.isEmpty() ? ImmutableList.of() : IntStream.range(0, buildTypes.size()).boxed().collect(toImmutableList());
        return hashJoin(strategyCompiler, partitionCount, buildTypes, buildJoinChannels, buildOutputChannels, collector, filterFunctionFactory, buildFilterChannels, outer, spillStorage);
    }

    static HashJoin hashJoin(
            FlatHashStrategyCompiler strategyCompiler,
            int partitionCount,
            List<Type> buildTypes,
            List<Integer> buildJoinChannels,
            List<Integer> buildOutputChannels,
            Optional<JoinDomainCollector> collector,
            Optional<JoinFilterFunctionFactory> filterFunctionFactory,
            List<Integer> buildFilterChannels,
            boolean outer,
            Optional<SpillStorage> spillStorage)
    {
        return hashJoin(strategyCompiler, partitionCount, buildTypes, buildJoinChannels, buildOutputChannels, collector, filterFunctionFactory, buildFilterChannels, outer, spillStorage, true);
    }

    static HashJoin hashJoin(
            FlatHashStrategyCompiler strategyCompiler,
            int partitionCount,
            List<Type> buildTypes,
            List<Integer> buildJoinChannels,
            List<Integer> buildOutputChannels,
            Optional<JoinDomainCollector> collector,
            Optional<JoinFilterFunctionFactory> filterFunctionFactory,
            List<Integer> buildFilterChannels,
            boolean outer,
            Optional<SpillStorage> spillStorage,
            boolean deterministicFilter)
    {
        return hashJoin(strategyCompiler, partitionCount, buildTypes, buildJoinChannels, buildOutputChannels, collector, filterFunctionFactory, buildFilterChannels, outer, spillStorage, deterministicFilter, Optional.empty());
    }

    static HashJoin hashJoin(
            FlatHashStrategyCompiler strategyCompiler,
            int partitionCount,
            List<Type> buildTypes,
            List<Integer> buildJoinChannels,
            List<Integer> buildOutputChannels,
            Optional<JoinDomainCollector> collector,
            Optional<JoinFilterFunctionFactory> filterFunctionFactory,
            List<Integer> buildFilterChannels,
            boolean outer,
            Optional<SpillStorage> spillStorage,
            boolean deterministicFilter,
            Optional<SortedSearchSpec> sortedSearch)
    {
        return hashJoin(strategyCompiler, partitionCount, buildTypes, buildJoinChannels, buildOutputChannels, collector, filterFunctionFactory, buildFilterChannels, outer, spillStorage, deterministicFilter, sortedSearch, false);
    }

    static HashJoin hashJoin(
            FlatHashStrategyCompiler strategyCompiler,
            int partitionCount,
            List<Type> buildTypes,
            List<Integer> buildJoinChannels,
            List<Integer> buildOutputChannels,
            Optional<JoinDomainCollector> collector,
            Optional<JoinFilterFunctionFactory> filterFunctionFactory,
            List<Integer> buildFilterChannels,
            boolean outer,
            Optional<SpillStorage> spillStorage,
            boolean deterministicFilter,
            Optional<SortedSearchSpec> sortedSearch,
            boolean outputSingleMatch)
    {
        return new HashJoin(
                strategyCompiler,
                partitionCount,
                buildTypes,
                buildJoinChannels,
                buildOutputChannels,
                collector,
                filterFunctionFactory.map(factory -> directFilter(factory, buildTypes, buildFilterChannels)).orElse(null),
                buildFilterChannels,
                outer,
                spillStorage,
                deterministicFilter,
                sortedSearch,
                outputSingleMatch);
    }

    static OperatorFactory probeFactory(HashJoin join, int operatorId, PlanNodeId id, int probeJoinChannel, List<Integer> probeOutputChannels)
    {
        return probeFactory(join, operatorId, id, ImmutableList.of(probeJoinChannel), probeOutputChannels);
    }

    static OperatorFactory probeFactory(HashJoin join, int operatorId, PlanNodeId id, List<Integer> probeJoinChannels, List<Integer> probeOutputChannels)
    {
        return probeFactory(join, operatorId, id, INNER, probeJoinChannels, probeOutputChannels);
    }

    static OperatorFactory probeFactory(HashJoin join, int operatorId, PlanNodeId id, JoinType joinType, List<Integer> probeJoinChannels, List<Integer> probeOutputChannels)
    {
        return probeFactory(join, operatorId, id, joinType, probeJoinChannels, ImmutableList.of(), probeOutputChannels);
    }

    /// A join that cannot spill does not read the probe types
    static OperatorFactory probeFactory(
            HashJoin join,
            int operatorId,
            PlanNodeId id,
            JoinType joinType,
            List<Integer> probeJoinChannels,
            List<Integer> probeFilterChannels,
            List<Integer> probeOutputChannels)
    {
        return join.probeFactory(operatorId, id, joinType, ImmutableList.of(), probeJoinChannels, probeFilterChannels, probeOutputChannels);
    }

    // A stock filter factory reads pages of all the build channels through addresses, so give it
    // each page of filter channels with nulls in place of the others.
    private static DirectJoinFilterFunctionFactory directFilter(JoinFilterFunctionFactory factory, List<Type> buildTypes, List<Integer> buildFilterChannels)
    {
        return session -> {
            factory.create(session, new LongArrayList(), ImmutableList.of());
            return new InternalJoinFilterFunction()
            {
                @Nullable
                private Page lastLeftPage;
                @Nullable
                private JoinFilterFunction lastFunction;

                @Override
                public boolean filter(int leftPosition, Page leftPage, int rightPosition, Page rightPage)
                {
                    if (leftPage != lastLeftPage) {
                        int count = leftPage.getPositionCount();
                        Block[] blocks = new Block[buildTypes.size()];
                        for (int i = 0; i < buildFilterChannels.size(); i++) {
                            blocks[buildFilterChannels.get(i)] = leftPage.getBlock(i);
                        }
                        for (int channel = 0; channel < blocks.length; channel++) {
                            if (blocks[channel] == null) {
                                blocks[channel] = RunLengthEncodedBlock.create(buildTypes.get(channel), null, count);
                            }
                        }
                        LongArrayList addresses = new LongArrayList(count);
                        for (int i = 0; i < count; i++) {
                            addresses.add(i);
                        }
                        lastFunction = factory.create(session, addresses, ImmutableList.of(new Page(count, blocks)));
                        lastLeftPage = leftPage;
                    }
                    return lastFunction.filter(leftPosition, rightPosition, rightPage);
                }
            };
        };
    }
}
