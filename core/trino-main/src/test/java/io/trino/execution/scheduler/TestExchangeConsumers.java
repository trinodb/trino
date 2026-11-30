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
package io.trino.execution.scheduler;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.cost.StatsAndCosts;
import io.trino.execution.buffer.PipelinedOutputBuffers.OutputBufferId;
import io.trino.operator.RetryPolicy;
import io.trino.sql.planner.Partitioning;
import io.trino.sql.planner.PartitioningScheme;
import io.trino.sql.planner.PlanFragment;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.PlanFragmentId;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.RemoteSourceNode;
import org.junit.jupiter.api.Test;

import java.util.Optional;
import java.util.OptionalInt;

import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_HASH_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.SINGLE_DISTRIBUTION;
import static io.trino.sql.planner.plan.ExchangeNode.Type.REPARTITION;
import static io.trino.sql.planner.plan.JoinNode.DistributionType.PARTITIONED;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestExchangeConsumers
{
    private static final PlanFragmentId SHARED = new PlanFragmentId("shared");
    private static final PlanFragmentId BUILD = new PlanFragmentId("build");
    private static final PlanFragmentId OTHER = new PlanFragmentId("other");
    private static final PlanFragmentId OUTPUT = new PlanFragmentId("output");

    @Test
    void testConsumers()
    {
        // the shared fragment is read by both sides of the first join and by the probe side of the second join
        PlanFragment selfJoin = createJoinFragment("self_join", SHARED, SHARED);
        PlanFragment otherJoin = createJoinFragment("other_join", SHARED, BUILD);
        ExchangeConsumers exchangeConsumers = ExchangeConsumers.create(ImmutableList.of(selfJoin, otherJoin));

        assertThat(exchangeConsumers.getConsumerCount(SHARED)).isEqualTo(3);
        assertThat(exchangeConsumers.getConsumerCount(BUILD)).isEqualTo(1);
        // not read by any of the fragments
        assertThat(exchangeConsumers.getConsumerCount(OTHER)).isEqualTo(1);
        assertThat(exchangeConsumers.getSharedFragments()).containsExactly(SHARED);

        // consumer c of n reads partition p from buffer p * n + c
        assertThat(exchangeConsumers.getOutputBufferId(SHARED, new PlanNodeId("self_join_probe"), 0)).isEqualTo(new OutputBufferId(0));
        assertThat(exchangeConsumers.getOutputBufferId(SHARED, new PlanNodeId("self_join_build"), 0)).isEqualTo(new OutputBufferId(1));
        assertThat(exchangeConsumers.getOutputBufferId(SHARED, new PlanNodeId("other_join_probe"), 0)).isEqualTo(new OutputBufferId(2));
        assertThat(exchangeConsumers.getOutputBufferId(SHARED, new PlanNodeId("self_join_build"), 2)).isEqualTo(new OutputBufferId(7));
        assertThat(exchangeConsumers.getOutputBufferId(BUILD, new PlanNodeId("other_join_build"), 2)).isEqualTo(new OutputBufferId(2));
        assertThat(exchangeConsumers.getOutputBufferId(OUTPUT, new PlanNodeId("any"), 0)).isEqualTo(new OutputBufferId(0));

        assertThatThrownBy(() -> exchangeConsumers.getOutputBufferId(SHARED, new PlanNodeId("other_join_build"), 0))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("other_join_build is not a consumer of fragment shared");
    }

    @Test
    void testEmpty()
    {
        assertThat(ExchangeConsumers.EMPTY.getConsumerCount(SHARED)).isEqualTo(1);
        assertThat(ExchangeConsumers.EMPTY.getOutputBufferId(SHARED, new PlanNodeId("any"), 3)).isEqualTo(new OutputBufferId(3));
    }

    private static PlanFragment createJoinFragment(String name, PlanFragmentId probeFragmentId, PlanFragmentId buildFragmentId)
    {
        RemoteSourceNode probe = new RemoteSourceNode(new PlanNodeId(name + "_probe"), probeFragmentId, ImmutableList.of(), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        RemoteSourceNode build = new RemoteSourceNode(new PlanNodeId(name + "_build"), buildFragmentId, ImmutableList.of(), Optional.empty(), REPARTITION, RetryPolicy.NONE);
        PlanNode join = new JoinNode(
                new PlanNodeId(name),
                INNER,
                probe,
                build,
                ImmutableList.of(),
                probe.getOutputSymbols(),
                build.getOutputSymbols(),
                false,
                Optional.empty(),
                Optional.of(PARTITIONED),
                Optional.empty(),
                ImmutableMap.of(),
                Optional.empty());
        return new PlanFragment(
                new PlanFragmentId(name),
                join,
                ImmutableSet.of(),
                FIXED_HASH_DISTRIBUTION,
                OptionalInt.empty(),
                ImmutableList.of(),
                new PartitioningScheme(Partitioning.create(SINGLE_DISTRIBUTION, ImmutableList.of()), join.getOutputSymbols()),
                OptionalInt.empty(),
                StatsAndCosts.empty(),
                ImmutableList.of(),
                ImmutableMap.of());
    }
}
