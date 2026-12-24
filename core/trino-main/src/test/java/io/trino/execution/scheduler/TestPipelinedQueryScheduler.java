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
import io.trino.node.InternalNode;
import io.trino.operator.RetryPolicy;
import io.trino.spi.NodeVersion;
import io.trino.spi.connector.ConnectorPartitioningHandle;
import io.trino.spi.connector.ConnectorTransactionHandle;
import io.trino.spi.predicate.TupleDomain;
import io.trino.sql.planner.NodePartitionMap;
import io.trino.sql.planner.Partitioning;
import io.trino.sql.planner.PartitioningHandle;
import io.trino.sql.planner.PartitioningScheme;
import io.trino.sql.planner.PlanFragment;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.ExchangeNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.PlanFragmentId;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.RemoteSourceNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.testing.TestingMetadata.TestingColumnHandle;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.util.Optional;
import java.util.OptionalInt;

import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.execution.scheduler.PipelinedQueryScheduler.DistributedStagesScheduler.getInputPartitionCount;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_HASH_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.SINGLE_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.SOURCE_DISTRIBUTION;
import static io.trino.sql.planner.plan.ExchangeNode.Type.REPARTITION;
import static io.trino.sql.planner.plan.ExchangeNode.Type.REPLICATE;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.testing.TestingHandles.TEST_CATALOG_HANDLE;
import static io.trino.testing.TestingHandles.TEST_TABLE_HANDLE;
import static org.assertj.core.api.Assertions.assertThat;

class TestPipelinedQueryScheduler
{
    private static final NodePartitionMap TWO_TASKS = new NodePartitionMap(ImmutableList.of(node("a"), node("b")), _ -> 0);

    @Test
    void testInputPartitionCount()
    {
        // a stage with system partitioning runs one task for each partition its input is hashed into
        assertThat(inputPartitionCount(FIXED_HASH_DISTRIBUTION, remoteSource("probe", REPARTITION))).hasValue(2);

        // a connector's partitioning does not hash rows as the system partitioning does
        PartitioningHandle connectorPartitioning = new PartitioningHandle(
                Optional.of(TEST_CATALOG_HANDLE),
                Optional.of(new ConnectorTransactionHandle() {}),
                new ConnectorPartitioningHandle() {});
        assertThat(inputPartitionCount(connectorPartitioning, remoteSource("probe", REPARTITION))).isEmpty();

        // a stage that reads splits, or scans a table and reads only replicated rows, has no node partition map
        assertThat(inputPartitionCount(SOURCE_DISTRIBUTION, tableScan())).isEmpty();
        assertThat(inputPartitionCount(FIXED_HASH_DISTRIBUTION, join(tableScan(), remoteSource("build", REPLICATE)))).isEmpty();
    }

    private static OptionalInt inputPartitionCount(PartitioningHandle partitioning, PlanNode root)
    {
        PlanFragment fragment = new PlanFragment(
                new PlanFragmentId("fragment"),
                root,
                ImmutableSet.copyOf(root.getOutputSymbols()),
                partitioning,
                OptionalInt.empty(),
                ImmutableList.of(),
                new PartitioningScheme(Partitioning.create(SINGLE_DISTRIBUTION, ImmutableList.of()), root.getOutputSymbols()),
                OptionalInt.empty(),
                StatsAndCosts.empty(),
                ImmutableList.of(),
                ImmutableMap.of());
        return getInputPartitionCount(fragment, TEST_SESSION, _ -> TWO_TASKS);
    }

    private static TableScanNode tableScan()
    {
        Symbol symbol = new Symbol(BIGINT, "scan");
        return new TableScanNode(
                new PlanNodeId("scan"),
                TEST_TABLE_HANDLE,
                ImmutableList.of(symbol),
                ImmutableMap.of(symbol, new TestingColumnHandle("column")),
                TupleDomain.all(),
                Optional.empty(),
                false,
                Optional.empty());
    }

    private static RemoteSourceNode remoteSource(String id, ExchangeNode.Type exchangeType)
    {
        return new RemoteSourceNode(
                new PlanNodeId(id),
                new PlanFragmentId(id),
                ImmutableList.of(new Symbol(BIGINT, id)),
                Optional.empty(),
                exchangeType,
                RetryPolicy.NONE);
    }

    private static JoinNode join(PlanNode left, PlanNode right)
    {
        return new JoinNode(
                new PlanNodeId("join"),
                INNER,
                left,
                right,
                ImmutableList.of(),
                left.getOutputSymbols(),
                right.getOutputSymbols(),
                false,
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                ImmutableMap.of(),
                Optional.empty());
    }

    private static InternalNode node(String name)
    {
        return new InternalNode(name, name + "-instance", URI.create("http://" + name + "/"), NodeVersion.UNKNOWN, false);
    }
}
