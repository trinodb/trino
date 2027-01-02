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
package io.trino.sql.planner;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableListMultimap;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.cost.StatsAndCosts;
import io.trino.spi.predicate.TupleDomain;
import io.trino.sql.ir.Booleans;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.PlanFragmentId;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.UnionNode;
import io.trino.sql.planner.plan.ValuesNode;
import io.trino.testing.TestingMetadata.TestingColumnHandle;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.planner.SystemPartitioningHandle.SINGLE_DISTRIBUTION;
import static io.trino.testing.TestingHandles.TEST_TABLE_HANDLE;
import static org.assertj.core.api.Assertions.assertThat;

public class TestPlanFragment
{
    @Test
    public void testPartitionedSourceNodesOrderOnMultiBranchTree()
    {
        Symbol symbol = new Symbol(BIGINT, "col");

        TableScanNode leftScan = new TableScanNode(
                new PlanNodeId("leftScan"),
                TEST_TABLE_HANDLE,
                ImmutableList.of(symbol),
                ImmutableMap.of(symbol, new TestingColumnHandle("col", 0, BIGINT)),
                TupleDomain.all(),
                Optional.empty(),
                false,
                Optional.empty());
        ValuesNode middleUnlisted = new ValuesNode(new PlanNodeId("middleUnlisted"), ImmutableList.of(symbol), ImmutableList.of());
        ValuesNode rightFirst = new ValuesNode(new PlanNodeId("rightFirst"), ImmutableList.of(symbol), ImmutableList.of());
        TableScanNode rightSecondScan = new TableScanNode(
                new PlanNodeId("rightSecondScan"),
                TEST_TABLE_HANDLE,
                ImmutableList.of(symbol),
                ImmutableMap.of(symbol, new TestingColumnHandle("col", 0, BIGINT)),
                TupleDomain.all(),
                Optional.empty(),
                false,
                Optional.empty());

        UnionNode rightBranch = new UnionNode(
                new PlanNodeId("rightBranch"),
                ImmutableList.of(rightFirst, rightSecondScan),
                ImmutableListMultimap.<Symbol, Symbol>builder()
                        .put(symbol, symbol)
                        .put(symbol, symbol)
                        .build(),
                ImmutableList.of(symbol));
        UnionNode rootUnion = new UnionNode(
                new PlanNodeId("rootUnion"),
                ImmutableList.of(leftScan, middleUnlisted, rightBranch),
                ImmutableListMultimap.<Symbol, Symbol>builder()
                        .put(symbol, symbol)
                        .put(symbol, symbol)
                        .put(symbol, symbol)
                        .build(),
                ImmutableList.of(symbol));
        FilterNode root = new FilterNode(new PlanNodeId("rootFilter"), rootUnion, Booleans.TRUE);

        // Pass partitioned source IDs in reverse order to confirm getPartitionedSourceNodes preserves
        // pre-order depth-first traversal order (including parent-before-child).
        List<PlanNodeId> partitionedSources = ImmutableList.of(
                rightSecondScan.getId(),
                rightFirst.getId(),
                rightBranch.getId(),
                leftScan.getId());

        PlanFragment fragment = createFragment(root, symbol, partitionedSources);

        assertThat(fragment.getPartitionedSourceNodes())
                .containsExactly(leftScan, rightBranch, rightFirst, rightSecondScan);
        assertThat(fragment.containsTableScanNode()).isTrue();
    }

    @Test
    public void testEmptyPartitionedSources()
    {
        Symbol symbol = new Symbol(BIGINT, "col");
        FilterNode root = new FilterNode(
                new PlanNodeId("rootFilter"),
                new ValuesNode(new PlanNodeId("values"), ImmutableList.of(symbol), ImmutableList.of()),
                Booleans.TRUE);

        PlanFragment fragment = createFragment(root, symbol, ImmutableList.of());

        assertThat(fragment.getPartitionedSourceNodes()).isEmpty();
        assertThat(fragment.containsTableScanNode()).isFalse();
    }

    private static PlanFragment createFragment(PlanNode root, Symbol symbol, List<PlanNodeId> partitionedSources)
    {
        return new PlanFragment(
                new PlanFragmentId("0"),
                root,
                ImmutableSet.of(symbol),
                SINGLE_DISTRIBUTION,
                OptionalInt.empty(),
                partitionedSources,
                new PartitioningScheme(
                        Partitioning.create(SINGLE_DISTRIBUTION, ImmutableList.of()),
                        ImmutableList.of(symbol)),
                OptionalInt.empty(),
                StatsAndCosts.empty(),
                ImmutableList.of(),
                ImmutableMap.of());
    }
}
