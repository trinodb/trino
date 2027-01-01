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
package io.trino.sql.planner.rewrite;

import com.google.common.collect.ImmutableList;
import io.trino.Session;
import io.trino.cost.StatsProvider;
import io.trino.metadata.Metadata;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.SampleType;
import io.trino.spi.connector.SortItem;
import io.trino.spi.predicate.TupleDomain;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.plan.LimitNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.SampleNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.TopNNode;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static io.trino.sql.planner.rewrite.TableScans.deriveTableStatisticsForPushdown;

/**
 * Lets the connector return only the rows that a limit, a sample or a top N keeps.
 */
public final class RowsIntoTableScan
{
    private RowsIntoTableScan() {}

    public static Optional<PlanNode> pushLimit(LimitNode limit, TableScanNode tableScan, Metadata metadata, Session session, StatsProvider statsProvider)
    {
        return metadata.applyLimit(session, tableScan.getTable(), limit.getCount())
                .map(result -> {
                    PlanNode node = new TableScanNode(
                            tableScan.getId(),
                            result.getHandle(),
                            tableScan.getOutputSymbols(),
                            tableScan.getAssignments(),
                            tableScan.getEnforcedConstraint(),
                            deriveTableStatisticsForPushdown(statsProvider, session, result.isPrecalculateStatistics(), result.isLimitGuaranteed() ? limit : tableScan),
                            tableScan.isUpdateTarget(),
                            // table scan partitioning might have changed with new table handle
                            Optional.empty());

                    if (!result.isLimitGuaranteed()) {
                        node = new LimitNode(limit.getId(), node, limit.getCount(), limit.isPartial());
                    }

                    return node;
                });
    }

    public static Optional<PlanNode> pushSample(SampleNode sample, TableScanNode tableScan, Metadata metadata, Session session, StatsProvider statsProvider)
    {
        return metadata.applySample(session, tableScan.getTable(), getSamplingType(sample.getSampleType()), sample.getSampleRatio())
                .map(result -> new TableScanNode(
                        tableScan.getId(),
                        result.getHandle(),
                        tableScan.getOutputSymbols(),
                        tableScan.getAssignments(),
                        tableScan.getEnforcedConstraint(),
                        deriveTableStatisticsForPushdown(statsProvider, session, result.isPrecalculateStatistics(), sample),
                        tableScan.isUpdateTarget(),
                        // table scan partitioning might have changed with new table handle
                        Optional.empty()));
    }

    private static SampleType getSamplingType(SampleNode.Type sampleNodeType)
    {
        return switch (sampleNodeType) {
            case SYSTEM -> SampleType.SYSTEM;
            case BERNOULLI -> SampleType.BERNOULLI;
        };
    }

    public static Optional<PlanNode> pushTopN(
            TopNNode topNNode,
            TableScanNode tableScan,
            Metadata metadata,
            Session session,
            PlanNodeIdAllocator idAllocator,
            StatsProvider statsProvider)
    {
        long topNCount = topNNode.getCount();
        List<SortItem> sortItems = topNNode.getOrderingScheme().toSortItems();

        Map<String, ColumnHandle> assignments = tableScan.getAssignments()
                .entrySet().stream()
                .collect(toImmutableMap(entry -> entry.getKey().name(), Map.Entry::getValue));

        return metadata.applyTopN(session, tableScan.getTable(), topNCount, sortItems, assignments)
                .map(result -> {
                    PlanNode node = new TableScanNode(
                            idAllocator.getNextId(),
                            result.getHandle(),
                            tableScan.getOutputSymbols(),
                            tableScan.getAssignments(),
                            TupleDomain.all(),
                            deriveTableStatisticsForPushdown(statsProvider, session, result.isPrecalculateStatistics(), result.isTopNGuaranteed() ? topNNode : tableScan),
                            tableScan.isUpdateTarget(),
                            // table scan partitioning might have changed with new table handle
                            Optional.empty());

                    // If possible we are getting rid of TopN node.
                    //
                    // If we are operating in `SINGLE` step and connector
                    // TopN pushdown is guaranteed we are removing TopN node from plan altogether.

                    // For PARTIAL step it would be semantically correct to always drop TopN node from the plan, no matter if connector
                    // declares pushdown as guaranteed or not. But we decided to leave it in the plan for non-guaranteed pushdown, as there is no way
                    // to determine the size of output returned by connector. If connector pushdown support is very limited, and still a lot of data is returned
                    // after pushdown, removing PARTIAL TopN node would make query execution significantly more expensive.
                    //
                    // If we push down FINAL step of TopN node, it means its corresponding PARTIAL was already pushed down, so it is the same
                    // case as if the TopN was pushed down as a SINGLE phase.

                    if (!result.isTopNGuaranteed()) {
                        node = topNNode.replaceChildren(ImmutableList.of(node));
                    }
                    return node;
                });
    }
}
