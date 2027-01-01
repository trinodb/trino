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
package io.trino.sql.planner.v2.cascades.rule;

import com.google.common.collect.ImmutableList;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.v2.cascades.ImplementationRule;
import io.trino.sql.planner.v2.cascades.Match;
import io.trino.sql.planner.v2.cascades.RuleContext;
import io.trino.sql.planner.v2.cascades.cost.InputGoalDeriver;
import io.trino.sql.planner.v2.cascades.operator.LogicalAggregation;
import io.trino.sql.planner.v2.cascades.operator.LogicalDistinctLimit;
import io.trino.sql.planner.v2.cascades.operator.LogicalFilter;
import io.trino.sql.planner.v2.cascades.operator.LogicalGroupId;
import io.trino.sql.planner.v2.cascades.operator.LogicalJoin;
import io.trino.sql.planner.v2.cascades.operator.LogicalLimit;
import io.trino.sql.planner.v2.cascades.operator.LogicalMarkIn;
import io.trino.sql.planner.v2.cascades.operator.LogicalOpaque;
import io.trino.sql.planner.v2.cascades.operator.LogicalOpaqueLeaf;
import io.trino.sql.planner.v2.cascades.operator.LogicalOperator;
import io.trino.sql.planner.v2.cascades.operator.LogicalOutput;
import io.trino.sql.planner.v2.cascades.operator.LogicalProject;
import io.trino.sql.planner.v2.cascades.operator.LogicalSecurityBarrier;
import io.trino.sql.planner.v2.cascades.operator.LogicalSpatialJoin;
import io.trino.sql.planner.v2.cascades.operator.LogicalTableScan;
import io.trino.sql.planner.v2.cascades.operator.LogicalTableWriter;
import io.trino.sql.planner.v2.cascades.operator.LogicalTopN;
import io.trino.sql.planner.v2.cascades.operator.LogicalTopNRanking;
import io.trino.sql.planner.v2.cascades.operator.LogicalUnion;
import io.trino.sql.planner.v2.cascades.operator.LogicalValues;
import io.trino.sql.planner.v2.cascades.operator.PhysicalAggregation;
import io.trino.sql.planner.v2.cascades.operator.PhysicalDistinctLimit;
import io.trino.sql.planner.v2.cascades.operator.PhysicalExchangeTableWriter;
import io.trino.sql.planner.v2.cascades.operator.PhysicalExchangeUnion;
import io.trino.sql.planner.v2.cascades.operator.PhysicalFilter;
import io.trino.sql.planner.v2.cascades.operator.PhysicalGroupId;
import io.trino.sql.planner.v2.cascades.operator.PhysicalHashJoin;
import io.trino.sql.planner.v2.cascades.operator.PhysicalLimit;
import io.trino.sql.planner.v2.cascades.operator.PhysicalMarkIn;
import io.trino.sql.planner.v2.cascades.operator.PhysicalOpaque;
import io.trino.sql.planner.v2.cascades.operator.PhysicalOpaqueLeaf;
import io.trino.sql.planner.v2.cascades.operator.PhysicalOperator;
import io.trino.sql.planner.v2.cascades.operator.PhysicalOutput;
import io.trino.sql.planner.v2.cascades.operator.PhysicalProject;
import io.trino.sql.planner.v2.cascades.operator.PhysicalSecurityBarrier;
import io.trino.sql.planner.v2.cascades.operator.PhysicalSpatialJoin;
import io.trino.sql.planner.v2.cascades.operator.PhysicalTableScan;
import io.trino.sql.planner.v2.cascades.operator.PhysicalTableWriter;
import io.trino.sql.planner.v2.cascades.operator.PhysicalTopN;
import io.trino.sql.planner.v2.cascades.operator.PhysicalTopNRanking;
import io.trino.sql.planner.v2.cascades.operator.PhysicalUnion;
import io.trino.sql.planner.v2.cascades.operator.PhysicalValues;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Distributed;
import io.trino.sql.planner.v2.cascades.property.DistributionSpec.Source;

import java.util.List;

/**
 * Adds the physical operators that run a logical operator.
 * <p>
 * This is a simple translation, because everything that depends on what a consumer wants, such as
 * how to distribute a join, is decided by the search, see {@link InputGoalDeriver}.
 */
final class ImplementLogicalOperator
        implements ImplementationRule<LogicalOperator>
{
    @Override
    public Class<LogicalOperator> operatorType()
    {
        return LogicalOperator.class;
    }

    @Override
    public List<PhysicalOperator> apply(Match<LogicalOperator> match, RuleContext context)
    {
        return switch (match.operator()) {
            case LogicalTableScan(TableScanNode node) -> ImmutableList.of(new PhysicalTableScan(node, node.isUseConnectorNodePartitioning() ? new Distributed() : new Source()));
            case LogicalValues values -> ImmutableList.of(new PhysicalValues(values));
            case LogicalFilter filter -> ImmutableList.of(new PhysicalFilter(filter));
            case LogicalSecurityBarrier barrier -> ImmutableList.of(new PhysicalSecurityBarrier(barrier));
            case LogicalProject project -> ImmutableList.of(new PhysicalProject(project));
            case LogicalJoin join -> ImmutableList.of(new PhysicalHashJoin(join));
            case LogicalMarkIn markIn -> ImmutableList.of(new PhysicalMarkIn(markIn));
            case LogicalSpatialJoin join -> ImmutableList.of(new PhysicalSpatialJoin(join));
            case LogicalAggregation aggregation -> ImmutableList.of(new PhysicalAggregation(aggregation));
            case LogicalTopN topN -> ImmutableList.of(new PhysicalTopN(topN));
            case LogicalLimit limit -> ImmutableList.of(new PhysicalLimit(limit));
            case LogicalUnion union -> ImmutableList.of(new PhysicalUnion(union), new PhysicalExchangeUnion(union));
            case LogicalOutput output -> ImmutableList.of(new PhysicalOutput(output));
            case LogicalTableWriter writer when writer.exchange().isEmpty() -> ImmutableList.of(new PhysicalTableWriter(writer));
            case LogicalTableWriter writer when writer.acceptedDistribution().isEmpty() -> ImmutableList.of(new PhysicalExchangeTableWriter(writer));
            case LogicalTableWriter writer -> ImmutableList.of(new PhysicalTableWriter(writer), new PhysicalExchangeTableWriter(writer));
            case LogicalGroupId groupId -> ImmutableList.of(new PhysicalGroupId(groupId));
            case LogicalTopNRanking ranking -> ImmutableList.of(new PhysicalTopNRanking(ranking));
            case LogicalDistinctLimit limit -> ImmutableList.of(new PhysicalDistinctLimit(limit));
            case LogicalOpaque opaque -> ImmutableList.of(new PhysicalOpaque(opaque));
            case LogicalOpaqueLeaf leaf -> ImmutableList.of(new PhysicalOpaqueLeaf(leaf));
        };
    }
}
