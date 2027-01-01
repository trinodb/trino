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
package io.trino.sql.planner.v2.normalization;

import io.trino.Session;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.DistinctLimitNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.LimitNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.SampleNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.TopNNode;
import io.trino.sql.planner.rewrite.AggregationIntoTableScan;
import io.trino.sql.planner.rewrite.JoinIntoTableScan;
import io.trino.sql.planner.rewrite.PredicateIntoTableScan;
import io.trino.sql.planner.rewrite.ProjectionIntoTableScan;
import io.trino.sql.planner.rewrite.RowsIntoTableScan;

import java.util.Optional;
import java.util.function.UnaryOperator;

import static io.trino.SystemSessionProperties.isAllowPushdownIntoConnectors;
import static io.trino.sql.planner.plan.SampleNode.Type.SYSTEM;
import static io.trino.sql.planner.v2.analysis.SecurityBarriers.isSecurityBarrier;
import static java.util.Objects.requireNonNull;

/**
 * Offers the operators directly above a table scan to the connector, which can do their work while it reads the table.
 * <p>
 * Every method returns the plan with the part that is left for the engine, or empty if the connector takes nothing.
 */
final class ConnectorPushdown
{
    private final NormalizationContext context;
    private final Session session;
    private final boolean allowed;

    ConnectorPushdown(NormalizationContext context)
    {
        this.context = requireNonNull(context, "context is null");
        this.session = context.session();
        this.allowed = isAllowPushdownIntoConnectors(session);
    }

    Optional<PlanNode> pushFilter(FilterNode filter, TableScanNode tableScan)
    {
        if (!allowed) {
            return Optional.empty();
        }
        return TablePredicates.pushFilter(filter, tableScan, context);
    }

    /**
     * Tells the table scan which values can pass a filter that is further up.
     */
    Optional<PlanNode> deriveConstraint(FilterNode filter)
    {
        // The connector would evaluate the expressions of the projection for the rows that a security barrier below it hides
        if (!allowed || (filter.getSource() instanceof ProjectNode project && isSecurityBarrier(project.getSource()))) {
            return Optional.empty();
        }
        return PredicateIntoTableScan.deriveConstraint(
                filter,
                UnaryOperator.identity(),
                PredicatePlacement::isInliningCandidate,
                context.plannerContext(),
                session,
                context.statsProvider(),
                context::tableProperties);
    }

    Optional<PlanNode> pushProjection(ProjectNode project, TableScanNode tableScan)
    {
        if (!allowed) {
            return Optional.empty();
        }
        return ProjectionIntoTableScan.pushProjection(
                project,
                tableScan,
                context.plannerContext(),
                session,
                context.symbolAllocator(),
                context.idAllocator(),
                context.scalarStatsCalculator(),
                context::tableProperties,
                context.expressions()::fromConnector);
    }

    Optional<PlanNode> pushAggregation(AggregationNode aggregation)
    {
        if (!allowed || !(aggregation.getSource() instanceof TableScanNode tableScan) || !AggregationIntoTableScan.canPushAggregation(aggregation)) {
            return Optional.empty();
        }
        return AggregationIntoTableScan.pushAggregation(
                aggregation,
                tableScan,
                aggregation.getAggregations(),
                aggregation.getGroupingKeys(),
                context.metadata(),
                session,
                context.symbolAllocator(),
                context.idAllocator(),
                context.statsProvider(),
                context.expressions()::fromConnector);
    }

    Optional<PlanNode> pushDistinctLimit(DistinctLimitNode distinctLimit)
    {
        if (!allowed || !(distinctLimit.getSource() instanceof TableScanNode tableScan)) {
            return Optional.empty();
        }
        return AggregationIntoTableScan.pushDistinctLimit(
                distinctLimit,
                tableScan,
                context.metadata(),
                session,
                context.symbolAllocator(),
                context.idAllocator(),
                context.statsProvider(),
                context.expressions()::fromConnector);
    }

    Optional<PlanNode> pushLimit(LimitNode limit)
    {
        if (!allowed || !(limit.getSource() instanceof TableScanNode tableScan) || limit.isWithTies() || limit.requiresPreSortedInputs()) {
            return Optional.empty();
        }
        return RowsIntoTableScan.pushLimit(limit, tableScan, context.metadata(), session, context.statsProvider());
    }

    Optional<PlanNode> pushTopN(TopNNode topN)
    {
        if (!allowed || !(topN.getSource() instanceof TableScanNode tableScan)) {
            return Optional.empty();
        }
        return RowsIntoTableScan.pushTopN(topN, tableScan, context.metadata(), session, context.idAllocator(), context.statsProvider());
    }

    /**
     * Only a system sample chooses whole splits, which a connector can do.
     */
    Optional<PlanNode> pushSample(SampleNode sample)
    {
        if (!allowed || !(sample.getSource() instanceof TableScanNode tableScan) || sample.getSampleType() != SYSTEM) {
            return Optional.empty();
        }
        return RowsIntoTableScan.pushSample(sample, tableScan, context.metadata(), session, context.statsProvider());
    }

    Optional<PlanNode> pushJoin(JoinNode join)
    {
        if (!allowed || !(join.getLeft() instanceof TableScanNode left) || !(join.getRight() instanceof TableScanNode right)) {
            return Optional.empty();
        }
        return JoinIntoTableScan.pushJoin(join, left, right, context.metadata(), session, context.idAllocator(), context.statsProvider());
    }
}
