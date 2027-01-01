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

import io.trino.sql.planner.optimizations.QueryCardinalityUtil;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.rewrite.AggregationRewrites;

import java.util.Optional;
import java.util.function.UnaryOperator;

/**
 * Simplifies aggregations.
 */
final class AggregationCleanup
{
    private AggregationCleanup() {}

    static Optional<PlanNode> simplify(AggregationNode node, NormalizationContext context)
    {
        if (AggregationRewrites.isGroupedSingleAnyValue(node) && node.getSource() instanceof ProjectNode source) {
            Optional<PlanNode> result = AggregationRewrites.optimizeSingleAnyValue(node, source, context.symbolAllocator(), context.idAllocator());
            if (result.isPresent()) {
                return result;
            }
        }
        if (AggregationRewrites.isSingleDistinctAggregation(node)) {
            return AggregationRewrites.distinctToGroupBy(node, context.idAllocator());
        }
        return AggregationRewrites.pruneCountOverScalar(node, QueryCardinalityUtil::extractTotalCardinality, context.metadata(), context.session())
                .or(() -> AggregationRewrites.pruneOrderBy(node, context.metadata(), context.session()))
                .or(() -> node.getSource() instanceof ProjectNode source ? AggregationRewrites.simplifyCountOverConstant(node, source, true, context.metadata(), context.session()) : Optional.empty())
                .or(() -> node.producesDistinctRows() ? AggregationRewrites.removeRedundantDistinct(node, UnaryOperator.identity()) : Optional.empty());
    }

    /**
     * Reads one row to find out whether a subquery returns any. An uncorrelated EXISTS is planned as a global bool_or(true).
     */
    static Optional<PlanNode> limitExistsSource(AggregationNode node, NormalizationContext context)
    {
        if (!AggregationRewrites.isGlobalBoolOr(node) || !(node.getSource() instanceof ProjectNode project)) {
            return Optional.empty();
        }
        // The limit could have moved below a semi join, and would come back again and again
        if (LimitCleanup.isAlreadyLimited(project.getSource(), 1)) {
            return Optional.empty();
        }
        return AggregationRewrites.limitBoolOrSource(node, project, QueryCardinalityUtil::extractTotalCardinality, context.idAllocator());
    }
}
