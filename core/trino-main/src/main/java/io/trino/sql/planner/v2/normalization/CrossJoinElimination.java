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

import com.google.common.collect.ImmutableList;
import io.trino.sql.planner.DeterminismEvaluator;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.SimplePlanRewriter;

import java.util.Optional;

import static io.trino.SystemSessionProperties.getJoinReorderingStrategy;
import static io.trino.sql.planner.OptimizerConfig.JoinReorderingStrategy.NONE;
import static io.trino.sql.planner.optimizations.joins.CrossJoins.eliminateCrossJoinsKeepingRandomFilters;
import static io.trino.sql.planner.plan.ChildReplacer.replaceChildren;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static java.util.Objects.requireNonNull;

/**
 * Joins the tables of a query in an order that does not need a cross join, if there is one. Queries that list their
 * tables in {@code FROM} and join them in {@code WHERE} often start with tables that have no condition in common.
 * <p>
 * The search finds such an order by itself. It does not look at all joins of a query if there are too many of them
 * though, and the session can ask to keep their order.
 */
final class CrossJoinElimination
{
    private CrossJoinElimination() {}

    static PlanNode apply(PlanNode plan, PlanSimplifier simplifier, NormalizationContext context)
    {
        if (getJoinReorderingStrategy(context.session()) == NONE) {
            return plan;
        }
        PlanNode result = SimplePlanRewriter.rewriteWith(new Rewriter(context.idAllocator()), plan, false);
        if (result == plan) {
            return plan;
        }
        // The conditions that are not equalities of two columns are above the new joins
        result = PredicatePlacement.placePredicates(result, simplifier, context);
        return ColumnPruner.pruneColumns(result, context);
    }

    /**
     * The context tells whether the inputs of the join above are known to be in the right order.
     */
    private static class Rewriter
            extends SimplePlanRewriter<Boolean>
    {
        private final PlanNodeIdAllocator idAllocator;

        private Rewriter(PlanNodeIdAllocator idAllocator)
        {
            this.idAllocator = requireNonNull(idAllocator, "idAllocator is null");
        }

        @Override
        protected PlanNode visitPlan(PlanNode node, RewriteContext<Boolean> context)
        {
            return context.defaultRewrite(node, false);
        }

        @Override
        public PlanNode visitJoin(JoinNode node, RewriteContext<Boolean> context)
        {
            boolean isInnerJoin = node.getType() == INNER;
            // A join with a random condition is a single input of the join above
            boolean isInOrder = context.get() && isInnerJoin && node.getFilter().stream().allMatch(DeterminismEvaluator::isDeterministic);
            if (!isInOrder) {
                Optional<PlanNode> reordered = eliminateCrossJoinsKeepingRandomFilters(node, idAllocator);
                if (reordered.isPresent()) {
                    return context.rewrite(reordered.get(), false);
                }
            }
            // The order starts with the inputs of the left join, so they are in order too. Those of the right join may not be.
            return replaceChildren(node, ImmutableList.of(
                    context.rewrite(node.getLeft(), isInnerJoin),
                    context.rewrite(node.getRight(), false)));
        }
    }
}
