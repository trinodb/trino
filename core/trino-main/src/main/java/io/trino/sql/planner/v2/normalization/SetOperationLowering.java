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

import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.ExceptNode;
import io.trino.sql.planner.plan.IntersectNode;
import io.trino.sql.planner.plan.OffsetNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.SetOperationNode;
import io.trino.sql.planner.plan.UnionNode;
import io.trino.sql.planner.rewrite.SetOperationRewrites;

import java.util.List;
import java.util.Optional;
import java.util.function.UnaryOperator;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.sql.planner.plan.ChildReplacer.replaceChildren;

/**
 * Replaces the set operations and offsets, which the engine has no operators for.
 * <p>
 * Limits move through an offset, so this has to run after they are pushed down.
 */
final class SetOperationLowering
{
    private SetOperationLowering() {}

    static PlanNode lower(PlanNode plan, PlanSimplifier simplifier, NormalizationContext context)
    {
        PlanNode node = mergeNested(plan);
        List<PlanNode> sources = node.getSources().stream()
                .map(source -> lower(source, simplifier, context))
                .collect(toImmutableList());
        node = replaceChildren(node, sources);
        return simplifier.simplify(implement(node, context).orElse(node));
    }

    /**
     * Merges an operation with the same operations below it, while those are still there
     */
    private static PlanNode mergeNested(PlanNode node)
    {
        PlanNode current = node;
        while (true) {
            Optional<PlanNode> merged = switch (current) {
                case AggregationNode aggregation when aggregation.producesDistinctRows() && aggregation.getSource() instanceof SetOperationNode -> SetOperationRewrites.pruneDistinct(aggregation, UnaryOperator.identity());
                case UnionNode union -> SetOperationRewrites.mergeUnion(union, UnaryOperator.identity());
                case IntersectNode intersect -> SetOperationRewrites.mergeIntersect(intersect, UnaryOperator.identity());
                case ExceptNode except -> SetOperationRewrites.mergeExcept(except, UnaryOperator.identity());
                default -> Optional.empty();
            };
            if (merged.isEmpty()) {
                return current;
            }
            current = merged.get();
        }
    }

    private static Optional<PlanNode> implement(PlanNode node, NormalizationContext context)
    {
        return switch (node) {
            case IntersectNode intersect -> intersect.isDistinct() ?
                    SetOperationRewrites.implementIntersectDistinct(intersect, context.metadata(), context.session(), context.symbolAllocator(), context.idAllocator()) :
                    SetOperationRewrites.implementIntersectAll(intersect, context.metadata(), context.session(), context.symbolAllocator(), context.idAllocator());
            case ExceptNode except -> except.isDistinct() ?
                    SetOperationRewrites.implementExceptDistinct(except, context.metadata(), context.session(), context.symbolAllocator(), context.idAllocator()) :
                    SetOperationRewrites.implementExceptAll(except, context.metadata(), context.session(), context.symbolAllocator(), context.idAllocator());
            case OffsetNode offset -> Optional.of(LimitLowering.implementOffset(offset, context));
            default -> Optional.empty();
        };
    }
}
