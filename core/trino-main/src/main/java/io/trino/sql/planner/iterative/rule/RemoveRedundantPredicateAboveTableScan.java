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
package io.trino.sql.planner.iterative.rule;

import io.trino.Session;
import io.trino.matching.Capture;
import io.trino.matching.Captures;
import io.trino.matching.Pattern;
import io.trino.sql.PlannerContext;
import io.trino.sql.planner.TableScanPredicate;
import io.trino.sql.planner.iterative.Rule;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.ValuesNode;

import static io.trino.matching.Capture.newCapture;
import static io.trino.sql.planner.iterative.rule.PushPredicateIntoTableScan.filterIfNeeded;
import static io.trino.sql.planner.plan.Patterns.filter;
import static io.trino.sql.planner.plan.Patterns.source;
import static io.trino.sql.planner.plan.Patterns.tableScan;
import static java.util.Objects.requireNonNull;

public class RemoveRedundantPredicateAboveTableScan
        implements Rule<FilterNode>
{
    private static final Capture<TableScanNode> TABLE_SCAN = newCapture();

    private static final Pattern<FilterNode> PATTERN =
            filter().with(source().matching(
                    tableScan().capturedAs(TABLE_SCAN)
                            // avoid extra computations if table scan doesn't have any enforced predicate
                            .matching(node -> !node.getEnforcedConstraint().isAll())));

    private final PlannerContext plannerContext;

    public RemoveRedundantPredicateAboveTableScan(PlannerContext plannerContext)
    {
        this.plannerContext = requireNonNull(plannerContext, "plannerContext is null");
    }

    @Override
    public Pattern<FilterNode> getPattern()
    {
        return PATTERN;
    }

    @Override
    public Result apply(FilterNode filterNode, Captures captures, Context context)
    {
        Session session = context.getSession();
        TableScanNode node = captures.get(TABLE_SCAN);
        TableScanPredicate predicate = new TableScanPredicate(plannerContext, session, filterNode.getPredicate(), node);
        if (predicate.constraint().isNone()) {
            return Result.ofPlanNode(new ValuesNode(node.getId(), node.getOutputSymbols()));
        }
        if (!predicate.hasEnforcedConjunct()) {
            return Result.empty();
        }

        PlanNode result = filterIfNeeded(plannerContext, session, context.getSymbolAllocator(), filterNode, node, predicate.remainingPredicate());
        if (result instanceof FilterNode filter && filter.getPredicate().equals(filterNode.getPredicate())) {
            return Result.empty();
        }
        return Result.ofPlanNode(result);
    }
}
