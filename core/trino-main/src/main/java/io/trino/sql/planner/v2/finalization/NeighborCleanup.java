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
package io.trino.sql.planner.v2.finalization;

import com.google.common.collect.ImmutableList;
import io.trino.sql.planner.PartitioningScheme;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.AssignUniqueId;
import io.trino.sql.planner.plan.ExchangeNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;

import java.util.List;
import java.util.Optional;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.sql.planner.plan.ChildReplacer.replaceChildren;
import static io.trino.sql.planner.plan.ExchangeNode.Type.REPLICATE;
import static io.trino.sql.planner.v2.normalization.ProjectionCleanup.mergeProjections;

/**
 * Simplifies the neighbors that operators have in the chosen plan. The search looks at one operator at a time, and does
 * not see that one could absorb the next.
 */
final class NeighborCleanup
{
    private NeighborCleanup() {}

    static PlanNode cleanUp(PlanNode node)
    {
        PlanNode result = replaceChildren(node, node.getSources().stream()
                .map(NeighborCleanup::cleanUp)
                .collect(toImmutableList()));
        return switch (result) {
            case ProjectNode project -> mergeProjections(project);
            case ExchangeNode exchange -> assignUniqueIdAbove(exchange);
            default -> result;
        };
    }

    /**
     * Assigns a unique id to the rows after an exchange instead of before it. The exchange does not have to transfer the
     * ids, and the plan above can rely on the rows of an id being next to each other.
     */
    private static PlanNode assignUniqueIdAbove(ExchangeNode exchange)
    {
        if (exchange.getSources().size() != 1 || !(exchange.getSources().getFirst() instanceof AssignUniqueId assignUniqueId)) {
            return exchange;
        }
        Symbol id = assignUniqueId.getIdColumn();
        PartitioningScheme scheme = exchange.getPartitioningScheme();
        // The copies of a row have the same id. The rows of a merge must arrive in order, which only the exchange itself
        // takes care of. The readers of a shared read must all see the same ids.
        if (exchange.getType() == REPLICATE
                || scheme.isReplicateNullsAndAny()
                || exchange.getOrderingScheme().isPresent()
                || exchange.isSharedRead()
                || scheme.getPartitioning().getColumns().contains(id)) {
            return exchange;
        }
        ExchangeNode withoutId = new ExchangeNode(
                exchange.getId(),
                exchange.getType(),
                exchange.getScope(),
                new PartitioningScheme(
                        scheme.getPartitioning(),
                        without(scheme.getOutputLayout(), id),
                        scheme.isReplicateNullsAndAny(),
                        scheme.getBucketToPartition(),
                        scheme.getBucketCount(),
                        scheme.getPartitionCount()),
                ImmutableList.of(assignUniqueId.getSource()),
                ImmutableList.of(without(getOnlyElement(exchange.getInputs()), id)),
                Optional.empty());
        return assignUniqueId.replaceChildren(ImmutableList.of(assignUniqueIdAbove(withoutId)));
    }

    private static List<Symbol> without(List<Symbol> symbols, Symbol removed)
    {
        return symbols.stream()
                .filter(symbol -> !symbol.equals(removed))
                .collect(toImmutableList());
    }
}
