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
package io.trino.sql.planner.v2.unnesting;

import com.google.common.collect.ImmutableSet;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.PlanNode;

import java.util.IdentityHashMap;
import java.util.Map;
import java.util.Set;

import static io.trino.sql.planner.v2.analysis.Correlations.isCorrelatedAtRoot;

/**
 * Tells which nodes of a subquery read columns of the outer query, themselves or in a node below them. A walk down the
 * subquery asks this at every node, so the answers are kept.
 */
final class CorrelatedNodes
{
    private final Set<Symbol> columns;
    private final Map<PlanNode, Boolean> correlated = new IdentityHashMap<>();

    CorrelatedNodes(Set<Symbol> columns)
    {
        this.columns = ImmutableSet.copyOf(columns);
    }

    /**
     * Returns the columns of the outer query.
     */
    Set<Symbol> columns()
    {
        return columns;
    }

    boolean isCorrelated(PlanNode node)
    {
        Boolean known = correlated.get(node);
        if (known != null) {
            return known;
        }
        boolean result = isCorrelatedAtRoot(node, columns) || node.getSources().stream().anyMatch(this::isCorrelated);
        correlated.put(node, result);
        return result;
    }
}
