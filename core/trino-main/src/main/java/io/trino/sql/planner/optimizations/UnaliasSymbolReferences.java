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
package io.trino.sql.planner.optimizations;

import io.trino.sql.planner.plan.PlanNode;

import static io.trino.sql.planner.rewrite.SymbolUnaliasing.unaliasSymbolsKeepingNodes;
import static io.trino.sql.planner.v2.V2OptimizerSessionProperties.isV2OptimizerEnabled;

/**
 * Re-maps symbol references that are just aliases of each other (e.g., due to projections like {@code $0 := $1})
 * <p>
 * E.g.,
 * <p>
 * {@code Output[$0, $1] -> Project[$0 := $2, $1 := $3 * 100] -> Aggregate[$2, $3 := sum($4)] -> ...}
 * <p>
 * gets rewritten as
 * <p>
 * {@code Output[$2, $1] -> Project[$2, $1 := $3 * 100] -> Aggregate[$2, $3 := sum($4)] -> ...}
 */
public class UnaliasSymbolReferences
        implements PlanOptimizer
{
    @Override
    public PlanNode optimize(PlanNode plan, Context context)
    {
        // Only for the V2 optimizer, the planner gives other names to the columns of an outer query that a subquery returns.
        // The default optimizer still plans some of these queries.
        return unaliasSymbolsKeepingNodes(plan, isV2OptimizerEnabled(context.session()));
    }
}
