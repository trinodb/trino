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

import io.trino.spi.predicate.TupleDomain;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.ValuesNode;

import java.util.List;
import java.util.Set;

import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;

/**
 * Finds the columns that a side of a join reads from tables or literal rows.
 */
public final class StoredColumns
{
    private StoredColumns() {}

    /**
     * Returns the leaf nodes of the join side that read stored columns
     */
    public static List<PlanNode> storedTables(PlanNode joinSide)
    {
        return searchFrom(joinSide)
                .whereIsInstanceOfAny(TableScanNode.class, ValuesNode.class)
                .findAll();
    }

    /**
     * Returns the part of the domains that filters columns the join side reads from tables or literal rows.
     * A column computed below the join, such as a cast in a view, gets no filter. The filter would be rewritten to one on
     * the computation. That can be wrong when it is copied through the equality of a join below, because equal values can
     * have different casts, and it usually has no row count estimate, which disables join reordering.
     * A table column without statistics has no estimate either, but it does get its filter, because reading fewer rows
     * usually matters more. A filter written in the query has the same effect.
     */
    public static TupleDomain<Symbol> storedColumnDomains(TupleDomain<Symbol> domains, PlanNode joinSide)
    {
        if (domains.isNone() || domains.isAll()) {
            return TupleDomain.all();
        }
        // Joins and identity projections keep the symbol that the leaf node assigned to a column
        Set<Symbol> storedColumns = storedTables(joinSide).stream()
                .flatMap(leaf -> leaf.getOutputSymbols().stream())
                .collect(toImmutableSet());
        // A filter that only excludes nulls removes too few rows to be worth evaluating
        return domains.filter((symbol, domain) -> storedColumns.contains(symbol) && !domain.getValues().isAll());
    }
}
