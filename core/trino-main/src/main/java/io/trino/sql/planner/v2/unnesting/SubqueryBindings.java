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

import com.google.common.collect.ImmutableList;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.optimizations.SymbolMapper;
import io.trino.sql.planner.plan.PlanNode;

import java.util.List;

import static io.trino.sql.planner.v2.unnesting.BindingJoins.keyMapper;
import static java.util.Objects.requireNonNull;

/**
 * The bindings that a subquery runs for. A binding is one combination of values for the correlated columns, and a
 * subquery returns the same rows for all rows of the outer query with the same binding.
 */
sealed interface SubqueryBindings
        permits BindingDomain, OuterRows
{
    /**
     * Returns the columns of the outer query that the subquery reads.
     */
    List<Symbol> correlatedColumns();

    /**
     * Returns the columns that tell the bindings apart, in terms of the outer query. The {@link #correlatedColumns()} are
     * first, in the same order.
     */
    List<Symbol> columns();

    /**
     * Returns a plan with one row for each binding.
     *
     * @throws UnsupportedSubqueryException if there is no such plan, or if it was already used in another part of the
     *         subquery and cannot be read again
     */
    BindingPlan createPlan();

    /**
     * Returns the keys of a dependent plan that tell the bindings apart on their own.
     */
    default List<Symbol> identifyingKeys(List<Symbol> keys)
    {
        return keys;
    }

    /**
     * Returns a mapper from the columns of the outer query to the keys of a dependent plan.
     */
    default SymbolMapper mapper(List<Symbol> keys)
    {
        return keyMapper(correlatedColumns(), keys.subList(0, correlatedColumns().size()));
    }

    /**
     * A plan with one row for each binding.
     *
     * @param keys the columns of the binding, in the order of {@link #columns()}
     */
    record BindingPlan(PlanNode plan, List<Symbol> keys)
    {
        public BindingPlan
        {
            requireNonNull(plan, "plan is null");
            keys = ImmutableList.copyOf(keys);
        }
    }
}
