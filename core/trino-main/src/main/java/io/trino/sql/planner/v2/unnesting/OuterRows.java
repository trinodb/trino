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
import io.trino.sql.planner.NodeAndMappings;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.AssignUniqueId;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.v2.unnesting.SubqueryBindings.BindingPlan;

import java.util.List;
import java.util.Set;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.planner.v2.unnesting.BindingJoins.withoutColumns;
import static java.util.Objects.requireNonNull;

/**
 * The rows of the outer query as bindings, where each row is another one. The unnested subquery returns all columns of
 * the outer query itself, so it is the only place that reads the outer query, and nothing has to be joined with it. If a
 * row must not get lost, it stays in the plan next to what the subquery returns for it, see {@link PaddingRows}.
 */
final class OuterRows
        implements SubqueryBindings
{
    private final UnnestingContext context;
    private final PlanNode outerQuery;
    private final List<Symbol> correlatedColumns;
    private final List<Symbol> columns;
    private boolean read;

    OuterRows(PlanNode outerQuery, Set<Symbol> correlation, UnnestingContext context)
    {
        this.context = requireNonNull(context, "context is null");
        this.correlatedColumns = ImmutableList.copyOf(correlation);
        Symbol unique = context.symbolAllocator().newSymbol("unique", BIGINT);
        this.outerQuery = new AssignUniqueId(context.nextId(), outerQuery, unique);
        this.columns = ImmutableList.<Symbol>builder()
                .addAll(correlatedColumns)
                .addAll(withoutColumns(outerQuery.getOutputSymbols(), correlation))
                .add(unique)
                .build();
    }

    @Override
    public List<Symbol> correlatedColumns()
    {
        return correlatedColumns;
    }

    @Override
    public List<Symbol> columns()
    {
        return columns;
    }

    @Override
    public List<Symbol> identifyingKeys(List<Symbol> keys)
    {
        // The unique id is the last column
        return ImmutableList.of(keys.getLast());
    }

    /**
     * {@inheritDoc} It has the rows of the outer query. A second plan would have other ids for the same rows.
     */
    @Override
    public BindingPlan createPlan()
    {
        if (read) {
            throw new UnsupportedSubqueryException("Subquery needs the rows of the outer query more than once");
        }
        read = true;
        // The names of the columns are then free for what a node of the subquery computes from them
        NodeAndMappings renamed = context.withNewSymbols(outerQuery, columns);
        return new BindingPlan(renamed.getNode(), renamed.getFields());
    }
}
