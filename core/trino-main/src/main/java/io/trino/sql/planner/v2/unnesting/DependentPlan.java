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
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.sql.ir.Expression;
import io.trino.sql.planner.NodeAndMappings;
import io.trino.sql.planner.OrderingScheme;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.optimizations.SymbolMapper;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.PlanNode;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.UnaryOperator;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.sql.planner.v2.unnesting.BindingJoins.keyMapper;
import static java.util.Objects.requireNonNull;

/**
 * The rows that a part of a subquery returns for every binding of {@link SubqueryBindings}.
 * <p>
 * A binding that the subquery returns no rows for still matters, because an aggregation has a row for it.
 * {@link UnmatchedBindings} tells what the subquery returns for the bindings that nothing in the plan matches.
 *
 * @param plan returns the rows of all bindings together, with the binding they belong to
 * @param keys the columns with the binding, in the order of {@link SubqueryBindings#columns()}
 * @param nonNullKeys keys that are never null in the plan
 * @param ordering order in which the subquery returns the rows of one binding, for a limit above it. The plan
 *         itself is not sorted.
 * @param unmatched what the subquery returns for the bindings without rows of their own
 */
record DependentPlan(PlanNode plan, List<Symbol> keys, Set<Symbol> nonNullKeys, Optional<OrderingScheme> ordering, UnmatchedBindings unmatched)
{
    DependentPlan
    {
        requireNonNull(plan, "plan is null");
        keys = ImmutableList.copyOf(keys);
        nonNullKeys = ImmutableSet.copyOf(nonNullKeys);
        requireNonNull(ordering, "ordering is null");
        requireNonNull(unmatched, "unmatched is null");
    }

    DependentPlan(PlanNode plan, List<Symbol> keys, Set<Symbol> nonNullKeys)
    {
        this(plan, keys, nonNullKeys, Optional.empty(), new NoRows());
    }

    DependentPlan withPlan(PlanNode plan)
    {
        return new DependentPlan(plan, keys, nonNullKeys, ordering, unmatched);
    }

    DependentPlan withOrdering(Optional<OrderingScheme> ordering)
    {
        return new DependentPlan(plan, keys, nonNullKeys, ordering, unmatched);
    }

    /**
     * Replaces the outputs of the subquery.
     */
    DependentPlan project(Map<Symbol, Expression> outputs, UnnestingContext context)
    {
        return withPlan(context.project(plan, Assignments.builder()
                .putIdentities(hiddenColumns())
                .putAll(outputs)
                .build()));
    }

    /**
     * Returns the row that stands for a binding without rows, if there is one.
     */
    Optional<DefaultRow> defaultRow()
    {
        return unmatched instanceof DefaultRow defaultRow ? Optional.of(defaultRow) : Optional.empty();
    }

    /**
     * Returns a plan with exactly one row for each binding, so its rows have no order.
     */
    DependentPlan withDefaultRow(DefaultRow defaultRow)
    {
        checkState(padding().isEmpty(), "A plan with padding rows needs no default row");
        return new DependentPlan(plan, keys, nonNullKeys, Optional.empty(), defaultRow);
    }

    DependentPlan withoutDefaultRow()
    {
        checkState(padding().isEmpty(), "A plan with padding rows has no default row");
        return new DependentPlan(plan, keys, nonNullKeys, ordering, new NoRows());
    }

    /**
     * Returns what tells the rows of the subquery apart from padding rows, if the plan can have these.
     */
    Optional<Padding> padding()
    {
        return unmatched instanceof Padding padding ? Optional.of(padding) : Optional.empty();
    }

    DependentPlan withPadding(Padding padding)
    {
        checkState(defaultRow().isEmpty(), "A plan with a default row has no padding rows");
        return new DependentPlan(plan, keys, nonNullKeys, ordering, padding);
    }

    /**
     * Changes what is known about the padding rows, if the plan can have any.
     */
    DependentPlan mapPadding(UnaryOperator<Padding> mapper)
    {
        return padding().map(padding -> withPadding(mapper.apply(padding))).orElse(this);
    }

    /**
     * Gives new names to all symbols of the plan, which must not have a default row. The names of the outputs are then
     * free for what a node above computes from them. If a node gave a column a new value under its old name, passes that
     * replace a symbol by an equal one could mix them up.
     */
    Renamed withNewSymbols(List<Symbol> outputs, UnnestingContext context)
    {
        checkState(defaultRow().isEmpty(), "Expressions of the default row are not renamed");
        List<Symbol> columns = ImmutableSet.<Symbol>builder()
                .addAll(outputs)
                .addAll(hiddenColumns())
                .build()
                .asList();
        NodeAndMappings copy = context.withNewSymbols(plan, columns);
        SymbolMapper mapper = keyMapper(columns, copy.getFields());
        return new Renamed(
                new DependentPlan(
                        copy.getNode(),
                        mapper.map(keys),
                        mapSymbols(nonNullKeys, mapper),
                        ordering.map(mapper::map),
                        switch (unmatched) {
                            case Padding(Symbol present, boolean mayRepeat, Set<Symbol> nulls) -> new Padding(mapper.map(present), mayRepeat, mapSymbols(nulls, mapper));
                            case NoRows _, DefaultRow _ -> unmatched;
                        }),
                mapper);
    }

    private static Set<Symbol> mapSymbols(Set<Symbol> symbols, SymbolMapper mapper)
    {
        return symbols.stream()
                .map(mapper::map)
                .collect(toImmutableSet());
    }

    /**
     * @param mapper returns the new symbol of an output or a hidden column
     */
    record Renamed(DependentPlan dependent, SymbolMapper mapper) {}

    /**
     * Returns the columns of the plan that are no outputs of the subquery, but that nodes above still need.
     */
    Set<Symbol> hiddenColumns()
    {
        ImmutableSet.Builder<Symbol> columns = ImmutableSet.builder();
        columns.addAll(keys);
        padding().map(Padding::present).ifPresent(columns::add);
        ordering.ifPresent(scheme -> columns.addAll(scheme.orderBy()));
        defaultRow().flatMap(DefaultRow::rowNumber).ifPresent(columns::add);
        return columns.build();
    }

    /**
     * What the subquery returns for the bindings that nothing in the plan matches.
     */
    sealed interface UnmatchedBindings
            permits DefaultRow,
                    NoRows,
                    Padding {}

    /**
     * The subquery returns no rows for these bindings.
     */
    record NoRows()
            implements UnmatchedBindings {}

    /**
     * The subquery returns exactly one row for every binding, and this is the one for a binding that has none in the plan. An
     * aggregation without grouping keys returns a row for an empty input, and so does a scalar subquery. The row is added when
     * the outer query is joined with the plan, or earlier if a node of the subquery needs it.
     *
     * @param values the outputs of the subquery, as expressions over the keys and the columns of the source
     * @param source plan with one row that the values can read
     * @param rowNumber number of the row within its binding. A second row must fail the query. This is not part of the
     *         plan, because the plan can have bindings that the outer query does not have.
     */
    record DefaultRow(Map<Symbol, Expression> values, Optional<PlanNode> source, Optional<Symbol> rowNumber)
            implements UnmatchedBindings
    {
        DefaultRow
        {
            values = ImmutableMap.copyOf(values);
            requireNonNull(source, "source is null");
            requireNonNull(rowNumber, "rowNumber is null");
        }
    }

    /**
     * The subquery returns no rows for these bindings, but the plan has rows for them. The rows of {@link OuterRows} are never
     * joined again, so a padding row keeps a row of the outer query that has no match in the plan. There is at least one for
     * each binding that the subquery returns no rows for.
     *
     * @param present true in the rows that the subquery returns, and false or null in the padding rows
     * @param mayRepeat whether a binding can have a padding row next to other rows
     * @param nulls columns that are null in all padding rows
     */
    record Padding(Symbol present, boolean mayRepeat, Set<Symbol> nulls)
            implements UnmatchedBindings
    {
        Padding
        {
            requireNonNull(present, "present is null");
            nulls = ImmutableSet.copyOf(nulls);
        }

        Padding withMayRepeat(boolean mayRepeat)
        {
            return new Padding(present, mayRepeat, nulls);
        }

        Padding withNulls(Set<Symbol> nulls)
        {
            return new Padding(present, mayRepeat, nulls);
        }
    }
}
