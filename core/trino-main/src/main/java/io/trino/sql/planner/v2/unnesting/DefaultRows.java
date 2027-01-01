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
import io.trino.sql.ir.Coalesce;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.IsNull;
import io.trino.sql.ir.Row;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolsExtractor;
import io.trino.sql.planner.optimizations.SymbolMapper;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.AggregationNode.Aggregation;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ValuesNode;
import io.trino.sql.planner.v2.unnesting.BindingJoins.Side;
import io.trino.sql.planner.v2.unnesting.DependentPlan.DefaultRow;
import io.trino.sql.planner.v2.unnesting.DependentPlan.Renamed;
import io.trino.sql.planner.v2.unnesting.SubqueryBindings.BindingPlan;

import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.collect.Iterables.concat;
import static com.google.common.collect.Sets.difference;
import static io.trino.metadata.GlobalFunctionCatalog.isBuiltinFunctionName;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.IrExpressions.constantNull;
import static io.trino.sql.ir.IrExpressions.ifExpression;
import static io.trino.sql.ir.IrExpressions.isConstantNull;
import static io.trino.sql.planner.plan.AggregationNode.globalAggregation;
import static io.trino.sql.planner.plan.AggregationNode.singleAggregation;
import static io.trino.sql.planner.plan.JoinType.LEFT;
import static io.trino.sql.planner.v2.unnesting.BindingJoins.crossJoin;
import static io.trino.sql.planner.v2.unnesting.BindingJoins.keyMapper;
import static io.trino.sql.planner.v2.unnesting.UnnestingContext.inline;
import static java.util.function.Function.identity;

/**
 * Computes the row that a subquery returns for the bindings without a row in its plan, and adds it to the plan.
 *
 * @see DefaultRow
 */
final class DefaultRows
{
    // Aggregations that return null for an empty input
    private static final Set<String> NULL_ON_EMPTY_INPUT = ImmutableSet.of(
            "any_value", "arbitrary", "array_agg", "avg", "bool_and", "bool_or", "every", "max", "max_by", "min", "min_by", "sum");
    private static final Set<String> ZERO_ON_EMPTY_INPUT = ImmutableSet.of("count", "count_if");

    private DefaultRows() {}

    /**
     * Returns the row of an aggregation without grouping keys for a binding without input.
     */
    static DefaultRow aggregateNoRows(Map<Symbol, Aggregation> aggregations, UnnestingContext context)
    {
        ImmutableMap.Builder<Symbol, Expression> values = ImmutableMap.builder();
        ImmutableMap.Builder<Symbol, Aggregation> otherAggregations = ImmutableMap.builder();
        aggregations.forEach((symbol, aggregation) -> findValueForEmptyInput(aggregation).ifPresentOrElse(
                value -> values.put(symbol, value),
                () -> otherAggregations.put(symbol, aggregation)));
        Map<Symbol, Aggregation> unknown = otherAggregations.buildOrThrow();
        if (unknown.isEmpty()) {
            return new DefaultRow(values.buildOrThrow(), Optional.empty(), Optional.empty());
        }
        EmptyInputResult emptyInput = aggregateEmptyInput(unknown, context);
        emptyInput.outputs().forEach((symbol, value) -> values.put(symbol, value.toSymbolReference()));
        return new DefaultRow(values.buildOrThrow(), Optional.of(emptyInput.plan()), Optional.empty());
    }

    private static Optional<Expression> findValueForEmptyInput(Aggregation aggregation)
    {
        if (!isBuiltinFunctionName(aggregation.getResolvedFunction().name())) {
            return Optional.empty();
        }
        String name = aggregation.getResolvedFunction().name().functionName();
        if (ZERO_ON_EMPTY_INPUT.contains(name)) {
            return Optional.of(new Constant(BIGINT, 0L));
        }
        if (NULL_ON_EMPTY_INPUT.contains(name)) {
            return Optional.of(constantNull(aggregation.getResolvedFunction().signature().getReturnType()));
        }
        return Optional.empty();
    }

    /**
     * Returns what aggregations return for no rows.
     */
    private static EmptyInputResult aggregateEmptyInput(Map<Symbol, Aggregation> aggregations, UnnestingContext context)
    {
        Set<Symbol> inputs = aggregations.values().stream()
                .flatMap(aggregation -> SymbolsExtractor.extractAll(aggregation).stream())
                .collect(toImmutableSet());
        SymbolMapper.Builder mapping = SymbolMapper.builder();
        ImmutableList.Builder<Symbol> newInputs = ImmutableList.builder();
        for (Symbol input : inputs) {
            Symbol newInput = context.symbolAllocator().newSymbol(input);
            mapping.put(input, newInput);
            newInputs.add(newInput);
        }
        SymbolMapper mapper = mapping.build();
        ImmutableMap.Builder<Symbol, Aggregation> newAggregations = ImmutableMap.builder();
        ImmutableMap.Builder<Symbol, Symbol> outputs = ImmutableMap.builder();
        aggregations.forEach((symbol, aggregation) -> {
            Symbol output = context.symbolAllocator().newSymbol(symbol);
            newAggregations.put(output, mapper.map(aggregation));
            outputs.put(symbol, output);
        });
        ValuesNode empty = inputs.isEmpty() ? new ValuesNode(context.nextId(), 0) : new ValuesNode(context.nextId(), newInputs.build());
        return new EmptyInputResult(
                singleAggregation(context.nextId(), empty, newAggregations.buildOrThrow(), globalAggregation()),
                outputs.buildOrThrow());
    }

    /**
     * @param plan returns one row
     * @param outputs the symbol in the plan for the output of each aggregation
     */
    private record EmptyInputResult(PlanNode plan, Map<Symbol, Symbol> outputs) {}

    /**
     * Returns the only row of each binding, and a row of nulls for one without rows. Two rows fail the query, but only
     * once they are joined with the outer query.
     *
     * @param outputs outputs of the subquery
     * @param isAtMostScalar whether it is known that the subquery returns at most one row
     */
    static DependentPlan requireSingleRow(DependentPlan source, List<Symbol> outputs, boolean isAtMostScalar, UnnestingContext context)
    {
        Map<Symbol, Expression> nulls = ImmutableSet.copyOf(outputs).stream()
                .collect(toImmutableMap(identity(), output -> constantNull(output.type())));
        if (isAtMostScalar) {
            return source.withDefaultRow(new DefaultRow(nulls, Optional.empty(), Optional.empty()));
        }
        Symbol rowNumber = context.symbolAllocator().newSymbol("row_number", BIGINT);
        // Two rows are enough to know that there are too many
        return source.withPlan(context.limitRows(source.plan(), source.keys(), 2, rowNumber))
                .withDefaultRow(new DefaultRow(nulls, Optional.empty(), Optional.of(rowNumber)));
    }

    /**
     * Returns the default row after a projection.
     */
    static DefaultRow project(DefaultRow defaultRow, Map<Symbol, Expression> outputs, UnnestingContext context)
    {
        return new DefaultRow(
                outputs.entrySet().stream()
                        .collect(toImmutableMap(Map.Entry::getKey, output -> context.evaluate(output.getValue(), defaultRow.values()))),
                defaultRow.source(),
                defaultRow.rowNumber());
    }

    /**
     * Returns whether a filter is known to drop the default row.
     */
    static boolean isDropped(DefaultRow defaultRow, Expression predicate, UnnestingContext context)
    {
        return defaultRow.rowNumber().isEmpty() &&
                context.evaluate(predicate, defaultRow.values()) instanceof Constant constant &&
                !TRUE.equals(constant);
    }

    /**
     * Returns a plan that has a row for every binding.
     *
     * @param outputs outputs of the subquery
     */
    static DependentPlan addToPlan(DependentPlan subquery, List<Symbol> outputs, BindingPlan bindingPlan, BindingDomain bindings, UnnestingContext context)
    {
        PlanNode plan = joinSingleRow(
                new Side(bindingPlan.plan(), bindingPlan.keys(), bindingPlan.keys()),
                subquery,
                outputs,
                bindings,
                TRUE,
                context);
        return new DependentPlan(plan, bindingPlan.keys(), ImmutableSet.of());
    }

    /**
     * Adds the only row that a subquery returns for each binding to the rows of a plan.
     *
     * @param subquery a plan with a {@link DefaultRow}
     * @param outputs outputs of the subquery to add
     * @param condition which rows to add the outputs for. The other rows get nulls.
     */
    static PlanNode joinSingleRow(Side input, DependentPlan subquery, Collection<Symbol> outputs, BindingDomain bindings, Expression condition, UnnestingContext context)
    {
        DefaultRow defaultRow = subquery.defaultRow().orElseThrow();
        SymbolMapper toInputKeys = keyMapper(subquery.keys(), input.keys());
        boolean isConditional = !condition.equals(TRUE);

        // A row that is missing has nulls after the join. Outputs that are null in this case need nothing else.
        Map<Symbol, Expression> replaced = new LinkedHashMap<>();
        for (Symbol output : outputs) {
            Expression value = toInputKeys.map(defaultRow.values().get(output));
            if (isConditional || !isConstantNull(value)) {
                replaced.put(output, value);
            }
        }

        // An output that is replaced keeps its name above the join, so it needs another name below
        Renamed renamedSubquery = subquery.withoutDefaultRow().withNewSymbols(
                ImmutableList.<Symbol>builder()
                        .addAll(outputs)
                        .addAll(defaultRow.rowNumber().stream().iterator())
                        .build(),
                context);
        DependentPlan source = renamedSubquery.dependent();
        SymbolMapper toRenamed = renamedSubquery.mapper();
        Assignments.Builder assignments = Assignments.builder();
        ImmutableList.Builder<Symbol> joinOutputs = ImmutableList.builder();
        assignments.putIdentities(source.keys());
        for (Symbol output : ImmutableSet.copyOf(outputs)) {
            Symbol renamed = toRenamed.map(output);
            Symbol name = replaced.containsKey(output) ? renamed : output;
            assignments.put(name, renamed.toSymbolReference());
            joinOutputs.add(name);
        }
        Optional<Symbol> rowNumber = defaultRow.rowNumber().map(toRenamed::map);
        rowNumber.ifPresent(symbol -> {
            assignments.putIdentity(symbol);
            joinOutputs.add(symbol);
        });
        Map<Symbol, Expression> values = new LinkedHashMap<>();
        if (!replaced.isEmpty()) {
            Symbol marker = context.symbolAllocator().newSymbol("has_row", BOOLEAN);
            assignments.put(marker, TRUE);
            joinOutputs.add(marker);
            replaced.forEach((output, missingValue) -> values.put(output, ifExpression(
                    new IsNull(marker.toSymbolReference()),
                    missingValue,
                    toRenamed.map(output).toSymbolReference())));
        }

        PlanNode result = BindingJoins.join(
                LEFT,
                input,
                new Side(context.project(source.plan(), assignments.build()), source.keys(), joinOutputs.build()),
                bindings,
                source.nonNullKeys(),
                ImmutableList.of(),
                TRUE,
                context);
        if (rowNumber.isPresent()) {
            Constant one = new Constant(BIGINT, 1L);
            result = context.filter(result, ifExpression(
                    context.comparison(EQUAL, new Coalesce(rowNumber.get().toSymbolReference(), one), one),
                    TRUE,
                    context.failForSecondRow()));
        }
        if (defaultRow.source().isPresent()) {
            result = crossJoin(result, defaultRow.source().get(), context);
        }

        if (isConditional) {
            Symbol matches = context.symbolAllocator().newSymbol("matches", BOOLEAN);
            result = context.append(result, ImmutableMap.of(matches, inline(values, condition)));
            values.replaceAll((output, value) -> ifExpression(matches.toSymbolReference(), value, constantNull(output.type())));
        }

        ImmutableSet<Symbol> resultSymbols = ImmutableSet.<Symbol>builder()
                .addAll(input.outputs())
                .addAll(outputs)
                .build();
        if (values.isEmpty()) {
            return context.restrictOutputs(result, resultSymbols);
        }
        return context.project(result, Assignments.builder()
                .putIdentities(difference(resultSymbols, values.keySet()))
                .putAll(values)
                .build());
    }

    /**
     * Adds the rows that the empty grouping sets of an aggregation return for bindings without any row. There can be
     * several of them, so they are no {@link DefaultRow}.
     *
     * @param aggregated the rows of the aggregation
     * @param outputs outputs of the aggregation
     */
    static DependentPlan addEmptyGroupingSets(
            AggregationNode node,
            Map<Symbol, Aggregation> aggregations,
            DependentPlan aggregated,
            List<Symbol> outputs,
            BindingPlan bindingPlan,
            BindingDomain bindings,
            UnnestingContext context)
    {
        Symbol groupId = node.getGroupIdSymbol()
                .orElseThrow(() -> new UnsupportedSubqueryException("Grouping sets without a group id"));

        // One row for each empty grouping set
        Symbol emptySetId = context.symbolAllocator().newSymbol(groupId);
        PlanNode emptySets = new ValuesNode(
                context.nextId(),
                ImmutableList.of(emptySetId),
                node.getGlobalGroupingSets().stream()
                        .sorted()
                        .map(id -> new Row(ImmutableList.of(new Constant(groupId.type(), (long) id))))
                        .collect(toImmutableList()));
        Map<Symbol, Symbol> defaults = new LinkedHashMap<>();
        defaults.put(groupId, emptySetId);
        if (!aggregations.isEmpty()) {
            EmptyInputResult emptyInput = aggregateEmptyInput(aggregations, context);
            emptySets = crossJoin(emptySets, emptyInput.plan(), context);
            defaults.putAll(emptyInput.outputs());
        }

        // Rows of the aggregation, and a row of nulls for the bindings that have none
        Renamed renamedAggregation = aggregated.withNewSymbols(outputs, context);
        DependentPlan source = renamedAggregation.dependent();
        Map<Symbol, Symbol> renamed = new LinkedHashMap<>();
        outputs.forEach(output -> renamed.put(output, renamedAggregation.mapper().map(output)));
        Symbol marker = context.symbolAllocator().newSymbol("has_row", BOOLEAN);
        PlanNode allBindings = BindingJoins.join(
                LEFT,
                new Side(bindingPlan.plan(), bindingPlan.keys(), bindingPlan.keys()),
                new Side(context.append(source.plan(), ImmutableMap.of(marker, TRUE)), source.keys(), ImmutableList.copyOf(concat(renamed.values(), ImmutableList.of(marker)))),
                bindings,
                source.nonNullKeys(),
                ImmutableList.of(),
                TRUE,
                context);

        Expression isMissing = new IsNull(marker.toSymbolReference());
        PlanNode joined = BindingJoins.joinOnFilter(LEFT, allBindings, emptySets, isMissing, context);
        Assignments.Builder assignments = Assignments.builder()
                .putIdentities(bindingPlan.keys());
        renamed.forEach((output, name) -> {
            Expression value = name.toSymbolReference();
            if (defaults.containsKey(output)) {
                value = ifExpression(isMissing, defaults.get(output).toSymbolReference(), value);
            }
            assignments.put(output, value);
        });
        return new DependentPlan(context.project(joined, assignments.build()), bindingPlan.keys(), ImmutableSet.of());
    }
}
