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
import io.trino.sql.ir.IrExpressions.Comparison;
import io.trino.sql.ir.IsNull;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolsExtractor;
import io.trino.sql.planner.optimizations.SymbolMapper;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.AggregationNode.Aggregation;
import io.trino.sql.planner.plan.CorrelatedJoinNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.JoinNode.EquiJoinClause;
import io.trino.sql.planner.plan.JoinType;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.v2.unnesting.BindingJoins.Side;
import io.trino.sql.planner.v2.unnesting.DependentPlan.DefaultRow;
import io.trino.sql.planner.v2.unnesting.SubqueryBindings.BindingPlan;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterables.concat;
import static com.google.common.collect.Sets.union;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.ir.IrExpressions.canNonNullValuesCompareNull;
import static io.trino.sql.ir.IrExpressions.ifExpression;
import static io.trino.sql.ir.IrExpressions.matchComparison;
import static io.trino.sql.ir.IrUtils.combineConjuncts;
import static io.trino.sql.planner.DeterminismEvaluator.isDeterministic;
import static io.trino.sql.planner.plan.JoinType.FULL;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.plan.JoinType.RIGHT;
import static io.trino.sql.planner.v2.analysis.Correlations.findCorrelation;
import static io.trino.sql.planner.v2.analysis.Correlations.isCorrelated;
import static io.trino.sql.planner.v2.analysis.ValueIdentity.areValuesEqualToThemselves;

/**
 * Runs a subquery for a {@link BindingDomain}. The outer query is joined with the result afterwards. Neumann and Kemper
 * describe this in "Unnesting Arbitrary Queries" (BTW 2015).
 * <p>
 * If the subquery compares its own columns for equality with all columns of the binding, they replace the bindings,
 * and there is no join at all. Otherwise, each part of the subquery that depends on the bindings joins with a copy of them.
 * <p>
 * A binding without a match is not in the plan. If the subquery returns a row for it, this is a {@link DefaultRow}. The join
 * with the outer query adds it, unless a node of the subquery needs it earlier.
 */
final class BindingDomainPushDown
        extends DependentJoinPushDown
{
    private final BindingDomain bindings;

    /**
     * @param unnester plans the subqueries inside of this one
     */
    BindingDomainPushDown(SubqueryUnnester unnester, UnnestingContext context, BindingDomain bindings)
    {
        super(unnester, context, bindings);
        this.bindings = bindings;
    }

    @Override
    protected DependentPlan addDescribedRows(DependentPlan dependent, List<Symbol> outputs)
    {
        if (dependent.defaultRow().isEmpty()) {
            return dependent;
        }
        return DefaultRows.addToPlan(dependent, withoutCorrelation(outputs), bindings.createPlan(), bindings, context);
    }

    @Override
    protected DependentPlan joinBindings(List<Expression> predicates, PlanNode source)
    {
        return replaceBindings(predicates, source)
                .orElseGet(() -> {
                    BindingPlan bindingPlan = bindings.createPlan();
                    return joinMatches(bindingPlan, mapToKeys(predicates, bindingPlan.keys()), source);
                });
    }

    /**
     * Uses columns of the source as the binding, if the predicates require that they are equal to it.
     */
    private Optional<DependentPlan> replaceBindings(List<Expression> predicates, PlanNode source)
    {
        if (!bindings.isReplaceable()) {
            return Optional.empty();
        }
        Map<Symbol, Expression> replacements = new HashMap<>();
        ImmutableList.Builder<Expression> otherPredicates = ImmutableList.builder();
        for (Expression predicate : predicates) {
            Optional<Map.Entry<Symbol, Expression>> replacement = findReplacement(predicate)
                    .filter(entry -> !replacements.containsKey(entry.getKey()));
            replacement.ifPresent(entry -> replacements.put(entry.getKey(), entry.getValue()));
            // Some values, like rows with a null field, are not equal to themselves
            if (replacement.isEmpty() || !areValuesEqualToThemselves(replacement.get().getKey().type()) || canNonNullValuesCompareNull(replacement.get().getKey().type())) {
                otherPredicates.add(predicate);
            }
        }
        if (!replacements.keySet().containsAll(correlation)) {
            return Optional.empty();
        }

        // A null is not equal to anything, so these rows belong to no binding. A join on an equality drops them anyway.
        ImmutableList.Builder<Symbol> keys = ImmutableList.builder();
        ImmutableSet.Builder<Symbol> nonNullKeys = ImmutableSet.builder();
        ImmutableMap.Builder<Symbol, Expression> assignments = ImmutableMap.builder();
        ImmutableList.Builder<Expression> conjuncts = ImmutableList.builder();
        for (Symbol column : bindings.columns()) {
            Symbol key = context.symbolAllocator().newSymbol(column);
            keys.add(key);
            assignments.put(key, replacements.get(column));
            if (!bindings.isMatchedByEquality()) {
                conjuncts.add(context.isNotNull(key));
                nonNullKeys.add(key);
            }
        }
        SymbolMapper mapper = bindings.mapper(keys.build());
        otherPredicates.build().stream()
                .map(mapper::map)
                .forEach(conjuncts::add);
        return Optional.of(new DependentPlan(
                context.filter(context.append(source, assignments.buildOrThrow()), combineConjuncts(conjuncts.build())),
                keys.build(),
                nonNullKeys.build()));
    }

    private Optional<Map.Entry<Symbol, Expression>> findReplacement(Expression predicate)
    {
        if (!(matchComparison(predicate) instanceof Comparison.Equal(Expression left, Expression right))) {
            return Optional.empty();
        }
        return replacement(left, right).or(() -> replacement(right, left));
    }

    private Optional<Map.Entry<Symbol, Expression>> replacement(Expression column, Expression value)
    {
        if (column instanceof Reference reference && correlation.contains(Symbol.from(reference)) && !isCorrelated(value, correlation) && isDeterministic(value)) {
            return Optional.of(Map.entry(Symbol.from(reference), value));
        }
        return Optional.empty();
    }

    @Override
    protected DependentPlan pushThroughFilter(FilterNode node, boolean ordered)
    {
        DependentPlan source = push(node.getSource(), ordered);
        Expression predicate = bindings.mapper(source.keys()).map(node.getPredicate());
        if (source.defaultRow().isPresent()) {
            if (DefaultRows.isDropped(source.defaultRow().get(), predicate, context)) {
                source = source.withoutDefaultRow();
            }
            else {
                source = addDescribedRows(source, node.getSource().getOutputSymbols());
                predicate = bindings.mapper(source.keys()).map(node.getPredicate());
            }
        }
        return filterRows(source, predicate);
    }

    @Override
    protected DependentPlan project(DependentPlan source, Map<Symbol, Expression> outputs)
    {
        DependentPlan projected = source.project(outputs, context);
        return source.defaultRow()
                .map(defaultRow -> projected.withDefaultRow(DefaultRows.project(defaultRow, outputs, context)))
                .orElse(projected);
    }

    @Override
    protected DependentPlan pushThroughAggregation(AggregationNode node)
    {
        requireSingleStep(node);
        DependentPlan source = pushWithAllRows(node.getSource());
        Map<Symbol, Aggregation> aggregations = mapAggregations(node, source);
        DependentPlan result = aggregate(node, source, source.plan(), aggregations);
        if (!node.hasEmptyGroupingSet()) {
            return result;
        }
        if (node.getGroupingSetCount() == 1) {
            return result.withDefaultRow(DefaultRows.aggregateNoRows(aggregations, context));
        }
        List<Symbol> outputs = ImmutableSet.copyOf(withoutCorrelation(node.getOutputSymbols())).asList();
        return DefaultRows.addEmptyGroupingSets(node, aggregations, result, outputs, bindings.createPlan(), bindings, context);
    }

    @Override
    protected DependentPlan pushThroughJoin(JoinNode node)
    {
        JoinType type = node.getType();
        boolean rightCorrelated = correlatedNodes.isCorrelated(node.getRight());
        if (type == RIGHT || (type == INNER && !correlatedNodes.isCorrelated(node.getLeft()) && rightCorrelated)) {
            return pushThroughJoin(node.flipChildren());
        }

        // The keys stand for columns of the outer query, but these must be null in a row without a match
        if (type != INNER) {
            requireOwnColumns(node, node.getRightOutputSymbols());
        }
        if (type == FULL) {
            requireOwnColumns(node, node.getLeftOutputSymbols());
        }

        DependentPlan left = pushWithAllRows(node.getLeft());
        SymbolMapper leftMapper = bindings.mapper(left.keys());
        Optional<Expression> filter = node.getFilter().map(leftMapper::map);
        List<Symbol> leftOutputs = withKeys(withoutCorrelation(node.getLeftOutputSymbols()), left.keys());
        List<Symbol> rightOutputs = withoutCorrelation(node.getRightOutputSymbols());
        if (!rightCorrelated && type != FULL) {
            PlanNode join = new JoinNode(
                    context.nextId(),
                    type,
                    left.plan(),
                    unnester.rewrite(node.getRight()),
                    mapCriteria(node.getCriteria(), leftMapper, SymbolMapper.symbolMapper(ImmutableMap.of())),
                    leftOutputs,
                    rightOutputs,
                    false,
                    filter,
                    Optional.empty(),
                    Optional.empty(),
                    ImmutableMap.of(),
                    Optional.empty());
            return new DependentPlan(join, left.keys(), left.nonNullKeys());
        }

        DependentPlan right = push(node.getRight());
        if (type == INNER && right.defaultRow().isPresent()) {
            // Every row of the left side matches the only row of the right side
            PlanNode joined = DefaultRows.joinSingleRow(
                    new Side(left.plan(), left.keys(), left.plan().getOutputSymbols()),
                    right,
                    withoutCorrelation(node.getRight().getOutputSymbols()),
                    bindings,
                    TRUE,
                    context);
            // The columns of both sides are now next to the keys of the left side
            Expression condition = combineConditions(mapCriteria(node.getCriteria(), leftMapper, leftMapper), filter);
            return new DependentPlan(context.filter(joined, condition), left.keys(), left.nonNullKeys());
        }
        right = addDescribedRows(right, node.getRight().getOutputSymbols());
        List<EquiJoinClause> criteria = mapCriteria(node.getCriteria(), leftMapper, bindings.mapper(right.keys()));
        Set<Symbol> nonNullKeys = ImmutableSet.copyOf(union(left.nonNullKeys(), right.nonNullKeys()));
        if (type == FULL) {
            return joinFully(left, right, leftOutputs, rightOutputs, nonNullKeys, criteria, filter);
        }
        PlanNode join = BindingJoins.join(
                type,
                new Side(left.plan(), left.keys(), leftOutputs),
                new Side(right.plan(), right.keys(), rightOutputs),
                bindings,
                nonNullKeys,
                criteria,
                filter.orElse(TRUE),
                context);
        return new DependentPlan(join, left.keys(), left.nonNullKeys());
    }

    private DependentPlan joinFully(
            DependentPlan left,
            DependentPlan right,
            List<Symbol> leftOutputs,
            List<Symbol> rightOutputs,
            Set<Symbol> nonNullKeys,
            List<EquiJoinClause> criteria,
            Optional<Expression> filter)
    {
        Symbol marker = context.symbolAllocator().newSymbol("has_left", BOOLEAN);
        PlanNode join = BindingJoins.join(
                FULL,
                new Side(context.append(left.plan(), ImmutableMap.of(marker, TRUE)), left.keys(), ImmutableList.copyOf(concat(leftOutputs, ImmutableList.of(marker)))),
                new Side(right.plan(), right.keys(), withKeys(rightOutputs, right.keys())),
                bindings,
                nonNullKeys,
                criteria,
                filter.orElse(TRUE),
                context);

        // A row without a match only has the binding of its own side
        ImmutableList.Builder<Symbol> keys = ImmutableList.builder();
        ImmutableMap.Builder<Symbol, Expression> assignments = ImmutableMap.builder();
        for (int i = 0; i < left.keys().size(); i++) {
            Symbol leftKey = left.keys().get(i);
            Symbol key = context.symbolAllocator().newSymbol(leftKey);
            keys.add(key);
            assignments.put(key, ifExpression(new IsNull(marker.toSymbolReference()), right.keys().get(i).toSymbolReference(), leftKey.toSymbolReference()));
        }
        return new DependentPlan(context.append(join, assignments.buildOrThrow()), keys.build(), ImmutableSet.of());
    }

    private static List<EquiJoinClause> mapCriteria(List<EquiJoinClause> criteria, SymbolMapper left, SymbolMapper right)
    {
        return criteria.stream()
                .map(clause -> new EquiJoinClause(left.map(clause.getLeft()), right.map(clause.getRight())))
                .collect(toImmutableList());
    }

    @Override
    protected DependentPlan pushThroughCorrelatedJoin(CorrelatedJoinNode node)
    {
        Set<Symbol> inputColumns = ImmutableSet.copyOf(node.getInput().getOutputSymbols());
        if (findCorrelation(node.getSubquery(), inputColumns).isEmpty()) {
            // Only depends on queries further out, so this is a normal join. Its condition can read their columns, which a
            // join node does not allow.
            if (node.getType() == INNER) {
                return push(context.filter(BindingJoins.crossJoin(node.getInput(), node.getSubquery(), context), node.getFilter()));
            }
            if (node.getType() == FULL || isCorrelated(node.getFilter(), correlation)) {
                throw new UnsupportedSubqueryException("Correlated join of type " + node.getType());
            }
            return pushThroughJoin(new JoinNode(
                    context.nextId(),
                    node.getType(),
                    node.getInput(),
                    node.getSubquery(),
                    ImmutableList.of(),
                    node.getInput().getOutputSymbols(),
                    node.getSubquery().getOutputSymbols(),
                    false,
                    Optional.of(node.getFilter()),
                    Optional.empty(),
                    Optional.empty(),
                    ImmutableMap.of(),
                    Optional.empty()));
        }
        Set<Symbol> read = ImmutableSet.<Symbol>builder()
                .addAll(findCorrelation(node.getSubquery(), correlation))
                .addAll(SymbolsExtractor.extractAll(node.getFilter()))
                .build();
        return pushThroughInput(
                pushWithAllRows(node.getInput()),
                node.getSubquery(),
                read,
                input -> unnester.unnestJoin(input, node.getSubquery(), node.getType(), node.getFilter()));
    }

    @Override
    protected DependentPlan requireSingleRow(DependentPlan source, List<Symbol> outputs, boolean isAtMostScalar)
    {
        return DefaultRows.requireSingleRow(source, outputs, isAtMostScalar, context);
    }
}
