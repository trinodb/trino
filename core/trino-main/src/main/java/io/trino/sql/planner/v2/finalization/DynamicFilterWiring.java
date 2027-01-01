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
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Maps;
import com.google.common.collect.Streams;
import io.trino.Session;
import io.trino.metadata.FunctionPreimages;
import io.trino.metadata.OperatorNotFoundException;
import io.trino.operator.RetryPolicy;
import io.trino.spi.type.Type;
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.ComparisonOperator;
import io.trino.sql.ir.Expression;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.AssignUniqueId;
import io.trino.sql.planner.plan.DynamicFilterId;
import io.trino.sql.planner.plan.DynamicFilterSourceNode;
import io.trino.sql.planner.plan.ExchangeNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.JoinNode.EquiJoinClause;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.SemiJoinNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.type.CharVarcharCoercion;
import io.trino.type.TypeCoercion;

import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.SystemSessionProperties.getRetryPolicy;
import static io.trino.SystemSessionProperties.isFunctionPreimagesEnabled;
import static io.trino.spi.function.OperatorType.SATURATED_FLOOR_CAST;
import static io.trino.spi.function.PreimageResult.Exactness.CONSERVATIVE;
import static io.trino.sql.DynamicFilters.createDynamicFilterExpression;
import static io.trino.sql.ir.Booleans.FALSE;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.IrUtils.combineConjuncts;
import static io.trino.sql.ir.IrUtils.extractConjuncts;
import static io.trino.sql.planner.plan.ChildReplacer.replaceChildren;
import static io.trino.sql.planner.plan.ExchangeNode.Scope.REMOTE;
import static io.trino.sql.planner.v2.analysis.SecurityBarriers.isSecurityBarrier;
import static io.trino.sql.planner.v2.finalization.ProbeComparison.probeComparisons;
import static java.util.Objects.requireNonNull;

/**
 * Lets the build side of a join filter the tables that its probe side reads.
 * <p>
 * A filter goes down the probe side together with the filters of the joins above, through the operators that keep its
 * column. It becomes part of the plan only where it reaches a table, and the join only collects the values of filters
 * that did.
 */
final class DynamicFilterWiring
{
    private final PlannerContext plannerContext;
    private final Session session;
    private final PlanNodeIdAllocator idAllocator;
    private final CharVarcharCoercion charVarcharCoercion;
    private final TypeCoercion typeCoercion;
    private final ConditionPushDown conditionPushDown;
    private final FunctionPreimages functionPreimages;
    private final boolean taskRetries;
    private final Set<DynamicFilterId> placedFilters = new HashSet<>();

    DynamicFilterWiring(PlannerContext plannerContext, Session session, PlanNodeIdAllocator idAllocator)
    {
        this.plannerContext = requireNonNull(plannerContext, "plannerContext is null");
        this.session = requireNonNull(session, "session is null");
        this.idAllocator = requireNonNull(idAllocator, "idAllocator is null");
        this.charVarcharCoercion = getCharVarcharCoercion(session);
        this.typeCoercion = new TypeCoercion(plannerContext.getTypeManager()::getType, charVarcharCoercion);
        this.conditionPushDown = new ConditionPushDown(typeCoercion);
        this.functionPreimages = new FunctionPreimages(plannerContext.getMetadata(), plannerContext.getFunctionManager(), plannerContext.getTypeManager());
        this.taskRetries = getRetryPolicy(session) == RetryPolicy.TASK;
    }

    PlanNode wire(PlanNode plan)
    {
        return wire(plan, RowConditions.none());
    }

    /**
     * A filter on its way to a table.
     *
     * @param type the type in which the values are compared
     * @param input the column to filter, or a cast of it
     */
    private record PendingFilter(DynamicFilterId id, ComparisonOperator operator, boolean nullAllowed, Type type, Expression input)
            implements ColumnCondition<PendingFilter>
    {
        private PendingFilter
        {
            requireNonNull(id, "id is null");
            requireNonNull(operator, "operator is null");
            requireNonNull(type, "type is null");
            requireNonNull(input, "input is null");
        }

        @Override
        public PendingFilter withInput(Expression input)
        {
            return new PendingFilter(id, operator, nullAllowed, type, input);
        }
    }

    private PlanNode wire(PlanNode node, RowConditions<PendingFilter> conditions)
    {
        return switch (node) {
            case TableScanNode scan -> placeAbove(scan, Optional.empty(), conditions);
            case FilterNode filter when !isSecurityBarrier(filter) && filter.getSource() instanceof TableScanNode scan -> placeAbove(scan, Optional.of(filter), conditions);
            // A join without equal columns has its comparisons in a filter above
            case FilterNode filter when filter.getSource() instanceof JoinNode join && join.isCrossJoin() -> replaceChildren(filter, ImmutableList.of(
                    wireJoin(join, getOnlyElement(conditionPushDown.forSources(filter, conditions)), extractConjuncts(filter.getPredicate()))));
            case JoinNode join -> wireJoin(join, conditions, ImmutableList.of());
            case SemiJoinNode join when conditions.matches().contains(join.getSemiJoinOutput()) -> wireSemiJoin(join, conditions);
            // All readers of a shared read need equal sources, except for the dynamic filters of the tables
            case ExchangeNode exchange when exchange.isSharedRead() -> wireSources(exchange, conditions.withoutMatches());
            default -> wireSources(node, conditions);
        };
    }

    private PlanNode wireSources(PlanNode node, RowConditions<PendingFilter> conditions)
    {
        return replaceChildren(node, Streams.zip(node.getSources().stream(), conditionPushDown.forSources(node, conditions).stream(), this::wire)
                .collect(toImmutableList()));
    }

    //
    // Joins
    //

    /**
     * @param conditionsAbove the conditions of a filter above the join, if the join has none of its own
     */
    private PlanNode wireJoin(JoinNode node, RowConditions<PendingFilter> conditions, List<Expression> conditionsAbove)
    {
        List<RowConditions<PendingFilter>> inputConditions = conditionPushDown.forSources(node, conditions);
        PlanNode build = wire(node.getRight(), inputConditions.getLast());
        // Several filters can use the values of the same column
        Map<Symbol, DynamicFilterId> ids = new LinkedHashMap<>();
        Set<Symbol> collectableColumns = collectableColumns(build);
        List<PendingFilter> filters = probeComparisons(node, conditionsAbove).stream()
                .filter(comparison -> collectableColumns.contains(comparison.buildColumn()))
                .map(comparison -> createFilter(comparison, ids))
                .collect(toImmutableList());
        PlanNode probe = wire(node.getLeft(), inputConditions.getFirst().with(filters));

        Map<DynamicFilterId, Symbol> collected = collectedFilters(ids);
        if (taskRetries && !collected.isEmpty()) {
            build = collectBelowExchange(build, collected);
            collected = ImmutableMap.of();
        }
        // A query can repeat a condition
        List<EquiJoinClause> criteria = ImmutableSet.copyOf(node.getCriteria()).asList();
        if (probe == node.getLeft() && build == node.getRight() && collected.isEmpty() && criteria.size() == node.getCriteria().size()) {
            return node;
        }
        return new JoinNode(
                node.getId(),
                node.getType(),
                probe,
                build,
                criteria,
                node.getLeftOutputSymbols(),
                node.getRightOutputSymbols(),
                node.isMaySkipOutputDuplicates(),
                node.getFilter(),
                node.getDistributionType(),
                node.isSpillable(),
                collected,
                node.getReorderJoinStatsAndCost());
    }

    /**
     * Adds a filter to a semi join of which only the rows with a match are needed.
     */
    private PlanNode wireSemiJoin(SemiJoinNode node, RowConditions<PendingFilter> conditions)
    {
        List<RowConditions<PendingFilter>> inputConditions = conditionPushDown.forSources(node, conditions);
        PlanNode filteringSource = wire(node.getFilteringSource(), inputConditions.getLast());
        Map<Symbol, DynamicFilterId> ids = new LinkedHashMap<>();
        List<PendingFilter> filters = ImmutableList.of();
        if (collectableColumns(filteringSource).contains(node.getFilteringSourceJoinSymbol())) {
            filters = ImmutableList.of(createFilter(new ProbeComparison(EQUAL, false, node.getSourceJoinSymbol().toSymbolReference(), node.getFilteringSourceJoinSymbol()), ids));
        }
        PlanNode source = wire(node.getSource(), inputConditions.getFirst().with(filters));

        Map<DynamicFilterId, Symbol> collected = collectedFilters(ids);
        if (taskRetries && !collected.isEmpty()) {
            filteringSource = collectBelowExchange(filteringSource, collected);
            collected = ImmutableMap.of();
        }
        return new SemiJoinNode(
                node.getId(),
                source,
                filteringSource,
                node.getSourceJoinSymbol(),
                node.getFilteringSourceJoinSymbol(),
                node.getSemiJoinOutput(),
                node.getDistributionType(),
                collected.keySet().stream().findFirst());
    }

    /**
     * @param ids gets the id of the filter for each build column
     */
    private PendingFilter createFilter(ProbeComparison comparison, Map<Symbol, DynamicFilterId> ids)
    {
        DynamicFilterId id = ids.computeIfAbsent(comparison.buildColumn(), _ -> new DynamicFilterId("df_" + idAllocator.getNextId()));
        return new PendingFilter(id, comparison.operator(), comparison.nullAllowed(), comparison.buildColumn().type(), comparison.input());
    }

    /**
     * Returns the columns of a build side whose values can be collected for a filter.
     */
    private Set<Symbol> collectableColumns(PlanNode build)
    {
        if (!taskRetries) {
            return ImmutableSet.copyOf(build.getOutputSymbols());
        }
        // The tasks of the join may start only after the scan that waits for the filter. So the stage that produces the build
        // side has to collect the values, which it does below the exchange that returns the rows.
        return switch (build) {
            case ExchangeNode exchange when exchange.getScope() == REMOTE && exchange.getSources().size() == 1 && !exchange.isSharedRead() -> ImmutableSet.copyOf(exchange.getOutputSymbols());
            case ProjectNode project -> collectableColumns(project.getSource()).stream()
                    .filter(project.getAssignments()::isIdentity)
                    .collect(toImmutableSet());
            case AssignUniqueId assignUniqueId -> collectableColumns(assignUniqueId.getSource());
            default -> ImmutableSet.of();
        };
    }

    /**
     * @param filters the filters to collect, with columns that are collectable
     */
    private PlanNode collectBelowExchange(PlanNode build, Map<DynamicFilterId, Symbol> filters)
    {
        PlanNode source = getOnlyElement(build.getSources());
        if (!(build instanceof ExchangeNode exchange)) {
            return replaceChildren(build, ImmutableList.of(collectBelowExchange(source, filters)));
        }
        List<Symbol> inputs = getOnlyElement(exchange.getInputs());
        Map<DynamicFilterId, Symbol> inputFilters = ImmutableMap.copyOf(Maps.transformValues(filters, column -> inputs.get(exchange.getOutputSymbols().indexOf(column))));
        return replaceChildren(exchange, ImmutableList.of(new DynamicFilterSourceNode(idAllocator.getNextId(), source, inputFilters)));
    }

    private Map<DynamicFilterId, Symbol> collectedFilters(Map<Symbol, DynamicFilterId> ids)
    {
        ImmutableMap.Builder<DynamicFilterId, Symbol> collected = ImmutableMap.builder();
        ids.forEach((column, id) -> {
            if (placedFilters.contains(id)) {
                collected.put(id, column);
            }
        });
        return collected.buildOrThrow();
    }

    //
    // Tables
    //

    private PlanNode placeAbove(TableScanNode scan, Optional<FilterNode> filter, RowConditions<PendingFilter> conditions)
    {
        PlanNode plan = filter.map(PlanNode.class::cast).orElse(scan);
        if (conditions.columnConditions().isEmpty()) {
            return plan;
        }
        ImmutableList.Builder<Expression> conjuncts = ImmutableList.builder();
        filter.map(FilterNode::getPredicate).ifPresent(conjuncts::add);
        Set<DynamicFilterId> ids = new HashSet<>();
        for (PendingFilter pending : conditions.columnConditions()) {
            if (isSupported(pending.input())) {
                ids.add(pending.id());
                conjuncts.add(createDynamicFilterExpression(
                        plannerContext.getMetadata(),
                        charVarcharCoercion,
                        pending.id(),
                        pending.type(),
                        pending.input(),
                        pending.operator(),
                        pending.nullAllowed()));
            }
        }
        Expression predicate = combineConjuncts(conjuncts.build());
        if (ids.isEmpty() || predicate.equals(FALSE)) {
            return plan;
        }
        placedFilters.addAll(ids);
        return new FilterNode(filter.map(PlanNode::getId).orElseGet(idAllocator::getNextId), scan, predicate);
    }

    /**
     * Returns whether a table scan can turn the values of the build side into values of the column that it reads.
     */
    private boolean isSupported(Expression input)
    {
        if (!(input instanceof Cast cast)) {
            return true;
        }
        Type columnType = cast.expression().type();
        if (!typeCoercion.canCoerce(columnType, cast.type())) {
            return false;
        }
        if (isFunctionPreimagesEnabled(session)) {
            return functionPreimages.bindCast(session, columnType, cast.type(), CONSERVATIVE).isPresent();
        }
        try {
            plannerContext.getMetadata().getCoercion(charVarcharCoercion, SATURATED_FLOOR_CAST, cast.type(), columnType);
            return true;
        }
        catch (OperatorNotFoundException _) {
            return false;
        }
    }
}
