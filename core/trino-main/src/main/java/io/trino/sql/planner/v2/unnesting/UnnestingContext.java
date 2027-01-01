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
import io.trino.Session;
import io.trino.metadata.ResolvedFunction;
import io.trino.spi.type.Type;
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.ComparisonOperator;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.IrExpressions;
import io.trino.sql.ir.IsNull;
import io.trino.sql.planner.NodeAndMappings;
import io.trino.sql.planner.OrderingScheme;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolAllocator;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.AggregationNode.Aggregation;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.DataOrganizationSpecification;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.RowNumberNode;
import io.trino.sql.planner.plan.TopNRankingNode;
import io.trino.sql.planner.plan.TopNRankingNode.RankingType;
import io.trino.sql.planner.plan.WindowNode;
import io.trino.sql.planner.v2.analysis.ExpressionFailure;
import io.trino.type.CharVarcharCoercion;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.spi.StandardErrorCode.SUBQUERY_MULTIPLE_ROWS;
import static io.trino.spi.function.OperatorType.ADD;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.planner.ExpressionSymbolInliner.inlineSymbols;
import static io.trino.sql.planner.LogicalPlanner.failFunction;
import static io.trino.sql.planner.PlanCopier.copyWithNewIds;
import static io.trino.sql.planner.plan.AggregationNode.singleAggregation;
import static io.trino.sql.planner.plan.AggregationNode.singleGroupingSet;
import static io.trino.sql.planner.plan.WindowNode.Frame.DEFAULT_FRAME;
import static io.trino.sql.planner.rewrite.SymbolUnaliasing.reallocateSymbols;
import static java.util.Objects.requireNonNull;

/**
 * Creates the expressions and simple nodes of unnested plans.
 */
record UnnestingContext(PlannerContext plannerContext, Session session, SymbolAllocator symbolAllocator, PlanNodeIdAllocator idAllocator)
{
    UnnestingContext
    {
        requireNonNull(plannerContext, "plannerContext is null");
        requireNonNull(session, "session is null");
        requireNonNull(symbolAllocator, "symbolAllocator is null");
        requireNonNull(idAllocator, "idAllocator is null");
    }

    PlanNodeId nextId()
    {
        return idAllocator.getNextId();
    }

    CharVarcharCoercion charVarcharCoercion()
    {
        return getCharVarcharCoercion(session);
    }

    ResolvedFunction function(String name, Type... argumentTypes)
    {
        return plannerContext.getMetadata().resolveBuiltinFunction(charVarcharCoercion(), name, ImmutableList.copyOf(argumentTypes));
    }

    Call call(String name, Expression argument)
    {
        return new Call(function(name, argument.type()), ImmutableList.of(argument));
    }

    Expression add(Expression left, Expression right)
    {
        return new Call(plannerContext.getMetadata().resolveOperator(charVarcharCoercion(), ADD, ImmutableList.of(left.type(), right.type())), ImmutableList.of(left, right));
    }

    Expression cast(Expression expression, Type type)
    {
        return IrExpressions.cast(plannerContext.getTypeManager(), charVarcharCoercion(), expression, type);
    }

    Expression comparison(ComparisonOperator operator, Expression left, Expression right)
    {
        return IrExpressions.comparison(plannerContext.getMetadata(), charVarcharCoercion(), operator, left, right);
    }

    Expression not(Expression expression)
    {
        return IrExpressions.not(plannerContext.getMetadata(), charVarcharCoercion(), expression);
    }

    Expression isNotNull(Symbol symbol)
    {
        return not(new IsNull(symbol.toSymbolReference()));
    }

    static Expression inline(Map<Symbol, Expression> values, Expression expression)
    {
        if (values.isEmpty()) {
            return expression;
        }
        return inlineSymbols(symbol -> values.getOrDefault(symbol, symbol.toSymbolReference()), expression);
    }

    /**
     * Returns an expression that fails the query because a scalar subquery has more than one row.
     */
    Expression failForSecondRow()
    {
        return cast(
                failFunction(plannerContext.getMetadata(), charVarcharCoercion(), SUBQUERY_MULTIPLE_ROWS, "Scalar sub-query has returned multiple rows"),
                BOOLEAN);
    }

    /**
     * Returns whether evaluating an expression for additional rows could fail the query.
     */
    boolean mayFail(Expression expression)
    {
        return ExpressionFailure.mayFail(plannerContext, session, expression);
    }

    /**
     * Returns whether a subquery could fail for some values of the columns that it reads from the outer query.
     */
    boolean mayFail(PlanNode subquery)
    {
        return ExpressionFailure.mayFail(plannerContext, session, subquery);
    }

    /**
     * Returns whether a window function could fail for additional rows.
     */
    boolean mayFail(WindowNode.Function function)
    {
        return ExpressionFailure.mayFail(plannerContext, session, function);
    }

    /**
     * Simplifies an expression after replacing symbols by what they are known to be.
     */
    Expression evaluate(Expression expression, Map<Symbol, Expression> values)
    {
        Expression inlined = inline(values, expression);
        return plannerContext.getExpressionOptimizer().process(inlined, session, symbolAllocator, ImmutableMap.of())
                .orElse(inlined);
    }

    Aggregation aggregation(String name, Symbol... arguments)
    {
        return new Aggregation(
                function(name, ImmutableList.copyOf(arguments).stream().map(Symbol::type).toArray(Type[]::new)),
                ImmutableList.copyOf(arguments).stream()
                        .map(Symbol::toSymbolReference)
                        .collect(toImmutableList()),
                false,
                Optional.empty(),
                Optional.empty(),
                Optional.empty());
    }

    /**
     * Copies a plan, so that the original and the copy can be parts of the same plan.
     *
     * @param fields outputs of the plan, whose counterparts in the copy are returned
     */
    NodeAndMappings copy(PlanNode plan, List<Symbol> fields)
    {
        return withNewSymbols(copyWithNewIds(plan, idAllocator), fields);
    }

    /**
     * Gives new names to all symbols of a plan.
     *
     * @param fields outputs of the plan, whose new names are returned
     */
    NodeAndMappings withNewSymbols(PlanNode plan, List<Symbol> fields)
    {
        return reallocateSymbols(plan, fields, symbolAllocator);
    }

    PlanNode project(PlanNode source, Assignments assignments)
    {
        return new ProjectNode(nextId(), source, assignments);
    }

    PlanNode restrictOutputs(PlanNode source, Collection<Symbol> outputs)
    {
        Set<Symbol> distinctOutputs = ImmutableSet.copyOf(outputs);
        if (distinctOutputs.equals(ImmutableSet.copyOf(source.getOutputSymbols()))) {
            return source;
        }
        return project(source, Assignments.identity(distinctOutputs));
    }

    /**
     * Adds columns to a plan.
     */
    PlanNode append(PlanNode source, Map<Symbol, Expression> columns)
    {
        if (columns.isEmpty()) {
            return source;
        }
        return project(source, Assignments.builder()
                .putIdentities(source.getOutputSymbols())
                .putAll(columns)
                .build());
    }

    PlanNode filter(PlanNode source, Expression predicate)
    {
        if (predicate.equals(TRUE)) {
            return source;
        }
        return new FilterNode(nextId(), source, predicate);
    }

    /**
     * Returns some rows of each partition, with their number.
     */
    PlanNode limitRows(PlanNode source, List<Symbol> partitionBy, int limit, Symbol rowNumber)
    {
        return new RowNumberNode(nextId(), source, partitionBy, false, rowNumber, Optional.of(limit));
    }

    /**
     * Returns the first rows of each partition, with their ranking.
     */
    PlanNode rank(PlanNode source, List<Symbol> partitionBy, OrderingScheme ordering, RankingType rankingType, int limit, Symbol ranking)
    {
        return new TopNRankingNode(nextId(), source, new DataOrganizationSpecification(partitionBy, Optional.of(ordering)), rankingType, ranking, limit, false);
    }

    /**
     * Adds the result of a ranking function to all rows.
     */
    PlanNode number(PlanNode source, List<Symbol> partitionBy, OrderingScheme ordering, String functionName, Symbol ranking)
    {
        return new WindowNode(
                nextId(),
                source,
                new DataOrganizationSpecification(partitionBy, Optional.of(ordering)),
                ImmutableMap.of(ranking, new WindowNode.Function(function(functionName), ImmutableList.of(), Optional.empty(), DEFAULT_FRAME, false, false)),
                ImmutableSet.of(),
                0);
    }

    AggregationNode distinct(PlanNode source, Collection<Symbol> columns)
    {
        // A rule that removes a redundant distinct aggregation returns its source as it is
        return singleAggregation(nextId(), restrictOutputs(source, columns), ImmutableMap.of(), singleGroupingSet(ImmutableSet.copyOf(columns)));
    }
}
