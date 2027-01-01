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
package io.trino.sql.planner.v2.analysis;

import com.google.common.collect.ImmutableSet;
import io.trino.Session;
import io.trino.metadata.GlobalFunctionCatalog;
import io.trino.metadata.ResolvedFunction;
import io.trino.spi.function.CatalogSchemaFunctionName;
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.Bind;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.IrExpressions;
import io.trino.sql.ir.Lambda;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.ApplyNode;
import io.trino.sql.planner.plan.AssignUniqueId;
import io.trino.sql.planner.plan.CorrelatedJoinNode;
import io.trino.sql.planner.plan.DistinctLimitNode;
import io.trino.sql.planner.plan.EnforceSingleRowNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.GroupIdNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.LimitNode;
import io.trino.sql.planner.plan.MarkDistinctNode;
import io.trino.sql.planner.plan.OffsetNode;
import io.trino.sql.planner.plan.PatternRecognitionNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.RowNumberNode;
import io.trino.sql.planner.plan.SampleNode;
import io.trino.sql.planner.plan.SemiJoinNode;
import io.trino.sql.planner.plan.SetOperationNode;
import io.trino.sql.planner.plan.SortNode;
import io.trino.sql.planner.plan.TableFunctionNode;
import io.trino.sql.planner.plan.TableFunctionProcessorNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.TopNNode;
import io.trino.sql.planner.plan.TopNRankingNode;
import io.trino.sql.planner.plan.UnnestNode;
import io.trino.sql.planner.plan.ValuesNode;
import io.trino.sql.planner.plan.WindowNode;

import java.util.List;
import java.util.Set;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.SystemSessionProperties.isUnsafePushdownAllowed;
import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.metadata.GlobalFunctionCatalog.isBuiltinFunctionName;
import static io.trino.spi.function.OperatorType.ADD;
import static io.trino.spi.function.OperatorType.MULTIPLY;
import static io.trino.spi.function.OperatorType.NEGATION;
import static io.trino.spi.function.OperatorType.SUBTRACT;
import static io.trino.sql.ir.IrUtils.preOrder;
import static io.trino.sql.planner.ExpressionExtractor.extractExpressionsNonRecursive;
import static io.trino.sql.planner.optimizations.QueryCardinalityUtil.extractTotalCardinality;
import static io.trino.sql.planner.v2.analysis.SecurityBarriers.isSecurityBarrier;

/**
 * Knows which expressions, and which plans with them, could fail the query if they are evaluated for additional rows,
 * like a division or a cast of a string to a number.
 */
public final class ExpressionFailure
{
    private static final Set<CatalogSchemaFunctionName> BASIC_ARITHMETIC = Stream.of(ADD, SUBTRACT, MULTIPLY, NEGATION)
            .map(GlobalFunctionCatalog::builtinFunctionName)
            .collect(toImmutableSet());

    private static final CatalogSchemaFunctionName FAIL = builtinFunctionName("fail");

    // A sum can overflow. This is as unlikely as for the basic arithmetic operators.
    private static final Set<String> SAFE_FUNCTIONS = ImmutableSet.of(
            "any_value",
            "arbitrary",
            "array_agg",
            "avg",
            "bitwise_and_agg",
            "bitwise_or_agg",
            "bitwise_xor_agg",
            "bool_and",
            "bool_or",
            "checksum",
            "corr",
            "count",
            "count_if",
            "covar_pop",
            "covar_samp",
            "cume_dist",
            "dense_rank",
            "every",
            "first_value",
            "geometric_mean",
            "kurtosis",
            "last_value",
            "percent_rank",
            "rank",
            "regr_intercept",
            "regr_slope",
            "row_number",
            "skewness",
            "stddev",
            "stddev_pop",
            "stddev_samp",
            "sum",
            "var_pop",
            "var_samp",
            "variance");

    private ExpressionFailure() {}

    /**
     * Returns whether an expression must not be evaluated for rows that a join could drop.
     */
    public static boolean isUnsafeToPushDown(PlannerContext plannerContext, Session session, Expression expression)
    {
        return mayFail(plannerContext, session, expression) && !isUnsafePushdownAllowed(session);
    }

    /**
     * Returns whether evaluating an expression for additional rows could fail the query. This leaves out an overflow
     * of the basic arithmetic operators, because the default optimizer accepts that everywhere.
     */
    public static boolean mayFail(PlannerContext plannerContext, Session session, Expression expression)
    {
        return preOrder(expression).anyMatch(node -> mayFailItself(plannerContext, session, node));
    }

    /**
     * Returns whether an expression checks its input and fails the query explicitly.
     */
    public static boolean isCheck(Expression expression)
    {
        return preOrder(expression).anyMatch(node -> node instanceof Call(ResolvedFunction function, _) && function.name().equals(FAIL));
    }

    /**
     * Returns whether a plan that reads columns of an outer query could fail for some values of them.
     */
    public static boolean mayFail(PlannerContext plannerContext, Session session, PlanNode node)
    {
        if (isSecurityBarrier(node)) {
            return mayFail(plannerContext, session, getOnlyElement(node.getSources()));
        }
        boolean mayFail = switch (node) {
            case EnforceSingleRowNode enforce -> !extractTotalCardinality(enforce.getSource()).isAtMostScalar();
            case AggregationNode aggregation -> aggregation.getAggregations().values().stream()
                    .anyMatch(function -> mayFail(plannerContext, session, function.getResolvedFunction(), function.getArguments()));
            case WindowNode window -> window.getWindowFunctions().values().stream()
                    .anyMatch(function -> mayFail(plannerContext, session, function));
            case CorrelatedJoinNode join -> mayFail(plannerContext, session, join.getFilter());
            // These can only fail in one of their expressions
            case FilterNode _, JoinNode _, ProjectNode _, ValuesNode _ -> false;
            // Sorting orders all values of a type, also arrays and rows with nulls
            case LimitNode _, SortNode _, TopNNode _, TopNRankingNode _ -> false;
            case ApplyNode _, AssignUniqueId _, DistinctLimitNode _, GroupIdNode _, MarkDistinctNode _, OffsetNode _, RowNumberNode _,
                 SampleNode _, SemiJoinNode _, SetOperationNode _, TableScanNode _, UnnestNode _ -> false;
            // These cannot read the outer query, and nothing moves below them. So they run once for the same rows,
            // whatever the outer query is.
            case PatternRecognitionNode _, TableFunctionNode _, TableFunctionProcessorNode _ -> false;
            default -> true;
        };
        return mayFail ||
                extractExpressionsNonRecursive(node).stream().anyMatch(expression -> mayFail(plannerContext, session, expression)) ||
                node.getSources().stream().anyMatch(source -> mayFail(plannerContext, session, source));
    }

    /**
     * Returns whether a window function could fail for some rows.
     */
    public static boolean mayFail(PlannerContext plannerContext, Session session, WindowNode.Function function)
    {
        // The offset of a frame must not be null or negative
        return function.getFrame().getStartValue().isPresent() ||
                function.getFrame().getEndValue().isPresent() ||
                mayFail(plannerContext, session, function.getResolvedFunction(), function.getArguments());
    }

    private static boolean mayFail(PlannerContext plannerContext, Session session, ResolvedFunction function, List<Expression> arguments)
    {
        if (arguments.stream().anyMatch(argument -> mayFail(plannerContext, session, argument)) || !isBuiltinFunctionName(function.name())) {
            return true;
        }
        String name = function.name().functionName();
        return switch (name) {
            // The other variant has a count, and arrays and rows with nulls have no order
            case "min", "max" -> arguments.size() > 1 || !arguments.getFirst().type().getTypeParameters().isEmpty();
            case "min_by", "max_by" -> arguments.size() > 2 || !arguments.get(1).type().getTypeParameters().isEmpty();
            // The other variant fails for an error that is out of range
            case "approx_distinct" -> arguments.size() > 1;
            default -> !SAFE_FUNCTIONS.contains(name);
        };
    }

    private static boolean mayFailItself(PlannerContext plannerContext, Session session, Expression expression)
    {
        return switch (expression) {
            case Call(ResolvedFunction function, List<Expression> arguments) -> !BASIC_ARITHMETIC.contains(function.name()) &&
                    IrExpressions.mayFail(plannerContext, getCharVarcharCoercion(session), new Call(function, arguments.stream()
                            .map(ExpressionFailure::withoutNestedCalls)
                            .collect(toImmutableList())));
            case Cast cast -> IrExpressions.mayFail(plannerContext, getCharVarcharCoercion(session), new Cast(withoutNestedCalls(cast.expression()), cast.type(), cast.kind()));
            default -> false;
        };
    }

    private static Expression withoutNestedCalls(Expression expression)
    {
        if (expression instanceof Constant || expression instanceof Lambda || expression instanceof Bind) {
            return expression;
        }
        return new Reference(expression.type(), "argument");
    }
}
