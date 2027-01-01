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
package io.trino.sql.planner.v2.normalization;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.sql.ir.ComparisonOperator;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.planner.BuiltinFunctionCallBuilder;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.DataOrganizationSpecification;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.LimitNode;
import io.trino.sql.planner.plan.OffsetNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.RowNumberNode;
import io.trino.sql.planner.plan.SampleNode;
import io.trino.sql.planner.plan.WindowNode;

import java.util.Optional;

import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN_OR_EQUAL;
import static io.trino.sql.ir.IrExpressions.comparison;
import static io.trino.sql.planner.plan.WindowNode.Frame.DEFAULT_FRAME;

/**
 * Replaces the offsets, limits with ties and samples, which the engine has no operators for, with filters.
 */
final class LimitLowering
{
    private LimitLowering() {}

    /**
     * Transforms:
     * <pre>
     * - Offset (row count = x)
     *    - Source
     * </pre>
     * Into:
     * <pre>
     * - Project (prune rowNumber symbol)
     *    - Filter (rowNumber > x)
     *       - RowNumber
     *          - Source
     * </pre>
     * Relies on RowNumberNode's property of keeping order of its input.
     * If the query contains an ORDER BY clause, the sorted order
     * will be respected when leading rows are removed.
     */
    static PlanNode implementOffset(OffsetNode parent, NormalizationContext context)
    {
        Symbol rowNumberSymbol = context.newSymbol("row_number", BIGINT);

        RowNumberNode rowNumberNode = new RowNumberNode(
                context.nextId(),
                parent.getSource(),
                ImmutableList.of(),
                true,
                rowNumberSymbol,
                Optional.empty());

        FilterNode filterNode = new FilterNode(
                context.nextId(),
                rowNumberNode,
                comparison(
                        context.metadata(),
                        getCharVarcharCoercion(context.session()),
                        GREATER_THAN,
                        rowNumberSymbol.toSymbolReference(),
                        new Constant(BIGINT, parent.getCount())));

        return new ProjectNode(
                context.nextId(),
                filterNode,
                Assignments.identity(parent.getOutputSymbols()));
    }

    /**
     * Transforms:
     * <pre>{@code
     * - Limit (row count = x, tiesResolvingScheme(a,b,c))
     *    - source
     * }</pre>
     * Into:
     * <pre>{@code
     * - Project (prune rank symbol)
     *    - Filter (rank <= x)
     *       - Window (function: rank, order by a,b,c)
     *          - source
     * }</pre>
     */
    static PlanNode implementLimitWithTies(LimitNode parent, NormalizationContext context)
    {
        PlanNode rewritten = rewriteLimitWithTies(parent, context);

        return new ProjectNode(
                context.nextId(),
                rewritten,
                Assignments.identity(parent.getOutputSymbols()));
    }

    private static PlanNode rewriteLimitWithTies(LimitNode limitNode, NormalizationContext context)
    {
        Symbol rankSymbol = context.newSymbol("rank_num", BIGINT);

        WindowNode.Function rankFunction = new WindowNode.Function(
                context.metadata().resolveBuiltinFunction(getCharVarcharCoercion(context.session()), "rank", ImmutableList.of()),
                ImmutableList.of(),
                Optional.empty(),
                DEFAULT_FRAME,
                false,
                false);

        WindowNode windowNode = new WindowNode(
                context.nextId(),
                limitNode.getSource(),
                new DataOrganizationSpecification(ImmutableList.of(), limitNode.getTiesResolvingScheme()),
                ImmutableMap.of(rankSymbol, rankFunction),
                ImmutableSet.of(),
                0);

        return new FilterNode(
                context.nextId(),
                windowNode,
                comparison(
                        context.metadata(),
                        getCharVarcharCoercion(context.session()),
                        LESS_THAN_OR_EQUAL,
                        rankSymbol.toSymbolReference(),
                        new Constant(BIGINT, limitNode.getCount())));
    }

    /**
     * Transforms:
     * <pre>{@code
     * - Sample(BERNOULLI, p)
     *     - X
     * }</pre>
     * Into:
     * <pre>{@code
     * - Filter (rand() < p)
     *     - X
     * }</pre>
     */
    static PlanNode implementBernoulliSample(SampleNode sample, NormalizationContext context)
    {
        return new FilterNode(sample.getId(), sample.getSource(), isInBernoulliSample(sample, context));
    }

    /**
     * Returns a predicate that chooses each row with the ratio of a sample.
     */
    static Expression isInBernoulliSample(SampleNode sample, NormalizationContext context)
    {
        return comparison(
                context.metadata(),
                getCharVarcharCoercion(context.session()),
                ComparisonOperator.LESS_THAN,
                BuiltinFunctionCallBuilder.resolve(context.metadata(), getCharVarcharCoercion(context.session()))
                        .setName("rand")
                        .build(),
                new Constant(DOUBLE, sample.getSampleRatio()));
    }
}
