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
package io.trino.sql.planner.iterative.rule;

import com.google.common.collect.ImmutableList;
import io.trino.matching.Capture;
import io.trino.matching.Captures;
import io.trino.matching.Pattern;
import io.trino.spi.function.CatalogSchemaFunctionName;
import io.trino.spi.type.Type;
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.Row;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.iterative.Rule;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.AggregationNode.Aggregation;
import io.trino.sql.planner.plan.ValuesNode;

import java.lang.invoke.MethodHandle;
import java.util.List;

import static com.google.common.base.Throwables.throwIfUnchecked;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.matching.Capture.newCapture;
import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.NEVER_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.function.InvocationConvention.simpleConvention;
import static io.trino.sql.planner.plan.AggregationNode.Step.SINGLE;
import static io.trino.sql.planner.plan.Patterns.aggregation;
import static io.trino.sql.planner.plan.Patterns.source;
import static io.trino.sql.planner.plan.Patterns.values;
import static io.trino.util.MinMaxCompare.comparisonToMinMaxResult;
import static java.lang.invoke.MethodType.methodType;
import static java.util.Objects.requireNonNull;

/**
 * Folds a global aggregation that computes only {@code min} and {@code max}
 * over a {@link ValuesNode} of constant rows into a single row of constants.
 * <p>
 * Transforms:
 * <pre>
 * - Aggregation (SINGLE, global): min(a), max(b)
 *     - Values (a, b): (1, 5), (3, 2), (NULL, 4)
 * </pre>
 * into:
 * <pre>
 * - Values (min, max): (1, 5)
 * </pre>
 */
public class FoldMinMaxOverValues
        implements Rule<AggregationNode>
{
    private static final Capture<ValuesNode> VALUES = newCapture();

    private static final Pattern<AggregationNode> PATTERN = aggregation()
            .matching(FoldMinMaxOverValues::isFoldable)
            .with(source().matching(values()
                    .matching(FoldMinMaxOverValues::hasConstantRows)
                    .capturedAs(VALUES)));

    private final PlannerContext plannerContext;

    public FoldMinMaxOverValues(PlannerContext plannerContext)
    {
        this.plannerContext = requireNonNull(plannerContext, "plannerContext is null");
    }

    @Override
    public Pattern<AggregationNode> getPattern()
    {
        return PATTERN;
    }

    @Override
    public Result apply(AggregationNode node, Captures captures, Context context)
    {
        ValuesNode values = captures.get(VALUES);
        List<Row> rows = values.getRows().orElseThrow().stream()
                .map(Row.class::cast)
                .collect(toImmutableList());

        ImmutableList.Builder<Expression> results = ImmutableList.builder();
        for (Symbol output : node.getOutputSymbols()) {
            Aggregation aggregation = node.getAggregations().get(output);
            Symbol input = Symbol.from(getOnlyElement(aggregation.getArguments()));
            int channel = values.getOutputSymbols().indexOf(input);
            results.add(new Constant(output.type(), fold(output.type(), aggregation, channel, rows)));
        }

        return Result.ofPlanNode(new ValuesNode(
                node.getId(),
                node.getOutputSymbols(),
                ImmutableList.of(new Row(results.build()))));
    }

    private Object fold(Type type, Aggregation aggregation, int channel, List<Row> rows)
    {
        MethodHandle comparison = comparison(type, aggregation);

        Object result = null;
        for (Row row : rows) {
            Object value = ((Constant) row.items().get(channel)).value();
            if (value == null) {
                continue;
            }
            try {
                if (result == null || (boolean) comparison.invokeExact(value, result)) {
                    result = value;
                }
            }
            catch (Throwable throwable) {
                throwIfUnchecked(throwable);
                throw new RuntimeException(throwable);
            }
        }
        return result;
    }

    private MethodHandle comparison(Type type, Aggregation aggregation)
    {
        // Use the same comparison operators as the min and max aggregation functions
        boolean min = aggregation.getResolvedFunction().signature().getName().equals(builtinFunctionName("min"));
        MethodHandle comparison = min ?
                plannerContext.getTypeOperators().getComparisonUnorderedLastOperator(type, simpleConvention(FAIL_ON_NULL, NEVER_NULL, NEVER_NULL)) :
                plannerContext.getTypeOperators().getComparisonUnorderedFirstOperator(type, simpleConvention(FAIL_ON_NULL, NEVER_NULL, NEVER_NULL));
        return comparisonToMinMaxResult(min, comparison)
                .asType(methodType(boolean.class, Object.class, Object.class));
    }

    private static boolean isFoldable(AggregationNode node)
    {
        return node.getStep() == SINGLE &&
                node.hasSingleGlobalAggregation() &&
                !node.getAggregations().isEmpty() &&
                node.getAggregations().values().stream().allMatch(aggregation -> {
                    CatalogSchemaFunctionName name = aggregation.getResolvedFunction().signature().getName();
                    return (name.equals(builtinFunctionName("min")) || name.equals(builtinFunctionName("max"))) &&
                            aggregation.getArguments().size() == 1 &&
                            getOnlyElement(aggregation.getArguments()) instanceof Reference &&
                            aggregation.getFilter().isEmpty() &&
                            aggregation.getMask().isEmpty() &&
                            aggregation.getOrderingScheme().isEmpty();
                });
    }

    private static boolean hasConstantRows(ValuesNode values)
    {
        return values.getRows().isPresent() &&
                values.getRows().get().stream().allMatch(row -> row instanceof Row rowExpression &&
                        rowExpression.items().stream().allMatch(Constant.class::isInstance));
    }
}
