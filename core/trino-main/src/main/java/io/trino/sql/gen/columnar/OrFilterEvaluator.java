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
package io.trino.sql.gen.columnar;

import io.trino.operator.project.PageFilter;
import io.trino.operator.project.SelectedPositions;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.SourcePage;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Logical;
import io.trino.sql.planner.Symbol;
import io.trino.type.CharVarcharCoercion;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import java.util.function.Supplier;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.operator.project.SelectedPositions.positionsRange;
import static io.trino.sql.gen.columnar.FilterEvaluator.isReorderingSafe;
import static io.trino.sql.gen.columnar.LogicalTermEvaluators.createTermEvaluators;

public final class OrFilterEvaluator
        implements FilterEvaluator
{
    public static Optional<Supplier<FilterEvaluator>> createOrExpressionEvaluator(CharVarcharCoercion charVarcharCoercion, ColumnarFilterCompiler compiler, Optional<Function<Expression, Supplier<PageFilter>>> pageFilterCompiler, Logical logical, Map<Symbol, Integer> layout, boolean filterReorderingEnabled, boolean dynamicFilter)
    {
        checkArgument(logical.operator() == Logical.Operator.OR, "logical %s should be OR", logical);
        checkArgument(logical.terms().size() >= 2, "OR expression %s should have at least 2 arguments", logical);

        Optional<List<Supplier<FilterEvaluator>>> termEvaluators = createTermEvaluators(charVarcharCoercion, compiler, pageFilterCompiler, logical.operator(), logical.terms(), layout, filterReorderingEnabled, dynamicFilter);
        if (termEvaluators.isEmpty()) {
            return Optional.empty();
        }
        List<Supplier<FilterEvaluator>> subExpressionEvaluators = termEvaluators.get();
        boolean reorderingSafe = filterReorderingEnabled && isReorderingSafe(compiler.getPlannerContext(), charVarcharCoercion, logical.terms());
        return Optional.of(() -> new OrFilterEvaluator(
                subExpressionEvaluators.stream().map(Supplier::get).collect(toImmutableList()),
                reorderingSafe));
    }

    private final List<FilterEvaluator> subFilterEvaluators;
    private final FilterReorderingProfiler profiler;

    private OrFilterEvaluator(List<FilterEvaluator> subFilterEvaluators, boolean filterReorderingEnabled)
    {
        checkArgument(subFilterEvaluators.size() >= 2, "must have at least 2 subexpressions to OR");
        this.subFilterEvaluators = subFilterEvaluators;
        this.profiler = new FilterReorderingProfiler(subFilterEvaluators.size(), filterReorderingEnabled && !hasRowWiseTerm());
    }

    @Override
    public boolean hasRowWiseTerm()
    {
        return subFilterEvaluators.stream().anyMatch(FilterEvaluator::hasRowWiseTerm);
    }

    @Override
    public SelectionResult evaluate(ConnectorSession session, SelectedPositions activePositions, SourcePage page)
    {
        int inputPositions = activePositions.size();
        long filterTimeNanos = 0;
        SelectedPositions accumulatedPositions = positionsRange(0, 0);
        int[] filterOrder = profiler.getFilterOrder();
        for (int index = 0; index < filterOrder.length; index++) {
            if (activePositions.isEmpty()) {
                break;
            }
            int filterIndex = filterOrder[index];
            SelectionResult result = subFilterEvaluators.get(filterIndex).evaluate(session, activePositions, page);
            SelectedPositions selectedPositions = result.selectedPositions();
            profiler.addFilterMetrics(filterIndex, result.filterTimeNanos(), selectedPositions.size());
            filterTimeNanos += result.filterTimeNanos();
            accumulatedPositions = accumulatedPositions.union(selectedPositions);
            if (index < filterOrder.length - 1) {
                activePositions = activePositions.difference(selectedPositions);
            }
        }
        profiler.reorderFilters(inputPositions);
        return new SelectionResult(accumulatedPositions, filterTimeNanos);
    }
}
