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

import com.google.common.collect.ImmutableList;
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
import java.util.function.Supplier;

import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.sql.gen.columnar.FilterEvaluator.createRangeFilterEvaluator;
import static io.trino.sql.gen.columnar.FilterEvaluator.isReorderingSafe;
import static io.trino.sql.gen.columnar.RangeColumnarFilters.getRangeReference;
import static java.util.Objects.requireNonNull;

public final class AndFilterEvaluator
        implements FilterEvaluator
{
    public static Optional<Supplier<FilterEvaluator>> createAndExpressionEvaluator(CharVarcharCoercion charVarcharCoercion, ColumnarFilterCompiler compiler, Logical logical, Map<Symbol, Integer> layout, boolean filterReorderingEnabled, boolean dynamicFilter)
    {
        checkArgument(logical.operator() == Logical.Operator.AND, "logical %s should be AND", logical);

        List<Expression> terms = logical.terms();
        checkArgument(terms.size() >= 2, "AND expression %s should have at least 2 arguments", logical);

        ImmutableList.Builder<Supplier<FilterEvaluator>> builder = ImmutableList.builderWithExpectedSize(terms.size());
        int start = 0;
        while (start < terms.size()) {
            // Adjacent comparisons of one column with constants, such as the two terms of a BETWEEN,
            // are evaluated in a single pass. They cannot fail, and the other terms stay in order.
            int end = start + 1;
            while (end < terms.size() && getRangeReference(terms.subList(start, end + 1)).isPresent()) {
                end++;
            }
            Optional<Supplier<FilterEvaluator>> subExpressionEvaluator;
            if (end - start > 1) {
                subExpressionEvaluator = createRangeFilterEvaluator(compiler, terms.subList(start, end), layout);
            }
            else {
                subExpressionEvaluator = FilterEvaluator.createColumnarFilterEvaluator(charVarcharCoercion, terms.get(start), layout, compiler, filterReorderingEnabled, dynamicFilter);
            }
            if (subExpressionEvaluator.isEmpty()) {
                return Optional.empty();
            }
            builder.add(subExpressionEvaluator.get());
            start = end;
        }
        List<Supplier<FilterEvaluator>> subExpressionEvaluators = builder.build();
        if (subExpressionEvaluators.size() == 1) {
            return Optional.of(subExpressionEvaluators.getFirst());
        }
        boolean reorderingSafe = filterReorderingEnabled && isReorderingSafe(compiler.getPlannerContext(), charVarcharCoercion, terms);
        return Optional.of(() -> {
            FilterEvaluator[] filterEvaluators = new FilterEvaluator[subExpressionEvaluators.size()];
            for (int i = 0; i < filterEvaluators.length; i++) {
                filterEvaluators[i] = requireNonNull(subExpressionEvaluators.get(i).get(), "subExpressionEvaluator is null");
            }
            return new AndFilterEvaluator(filterEvaluators, reorderingSafe);
        });
    }

    private final FilterEvaluator[] subFilterEvaluators;
    private final FilterReorderingProfiler profiler;

    private AndFilterEvaluator(FilterEvaluator[] subFilterEvaluators, boolean filterReorderingEnabled)
    {
        checkArgument(subFilterEvaluators.length >= 2, "must have at least 2 subexpressions to AND");
        this.subFilterEvaluators = subFilterEvaluators;
        this.profiler = new FilterReorderingProfiler(subFilterEvaluators.length, filterReorderingEnabled);
    }

    @Override
    public SelectionResult evaluate(ConnectorSession session, SelectedPositions activePositions, SourcePage page)
    {
        int inputPositions = activePositions.size();
        long filterTimeNanos = 0;
        for (int filterIndex : profiler.getFilterOrder()) {
            if (activePositions.isEmpty()) {
                break;
            }
            FilterEvaluator evaluator = subFilterEvaluators[filterIndex];
            SelectionResult result = evaluator.evaluate(session, activePositions, page);
            profiler.addFilterMetrics(filterIndex, result.filterTimeNanos(), activePositions.size() - result.selectedPositions().size());
            filterTimeNanos += result.filterTimeNanos();
            activePositions = result.selectedPositions();
        }
        profiler.reorderFilters(inputPositions);
        return new SelectionResult(activePositions, filterTimeNanos);
    }
}
