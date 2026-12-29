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

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import java.util.function.Supplier;

import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.operator.project.SelectedPositions.positionsRange;
import static io.trino.sql.gen.columnar.FilterEvaluator.isReorderingSafe;
import static io.trino.sql.gen.columnar.LogicalTermEvaluators.createTermEvaluators;
import static io.trino.sql.gen.columnar.PageBoundsFilterEvaluator.boundsAwareEvaluators;
import static io.trino.sql.gen.columnar.PageBoundsFilterEvaluator.rejectsPage;
import static java.util.Objects.requireNonNull;

public final class AndFilterEvaluator
        implements FilterEvaluator
{
    public static Optional<Supplier<FilterEvaluator>> createAndExpressionEvaluator(CharVarcharCoercion charVarcharCoercion, ColumnarFilterCompiler compiler, Optional<Function<Expression, Supplier<PageFilter>>> pageFilterCompiler, Logical logical, Map<Symbol, Integer> layout, boolean filterReorderingEnabled, boolean dynamicFilter)
    {
        checkArgument(logical.operator() == Logical.Operator.AND, "logical %s should be AND", logical);
        checkArgument(logical.terms().size() >= 2, "AND expression %s should have at least 2 arguments", logical);

        // both bounds of a range on one column become a single kernel, see SameColumnRange
        List<Expression> terms = SameColumnRange.fuseTerms(logical.terms());
        Optional<List<Supplier<FilterEvaluator>>> termEvaluators = createTermEvaluators(charVarcharCoercion, compiler, pageFilterCompiler, logical.operator(), terms, layout, filterReorderingEnabled, dynamicFilter);
        if (termEvaluators.isEmpty()) {
            return Optional.empty();
        }
        List<Supplier<FilterEvaluator>> subExpressionEvaluators = termEvaluators.get();
        if (subExpressionEvaluators.size() == 1) {
            return Optional.of(subExpressionEvaluators.getFirst());
        }
        boolean reorderingSafe = filterReorderingEnabled && isReorderingSafe(compiler.getPlannerContext(), charVarcharCoercion, logical.terms());
        return Optional.of(() -> {
            FilterEvaluator[] filterEvaluators = new FilterEvaluator[subExpressionEvaluators.size()];
            for (int i = 0; i < filterEvaluators.length; i++) {
                filterEvaluators[i] = requireNonNull(subExpressionEvaluators.get(i).get(), "subExpressionEvaluator is null");
            }
            return new AndFilterEvaluator(filterEvaluators, reorderingSafe);
        });
    }

    private final FilterEvaluator[] subFilterEvaluators;
    private final PageBoundsFilterEvaluator[] boundsAwareEvaluators;
    private final FilterReorderingProfiler profiler;

    private AndFilterEvaluator(FilterEvaluator[] subFilterEvaluators, boolean filterReorderingEnabled)
    {
        checkArgument(subFilterEvaluators.length >= 2, "must have at least 2 subexpressions to AND");
        this.subFilterEvaluators = subFilterEvaluators;
        this.boundsAwareEvaluators = boundsAwareEvaluators(subFilterEvaluators);
        this.profiler = new FilterReorderingProfiler(subFilterEvaluators.length, filterReorderingEnabled && !hasRowWiseTerm());
    }

    @Override
    public boolean hasRowWiseTerm()
    {
        return Arrays.stream(subFilterEvaluators).anyMatch(FilterEvaluator::hasRowWiseTerm);
    }

    @Override
    public SelectionResult evaluate(ConnectorSession session, SelectedPositions activePositions, SourcePage page)
    {
        if (activePositions.isEmpty()) {
            return new SelectionResult(activePositions, 0);
        }
        long filterTimeNanos = 0;
        if (boundsAwareEvaluators.length > 0) {
            long start = System.nanoTime();
            if (rejectsPage(boundsAwareEvaluators, page)) {
                return new SelectionResult(positionsRange(0, 0), System.nanoTime() - start);
            }
            filterTimeNanos = System.nanoTime() - start;
        }
        int inputPositions = activePositions.size();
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
