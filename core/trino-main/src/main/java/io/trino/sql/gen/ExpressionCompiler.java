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
package io.trino.sql.gen;

import com.google.common.annotations.VisibleForTesting;
import com.google.inject.Inject;
import io.trino.Session;
import io.trino.operator.project.PageFilter;
import io.trino.operator.project.PageProcessor;
import io.trino.operator.project.PageProjection;
import io.trino.spi.connector.DynamicFilter;
import io.trino.sql.gen.columnar.ColumnarFilterCompiler;
import io.trino.sql.gen.columnar.DynamicPageFilter;
import io.trino.sql.gen.columnar.FilterEvaluator;
import io.trino.sql.gen.columnar.PageFilterEvaluator;
import io.trino.sql.ir.Expression;
import io.trino.sql.planner.Symbol;
import io.trino.type.CharVarcharCoercion;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.function.Function;
import java.util.function.Supplier;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.sql.gen.columnar.FilterEvaluator.createColumnarFilterEvaluator;
import static java.util.Objects.requireNonNull;

public class ExpressionCompiler
{
    private final PageFunctionCompiler pageFunctionCompiler;
    private final ColumnarFilterCompiler columnarFilterCompiler;

    @Inject
    public ExpressionCompiler(PageFunctionCompiler pageFunctionCompiler, ColumnarFilterCompiler columnarFilterCompiler)
    {
        this.pageFunctionCompiler = requireNonNull(pageFunctionCompiler, "pageFunctionCompiler is null");
        this.columnarFilterCompiler = requireNonNull(columnarFilterCompiler, "columnarFilterCompiler is null");
    }

    @VisibleForTesting
    public Function<DynamicFilter, PageProcessor> compilePageProcessor(
            CharVarcharCoercion charVarcharCoercion,
            boolean columnarFilterEvaluationEnabled,
            boolean filterReorderingEnabled,
            boolean columnarProjectionEnabled,
            Optional<Expression> filter,
            Optional<DynamicPageFilter> dynamicPageFilter,
            List<? extends Expression> projections,
            Map<Symbol, Integer> layout,
            Optional<String> classNameSuffix,
            OptionalInt initialBatchSize)
    {
        return compilePageProcessor(
                charVarcharCoercion,
                columnarFilterEvaluationEnabled,
                filterReorderingEnabled,
                columnarProjectionEnabled,
                false,
                filter,
                dynamicPageFilter,
                projections,
                layout,
                classNameSuffix,
                initialBatchSize);
    }

    public Function<DynamicFilter, PageProcessor> compilePageProcessor(
            CharVarcharCoercion charVarcharCoercion,
            boolean columnarFilterEvaluationEnabled,
            boolean filterReorderingEnabled,
            boolean columnarProjectionEnabled,
            boolean vectorizedExpressionsEnabled,
            Optional<Expression> filter,
            Optional<DynamicPageFilter> dynamicPageFilter,
            List<? extends Expression> projections,
            Map<Symbol, Integer> layout,
            Optional<String> classNameSuffix,
            OptionalInt initialBatchSize)
    {
        Optional<Supplier<PageFilter>> filterFunctionSupplier = Optional.empty();
        Function<Expression, Supplier<PageFilter>> pageFilterCompiler = expression -> pageFunctionCompiler.compileFilter(expression, layout, charVarcharCoercion, classNameSuffix);
        Optional<Supplier<FilterEvaluator>> columnarFilterEvaluatorSupplier = createColumnarFilterEvaluator(
                charVarcharCoercion,
                columnarFilterEvaluationEnabled,
                filter,
                layout,
                columnarFilterCompiler,
                pageFilterCompiler,
                filterReorderingEnabled);
        if (columnarFilterEvaluatorSupplier.isEmpty()) {
            filterFunctionSupplier = filter.map(pageFilterCompiler);
        }

        List<Supplier<PageProjection>> pageProjectionSuppliers = projections.stream()
                .map(projection -> pageFunctionCompiler.compileProjection(projection, layout, charVarcharCoercion, classNameSuffix, columnarProjectionEnabled, vectorizedExpressionsEnabled))
                .collect(toImmutableList());

        Optional<Supplier<PageFilter>> finalFilterFunctionSupplier = filterFunctionSupplier;
        return dynamicFilter -> {
            Optional<FilterEvaluator> filterEvaluator = columnarFilterEvaluatorSupplier.map(Supplier::get);
            if (filterEvaluator.isEmpty()) {
                filterEvaluator = finalFilterFunctionSupplier
                        .map(Supplier::get)
                        .map(PageFilterEvaluator::new);
            }
            List<PageProjection> pageProjections = pageProjectionSuppliers.stream()
                    .map(Supplier::get)
                    .collect(toImmutableList());
            Optional<Supplier<FilterEvaluator>> dynamicFilterSupplier = dynamicPageFilter
                    .map(pageFilter -> () -> pageFilter.createDynamicPageFilterEvaluator(columnarFilterCompiler, dynamicFilter).get());
            return new PageProcessor(filterEvaluator, dynamicFilterSupplier, pageProjections, initialBatchSize);
        };
    }

    @VisibleForTesting
    public Supplier<PageProcessor> compilePageProcessor(Session session, Optional<Expression> filter, List<? extends Expression> projections, Map<Symbol, Integer> layout)
    {
        return () -> compilePageProcessor(getCharVarcharCoercion(session), true, true, true, filter, Optional.empty(), projections, layout, Optional.empty(), OptionalInt.empty())
                .apply(DynamicFilter.EMPTY);
    }
}
