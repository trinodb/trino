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

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.operator.project.PageFilter;
import io.trino.sql.gen.variant.VariantPaths;
import io.trino.sql.ir.Expression;
import io.trino.sql.planner.Symbol;
import io.trino.type.CharVarcharCoercion;

import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.Supplier;

import static io.trino.spi.type.VariantType.VARIANT;
import static io.trino.sql.gen.columnar.ShreddedVariantFilterEvaluator.createShreddedVariantFilterEvaluator;
import static io.trino.sql.gen.variant.VariantPaths.extractVariantPaths;
import static java.util.Objects.requireNonNull;

/// Creates the evaluators for expressions that can not be evaluated by a [ColumnarFilter] on the columns of the page.
final class FallbackFilterCompiler
{
    private final BiFunction<Expression, Map<Symbol, Integer>, Supplier<PageFilter>> pageFilterCompiler;
    private final Map<Symbol, Integer> layout;
    // Empty if there is no variant that can be shredded
    private final Optional<Function<Expression, Optional<Supplier<FilterEvaluator>>>> shreddedVariantCompiler;

    /// Evaluates an expression on the shredded columns of a variant if it reads any, and otherwise row by row.
    static FallbackFilterCompiler withShreddedVariants(
            CharVarcharCoercion charVarcharCoercion,
            ColumnarFilterCompiler columnarFilterCompiler,
            BiFunction<Expression, Map<Symbol, Integer>, Supplier<PageFilter>> pageFilterCompiler,
            Map<Symbol, Integer> layout,
            boolean filterReorderingEnabled)
    {
        if (layout.keySet().stream().noneMatch(symbol -> symbol.type().equals(VARIANT))) {
            return pageFiltersOnly(pageFilterCompiler, layout);
        }
        return new FallbackFilterCompiler(
                pageFilterCompiler,
                layout,
                Optional.of(expression -> createShreddedVariantFilterEvaluator(charVarcharCoercion, columnarFilterCompiler, pageFilterCompiler, expression, layout, filterReorderingEnabled)));
    }

    /// Evaluates every expression row by row.
    static FallbackFilterCompiler pageFiltersOnly(BiFunction<Expression, Map<Symbol, Integer>, Supplier<PageFilter>> pageFilterCompiler, Map<Symbol, Integer> layout)
    {
        return new FallbackFilterCompiler(pageFilterCompiler, layout, Optional.empty());
    }

    private FallbackFilterCompiler(
            BiFunction<Expression, Map<Symbol, Integer>, Supplier<PageFilter>> pageFilterCompiler,
            Map<Symbol, Integer> layout,
            Optional<Function<Expression, Optional<Supplier<FilterEvaluator>>>> shreddedVariantCompiler)
    {
        this.pageFilterCompiler = requireNonNull(pageFilterCompiler, "pageFilterCompiler is null");
        this.layout = ImmutableMap.copyOf(layout);
        this.shreddedVariantCompiler = requireNonNull(shreddedVariantCompiler, "shreddedVariantCompiler is null");
    }

    Supplier<FilterEvaluator> compile(Expression expression)
    {
        return compileShreddedVariantFilter(expression).orElseGet(() -> {
            Supplier<PageFilter> pageFilter = pageFilterCompiler.apply(expression, layout);
            return () -> new PageFilterEvaluator(pageFilter.get());
        });
    }

    /// Returns empty if the expression has no path to read from a shredded column.
    Optional<Supplier<FilterEvaluator>> compileShreddedVariantFilter(Expression expression)
    {
        return shreddedVariantCompiler.flatMap(compiler -> compiler.apply(expression));
    }

    /// Returns the variant columns that [#compile] reads shredded columns of.
    Set<Integer> shreddedVariantChannels(Expression expression)
    {
        if (shreddedVariantCompiler.isEmpty()) {
            return ImmutableSet.of();
        }
        return extractVariantPaths(expression, layout)
                .map(VariantPaths::variantPageChannels)
                .orElse(ImmutableSet.of());
    }
}
