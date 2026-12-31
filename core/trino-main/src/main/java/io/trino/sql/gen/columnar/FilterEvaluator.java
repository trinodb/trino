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
import io.trino.spi.function.CatalogSchemaFunctionName;
import io.trino.sql.PlannerContext;
import io.trino.sql.gen.columnar.DynamicPageFilter.DynamicFilterEvaluator;
import io.trino.sql.ir.Booleans;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Coalesce;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.type.CharVarcharCoercion;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.BiFunction;
import java.util.function.Supplier;

import static io.trino.metadata.GlobalFunctionCatalog.isBuiltinFunctionName;
import static io.trino.sql.ir.IrExpressions.mayFail;
import static io.trino.type.BooleanOperators.NOT_FUNCTION_NAME;

/**
 * Used by PageProcessor to evaluate filter expression on input Page.
 * <p>
 * Implementations handle dictionary aware processing through {@link DictionaryAwareColumnarFilter}.
 */
public sealed interface FilterEvaluator
        permits AndFilterEvaluator,
                ColumnarFilterEvaluator,
                DynamicFilterEvaluator,
                OrFilterEvaluator,
                PageBoundsFilterEvaluator,
                PageFilterEvaluator,
                SelectAllEvaluator,
                SelectNoneEvaluator,
                ShreddedVariantFilterEvaluator
{
    SelectionResult evaluate(ConnectorSession session, SelectedPositions activePositions, SourcePage page);

    // An AND or OR with a term evaluated row by row, at any depth, keeps its written order. An earlier term may guard
    // the row-wise one against failing, and mayFail is not trusted to rule that out for arbitrary expressions.
    default boolean hasRowWiseTerm()
    {
        return false;
    }

    record SelectionResult(SelectedPositions selectedPositions, long filterTimeNanos) {}

    static Optional<Supplier<FilterEvaluator>> createColumnarFilterEvaluator(
            CharVarcharCoercion charVarcharCoercion,
            boolean columnarFilterEvaluationEnabled,
            Optional<Expression> filter,
            Map<Symbol, Integer> layout,
            ColumnarFilterCompiler columnarFilterCompiler,
            BiFunction<Expression, Map<Symbol, Integer>, Supplier<PageFilter>> pageFilterCompiler,
            boolean filterReorderingEnabled)
    {
        if (!columnarFilterEvaluationEnabled || filter.isEmpty()) {
            return Optional.empty();
        }
        FallbackFilterCompiler fallbackCompiler = FallbackFilterCompiler.withShreddedVariants(charVarcharCoercion, columnarFilterCompiler, pageFilterCompiler, layout, filterReorderingEnabled);
        return ColumnarFilterEvaluators.createColumnarFilterEvaluator(charVarcharCoercion, filter.get(), layout, columnarFilterCompiler, Optional.of(fallbackCompiler), filterReorderingEnabled, false)
                .or(() -> fallbackCompiler.compileShreddedVariantFilter(filter.get()));
    }

    // Returns empty unless the whole expression can be evaluated columnarly.
    static Optional<Supplier<FilterEvaluator>> createColumnarFilterEvaluator(CharVarcharCoercion charVarcharCoercion, Expression expression, Map<Symbol, Integer> layout, ColumnarFilterCompiler compiler, boolean filterReorderingEnabled, boolean dynamicFilter)
    {
        return ColumnarFilterEvaluators.createColumnarFilterEvaluator(charVarcharCoercion, expression, layout, compiler, Optional.empty(), filterReorderingEnabled, dynamicFilter);
    }

    static boolean isNotExpression(Call call)
    {
        CatalogSchemaFunctionName functionName = call.function().name();
        return isBuiltinFunctionName(functionName) && functionName.functionName().equals(NOT_FUNCTION_NAME);
    }

    // COALESCE(reference, false), which subquery rewrites produce
    static boolean isBooleanReferenceOrFalse(Coalesce coalesce)
    {
        return coalesce.operands().size() == 2
                && coalesce.operands().getFirst() instanceof Reference
                && coalesce.operands().getLast().equals(Booleans.FALSE);
    }

    // Reordering can expose a term that may fail to rows that an earlier term would have filtered out,
    // changing SQL short-circuit semantics. Only reorder when every term is guaranteed not to fail.
    static boolean isReorderingSafe(PlannerContext plannerContext, CharVarcharCoercion charVarcharCoercion, List<Expression> terms)
    {
        return terms.stream().noneMatch(term -> mayFail(plannerContext, charVarcharCoercion, term));
    }

    // Same evaluator as the one created for the IN expression over the reference and the values, which must be distinct and not null.
    // Returns empty when that IN expression would not be compiled to the dynamic filter IN.
    static Optional<Supplier<FilterEvaluator>> createInSetDynamicFilterEvaluator(CharVarcharCoercion charVarcharCoercion, ColumnarFilterCompiler compiler, Reference reference, List<Object> distinctNonNullValues, Map<Symbol, Integer> layout)
    {
        Optional<Supplier<ColumnarFilter>> compiledFilter = compiler.generateInSetDynamicFilter(charVarcharCoercion, reference, distinctNonNullValues, layout);
        return compiledFilter.map(filterSupplier -> () -> ColumnarFilterEvaluators.createDictionaryAwareEvaluator(filterSupplier.get()));
    }
}
