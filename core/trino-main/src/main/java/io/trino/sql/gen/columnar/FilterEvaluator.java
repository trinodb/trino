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
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.In;
import io.trino.sql.ir.IrExpressions;
import io.trino.sql.ir.IsNull;
import io.trino.sql.ir.Logical;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.DeterminismEvaluator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolsExtractor;
import io.trino.type.CharVarcharCoercion;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import java.util.function.Supplier;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.metadata.GlobalFunctionCatalog.isBuiltinFunctionName;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.sql.gen.columnar.AndFilterEvaluator.createAndExpressionEvaluator;
import static io.trino.sql.gen.columnar.OrFilterEvaluator.createOrExpressionEvaluator;
import static io.trino.sql.gen.columnar.PageBoundsFilterEvaluator.boundsAware;
import static io.trino.sql.ir.IrExpressions.mayFail;
import static io.trino.sql.ir.IrUtils.preOrder;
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
                SelectNoneEvaluator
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
            Function<Expression, Supplier<PageFilter>> pageFilterCompiler,
            boolean filterReorderingEnabled)
    {
        if (columnarFilterEvaluationEnabled && filter.isPresent()) {
            return createColumnarFilterEvaluator(charVarcharCoercion, filter.get(), layout, columnarFilterCompiler, Optional.of(pageFilterCompiler), filterReorderingEnabled, false);
        }
        return Optional.empty();
    }

    // Returns empty unless the whole expression can be evaluated columnarly.
    static Optional<Supplier<FilterEvaluator>> createColumnarFilterEvaluator(CharVarcharCoercion charVarcharCoercion, Expression expression, Map<Symbol, Integer> layout, ColumnarFilterCompiler compiler, boolean filterReorderingEnabled, boolean dynamicFilter)
    {
        return createColumnarFilterEvaluator(charVarcharCoercion, expression, layout, compiler, Optional.empty(), filterReorderingEnabled, dynamicFilter);
    }

    // With a page filter compiler, AND and OR terms that cannot be evaluated columnarly are evaluated row by row,
    // and the result is empty when a single page filter would evaluate the whole expression.
    static Optional<Supplier<FilterEvaluator>> createColumnarFilterEvaluator(
            CharVarcharCoercion charVarcharCoercion,
            Expression expression,
            Map<Symbol, Integer> layout,
            ColumnarFilterCompiler compiler,
            Optional<Function<Expression, Supplier<PageFilter>>> pageFilterCompiler,
            boolean filterReorderingEnabled,
            boolean dynamicFilter)
    {
        return switch (expression) {
            case Constant constant when constant.value() instanceof Boolean booleanValue -> booleanValue ? Optional.of(SelectAllEvaluator::new) : Optional.of(SelectNoneEvaluator::new);
            case Constant constant when constant.type().equals(BOOLEAN) && constant.value() == null -> Optional.of(SelectNoneEvaluator::new);
            case Reference reference when reference.type().equals(BOOLEAN) -> createReferenceExpressionEvaluator(charVarcharCoercion, compiler, reference, layout, dynamicFilter);
            case Call call -> {
                if (isNotExpression(call)) {
                    yield createNotExpressionEvaluator(charVarcharCoercion, compiler, pageFilterCompiler, call, layout, filterReorderingEnabled, dynamicFilter);
                }
                yield wrapBoundsAware(call, layout, createCallExpressionEvaluator(charVarcharCoercion, compiler, call, layout, dynamicFilter), dynamicFilter);
            }
            // A filter does not select null, so replacing null with false changes nothing
            case Coalesce coalesce when isBooleanReferenceOrFalse(coalesce) -> createColumnarFilterEvaluator(charVarcharCoercion, coalesce.operands().getFirst(), layout, compiler, pageFilterCompiler, filterReorderingEnabled, dynamicFilter);
            case IsNull isNull -> createIsNullExpressionEvaluator(charVarcharCoercion, compiler, isNull, layout, dynamicFilter);
            case Logical logical when SameColumnRange.isFusedRange(logical) -> wrapBoundsAware(logical, layout, createReferenceExpressionEvaluator(charVarcharCoercion, compiler, logical, layout, dynamicFilter), dynamicFilter);
            // Columnar evaluation reads the column once per term, while row-wise evaluation tests all terms in a single loop.
            // A dynamic filter has no row-wise evaluation and would not be applied at all.
            // TODO the same holds for an OR without NOT, such as x < 1 OR x > 5
            case Logical logical when !dynamicFilter && readsSingleColumn(logical) && containsNegatedPredicate(logical) -> Optional.empty();
            case Logical logical when logical.operator() == Logical.Operator.AND -> createAndExpressionEvaluator(charVarcharCoercion, compiler, pageFilterCompiler, logical, layout, filterReorderingEnabled, dynamicFilter);
            case Logical logical when logical.operator() == Logical.Operator.OR -> createOrExpressionEvaluator(charVarcharCoercion, compiler, pageFilterCompiler, logical, layout, filterReorderingEnabled, dynamicFilter);
            case In in -> createInExpressionEvaluator(charVarcharCoercion, compiler, in, layout, dynamicFilter);
            default -> Optional.empty();
        };
    }

    private static boolean readsSingleColumn(Expression expression)
    {
        return SymbolsExtractor.extractUnique(expression).size() == 1;
    }

    // IS NOT NULL and NOT over a boolean column do not count
    private static boolean containsNegatedPredicate(Expression expression)
    {
        return preOrder(expression).anyMatch(node -> node instanceof Call call
                && isNotExpression(call)
                && !(call.arguments().getFirst() instanceof IsNull || call.arguments().getFirst() instanceof Reference));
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

    private static Optional<Supplier<FilterEvaluator>> createInExpressionEvaluator(CharVarcharCoercion charVarcharCoercion, ColumnarFilterCompiler compiler, In in, Map<Symbol, Integer> layout, boolean dynamicFilter)
    {
        Optional<Supplier<ColumnarFilter>> compiledFilter = compiler.generateFilter(charVarcharCoercion, in, layout, dynamicFilter);
        return compiledFilter.map(filterSupplier -> () -> createDictionaryAwareEvaluator(filterSupplier.get()));
    }

    // Same evaluator as the one created for the IN expression over the reference and the values, which must be distinct and not null.
    // Returns empty when that IN expression would not be compiled to the dynamic filter IN.
    static Optional<Supplier<FilterEvaluator>> createInSetDynamicFilterEvaluator(CharVarcharCoercion charVarcharCoercion, ColumnarFilterCompiler compiler, Reference reference, List<Object> distinctNonNullValues, Map<Symbol, Integer> layout)
    {
        Optional<Supplier<ColumnarFilter>> compiledFilter = compiler.generateInSetDynamicFilter(charVarcharCoercion, reference, distinctNonNullValues, layout);
        return compiledFilter.map(filterSupplier -> () -> createDictionaryAwareEvaluator(filterSupplier.get()));
    }

    private static Optional<Supplier<FilterEvaluator>> createReferenceExpressionEvaluator(CharVarcharCoercion charVarcharCoercion, ColumnarFilterCompiler compiler, Expression expression, Map<Symbol, Integer> layout, boolean dynamicFilter)
    {
        Optional<Supplier<ColumnarFilter>> compiledFilter = compiler.generateFilter(charVarcharCoercion, expression, layout, dynamicFilter);
        return compiledFilter.map(filterSupplier -> () -> createDictionaryAwareEvaluator(filterSupplier.get()));
    }

    private static Optional<Supplier<FilterEvaluator>> createCallExpressionEvaluator(CharVarcharCoercion charVarcharCoercion, ColumnarFilterCompiler compiler, Call call, Map<Symbol, Integer> layout, boolean dynamicFilter)
    {
        Optional<Supplier<ColumnarFilter>> compiledFilter = compiler.generateFilter(charVarcharCoercion, call, layout, dynamicFilter);
        boolean isDeterministic = DeterminismEvaluator.isDeterministic(call);
        return compiledFilter.map(filterSupplier -> () -> {
            ColumnarFilter filter = filterSupplier.get();
            return filter.getInputChannels().size() == 1 && isDeterministic ? createDictionaryAwareEvaluator(filter) : new ColumnarFilterEvaluator(filter);
        });
    }

    // Selects the rows where the argument is FALSE. Rows where it is NULL are not selected.
    private static Optional<Supplier<FilterEvaluator>> createNotExpressionEvaluator(CharVarcharCoercion charVarcharCoercion, ColumnarFilterCompiler compiler, Optional<Function<Expression, Supplier<PageFilter>>> pageFilterCompiler, Call notCall, Map<Symbol, Integer> layout, boolean filterReorderingEnabled, boolean dynamicFilter)
    {
        checkArgument(isNotExpression(notCall), "call %s should be not", notCall);
        return switch (notCall.arguments().getFirst()) {
            case Constant constant -> Boolean.FALSE.equals(constant.value()) ? Optional.of(SelectAllEvaluator::new) : Optional.of(SelectNoneEvaluator::new);
            case Call innerNot when isNotExpression(innerNot) -> createColumnarFilterEvaluator(charVarcharCoercion, innerNot.arguments().getFirst(), layout, compiler, pageFilterCompiler, filterReorderingEnabled, dynamicFilter);
            case Logical logical -> {
                // De Morgan's laws hold in three-valued logic
                List<Expression> negatedTerms = logical.terms().stream()
                        .map(term -> new Call(notCall.function(), ImmutableList.of(term)))
                        .collect(toImmutableList());
                yield createColumnarFilterEvaluator(charVarcharCoercion, new Logical(logical.operator().flip(), negatedTerms), layout, compiler, pageFilterCompiler, filterReorderingEnabled, dynamicFilter);
            }
            // NOT IN over constants is never true when the list contains a NULL
            case In in when in.value() instanceof Reference
                    && in.valueList().stream().allMatch(Constant.class::isInstance)
                    && in.valueList().stream().anyMatch(IrExpressions::isConstantNull) -> Optional.of(SelectNoneEvaluator::new);
            case Call _, Coalesce _, IsNull _, In _, Reference _ -> createCallExpressionEvaluator(charVarcharCoercion, compiler, notCall, layout, dynamicFilter);
            default -> Optional.empty();
        };
    }

    private static Optional<Supplier<FilterEvaluator>> createIsNullExpressionEvaluator(CharVarcharCoercion charVarcharCoercion, ColumnarFilterCompiler compiler, IsNull isNull, Map<Symbol, Integer> layout, boolean dynamicFilter)
    {
        Optional<Supplier<ColumnarFilter>> compiledFilter = compiler.generateFilter(charVarcharCoercion, isNull, layout, dynamicFilter);
        return compiledFilter.map(filterSupplier -> () -> createDictionaryAwareEvaluator(filterSupplier.get()));
    }

    // DynamicPageFilter wraps each column evaluator with its full domain directly
    private static Optional<Supplier<FilterEvaluator>> wrapBoundsAware(
            Expression expression,
            Map<Symbol, Integer> layout,
            Optional<Supplier<FilterEvaluator>> evaluator,
            boolean dynamicFilter)
    {
        return dynamicFilter ? evaluator : evaluator.map(delegate -> boundsAware(expression, layout, delegate));
    }

    private static FilterEvaluator createDictionaryAwareEvaluator(ColumnarFilter filter)
    {
        checkArgument(filter.getInputChannels().size() == 1, "filter should have 1 input channel");
        return new ColumnarFilterEvaluator(new DictionaryAwareColumnarFilter(filter));
    }
}
