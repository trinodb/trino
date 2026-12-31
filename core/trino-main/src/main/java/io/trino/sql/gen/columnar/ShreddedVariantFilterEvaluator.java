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

import io.trino.annotation.NotThreadSafe;
import io.trino.operator.project.InputChannels;
import io.trino.operator.project.PageFilter;
import io.trino.operator.project.SelectedPositions;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.SourcePage;
import io.trino.sql.PlannerContext;
import io.trino.sql.gen.variant.ShreddedVariantPlans;
import io.trino.sql.gen.variant.ShreddedVariantReader;
import io.trino.sql.gen.variant.ShreddedVariantReader.ShreddedInput;
import io.trino.sql.gen.variant.ShreddedVariantReader.SplitPositions;
import io.trino.sql.gen.variant.VariantPaths;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.IrExpressions;
import io.trino.sql.ir.Logical;
import io.trino.sql.planner.Symbol;
import io.trino.type.CharVarcharCoercion;

import java.util.Map;
import java.util.Optional;
import java.util.function.BiFunction;
import java.util.function.Supplier;

import static io.trino.spi.type.VariantType.VARIANT;
import static io.trino.sql.gen.columnar.ColumnarFilterEvaluators.createColumnarFilterEvaluator;
import static io.trino.sql.gen.variant.VariantPaths.extractVariantPaths;
import static io.trino.sql.ir.IrUtils.preOrder;
import static io.trino.type.JsonType.JSON;
import static java.util.Objects.requireNonNull;

/// Evaluates a filter on the shredded columns of its `VARIANT` inputs, where they have the fields that the filter reads.
///
/// Rows with a value that is not in a shredded column are evaluated by the original filter, as is every row of a page that is
/// not shredded.
@NotThreadSafe
final class ShreddedVariantFilterEvaluator
        implements FilterEvaluator
{
    // Evaluating two sets of positions only pays off if most rows are shredded
    private static final int MIN_ROWS_PER_UNSHREDDED_ROW = 2;

    /// Returns empty if the filter has no path to read from a shredded column.
    static Optional<Supplier<FilterEvaluator>> createShreddedVariantFilterEvaluator(
            CharVarcharCoercion charVarcharCoercion,
            ColumnarFilterCompiler compiler,
            BiFunction<Expression, Map<Symbol, Integer>, Supplier<PageFilter>> pageFilterCompiler,
            Expression filter,
            Map<Symbol, Integer> layout,
            boolean filterReorderingEnabled)
    {
        Optional<VariantPaths> variantPaths = extractVariantPaths(filter, layout);
        if (variantPaths.isEmpty()) {
            return Optional.empty();
        }

        VariantPaths paths = variantPaths.orElseThrow();
        PlannerContext plannerContext = compiler.getPlannerContext();
        Supplier<PageFilter> originalFilter = pageFilterCompiler.apply(filter, paths.layout());
        ShreddedVariantPlans<FilterEvaluator> plans = new ShreddedVariantPlans<>(paths, types -> {
            Expression rewritten = paths.rewrite(types, plannerContext.getMetadata(), plannerContext.getTypeManager(), charVarcharCoercion);
            Map<Symbol, Integer> rewrittenLayout = paths.rewrittenLayout(types);
            FallbackFilterCompiler rowWiseCompiler = FallbackFilterCompiler.pageFiltersOnly(pageFilterCompiler, rewrittenLayout);
            // The terms of a logical expression are not evaluated for the same rows as in the original filter, which can hide an error
            if (preOrder(rewritten).anyMatch(Logical.class::isInstance) && mayFail(plannerContext, charVarcharCoercion, rewritten)) {
                return rowWiseCompiler.compile(rewritten);
            }
            return createColumnarFilterEvaluator(charVarcharCoercion, rewritten, rewrittenLayout, compiler, Optional.of(rowWiseCompiler), filterReorderingEnabled, false)
                    .orElseGet(() -> rowWiseCompiler.compile(rewritten));
        });
        return Optional.of(() -> new ShreddedVariantFilterEvaluator(paths.inputChannels(), new PageFilterEvaluator(originalFilter.get()), new ShreddedVariantReader<>(plans)));
    }

    private static boolean mayFail(PlannerContext plannerContext, CharVarcharCoercion charVarcharCoercion, Expression expression)
    {
        // A cast of a VARIANT or JSON object to VARCHAR fails, while casts to VARCHAR are normally assumed to never fail
        return preOrder(expression).anyMatch(node -> node instanceof Cast cast && (cast.expression().type().equals(VARIANT) || cast.expression().type().equals(JSON))) ||
                IrExpressions.mayFail(plannerContext, charVarcharCoercion, expression);
    }

    private final InputChannels inputChannels;
    // Evaluates the filter as written on the input channels
    private final FilterEvaluator originalEvaluator;
    private final ShreddedVariantReader<FilterEvaluator> reader;

    private ShreddedVariantFilterEvaluator(InputChannels inputChannels, FilterEvaluator originalEvaluator, ShreddedVariantReader<FilterEvaluator> reader)
    {
        this.inputChannels = requireNonNull(inputChannels, "inputChannels is null");
        this.originalEvaluator = requireNonNull(originalEvaluator, "originalEvaluator is null");
        this.reader = requireNonNull(reader, "reader is null");
    }

    @Override
    public boolean hasRowWiseTerm()
    {
        // The rows that are not shredded are evaluated row by row, and can fail
        return true;
    }

    @Override
    public SelectionResult evaluate(ConnectorSession session, SelectedPositions activePositions, SourcePage page)
    {
        if (activePositions.isEmpty()) {
            return new SelectionResult(activePositions, 0);
        }

        SourcePage inputPage = inputChannels.getInputChannels(page);
        Optional<ShreddedInput<FilterEvaluator>> shreddedInput = reader.read(inputPage, activePositions);
        if (shreddedInput.isEmpty()) {
            return originalEvaluator.evaluate(session, activePositions, inputPage);
        }

        ShreddedInput<FilterEvaluator> input = shreddedInput.orElseThrow();
        int unshreddedCount = input.unshreddedCount();
        if ((long) unshreddedCount * MIN_ROWS_PER_UNSHREDDED_ROW > activePositions.size()) {
            return originalEvaluator.evaluate(session, activePositions, inputPage);
        }

        try {
            if (unshreddedCount == 0) {
                return evaluateShredded(session, activePositions, input);
            }
            return evaluateMixed(session, input);
        }
        catch (RuntimeException _) {
            input.throwIfLoadFailed();
            // The rows were not evaluated in order, so another row may have to fail first. The original filter reports the
            // error of the first row that fails.
            return originalEvaluator.evaluate(session, activePositions, inputPage);
        }
    }

    private static SelectionResult evaluateShredded(ConnectorSession session, SelectedPositions activePositions, ShreddedInput<FilterEvaluator> input)
    {
        return input.plan().evaluate(session, activePositions, input.page());
    }

    private SelectionResult evaluateMixed(ConnectorSession session, ShreddedInput<FilterEvaluator> input)
    {
        SplitPositions positions = input.splitPositions();
        SelectionResult shredded = evaluateShredded(session, positions.shredded(), input);
        SelectionResult unshredded = originalEvaluator.evaluate(session, positions.unshredded(), input.page());
        return new SelectionResult(
                shredded.selectedPositions().union(unshredded.selectedPositions()),
                shredded.filterTimeNanos() + unshredded.filterTimeNanos());
    }
}
