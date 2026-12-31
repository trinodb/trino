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

import com.google.common.base.Suppliers;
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
import io.trino.sql.ir.Expression;
import io.trino.sql.planner.Symbol;
import io.trino.type.CharVarcharCoercion;
import jakarta.annotation.Nullable;

import java.util.Map;
import java.util.Optional;
import java.util.function.BiFunction;
import java.util.function.Supplier;

import static io.trino.sql.gen.columnar.ColumnarFilterEvaluators.createColumnarFilterEvaluator;
import static io.trino.sql.gen.variant.VariantPaths.extractVariantPaths;
import static java.util.Objects.requireNonNull;

/// Evaluates a filter on the shredded columns of its `VARIANT` inputs, where they have the fields that the filter reads.
///
/// Rows with a value that is not in a shredded column, or that does not fit the integer type it is cast to, are evaluated by the
/// original filter, as is every row of a page that is not shredded.
///
/// The terms of an AND or OR on the shredded columns are evaluated like those on ordinary columns, see [AndFilterEvaluator]. A term
/// of an AND is then not evaluated for the rows where an earlier term is NULL. The second bound of a range is evaluated together with
/// the first one, see [SameColumnRange], so the terms between them are not evaluated for the rows that it excludes. The original
/// filter does evaluate the terms for these rows, so an error in such a row may not be reported. This includes NOT (x OR y), which is
/// evaluated as an AND.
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
        // Often every page is shredded, so the original filter is compiled when a page first needs it, once for all drivers
        Supplier<Supplier<PageFilter>> originalFilter = Suppliers.memoize(() -> pageFilterCompiler.apply(filter, paths.layout()));
        ShreddedVariantPlans<FilterEvaluator> plans = new ShreddedVariantPlans<>(paths, types -> {
            Expression rewritten = paths.rewrite(types, plannerContext.getMetadata(), plannerContext.getTypeManager(), charVarcharCoercion);
            Map<Symbol, Integer> rewrittenLayout = paths.rewrittenLayout(types);
            FallbackFilterCompiler rowWiseCompiler = FallbackFilterCompiler.pageFiltersOnly(pageFilterCompiler, rewrittenLayout);
            return createColumnarFilterEvaluator(charVarcharCoercion, rewritten, rewrittenLayout, compiler, Optional.of(rowWiseCompiler), filterReorderingEnabled, false)
                    .orElseGet(() -> rowWiseCompiler.compile(rewritten));
        });
        return Optional.of(() -> new ShreddedVariantFilterEvaluator(paths.inputChannels(), () -> new PageFilterEvaluator(originalFilter.get().get()), new ShreddedVariantReader<>(plans)));
    }

    private final InputChannels inputChannels;
    private final Supplier<FilterEvaluator> originalEvaluatorSupplier;
    private final ShreddedVariantReader<FilterEvaluator> reader;

    @Nullable
    private FilterEvaluator originalEvaluator;

    /// @param originalEvaluatorSupplier called when a page first needs it, for an evaluator of the filter as written on the input
    ///         channels
    private ShreddedVariantFilterEvaluator(InputChannels inputChannels, Supplier<FilterEvaluator> originalEvaluatorSupplier, ShreddedVariantReader<FilterEvaluator> reader)
    {
        this.inputChannels = requireNonNull(inputChannels, "inputChannels is null");
        this.originalEvaluatorSupplier = requireNonNull(originalEvaluatorSupplier, "originalEvaluatorSupplier is null");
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
            return originalEvaluator().evaluate(session, activePositions, inputPage);
        }

        ShreddedInput<FilterEvaluator> input = shreddedInput.orElseThrow();
        int unshreddedCount = input.unshreddedCount();
        if ((long) unshreddedCount * MIN_ROWS_PER_UNSHREDDED_ROW > activePositions.size()) {
            return originalEvaluator().evaluate(session, activePositions, inputPage);
        }

        if (unshreddedCount > 0) {
            // A failure to compile the original filter must not be caught below, which would compile it again
            originalEvaluator();
        }
        try {
            if (unshreddedCount == 0) {
                return evaluateShredded(session, activePositions, input);
            }
            return evaluateMixed(session, input);
        }
        catch (RuntimeException e) {
            if (Thread.currentThread().isInterrupted()) {
                throw e;
            }
            input.throwIfLoadFailed();
            // The rows were not evaluated in order, so another row may have to fail first. The original filter reports the
            // error of the first row that fails.
            return originalEvaluator().evaluate(session, activePositions, inputPage);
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
        SelectionResult unshredded = originalEvaluator().evaluate(session, positions.unshredded(), input.page());
        return new SelectionResult(
                shredded.selectedPositions().union(unshredded.selectedPositions()),
                shredded.filterTimeNanos() + unshredded.filterTimeNanos());
    }

    private FilterEvaluator originalEvaluator()
    {
        if (originalEvaluator == null) {
            originalEvaluator = originalEvaluatorSupplier.get();
        }
        return originalEvaluator;
    }
}
