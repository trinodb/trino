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
import com.google.common.collect.ImmutableSet;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Logical;
import io.trino.sql.planner.DeterminismEvaluator;
import io.trino.sql.planner.Symbol;
import io.trino.type.CharVarcharCoercion;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Supplier;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.sql.ir.IrUtils.logicalExpression;
import static io.trino.sql.planner.SymbolsExtractor.extractUnique;

final class LogicalTermEvaluators
{
    private LogicalTermEvaluators() {}

    /**
     * Creates the evaluators for the terms of an AND or OR, in term order. A term that cannot be evaluated columnarly
     * is evaluated row by row. When it reads a single column, it takes in the adjacent terms that read only
     * that column, because one pass over a dictionary can then answer all of them. Adjacent terms that each read several
     * columns are also evaluated together, unless that would hide a variant column from {@link ShreddedVariantFilterEvaluator}.
     * <p>
     * Returns empty when all terms end up in a single evaluator from the fallback compiler, or when some term cannot be
     * evaluated columnarly and there is no fallback compiler.
     */
    static Optional<List<Supplier<FilterEvaluator>>> createTermEvaluators(
            CharVarcharCoercion charVarcharCoercion,
            ColumnarFilterCompiler compiler,
            Optional<FallbackFilterCompiler> fallbackCompiler,
            Logical.Operator operator,
            List<Expression> terms,
            Map<Symbol, Integer> layout,
            boolean filterReorderingEnabled,
            boolean dynamicFilter)
    {
        List<TermRun> runs = new ArrayList<>();
        for (Expression term : terms) {
            Optional<Supplier<FilterEvaluator>> evaluator = FilterEvaluator.createColumnarFilterEvaluator(charVarcharCoercion, term, layout, compiler, fallbackCompiler, filterReorderingEnabled, dynamicFilter);
            if (evaluator.isEmpty() && fallbackCompiler.isEmpty()) {
                return Optional.empty();
            }
            TermRun run = new TermRun(ImmutableList.of(term), evaluator, fallbackCompiler.map(fallback -> fallback.shreddedVariantChannels(term)).orElse(ImmutableSet.of()));
            while (!runs.isEmpty() && runs.getLast().canMergeRowWise(run) && runs.getLast().keepsVariantPaths(run)) {
                run = runs.removeLast().mergeRowWise(run);
            }
            runs.add(run);
        }
        if (runs.size() == 1 && runs.getFirst().isRowWise()) {
            return Optional.empty();
        }

        return Optional.of(runs.stream()
                .map(run -> run.columnarEvaluator().orElseGet(() -> fallbackCompiler.orElseThrow().compile(logicalExpression(operator, run.terms()))))
                .collect(toImmutableList()));
    }

    /**
     * Either a single term with a columnar evaluator, or adjacent terms that are evaluated together row by row
     *
     * @param variantChannels the variant columns with fields that {@link ShreddedVariantFilterEvaluator} can read
     */
    private record TermRun(List<Expression> terms, Optional<Supplier<FilterEvaluator>> columnarEvaluator, Set<Integer> variantChannels)
    {
        boolean isRowWise()
        {
            return columnarEvaluator.isEmpty();
        }

        boolean canMergeRowWise(TermRun next)
        {
            Set<Symbol> symbols = extractUnique(terms);
            Set<Symbol> nextSymbols = extractUnique(next.terms);
            if (symbols.size() == 1 || nextSymbols.size() == 1) {
                return symbols.equals(nextSymbols) && (isRowWise() || next.isRowWise());
            }
            return isRowWise() && next.isRowWise();
        }

        // Only the columns that the first term needs are loaded for all rows, and a variant has to be loaded to use its
        // shredded columns. The fields of a non-deterministic expression are not used at all.
        boolean keepsVariantPaths(TermRun next)
        {
            return variantChannels.containsAll(next.variantChannels) &&
                    (variantChannels.isEmpty() || next.terms.stream().allMatch(DeterminismEvaluator::isDeterministic));
        }

        TermRun mergeRowWise(TermRun next)
        {
            return new TermRun(ImmutableList.<Expression>builder().addAll(terms).addAll(next.terms).build(), Optional.empty(), variantChannels);
        }
    }
}
