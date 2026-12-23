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
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Logical;
import io.trino.sql.planner.Symbol;
import io.trino.type.CharVarcharCoercion;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Supplier;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.sql.planner.SymbolsExtractor.extractUnique;

final class LogicalTermEvaluators
{
    private LogicalTermEvaluators() {}

    /**
     * Creates the evaluators for the terms of an AND or OR, in term order. Each run of adjacent terms that cannot be
     * evaluated columnarly becomes a single {@link PageFilterEvaluator}. A run that reads a single column also takes in
     * the adjacent terms that read only that column, because one pass over a dictionary can then answer all of them.
     * <p>
     * Returns empty when no term is left to evaluate columnarly, or when some term cannot be and there is no page filter compiler.
     */
    static Optional<List<Supplier<FilterEvaluator>>> createTermEvaluators(
            CharVarcharCoercion charVarcharCoercion,
            ColumnarFilterCompiler compiler,
            Optional<Function<Expression, Supplier<PageFilter>>> pageFilterCompiler,
            Logical logical,
            Map<Symbol, Integer> layout,
            boolean filterReorderingEnabled,
            boolean dynamicFilter)
    {
        List<TermRun> initialRuns = new ArrayList<>();
        for (Expression term : logical.terms()) {
            Optional<Supplier<FilterEvaluator>> evaluator = FilterEvaluator.createColumnarFilterEvaluator(charVarcharCoercion, term, layout, compiler, pageFilterCompiler, filterReorderingEnabled, dynamicFilter);
            if (evaluator.isEmpty() && pageFilterCompiler.isEmpty()) {
                return Optional.empty();
            }
            TermRun run = new TermRun(ImmutableList.of(term), evaluator);
            if (run.isRowWise() && !initialRuns.isEmpty() && initialRuns.getLast().isRowWise()) {
                run = initialRuns.removeLast().mergeRowWise(run);
            }
            initialRuns.add(run);
        }

        // Runs are complete here, so a run that reads several columns never takes in a columnar term
        List<TermRun> runs = new ArrayList<>();
        for (TermRun run : initialRuns) {
            while (!runs.isEmpty() && (run.isRowWise() || runs.getLast().isRowWise()) && run.readsSameSingleColumn(runs.getLast())) {
                run = runs.removeLast().mergeRowWise(run);
            }
            runs.add(run);
        }
        if (runs.stream().allMatch(TermRun::isRowWise)) {
            return Optional.empty();
        }

        return Optional.of(runs.stream()
                .map(run -> run.columnarEvaluator().orElseGet(() -> createPageFilterEvaluator(pageFilterCompiler.orElseThrow(), logical.operator(), run.terms())))
                .collect(toImmutableList()));
    }

    private static Supplier<FilterEvaluator> createPageFilterEvaluator(Function<Expression, Supplier<PageFilter>> pageFilterCompiler, Logical.Operator operator, List<Expression> terms)
    {
        Expression expression = terms.size() == 1 ? terms.getFirst() : new Logical(operator, terms);
        Supplier<PageFilter> pageFilter = pageFilterCompiler.apply(expression);
        return () -> new PageFilterEvaluator(pageFilter.get());
    }

    /**
     * Either a single term with a columnar evaluator, or adjacent terms that are evaluated together row by row
     */
    private record TermRun(List<Expression> terms, Optional<Supplier<FilterEvaluator>> columnarEvaluator)
    {
        boolean isRowWise()
        {
            return columnarEvaluator.isEmpty();
        }

        boolean readsSameSingleColumn(TermRun other)
        {
            Set<Symbol> symbols = extractUnique(terms);
            return symbols.size() == 1 && symbols.equals(extractUnique(other.terms));
        }

        TermRun mergeRowWise(TermRun next)
        {
            return new TermRun(ImmutableList.<Expression>builder().addAll(terms).addAll(next.terms).build(), Optional.empty());
        }
    }
}
