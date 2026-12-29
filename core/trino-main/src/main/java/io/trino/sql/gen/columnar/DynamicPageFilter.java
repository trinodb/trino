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
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.trino.Session;
import io.trino.operator.project.SelectedPositions;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.FloatingPointValueSet;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.SortedRangeSet;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.predicate.ValueSet;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.PlannerContext;
import io.trino.sql.gen.columnar.PageBoundsFilterEvaluator.Decision;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.optimizer.IrExpressionOptimizer;
import io.trino.sql.planner.DomainTranslator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolAllocator;
import io.trino.type.CharVarcharCoercion;
import jakarta.annotation.Nullable;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.function.Predicate;
import java.util.function.Supplier;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.operator.project.SelectedPositions.positionsRange;
import static io.trino.spi.type.TypeUtils.isStructural;
import static io.trino.sql.DynamicFilters.collapseConsecutiveValues;
import static io.trino.sql.gen.columnar.FilterEvaluator.createColumnarFilterEvaluator;
import static io.trino.sql.gen.columnar.FilterEvaluator.createInSetDynamicFilterEvaluator;
import static io.trino.sql.gen.columnar.PageBoundsFilterEvaluator.boundsAware;
import static io.trino.sql.gen.columnar.PageBoundsFilterEvaluator.boundsAwareEvaluators;
import static io.trino.sql.gen.columnar.PageBoundsFilterEvaluator.rejectsPage;
import static io.trino.sql.planner.DomainTranslator.equalToItself;
import static java.util.Objects.requireNonNull;

public final class DynamicPageFilter
{
    // Past 4 ranges, the range checks cost more than letting the extra rows of the span reach the join
    private static final int MAX_RANGE_TERMS = 4;

    private final Session session;
    private final IrExpressionOptimizer irExpressionOptimizer;
    private final TypeOperators typeOperators;
    private final DomainTranslator domainTranslator;
    private final Map<ColumnHandle, Symbol> columnHandles;
    private final Map<Symbol, Integer> sourceLayout;
    private final double selectivityThreshold;
    private final boolean filterReorderingEnabled;

    @Nullable
    @GuardedBy("this")
    private Supplier<FilterEvaluator> compiledDynamicFilter;
    @Nullable
    @GuardedBy("this")
    private CompletableFuture<?> isBlocked;
    @Nullable
    @GuardedBy("this")
    private DynamicFilter currentDynamicFilter;

    public DynamicPageFilter(
            PlannerContext plannerContext,
            Session session,
            Map<Symbol, ColumnHandle> columnHandles,
            Map<Symbol, Integer> sourceLayout,
            double selectivityThreshold,
            boolean filterReorderingEnabled)
    {
        this.session = requireNonNull(session, "session is null");
        this.irExpressionOptimizer = plannerContext.getExpressionOptimizer();
        this.typeOperators = plannerContext.getTypeOperators();
        this.domainTranslator = new DomainTranslator(plannerContext.getMetadata());
        this.columnHandles = columnHandles.entrySet()
                .stream()
                .collect(toImmutableMap(Map.Entry::getValue, Map.Entry::getKey));
        this.sourceLayout = ImmutableMap.copyOf(sourceLayout);
        this.selectivityThreshold = selectivityThreshold;
        this.filterReorderingEnabled = filterReorderingEnabled;
    }

    // Compiled dynamic filter is generated once per split at PageProcessor#createWorkProcessor.
    // The supplied FilterEvaluator should not be shared across splits.
    public synchronized Supplier<FilterEvaluator> createDynamicPageFilterEvaluator(ColumnarFilterCompiler compiler, DynamicFilter dynamicFilter)
    {
        requireNonNull(dynamicFilter, "dynamicFilter is null");
        // Sub-query cache may provide different instance of DynamicFilter per-split.
        if (!dynamicFilter.equals(currentDynamicFilter)) {
            compiledDynamicFilter = null;
            currentDynamicFilter = dynamicFilter;
            isBlocked = dynamicFilter.isBlocked();
        }
        if (isBlocked == null) {
            return compiledDynamicFilter;
        }
        // Recompile dynamic filter if it has potentially changed since last compilation
        // We will re-compile each time DynamicFilter unblocks which should be equal to number of dynamic filters
        if (compiledDynamicFilter == null || isBlocked.isDone()) {
            isBlocked = dynamicFilter.isBlocked();
            boolean isAwaitable = dynamicFilter.isAwaitable();
            compiledDynamicFilter = createDynamicFilterEvaluator(compiler, dynamicFilter.getCurrentPredicate());
            if (!isAwaitable) {
                isBlocked = null; // Dynamic filter will not narrow down anymore
            }
        }
        return compiledDynamicFilter;
    }

    private Supplier<FilterEvaluator> createDynamicFilterEvaluator(ColumnarFilterCompiler compiler, TupleDomain<ColumnHandle> currentPredicate)
    {
        if (currentPredicate.isNone()) {
            return SelectNoneEvaluator::new;
        }
        if (currentPredicate.isAll()) {
            return SelectAllEvaluator::new;
        }
        // There is no planning context here; seed the allocator with the layout symbols so that a
        // symbol introduced by a rule (e.g. a Let binding) cannot collide with a column reference
        // in the expression handed to codegen below.
        SymbolAllocator symbolAllocator = new SymbolAllocator(columnHandles.values());
        CharVarcharCoercion charVarcharCoercion = getCharVarcharCoercion(session);
        // We translate each conjunct into separate FilterEvaluator to make it easy to profile selectivity
        // of dynamic filter per column and drop them if they're ineffective
        List<Supplier<FilterEvaluator>> subExpressionEvaluators = currentPredicate.getDomains().orElseThrow()
                .entrySet().stream()
                .map(entry -> {
                    Symbol symbol = columnHandles.get(entry.getKey());
                    Domain collapsed = collapseConsecutiveValues(entry.getValue());
                    Optional<Supplier<FilterEvaluator>> inSetEvaluator = createInSetEvaluator(compiler, charVarcharCoercion, symbol, collapsed);
                    Domain domain;
                    Optional<Supplier<FilterEvaluator>> evaluator;
                    if (inSetEvaluator.isPresent()) {
                        domain = collapsed;
                        evaluator = inSetEvaluator;
                    }
                    else {
                        domain = openBoundsUnequalToThemselves(rangeTermCount(collapsed) > MAX_RANGE_TERMS ? collapsed.simplify(1) : collapsed);
                        Expression expression = domainTranslator.toPredicate(getCharVarcharCoercion(session), domain, symbol.toSymbolReference());
                        // Run the expression derived from TupleDomain through IR optimizer to simplify predicates. E.g. SimplifyContinuousInValues
                        expression = irExpressionOptimizer.process(expression, session, symbolAllocator, ImmutableMap.of()).orElse(expression);
                        evaluator = createColumnarFilterEvaluator(charVarcharCoercion, expression, sourceLayout, compiler, filterReorderingEnabled, true);
                    }
                    int channel = sourceLayout.get(symbol);
                    return evaluator.map(delegate -> boundsAware(channel, domain, delegate));
                })
                .filter(Optional::isPresent)
                .map(Optional::get)
                .collect(toImmutableList());
        return () -> {
            FilterEvaluator[] filterEvaluators = new FilterEvaluator[subExpressionEvaluators.size()];
            for (int i = 0; i < filterEvaluators.length; i++) {
                filterEvaluators[i] = requireNonNull(subExpressionEvaluators.get(i).get(), "subExpressionEvaluator is null");
            }
            return new DynamicFilterEvaluator(filterEvaluators, selectivityThreshold);
        };
    }

    // An upper bound holding a nested null or NaN does not equal itself, so comparing with it can be null or false for a value the join keeps
    private Domain openBoundsUnequalToThemselves(Domain domain)
    {
        Type type = domain.getType();
        if (!isStructural(type) || !(domain.getValues() instanceof SortedRangeSet values) || values.isDiscreteSet()) {
            return domain;
        }
        Predicate<Object> isEqualToItself = equalToItself(typeOperators, type);
        for (Range range : values.getOrderedRanges()) {
            // A single value is tested with =, which the join cannot satisfy for a value unequal to itself either
            if (!range.isSingleValue() && !range.isHighUnbounded() && !isEqualToItself.test(range.getHighBoundedValue())) {
                // Ranges are ordered, so the open side covers every later range
                return domain.union(Domain.create(ValueSet.ofRanges(Range.greaterThanOrEqual(type, range.getHighBoundedValue())), false));
            }
        }
        return domain;
    }

    // Single values share one in-list, while every other range is its own OR term
    private static long rangeTermCount(Domain domain)
    {
        ValueSet values = domain.getValues();
        if (values instanceof FloatingPointValueSet floatingPoint) {
            values = floatingPoint.getOrderedValues();
        }
        if (!(values instanceof SortedRangeSet sortedRangeSet)) {
            return 0;
        }
        return sortedRangeSet.getOrderedRanges().stream()
                .filter(range -> !range.isSingleValue())
                .count();
    }

    // Builds the filter from the values of a discrete set of non-null values, which is what an equi-join produces
    // and which the IR optimizer only changes when they are continuous.
    private Optional<Supplier<FilterEvaluator>> createInSetEvaluator(ColumnarFilterCompiler compiler, CharVarcharCoercion charVarcharCoercion, Symbol symbol, Domain domain)
    {
        if (domain.isNullAllowed() || !(domain.getValues() instanceof SortedRangeSet values) || !values.isDiscreteSet()) {
            return Optional.empty();
        }
        List<Object> discreteValues = values.getDiscreteSet();
        // a single value is translated to a comparison
        if (discreteValues.size() < 2) {
            return Optional.empty();
        }
        return createInSetDynamicFilterEvaluator(charVarcharCoercion, compiler, symbol.toSymbolReference(), discreteValues, sourceLayout);
    }

    static final class DynamicFilterEvaluator
            implements FilterEvaluator
    {
        private final FilterEvaluator[] subFilterEvaluators;
        private final PageBoundsFilterEvaluator[] boundsAwareEvaluators;
        private final EffectiveFilterProfiler profiler;

        private DynamicFilterEvaluator(FilterEvaluator[] subFilterEvaluators, double selectivityThreshold)
        {
            this.subFilterEvaluators = subFilterEvaluators;
            this.boundsAwareEvaluators = boundsAwareEvaluators(subFilterEvaluators);
            this.profiler = new EffectiveFilterProfiler(selectivityThreshold, subFilterEvaluators.length);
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
            for (int filterIndex = 0; filterIndex < subFilterEvaluators.length; filterIndex++) {
                if (!profiler.isFilterEffective(filterIndex)) {
                    continue;
                }
                if (activePositions.isEmpty()) {
                    break;
                }
                FilterEvaluator evaluator = subFilterEvaluators[filterIndex];
                if (evaluator instanceof PageBoundsFilterEvaluator boundsEvaluator) {
                    // Pages decided by bounds do not feed the profiler, so accepted pages on sorted data
                    // cannot disable filtering for straddling pages
                    long start = System.nanoTime();
                    Decision decision = boundsEvaluator.decide(page);
                    filterTimeNanos += System.nanoTime() - start;
                    if (decision == Decision.SELECT_ALL) {
                        continue;
                    }
                }
                SelectionResult result = evaluator.evaluate(session, activePositions, page);
                profiler.recordSelectivity(activePositions, result.selectedPositions(), filterIndex);
                filterTimeNanos += result.filterTimeNanos();
                activePositions = result.selectedPositions();
            }
            return new SelectionResult(activePositions, filterTimeNanos);
        }
    }

    private static final class EffectiveFilterProfiler
    {
        private static final int MIN_SAMPLE_POSITIONS = 2047;

        private final double selectivityThreshold;
        private final long[] filterInputPositions;
        private final long[] filterOutputPositions;
        private final boolean[] filterChannelIneffective;

        private EffectiveFilterProfiler(double selectivityThreshold, int filterCount)
        {
            this.selectivityThreshold = selectivityThreshold;
            this.filterInputPositions = new long[filterCount];
            this.filterOutputPositions = new long[filterCount];
            this.filterChannelIneffective = new boolean[filterCount];
        }

        private void recordSelectivity(SelectedPositions inputPositions, SelectedPositions selectedPositions, int filterIndex)
        {
            filterInputPositions[filterIndex] += inputPositions.size();
            long filterInputPositions = this.filterInputPositions[filterIndex];
            filterOutputPositions[filterIndex] += selectedPositions.size();
            long filterOutputPositions = this.filterOutputPositions[filterIndex];
            filterChannelIneffective[filterIndex] = filterInputPositions >= MIN_SAMPLE_POSITIONS && filterOutputPositions > (selectivityThreshold * filterInputPositions);
        }

        private boolean isFilterEffective(int filterIndex)
        {
            return !filterChannelIneffective[filterIndex];
        }
    }
}
