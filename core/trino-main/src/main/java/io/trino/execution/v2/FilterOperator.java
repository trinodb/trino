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
package io.trino.execution.v2;

import com.google.common.base.Suppliers;
import com.google.common.collect.ImmutableSet;
import io.trino.Session;
import io.trino.operator.project.PageFilter;
import io.trino.operator.project.PageProcessorMetrics;
import io.trino.operator.project.SelectedPositions;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.SourcePage;
import io.trino.sql.gen.PageFunctionCompiler;
import io.trino.sql.gen.columnar.ColumnarFilterCompiler;
import io.trino.sql.gen.columnar.FilterEvaluator;
import io.trino.sql.gen.columnar.FilterEvaluator.SelectionResult;
import io.trino.sql.gen.columnar.PageFilterEvaluator;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Logical;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.type.CharVarcharCoercion;
import jakarta.annotation.Nullable;

import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntPredicate;
import java.util.function.ObjLongConsumer;
import java.util.function.Supplier;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.airlift.slice.SizeOf.sizeOfBooleanArray;
import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.SystemSessionProperties.isAdaptiveFilterReorderingEnabled;
import static io.trino.SystemSessionProperties.isColumnarFilterEvaluationEnabled;
import static io.trino.operator.project.SelectedPositions.positionsRange;
import static io.trino.sql.gen.columnar.FilterEvaluator.createColumnarFilterEvaluator;
import static io.trino.sql.gen.columnar.FilterEvaluator.isNotExpression;
import static io.trino.sql.ir.Logical.Operator.OR;
import static io.trino.sql.planner.DeterminismEvaluator.isDeterministic;
import static io.trino.sql.planner.SymbolsExtractor.extractUnique;
import static java.util.Objects.requireNonNull;

public final class FilterOperator
        implements Operator
{
    /// The row filter for the dynamic filters of a scan. Calling {@code compiled}
    /// returns the compiled evaluator supplier for the domains published so far
    /// (the same instance until a new domain arrives), over the scan's layout.
    /// It filters at most {@code columns} columns.
    public record DynamicRowFilter(Supplier<Supplier<FilterEvaluator>> compiled, int columns)
    {
        public DynamicRowFilter
        {
            requireNonNull(compiled, "compiled is null");
            checkArgument(columns > 0, "columns must be positive");
        }
    }

    public static OperatorFactory createOperatorFactory(
            int operatorId,
            PlanNodeId id,
            PageFunctionCompiler compiler,
            ColumnarFilterCompiler columnarCompiler,
            Session session,
            Expression predicate,
            Map<Symbol, Integer> layout)
    {
        return createOperatorFactory(operatorId, id, compiler, columnarCompiler, session, Optional.of(predicate), layout, Optional.empty());
    }

    /// Like a stock scan's page processor, the dynamic row filter runs first
    /// and the predicate reads only the rows it keeps. As there, the predicate
    /// evaluates one term at a time over whole columns when the session enables
    /// it. Terms of an AND or OR that the columnar compiler does not support
    /// evaluate row by row between the columnar ones, and a predicate with no
    /// columnar term evaluates row by row as a whole.
    public static OperatorFactory createOperatorFactory(
            int operatorId,
            PlanNodeId id,
            PageFunctionCompiler compiler,
            ColumnarFilterCompiler columnarCompiler,
            Session session,
            Optional<Expression> predicate,
            Map<Symbol, Integer> layout,
            Optional<DynamicRowFilter> dynamicFilter)
    {
        checkArgument(predicate.isPresent() || dynamicFilter.isPresent(), "Filter has neither a predicate nor a dynamic filter");
        CharVarcharCoercion coercion = getCharVarcharCoercion(session);
        AtomicInteger rowWiseFilters = new AtomicInteger();
        Supplier<FilterEvaluator> columnar = createColumnarFilterEvaluator(
                coercion,
                isColumnarFilterEvaluationEnabled(session),
                predicate,
                layout,
                columnarCompiler,
                (expression, filterLayout) -> {
                    rowWiseFilters.incrementAndGet();
                    return compiler.compileFilter(expression, filterLayout, coercion, Optional.empty());
                },
                isAdaptiveFilterReorderingEnabled(session))
                .orElse(null);
        int predicateLists = columnar == null ? 0 : positionLists(predicate.orElseThrow(), false);
        int predicateMasks = columnar == null ? 0 : rowWiseFilters.get();
        Supplier<PageFilter> filter = predicate
                .map(expression -> {
                    if (columnar == null) {
                        return compiler.compileFilter(expression, layout, coercion, Optional.empty());
                    }
                    // With a columnar evaluator, only a batch with a list selection needs this filter, so the first one compiles it
                    Supplier<Supplier<PageFilter>> compiled = Suppliers.memoize(() -> compiler.compileFilter(expression, layout, coercion, Optional.empty()));
                    return (Supplier<PageFilter>) () -> compiled.get().get();
                })
                .orElse(null);
        int predicateChannels = predicate.map(expression -> inputChannels(expression, layout).size()).orElse(0);
        // PageFilterEvaluator filters a dictionary only for a deterministic filter with one input channel
        boolean predicateFiltersDictionaries = predicateChannels == 1 && isDeterministic(predicate.orElseThrow());
        Set<Integer> dictionaryChannels = predicate.map(expression -> dictionaryChannels(expression, layout)).orElseGet(ImmutableSet::of);
        DynamicRowFilter rowFilter = dynamicFilter.orElse(null);
        return new OperatorFactory(operatorId, id, FilterOperator.class.getSimpleName(), context ->
                new FilterOperator(context, columnar, predicateLists, predicateMasks, filter, predicateChannels, predicateFiltersDictionaries, dictionaryChannels::contains, rowFilter));
    }

    // The lists of positions a columnar evaluation of a batch can allocate:
    // the positions each term keeps, and for each further term of an OR, the
    // union and the difference with the positions the earlier terms kept
    private static int positionLists(Expression predicate, boolean negated)
    {
        if (predicate instanceof Call call && isNotExpression(call)) {
            return positionLists(getOnlyElement(call.arguments()), !negated);
        }
        if (!(predicate instanceof Logical logical)) {
            return 1;
        }
        // A columnar NOT of an AND evaluates as an OR of the negated terms, and the other way around
        Logical.Operator operator = negated ? logical.operator().flip() : logical.operator();
        int lists = operator == OR ? 2 * (logical.terms().size() - 1) : 0;
        for (Expression term : logical.terms()) {
            lists += positionLists(term, negated);
        }
        return lists;
    }

    // The channels whose dictionaries the terms of the predicate filter: FilterEvaluator and
    // PageFilterEvaluator filter a dictionary only for a deterministic term with one input channel
    private static Set<Integer> dictionaryChannels(Expression predicate, Map<Symbol, Integer> layout)
    {
        if (predicate instanceof Call call && isNotExpression(call)) {
            return dictionaryChannels(getOnlyElement(call.arguments()), layout);
        }
        if (predicate instanceof Logical logical) {
            return logical.terms().stream()
                    .flatMap(term -> dictionaryChannels(term, layout).stream())
                    .collect(toImmutableSet());
        }
        Set<Integer> channels = inputChannels(predicate, layout);
        if (channels.size() == 1 && isDeterministic(predicate)) {
            return channels;
        }
        return ImmutableSet.of();
    }

    private static Set<Integer> inputChannels(Expression expression, Map<Symbol, Integer> layout)
    {
        return extractUnique(expression).stream()
                .map(layout::get)
                .collect(toImmutableSet());
    }

    private final ExecutionContext context;
    private final OperatorMemory memory;
    private final OperatorMemory.Allocation selection;
    private final ConnectorSession session;
    @Nullable
    private final Supplier<FilterEvaluator> columnarFilter;
    private final int predicateLists;
    // The filters a columnar evaluation runs row by row, each with its own boolean mask
    private final int predicateMasks;
    @Nullable
    private final Supplier<PageFilter> filter;
    private final int predicateChannels;
    private final boolean predicateFiltersDictionaries;
    private final IntPredicate dictionaryChannels;
    @Nullable
    private final DynamicRowFilter dynamicFilter;
    private final PageProcessorMetrics metrics = new PageProcessorMetrics();
    @Nullable
    private FilterEvaluator reusableColumnar;
    @Nullable
    private FilterEvaluator reusableRowWise;
    @Nullable
    private Supplier<FilterEvaluator> dynamicFactory;
    @Nullable
    private FilterEvaluator reusableDynamic;

    private FilterOperator(
            ExecutionContext context,
            @Nullable Supplier<FilterEvaluator> columnarFilter,
            int predicateLists,
            int predicateMasks,
            @Nullable Supplier<PageFilter> filter,
            int predicateChannels,
            boolean predicateFiltersDictionaries,
            IntPredicate dictionaryChannels,
            @Nullable DynamicRowFilter dynamicFilter)
    {
        this.context = context;
        memory = OperatorMemory.create(context);
        selection = memory.allocate("Filter selection");
        session = context.session().toConnectorSession();
        this.columnarFilter = columnarFilter;
        this.predicateLists = predicateLists;
        this.predicateMasks = predicateMasks;
        this.filter = filter;
        this.predicateChannels = predicateChannels;
        this.predicateFiltersDictionaries = predicateFiltersDictionaries;
        this.dictionaryChannels = dictionaryChannels;
        this.dynamicFilter = dynamicFilter;
    }

    @Override
    public boolean isPassThrough()
    {
        return true;
    }

    @Override
    public boolean process(Batch input, OperatorOutput output)
    {
        if (input.positionCount() == 0) {
            return true;
        }
        try {
            // Only the selected positions survive the call, and only a
            // partial result needs them.
            boolean columnar = useColumnar(input);
            selection.reserve(scratchBytes(input.positionCount(), columnar));
            SelectedPositions selected = select(input, columnar);
            if (selected.isEmpty()) {
                return true;
            }
            if (selected.size() < input.positionCount()) {
                selection.set(selected.getRetainedSizeInBytes());
                context.waitForMemory();
                return output.emitFinal(input.select(selected));
            }
        }
        finally {
            selection.release();
        }
        return output.emitFinal(input);
    }

    // A columnar term filters the whole dictionary of a dictionary column. Over
    // a list of rows, a column is a dictionary view of all the rows of its origin,
    // so the predicate would also evaluate every row outside the batch.
    private boolean useColumnar(Batch input)
    {
        return columnarFilter != null && !input.isListSelection();
    }

    // An estimate of the scratch that grows with the batch. A dictionary column
    // a new evaluator reads is charged when it reads it.
    // TODO: This estimate and DictionaryCharge are temporary, until the stock PageFilter,
    //  FilterEvaluator and PageFilterEvaluator charge V2 OperatorMemory directly.
    private long scratchBytes(int positions, boolean columnar)
    {
        long bytes = 0;
        if (columnar) {
            bytes += predicateLists * sizeOfIntArray(positions);
            bytes += predicateMasks * sizeOfBooleanArray(positions);
        }
        else if (filter != null) {
            // The generated filter uses a boolean mask
            bytes += sizeOfBooleanArray(positions);
        }
        if (dynamicFilter != null) {
            // A range domain can compare each bound into a separate list of positions
            bytes += 2L * dynamicFilter.columns() * sizeOfIntArray(positions);
            if (filter != null && !columnar) {
                // Over the rows it kept, the predicate copies the positions for
                // each input column, and translates its selection back
                bytes += (predicateChannels + 1L) * sizeOfIntArray(positions);
            }
        }
        return bytes;
    }

    private SelectedPositions select(Batch input, boolean columnar)
    {
        SelectedPositions selected = positionsRange(0, input.positionCount());
        if (dynamicFilter != null) {
            // Reuse one evaluator across stable batches until a new domain is published,
            // keeping dictionary masks, output arrays and selectivity profiling.
            // Unstable or computed inputs still get a fresh evaluator per batch.
            FilterEvaluator evaluator = input.hasStableDictionaries() ? reusableDynamic() : dynamicFilter.compiled().get().get();
            // Each term of a dynamic filter reads one column, so it filters every dictionary it reads
            SelectionResult result = evaluator.evaluate(session, selected, new DictionaryCharge(new ExpressionInput(input), _ -> true, selection));
            selected = result.selectedPositions();
            metrics.recordDynamicFilterMetrics(result.filterTimeNanos(), selected.size());
        }
        if (filter == null || selected.isEmpty()) {
            return selected;
        }
        if (columnar) {
            // Reuse one evaluator across batches whose dictionaries outlive the call,
            // keeping dictionary masks, output arrays and adaptive term ordering.
            // Unstable or computed inputs still get a fresh evaluator per batch.
            FilterEvaluator evaluator = input.hasStableDictionaries() ? reusableColumnar() : columnarFilter.get();
            SelectionResult result = evaluator.evaluate(session, selected, new DictionaryCharge(new ExpressionInput(input), dictionaryChannels, selection));
            metrics.recordFilterTime(result.filterTimeNanos());
            return result.selectedPositions();
        }
        // Over a list of rows, a column can be a dictionary view of all the rows of its origin
        if (input.hasStableDictionaries() && !input.isListSelection()) {
            // Reuse one evaluator across stable batches, keeping its result for the last dictionary
            SourcePage page = new ExpressionInput(input);
            if (predicateFiltersDictionaries) {
                page = new DictionaryCharge(page, dictionaryChannels, selection);
            }
            SelectionResult result = reusableRowWise().evaluate(session, selected, page);
            metrics.recordFilterTime(result.filterTimeNanos());
            return result.selectedPositions();
        }
        // Share the compiled code but keep its mutable mask local to this call.
        PageFilter predicate = filter.get();
        if (selected.size() == input.positionCount()) {
            long start = System.nanoTime();
            selected = predicate.filter(session, ExpressionInput.arguments(predicate.getInputChannels(), input));
            metrics.recordFilterTime(System.nanoTime() - start);
            return selected;
        }
        SelectionResult result = new PageFilterEvaluator(predicate).evaluate(session, selected, new ExpressionInput(input));
        metrics.recordFilterTime(result.filterTimeNanos());
        return result.selectedPositions();
    }

    // A new evaluator filters the whole dictionary of each dictionary column in the
    // given channels into a list of positions and a mask. Charge both once the filter
    // reads the column, so a column it skips is neither loaded nor charged.
    private record DictionaryCharge(SourcePage input, IntPredicate channels, OperatorMemory.Allocation selection)
            implements SourcePage
    {
        @Override
        public Block getBlock(int channel)
        {
            Block block = input.getBlock(channel);
            if (block instanceof DictionaryBlock dictionary && channels.test(channel)) {
                int entries = dictionary.getDictionary().getPositionCount();
                selection.reserve(selection.bytes() + sizeOfIntArray(entries) + sizeOfBooleanArray(entries));
            }
            return block;
        }

        @Override
        public Page getPage()
        {
            Block[] blocks = new Block[getChannelCount()];
            for (int channel = 0; channel < blocks.length; channel++) {
                blocks[channel] = getBlock(channel);
            }
            return new Page(getPositionCount(), blocks);
        }

        @Override
        public int getPositionCount()
        {
            return input.getPositionCount();
        }

        @Override
        public int getChannelCount()
        {
            return input.getChannelCount();
        }

        @Override
        public long getSizeInBytes()
        {
            return input.getSizeInBytes();
        }

        @Override
        public long getRetainedSizeInBytes()
        {
            return input.getRetainedSizeInBytes();
        }

        @Override
        public void retainedBytesForEachPart(ObjLongConsumer<Object> consumer)
        {
            input.retainedBytesForEachPart(consumer);
        }

        @Override
        public void selectPositions(int[] positions, int offset, int size)
        {
            throw new UnsupportedOperationException("Filter input cannot be modified");
        }
    }

    private FilterEvaluator reusableDynamic()
    {
        Supplier<FilterEvaluator> current = dynamicFilter.compiled().get();
        if (reusableDynamic == null || current != dynamicFactory) {
            dynamicFactory = current;
            reusableDynamic = current.get();
        }
        return reusableDynamic;
    }

    private FilterEvaluator reusableColumnar()
    {
        if (reusableColumnar == null) {
            reusableColumnar = columnarFilter.get();
        }
        return reusableColumnar;
    }

    private FilterEvaluator reusableRowWise()
    {
        if (reusableRowWise == null) {
            reusableRowWise = new PageFilterEvaluator(filter.get());
        }
        return reusableRowWise;
    }

    @Override
    public void close()
    {
        reusableDynamic = null;
        dynamicFactory = null;
        reusableColumnar = null;
        reusableRowWise = null;
        memory.close();
        context.setLatestMetrics(metrics.getMetrics());
    }
}
