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

import com.google.common.collect.ImmutableMap;
import io.trino.connector.TestingColumnHandle;
import io.trino.execution.v2.FilterOperator.DynamicRowFilter;
import io.trino.operator.TaskContext;
import io.trino.operator.project.SelectedPositions;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.IntArrayBlock;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.predicate.ValueSet;
import io.trino.sql.DynamicFilters.Descriptor;
import io.trino.sql.gen.PageFunctionCompiler;
import io.trino.sql.gen.columnar.ColumnarFilterCompiler;
import io.trino.sql.gen.columnar.DynamicPageFilter;
import io.trino.sql.gen.columnar.FilterEvaluator;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.DynamicFilterId;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.TableScanNode;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import java.util.stream.IntStream;

import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.slice.SizeOf.sizeOfBooleanArray;
import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.SystemSessionProperties.getDynamicRowFilterSelectivityThreshold;
import static io.trino.SystemSessionProperties.isAdaptiveFilterReorderingEnabled;
import static io.trino.block.BlockAssertions.assertBlockEquals;
import static io.trino.block.BlockAssertions.createDoublesBlock;
import static io.trino.block.BlockAssertions.createIntsBlock;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.execution.v2.TestingBatches.withAcquired;
import static io.trino.execution.v2.V2DriverHarness.syncControl;
import static io.trino.execution.v2.V2DriverHarness.v2TaskContext;
import static io.trino.operator.project.SelectedPositions.positionsRange;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.sql.planner.TestingPlannerContext.PLANNER_CONTEXT;
import static io.trino.testing.TestingHandles.TEST_TABLE_HANDLE;
import static java.util.Arrays.copyOfRange;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_METHOD;

@TestInstance(PER_METHOD)
final class TestScanDynamicFilters
{
    private static final DynamicFilterId FIRST = new DynamicFilterId("first");
    private static final DynamicFilterId SECOND = new DynamicFilterId("second");
    private static final Symbol C0 = new Symbol(BIGINT, "c0");
    private static final Symbol C1 = new Symbol(BIGINT, "c1");
    private static final Symbol KEY = new Symbol(INTEGER, "key");
    private static final Descriptor KEY_FILTER = new Descriptor(FIRST, KEY.toSymbolReference());
    private static final Descriptor VALUE_FILTER = new Descriptor(SECOND, C0.toSymbolReference());
    private static final ColumnHandle COLUMN_0 = new TestingColumnHandle("c0");
    private static final ColumnHandle COLUMN_1 = new TestingColumnHandle("c1");
    private static final TableScanNode SCAN = new TableScanNode(
            new PlanNodeId("scan"),
            TEST_TABLE_HANDLE,
            List.of(C0, C1),
            ImmutableMap.of(C0, COLUMN_0, C1, COLUMN_1),
            TupleDomain.all(),
            Optional.empty(),
            false,
            Optional.empty());

    private final ScheduledExecutorService executor = newSingleThreadScheduledExecutor(daemonThreadsNamed("test-scan-dynamic-filters-%s"));
    private final TaskContext task = v2TaskContext(executor, executor, TEST_SESSION);

    @AfterEach
    void tearDown()
    {
        executor.shutdownNow();
    }

    @Test
    void testCoordinatorDomainsReachEveryScan()
    {
        assertThat(ScanDynamicFilters.create(task, SCAN, List.of(), PLANNER_CONTEXT)).isSameAs(DynamicFilter.EMPTY);
        assertThat(task.getLocalDynamicFiltersCollector().getRegisteredDynamicFilterIds()).isEmpty();

        DynamicFilter first = ScanDynamicFilters.create(task, SCAN, List.of(new Descriptor(FIRST, C0.toSymbolReference())), PLANNER_CONTEXT);
        // the first filter is already registered by the scan above, the second is not
        DynamicFilter both = ScanDynamicFilters.create(
                task,
                SCAN,
                List.of(new Descriptor(FIRST, C0.toSymbolReference()), new Descriptor(SECOND, C1.toSymbolReference())),
                PLANNER_CONTEXT);
        assertThat(task.getLocalDynamicFiltersCollector().getRegisteredDynamicFilterIds()).containsExactlyInAnyOrder(FIRST, SECOND);
        assertThat(first.isAwaitable()).isTrue();
        assertThat(first.getCurrentPredicate()).isEqualTo(TupleDomain.all());

        Domain firstDomain = Domain.multipleValues(BIGINT, List.of(1L, 3L));
        task.addDynamicFilter(Map.of(FIRST, firstDomain));
        assertThat(first.isComplete()).isTrue();
        assertThat(first.getCurrentPredicate()).isEqualTo(TupleDomain.withColumnDomains(Map.of(COLUMN_0, firstDomain)));
        assertThat(both.isComplete()).isFalse();
        assertThat(both.getCurrentPredicate()).isEqualTo(TupleDomain.withColumnDomains(Map.of(COLUMN_0, firstDomain)));

        Domain secondDomain = Domain.singleValue(BIGINT, 20L);
        task.addDynamicFilter(Map.of(SECOND, secondDomain));
        assertThat(both.isComplete()).isTrue();
        assertThat(both.getCurrentPredicate()).isEqualTo(TupleDomain.withColumnDomains(Map.of(COLUMN_0, firstDomain, COLUMN_1, secondDomain)));
    }

    @Test
    void testOnlyScanColumnsCanBeFiltered()
    {
        assertThat(ScanDynamicFilters.unsupportedReason(SCAN, List.of(
                new Descriptor(FIRST, C0.toSymbolReference()),
                new Descriptor(SECOND, new Cast(C1.toSymbolReference(), INTEGER)))))
                .isEmpty();

        assertThat(ScanDynamicFilters.unsupportedReason(SCAN, List.of(
                new Descriptor(FIRST, C0.toSymbolReference()),
                new Descriptor(SECOND, new Reference(BIGINT, "other")))))
                .contains("Dynamic filter second does not filter a column of scan scan");
        assertThat(ScanDynamicFilters.unsupportedReason(SCAN, List.of(new Descriptor(FIRST, new Constant(BIGINT, 1L)))))
                .contains("Dynamic filter first does not filter a column of scan scan");
        assertThat(ScanDynamicFilters.unsupportedReason(SCAN, List.of(new Descriptor(FIRST, new Cast(new Constant(INTEGER, 1L), BIGINT)))))
                .contains("Dynamic filter first does not filter a column of scan scan");
        assertThat(task.getLocalDynamicFiltersCollector().getRegisteredDynamicFilterIds()).isEmpty();
    }

    @Test
    void testDenseKeysStillRetainComparisonBuffer()
    {
        Supplier<FilterEvaluator> splits = keyFilter(KEY);
        task.addDynamicFilter(Map.of(FIRST, Domain.create(ValueSet.ofRanges(Range.range(INTEGER, 10L, true, 20L, true)), false)));
        FilterEvaluator split = splits.get();
        Block low = createIntsBlock(1, 2, 3);
        Block high = createIntsBlock(21, 22, 23);
        // Both bounds are compared in one pass, which keeps one list of positions.
        SelectedPositions lower = evaluate(split, low);
        SelectedPositions upper = evaluate(split, high);
        assertThat(lower.size()).isZero();
        assertThat(upper.size()).isZero();
        assertThat(lower.getPositions()).hasSize(3).isSameAs(upper.getPositions());

        SelectedPositions all = evaluate(split, createIntsBlock(10, 15, 20));
        assertThat(all.size()).isEqualTo(3);
        assertThat(all.isList()).isFalse();
        // Charging just the returned range would miss the live array.
        assertThat(evaluate(split, low).getPositions()).isSameAs(lower.getPositions());
        assertThat(evaluate(split, high).getPositions()).isSameAs(upper.getPositions());
    }

    @Test
    void testUnfusedBoundsRetainBothComparisonBuffers()
    {
        // DOUBLE bounds are not compared in one pass, so each keeps its own list of positions.
        Symbol key = new Symbol(DOUBLE, "double_key");
        Supplier<FilterEvaluator> splits = keyFilter(key);
        task.addDynamicFilter(Map.of(FIRST, Domain.create(ValueSet.ofRanges(Range.range(DOUBLE, 10.0, true, 20.0, true)), false)));
        FilterEvaluator split = splits.get();
        Block low = createDoublesBlock(1.0, 2.0, 3.0);
        Block high = createDoublesBlock(21.0, 22.0, 23.0);
        // Empty on different sides of the interval exposes each comparison's scratch.
        SelectedPositions lower = evaluate(split, low);
        SelectedPositions upper = evaluate(split, high);
        assertThat(lower.size()).isZero();
        assertThat(upper.size()).isZero();
        assertThat(lower.getPositions()).hasSize(3).isNotSameAs(upper.getPositions());
        assertThat(upper.getPositions()).hasSize(3);
        assertThat(evaluate(split, low).getPositions()).isSameAs(lower.getPositions());
        assertThat(evaluate(split, high).getPositions()).isSameAs(upper.getPositions());

        // The filter operator charges both lists.
        ExecutionContext operator = executionContext();
        try (Operator filter = bindFilter(operator, key, new Descriptor(FIRST, key.toSymbolReference()))) {
            assertThat(filter(filter, high, createLongsBlock(10, 20, 30))).isEmpty();
        }
        assertThat(operator.stats().toOperatorStats().getPeakUserMemoryReservation().toBytes()).isEqualTo(2 * sizeOfIntArray(3));
    }

    @Test
    void testLateNullOnlyEquality()
    {
        Supplier<FilterEvaluator> splits = keyFilter(KEY);
        FilterEvaluator first = splits.get();
        Batch unreadable = Batch.source(3, 2, _ -> false, _ -> {
            throw new AssertionError("ALL and NONE need no columns");
        });
        try {
            assertThat(evaluate(first, unreadable).size()).isEqualTo(3);
            task.addDynamicFilter(Map.of(FIRST, Domain.onlyNull(INTEGER)));
            assertThat(evaluate(first, unreadable).size()).isEqualTo(3);
            assertThat(evaluate(splits.get(), unreadable).size()).isZero();
        }
        finally {
            unreadable.release();
        }
    }

    private enum Selection
    {
        GRANT,
        REFUSE,
        CANCEL,
    }

    @ParameterizedTest
    @EnumSource(Selection.class)
    void testCompoundEqualitySelection(Selection outcome)
    {
        Supplier<FilterEvaluator> splits = keyFilter(KEY);
        task.addDynamicFilter(Map.of(FIRST, Domain.create(ValueSet.ofRanges(
                Range.range(INTEGER, 2L, true, 4L, true),
                Range.range(INTEGER, 8L, true, 10L, true)), true)));
        Block keys = createIntsBlock(null, 1, 2, 4, 5, 7, 8, 10, 11);
        AtomicReference<int[]> rows = new AtomicReference<>();
        List<Long> payload = new ArrayList<>();
        Batch input = Batch.source(keys.getPositionCount(), 2, positions -> {
            int[] requested = ids(positions);
            assertThat(requested).containsExactly(2, 3, 6, 7);
            assertThat(rows.get()).isNull();
            if (outcome == Selection.CANCEL) {
                throw new CancellationException();
            }
            rows.set(outcome == Selection.GRANT ? requested : IntStream.range(0, keys.getPositionCount()).toArray());
            return outcome == Selection.GRANT;
        }, channel -> {
            int[] current = rows.get();
            if (channel == 1) {
                return current == null ? keys : keys.copyPositions(current, 0, current.length);
            }
            assertThat(current).isNotNull();
            for (int row : current) {
                payload.add(100L + row);
            }
            return createLongsBlock(payload);
        }).acquire(true);
        try {
            Batch selected = input.select(evaluate(splits.get(), input));
            assertThat(payload).isEmpty();
            if (outcome == Selection.CANCEL) {
                assertThatThrownBy(() -> selected.acquire(true)).isInstanceOf(CancellationException.class);
                assertThat(payload).isEmpty();
                return;
            }
            Batch output = selected.acquire(true);
            try {
                assertBlockEquals(BIGINT, output.block(0), createLongsBlock(102, 103, 106, 107));
                assertThat(payload).hasSize(outcome == Selection.GRANT ? 4 : 9);
            }
            finally {
                output.release();
            }
        }
        finally {
            input.release();
        }
    }

    // Like the planner binds a filter over its scan, with a dynamic filter on the key and one on c0
    @Test
    void testBatchFilterTakesUpEachPublishedDomain()
    {
        Block keys = createIntsBlock(5, 7, 9, 7);
        Block values = createLongsBlock(10, 20, 30, 40);
        try (Operator filter = bindFilter(KEY_FILTER, VALUE_FILTER)) {
            assertThat(filter(filter, keys, values)).as("unpublished").containsExactly(10L, 20L, 30L, 40L);
            Domain keyDomain = Domain.multipleValues(INTEGER, List.of(7L, 9L));
            task.addDynamicFilter(Map.of(FIRST, keyDomain));
            assertThat(filter(filter, keys, values)).as("key published").containsExactly(20L, 30L, 40L);
            Domain valueDomain = Domain.create(ValueSet.ofRanges(Range.greaterThan(BIGINT, 25L)), false);
            task.addDynamicFilter(Map.of(SECOND, valueDomain));
            assertThat(filter(filter, keys, values)).as("both published").containsExactly(30L, 40L);
        }
    }

    // Each batch reads its own keys, even when the reader overwrites a dictionary
    // in place after a consumer loaded the columns of the previous selection. A
    // consumer keeps no block beyond its call (Batch.java:46-47), so a reader may
    // reuse its storage once the call returns.
    @Test
    void testBatchFilterReadsOverwrittenDictionary()
    {
        int[] dictionary = {7, 9};
        Block keys = DictionaryBlock.create(4, new IntArrayBlock(2, Optional.empty(), dictionary), new int[] {0, 1, 0, 1});
        Block values = createLongsBlock(10, 20, 30, 40);
        List<Block> loaded = new ArrayList<>();
        try (Operator filter = bindFilter(KEY_FILTER)) {
            task.addDynamicFilter(Map.of(FIRST, Domain.singleValue(INTEGER, 7L)));
            for (int batch = 0; batch < 2; batch++) {
                Batch input = Batch.source(4, 2, _ -> false, channel -> channel == 0 ? values : keys);
                try {
                    assertThat(filter.process(input, selected -> withAcquired(selected, acquired -> loaded.add(acquired.block(0))))).isTrue();
                }
                finally {
                    input.release();
                }
                dictionary[0] = 9;
                dictionary[1] = 7;
            }
        }
        assertThat(loaded).hasSize(2);
        assertBlockEquals(BIGINT, loaded.get(0), createLongsBlock(10, 30));
        assertBlockEquals(BIGINT, loaded.get(1), createLongsBlock(20, 40));
    }

    // A new evaluator filters the whole dictionary of each batch, however few rows the batch has
    @Test
    void testBatchFilterChargesDictionaryMask()
    {
        int entries = 10_000;
        Block dictionary = new IntArrayBlock(entries, Optional.empty(), IntStream.range(0, entries).map(entry -> entry == 0 ? 7 : entry + 100).toArray());
        Block keys = DictionaryBlock.create(4, dictionary, new int[] {0, 1, 0, 1});
        Block values = createLongsBlock(10, 20, 30, 40);
        ExecutionContext operator = executionContext();
        try (Operator filter = bindFilter(operator, KEY, KEY_FILTER)) {
            task.addDynamicFilter(Map.of(FIRST, Domain.singleValue(INTEGER, 7L)));
            assertThat(filter(filter, keys, values)).containsExactly(10L, 30L);
        }
        assertThat(operator.stats().toOperatorStats().getPeakUserMemoryReservation().toBytes()).isGreaterThanOrEqualTo(sizeOfIntArray(entries) + sizeOfBooleanArray(entries));
    }

    @Test
    void testStableDynamicRowFilterReusesEvaluatorUntilDomainChanges()
    {
        int rows = 1024;
        Block keys = createIntsBlock(IntStream.generate(() -> 7).limit(rows).boxed().toList());
        Block values = createLongsBlock(IntStream.range(0, rows).mapToLong(i -> (i & 1) == 0 ? 10L : 40L).boxed().toList());
        AtomicInteger keyLoads = new AtomicInteger();
        Supplier<Batch> stableBatch = () -> Batch.sourceWithStableDictionaries(rows, 2, _ -> false, channel -> {
            if (channel == 1) {
                keyLoads.incrementAndGet();
                return keys;
            }
            return values;
        });
        try (Operator filter = bindFilter(KEY_FILTER, VALUE_FILTER)) {
            task.addDynamicFilter(Map.of(FIRST, Domain.singleValue(INTEGER, 7L)));
            assertThat(filter(filter, stableBatch.get())).hasSize(rows);
            assertThat(filter(filter, stableBatch.get())).hasSize(rows);
            assertThat(keyLoads).hasValue(2);
            // Selectivity profiling carried across batches disables the ineffective filter
            assertThat(filter(filter, stableBatch.get())).hasSize(rows);
            assertThat(keyLoads).hasValue(2);

            task.addDynamicFilter(Map.of(SECOND, Domain.create(ValueSet.ofRanges(Range.greaterThan(BIGINT, 25L)), false)));
            assertThat(filter(filter, stableBatch.get())).hasSize(rows / 2);
            assertThat(keyLoads).hasValue(3);
        }
    }

    private Operator bindFilter(Descriptor... descriptors)
    {
        return bindFilter(executionContext(), KEY, descriptors);
    }

    private ExecutionContext executionContext()
    {
        var driver = task.addPipelineContext(0, true, true, false).addDriverContext();
        return V2DriverHarness.executionContext(driver, 1, SCAN.getId(), FilterOperator.class.getSimpleName(), syncControl());
    }

    private Operator bindFilter(ExecutionContext context, Symbol key, Descriptor... descriptors)
    {
        var compiler = new PageFunctionCompiler(PLANNER_CONTEXT.getFunctionManager(), PLANNER_CONTEXT.getMetadata(), PLANNER_CONTEXT.getTypeManager(), 0);
        var factory = FilterOperator.createOperatorFactory(
                1,
                SCAN.getId(),
                compiler,
                new ColumnarFilterCompiler(PLANNER_CONTEXT, 0),
                TEST_SESSION,
                Optional.empty(),
                ImmutableMap.of(C0, 0, key, 1),
                Optional.of(new DynamicRowFilter(rowFilter(key, List.of(descriptors)), descriptors.length)));
        return factory.createOperator(context);
    }

    // The values of the rows the filter kept, loaded after it selected them
    private static List<Long> filter(Operator filter, Block keys, Block values)
    {
        return filter(filter, Batch.source(keys.getPositionCount(), 2, _ -> false, channel -> channel == 0 ? values : keys));
    }

    private static List<Long> filter(Operator filter, Batch input)
    {
        List<Long> kept = new ArrayList<>();
        try {
            assertThat(filter.process(input, selected -> withAcquired(selected, acquired -> {
                Block block = acquired.block(0);
                for (int position = 0; position < block.getPositionCount(); position++) {
                    kept.add(BIGINT.getLong(block, position));
                }
                return true;
            }))).isTrue();
        }
        finally {
            input.release();
        }
        return kept;
    }

    private Supplier<FilterEvaluator> keyFilter(Symbol key)
    {
        Supplier<Supplier<FilterEvaluator>> compiled = rowFilter(key, List.of(new Descriptor(FIRST, key.toSymbolReference())));
        return () -> compiled.get().get();
    }

    private Supplier<Supplier<FilterEvaluator>> rowFilter(Symbol key, List<Descriptor> descriptors)
    {
        TableScanNode scan = new TableScanNode(
                SCAN.getId(),
                TEST_TABLE_HANDLE,
                List.of(C0, key),
                ImmutableMap.of(C0, COLUMN_0, key, COLUMN_1),
                TupleDomain.all(),
                Optional.empty(),
                false,
                Optional.empty());
        DynamicFilter filter = ScanDynamicFilters.create(task, scan, descriptors, PLANNER_CONTEXT);
        DynamicPageFilter pageFilter = new DynamicPageFilter(
                PLANNER_CONTEXT,
                TEST_SESSION,
                scan.getAssignments(),
                ImmutableMap.of(C0, 0, key, 1),
                getDynamicRowFilterSelectivityThreshold(TEST_SESSION),
                isAdaptiveFilterReorderingEnabled(TEST_SESSION));
        ColumnarFilterCompiler compiler = new ColumnarFilterCompiler(PLANNER_CONTEXT, 0);
        return () -> pageFilter.createDynamicPageFilterEvaluator(compiler, filter);
    }

    private static SelectedPositions evaluate(FilterEvaluator evaluator, Block keys)
    {
        Batch input = Batch.source(keys.getPositionCount(), 2, _ -> false, channel -> {
            assertThat(channel).isOne();
            return keys;
        });
        try {
            return evaluate(evaluator, input);
        }
        finally {
            input.release();
        }
    }

    private static SelectedPositions evaluate(FilterEvaluator evaluator, Batch input)
    {
        return evaluator.evaluate(TEST_SESSION.toConnectorSession(), positionsRange(0, input.positionCount()), new ExpressionInput(input)).selectedPositions();
    }

    private static int[] ids(SelectedPositions positions)
    {
        return copyOfRange(positions.getPositions(), positions.getOffset(), positions.getOffset() + positions.size());
    }
}
