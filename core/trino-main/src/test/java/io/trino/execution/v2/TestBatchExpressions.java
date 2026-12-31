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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import io.airlift.units.DataSize;
import io.trino.Session;
import io.trino.execution.SplitRunner.BlockedReason;
import io.trino.execution.executor.scheduler.FairScheduler;
import io.trino.json.JsonItems;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.DriverContext;
import io.trino.operator.GroupedTopNRowNumberBuilder;
import io.trino.operator.NoChannelGroupByHash;
import io.trino.operator.PageOrdering;
import io.trino.operator.TaskContext;
import io.trino.spi.Page;
import io.trino.spi.block.ArrayBlock;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.MapBlock;
import io.trino.spi.block.RowBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.SqlType;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.StandardTypes;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.gen.OrderingCompiler;
import io.trino.sql.gen.PageFunctionCompiler;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Coalesce;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.FieldReference;
import io.trino.sql.ir.Logical;
import io.trino.sql.ir.Row;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.PlanNodeId;
import it.unimi.dsi.fastutil.ints.Int2IntOpenHashMap;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterables.getOnlyElement;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.concurrent.MoreFutures.getDone;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOfBooleanArray;
import static io.airlift.slice.SizeOf.sizeOfByteArray;
import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static io.airlift.slice.SizeOf.sizeOfLongArray;
import static io.airlift.slice.SizeOf.sizeOfObjectArray;
import static io.airlift.slice.Slices.utf8Slice;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.SystemSessionProperties.COLUMNAR_FILTER_EVALUATION_ENABLED;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.block.BlockAssertions.assertBlockEquals;
import static io.trino.block.BlockAssertions.createLongSequenceBlock;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.execution.SplitRunner.BlockedReason.MEMORY;
import static io.trino.execution.SplitRunner.BlockedReason.OUTPUT;
import static io.trino.execution.v2.BatchAssertions.observeKeyViews;
import static io.trino.execution.v2.TestingBatches.batchOf;
import static io.trino.execution.v2.TestingBatches.fromPage;
import static io.trino.execution.v2.TestingBatches.withAcquired;
import static io.trino.metadata.InternalFunctionBundle.extractFunctions;
import static io.trino.operator.project.PageProcessorMetrics.DYNAMIC_FILTER_OUTPUT_POSITIONS;
import static io.trino.operator.project.PageProcessorMetrics.DYNAMIC_FILTER_TIME;
import static io.trino.operator.project.SelectedPositions.positionsList;
import static io.trino.operator.project.SelectedPositions.positionsRange;
import static io.trino.spi.StandardErrorCode.DIVISION_BY_ZERO;
import static io.trino.spi.StandardErrorCode.INVALID_CAST_ARGUMENT;
import static io.trino.spi.StandardErrorCode.NUMERIC_VALUE_OUT_OF_RANGE;
import static io.trino.spi.connector.SortOrder.ASC_NULLS_FIRST;
import static io.trino.spi.function.OperatorType.ADD;
import static io.trino.spi.function.OperatorType.DIVIDE;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN;
import static io.trino.sql.ir.ComparisonOperator.NOT_EQUAL;
import static io.trino.sql.ir.IrExpressions.call;
import static io.trino.sql.ir.IrExpressions.ifExpression;
import static io.trino.sql.ir.IrExpressions.not;
import static io.trino.sql.ir.Logical.Operator.AND;
import static io.trino.sql.ir.TestingIr.comparison;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static io.trino.type.JsonType.JSON;
import static java.util.Collections.nCopies;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Timeout(30)
final class TestBatchExpressions
{
    private static final TestingFunctionResolution FUNCTIONS = new TestingFunctionResolution(extractFunctions(Functions.class));
    private static final PageFunctionCompiler COMPILER = FUNCTIONS.getPageFunctionCompiler(100);
    private static final Symbol KEY = new Symbol(BIGINT, "key");
    private static final Symbol VALUE = new Symbol(BIGINT, "value");
    private static final Symbol UNUSED = new Symbol(BIGINT, "unused");
    private static final Map<Symbol, Integer> LAYOUT = ImmutableMap.of(KEY, 0, VALUE, 1, UNUSED, 2);
    private static final PlanNodeId ID = new PlanNodeId("expressions");
    private static final ThreadLocal<Counts> COUNTS = ThreadLocal.withInitial(Counts::new);

    private final ScheduledExecutorService executor = newSingleThreadScheduledExecutor(daemonThreadsNamed("test-expressions-%s"));
    private final TaskContext task = V2DriverHarness.v2TaskContext(directExecutor(), executor, TEST_SESSION, DataSize.of(8, MEGABYTE));
    private final DriverContext driver = task.addPipelineContext(0, true, true, false).addDriverContext();
    // The charge at each memory wait of an operator from bind()
    private final List<Long> memoryWaits = new ArrayList<>();

    @AfterEach
    void tearDown()
    {
        COUNTS.remove();
        executor.shutdownNow();
        assertThat(driver.getMemoryUsage()).isZero();
        assertThat(task.getQueryContext().getMemoryPool().getReservedBytes()).isZero();
    }

    @Test
    void testSelectionAndLimitBeforeFirstRead()
    {
        var keys = createLongsBlock(9L, -1L, null, 3L, 4L, 5L, 9L);
        var values = createLongsBlock(10L, 11L, 12L, 13L, null, 15L, 16L);
        var loads = new AtomicInteger();
        Batch input = batchOf(7,
                positions -> positions.select(keys),
                positions -> {
                    loads.addAndGet(positions.size());
                    return positions.select(values);
                },
                _ -> { throw new AssertionError("unused column"); });
        var computed = function("count_value", VALUE);
        try (var filter = bind(filter(function("count_positive", KEY)));
                var project = bind(project(UNUSED.toSymbolReference(), computed, VALUE.toSymbolReference(), computed))) {
            // Positions refer to the current logical input, including this offset list.
            Batch active = input.select(positionsList(new int[] {0, 1, 2, 3, 4, 5, 6}, 1, 5));
            boolean more = filter.process(active, selected -> {
                assertThat(selected.positionCount()).isEqualTo(3);
                assertThat(driver.getMemoryUsage()).isPositive();
                return project.process(selected, projected -> withAcquired(projected, acquired -> {
                    assertThat(loads.get()).isZero();
                    assertThat(COUNTS.get().values).isZero();
                    long selection = driver.getMemoryUsage();
                    Batch limited = acquired.select(positionsRange(0, 2));
                    Block result = limited.block(3);
                    assertThat(BIGINT.getLong(result, 0)).isEqualTo(13);
                    assertThat(result.isNull(1)).isTrue();
                    assertThat(limited.block(1)).isSameAs(result);
                    assertThat(BIGINT.getLong(limited.block(2), 0)).isEqualTo(13);
                    assertThat(driver.getMemoryUsage()).isEqualTo(selection + result.getRetainedSizeInBytes());
                    return false;
                }));
            });
            assertThat(more).isFalse();
            assertThat(loads.get()).isEqualTo(2);
            assertThat(COUNTS.get().predicates).isEqualTo(4);
            assertThat(COUNTS.get().values).isOne();
            assertThat(driver.getMemoryUsage()).isZero();
        }
        // As in a stock page processor, including the deferred result the consumer loaded. Without
        // a dynamic filter, neither reports the dynamic filter's time or rows.
        assertThat(driver.getOperatorStats().get(0).getMetrics().getMetrics())
                .containsKey("Filter CPU time")
                .doesNotContainKeys("Projection CPU time", DYNAMIC_FILTER_TIME, DYNAMIC_FILTER_OUTPUT_POSITIONS);
        assertThat(driver.getOperatorStats().get(1).getMetrics().getMetrics())
                .containsKey("Projection CPU time")
                .doesNotContainKeys("Filter CPU time", DYNAMIC_FILTER_TIME, DYNAMIC_FILTER_OUTPUT_POSITIONS);
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 3, 4096, 8192})
    void testDenseAndTiny(int size)
    {
        Batch input = fromPage(new Page(createLongSequenceBlock(1, size + 1)));
        var value = function("count_value", KEY);
        try (var filter = bind(filter(function("count_positive", KEY)));
                var project = bind(project(value, KEY.toSymbolReference(), value))) {
            assertThat(filter.process(input, selected -> {
                assertThat(selected).isSameAs(input);
                assertThat(driver.getMemoryUsage()).isZero();
                return project.process(selected, result -> withAcquired(result, acquired -> {
                    assertThat(COUNTS.get().values).isZero();
                    assertThat(acquired.block(1)).isSameAs(input.block(0));
                    Block computed = acquired.block(0);
                    assertThat(acquired.block(2)).isSameAs(computed);
                    assertThat(BIGINT.getLong(computed, size - 1)).isEqualTo(size);
                    assertThat(driver.getMemoryUsage()).isEqualTo(computed.getRetainedSizeInBytes());
                    return true;
                }));
            })).isTrue();
            assertThat(COUNTS.get().predicates).isEqualTo(size);
            assertThat(COUNTS.get().values).isEqualTo(size);
            assertThat(driver.getMemoryUsage()).isZero();
        }
    }

    @Test
    void testNoSurvivorsAndShortCircuit()
    {
        var predicate = FUNCTIONS.functionCallBuilder("count_positive")
                .addArgument(BIGINT, new Coalesce(KEY.toSymbolReference(), UNUSED.toSymbolReference()))
                .build();
        var values = createLongsBlock(0, -1);
        Batch input = batchOf(2, positions -> positions.select(values), _ -> { throw new AssertionError(); }, _ -> { throw new AssertionError(); });
        try (var filter = bind(filter(predicate))) {
            OperatorOutput unexpected = _ -> {
                throw new AssertionError("empty output");
            };
            assertThat(filter.process(input.select(positionsRange(0, 0)), unexpected)).isTrue();
            assertThat(filter.process(input, unexpected)).isTrue();
            assertThat(COUNTS.get().predicates).isEqualTo(2);
            assertThat(driver.getMemoryUsage()).isZero();
        }
    }

    @ParameterizedTest
    @CsvSource({
            "true, false, 3",
            "false, false, 4",
            "true, true, 3",
    })
    void testColumnarPredicate(boolean columnar, boolean rowWiseSecondTerm, int predicates)
    {
        // Columnar evaluation applies each term to the rows the earlier terms
        // kept, even around a term that only evaluates row by row. Row by row,
        // a NULL first term still evaluates the second.
        Expression second = rowWiseSecondTerm ? rowWiseCountPositive() : function("count_positive", VALUE);
        Session session = Session.builder(TEST_SESSION)
                .setSystemProperty(COLUMNAR_FILTER_EVALUATION_ENABLED, Boolean.toString(columnar))
                .build();
        var factory = FilterOperator.createOperatorFactory(1, ID, COMPILER, FUNCTIONS.getColumnarFilterCompiler(), session, new Logical(AND, ImmutableList.of(function("count_positive", KEY), second)), LAYOUT);
        Batch input = fromPage(new Page(createLongsBlock(null, 1L, -1L), createLongsBlock(1L, 1L, 1L), createLongsBlock(1L, 1L, 1L)));
        try (var filter = bind(factory)) {
            assertThat(filter.process(input, selected -> {
                assertThat(selected.positionCount()).isOne();
                assertThat(BIGINT.getLong(selected.block(0), 0)).isOne();
                return true;
            })).isTrue();
            assertThat(COUNTS.get().predicates).isEqualTo(predicates);
        }
    }

    @Test
    void testNegatedConjunctionChargesPositionLists()
    {
        // A columnar NOT of an AND evaluates as an OR, which keeps the positions
        // of both terms, their union, and the positions left for the second term.
        // The second term evaluates row by row, which uses a mask.
        var predicate = not(FUNCTIONS.getMetadata(), getCharVarcharCoercion(TEST_SESSION), new Logical(AND, ImmutableList.of(function("count_positive", KEY), rowWiseCountPositive())));
        Page page = new Page(createLongsBlock(1, -1, 1), createLongsBlock(1, 1, -1), createLongsBlock(1, 2, 3));
        try (var filter = bind(filter(predicate))) {
            assertThat(filter.process(fromPage(page), selected -> {
                assertThat(selected.positionCount()).isEqualTo(2);
                return true;
            })).isTrue();
        }
        assertThat(getOnlyElement(driver.getOperatorStats()).getPeakUserMemoryReservation().toBytes()).isEqualTo(4 * sizeOfIntArray(3) + sizeOfBooleanArray(3));
        assertThat(driver.getMemoryUsage()).isZero();
    }

    @Test
    void testFilterChargesOnlyDictionariesItFilters()
    {
        // A term over two columns runs over the rows, not over the dictionary of either column
        assertThat(peakOverDictionaries(rowWiseCountPositive())).isEqualTo(sizeOfBooleanArray(3));
        assertThat(COUNTS.get().predicates).isEqualTo(3);
        Expression columnar = comparison(EQUAL, KEY.toSymbolReference(), VALUE.toSymbolReference());
        assertThat(peakOverDictionaries(columnar)).isEqualTo(sizeOfIntArray(3));

        // A term over one column beside it still filters the dictionary of that column
        Expression mixed = new Logical(AND, ImmutableList.of(columnar, comparison(GREATER_THAN, UNUSED.toSymbolReference(), new Constant(BIGINT, 0L))));
        assertThat(peakOverDictionaries(mixed)).isEqualTo(2 * sizeOfIntArray(3) + sizeOfIntArray(10_000) + sizeOfBooleanArray(10_000));
    }

    // The peak memory of a filter that keeps all three rows, over columns with dictionaries of 10,000 values
    private long peakOverDictionaries(Expression predicate)
    {
        Block encoded = DictionaryBlock.create(3, createLongSequenceBlock(1, 10_001), new int[] {1, 0, 1});
        try (var filter = bind(filter(predicate))) {
            runBatch(Batch.sourceWithStableDictionaries(3, 3, _ -> false, _ -> encoded), filter, selected -> selected.positionCount() == 3);
        }
        return driver.getOperatorStats().getLast().getPeakUserMemoryReservation().toBytes();
    }

    @Test
    void testProjectionLoadsOnlyTheColumnsItReads()
    {
        // Over a list of reader rows that all take the first branch
        Block[] columns = {createLongsBlock(-1, 1, 2, -1), createLongsBlock(10, 11, 12, 13)};
        Batch input = Batch.source(4, 3, _ -> false, channel -> {
            assertThat(channel).as("loaded the untaken branch").isLessThan(2);
            return columns[channel];
        });
        var predicate = comparison(GREATER_THAN, KEY.toSymbolReference(), new Constant(BIGINT, 0L));
        try (var project = bind(project(ifExpression(predicate, VALUE.toSymbolReference(), UNUSED.toSymbolReference())))) {
            assertThat(project.process(input.select(positionsList(new int[] {1, 2}, 0, 2)), result -> withAcquired(result, acquired -> {
                assertBlockEquals(BIGINT, acquired.block(0), createLongsBlock(11, 12));
                return true;
            }))).isTrue();
            assertThat(driver.getMemoryUsage()).isZero();
        }
    }

    @Test
    void testNullResultOverNullReaderRow()
    {
        // A builder of a single NULL row returns its type's shared null block, so
        // a projection over the reader's own block can return that same block
        Block nulls = BIGINT.createBlockBuilder(null, 1).appendNull().build();
        var increment = call(FUNCTIONS.resolveOperator(ADD, ImmutableList.of(BIGINT, BIGINT)), VALUE.toSymbolReference(), new Constant(BIGINT, 1L));
        try (var project = bind(project(increment))) {
            assertThat(project.process(fromPage(new Page(createLongsBlock(1), nulls, createLongsBlock(1))), result -> withAcquired(result, acquired -> {
                assertThat(acquired.block(0)).isSameAs(nulls);
                return true;
            }))).isTrue();
            assertThat(driver.getMemoryUsage()).isZero();
        }
    }

    @Test
    void testPureLayoutAndNoColumns()
    {
        var block = createLongsBlock(11, 22);
        Batch input = batchOf(2, _ -> { throw new AssertionError("read key"); }, positions -> positions.select(block));
        try (var project = bind(project(VALUE.toSymbolReference(), KEY.toSymbolReference(), VALUE.toSymbolReference()));
                var count = bind(project())) {
            assertThat(project.process(input, output -> {
                assertThat(output.block(2)).isSameAs(block);
                assertThat(output.block(0)).isSameAs(block);
                assertThat(driver.getMemoryUsage()).isZero();
                return true;
            })).isTrue();
            assertThat(count.process(input, output -> {
                assertThat(output.channelCount()).isZero();
                assertThat(output.positionCount()).isEqualTo(2);
                return false;
            })).isFalse();
        }
    }

    @Test
    void testIdentityAppendAndMixedTailInOneDriver()
            throws Exception
    {
        Page page = new Page(createLongSequenceBlock(1, 5), createLongSequenceBlock(10, 14));
        var source = new EndpointFactory<Source>(0, ID, "reader", context -> output -> {
            var memory = context.localMemoryContext();
            memory.setBytes(page.getRetainedSizeInBytes());
            context.waitForMemory();
            assertThat(output.emitFinal(fromPage(page))).isFalse();
            assertThat(driver.getMemoryUsage()).isEqualTo(page.getRetainedSizeInBytes());
            memory.setBytes(0);
        });
        var key = KEY.toSymbolReference();
        var value = VALUE.toSymbolReference();
        var lazy = function("count_value", VALUE);
        var sequence = function("next_value", KEY);
        var identity = ProjectOperator.createOperatorFactory(1, ID, COMPILER, FUNCTIONS.getPlannerContext(), TEST_SESSION, ImmutableList.of(key, value), LAYOUT);
        var append = project(key, value, lazy);
        var mixed = ProjectOperator.createOperatorFactory(
                3,
                ID,
                COMPILER,
                FUNCTIONS.getPlannerContext(),
                TEST_SESSION,
                ImmutableList.of(key, value, UNUSED.toSymbolReference(), value, sequence, lazy, lazy, key),
                LAYOUT);
        var limit = new OperatorFactory(4, ID, "limit", _ -> new LimitOperator(2));
        var sink = new EndpointFactory<Sink>(5, ID, "sink", _ -> input -> {
            assertThat(input.channelCount()).isEqualTo(8);
            assertThat(COUNTS.get().values).isZero();
            assertThat(COUNTS.get().sequence).isEqualTo(4);
            assertThat(BIGINT.getLong(input.block(3), 1)).isEqualTo(11);
            assertThat(BIGINT.getLong(input.block(7), 1)).isEqualTo(2);
            Block first = input.block(2);
            Block second = input.block(6);
            assertThat(first).isNotSameAs(second);
            assertThat(input.block(5)).isSameAs(second);
            assertThat(COUNTS.get().values).isEqualTo(4);
            Block eager = input.block(4);
            assertThat(BIGINT.getLong(eager, 1)).isEqualTo(2);
            assertThat(COUNTS.get().sequence).isEqualTo(4);
            assertThat(driver.getMemoryUsage()).isEqualTo(page.getRetainedSizeInBytes() + first.getRetainedSizeInBytes() +
                    second.getRetainedSizeInBytes() + eager.getRetainedSizeInBytes());
            return true;
        });
        try (var scheduler = FairScheduler.newInstance(1)) {
            TestingExchangeDriver.submit(scheduler, driver, source, ImmutableList.of(identity, append, mixed, limit), sink, () -> {}).awaitSuccess();
        }
        assertThat(driver.getV2Accounting().operators()).hasSize(6);
    }

    @Test
    void testNondeterministicOccurrencesAndSelections()
    {
        var sequence = function("next_value", KEY);
        try (var operator = bind(project(sequence, sequence))) {
            Batch input = fromPage(new Page(createLongsBlock(1, 2, 3)));
            assertThat(operator.process(input, result -> withAcquired(result, acquired -> {
                assertThat(COUNTS.get().sequence).isEqualTo(6);
                Batch selected = acquired.select(positionsRange(1, 2));
                assertThat(BIGINT.getLong(selected.block(1), 1)).isEqualTo(6);
                assertThat(BIGINT.getLong(selected.block(0), 0)).isEqualTo(2);
                assertThat(BIGINT.getLong(acquired.block(1), 0)).isEqualTo(4);
                assertThat(COUNTS.get().sequence).isEqualTo(6);
                return true;
            }))).isTrue();
        }
    }

    @Test
    void testEagerFailureBeforeDownstreamSelection()
    {
        var divide = call(FUNCTIONS.resolveOperator(DIVIDE, ImmutableList.of(BIGINT, BIGINT)), KEY.toSymbolReference(), new Constant(BIGINT, -1L));
        var increment = call(FUNCTIONS.resolveOperator(ADD, ImmutableList.of(BIGINT, BIGINT)), KEY.toSymbolReference(), new Constant(BIGINT, 1L));
        Batch input = fromPage(new Page(createLongsBlock(1L, Long.MAX_VALUE, Long.MIN_VALUE)));
        for (Expression expression : ImmutableList.of(increment, divide)) {
            try (var project = bind(project(expression))) {
                assertTrinoExceptionThrownBy(() -> project.process(input, result -> withAcquired(result, acquired -> {
                    acquired.select(positionsRange(0, 1)).block(0);
                    return true;
                }))).hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE);
                assertThat(driver.getMemoryUsage()).isZero();
            }
        }
    }

    @Test
    void testDivisionBySafeConstantAfterDownstreamSelection()
    {
        var divide = call(FUNCTIONS.resolveOperator(DIVIDE, ImmutableList.of(BIGINT, BIGINT)), KEY.toSymbolReference(), new Constant(BIGINT, 10L));
        var loads = new AtomicInteger();
        var keys = createLongsBlock(20L, 30L, Long.MIN_VALUE);
        Batch input = batchOf(3, positions -> {
            loads.addAndGet(positions.size());
            return positions.select(keys);
        });
        try (var project = bind(project(divide))) {
            assertThat(project.process(input, result -> withAcquired(result, acquired -> {
                assertThat(loads).hasValue(0);
                assertBlockEquals(BIGINT, acquired.select(positionsRange(1, 1)).block(0), createLongsBlock(3));
                assertThat(loads).hasValue(1);
                return true;
            }))).isTrue();
            assertThat(driver.getMemoryUsage()).isZero();
        }
    }

    @Test
    void testCastBeforeDownstreamSelection()
    {
        Batch input = fromPage(new Page(createLongsBlock(10L, null, Long.MAX_VALUE)));
        try (var project = bind(project(new Cast(KEY.toSymbolReference(), VARCHAR)))) {
            assertThat(project.process(input, batch -> withAcquired(batch, acquired -> {
                long charged = driver.getMemoryUsage();
                Block text = acquired.block(0);
                assertThat(charged).isEqualTo(text.getRetainedSizeInBytes());
                assertThat(text.isNull(1)).isTrue();
                assertThat(VARCHAR.getSlice(text, 2).toStringUtf8()).isEqualTo(Long.toString(Long.MAX_VALUE));
                return false;
            }))).isFalse();
            assertThat(driver.getMemoryUsage()).isZero();
        }

        var invalid = new Cast(new Constant(JSON, JsonItems.fromText(utf8Slice("[]"))), VARCHAR);
        try (var project = bind(project(invalid))) {
            assertTrinoExceptionThrownBy(() -> project.process(input, _ -> false)).hasErrorCode(INVALID_CAST_ARGUMENT);
            assertThat(driver.getMemoryUsage()).isZero();
        }
    }

    @Test
    void testOwnedColumnarResult()
    {
        Symbol text = new Symbol(VARCHAR, "text");
        Expression substring = FUNCTIONS.functionCallBuilder("substring")
                .addArgument(VARCHAR, text.toSymbolReference())
                .addArgument(BIGINT, new Constant(BIGINT, 2L))
                .build();
        Expression concat = FUNCTIONS.functionCallBuilder("concat")
                .addArgument(VARCHAR, text.toSymbolReference())
                .addArgument(VARCHAR, new Constant(VARCHAR, utf8Slice("!")))
                .build();
        try (var project = bind(project(text, substring, concat))) {
            assertThat(project.process(fromPage(new Page(createStringsBlock("abc", "defg"))), result -> withAcquired(result, acquired -> {
                // The columnar functions build just their results, and the projection charges exactly those
                Block concatenated = acquired.block(1);
                assertBlockEquals(VARCHAR, concatenated, createStringsBlock("abc!", "defg!"));
                Block substrings = acquired.block(0);
                Block expected = new VariableWidthBlock(2, utf8Slice("bcefg"), new int[] {0, 2, 5}, Optional.empty());
                assertBlockEquals(VARCHAR, substrings, expected);
                assertThat(substrings.getRetainedSizeInBytes()).isEqualTo(expected.getRetainedSizeInBytes());
                assertThat(driver.getMemoryUsage()).isEqualTo(concatenated.getRetainedSizeInBytes() + substrings.getRetainedSizeInBytes());
                // Without copying them: a copy would reserve memory before it is made
                assertThat(memoryWaits).containsExactly(concatenated.getRetainedSizeInBytes(), driver.getMemoryUsage());
                return true;
            }))).isTrue();
            assertThat(driver.getMemoryUsage()).isZero();

            // A null run makes concat repeat the value of the input run, which the projection copies
            RunLengthEncodedBlock nulls = (RunLengthEncodedBlock) RunLengthEncodedBlock.create(VARCHAR, null, 2);
            assertThat(project.process(fromPage(new Page(nulls)), result -> withAcquired(result, acquired -> {
                RunLengthEncodedBlock concatenated = (RunLengthEncodedBlock) acquired.block(1);
                assertThat(concatenated.isNull(0)).isTrue();
                assertThat(concatenated.getValue()).isNotSameAs(nulls.getValue());
                Block substrings = acquired.block(0);
                assertThat(driver.getMemoryUsage()).isEqualTo(concatenated.getRetainedSizeInBytes() + substrings.getRetainedSizeInBytes());
                return true;
            }))).isTrue();
            assertThat(driver.getMemoryUsage()).isZero();
        }
    }

    @Test
    void testColumnarResultReturningItsArgument()
    {
        Symbol text = new Symbol(VARCHAR, "text");
        Expression lower = FUNCTIONS.functionCallBuilder("lower").addArgument(VARCHAR, text.toSymbolReference()).build();
        try (var project = bind(project(text, lower))) {
            // Values that are already lower case come back as the input column, which its producer charges
            Block unchanged = createStringsBlock("abc", "de");
            assertThat(project.process(fromPage(new Page(unchanged)), result -> withAcquired(result, acquired -> {
                assertThat(acquired.block(0)).isSameAs(unchanged);
                assertThat(driver.getMemoryUsage()).isZero();
                return true;
            }))).isTrue();
            // A changed value makes an independent result, which the projection charges
            assertThat(project.process(fromPage(new Page(createStringsBlock("abc", "DE"))), result -> withAcquired(result, acquired -> {
                Block lowered = acquired.block(0);
                assertBlockEquals(VARCHAR, lowered, unchanged);
                assertThat(driver.getMemoryUsage()).isEqualTo(lowered.getRetainedSizeInBytes());
                return true;
            }))).isTrue();
            assertThat(driver.getMemoryUsage()).isZero();
        }
    }

    @Test
    void testColumnarViewsCopied()
    {
        ArrayType arrayType = new ArrayType(BIGINT);
        Symbol arrays = new Symbol(arrayType, "arrays");
        Expression reverse = FUNCTIONS.functionCallBuilder("reverse").addArgument(arrayType, arrays.toSymbolReference()).build();
        Expression trim = FUNCTIONS.functionCallBuilder("trim_array")
                .addArgument(arrayType, arrays.toSymbolReference())
                .addArgument(BIGINT, new Constant(BIGINT, 1L))
                .build();
        Block input = ArrayBlock.fromElementBlock(2, Optional.empty(), new int[] {0, 2, 5}, createLongSequenceBlock(1, 6));
        try (var project = bind(project(arrays, reverse, trim))) {
            assertThat(project.process(fromPage(new Page(input)), result -> withAcquired(result, acquired -> {
                // Both functions return views of the input elements. The projection charges a copy
                // of just their values, and trim_array, which can fail, runs before emit.
                Block trimmed = ArrayBlock.fromElementBlock(2, Optional.empty(), new int[] {0, 1, 3}, new LongArrayBlock(3, Optional.empty(), new long[] {1, 3, 4}));
                assertThat(driver.getMemoryUsage()).isEqualTo(trimmed.getRetainedSizeInBytes());
                assertBlockEquals(arrayType, acquired.block(1), trimmed);
                Block reversed = ArrayBlock.fromElementBlock(2, Optional.empty(), new int[] {0, 2, 5}, new LongArrayBlock(5, Optional.empty(), new long[] {2, 1, 5, 4, 3}));
                assertBlockEquals(arrayType, acquired.block(0), reversed);
                assertThat(driver.getMemoryUsage()).isEqualTo(trimmed.getRetainedSizeInBytes() + reversed.getRetainedSizeInBytes());
                return true;
            }))).isTrue();
            assertThat(driver.getMemoryUsage()).isZero();
        }

        MapType mapType = new MapType(BIGINT, VARCHAR, new TypeOperators());
        Symbol maps = new Symbol(mapType, "maps");
        Expression elementAt = FUNCTIONS.functionCallBuilder("element_at")
                .addArgument(mapType, maps.toSymbolReference())
                .addArgument(BIGINT, new Constant(BIGINT, 1L))
                .build();
        Block mapBlock = MapBlock.fromKeyValueBlock(Optional.empty(), new int[] {0, 2, 4}, createLongsBlock(1, 2, 1, 2), createStringsBlock("one", "two", "uno", "dos"), mapType);
        try (var project = bind(project(maps, elementAt))) {
            memoryWaits.clear();
            assertThat(project.process(fromPage(new Page(mapBlock)), result -> withAcquired(result, acquired -> {
                // element_at selects from a dictionary of all the map values. The projection reserves
                // the compaction before it copies just the selected strings, then charges the copy.
                Block values = acquired.block(0);
                assertBlockEquals(VARCHAR, values, createStringsBlock("one", "uno"));
                long remap = instanceSize(Int2IntOpenHashMap.class) + 2 * sizeOfIntArray(5) + 2 * sizeOfIntArray(2);
                long payload = sizeOfIntArray(2) + sizeOfByteArray(6) + sizeOfIntArray(3);
                assertThat(memoryWaits).containsExactly(remap, payload, values.getRetainedSizeInBytes());
                assertThat(driver.getMemoryUsage()).isEqualTo(values.getRetainedSizeInBytes());
                return true;
            }))).isTrue();
            assertThat(driver.getMemoryUsage()).isZero();
        }
    }

    @Test
    void testFailureBeforeLimit()
    {
        var divide = call(FUNCTIONS.resolveOperator(DIVIDE, ImmutableList.of(BIGINT, BIGINT)), new Constant(BIGINT, 20L), KEY.toSymbolReference());
        Batch input = fromPage(new Page(createLongsBlock(2, 0)));
        try (var project = bind(project(divide))) {
            assertTrinoExceptionThrownBy(() -> project.process(input, new OperatorOutput()
            {
                @Override
                public long demand()
                {
                    return 1;
                }

                @Override
                public boolean emit(Batch batch)
                {
                    throw new AssertionError("failure must precede the first output");
                }
            })).hasErrorCode(DIVISION_BY_ZERO);
            assertThat(driver.getMemoryUsage()).isZero();
        }
    }

    @Test
    void testRejectedRowsAndDefinitiveStop()
    {
        var increment = call(FUNCTIONS.resolveOperator(ADD, ImmutableList.of(BIGINT, BIGINT)), VALUE.toSymbolReference(), new Constant(BIGINT, 1L));
        var values = DictionaryBlock.create(4, createLongsBlock(Long.MAX_VALUE, 7L, 8L), new int[] {0, 1, 2, 0});
        Batch input = fromPage(new Page(createLongsBlock(0, 1, 2, 0), values));
        try (var filter = bind(filter(function("count_positive", KEY)));
                var project = bind(project(increment))) {
            var emissions = new AtomicInteger();
            OperatorOutput limit = new OperatorOutput()
            {
                @Override
                public long demand()
                {
                    return 1;
                }

                @Override
                public boolean emit(Batch result)
                {
                    return withAcquired(result, acquired -> {
                        assertThat(acquired.positionCount()).isEqualTo(2);
                        assertThat(BIGINT.getLong(acquired.block(0), 0)).isEqualTo(8);
                        assertThat(BIGINT.getLong(acquired.block(0), 1)).isEqualTo(9);
                        emissions.incrementAndGet();
                        return false;
                    });
                }
            };
            assertThat(filter.process(input, selected -> project.process(selected, limit))).isFalse();
            assertThat(emissions.get()).isOne();
            assertThat(driver.getMemoryUsage()).isZero();
        }
    }

    @Test
    void testNoCrossBatchDictionaryCache()
    {
        long[] backing = {1, 2};
        var dictionary = new LongArrayBlock(2, Optional.empty(), backing);
        var encoded = DictionaryBlock.create(3, dictionary, new int[] {1, 0, 1});
        try (var filter = bind(filter(function("count_positive", KEY)));
                var project = bind(project(function("count_value", KEY)))) {
            for (int pass = 0; pass < 2; pass++) {
                int expected = pass == 0 ? 3 : 2;
                assertThat(filter.process(fromPage(new Page(encoded)), selected -> project.process(selected, result -> withAcquired(result, acquired -> {
                    assertThat(acquired.positionCount()).isEqualTo(expected);
                    assertThat(BIGINT.getLong(acquired.block(0), 0)).isEqualTo(backing[1]);
                    return true;
                })))).isTrue();
                assertThat(driver.getMemoryUsage()).isZero();
                backing[0] = -1;
                backing[1] = 9;
            }
            // The filter evaluates both dictionary entries in each pass
            assertThat(COUNTS.get().predicates).isEqualTo(4);
            assertThat(COUNTS.get().values).isEqualTo(5);
        }
    }

    @Test
    void testStableDictionaryReuseAndComputedExclusion()
    {
        var stableEncoded = DictionaryBlock.create(3, new LongArrayBlock(2, Optional.empty(), new long[] {-1, 2}), new int[] {1, 0, 1});
        try (var filter = bind(filter(function("count_positive", KEY)))) {
            for (int pass = 0; pass < 2; pass++) {
                runBatch(Batch.sourceWithStableDictionaries(3, 1, _ -> false, _ -> stableEncoded),
                        filter,
                        selected -> withAcquired(selected, acquired -> acquired.positionCount() == 2));
                assertThat(driver.getMemoryUsage()).isZero();
            }
            assertThat(COUNTS.get().predicates).isEqualTo(2);
        }
        var otherEncoded = DictionaryBlock.create(3, new LongArrayBlock(2, Optional.empty(), new long[] {3, -4}), new int[] {1, 0, 1});
        Expression rowWise = FUNCTIONS.functionCallBuilder("count_positive")
                .addArgument(BIGINT, new Coalesce(KEY.toSymbolReference(), new Constant(BIGINT, 0L)))
                .build();
        try (var filter = bind(filter(rowWise))) {
            int before = COUNTS.get().predicates;
            for (Block encoded : ImmutableList.of(stableEncoded, stableEncoded, otherEncoded)) {
                runBatch(Batch.sourceWithStableDictionaries(3, 1, _ -> false, _ -> encoded),
                        filter,
                        selected -> withAcquired(selected, acquired -> acquired.positionCount() == (encoded == otherEncoded ? 1 : 2)));
                assertThat(driver.getMemoryUsage()).isZero();
            }
            // The row by row predicate runs once per value of each dictionary
            assertThat(COUNTS.get().predicates - before).isEqualTo(4);
        }
        long[] backing = {1, 2};
        var computedEncoded = DictionaryBlock.create(3, new LongArrayBlock(2, Optional.empty(), backing), new int[] {1, 0, 1});
        try (var filter = bind(filter(function("count_positive", VALUE)))) {
            for (int pass = 0; pass < 2; pass++) {
                int expected = pass == 0 ? 3 : 2;
                Batch base = Batch.sourceWithStableDictionaries(3, 1, _ -> false, _ -> createLongsBlock(10, 20, 30));
                Batch withComputed = base.append(positions -> positions.select(computedEncoded)).acquire(true);
                assertThat(withComputed.hasStableDictionaries()).isFalse();
                try {
                    runBatch(withComputed, filter, selected -> withAcquired(selected, acquired -> acquired.positionCount() == expected));
                }
                finally {
                    base.release();
                }
                backing[0] = -1;
            }
            assertThat(COUNTS.get().predicates).isEqualTo(10);
        }
    }

    @Test
    void testAdaptiveAndReorderingCarriesAcrossBatches()
    {
        int rows = 4096;
        Block posBlock = createLongsBlock(nCopies(rows, 1L));
        Block negBlock = createLongsBlock(nCopies(rows, -1L));
        OperatorOutput reject = _ -> {
            throw new AssertionError("expected all rows filtered");
        };
        try (var filter = bind(filter(new Logical(AND, ImmutableList.of(function("count_positive", KEY), function("count_positive", VALUE)))))) {
            for (int i = 0; i < 2; i++) {
                runBatch(Batch.sourceWithStableDictionaries(rows, 2, _ -> false, ch -> ch == 0 ? posBlock : negBlock), filter, reject);
            }
            int before = COUNTS.get().predicates;
            AtomicInteger keyLoads = new AtomicInteger();
            runBatch(Batch.sourceWithStableDictionaries(4, 2, _ -> false, ch -> ch == 0
                    ? createLongsBlock(keyLoads.incrementAndGet(), 1, 1, 1) : createLongsBlock(-1, -1, -1, -1)), filter, reject);
            assertThat(keyLoads).hasValue(0);
            assertThat(COUNTS.get().predicates - before).isEqualTo(4);
        }
    }

    private static void runBatch(Batch input, Operator filter, OperatorOutput output)
    {
        try {
            assertThat(filter.process(input, output)).isTrue();
        }
        finally {
            input.release();
        }
    }

    @ParameterizedTest
    @CsvSource({"true, false", "true, true", "false, true"})
    void testNarrowingAfterProjection(boolean accepts, boolean filterFirst)
            throws Exception
    {
        var page = new AtomicReference<>(new Page(createLongsBlock(-1, 2, 0, 4), createLongsBlock(11, 12, 13, 14)));
        var reads = new AtomicInteger();
        var attempts = new AtomicInteger();
        var source = new EndpointFactory<Source>(0, ID, "reader", _ -> output -> {
            Batch input = Batch.source(4, 2, positions -> {
                attempts.incrementAndGet();
                if (accepts) {
                    page.set(new Page(positions.select(page.get().getBlock(0)), positions.select(page.get().getBlock(1))));
                }
                return accepts;
            }, channel -> {
                if (channel == 1) {
                    reads.addAndGet(page.get().getPositionCount());
                }
                return page.get().getBlock(channel);
            });
            assertThat(output.emitFinal(input)).isFalse();
        });
        var projected = project(function("count_value", KEY), function("next_value", KEY), function("count_value", VALUE));
        var predicate = filter(function("count_positive", KEY));
        var limit = new OperatorFactory(3, ID, "limit", _ -> new LimitOperator(1));
        var operators = filterFirst ? ImmutableList.of(projected, predicate, limit) : ImmutableList.of(projected, limit);
        var sink = new EndpointFactory<Sink>(4, ID, "sink", _ -> batch -> {
            assertThat(COUNTS.get().sequence).isEqualTo(4);
            assertThat(COUNTS.get().values).isEqualTo(filterFirst ? 4 : 0);
            assertThat(batch.positionCount()).isOne();
            long charged = driver.getMemoryUsage();
            assertThat(BIGINT.getLong(batch.block(0), 0)).isEqualTo(filterFirst ? 2 : -1);
            if (filterFirst) {
                // The filter already computed this column and paid for it once.
                assertThat(driver.getMemoryUsage()).isEqualTo(charged);
            }
            assertThat(COUNTS.get().values).isEqualTo(filterFirst ? 4 : 1);
            assertThat(BIGINT.getLong(batch.block(1), 0)).isEqualTo(filterFirst ? 2 : 1);
            assertThat(BIGINT.getLong(batch.block(2), 0)).isEqualTo(filterFirst ? 12 : 11);
            assertThat(COUNTS.get().sequence).isEqualTo(4);
            assertThat(COUNTS.get().values).isEqualTo(filterFirst ? 5 : 2);
            return true;
        });
        try (var scheduler = FairScheduler.newInstance(1)) {
            TestingExchangeDriver.submit(scheduler, driver, source, operators, sink, () -> {}).awaitSuccess();
        }
        assertThat(attempts.get()).isEqualTo(filterFirst ? 2 : 1);
        assertThat(reads.get()).isEqualTo(accepts ? 1 : 4);
    }

    /**
     * Like {@code SELECT * FROM (SELECT next_value(key) k0, ..., next_value(key) k9, value FROM t)
     * WHERE k0 <> 2 ORDER BY k0, ..., k9 LIMIT 1024}. A predicate over a volatile
     * projection stays above it, so each key reaches TopN as a view of its whole
     * projected column over the rows the filter passes, whether or not the reader
     * accepts them. The views share one copy of those rows, so while every row
     * enters the heap and TopN copies them, the copy fits in TopN's scratch.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testTopNKeysProjectedBeforeFilterShareTheirRows(boolean accepts)
            throws Exception
    {
        int rows = 1024;
        int keys = 10;
        int selected = rows - 1;
        int channels = keys + 1;
        var page = new AtomicReference<>(new Page(createLongSequenceBlock(0, rows), createLongSequenceBlock(0, rows)));
        var frames = new AtomicReference<List<String>>();
        Map<String, Long> charges = new ConcurrentHashMap<>();
        var source = new EndpointFactory<Source>(0, ID, "reader", _ -> output -> {
            Batch input = Batch.source(rows, 2, positions -> {
                if (accepts) {
                    page.set(new Page(positions.select(page.get().getBlock(0)), positions.select(page.get().getBlock(1))));
                }
                return accepts;
            }, channel -> {
                // Only TopN reads the payload, to copy the rows that entered its heap
                if (channel == 1) {
                    frames.set(StackWalker.getInstance().walk(stack -> stack
                            .filter(frame -> frame.getClassName().equals(TopNOperator.class.getName()))
                            .map(StackWalker.StackFrame::getMethodName)
                            .collect(toImmutableList())));
                    var operators = driver.getV2Accounting().operators();
                    charges.put("project", operators.get(1).operatorMemory().usedBytesOpaque());
                    charges.put("filter", operators.get(2).operatorMemory().usedBytesOpaque());
                    charges.put("topN", operators.get(3).operatorMemory().usedBytesOpaque());
                    charges.put("driver", driver.getMemoryUsage());
                }
                return page.get().getBlock(channel);
            });
            assertThat(output.emitFinal(input)).isTrue();
        });
        // ten keys, each a separate volatile call, then the payload
        Expression[] projections = new Expression[channels];
        Arrays.fill(projections, 0, keys, function("next_value", KEY));
        projections[keys] = VALUE.toSymbolReference();
        // the first key numbers the rows from 1, so the filter drops the second row
        var predicate = filter(comparison(NOT_EQUAL, KEY.toSymbolReference(), new Constant(BIGINT, 2L)));

        List<Type> types = nCopies(channels, BIGINT);
        List<Integer> sortChannels = IntStream.range(0, keys).boxed().collect(toImmutableList());
        var comparator = new OrderingCompiler(new TypeOperators()).compilePageOrdering(nCopies(keys, BIGINT), sortChannels, nCopies(keys, ASC_NULLS_FIRST)).getComparator();
        int[] passedRows = IntStream.range(0, rows).filter(row -> row != 1).toArray();
        Map<String, Long> observed = new ConcurrentHashMap<>();
        var comparisons = new AtomicLong();
        PageOrdering ordering = PageOrdering.comparatorOnly((left, leftPosition, right, rightPosition) -> {
            if (comparisons.getAndIncrement() == 0) {
                observeKeyViews(left, keys, passedRows, observed);
            }
            return comparator.compareTo(left, leftPosition, right, rightPosition);
        });
        var topN = TopNOperator.createOperatorFactory(3, ID, types, sortChannels, rows, ordering);
        // TopN reserves before it loads the keys: the empty heap and the scratch of the page
        long scratch = 3 * sizeOfIntArray(selected) + 3 * sizeOfLongArray(selected) + sizeOfObjectArray(channels) + Page.getInstanceSizeInBytes(channels);
        long topNReserved = new GroupedTopNRowNumberBuilder(types, ordering, rows, false, new int[0], new NoChannelGroupByHash()).getEstimatedSizeInBytes() + scratch;

        var emitted = new AtomicInteger();
        var sorted = new ConcurrentLinkedQueue<List<Long>>();
        var sink = new EndpointFactory<Sink>(4, ID, "sink", _ -> batch -> {
            emitted.addAndGet(batch.positionCount());
            Block first = batch.block(0);
            Block payload = batch.block(keys);
            for (int position = 0; position < batch.positionCount(); position++) {
                sorted.add(ImmutableList.of(BIGINT.getLong(first, position), BIGINT.getLong(payload, position)));
            }
            return true;
        });
        try (var scheduler = FairScheduler.newInstance(1)) {
            TestingExchangeDriver.submit(scheduler, driver, source, ImmutableList.of(project(projections), predicate, topN), sink, () -> {}).awaitSuccess();
        }

        // every row the filter passed entered the heap, and TopN loaded the payload to copy them
        assertThat(emitted).hasValue(selected);
        // in the order of the first key, with the payload of each row
        assertThat(sorted).containsExactlyElementsOf(Arrays.stream(passedRows).mapToObj(row -> ImmutableList.of(row + 1L, (long) row)).collect(toImmutableList()));
        assertThat(String.valueOf(frames.get())).startsWith("[detach, ").endsWith(", processBorrowed, process]");
        // each key is a view of its whole projected column over exactly the passed rows
        assertThat(observed)
                .containsEntry("views.count", (long) keys)
                .containsEntry("views.passedRows", (long) keys);
        // While TopN copies, the projection charges exactly the dictionaries of the keys,
        // and TopN exactly what it reserved, so nothing charges the copy of the rows.
        assertThat(charges)
                .containsEntry("project", observed.get("views.dictionaryBytes"))
                .containsEntry("topN", topNReserved)
                .containsEntry("driver", charges.get("project") + charges.get("filter") + topNReserved);
        // The keys share one copy of the rows, the size of one array of the scratch.
        assertThat(observed).containsEntry("views.idArrays", 1L).containsEntry("views.idBytes", sizeOfIntArray(selected));
    }

    private enum Outcome
    {
        FINISH,
        STOP,
        CANCEL_MEMORY,
        CANCEL_OUTPUT,
        FAIL_OUTPUT,
    }

    @ParameterizedTest
    @EnumSource(Outcome.class)
    void testDriverReservations(Outcome outcome)
            throws Exception
    {
        Page page = new Page(createLongsBlock(0, 1, 2, 0), createLongsBlock(4, 5, 6, 7));
        long input = page.getRetainedSizeInBytes();
        // The columnar filter lists the rows it keeps in an array for every row
        long selection = positionsList(new int[4], 0, 2).getRetainedSizeInBytes();
        var loads = new AtomicInteger();
        var source = new EndpointFactory<Source>(0, ID, "source", context -> output -> {
            var memory = context.localMemoryContext();
            memory.setBytes(input);
            try {
                context.waitForMemory();
                Batch batch = batchOf(4,
                        positions -> positions.select(page.getBlock(0)),
                        positions -> {
                            loads.addAndGet(positions.size());
                            return positions.select(page.getBlock(1));
                        });
                assertThat(output.emitFinal(batch)).isEqualTo(outcome != Outcome.STOP);
                assertThat(driver.getMemoryUsage()).isEqualTo(input);
            }
            finally {
                memory.setBytes(0);
            }
        });
        var value = function("count_value", VALUE);
        var operators = ImmutableList.of(filter(function("count_positive", KEY)), project(value, value, KEY.toSymbolReference()));
        var credit = SettableFuture.<Void>create();
        var retained = new AtomicLong();
        var sink = new EndpointFactory<Sink>(3, ID, "sink", context -> batch -> {
            Block result = batch.block(0);
            assertThat(batch.block(1)).isSameAs(result);
            assertThat(BIGINT.getLong(result, 0)).isEqualTo(5);
            assertThat(BIGINT.getLong(result, 1)).isEqualTo(6);
            assertThat(BIGINT.getLong(batch.block(2), 1)).isEqualTo(2);
            retained.set(result.getRetainedSizeInBytes());
            context.await(credit, OUTPUT);
            return outcome != Outcome.STOP;
        });

        var pool = task.getQueryContext().getMemoryPool();
        // Exactly fill the pool at the fixed-width reservation, before loading values.
        long reserved = input + selection + 2 * Long.BYTES;
        try (var pressure = MemoryPressureFixture.leaving(task, reserved); var scheduler = FairScheduler.newInstance(1)) {
            var run = TestingExchangeDriver.submit(scheduler, driver, source, operators, sink, () -> {});
            run.assertBlocked(MEMORY);
            assertThat(pool.getFreeBytes()).isZero();
            assertThat(driver.getMemoryUsage()).isEqualTo(reserved);
            assertThat(loads.get()).isZero();
            if (outcome != Outcome.CANCEL_MEMORY) {
                pressure.relieve();
                run.assertBlocked(OUTPUT);
                assertThat(loads.get()).isEqualTo(2);
                assertThat(retained.get()).isPositive();
                assertThat(driver.getV2Accounting().operators().get(1).operatorMemory().usedBytesOpaque()).isEqualTo(selection);
                assertThat(driver.getV2Accounting().operators().get(2).operatorMemory().usedBytesOpaque()).isEqualTo(retained.get());
                assertThat(pool.getReservedBytes()).isEqualTo(input + selection + retained.get());
            }
            switch (outcome) {
                case FINISH, STOP -> {
                    credit.set(null);
                    run.awaitSuccess();
                }
                case CANCEL_MEMORY, CANCEL_OUTPUT -> {
                    run.owner().get(10, SECONDS).cancel();
                    assertThatThrownBy(() -> run.done().get(10, SECONDS)).hasCauseInstanceOf(CancellationException.class);
                }
                case FAIL_OUTPUT -> {
                    var failure = new IllegalStateException("output failed");
                    credit.setException(failure);
                    assertThatThrownBy(() -> run.done().get(10, SECONDS)).rootCause().isSameAs(failure);
                }
            }
            assertThat(pool.getReservedBytes()).isEqualTo(pressure.held());
        }
    }

    private static Expression function(String name, Symbol argument)
    {
        return FUNCTIONS.functionCallBuilder(name).addArgument(BIGINT, argument.toSymbolReference()).build();
    }

    // The columnar compiler does not support a call over a COALESCE
    private static Expression rowWiseCountPositive()
    {
        return FUNCTIONS.functionCallBuilder("count_positive")
                .addArgument(BIGINT, new Coalesce(VALUE.toSymbolReference(), UNUSED.toSymbolReference()))
                .build();
    }

    private static OperatorFactory filter(Expression predicate)
    {
        return FilterOperator.createOperatorFactory(1, ID, COMPILER, FUNCTIONS.getColumnarFilterCompiler(), TEST_SESSION, predicate, LAYOUT);
    }

    private static OperatorFactory project(Expression... expressions)
    {
        return ProjectOperator.createOperatorFactory(2, ID, COMPILER, FUNCTIONS.getPlannerContext(), TEST_SESSION, ImmutableList.copyOf(expressions), LAYOUT);
    }

    private static OperatorFactory project(Symbol input, Expression... expressions)
    {
        return ProjectOperator.createOperatorFactory(2, ID, COMPILER, FUNCTIONS.getPlannerContext(), TEST_SESSION, ImmutableList.copyOf(expressions), ImmutableMap.of(input, 0));
    }

    @Test
    void testRowConstructorAndFieldDereferenceNoDoubleCharge()
            throws Exception
    {
        Symbol a = new Symbol(BIGINT, "a");
        Symbol b = new Symbol(VARCHAR, "b");
        Symbol c = new Symbol(VARCHAR, "c");
        Map<Symbol, Integer> abcLayout = ImmutableMap.of(a, 0, b, 1, c, 2);
        var packFactory = ProjectOperator.createOperatorFactory(
                1,
                ID,
                COMPILER,
                FUNCTIONS.getPlannerContext(),
                TEST_SESSION,
                ImmutableList.of(
                        a.toSymbolReference(),
                        b.toSymbolReference(),
                        c.toSymbolReference(),
                        new Row(ImmutableList.of(b.toSymbolReference(), c.toSymbolReference())),
                        new Row(ImmutableList.of(b.toSymbolReference(), new Constant(BIGINT, 42L)))),
                abcLayout);

        Page abcPage = new Page(
                createLongSequenceBlock(0, 4),
                createStringsBlock("b0".repeat(128), "b1".repeat(128), "b2".repeat(128), "b3".repeat(128)),
                createStringsBlock("c0".repeat(128), "c1".repeat(128), "c2".repeat(128), "c3".repeat(128)));

        // Batch route: zero in-flight projection charge, exact 1x detach reservation, shared leaves.
        try (var project = bind(packFactory);
                var memory = sinkMemory()) {
            var state = memory.allocate("state");
            assertThat(project.process(fromPage(abcPage), output -> {
                assertThat(driver.getMemoryUsage()).isZero();
                Page detached = output.select(positionsRange(1, 3)).retainFinal(state, 0);
                RowBlock packed = (RowBlock) detached.getBlock(3);
                RowBlock withConst = (RowBlock) detached.getBlock(4);
                assertThat(packed.getFieldBlock(0)).isSameAs(detached.getBlock(1));
                assertThat(packed.getFieldBlock(1)).isSameAs(detached.getBlock(2));
                assertThat(withConst.getFieldBlock(0)).isSameAs(detached.getBlock(1));
                assertThat(BIGINT.getLong(withConst.getFieldBlock(1), 2)).isEqualTo(42L);
                long packedShell = packed.getRetainedSizeInBytes()
                        - packed.getFieldBlock(0).getRetainedSizeInBytes()
                        - packed.getFieldBlock(1).getRetainedSizeInBytes();
                long withConstShell = withConst.getRetainedSizeInBytes()
                        - withConst.getFieldBlock(0).getRetainedSizeInBytes()
                        - withConst.getFieldBlock(1).getRetainedSizeInBytes();
                long expectedReservation = Page.getInstanceSizeInBytes(5) +
                        detached.getBlock(0).getRetainedSizeInBytes() +
                        detached.getBlock(1).getRetainedSizeInBytes() +
                        detached.getBlock(2).getRetainedSizeInBytes() +
                        withConst.getFieldBlock(1).getRetainedSizeInBytes() +
                        packedShell +
                        withConstShell;
                assertThat(state.bytes()).isEqualTo(expectedReservation);
                assertThat(detached.getRetainedSizeInBytes()).isGreaterThan(expectedReservation);
                state.release();
                return true;
            })).isTrue();
        }

        // Detached copy (emitCopy): ROW fields must be independent from standalone b and c channels.
        var pagePackDelivered = new AtomicReference<Page>();
        var packDriver = task.addPipelineContext(1, true, true, false).addDriverContext();
        try (var scheduler = FairScheduler.newInstance(1)) {
            TestingExchangeDriver.submit(
                    scheduler,
                    packDriver,
                    new EndpointFactory<Source>(0, ID, "reader", _ -> output -> output.emitFinal(fromPage(abcPage))),
                    ImmutableList.of(packFactory),
                    new EndpointFactory<Sink>(2, ID, "page-sink", context -> input -> context.emitCopy(page -> {
                        pagePackDelivered.set(page);
                        return true;
                    }, input)),
                    () -> {}).awaitSuccess();
        }
        RowBlock pagePackedRow = (RowBlock) pagePackDelivered.get().getBlock(3);
        assertThat(pagePackedRow.getFieldBlock(0)).isNotSameAs(pagePackDelivered.get().getBlock(1));
        assertThat(pagePackedRow.getFieldBlock(1)).isNotSameAs(pagePackDelivered.get().getBlock(2));
        assertThat(packDriver.getMemoryUsage()).isZero();

        // r, r.b, r.c and nested r.inner.x
        RowType innerType = RowType.anonymous(ImmutableList.of(VARCHAR, BIGINT));
        RowType outerType = RowType.anonymous(ImmutableList.of(innerType, VARCHAR, BIGINT));
        Symbol r = new Symbol(outerType, "r");
        Map<Symbol, Integer> rLayout = ImmutableMap.of(r, 0);
        var extractFactory = ProjectOperator.createOperatorFactory(
                1,
                ID,
                COMPILER,
                FUNCTIONS.getPlannerContext(),
                TEST_SESSION,
                ImmutableList.of(
                        r.toSymbolReference(),
                        new FieldReference(r.toSymbolReference(), 1),
                        new FieldReference(r.toSymbolReference(), 2),
                        new FieldReference(new FieldReference(r.toSymbolReference(), 0), 0)),
                rLayout);
        RowBlock innerBlock = RowBlock.fromFieldBlocks(3, new Block[] {
                createStringsBlock("x0", "x1", "x2"),
                createLongSequenceBlock(100, 103),
        });
        RowBlock outerBlock = RowBlock.fromFieldBlocks(3, new Block[] {
                innerBlock,
                createStringsBlock("rb0".repeat(128), "rb1".repeat(128), "rb2".repeat(128)),
                createLongSequenceBlock(10, 13),
        });
        Page rPage = new Page(outerBlock);

        // Batch route: exact 1x detach reservation for r, r.b, r.c, r.inner.x
        try (var project = bind(extractFactory);
                var memory = sinkMemory()) {
            var state = memory.allocate("state");
            assertThat(project.process(fromPage(rPage), output -> {
                assertThat(driver.getMemoryUsage()).isZero();
                Page detached = output.retainFinal(state, 0);
                RowBlock detachedR = (RowBlock) detached.getBlock(0);
                assertThat(detached.getBlock(1)).isSameAs(detachedR.getFieldBlock(1));
                assertThat(detached.getBlock(2)).isSameAs(detachedR.getFieldBlock(2));
                assertThat(detached.getBlock(3)).isSameAs(((RowBlock) detachedR.getFieldBlock(0)).getFieldBlock(0));
                assertThat(state.bytes()).isEqualTo(Page.getInstanceSizeInBytes(4) + detachedR.getRetainedSizeInBytes());
                assertThat(detached.getRetainedSizeInBytes()).isGreaterThan(state.bytes());
                state.release();
                return true;
            })).isTrue();
        }

        // Detached copy (emitCopy): extracted fields must not share leaves with r.
        var pageExtractDelivered = new AtomicReference<Page>();
        var extractDriver = task.addPipelineContext(2, true, true, false).addDriverContext();
        try (var scheduler = FairScheduler.newInstance(1)) {
            TestingExchangeDriver.submit(
                    scheduler,
                    extractDriver,
                    new EndpointFactory<Source>(0, ID, "reader", _ -> output -> output.emitFinal(fromPage(rPage))),
                    ImmutableList.of(extractFactory),
                    new EndpointFactory<Sink>(2, ID, "page-sink", context -> input -> context.emitCopy(page -> {
                        pageExtractDelivered.set(page);
                        return true;
                    }, input)),
                    () -> {}).awaitSuccess();
        }
        RowBlock pageR = (RowBlock) pageExtractDelivered.get().getBlock(0);
        assertThat(pageExtractDelivered.get().getBlock(1)).isNotSameAs(pageR.getFieldBlock(1));
        assertThat(pageExtractDelivered.get().getBlock(2)).isNotSameAs(pageR.getFieldBlock(2));
        assertThat(pageExtractDelivered.get().getBlock(3)).isNotSameAs(((RowBlock) pageR.getFieldBlock(0)).getFieldBlock(0));
        assertThat(extractDriver.getMemoryUsage()).isZero();

        // Fallible expression inside ROW(...) must remain an owned eager leaf and fail before downstream selection.
        var divide = call(FUNCTIONS.resolveOperator(DIVIDE, ImmutableList.of(BIGINT, BIGINT)), new Constant(BIGINT, 20L), KEY.toSymbolReference());
        try (var project = bind(project(new Row(ImmutableList.of(divide, VALUE.toSymbolReference()))))) {
            assertTrinoExceptionThrownBy(() -> project.process(
                    fromPage(new Page(createLongsBlock(2, 0), createLongsBlock(10, 20))),
                    _ -> {
                        throw new AssertionError("fallible row must fail before output");
                    }))
                    .hasErrorCode(DIVISION_BY_ZERO);
            assertThat(driver.getMemoryUsage()).isZero();
        }
    }

    @Test
    void testWrappedRowFieldExtractionUnderListSelection()
            throws Exception
    {
        RowType rowType = RowType.anonymous(ImmutableList.of(VARCHAR, BIGINT));
        Symbol r = new Symbol(rowType, "r");
        Map<Symbol, Integer> layout = ImmutableMap.of(r, 0);
        var keptFactory = ProjectOperator.createOperatorFactory(
                1,
                ID,
                COMPILER,
                FUNCTIONS.getPlannerContext(),
                TEST_SESSION,
                ImmutableList.of(r.toSymbolReference(), new FieldReference(r.toSymbolReference(), 0)),
                layout);
        var droppedFactory = ProjectOperator.createOperatorFactory(
                2,
                ID,
                COMPILER,
                FUNCTIONS.getPlannerContext(),
                TEST_SESSION,
                ImmutableList.of(new FieldReference(r.toSymbolReference(), 0)),
                layout);

        Block dictRow = DictionaryBlock.create(5, RowBlock.fromFieldBlocks(3, new Block[] {
                createStringsBlock("unused", "alpha".repeat(64), "beta".repeat(64)),
                createLongSequenceBlock(10, 13),
        }), new int[] {0, 2, 1, 2, 1});
        Block rleRow = RunLengthEncodedBlock.create(RowBlock.fromFieldBlocks(1, new Block[] {
                createStringsBlock("only".repeat(64)),
                createLongsBlock(99),
        }), 5);
        int[] listSelection = {-1, 3, 2, 3, 1, -1};

        for (boolean isDictionary : new boolean[] {true, false}) {
            Page inputPage = new Page(isDictionary ? dictRow : rleRow);
            Block expectedStrings = isDictionary
                    ? createStringsBlock("beta".repeat(64), "alpha".repeat(64), "beta".repeat(64), "beta".repeat(64))
                    : createStringsBlock("only".repeat(64), "only".repeat(64), "only".repeat(64), "only".repeat(64));

            // Kept parent under a list selection: batch retainFinal shares the detached wrapped row and field.
            try (var project = bind(keptFactory);
                    var memory = sinkMemory()) {
                var state = memory.allocate("state");
                assertThat(project.process(fromPage(inputPage).select(positionsList(listSelection, 1, 4)), output -> {
                    assertThat(driver.getMemoryUsage()).isZero();
                    Page detached = output.retainFinal(state, 0);
                    assertBlockEquals(VARCHAR, detached.getBlock(1), expectedStrings);
                    if (isDictionary) {
                        DictionaryBlock detachedParent = (DictionaryBlock) detached.getBlock(0);
                        DictionaryBlock detachedField = (DictionaryBlock) detached.getBlock(1);
                        assertThat(detachedField.getRawIds()).isSameAs(detachedParent.getRawIds());
                        assertThat(detachedField.getDictionary()).isSameAs(((RowBlock) detachedParent.getDictionary()).getFieldBlock(0));
                        assertThat(state.bytes()).isEqualTo(
                                Page.getInstanceSizeInBytes(2) + detachedParent.getRetainedSizeInBytes() + instanceSize(DictionaryBlock.class));
                    }
                    else {
                        RunLengthEncodedBlock detachedParent = (RunLengthEncodedBlock) detached.getBlock(0);
                        RunLengthEncodedBlock detachedField = (RunLengthEncodedBlock) detached.getBlock(1);
                        assertThat(detachedField.getValue()).isSameAs(((RowBlock) detachedParent.getValue()).getFieldBlock(0));
                        assertThat(state.bytes()).isEqualTo(
                                Page.getInstanceSizeInBytes(2) + detachedParent.getRetainedSizeInBytes() + instanceSize(RunLengthEncodedBlock.class));
                    }
                    state.release();
                    return true;
                })).isTrue();
            }

            // Dropped parent under a list selection: hits copyDictionary for dictionary VARCHAR field.
            try (var project = bind(droppedFactory);
                    var memory = sinkMemory()) {
                var state = memory.allocate("state");
                assertThat(project.process(fromPage(inputPage).select(positionsList(listSelection, 1, 4)), output -> {
                    assertThat(driver.getMemoryUsage()).isZero();
                    Page detached = output.retainFinal(state, 0);
                    assertBlockEquals(VARCHAR, detached.getBlock(0), expectedStrings);
                    if (isDictionary) {
                        DictionaryBlock compacted = (DictionaryBlock) detached.getBlock(0);
                        assertThat(compacted.getDictionary().getPositionCount()).isEqualTo(2);
                    }
                    else {
                        assertThat(detached.getBlock(0)).isInstanceOf(RunLengthEncodedBlock.class);
                    }
                    assertThat(state.bytes()).isEqualTo(detached.getRetainedSizeInBytes());
                    state.release();
                    return true;
                })).isTrue();
            }
        }
    }

    private OperatorMemory sinkMemory()
    {
        int id = driver.getV2Accounting() == null ? 0 : driver.getV2Accounting().operators().size();
        return OperatorMemory.create(V2DriverHarness.executionContext(driver, id, ID, "sink", new DriverControl()
        {
            @Override
            public void checkpoint() {}

            @Override
            public void await(ListenableFuture<?> future, BlockedReason reason)
            {
                getDone(future);
            }

            @Override
            public void observe(ListenableFuture<?> future) {}
        }));
    }

    private Operator bind(OperatorFactory factory)
    {
        int id = driver.getV2Accounting() == null ? 0 : driver.getV2Accounting().operators().size();
        return factory.createOperator(V2DriverHarness.executionContext(driver, id, ID, factory.name(), new DriverControl()
        {
            @Override
            public void checkpoint() {}

            @Override
            public void await(ListenableFuture<?> future, BlockedReason reason)
            {
                if (reason == MEMORY) {
                    memoryWaits.add(driver.getMemoryUsage());
                }
                getDone(future);
            }

            @Override
            public void observe(ListenableFuture<?> future)
            {
                throw new AssertionError("unexpected observation");
            }
        }));
    }

    private static final class Counts
    {
        private int predicates;
        private int values;
        private int sequence;
    }

    public static final class Functions
    {
        private Functions() {}

        @ScalarFunction(value = "count_positive", neverFails = true)
        @SqlType(StandardTypes.BOOLEAN)
        public static boolean countPositive(@SqlType(StandardTypes.BIGINT) long value)
        {
            COUNTS.get().predicates++;
            return value > 0;
        }

        @ScalarFunction(value = "count_value", neverFails = true)
        @SqlType(StandardTypes.BIGINT)
        public static long countValue(@SqlType(StandardTypes.BIGINT) long value)
        {
            COUNTS.get().values++;
            return value;
        }

        @ScalarFunction(value = "next_value", deterministic = false, neverFails = true)
        @SqlType(StandardTypes.BIGINT)
        public static long nextValue(@SqlType(StandardTypes.BIGINT) long value)
        {
            return ++COUNTS.get().sequence;
        }
    }
}
