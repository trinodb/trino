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
import com.google.common.util.concurrent.SettableFuture;
import io.airlift.units.DataSize;
import io.trino.execution.executor.scheduler.FairScheduler;
import io.trino.operator.OperatorContext;
import io.trino.operator.TaskContext;
import io.trino.operator.unnest.UnnestOperator.UnnestOperatorFactory;
import io.trino.spi.Page;
import io.trino.spi.block.ArrayBlock;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.MapBlock;
import io.trino.spi.block.RowBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.sql.planner.plan.PlanNodeId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.concurrent.MoreFutures.getFutureValue;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static io.airlift.slice.SizeOf.sizeOfLongArray;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.RowPagesBuilder.rowPagesBuilder;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.block.BlockAssertions.createLongSequenceBlock;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.execution.SplitRunner.BlockedReason.MEMORY;
import static io.trino.execution.SplitRunner.BlockedReason.OUTPUT;
import static io.trino.execution.v2.TestingBatches.collectPages;
import static io.trino.execution.v2.V2DriverHarness.v2TaskContext;
import static io.trino.operator.OperatorAssertion.toPages;
import static io.trino.operator.PageAssertions.assertPagesEqual;
import static io.trino.operator.project.SelectedPositions.positionsList;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.RowType.anonymousRow;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static io.trino.util.StructuralTestUtil.arrayBlockOf;
import static io.trino.util.StructuralTestUtil.sqlMapOf;
import static java.util.Arrays.fill;
import static java.util.Collections.nCopies;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.params.provider.Arguments.arguments;

@Timeout(30)
final class TestV2UnnestOperator
{
    private static final PlanNodeId ID = new PlanNodeId("unnest");
    private static final ArrayType ARRAY = new ArrayType(BIGINT);

    private final FairScheduler scheduler = FairScheduler.newInstance(1);
    private final ScheduledExecutorService executor = newSingleThreadScheduledExecutor(daemonThreadsNamed("test-unnest-%s"));
    private final TaskContext task = v2TaskContext(directExecutor(), executor, TEST_SESSION, DataSize.of(8, MEGABYTE));

    @AfterEach
    void tearDown()
    {
        scheduler.close();
        executor.shutdownNow();
        assertThat(task.getMemoryReservation().toBytes()).isZero();
        assertThat(task.getQueryContext().getMemoryPool().getReservedBytes()).isZero();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testReplicatedChannels(boolean withOrdinality)
            throws Exception
    {
        var input = rowPagesBuilder(BIGINT, ARRAY, VARCHAR)
                .row(1L, null, "null array")
                .row(2L, arrayBlockOf(BIGINT), "empty")
                .pageBreak()
                .row(3L, arrayBlockOf(BIGINT, 10L, null, 12L), "a")
                .row(4L, arrayBlockOf(BIGINT), "b")
                .row(5L, arrayBlockOf(BIGINT, 13L), null)
                .pageBreak()
                .row(6L, arrayBlockOf(BIGINT, 14L), "c")
                .build();
        var pages = compareWithStock(input, ImmutableList.of(2, 0, 2, 1), withOrdinality);
        assertThat(pages).extracting(Page::getPositionCount).containsExactly(4, 1);
        assertThat(pages.getFirst().getBlock(4).isNull(1)).isTrue();
        assertThat(BIGINT.getLong(pages.getFirst().getBlock(1), 3)).isEqualTo(5);
        if (withOrdinality) {
            assertThat(BIGINT.getLong(pages.getFirst().getBlock(5), 2)).isEqualTo(3);
            assertThat(BIGINT.getLong(pages.getFirst().getBlock(5), 3)).isOne();
            assertThat(BIGINT.getLong(pages.getLast().getBlock(5), 0)).isOne();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testBatchBoundaries(boolean withOrdinality)
            throws Exception
    {
        // The empty position preceding an oversized array must advance the replicated channel.
        var arrays = ArrayBlock.fromElementBlock(6, Optional.empty(), new int[] {0, 3, 3, 1503, 2502, 2503, 2505}, createLongSequenceBlock(0, 2505));
        var input = new Page(createLongSequenceBlock(0, 6), arrays).getRegion(1, 5);
        var pages = compareWithStock(ImmutableList.of(input.getRegion(0, 0), input), ImmutableList.of(0), withOrdinality);
        assertThat(pages).extracting(Page::getPositionCount).containsExactly(1500, 999, 3);
        assertThat(BIGINT.getLong(pages.getFirst().getBlock(0), 0)).isEqualTo(2);
        assertThat(BIGINT.getLong(pages.getFirst().getBlock(1), 0)).isEqualTo(3);
        if (withOrdinality) {
            assertThat(BIGINT.getLong(pages.getFirst().getBlock(2), 1499)).isEqualTo(1500);
            assertThat(BIGINT.getLong(pages.getLast().getBlock(2), 1)).isOne();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testEncodedInputsWithoutReplicatedChannels(boolean withOrdinality)
            throws Exception
    {
        var elements = DictionaryBlock.create(4, createLongsBlock(10L, null, 20L), new int[] {0, 2, 1, 2});
        var arrays = ArrayBlock.fromElementBlock(3, Optional.empty(), new int[] {0, 1, 1, 4}, elements);
        var dictionary = DictionaryBlock.create(4, arrays, new int[] {2, 0, 1, 2});
        var repeated = RunLengthEncodedBlock.create(arrays.getRegion(2, 1), 4);
        var keys = createLongSequenceBlock(0, 4);
        var pages = compareWithStock(ImmutableList.of(new Page(keys, dictionary), new Page(keys, repeated)), ImmutableList.of(), withOrdinality);
        assertThat(pages).extracting(Page::getPositionCount).containsExactly(7, 12);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testSharedReplicatedIndexAndExactCharge(boolean withOrdinality)
            throws Exception
    {
        var values = (LongArrayBlock) createLongSequenceBlock(100, 100 + 50_000);
        // Flat array input (contiguous elements, 0 element-index charge) and multi-row dictionary array input (indexed elements).
        var flatArrays = ArrayBlock.fromElementBlock(3, Optional.empty(), new int[] {0, 2, 2, 5}, values);
        var flatInput = new Page(createLongSequenceBlock(0, 3), flatArrays, createLongSequenceBlock(10, 13));
        var dictArrays = DictionaryBlock.create(3, flatArrays, new int[] {2, 0, 1});
        var dictInput = new Page(createLongSequenceBlock(0, 3), dictArrays, createLongSequenceBlock(10, 13));
        long[] inputBytes = {flatInput.getRetainedSizeInBytes(), dictInput.getRetainedSizeInBytes()};
        boolean[] contiguous = {true, false};
        var pool = task.getQueryContext().getMemoryPool();
        int[] channels = withOrdinality ? new int[] {0, 1, 2, 3} : new int[] {0, 1, 2};
        var delivered = new AtomicInteger();

        var sink = new EndpointFactory<Sink>(2, ID, "sink", _ -> batch -> {
            int index = delivered.getAndIncrement();
            int count = batch.positionCount();
            assertThat(count).isEqualTo(5);
            assertThat(pool.getReservedBytes()).isEqualTo(inputBytes[index] + unnestBytes(3, count, true, contiguous[index], withOrdinality));
            Block[] blocks = batch.blocks(channels);
            // Both distinct replicated columns share one index array.
            var firstReplicated = (DictionaryBlock) blocks[0];
            var secondReplicated = (DictionaryBlock) blocks[1];
            assertThat(firstReplicated.getRawIds()).isSameAs(secondReplicated.getRawIds());
            // Elements borrow the underlying array values without copying.
            LongArrayBlock elementValues = (LongArrayBlock) blocks[2].getUnderlyingValueBlock();
            assertThat(elementValues.getRawValues()).isSameAs(values.getRawValues());
            if (contiguous[index]) {
                assertThat(blocks[2]).isInstanceOf(LongArrayBlock.class);
            }
            return true;
        });

        var run = submit(ImmutableList.of(flatInput, dictInput), ImmutableList.of(0, 2), withOrdinality, sink);
        run.awaitSuccess();
        assertThat(delivered).hasValue(2);
        assertThat(run.driver().getOperatorStats().get(1).getOutputPositions()).isEqualTo(10);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testBorrowedElementsNeverNarrowed(boolean dictionary)
            throws Exception
    {
        long[] rawValues = {10L, 20L, 30L, 40L};
        ArrayBlock baseArrays = ArrayBlock.fromElementBlock(4, Optional.empty(), new int[] {0, 1, 2, 3, 4}, new LongArrayBlock(4, Optional.empty(), rawValues));
        Block arrays = dictionary ? DictionaryBlock.create(4, baseArrays, new int[] {0, 1, 2, 3}) : baseArrays;
        var keys = createLongSequenceBlock(0, 4);
        var narrowCalls = new AtomicInteger();

        // Simulate a connector that invalidates pre-narrow array buffers if trySelect runs.
        var source = new EndpointFactory<Source>(0, ID, "source", _ -> output -> {
            Batch batch = Batch.source(
                    4,
                    2,
                    _ -> {
                        narrowCalls.incrementAndGet();
                        fill(rawValues, -1L);
                        return true;
                    },
                    channel -> channel == 0 ? keys : arrays);
            try {
                output.emitFinal(batch);
            }
            finally {
                batch.release();
            }
        });

        var unnest = UnnestOperator.createOperatorFactory(1, ID, ImmutableList.of(0), 1, false);
        // Downstream strictly-increasing selection with emitFinal would trigger Reader.narrow if unnest used emitFinal.
        var select = new OperatorFactory(2, ID, "select", _ -> (input, output) -> output.emitFinal(input.select(positionsList(new int[] {1, 3}, 0, 2))));
        var retained = new ArrayList<Page>();
        var sink = new EndpointFactory<Sink>(3, ID, "sink", context -> {
            var memory = OperatorMemory.create(context);
            var allocation = memory.allocate("retained");
            return new Sink()
            {
                @Override
                public boolean emit(Batch batch)
                {
                    retained.add(batch.retainFinal(allocation, 0));
                    allocation.set(0);
                    return true;
                }

                @Override
                public void close()
                {
                    memory.close();
                }
            };
        });

        var driver = task.addPipelineContext(0, true, true, false).addDriverContext();
        TestingExchangeDriver.submit(scheduler, driver, source, ImmutableList.of(unnest, select), sink, () -> {
            source.close();
            sink.close();
        }).awaitSuccess();

        assertThat(narrowCalls).hasValue(0);
        // Mutating the source array after delivery must not affect the detached page.
        fill(rawValues, -2L);
        assertThat(retained).hasSize(1);
        Page page = retained.getFirst();
        assertThat(page.getPositionCount()).isEqualTo(2);
        assertThat(BIGINT.getLong(page.getBlock(0), 0)).isEqualTo(1L);
        assertThat(BIGINT.getLong(page.getBlock(0), 1)).isEqualTo(3L);
        assertThat(BIGINT.getLong(page.getBlock(1), 0)).isEqualTo(20L);
        assertThat(BIGINT.getLong(page.getBlock(1), 1)).isEqualTo(40L);
    }

    private List<Page> compareWithStock(List<Page> input, List<Integer> replicateChannels, boolean withOrdinality)
            throws Exception
    {
        List<Type> types = ImmutableList.of(BIGINT, ARRAY, VARCHAR);
        var replicateTypes = replicateChannels.stream().map(types::get).collect(toImmutableList());
        var stock = new UnnestOperatorFactory(0, ID, replicateChannels, replicateTypes, ImmutableList.of(1), ImmutableList.of(ARRAY), withOrdinality, false);
        var driver = task.addPipelineContext(1, true, true, false).addDriverContext();
        List<Page> expected;
        try {
            expected = toPages(stock, driver, input);
        }
        finally {
            driver.getOperatorContexts().forEach(OperatorContext::destroy);
        }

        var actual = new ArrayList<Page>();
        submit(input, replicateChannels, withOrdinality, new EndpointFactory<>(2, ID, "collect", _ -> collectPages(actual))).awaitSuccess();
        var outputTypes = ImmutableList.<Type>builder().addAll(replicateTypes).add(BIGINT);
        if (withOrdinality) {
            outputTypes.add(BIGINT);
        }
        assertPagesEqual(outputTypes.build(), actual, expected);
        return actual;
    }

    enum Outcome
    {
        FINISH,
        STOP,
        FAILURE,
        CANCEL_MEMORY,
        CANCEL_OUTPUT,
    }

    static Stream<Arguments> deliveryCases()
    {
        return Arrays.stream(Outcome.values()).flatMap(outcome -> Stream.of(arguments(outcome, false), arguments(outcome, true)));
    }

    @ParameterizedTest
    @MethodSource("deliveryCases")
    void testDeliveryBetweenBatches(Outcome outcome, boolean withOrdinality)
            throws Exception
    {
        // A small visible region over a large array makes a second charge for the backing visible.
        var values = (LongArrayBlock) createLongSequenceBlock(0, 100_000);
        var arrays = ArrayBlock.fromElementBlock(3, Optional.empty(), new int[] {0, 8, 1008, 1012}, values);
        var input = new Page(createLongSequenceBlock(0, 4), DictionaryBlock.create(4, arrays, new int[] {0, 1, 2, 0}));
        long inputBytes = input.getRetainedSizeInBytes();
        var pool = task.getQueryContext().getMemoryPool();
        var pressure = task.aggregateUserMemoryContext().newLocalMemoryContext("pressure");
        var credit = SettableFuture.<Void>create();
        var deliveredPositions = new ArrayList<Integer>();
        var finished = new AtomicBoolean();
        var bytesAtClose = new AtomicLong(-1);
        int[] channels = withOrdinality ? new int[] {0, 1, 2, 3} : new int[] {0, 1, 2};
        var sink = new EndpointFactory<Sink>(2, ID, "sink", context -> new Sink()
        {
            @Override
            public boolean emit(Batch batch)
            {
                int count = batch.positionCount();
                int batchIndex = deliveredPositions.size() % 3;
                boolean contiguous = batchIndex < 2;
                deliveredPositions.add(count);
                assertThat(pool.getReservedBytes()).isEqualTo(inputBytes + unnestBytes(4, count, true, contiguous, withOrdinality));
                Block[] blocks = batch.blocks(channels);
                assertThat(((DictionaryBlock) blocks[0]).getRawIds()).isSameAs(((DictionaryBlock) blocks[1]).getRawIds());
                assertThat(((LongArrayBlock) blocks[2].getUnderlyingValueBlock()).getRawValues()).isSameAs(values.getRawValues());
                if (deliveredPositions.size() == 1) {
                    // Only the first batch fits. The next one needs more replicated ids and ordinals.
                    assertThat(pressure.trySetBytes(pool.getFreeBytes() - 1)).isTrue();
                }
                if (deliveredPositions.size() == 2) {
                    context.await(credit, OUTPUT);
                    return outcome != Outcome.STOP;
                }
                return true;
            }

            @Override
            public void finish()
            {
                finished.set(true);
            }

            @Override
            public void close()
            {
                bytesAtClose.set(pool.getReservedBytes() - pressure.getBytes());
            }
        });

        try {
            var run = submit(ImmutableList.of(input, input), ImmutableList.of(0, 0), withOrdinality, sink);
            run.assertBlocked(MEMORY);
            assertThat(deliveredPositions).hasSize(1);
            var operators = run.driver().getV2Accounting().operators();
            long secondBytes = run.driver().getMemoryUsage() - inputBytes;
            assertThat(operators.getFirst().operatorMemory().primarySlotBytesOpaque()).isEqualTo(inputBytes);
            assertThat(pool.getReservedBytes()).isEqualTo(pressure.getBytes() + inputBytes + secondBytes);
            if (outcome != Outcome.CANCEL_MEMORY) {
                assertThat(pressure.trySetBytes(0)).isTrue();
                run.assertBlocked(OUTPUT);
                assertThat(deliveredPositions).containsExactly(8, 1000);
                assertThat(secondBytes).isEqualTo(unnestBytes(4, 1000, true, true, withOrdinality));
                assertThat(pool.getReservedBytes()).isEqualTo(inputBytes + secondBytes);
            }

            switch (outcome) {
                case FINISH, STOP -> {
                    credit.set(null);
                    run.awaitSuccess();
                }
                case FAILURE -> {
                    var failure = new IllegalStateException("delivery failed");
                    credit.setException(failure);
                    assertThatThrownBy(() -> getFutureValue(run.done())).isSameAs(failure);
                }
                case CANCEL_MEMORY, CANCEL_OUTPUT -> {
                    run.owner().get(10, SECONDS).cancel();
                    assertThatThrownBy(() -> run.done().get(10, SECONDS)).hasCauseInstanceOf(CancellationException.class);
                }
            }
            assertThat(finished.get()).isEqualTo(outcome == Outcome.FINISH);
            assertThat(deliveredPositions).hasSize(switch (outcome) {
                case FINISH -> 6;
                case CANCEL_MEMORY -> 1;
                case STOP, FAILURE, CANCEL_OUTPUT -> 2;
            });
            assertThat(operators.get(1).toOperatorStats().getInputPositions()).isEqualTo(outcome == Outcome.FINISH ? 8 : 4);
            assertThat(bytesAtClose.get()).isZero();
            assertThat(run.driver().getMemoryUsage()).isZero();
        }
        finally {
            pressure.close();
        }
    }

    private static long unnestBytes(int inputPositions, int outputPositions, boolean replicated, boolean contiguousElements, boolean withOrdinality)
    {
        long bytes = sizeOfIntArray(inputPositions);
        if (replicated) {
            bytes += sizeOfIntArray(outputPositions);
        }
        if (!contiguousElements) {
            bytes += sizeOfIntArray(outputPositions);
        }
        if (withOrdinality) {
            bytes += instanceSize(LongArrayBlock.class) + sizeOfLongArray(outputPositions);
        }
        return bytes;
    }

    @ParameterizedTest
    @CsvSource({"false, false", "true, false", "false, true", "true, true"})
    void testGeneralStockParity(boolean withOrdinality, boolean outer)
            throws Exception
    {
        MapType mapType = new MapType(VARCHAR, DOUBLE, TESTING_TYPE_MANAGER.getTypeOperators());
        RowType rowType = anonymousRow(BIGINT, VARCHAR);
        ArrayType arrayOfRows = new ArrayType(rowType);
        ArrayType nestedArray = new ArrayType(ARRAY);
        List<Type> inputTypes = ImmutableList.of(BIGINT, ARRAY, mapType, arrayOfRows, nestedArray);

        List<Page> input = rowPagesBuilder(inputTypes)
                .row(1L, null, null, null, null)
                .row(2L, arrayBlockOf(BIGINT), sqlMapOf(VARCHAR, DOUBLE, ImmutableMap.of()), arrayBlockOf(rowType), arrayBlockOf(ARRAY))
                .pageBreak()
                .row(
                        3L,
                        arrayBlockOf(BIGINT, 10L, null, 30L),
                        sqlMapOf(VARCHAR, DOUBLE, ImmutableMap.of("k1", 1.5)),
                        arrayBlockOf(rowType, ImmutableList.of(100L, "r1"), null),
                        arrayBlockOf(ARRAY, ImmutableList.of(1L, 2L), ImmutableList.of(), null))
                .row(4L, arrayBlockOf(BIGINT), null, arrayBlockOf(rowType), null)
                .row(
                        5L,
                        arrayBlockOf(BIGINT, 50L),
                        sqlMapOf(VARCHAR, DOUBLE, ImmutableMap.of("k2", 2.5, "k3", 3.5)),
                        null,
                        arrayBlockOf(ARRAY, ImmutableList.of(9L)))
                .build();

        List<Page> pages = compareGeneralWithStock(
                input,
                inputTypes,
                ImmutableList.of(0),
                ImmutableList.of(1, 2, 3, 4),
                withOrdinality,
                outer);
        if (outer) {
            assertThat(pages).extracting(Page::getPositionCount).containsExactly(2, 6);
            if (withOrdinality) {
                // First page has two empty/null outer-padded rows with NULL ordinality.
                assertThat(pages.getFirst().getBlock(7).isNull(0)).isTrue();
                assertThat(pages.getFirst().getBlock(7).isNull(1)).isTrue();
                // Row 4 in the second page is outer-padded with NULL ordinality at index 3.
                assertThat(pages.getLast().getBlock(7).isNull(3)).isTrue();
                assertThat(BIGINT.getLong(pages.getLast().getBlock(7), 2)).isEqualTo(3L);
                assertThat(BIGINT.getLong(pages.getLast().getBlock(7), 4)).isOne();
            }
        }
        else {
            assertThat(pages).extracting(Page::getPositionCount).containsExactly(5);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testGeneralEncodedInputsRepeatedChannelAndBoundaries(boolean outer)
            throws Exception
    {
        MapType mapType = new MapType(BIGINT, VARCHAR, TESTING_TYPE_MANAGER.getTypeOperators());
        RowType rowType = anonymousRow(BIGINT, VARCHAR);
        ArrayType arrayOfRows = new ArrayType(rowType);
        List<Type> inputTypes = ImmutableList.of(ARRAY, mapType, arrayOfRows);

        Block rowElements = RowBlock.fromNotNullSuppressedFieldBlocks(
                4,
                Optional.of(new long[] {0b1011L}),
                new Block[] {createLongsBlock(1L, 2L, null, 4L), createStringsBlock("a", "b", null, "d")});
        ArrayBlock baseRows = ArrayBlock.fromElementBlock(3, Optional.empty(), new int[] {0, 2, 2, 4}, DictionaryBlock.create(4, rowElements, new int[] {0, 1, 2, 3}));
        // Sliced ArrayBlock (offsetBase > 0) wrapped in DictionaryBlock and RunLengthEncodedBlock
        Block dictRows = DictionaryBlock.create(4, baseRows.getRegion(1, 2), new int[] {1, 0, 1, 0});
        Block rleRows = RunLengthEncodedBlock.create(baseRows.getRegion(1, 1), 4);

        ArrayBlock largeArray = ArrayBlock.fromElementBlock(
                4,
                Optional.empty(),
                new int[] {0, 1, 1, 1002, 1004},
                createLongSequenceBlock(0, 1004));
        Page mapsPage = rowPagesBuilder(mapType)
                .row(sqlMapOf(BIGINT, VARCHAR, ImmutableMap.of(10L, "x")))
                .row((Object) null)
                .row(sqlMapOf(BIGINT, VARCHAR, ImmutableMap.of(20L, "y", 30L, "z")))
                .row(sqlMapOf(BIGINT, VARCHAR, ImmutableMap.of()))
                .build().getFirst();
        Block dictMaps = DictionaryBlock.create(4, mapsPage.getBlock(0), new int[] {2, 1, 0, 3});

        // Repeated unnest channel (0, 0) plus dictionary map and encoded array-of-rows, with zero replicated channels.
        List<Page> input = ImmutableList.of(
                new Page(largeArray, dictMaps, dictRows),
                new Page(DictionaryBlock.create(4, largeArray, new int[] {1, 3, 1, 0}), mapsPage.getBlock(0), rleRows));
        compareGeneralWithStock(input, inputTypes, ImmutableList.of(), ImmutableList.of(0, 0, 1, 2), true, outer);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testGeneralBorrowedElementsNeverNarrowed(boolean outer)
            throws Exception
    {
        long[] arrayValues = {10L, 20L, 30L, 40L};
        ArrayBlock arrays = ArrayBlock.fromElementBlock(3, Optional.empty(), new int[] {0, 2, 2, 4}, new LongArrayBlock(4, Optional.empty(), arrayValues));
        MapType mapType = new MapType(BIGINT, BIGINT, TESTING_TYPE_MANAGER.getTypeOperators());
        long[] mapKeys = {100L, 200L};
        long[] mapValues = {1000L, 2000L};
        MapBlock maps = mapType.createBlockFromKeyValue(Optional.empty(), new int[] {0, 1, 1, 2}, new LongArrayBlock(2, Optional.empty(), mapKeys), new LongArrayBlock(2, Optional.empty(), mapValues));
        Block keys = createLongSequenceBlock(0, 3);
        var narrowCalls = new AtomicInteger();

        var source = new EndpointFactory<Source>(0, ID, "source", _ -> output -> {
            Batch batch = Batch.source(
                    3,
                    3,
                    _ -> {
                        narrowCalls.incrementAndGet();
                        fill(arrayValues, -1L);
                        fill(mapKeys, -1L);
                        return true;
                    },
                    channel -> switch (channel) {
                        case 0 -> keys;
                        case 1 -> arrays;
                        default -> maps;
                    });
            try {
                output.emitFinal(batch);
            }
            finally {
                batch.release();
            }
        });

        var unnest = UnnestOperator.createOperatorFactory(1, ID, ImmutableList.of(0), ImmutableList.of(1, 2), ImmutableList.of(ARRAY, mapType), true, outer);
        var select = new OperatorFactory(2, ID, "select", _ -> (input, output) -> output.emitFinal(input.select(positionsList(new int[] {0, 2}, 0, 2))));
        var retained = new ArrayList<Page>();
        var sink = new EndpointFactory<Sink>(3, ID, "sink", context -> {
            var memory = OperatorMemory.create(context);
            var allocation = memory.allocate("retained");
            return new Sink()
            {
                @Override
                public boolean emit(Batch batch)
                {
                    retained.add(batch.retainFinal(allocation, 0));
                    allocation.set(0);
                    return true;
                }

                @Override
                public void close()
                {
                    memory.close();
                }
            };
        });

        var driver = task.addPipelineContext(0, true, true, false).addDriverContext();
        TestingExchangeDriver.submit(scheduler, driver, source, ImmutableList.of(unnest, select), sink, () -> {
            source.close();
            sink.close();
        }).awaitSuccess();

        assertThat(narrowCalls).hasValue(0);
        fill(arrayValues, -2L);
        fill(mapKeys, -2L);
        fill(mapValues, -2L);
        Page page = retained.getFirst();
        assertThat(page.getPositionCount()).isEqualTo(2);
        assertThat(BIGINT.getLong(page.getBlock(1), 0)).isEqualTo(10L);
        assertThat(BIGINT.getLong(page.getBlock(2), 0)).isEqualTo(100L);
        if (outer) {
            // Row index 2 is the outer-padded empty row
            assertThat(BIGINT.getLong(page.getBlock(0), 1)).isOne();
            assertThat(page.getBlock(1).isNull(1)).isTrue();
            assertThat(page.getBlock(4).isNull(1)).isTrue();
        }
        else {
            assertThat(BIGINT.getLong(page.getBlock(0), 1)).isEqualTo(2L);
            assertThat(BIGINT.getLong(page.getBlock(1), 1)).isEqualTo(30L);
            assertThat(BIGINT.getLong(page.getBlock(2), 1)).isEqualTo(200L);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testGeneralMemoryPressureAndCancellation(boolean cancel)
            throws Exception
    {
        ArrayType varcharArray = new ArrayType(VARCHAR);
        Page input = rowPagesBuilder(BIGINT, ARRAY, varcharArray)
                .row(1L, arrayBlockOf(BIGINT, nCopies(1000, 1L).toArray()), arrayBlockOf(VARCHAR, "a"))
                .row(2L, arrayBlockOf(BIGINT, nCopies(1000, 2L).toArray()), arrayBlockOf(VARCHAR, nCopies(10, "x".repeat(64)).toArray()))
                .build().getFirst();
        var pool = task.getQueryContext().getMemoryPool();
        var pressure = task.aggregateUserMemoryContext().newLocalMemoryContext("pressure");
        var delivered = new AtomicInteger();
        var sink = new EndpointFactory<Sink>(2, ID, "sink", _ -> _ -> {
            if (delivered.incrementAndGet() == 1) {
                assertThat(pressure.trySetBytes(pool.getFreeBytes() - 1)).isTrue();
            }
            return true;
        });

        try {
            var driver = task.addPipelineContext(0, true, true, false).addDriverContext();
            var source = ValuesSource.createOperatorFactory(0, ID, ImmutableList.of(input));
            var operator = UnnestOperator.createOperatorFactory(1, ID, ImmutableList.of(0), ImmutableList.of(1, 2), ImmutableList.of(ARRAY, varcharArray), true, true);
            var run = TestingExchangeDriver.submit(scheduler, driver, source, ImmutableList.of(operator), sink, () -> {
                source.close();
                sink.close();
            });
            run.assertBlocked(MEMORY);
            assertThat(delivered).hasValue(1);
            if (cancel) {
                run.owner().get(10, SECONDS).cancel();
                assertThatThrownBy(() -> run.done().get(10, SECONDS)).hasCauseInstanceOf(CancellationException.class);
            }
            else {
                assertThat(pressure.trySetBytes(0)).isTrue();
                run.awaitSuccess();
                assertThat(delivered).hasValue(2);
            }
            assertThat(run.driver().getMemoryUsage()).isZero();
        }
        finally {
            pressure.close();
        }
    }

    private List<Page> compareGeneralWithStock(
            List<Page> input,
            List<Type> inputTypes,
            List<Integer> replicateChannels,
            List<Integer> unnestChannels,
            boolean withOrdinality,
            boolean outer)
            throws Exception
    {
        List<Type> replicateTypes = replicateChannels.stream().map(inputTypes::get).collect(toImmutableList());
        List<Type> unnestTypes = unnestChannels.stream().map(inputTypes::get).collect(toImmutableList());
        var stock = new UnnestOperatorFactory(0, ID, replicateChannels, replicateTypes, unnestChannels, unnestTypes, withOrdinality, outer);
        var stockDriver = task.addPipelineContext(1, true, true, false).addDriverContext();
        List<Page> expected;
        try {
            expected = toPages(stock, stockDriver, input);
        }
        finally {
            stockDriver.getOperatorContexts().forEach(OperatorContext::destroy);
        }

        var actual = new ArrayList<Page>();
        var driver = task.addPipelineContext(0, true, true, false).addDriverContext();
        var source = ValuesSource.createOperatorFactory(0, ID, input);
        var operator = UnnestOperator.createOperatorFactory(1, ID, replicateChannels, unnestChannels, unnestTypes, withOrdinality, outer);
        var sink = new EndpointFactory<Sink>(2, ID, "collect", _ -> collectPages(actual));
        TestingExchangeDriver.submit(scheduler, driver, source, ImmutableList.of(operator), sink, () -> {
            source.close();
            sink.close();
        }).awaitSuccess();

        ImmutableList.Builder<Type> outputTypes = ImmutableList.<Type>builder().addAll(replicateTypes);
        for (Type unnestType : unnestTypes) {
            if (unnestType instanceof ArrayType array) {
                if (array.getElementType() instanceof RowType row) {
                    row.getFields().forEach(field -> outputTypes.add(field.getType()));
                }
                else {
                    outputTypes.add(array.getElementType());
                }
            }
            else if (unnestType instanceof MapType map) {
                outputTypes.add(map.getKeyType(), map.getValueType());
            }
        }
        if (withOrdinality) {
            outputTypes.add(BIGINT);
        }
        assertPagesEqual(outputTypes.build(), actual, expected);
        return actual;
    }

    private TestingExchangeDriver submit(List<Page> input, List<Integer> replicateChannels, boolean withOrdinality, EndpointFactory<Sink> sink)
    {
        var driver = task.addPipelineContext(0, true, true, false).addDriverContext();
        var source = ValuesSource.createOperatorFactory(0, ID, input);
        var operator = UnnestOperator.createOperatorFactory(1, ID, replicateChannels, 1, withOrdinality);
        return TestingExchangeDriver.submit(scheduler, driver, source, ImmutableList.of(operator), sink, () -> {
            source.close();
            sink.close();
        });
    }
}
