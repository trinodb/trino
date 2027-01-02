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
import com.google.common.util.concurrent.SettableFuture;
import io.airlift.slice.Slice;
import io.airlift.units.DataSize;
import io.trino.execution.executor.scheduler.FairScheduler;
import io.trino.operator.FlatHashStrategyCompiler;
import io.trino.operator.NullSafeHashCompiler;
import io.trino.operator.TaskContext;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.IntArrayBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.planner.plan.PlanNodeId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.ref.WeakReference;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static io.airlift.slice.SizeOf.sizeOfLongArray;
import static io.airlift.slice.Slices.utf8Slice;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.RowPagesBuilder.rowPagesBuilder;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.block.BlockAssertions.createIntsBlock;
import static io.trino.block.BlockAssertions.createLongRepeatBlock;
import static io.trino.block.BlockAssertions.createLongSequenceBlock;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.execution.SplitRunner.BlockedReason.MEMORY;
import static io.trino.execution.SplitRunner.BlockedReason.OUTPUT;
import static io.trino.execution.v2.TestingBatches.batchOf;
import static io.trino.execution.v2.TestingBatches.collectPages;
import static io.trino.execution.v2.TestingBatches.copy;
import static io.trino.execution.v2.TestingBatches.fromPage;
import static io.trino.operator.OperatorAssertion.toMaterializedResult;
import static io.trino.operator.PageAssertions.assertPageEquals;
import static io.trino.operator.PageAssertions.assertSameDataInOrder;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Timeout(30)
final class TestV2RowNumberOperator
{
    private static final FlatHashStrategyCompiler HASH_COMPILER = new FlatHashStrategyCompiler(new TypeOperators(), new NullSafeHashCompiler(new TypeOperators()));
    private static final OperatorFactory ROW_NUMBER = RowNumberOperator.createOperatorFactory(2, new PlanNodeId("row_number"), ImmutableList.of(), ImmutableList.of(), Optional.empty(), HASH_COMPILER);

    private final ScheduledExecutorService executor = newSingleThreadScheduledExecutor(daemonThreadsNamed("test-row-number-%s"));
    private final FairScheduler scheduler = FairScheduler.newInstance(1);
    private final TaskContext task = V2DriverHarness.v2TaskContext(directExecutor(), executor, TEST_SESSION, DataSize.of(32, MEGABYTE));

    @AfterEach
    void tearDown()
    {
        scheduler.close();
        executor.shutdownNow();
        assertThat(task.getMemoryReservation().toBytes()).isZero();
        assertThat(task.getQueryContext().getMemoryPool().getReservedBytes()).isZero();
    }

    @Test
    void testEmptyInput()
            throws Exception
    {
        submit(ImmutableList.of(), ImmutableList.of(ROW_NUMBER), _ -> _ -> {
            throw new AssertionError("Unexpected row number");
        }).awaitSuccess();
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 2})
    void testStop(int limit)
            throws Exception
    {
        var stop = new OperatorFactory(3, new PlanNodeId("limit"), "limit", _ -> new LimitOperator(limit));
        List<Page> output = new ArrayList<>();
        var running = submit(ImmutableList.of(new Page(3), new Page(4)), ImmutableList.of(ROW_NUMBER, stop), _ -> collectPages(output));
        running.awaitSuccess();
        assertThat(running.driver().getOperatorStats().getFirst().getOutputPositions()).isEqualTo(limit == 0 ? 0 : 3);
        if (limit == 0) {
            assertThat(output).isEmpty();
        }
        else {
            assertThat(toMaterializedResult(ImmutableList.of(BIGINT), output).getOnlyColumn()).containsExactly(1L, 2L);
        }
    }

    @Test
    void testReuseAfterReturningBorrowedNumbers()
            throws Exception
    {
        var backing = new AtomicReference<WeakReference<long[]>>();
        var retained = new ArrayList<Page>();
        Batch.Column unused = _ -> {
            throw new AssertionError("Unexpected payload load");
        };
        Source source = output -> {
            assertThat(output.emitFinal(batchOf(4, unused))).isTrue();
            assertThat(output.emitFinal(batchOf(0, unused))).isTrue();
            assertThat(output.emitFinal(batchOf(3, unused))).isFalse();
        };
        Sink sink = input -> {
            long[] values = ((LongArrayBlock) input.block(1)).getRawValues();
            if (backing.get() == null) {
                backing.set(new WeakReference<>(values));
            }
            else {
                assertThat(backing.get().refersTo(values)).isTrue();
            }
            retained.add(copy(input.project(1)));
            return retained.size() < 2;
        };
        var running = submitBatch(_ -> source, _ -> sink);
        running.awaitSuccess();
        assertThat(toMaterializedResult(ImmutableList.of(BIGINT), retained).getOnlyColumn())
                .containsExactly(1L, 2L, 3L, 4L, 5L, 6L, 7L);
        assertThat(running.driver().getOperatorStats().getFirst().getOutputDataSize().toBytes()).isZero();
    }

    @Test
    void testForwardedColumnFailureReleasesNumbersBeforeSourceClose()
            throws Exception
    {
        var failure = new IllegalStateException("payload failed");
        var running = submitBatch(context -> output -> {
            try {
                output.emitFinal(batchOf(2, _ -> {
                    throw failure;
                }));
            }
            finally {
                var numbered = context.driverContext().getV2Accounting().operators().get(1);
                assertThat(numbered.operatorMemory().usedBytesOpaque()).isZero();
            }
        }, _ -> input -> {
            assertThat(BIGINT.getLong(input.block(1), 1)).isEqualTo(2);
            input.block(0);
            throw new AssertionError("Expected a payload failure");
        });
        assertThatThrownBy(() -> running.done().get(10, SECONDS)).cause().isSameAs(failure);
        assertThat(running.driver().getMemoryUsage()).isZero();
    }

    private enum Outcome
    {
        CANCEL_MEMORY,
        CANCEL_OUTPUT,
        RESUME,
    }

    @ParameterizedTest
    @EnumSource(Outcome.class)
    void testBorrowedInputAndNumberBlock(Outcome outcome)
            throws Exception
    {
        Page input = new Page(createLongSequenceBlock(0, 4096));
        Page expected = input.appendColumn(createLongSequenceBlock(1, 4097));
        long ownedBytes = expected.getRetainedSizeInBytes() - input.getBlock(0).getRetainedSizeInBytes();
        long total = input.getRetainedSizeInBytes() + ownedBytes;
        var pool = task.getQueryContext().getMemoryPool();
        var pressure = task.aggregateUserMemoryContext().newLocalMemoryContext("pressure");
        pressure.setBytes(pool.getFreeBytes() - total);
        var pending = new AtomicReference<Page>();
        var credit = SettableFuture.<Void>create();
        try {
            var running = submit(ImmutableList.of(input), ImmutableList.of(ROW_NUMBER), context -> batch -> {
                pending.set(requireNonNull(batch.stablePage()));
                context.await(credit, OUTPUT);
                return true;
            });
            running.assertBlocked(MEMORY);
            var operators = running.driver().getV2Accounting().operators();
            assertThat(pending).hasValue(null);
            assertThat(pool.getFreeBytes()).isZero();
            assertThat(operators.getFirst().operatorMemory().primarySlotBytesOpaque()).isEqualTo(input.getRetainedSizeInBytes());
            assertThat(operators.get(1).operatorMemory().usedBytesOpaque()).isEqualTo(ownedBytes);

            if (outcome != Outcome.CANCEL_MEMORY) {
                pressure.setBytes(0);
                running.assertBlocked(OUTPUT);
                scheduler.submit(scheduler.createGroup("peer"), 0, _ -> {
                    assertThat(pending.get().getBlock(0)).isSameAs(input.getBlock(0));
                    assertPageEquals(ImmutableList.of(BIGINT, BIGINT), pending.get(), expected);
                    assertThat(operators.get(1).operatorMemory().usedBytesOpaque()).isEqualTo(ownedBytes);
                    assertThat(pool.getReservedBytes()).isEqualTo(total);
                    assertThat(task.getMemoryReservation().toBytes()).isEqualTo(total);
                }).get(10, SECONDS);
            }
            if (outcome == Outcome.RESUME) {
                credit.set(null);
                running.awaitSuccess();
            }
            else {
                running.owner().get(10, SECONDS).cancel();
                assertThatThrownBy(() -> running.done().get(10, SECONDS)).hasCauseInstanceOf(CancellationException.class);
                credit.set(null);
            }
            assertThat(running.driver().getMemoryUsage()).isZero();
            assertThat(pool.getReservedBytes()).isEqualTo(pressure.getBytes());
        }
        finally {
            pressure.close();
        }
    }

    @ParameterizedTest
    @EnumSource(Outcome.class)
    void testPressureCannotDiscardBorrowedNumbers(Outcome outcome)
            throws Exception
    {
        int rows = 4096;
        long bytes = createLongSequenceBlock(1, rows + 1).getRetainedSizeInBytes();
        var pool = task.getQueryContext().getMemoryPool();
        var pressure = task.aggregateUserMemoryContext().newLocalMemoryContext("pressure");
        var credit = SettableFuture.<Void>create();
        try {
            pressure.setBytes(pool.getFreeBytes() - bytes - 1);
            var running = submitBatch(context -> output -> {
                assertThat(output.emitFinal(batchOf(rows))).isTrue();

                // Now only the idle array is charged. The source's next
                // allocation can proceed only if the driver releases it.
                var numbered = context.driverContext().getV2Accounting().operators().get(1);
                assertThat(numbered.operatorMemory().usedBytesOpaque()).isEqualTo(sizeOfLongArray(rows));
                context.localMemoryContext().setBytes(pool.getFreeBytes());
                context.waitForMemory();
                assertThat(numbered.operatorMemory().usedBytesOpaque()).isZero();
                context.localMemoryContext().setBytes(0);
            }, context -> input -> {
                // The same pressure hook runs while this sink owns a borrow.
                context.localMemoryContext().setBytes(1);
                context.waitForMemory();
                assertThat(BIGINT.getLong(input.block(0), rows - 1)).isEqualTo(rows);
                context.await(credit, OUTPUT);
                assertThat(BIGINT.getLong(input.block(0), 0)).isOne();
                context.localMemoryContext().setBytes(0);
                return true;
            });
            running.assertBlocked(MEMORY);
            var numbered = running.driver().getV2Accounting().operators().get(1);
            assertThat(numbered.operatorMemory().usedBytesOpaque()).isEqualTo(bytes);
            assertThat(running.driver().getV2Accounting().operators().getLast().operatorMemory().primarySlotBytesOpaque()).isOne();
            assertThat(pool.getFreeBytes()).isZero();
            if (outcome != Outcome.CANCEL_MEMORY) {
                pressure.setBytes(pressure.getBytes() - 1);
                running.assertBlocked(OUTPUT);
                assertThat(numbered.operatorMemory().usedBytesOpaque()).isEqualTo(bytes);
                assertThat(pool.getFreeBytes()).isOne();
            }
            if (outcome == Outcome.RESUME) {
                credit.set(null);
                running.awaitSuccess();
            }
            else {
                running.owner().get(10, SECONDS).cancel();
                assertThatThrownBy(() -> running.done().get(10, SECONDS)).hasCauseInstanceOf(CancellationException.class);
            }
            assertThat(running.driver().getMemoryUsage()).isZero();
            assertThat(pool.getReservedBytes()).isEqualTo(pressure.getBytes());
        }
        finally {
            credit.set(null);
            pressure.close();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testUnpartitionedBoundedStopsEarly(boolean borrowed)
            throws Exception
    {
        List<Type> types = ImmutableList.of(BIGINT);
        OperatorFactory operator = RowNumberOperator.createOperatorFactory(
                2,
                new PlanNodeId("row_number"),
                types,
                ImmutableList.of(),
                Optional.of(3),
                HASH_COMPILER);
        List<Page> input = rowPagesBuilder(types)
                .row(10L)
                .row(20L)
                .pageBreak()
                .row(30L)
                .row(40L)
                .pageBreak()
                .row(50L)
                .build();
        List<Page> output = new ArrayList<>();
        TestingExchangeDriver running = borrowed
                ? submit(
                new EndpointFactory<>(0, new PlanNodeId("input"), "input", _ -> out -> {
                    for (Page page : input) {
                        if (!out.emitFinal(fromPage(page))) {
                            return;
                        }
                    }
                }),
                ImmutableList.of(operator),
                _ -> collectPages(output))
                : submit(input, ImmutableList.of(operator), _ -> collectPages(output));
        running.awaitSuccess();
        List<Type> resultTypes = ImmutableList.of(BIGINT, BIGINT);
        assertSameDataInOrder(
                resultTypes,
                output,
                rowPagesBuilder(resultTypes).row(10L, 1L).row(20L, 2L).row(30L, 3L).build());
        if (!borrowed) {
            // The third page must not be pulled after reaching maxRowsPerPartition.
            assertThat(running.driver().getOperatorStats().getFirst().getOutputPositions()).isEqualTo(4);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testPartitionedAndBounded(boolean borrowed)
            throws Exception
    {
        // The last input column is no partition key, and tells the rows of a partition apart
        List<Type> types = ImmutableList.of(BIGINT, VARCHAR, BIGINT);
        List<Page> input = rowPagesBuilder(types)
                .row(1L, "a", 1L)
                .row(null, "a", 2L)
                .row(1L, "a", 3L)
                .row(1L, "b", 4L)
                .pageBreak()
                .row(1L, "a", 5L)
                .row(null, "a", 6L)
                .row(null, "a", 7L)
                .build();
        List<Type> resultTypes = ImmutableList.of(BIGINT, VARCHAR, BIGINT, BIGINT);

        // Unbounded partitioned across multiple columns including NULLs.
        OperatorFactory unbounded = RowNumberOperator.createOperatorFactory(
                2,
                new PlanNodeId("row_number"),
                types,
                ImmutableList.of(0, 1),
                Optional.empty(),
                HASH_COMPILER);
        assertSameDataInOrder(
                resultTypes,
                run(input, unbounded, borrowed),
                rowPagesBuilder(resultTypes)
                        .row(1L, "a", 1L, 1L)
                        .row(null, "a", 2L, 1L)
                        .row(1L, "a", 3L, 2L)
                        .row(1L, "b", 4L, 1L)
                        .row(1L, "a", 5L, 3L)
                        .row(null, "a", 6L, 2L)
                        .row(null, "a", 7L, 3L)
                        .build());

        // Bounded partitioned skips rows past maxRowsPerPartition, including whole skipped pages.
        OperatorFactory bounded = RowNumberOperator.createOperatorFactory(
                2,
                new PlanNodeId("row_number"),
                types,
                ImmutableList.of(0, 1),
                Optional.of(2),
                HASH_COMPILER);
        List<Page> withSkippedPage = ImmutableList.<Page>builder()
                .addAll(input)
                .addAll(rowPagesBuilder(types).row(1L, "a", 8L).row(null, "a", 9L).build())
                .build();
        List<Page> selected = run(withSkippedPage, bounded, borrowed);
        if (!borrowed) {
            // A stable page whose rows are all selected goes on as a page over the same blocks
            assertThat(selected.getFirst().getBlock(0)).isSameAs(input.getFirst().getBlock(0));
        }
        assertSameDataInOrder(
                resultTypes,
                selected,
                rowPagesBuilder(resultTypes)
                        .row(1L, "a", 1L, 1L)
                        .row(null, "a", 2L, 1L)
                        .row(1L, "a", 3L, 2L)
                        .row(1L, "b", 4L, 1L)
                        .row(null, "a", 6L, 2L)
                        .build());

        // Partitioned operator yields when memory is tight and releases all memory on cancel.
        var pool = task.getQueryContext().getMemoryPool();
        var pressure = task.aggregateUserMemoryContext().newLocalMemoryContext("pressure");
        try {
            pressure.setBytes(pool.getFreeBytes() - 1024);
            var running = submit(
                    ImmutableList.of(new Page(createLongSequenceBlock(0, 4096), createLongSequenceBlock(0, 4096))),
                    ImmutableList.of(RowNumberOperator.createOperatorFactory(2, new PlanNodeId("row_number"), ImmutableList.of(BIGINT, BIGINT), ImmutableList.of(0), Optional.of(1), HASH_COMPILER)),
                    _ -> _ -> true);
            running.assertBlocked(MEMORY);
            running.owner().get(10, SECONDS).cancel();
            assertThatThrownBy(() -> running.done().get(10, SECONDS)).hasCauseInstanceOf(CancellationException.class);
            assertThat(running.driver().getMemoryUsage()).isZero();
            assertThat(pool.getReservedBytes()).isEqualTo(pressure.getBytes());
        }
        finally {
            pressure.close();
        }
    }

    @Test
    void testPartitionedBoundedReadsBorrowedInputInPlace()
            throws Exception
    {
        OperatorFactory operator = RowNumberOperator.createOperatorFactory(
                2,
                new PlanNodeId("row_number"),
                ImmutableList.of(VARCHAR, BIGINT),
                ImmutableList.of(0),
                Optional.of(2),
                HASH_COMPILER);
        Slice backing = utf8Slice("aabb");
        // The source reuses one dictionary, so its values change under the same block
        Block reused = DictionaryBlock.create(3, new VariableWidthBlock(2, backing, new int[] {0, 2, 4}, Optional.empty()), new int[] {0, 1, 0});
        // Neither the operator nor a consumer that skips this column loads it
        Batch.Column payload = _ -> {
            throw new AssertionError("Unexpected payload load");
        };
        List<Page> output = new ArrayList<>();
        submit(
                new EndpointFactory<>(0, new PlanNodeId("input"), "input", _ -> out -> {
                    assertThat(out.emitFinal(batchOf(3, Batch.Column.fixed(reused), payload))).isTrue();
                    backing.setBytes(0, utf8Slice("bbcc"));
                    assertThat(out.emitFinal(batchOf(3, Batch.Column.fixed(reused), payload))).isTrue();
                    backing.fill((byte) 'x');
                }),
                ImmutableList.of(operator),
                _ -> batch -> output.add(copy(batch.project(0, 2)))).awaitSuccess();
        List<Type> resultTypes = ImmutableList.of(VARCHAR, BIGINT);
        assertSameDataInOrder(
                resultTypes,
                output,
                rowPagesBuilder(resultTypes)
                        .row("aa", 1L)
                        .row("bb", 1L)
                        .row("aa", 2L)
                        .row("bb", 2L)
                        .row("cc", 1L)
                        .build());
    }

    @Test
    void testPartitionedBoundedChargesSelectedRows()
            throws Exception
    {
        OperatorFactory operator = RowNumberOperator.createOperatorFactory(
                2,
                new PlanNodeId("row_number"),
                ImmutableList.of(BIGINT),
                ImmutableList.of(0),
                Optional.of(3),
                HASH_COMPILER);
        int rows = 4096;
        var retained = new AtomicLong();
        List<Long> charged = new ArrayList<>();
        List<Page> output = new ArrayList<>();
        var running = submit(
                new EndpointFactory<>(0, new PlanNodeId("input"), "input", context -> out -> {
                    // Two rows, so the hash has room for every key of its range and the next batch does not grow it
                    assertThat(out.emitFinal(fromPage(new Page(createLongsBlock(7, 7))))).isTrue();
                    retained.set(context.driverContext().getV2Accounting().operators().get(1).operatorMemory().usedBytesOpaque());
                    // The partition has room for one row of this batch
                    assertThat(out.emitFinal(fromPage(new Page(createLongRepeatBlock(7, rows))))).isTrue();
                }),
                ImmutableList.of(operator),
                context -> batch -> {
                    charged.add(context.driverContext().getV2Accounting().operators().get(1).operatorMemory().usedBytesOpaque());
                    return output.add(copy(batch));
                });
        running.awaitSuccess();
        assertThat(toMaterializedResult(ImmutableList.of(BIGINT, BIGINT), output).getMaterializedRows()).hasSize(3);
        long numbersKept = sizeOfLongArray(2);
        // The first batch goes on whole, without positions or group ids
        long firstBytes = retained.get() - numbersKept + new LongArrayBlock(2, Optional.empty(), new long[2]).getRetainedSizeInBytes();
        // The positions reuse the group ids, and row numbers for the whole batch replace the two kept from the first
        long secondBytes = retained.get() - numbersKept + sizeOfIntArray(rows) + new LongArrayBlock(1, Optional.empty(), new long[rows]).getRetainedSizeInBytes();
        assertThat(charged).containsExactly(firstBytes, secondBytes);
        assertThat(running.driver().getOperatorStats().get(1).getPeakUserMemoryReservation().toBytes())
                .isEqualTo(secondBytes);
    }

    @Test
    void testPartitionedBoundedChargesCopiedKeys()
            throws Exception
    {
        OperatorFactory operator = RowNumberOperator.createOperatorFactory(
                2,
                new PlanNodeId("row_number"),
                ImmutableList.of(INTEGER),
                ImmutableList.of(0),
                Optional.of(1),
                HASH_COMPILER);
        int rows = 4096;
        Block dictionary = createIntsBlock(7, 8);
        long copiedKeysBytes = new IntArrayBlock(rows, Optional.empty(), new int[rows]).getRetainedSizeInBytes();
        var retained = new AtomicLong();
        List<Page> output = new ArrayList<>();
        var running = submit(
                new EndpointFactory<>(0, new PlanNodeId("input"), "input", context -> out -> {
                    // Two rows, so the hash has room for every key of its range and the next batch does not grow it
                    assertThat(out.emitFinal(fromPage(new Page(createIntsBlock(7, 7))))).isTrue();
                    retained.set(context.driverContext().getV2Accounting().operators().get(1).operatorMemory().usedBytesOpaque());
                    // The partition is full, so this batch adds nothing but its group ids and the hash's copy of its keys
                    assertThat(out.emitFinal(fromPage(new Page(DictionaryBlock.create(rows, dictionary, new int[rows]))))).isTrue();
                }),
                ImmutableList.of(operator),
                _ -> collectPages(output));
        running.awaitSuccess();
        assertThat(toMaterializedResult(ImmutableList.of(INTEGER, BIGINT), output).getMaterializedRows()).hasSize(1);
        assertThat(running.driver().getOperatorStats().get(1).getPeakUserMemoryReservation().toBytes())
                .isEqualTo(retained.get() + sizeOfIntArray(rows) + copiedKeysBytes);
    }

    @Test
    void testPartitionedUnboundedChargesGroupIds()
            throws Exception
    {
        OperatorFactory operator = RowNumberOperator.createOperatorFactory(
                2,
                new PlanNodeId("row_number"),
                ImmutableList.of(BIGINT),
                ImmutableList.of(0),
                Optional.empty(),
                HASH_COMPILER);
        int rows = 4096;
        var pool = task.getQueryContext().getMemoryPool();
        var pressure = task.aggregateUserMemoryContext().newLocalMemoryContext("pressure");
        var retained = new AtomicLong();
        List<Page> output = new ArrayList<>();
        try {
            var running = submit(
                    new EndpointFactory<>(0, new PlanNodeId("input"), "input", context -> out -> {
                        // Two rows, so the hash has room for every key of its range and the next batch does not grow it
                        assertThat(out.emitPage(new Page(createLongsBlock(7, 7)))).isTrue();
                        retained.set(context.driverContext().getV2Accounting().operators().get(1).operatorMemory().usedBytesOpaque());
                        pressure.setBytes(pool.getFreeBytes() - 1);
                        // The partition exists, so the first bytes this batch adds are its group ids
                        assertThat(out.emitPage(new Page(createLongRepeatBlock(7, rows)))).isTrue();
                    }),
                    ImmutableList.of(operator),
                    _ -> collectPages(output));
            running.assertBlocked(MEMORY);
            assertThat(running.driver().getV2Accounting().operators().get(1).operatorMemory().usedBytesOpaque())
                    .isEqualTo(retained.get() + sizeOfIntArray(rows));
            pressure.setBytes(0);
            running.awaitSuccess();
        }
        finally {
            pressure.close();
        }
        assertThat(output.stream().mapToInt(Page::getPositionCount).sum()).isEqualTo(rows + 2);
    }

    private List<Page> run(List<Page> input, OperatorFactory operator, boolean borrowed)
            throws Exception
    {
        List<Page> output = new ArrayList<>();
        if (borrowed) {
            submit(
                    new EndpointFactory<>(0, new PlanNodeId("input"), "input", _ -> out -> {
                        for (Page page : input) {
                            if (!out.emitFinal(fromPage(page))) {
                                return;
                            }
                        }
                    }),
                    ImmutableList.of(operator),
                    _ -> collectPages(output)).awaitSuccess();
        }
        else {
            submit(input, ImmutableList.of(operator), _ -> collectPages(output)).awaitSuccess();
        }
        return output;
    }

    private TestingExchangeDriver submitBatch(Function<ExecutionContext, Source> createSource, Function<ExecutionContext, Sink> createSink)
    {
        var source = new EndpointFactory<Source>(0, new PlanNodeId("input"), "input", createSource);
        return submit(source, ImmutableList.of(ROW_NUMBER), createSink);
    }

    private TestingExchangeDriver submit(List<Page> pages, List<OperatorFactory> operators, Function<ExecutionContext, Sink> createSink)
    {
        return submit(ValuesSource.createOperatorFactory(0, new PlanNodeId("values"), pages), operators, createSink);
    }

    private TestingExchangeDriver submit(EndpointFactory<Source> source, List<OperatorFactory> operators, Function<ExecutionContext, Sink> createSink)
    {
        var driver = task.addPipelineContext(0, true, true, false).addDriverContext();
        var sink = new EndpointFactory<>(4, new PlanNodeId("sink"), "sink", createSink);
        return TestingExchangeDriver.submit(scheduler, driver, source, operators, sink, () -> {
            source.close();
            sink.close();
        });
    }
}
