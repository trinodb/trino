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
import io.airlift.units.DataSize;
import io.trino.execution.v2.scheduler.DriverGate;
import io.trino.operator.StreamingAggregationOperator;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.gen.JoinCompiler;
import io.trino.sql.planner.plan.PlanNodeId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.block.BlockAssertions.createEmptyLongsBlock;
import static io.trino.block.BlockAssertions.createLongSequenceBlock;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.execution.SplitRunner.BlockedReason.MEMORY;
import static io.trino.execution.SplitRunner.BlockedReason.OPERATOR;
import static io.trino.execution.SplitRunner.BlockedReason.OUTPUT;
import static io.trino.execution.v2.V2DriverHarness.collect;
import static io.trino.execution.v2.V2DriverHarness.sink;
import static io.trino.execution.v2.V2DriverHarness.source;
import static io.trino.execution.v2.V2DriverHarness.values;
import static io.trino.operator.OperatorAssertion.toMaterializedResult;
import static io.trino.operator.OperatorAssertion.toPages;
import static io.trino.operator.PageAssertions.assertPageEquals;
import static io.trino.operator.PageAssertions.assertSameDataInOrder;
import static io.trino.operator.project.PageProcessor.MAX_BATCH_SIZE;
import static io.trino.spi.type.BigintType.BIGINT;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;

@Timeout(30)
final class TestV2StreamingDistinctOperator
{
    private static final PlanNodeId ID = new PlanNodeId("distinct");
    private static final List<Type> TYPES = ImmutableList.of(BIGINT);
    private static final OperatorFactory DISTINCT = StreamingDistinctOperator.createOperatorFactory(1, ID, 1);
    private static final Page EMPTY = input(createEmptyLongsBlock());

    private final V2DriverHarness harness = V2DriverHarness.create(DataSize.of(8, MEGABYTE));

    @AfterEach
    void tearDown()
    {
        harness.close();
    }

    @Test
    void testRunsAcrossPages()
            throws Exception
    {
        // Adjacent dictionary entries can have different ids for the same key.
        Block dictionary = DictionaryBlock.create(5, createLongsBlock(0L, -1L, null, -1L), new int[] {2, 0, 0, 1, 3});
        var results = compareWithStock(ImmutableList.of(
                EMPTY,
                input(createLongsBlock(Long.MIN_VALUE, Long.MIN_VALUE, null)),
                input(RunLengthEncodedBlock.create(BIGINT, null, 3)),
                EMPTY,
                input(dictionary),
                input(RunLengthEncodedBlock.create(BIGINT, -1L, MAX_BATCH_SIZE + 1)),
                input(createLongsBlock(-1, 7)),
                input(createLongsBlock(9L, Long.MAX_VALUE, Long.MAX_VALUE)),
                EMPTY));
        assertThat(toMaterializedResult(TYPES, results).getOnlyColumn()).containsExactly(Long.MIN_VALUE, null, 0L, -1L, 7L, 9L, Long.MAX_VALUE);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testEmptyInput(boolean emptyPages)
            throws Exception
    {
        assertThat(compareWithStock(emptyPages ? ImmutableList.of(EMPTY, EMPTY) : ImmutableList.of())).isEmpty();
    }

    @Test
    void testNonContiguousKeysFormSeparateRuns()
            throws Exception
    {
        // Outside the pre-grouped contract a repeated key starts a new run.
        var results = compareWithStock(ImmutableList.of(
                input(RunLengthEncodedBlock.create(BIGINT, null, 2)),
                input(createLongsBlock(0L, null, null))));
        assertThat(toMaterializedResult(TYPES, results).getOnlyColumn()).containsExactly(null, 0L, null);
    }

    @Test
    void testDriverBoundarySplitsAGroup()
            throws Exception
    {
        var left = input(createLongsBlock(1, 2));
        var right = input(createLongsBlock(2, 3));
        var together = compareWithStock(ImmutableList.of(left, right));
        assertThat(toMaterializedResult(TYPES, together).getOnlyColumn()).containsExactly(1L, 2L, 3L);

        // Restarting at a page boundary would emit 2 twice, just like routing
        // the two halves of a group to independent drivers.
        var separate = new ArrayList<Page>();
        for (Page page : ImmutableList.of(left, right)) {
            separate.addAll(harness.run(ImmutableList.of(page), DISTINCT));
        }
        assertThat(toMaterializedResult(TYPES, separate).getOnlyColumn()).containsExactly(1L, 2L, 2L, 3L);
    }

    @Test
    void testReadsOnlyKeyOfBorrowedBatch()
            throws Exception
    {
        Source input = output -> {
            assertThat(output.emitFinal(keysOnly(createLongsBlock(5, 5, 6)))).isTrue();
            assertThat(output.emitFinal(keysOnly(RunLengthEncodedBlock.create(BIGINT, 6L, 3)))).isTrue();
            assertThat(output.emitFinal(keysOnly(createLongsBlock(7)))).isTrue();
        };
        var results = new ArrayList<Page>();
        harness.submit(source(_ -> input), ImmutableList.of(DISTINCT), collect(2, results)).awaitSuccess();
        assertThat(toMaterializedResult(TYPES, results).getOnlyColumn()).containsExactly(5L, 6L, 7L);
    }

    // A reader batch whose payload must not load
    private static Batch keysOnly(Block keys)
    {
        return Batch.source(keys.getPositionCount(), 2, _ -> false, channel -> {
            assertThat(channel).describedAs("payload load").isOne();
            return keys;
        });
    }

    private List<Page> compareWithStock(List<Page> input)
            throws Exception
    {
        var stock = StreamingAggregationOperator.createOperatorFactory(
                0, ID, ImmutableList.of(BIGINT, BIGINT), TYPES, ImmutableList.of(1), ImmutableList.of(), new JoinCompiler(new TypeOperators()));
        var expected = toPages(stock, harness.newDriver(), input);
        var actual = harness.run(input, DISTINCT);
        assertSameDataInOrder(TYPES, actual, expected);
        assertThat(actual).allSatisfy(page -> assertThat(page.getPositionCount()).isPositive());
        return actual;
    }

    private static Page input(Block keys)
    {
        return new Page(createLongSequenceBlock(0, keys.getPositionCount()), keys);
    }

    private enum Outcome
    {
        RESUME,
        STOP,
        CANCEL_MEMORY,
        CANCEL_OUTPUT,
        CANCEL_CHECKPOINT,
    }

    @ParameterizedTest
    @EnumSource(Outcome.class)
    void testBatchLifetime(Outcome outcome)
            throws Exception
    {
        // The final key of the first batch continues into the next. Both
        // batches borrow a small region of the same large input array.
        long[] values = new long[1 << 17];
        for (int i = 0; i < MAX_BATCH_SIZE; i++) {
            values[i] = i;
        }
        values[MAX_BATCH_SIZE] = MAX_BATCH_SIZE - 1;
        values[MAX_BATCH_SIZE + 1] = MAX_BATCH_SIZE;
        Page input = new Page(new LongArrayBlock(MAX_BATCH_SIZE + 2, Optional.empty(), values));
        Page first = new Page(createLongSequenceBlock(0, MAX_BATCH_SIZE));
        long inputBytes = input.getRetainedSizeInBytes();
        long outputBytes = first.getRetainedSizeInBytes();
        assertThat(inputBytes).isGreaterThan(1 << 20);

        var gate = new DriverGate();
        var distinct = StreamingDistinctOperator.createOperatorFactory(1, ID, 0);
        var gated = new OperatorFactory(1, ID, distinct.name(), context ->
                distinct.createOperator(new ExecutionContext(context.driverContext(), context.stats(), gate.bind(context.control()))));
        var credit = SettableFuture.<Void>create();
        var pending = new AtomicReference<Page>();
        var pool = harness.memoryPool();
        var bytesAtClose = new AtomicLong(-1);
        try (var pressure = MemoryPressureFixture.leaving(harness.task(), inputBytes + outputBytes)) {
            var sink = sink(2, context -> new Sink()
            {
                private int batches;

                @Override
                public boolean emit(Batch batch)
                {
                    Page page = requireNonNull(batch.stablePage());
                    if (++batches == 1) {
                        pending.set(page);
                        try {
                            context.await(credit, OUTPUT);
                        }
                        finally {
                            pending.set(null);
                        }
                        if (outcome == Outcome.STOP) {
                            return false;
                        }
                        gate.pause();
                        return true;
                    }
                    assertThat(batches).isEqualTo(2);
                    assertPageEquals(TYPES, page, new Page(createLongsBlock(MAX_BATCH_SIZE)));
                    return true;
                }

                @Override
                public void close()
                {
                    // Source closed, operator context still live.
                    bytesAtClose.set(pool.getReservedBytes() - pressure.held());
                }
            });
            var run = harness.submit(values(ImmutableList.of(input)), ImmutableList.of(gated), sink);
            run.assertBlocked(MEMORY);
            var operators = run.driver().getV2Accounting().operators();
            var memory = operators.get(1).operatorMemory();
            assertThat(pending.get()).isNull();
            assertThat(operators.getFirst().operatorMemory().primarySlotBytesOpaque()).isEqualTo(inputBytes);
            assertThat(memory.primarySlotBytesOpaque()).isEqualTo(outputBytes);
            assertThat(pool.getFreeBytes()).isZero();

            if (outcome != Outcome.CANCEL_MEMORY) {
                pressure.relieve();
                run.assertBlocked(OUTPUT);
                assertPageEquals(TYPES, pending.get(), first);
                assertThat(pending.get().getRetainedSizeInBytes()).isEqualTo(outputBytes);
                assertThat(memory.primarySlotBytesOpaque()).isEqualTo(outputBytes);
                assertThat(pool.getReservedBytes()).isEqualTo(inputBytes + outputBytes);
            }
            if (outcome == Outcome.RESUME || outcome == Outcome.CANCEL_CHECKPOINT) {
                credit.set(null);
                run.assertBlocked(OPERATOR);
                assertThat(memory.primarySlotBytesOpaque()).isZero();
                assertThat(pool.getReservedBytes()).isEqualTo(inputBytes);
            }

            switch (outcome) {
                case RESUME -> gate.resume();
                case STOP -> credit.set(null);
                case CANCEL_MEMORY, CANCEL_OUTPUT, CANCEL_CHECKPOINT -> run.cancel();
            }
            if (outcome == Outcome.STOP || outcome == Outcome.RESUME) {
                run.awaitSuccess();
                assertThat(operators.get(1).outputPositions()).isEqualTo(outcome == Outcome.STOP ? MAX_BATCH_SIZE : MAX_BATCH_SIZE + 1);
            }
            assertThat(pending.get()).isNull();
            assertThat(bytesAtClose.get()).isZero();
            assertThat(run.driver().getMemoryUsage()).isZero();
        }
        finally {
            gate.resume();
        }
    }
}
