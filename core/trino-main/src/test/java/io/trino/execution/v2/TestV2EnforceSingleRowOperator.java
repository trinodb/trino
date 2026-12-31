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
import io.trino.operator.TaskContext;
import io.trino.spi.Page;
import io.trino.spi.block.ArrayBlock;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.Type;
import io.trino.sql.planner.plan.PlanNodeId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongConsumer;

import static io.airlift.concurrent.MoreFutures.getFutureValue;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.execution.SplitRunner.BlockedReason.MEMORY;
import static io.trino.execution.SplitRunner.BlockedReason.OUTPUT;
import static io.trino.execution.SplitRunner.BlockedReason.SOURCE;
import static io.trino.execution.v2.TestingBatches.collectPages;
import static io.trino.execution.v2.TestingBatches.withAcquired;
import static io.trino.operator.PageAssertions.assertPageEquals;
import static io.trino.spi.StandardErrorCode.SUBQUERY_MULTIPLE_ROWS;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;

@Timeout(30)
final class TestV2EnforceSingleRowOperator
{
    private static final PlanNodeId ID = new PlanNodeId("scalar");
    private static final List<Type> TYPES = ImmutableList.of(BIGINT, VARCHAR);
    private static final Page NULL_ROW = new Page(BIGINT.createNullBlock(), VARCHAR.createNullBlock());
    private static final Page EMPTY = NULL_ROW.getRegion(0, 0);

    private final V2DriverHarness harness = V2DriverHarness.create(DataSize.of(8, MEGABYTE));
    private final TaskContext task = harness.task();

    @AfterEach
    void tearDown()
    {
        harness.close();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testEmptyInput(boolean emptyPages)
            throws Exception
    {
        var results = new ArrayList<Page>();
        var pressure = task.aggregateUserMemoryContext().newLocalMemoryContext("pressure");
        try {
            if (!emptyPages) {
                pressure.setBytes(harness.memoryPool().getFreeBytes() - 1);
            }
            var source = V2DriverHarness.values(emptyPages ? ImmutableList.of(EMPTY, EMPTY) : ImmutableList.of());
            var run = submit(source, TYPES, collect(results));
            if (!emptyPages) {
                run.assertBlocked(MEMORY);
                assertThat(results).isEmpty();
                assertThat(run.operatorBytes(1)).isEqualTo(NULL_ROW.getRetainedSizeInBytes());
                pressure.setBytes(0);
            }
            run.awaitSuccess();
            assertThat(results).singleElement().satisfies(page -> {
                assertPageEquals(TYPES, page, NULL_ROW);
                assertThat(page.getBlock(0)).isInstanceOf(LongArrayBlock.class);
                assertThat(page.getBlock(1)).isInstanceOf(VariableWidthBlock.class);
            });
        }
        finally {
            pressure.close();
        }
    }

    @Test
    void testZeroChannels()
            throws Exception
    {
        var results = new ArrayList<Page>();
        submit(V2DriverHarness.values(ImmutableList.of()), ImmutableList.of(), collect(results)).awaitSuccess();
        assertThat(results).singleElement().satisfies(page -> {
            assertThat(page.getPositionCount()).isOne();
            assertThat(page.getChannelCount()).isZero();
        });
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testMultipleRows(boolean separatePages)
    {
        var results = new ArrayList<Page>();
        var rows = new Page(createLongsBlock(null, 1L), createStringsBlock(null, "second"));
        var pages = separatePages ? ImmutableList.of(EMPTY, NULL_ROW, EMPTY, rows.getRegion(1, 1)) : ImmutableList.of(rows);
        var run = submit(V2DriverHarness.values(pages), TYPES, collect(results));
        assertTrinoExceptionThrownBy(() -> getFutureValue(run.done()))
                .hasErrorCode(SUBQUERY_MULTIPLE_ROWS)
                .hasMessage("Scalar sub-query has returned multiple rows");
        assertThat(results).isEmpty();
        assertThat(run.driver().getOperatorStats().get(1).getOutputPositions()).isZero();
        assertThat(run.driver().getMemoryUsage()).isZero();
    }

    private enum Outcome
    {
        FINISH,
        STOP,
        CANCEL_MEMORY,
        CANCEL_INPUT,
        CANCEL_OUTPUT,
    }

    @ParameterizedTest
    @EnumSource(Outcome.class)
    void testRowLifetime(Outcome outcome)
            throws Exception
    {
        // A one-position dictionary selection is a region backed by the original values.
        var dictionary = DictionaryBlock.create(3, createStringsBlock("x".repeat(1 << 20), "AFRICA", "ASIA"), new int[] {2, 0, 1});
        assertThat(dictionary).isInstanceOf(DictionaryBlock.class);
        var input = new Page(createLongsBlock(7L, 8L, null), dictionary).getRegion(2, 1);
        var expected = new Page(createLongsBlock((Long) null), createStringsBlock("AFRICA"));
        long inputBytes = input.getRetainedSizeInBytes();
        // The row as the operator detaches it. It waits for the copy's first
        // reservation before copying, then charges the row it keeps.
        var grants = new ArrayList<Long>();
        long rowBytes = detached(input, grants::add).getRetainedSizeInBytes();
        long reservation = grants.getFirst();
        assertThat(inputBytes).isGreaterThan(1 << 20);
        assertThat(rowBytes).isLessThan(1024);

        var eof = SettableFuture.<Void>create();
        var source = V2DriverHarness.source(context -> {
            var pages = ImmutableList.of(EMPTY, input, EMPTY).iterator();
            return output -> {
                while (pages.hasNext()) {
                    Page page = pages.next();
                    context.localMemoryContext().setBytes(page.getRetainedSizeInBytes());
                    context.waitForMemory();
                    if (!output.emitPage(page)) {
                        return;
                    }
                }
                context.localMemoryContext().setBytes(0);
                context.await(eof, SOURCE);
            };
        });
        var credit = SettableFuture.<Void>create();
        var pending = new AtomicReference<Page>();
        var finished = new AtomicBoolean();
        var sink = V2DriverHarness.sink(2, context -> new Sink()
        {
            @Override
            public boolean emit(Batch batch)
            {
                assertThat(pending.compareAndSet(null, requireNonNull(batch.stablePage()))).isTrue();
                context.await(credit, OUTPUT);
                return outcome != Outcome.STOP;
            }

            @Override
            public void finish()
            {
                assertThat(task.getMemoryReservation().toBytes()).isZero();
                finished.set(true);
            }
        });

        var pool = harness.memoryPool();
        var pressure = task.aggregateUserMemoryContext().newLocalMemoryContext("pressure");
        try {
            pressure.setBytes(pool.getFreeBytes() - inputBytes - 1);
            var run = submit(source, TYPES, sink);
            run.assertBlocked(MEMORY);
            var operators = run.driver().getV2Accounting().operators();
            assertThat(operators.getFirst().operatorMemory().primarySlotBytesOpaque()).isEqualTo(inputBytes);
            assertThat(operators.get(1).operatorMemory().usedBytesOpaque()).isEqualTo(reservation);
            assertThat(pool.getReservedBytes()).isEqualTo(pressure.getBytes() + inputBytes + reservation);
            assertThat(pending.get()).isNull();
            if (outcome == Outcome.CANCEL_MEMORY) {
                run.cancel();
                return;
            }

            pressure.setBytes(0);
            run.assertBlocked(SOURCE);
            assertThat(pool.getReservedBytes()).isEqualTo(rowBytes);
            assertThat(pending.get()).isNull();
            if (outcome == Outcome.CANCEL_INPUT) {
                run.cancel();
                return;
            }

            eof.set(null);
            run.assertBlocked(OUTPUT);
            assertPageEquals(TYPES, pending.get(), expected);
            assertThat(pending.get().getRetainedSizeInBytes()).isEqualTo(rowBytes);
            assertThat(operators.get(1).operatorMemory().usedBytesOpaque()).isEqualTo(rowBytes);
            assertThat(pool.getReservedBytes()).isEqualTo(rowBytes);
            if (outcome == Outcome.CANCEL_OUTPUT) {
                run.cancel();
                return;
            }

            credit.set(null);
            run.awaitSuccess();
            assertThat(finished.get()).isEqualTo(outcome == Outcome.FINISH);
        }
        finally {
            pressure.close();
        }
    }

    /**
     * A reader may reuse its storage once the call returns, so the candidate is
     * detached on arrival, including the elements a single-value copy of an
     * array would still share with the reader.
     */
    @Test
    void testDetachesBorrowedRow()
            throws Exception
    {
        long[] keys = {42};
        long[] elements = {7, 8};
        Block key = new LongArrayBlock(1, Optional.empty(), keys);
        Block array = ArrayBlock.fromElementBlock(1, Optional.empty(), new int[] {0, 2}, new LongArrayBlock(2, Optional.empty(), elements));
        Source input = output -> {
            assertThat(output.emitFinal(Batch.source(1, 2, _ -> false, channel -> channel == 0 ? key : array))).isTrue();
            Arrays.fill(keys, -1);
            Arrays.fill(elements, -1);
        };
        List<Type> types = ImmutableList.of(BIGINT, new ArrayType(BIGINT));
        var results = new ArrayList<Page>();
        submit(V2DriverHarness.source(_ -> input), types, collect(results)).awaitSuccess();
        Block expected = ArrayBlock.fromElementBlock(1, Optional.empty(), new int[] {0, 2}, createLongsBlock(7, 8));
        assertThat(results).singleElement().satisfies(page -> assertPageEquals(types, page, new Page(createLongsBlock(42), expected)));
    }

    private static Page detached(Page page, LongConsumer reserve)
    {
        var copy = new AtomicReference<Page>();
        withAcquired(Batch.stable(page), batch -> {
            copy.set(batch.copy(reserve));
            return true;
        });
        return copy.get();
    }

    private static EndpointFactory<Sink> collect(List<Page> results)
    {
        return V2DriverHarness.sink(2, _ -> collectPages(results));
    }

    private TestingExchangeDriver submit(EndpointFactory<Source> source, List<Type> types, EndpointFactory<Sink> sink)
    {
        return harness.submit(source, ImmutableList.of(EnforceSingleRowOperator.createOperatorFactory(1, ID, types)), sink);
    }
}
