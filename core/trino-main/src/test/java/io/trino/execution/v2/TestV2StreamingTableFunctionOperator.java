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
import io.trino.operator.DriverContext;
import io.trino.operator.function.PassThroughColumnSpecification;
import io.trino.spi.Page;
import io.trino.spi.TrinoException;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.MemoryContext;
import io.trino.spi.function.table.ConnectorTableFunctionHandle;
import io.trino.spi.function.table.TableFunctionDataProcessor;
import io.trino.spi.function.table.TableFunctionProcessorProvider;
import io.trino.spi.function.table.TableFunctionProcessorState;
import io.trino.sql.planner.plan.PlanNodeId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

import static io.trino.RowPagesBuilder.rowPagesBuilder;
import static io.trino.execution.SplitRunner.BlockedReason.OPERATOR;
import static io.trino.execution.v2.TestingBatches.collectPages;
import static io.trino.execution.v2.TestingBatches.fromPage;
import static io.trino.execution.v2.V2DriverHarness.sink;
import static io.trino.execution.v2.V2DriverHarness.source;
import static io.trino.operator.PageAssertions.assertSameDataInOrder;
import static io.trino.spi.function.table.TableFunctionProcessorState.Blocked.blocked;
import static io.trino.spi.function.table.TableFunctionProcessorState.Finished.FINISHED;
import static io.trino.spi.function.table.TableFunctionProcessorState.Processed.produced;
import static io.trino.spi.function.table.TableFunctionProcessorState.Processed.usedInput;
import static io.trino.spi.function.table.TableFunctionProcessorState.Processed.usedInputAndProduced;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.testing.TestingHandles.TEST_CATALOG_HANDLE;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Timeout(30)
final class TestV2StreamingTableFunctionOperator
{
    private static final PlanNodeId ID = new PlanNodeId("table_function");
    private static final ConnectorTableFunctionHandle HANDLE = new ConnectorTableFunctionHandle() {};

    private final V2DriverHarness harness = V2DriverHarness.create();

    @AfterEach
    void tearDown()
    {
        harness.close();
    }

    @Test
    void testBorrowedInput()
            throws Exception
    {
        AtomicInteger opened = new AtomicInteger();
        AtomicInteger closed = new AtomicInteger();
        List<Page> kept = new ArrayList<>();
        OperatorFactory operator = operatorFactory(opened, closed, new PassThroughFunction()
        {
            @Override
            public TableFunctionProcessorState process(List<Optional<Page>> input)
            {
                if (input != null) {
                    kept.add(input.getFirst().orElseThrow());
                }
                return super.process(input);
            }
        });

        DriverContext driverContext = harness.newDriver();
        List<Page> output = new ArrayList<>();
        List<Integer> outputPagesAfterInput = new ArrayList<>();
        List<Long> reservedAfterInput = new ArrayList<>();
        EndpointFactory<Source> inputSource = source(_ -> target -> {
            // The source reuses its storage for every batch
            long[] values = new long[2];
            for (int page = 0; page < 3; page++) {
                values[0] = page * 10L;
                values[1] = page * 10L + 1;
                assertThat(target.emit(fromPage(new Page(new LongArrayBlock(2, Optional.empty(), values))))).isTrue();
                outputPagesAfterInput.add(output.size());
                reservedAfterInput.add(reservedBytes(driverContext));
            }
        });

        harness.submit(driverContext, inputSource, ImmutableList.of(operator), sink(2, _ -> collectPages(output)), Optional.empty()).awaitSuccess();

        // Every page is returned before the next one is read, and nothing of it stays charged
        assertThat(outputPagesAfterInput).containsExactly(1, 2, 3);
        assertThat(reservedAfterInput).containsOnly(0L);
        List<Page> expected = rowPagesBuilder(BIGINT).row(0L).row(1L).pageBreak().row(10L).row(11L).pageBreak().row(20L).row(21L).build();
        assertSameDataInOrder(ImmutableList.of(BIGINT), output, expected);
        assertSameDataInOrder(ImmutableList.of(BIGINT), kept, expected);
        assertThat(opened).hasValue(1);
        assertThat(closed).hasValue(1);
        assertThat(reservedBytes(driverContext)).isZero();
    }

    @Test
    void testDownstreamStops()
            throws Exception
    {
        AtomicInteger opened = new AtomicInteger();
        AtomicInteger closed = new AtomicInteger();
        assertInputStopsAfterFirstPage(
                operatorFactory(opened, closed, new PassThroughFunction()),
                output -> batch -> {
                    collectPages(output).emit(batch);
                    return false;
                },
                1);
        assertThat(opened).hasValue(1);
        assertThat(closed).hasValue(1);
    }

    @Test
    void testFunctionFinishesBeforeInput()
            throws Exception
    {
        AtomicInteger opened = new AtomicInteger();
        AtomicInteger closed = new AtomicInteger();
        assertInputStopsAfterFirstPage(
                operatorFactory(opened, closed, _ -> FINISHED),
                TestingBatches::collectPages,
                0);
        assertThat(opened).hasValue(1);
        assertThat(closed).hasValue(1);
    }

    private void assertInputStopsAfterFirstPage(OperatorFactory operator, Function<List<Page>, Sink> sink, int expectedOutputPages)
            throws Exception
    {
        List<Boolean> accepted = new ArrayList<>();
        List<Page> output = new ArrayList<>();
        EndpointFactory<Source> inputSource = source(_ -> target -> accepted.add(target.emit(Batch.stable(rowPagesBuilder(BIGINT).row(1L).buildPage()))));
        DriverContext driverContext = harness.newDriver();
        harness.submit(driverContext, inputSource, ImmutableList.of(operator), sink(2, _ -> sink.apply(output)), Optional.empty()).awaitSuccess();
        assertThat(accepted).containsExactly(false);
        assertThat(output).hasSize(expectedOutputPages);
        assertThat(reservedBytes(driverContext)).isZero();
    }

    @Test
    void testIndexOutsideOfCurrentPage()
    {
        AtomicInteger opened = new AtomicInteger();
        AtomicInteger closed = new AtomicInteger();
        // The function always returns the first row of the input
        OperatorFactory operator = operatorFactory(opened, closed, input -> input == null ? FINISHED : usedInputAndProduced(indexPage(0, 1)));
        DriverContext driverContext = harness.newDriver();
        TestingExchangeDriver driver = harness.submit(
                driverContext,
                source(_ -> TestingBatches.pages(rowPagesBuilder(BIGINT).row(1L).pageBreak().row(2L).build())),
                ImmutableList.of(operator),
                sink(2, _ -> collectPages(new ArrayList<>())),
                Optional.empty());
        assertThatThrownBy(() -> driver.done().get(10, SECONDS))
                .hasCauseInstanceOf(TrinoException.class)
                .hasMessageContaining("Index of a pass-through row: 0 out of the input page being processed [1, 1]");
        assertThat(closed).hasValue(1);
        assertThat(reservedBytes(driverContext)).isZero();
    }

    @Test
    void testBlockedFunction()
            throws Exception
    {
        AtomicInteger opened = new AtomicInteger();
        AtomicInteger closed = new AtomicInteger();
        CompletableFuture<Void> ready = new CompletableFuture<>();
        OperatorFactory operator = operatorFactory(opened, closed, new PassThroughFunction()
        {
            @Override
            public TableFunctionProcessorState process(List<Optional<Page>> input)
            {
                return ready.isDone() ? super.process(input) : blocked(ready);
            }
        });
        List<Page> input = rowPagesBuilder(BIGINT).row(1L).row(2L).pageBreak().row(3L).build();
        List<Page> output = new ArrayList<>();
        DriverContext driverContext = harness.newDriver();
        TestingExchangeDriver driver = harness.submit(driverContext, source(_ -> TestingBatches.pages(input)), ImmutableList.of(operator), sink(2, _ -> collectPages(output)), Optional.empty());
        driver.assertBlocked(OPERATOR);
        ready.complete(null);
        driver.awaitSuccess();
        assertSameDataInOrder(ImmutableList.of(BIGINT), output, input);
        assertThat(closed).hasValue(1);
        assertThat(reservedBytes(driverContext)).isZero();
    }

    @Test
    void testFunctionBlockedOnCompletedFuture()
            throws Exception
    {
        // The future can complete before the operator looks at it. The page is still being processed.
        OperatorFactory operator = operatorFactory(new AtomicInteger(), new AtomicInteger(), new PassThroughFunction()
        {
            private boolean blocked;

            @Override
            public TableFunctionProcessorState process(List<Optional<Page>> input)
            {
                blocked = !blocked;
                return blocked ? blocked(CompletableFuture.completedFuture(null)) : super.process(input);
            }
        });
        List<Page> input = rowPagesBuilder(BIGINT).row(1L).pageBreak().row(2L).pageBreak().row(3L).build();
        List<Page> output = new ArrayList<>();
        List<Integer> outputPagesAfterInput = new ArrayList<>();
        EndpointFactory<Source> inputSource = source(_ -> target -> {
            for (Page page : input) {
                assertThat(target.emit(Batch.stable(page))).isTrue();
                outputPagesAfterInput.add(output.size());
            }
        });
        harness.submit(harness.newDriver(), inputSource, ImmutableList.of(operator), sink(2, _ -> collectPages(output)), Optional.empty()).awaitSuccess();
        assertThat(outputPagesAfterInput).containsExactly(1, 2, 3);
        assertSameDataInOrder(ImmutableList.of(BIGINT), output, input);
    }

    @Test
    void testResultAfterLastInput()
            throws Exception
    {
        AtomicInteger opened = new AtomicInteger();
        AtomicInteger closed = new AtomicInteger();
        OperatorFactory operator = operatorFactory(opened, closed, new TableFunctionDataProcessor()
        {
            private boolean returned;

            @Override
            public TableFunctionProcessorState process(List<Optional<Page>> input)
            {
                if (input != null) {
                    return usedInput();
                }
                if (returned) {
                    return FINISHED;
                }
                returned = true;
                return produced(new Page(BIGINT.createNullBlock()));
            }
        });
        List<Page> output = new ArrayList<>();
        DriverContext driverContext = harness.newDriver();
        harness.submit(
                driverContext,
                source(_ -> TestingBatches.pages(rowPagesBuilder(BIGINT).row(1L).pageBreak().row(2L).build())),
                ImmutableList.of(operator),
                sink(2, _ -> collectPages(output)),
                Optional.empty()).awaitSuccess();
        assertSameDataInOrder(ImmutableList.of(BIGINT), output, rowPagesBuilder(BIGINT).row((Object) null).build());
        assertThat(closed).hasValue(1);
        assertThat(reservedBytes(driverContext)).isZero();
    }

    @Test
    void testWithoutInput()
            throws Exception
    {
        AtomicInteger opened = new AtomicInteger();
        List<Page> output = new ArrayList<>();
        harness.submit(
                harness.newDriver(),
                source(_ -> TestingBatches.pages()),
                ImmutableList.of(operatorFactory(opened, new AtomicInteger(), new PassThroughFunction())),
                sink(2, _ -> collectPages(output)),
                Optional.empty()).awaitSuccess();
        assertThat(output).isEmpty();
        assertThat(opened).hasValue(0);
    }

    // Passes the only input column through, with no proper columns
    private static OperatorFactory operatorFactory(AtomicInteger opened, AtomicInteger closed, TableFunctionDataProcessor function)
    {
        TableFunctionProcessorProvider provider = new TableFunctionProcessorProvider()
        {
            @Override
            public TableFunctionDataProcessor getDataProcessor(ConnectorSession session, ConnectorTableFunctionHandle handle, MemoryContext memoryContext)
            {
                opened.incrementAndGet();
                return new TableFunctionDataProcessor()
                {
                    @Override
                    public TableFunctionProcessorState process(List<Optional<Page>> input)
                    {
                        return function.process(input);
                    }

                    @Override
                    public void close()
                    {
                        closed.incrementAndGet();
                    }
                };
            }
        };
        return StreamingTableFunctionOperator.createOperatorFactory(
                1,
                ID,
                provider,
                TEST_CATALOG_HANDLE,
                HANDLE,
                0,
                1,
                ImmutableList.of(0),
                ImmutableList.of(new PassThroughColumnSpecification(false, 0, 0)),
                ImmutableList.of(BIGINT));
    }

    // Returns every row of the input
    private static class PassThroughFunction
            implements TableFunctionDataProcessor
    {
        private long processedPositions;

        @Override
        public TableFunctionProcessorState process(List<Optional<Page>> input)
        {
            if (input == null) {
                return FINISHED;
            }
            int positions = input.getFirst().orElseThrow().getPositionCount();
            Page result = indexPage(processedPositions, positions);
            processedPositions += positions;
            return usedInputAndProduced(result);
        }
    }

    private static Page indexPage(long firstIndex, int positions)
    {
        long[] indexes = new long[positions];
        for (int position = 0; position < positions; position++) {
            indexes[position] = firstIndex + position;
        }
        return new Page(new LongArrayBlock(positions, Optional.empty(), indexes));
    }

    private static long reservedBytes(DriverContext driverContext)
    {
        return driverContext.getPipelineContext().getTaskContext().getQueryContext().getMemoryPool().getReservedBytes();
    }
}
