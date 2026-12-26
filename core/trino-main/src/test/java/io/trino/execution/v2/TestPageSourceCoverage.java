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

import io.airlift.units.DataSize;
import io.trino.connector.TestingColumnHandle;
import io.trino.execution.executor.scheduler.FairScheduler;
import io.trino.memory.MemoryPool;
import io.trino.metadata.Split;
import io.trino.operator.DriverContext;
import io.trino.operator.TaskContext;
import io.trino.operator.TestingSourcePage;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.connector.MemoryContext;
import io.trino.spi.connector.SourcePage;
import io.trino.split.PageSourceProviderFactory;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.testing.TestingSplit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.stream.LongStream;

import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.execution.SplitRunner.BlockedReason.MEMORY;
import static io.trino.execution.v2.V2DriverHarness.v2TaskContext;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.operator.project.SelectedPositions.positionsList;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.testing.TestingHandles.TEST_CATALOG_HANDLE;
import static io.trino.testing.TestingHandles.TEST_TABLE_HANDLE;
import static io.trino.testing.assertions.Assert.assertEventually;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Timeout(30)
final class TestPageSourceCoverage
{
    private enum Read
    {
        BATCH,
        ACCEPT,
        REFUSE,
    }

    private enum Failure
    {
        NONE,
        LOAD,
        CLOSE,
        UNRESERVED,
    }

    private final ScheduledExecutorService executor = newSingleThreadScheduledExecutor();
    private final FairScheduler scheduler = FairScheduler.newInstance(1);
    private final TaskContext task = v2TaskContext(directExecutor(), executor, TEST_SESSION, DataSize.of(8, MEGABYTE));
    private final MemoryPool pool = task.getQueryContext().getMemoryPool();
    private final DriverContext driver = task.addPipelineContext(0, true, true, false).addDriverContext();
    // Exceed one 64 KiB coarse step so releasing reader-covered bytes visibly lowers "active page".
    private final long[] values = LongStream.range(0, 8192).toArray();
    private final LongArrayBlock block = new LongArrayBlock(values.length, Optional.empty(), values);
    private TestingSourcePage page;
    private byte[] scratch;
    private long initialActive;
    private int closes;
    private boolean consumed;
    private boolean finished;

    @AfterEach
    void tearDown()
    {
        scheduler.close();
        executor.shutdownNow();
        assertThat(closes).isOne();
        assertThat(scratch).isNull();
        assertThat(driver.getV2Accounting().operators()).allSatisfy(operator -> assertThat(operator.operatorMemory().usedBytesOpaque()).isZero());
        assertThat(driver.getMemoryUsage()).isZero();
        assertThat(task.getMemoryReservation().toBytes()).isZero();
        assertThat(pool.getReservedBytes()).isZero();
        assertThat(pool.getReservedRevocableBytes()).isZero();
        assertThat(pool.getTaggedMemoryAllocations(task.getTaskId().queryId())).isEmpty();
    }

    @ParameterizedTest
    @EnumSource(Read.class)
    void testTransfer(Read read)
            throws Exception
    {
        waitForConnector(read, false);
        assertThat(finished).isTrue();
    }

    @ParameterizedTest
    @EnumSource(Read.class)
    void testCancel(Read read)
            throws Exception
    {
        waitForConnector(read, true);
        assertThat(consumed).isFalse();
    }

    private void waitForConnector(Read read, boolean cancel)
            throws Exception
    {
        var pressure = task.aggregateUserMemoryContext().newLocalMemoryContext("pressure");
        try {
            // The initial page (128 KiB step) fits. On load or selection the reader takes
            // ownership of the array and grows scratch. The scan charge falls to one 64 KiB step.
            pressure.setBytes(pool.getFreeBytes() - 192 * 1024);
            TestingExchangeDriver run = submit(read, Failure.NONE);
            run.assertBlocked(MEMORY);
            assertThat(driver.getV2Accounting().operators().getFirst().operatorMemory().blockedFuture().isDone()).isFalse();
            assertThat(consumed).isFalse();
            assertThat(closes).isZero();
            assertThat(page.wasLoaded(0)).isEqualTo(read == Read.BATCH);
            assertThat(page.getPositionCount()).isEqualTo(read == Read.ACCEPT ? 2 : values.length);
            long active = roundUp64KiB(page.getRetainedSizeInBytes() - sizeOf(values));
            assertThat(initialActive).isGreaterThan(active);
            long connector = sizeOf(values) + sizeOf(scratch);
            assertThat(pool.getTaggedMemoryAllocations(task.getTaskId().queryId()))
                    .containsEntry("TableScanBatchSource-ConnectorPageSource", connector)
                    .containsEntry("active page", active);
            assertThat(driver.getMemoryUsage()).isEqualTo(active + connector);
            assertThat(pool.getReservedBytes()).isEqualTo(pressure.getBytes() + active + connector);
            if (cancel) {
                run.owner().get(10, SECONDS).cancel();
                assertThatThrownBy(() -> run.done().get(10, SECONDS)).hasCauseInstanceOf(CancellationException.class);
                return;
            }
            // Grant the reader one byte of headroom. Park the next owner
            // during transfer while the reader still covers the original.
            pressure.setBytes(pressure.getBytes() + pool.getFreeBytes() - 1);
            var sink = driver.getV2Accounting().operators().getLast().operatorMemory();
            assertEventually(() -> assertThat(sink.blockedFuture().isDone()).isFalse());
            run.assertBlocked(MEMORY);
            assertThat(closes).isZero();
            assertThat(driver.getV2Accounting().operators().getFirst().operatorMemory().usedBytesOpaque()).isEqualTo(active + connector);
            long transfer = pool.getTaggedMemoryAllocations(task.getTaskId().queryId()).get("transfer");
            assertThat(transfer).isPositive();
            assertThat(driver.getMemoryUsage()).isEqualTo(active + connector + transfer);
            pressure.setBytes(0);
            run.awaitSuccess();
        }
        finally {
            pressure.close();
        }
    }

    private static long roundUp64KiB(long bytes)
    {
        return bytes == 0 ? 0 : ((bytes + 65_535L) & ~65_535L);
    }

    @ParameterizedTest
    @EnumSource(value = Failure.class, mode = EnumSource.Mode.EXCLUDE, names = "NONE")
    void testBatchFailure(Failure failure)
    {
        assertFailure(Read.BATCH, failure);
    }

    private void assertFailure(Read read, Failure failure)
    {
        TestingExchangeDriver run = submit(read, failure);
        var thrown = assertThatThrownBy(() -> run.done().get(10, SECONDS));
        if (failure == Failure.UNRESERVED) {
            thrown.hasRootCauseInstanceOf(IllegalStateException.class).hasStackTraceContaining("Invalid connector coverage");
        }
        else {
            thrown.hasRootCauseMessage("injected " + failure);
        }
        assertThat(consumed).isEqualTo(failure == Failure.CLOSE);
        assertThat(finished).isFalse();
    }

    private TestingExchangeDriver submit(Read read, Failure failure)
    {
        PlanNodeId id = new PlanNodeId("scan");
        PageSourceProviderFactory provider = (_, _) -> (_, _, _, _, _, _, memory) -> new Reader(memory, read, failure);
        var column = new TestingColumnHandle("x");
        EndpointFactory<Source> scan = TableScanBatchSource.createOperatorFactory(0, id, provider, TEST_TABLE_HANDLE, Optional.empty(), List.of(column), List.of(BIGINT), DynamicFilter.EMPTY, newSimpleAggregatedMemoryContext());
        Operator select = (input, output) -> output.emitFinal(input.select(positionsList(new int[] {1, 3}, 0, 2)));
        boolean narrow = read == Read.ACCEPT || read == Read.REFUSE;
        List<OperatorFactory> operators = narrow ? List.of(new OperatorFactory(1, id, "select", _ -> select)) : List.of();
        var sink = new EndpointFactory<Sink>(2, id, "sink", context -> new Sink()
        {
            private final OperatorMemory memory = OperatorMemory.create(context);
            private final OperatorMemory.Allocation storage = memory.allocate("transfer");
            private Page kept;

            @Override
            public boolean emit(Batch input)
            {
                assertThat(BIGINT.getLong(input.block(0), 0)).isEqualTo(narrow ? 1 : 0);
                consumed = true;
                kept = input.retainFinal(storage, 0);
                return true;
            }

            @Override
            public void finish()
            {
                assertThat(closes).isOne();
                assertThat(driver.getMemoryUsage()).isEqualTo(kept.getRetainedSizeInBytes());
                var data = ((LongArrayBlock) kept.getBlock(0).getUnderlyingValueBlock()).getRawValues();
                assertThat(data).isNotSameAs(values);
                assertThat(kept.getPositionCount()).isEqualTo(narrow ? 2 : values.length);
                for (int i = 0; i < kept.getPositionCount(); i++) {
                    assertThat(BIGINT.getLong(kept.getBlock(0), i)).isEqualTo(narrow ? 2 * i + 1 : i);
                }
                finished = true;
            }

            @Override
            public void close()
            {
                kept = null;
                memory.close();
            }
        });
        return TestingExchangeDriver.submit(scheduler, driver, scan, operators, sink, Optional.of(new Split(TEST_CATALOG_HANDLE, TestingSplit.createLocalSplit())), () -> {
            scan.close();
            sink.close();
        });
    }

    private final class Reader
            implements ConnectorPageSource.WithPageMemory
    {
        private final MemoryContext memory;
        private final Read read;
        private final Failure failure;

        Reader(MemoryContext memory, Read read, Failure failure)
        {
            this.memory = memory;
            this.read = read;
            this.failure = failure;
        }

        @Override
        public SourcePage getNextSourcePage()
        {
            page = new TestingSourcePage(values.length, block)
            {
                @Override
                public Page getPage()
                {
                    reserve();
                    return super.getPage();
                }

                @Override
                public Block getBlock(int channel)
                {
                    reserve();
                    return super.getBlock(channel);
                }

                @Override
                public boolean trySelectPositions(int[] positions, int offset, int size)
                {
                    reserve();
                    if (read == Read.REFUSE) {
                        return false;
                    }
                    selectPositions(positions.clone(), offset, size);
                    return true;
                }
            };
            return page;
        }

        private void reserve()
        {
            if (scratch == null) {
                initialActive = pool.getTaggedMemoryAllocations(task.getTaskId().queryId()).getOrDefault("active page", 0L);
                scratch = new byte[128 * 1024];
                memory.setBytes(failure == Failure.UNRESERVED ? sizeOf(values) - 1 : sizeOf(values) + sizeOf(scratch));
                if (failure == Failure.LOAD) {
                    throw new IllegalStateException("injected LOAD");
                }
            }
        }

        @Override
        public long coveredBytes(MemoryContext context, SourcePage current)
        {
            assertThat(context).isSameAs(memory);
            assertThat(current).isSameAs(page);
            return scratch == null ? 0 : sizeOf(values);
        }

        @Override
        public boolean isFinished()
        {
            return page != null;
        }

        @Override
        public long getCompletedBytes()
        {
            return 0;
        }

        @Override
        public long getReadTimeNanos()
        {
            return 0;
        }

        @Override
        public void close()
        {
            closes++;
            if (consumed) {
                assertThat(pool.getTaggedMemoryAllocations(task.getTaskId().queryId()).get("transfer")).isPositive();
            }
            scratch = null;
            memory.setBytes(0);
            if (failure == Failure.CLOSE) {
                throw new IllegalStateException("injected CLOSE");
            }
        }
    }
}
