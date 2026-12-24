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
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import io.airlift.units.DataSize;
import io.trino.connector.TestingColumnHandle;
import io.trino.execution.buffer.OutputBufferStateMachine;
import io.trino.execution.buffer.PartitionedOutputBuffer;
import io.trino.execution.buffer.PipelinedOutputBuffers;
import io.trino.execution.buffer.PipelinedOutputBuffers.OutputBufferId;
import io.trino.execution.executor.scheduler.FairScheduler;
import io.trino.execution.v2.scheduler.DriverScheduler.DownstreamFinishedException;
import io.trino.memory.MemoryPool;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.metadata.Split;
import io.trino.operator.DriverContext;
import io.trino.operator.TaskContext;
import io.trino.operator.TestingSourcePage;
import io.trino.plugin.base.metrics.LongCount;
import io.trino.plugin.base.util.Lazy;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.connector.MemoryContext;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.metrics.Metrics;
import io.trino.split.PageSourceProviderFactory;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.testing.TestingSplit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ScheduledExecutorService;
import java.util.stream.LongStream;

import static com.google.common.util.concurrent.Futures.getDone;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.execution.SplitRunner.BlockedReason.MEMORY;
import static io.trino.execution.SplitRunner.BlockedReason.SOURCE;
import static io.trino.execution.buffer.PipelinedOutputBuffers.BufferType.PARTITIONED;
import static io.trino.execution.buffer.TestingPagesSerdes.createTestingPagesSerdeFactory;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.testing.TestingHandles.TEST_CATALOG_HANDLE;
import static io.trino.testing.TestingHandles.TEST_TABLE_HANDLE;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static java.util.function.Function.identity;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// A pending reservation gates the next ready read, including the first.
/// A finished reader can close. Lazy growth during delivery is separate.
@Timeout(30)
final class TestScanPendingMemory
{
    private enum Read
    {
        NULL_PAGE,
        EMPTY_PAGE,
        FIRST_PAGE,
        LEGACY_RELEASE,
        REPEATED_YIELD,
        SOURCE_WAIT,
        BUFFERED_ROW,
        BUFFERED_ROW_CONNECTOR_WAIT,
        BUFFERED_ROW_LEND_WAIT,
        END,
        ON_BLOCK,
        READY_ON_BLOCK,
        ON_OPEN,
        // like a reader that prunes the whole split from its footer
        FINISHED_AT_OPEN,
    }

    private static final OutputBufferId OUTPUT = new OutputBufferId(0);
    private static final int ROWS = 256; // publish immediately in TaskOutputSink
    private static final int HEADROOM = 96 * 1024;
    private static final int BUFFER_SIZE = 128 * 1024;
    private static final long FOOTER_BYTES = 1_234;
    private static final long FOOTER_READ_NANOS = 5_678;
    private static final Metrics FOOTER_METRICS = new Metrics(ImmutableMap.of("footer reads", new LongCount(1)));

    private final ScheduledExecutorService executor = newSingleThreadScheduledExecutor();
    private final FairScheduler scheduler = FairScheduler.newInstance(1);
    private final TaskContext task = V2DriverHarness.v2TaskContext(directExecutor(), executor, TEST_SESSION, DataSize.of(8, MEGABYTE));
    private final MemoryPool pool = task.getQueryContext().getMemoryPool();
    private final LocalMemoryContext pressure = task.aggregateUserMemoryContext().newLocalMemoryContext("pressure");
    private final DriverContext driver = task.addPipelineContext(0, true, true, false).addDriverContext();
    private final PartitionedOutputBuffer output = new PartitionedOutputBuffer(
            task.getTaskId().attemptId(),
            new OutputBufferStateMachine(task.getTaskId(), directExecutor()),
            PipelinedOutputBuffers.createInitial(PARTITIONED).withBuffer(OUTPUT, 0).withNoMoreBufferIds(),
            DataSize.of(1, MEGABYTE),
            Lazy.from(() -> task.aggregateUserMemoryContext().newLocalMemoryContext("output")),
            directExecutor());
    private final SettableFuture<Void> downstreamFinished = SettableFuture.create();
    private final CompletableFuture<Void> secondYield = new CompletableFuture<>();
    private final CompletableFuture<Void> endOfInput = new CompletableFuture<>();
    private final Block block = new LongArrayBlock(ROWS, Optional.empty(), LongStream.range(0, ROWS).toArray());

    private int polls;
    private int closes;
    private byte[] first;
    private byte[] second;
    private ListenableFuture<Void> firstReservation;
    private long freeAtSecondPoll;
    private boolean pendingAtSecondPoll;
    private boolean pendingAtClose;
    private long activeAtLoad;
    private long retainedAfterLoad;

    @AfterEach
    void tearDown()
    {
        pressure.close();
        endOfInput.complete(null);
        scheduler.close();
        output.destroy();
        executor.shutdownNow();
        assertThat(closes).isOne();
        assertThat(first).isNull();
        assertThat(second).isNull();
        assertThat(firstReservation).isNotNull();
        assertThat(firstReservation.isDone()).isTrue();
        assertThat(driver.getV2Accounting().operators()).allSatisfy(operator -> assertThat(operator.operatorMemory().usedBytesOpaque()).isZero());
        assertThat(driver.getMemoryUsage()).isZero();
        assertThat(task.getMemoryReservation().toBytes()).isZero();
        assertThat(pool.getReservedBytes()).isZero();
        assertThat(pool.getReservedRevocableBytes()).isZero();
        assertThat(pool.getTaggedMemoryAllocations(task.getTaskId().queryId())).isEmpty();
    }

    @ParameterizedTest
    @CsvSource({"NULL_PAGE, false", "EMPTY_PAGE, false", "FIRST_PAGE, false", "NULL_PAGE, true"})
    void testPendingFetch(Read read, boolean cancel)
            throws Exception
    {
        pressure.setBytes(pool.getFreeBytes() - HEADROOM);
        TestingExchangeDriver run = submit(read);
        run.assertBlocked(MEMORY);

        assertThat(polls).isOne();
        assertThat(first).hasSize(BUFFER_SIZE);
        assertThat(second).isNull();
        assertPending(sizeOf(first));
        assertThat(output.getInfo().totalRowsSent()).isZero();
        if (cancel) {
            run.owner().get(10, SECONDS).cancel();
            assertThatThrownBy(() -> run.done().get(10, SECONDS)).hasCauseInstanceOf(CancellationException.class);
            assertThat(pendingAtClose).isTrue();
            assertThat(firstReservation.isDone()).isTrue();
            assertThat(pool.getFreeBytes()).isEqualTo(HEADROOM);
            assertThat(output.getInfo().totalRowsSent()).isZero();
            return;
        }

        pressure.setBytes(0);
        run.awaitSuccess();
        assertThat(polls).isEqualTo(read == Read.FIRST_PAGE ? 1 : 2);
        assertThat(pendingAtSecondPoll).isFalse();
        assertThat(pendingAtClose).isFalse();
        assertOutput();
    }

    @Test
    void testGrantedFetch()
            throws Exception
    {
        submit(Read.NULL_PAGE).awaitSuccess();
        assertThat(polls).isEqualTo(2);
        assertThat(pendingAtSecondPoll).isFalse();
        assertThat(freeAtSecondPoll).isPositive();
        assertThat(pendingAtClose).isFalse();
        assertOutput();
    }

    @Test
    void testFinishedReaderClosesWithoutGrant()
            throws Exception
    {
        pressure.setBytes(pool.getFreeBytes() - HEADROOM);
        submit(Read.END).awaitSuccess();
        assertThat(polls).isOne();
        assertThat(pendingAtClose).isTrue();
        assertThat(firstReservation.isDone()).isTrue();
        assertThat(pool.getFreeBytes()).isEqualTo(HEADROOM);
        assertThat(output.getInfo().totalRowsSent()).isZero();
    }

    @Test
    void testLegacyReleaseNeedsOutsideCredit()
            throws Exception
    {
        pressure.setBytes(pool.getFreeBytes() - HEADROOM);
        TestingExchangeDriver run = submit(Read.LEGACY_RELEASE);
        run.assertBlocked(MEMORY);
        assertThat(polls).isOne();
        assertPending(sizeOf(first));
        pressure.setBytes(0);
        run.awaitSuccess();
        assertThat(polls).isEqualTo(2);
        assertThat(pendingAtSecondPoll).isFalse();
        assertThat(output.getInfo().totalRowsSent()).isZero();
    }

    @Test
    void testRepeatedYieldNeedsTwoGrants()
            throws Exception
    {
        pressure.setBytes(pool.getFreeBytes() - HEADROOM);
        TestingExchangeDriver run = submit(Read.REPEATED_YIELD);
        run.assertBlocked(MEMORY);
        assertThat(polls).isOne();
        assertPending(sizeOf(first));
        assertThat(second).isNull();

        // Grant only the first buffer. The next empty result must park again.
        pressure.setBytes(pressure.getBytes() - sizeOf(first));
        secondYield.get(10, SECONDS);
        run.assertBlocked(MEMORY);
        assertThat(polls).isEqualTo(2);
        assertThat(firstReservation.isDone()).isTrue();
        assertThat(second).hasSize(BUFFER_SIZE).isNotSameAs(first);
        var operator = driver.getV2Accounting().operators().getFirst();
        var secondReservation = operator.memoryBlockedFuture();
        assertThat(secondReservation).isNotSameAs(firstReservation);
        assertThat(secondReservation.isDone()).isFalse();
        assertThat(pool.getTaggedMemoryAllocations(task.getTaskId().queryId()))
                .containsEntry(operator.operatorType() + "-ConnectorPageSource", sizeOf(first) + sizeOf(second));
        assertThat(pool.getFreeBytes()).isEqualTo(HEADROOM - sizeOf(second));
        assertThat(output.getInfo().totalRowsSent()).isZero();

        pressure.setBytes(0);
        run.awaitSuccess();
        assertThat(secondReservation.isDone()).isTrue();
        assertThat(polls).isEqualTo(3);
        assertOutput();
    }

    @Test
    void testReadySourceStillNeedsMemoryUntilStop()
            throws Exception
    {
        pressure.setBytes(pool.getFreeBytes() - HEADROOM);
        TestingExchangeDriver run = submit(Read.SOURCE_WAIT);
        run.assertBlocked(SOURCE);
        assertPending(sizeOf(first));
        endOfInput.complete(null);
        run.assertBlocked(MEMORY);
        assertPending(sizeOf(first));
        downstreamFinished.set(null);
        assertThatThrownBy(() -> run.done().get(10, SECONDS)).hasCauseInstanceOf(DownstreamFinishedException.class);
        assertThat(polls).isOne();
        assertThat(pendingAtClose).isTrue();
        assertThat(output.getInfo().totalRowsSent()).isZero();
    }

    @ParameterizedTest
    @CsvSource({"BUFFERED_ROW, 1", "BUFFERED_ROW_CONNECTOR_WAIT, 1", "BUFFERED_ROW_LEND_WAIT, 2"})
    void testBatchFlushesPriorRowBeforeMemoryWait(Read read, int rows)
            throws Exception
    {
        pressure.setBytes(pool.getFreeBytes() - HEADROOM);
        TestingExchangeDriver run = submit(read);
        run.assertBlocked(MEMORY);
        assertThat(polls).isEqualTo(2);
        assertPending(sizeOf(first));
        assertThat(output.getInfo().totalRowsSent()).isOne();
        var pages = getDone(output.get(OUTPUT, 0, DataSize.of(1, MEGABYTE))).serializedPages();
        assertThat(pages).hasSize(1);
        Page page = createTestingPagesSerdeFactory().createDeserializer(Optional.empty()).deserialize(pages.getFirst());
        assertThat(page.getPositionCount()).isOne();
        assertThat(page.getChannelCount()).isOne();
        assertThat(page.getBlock(0).isNull(0)).isFalse();
        assertThat(BIGINT.getLong(page.getBlock(0), 0)).isZero();
        output.acknowledge(OUTPUT, 1);
        assertPending(sizeOf(first));
        pressure.setBytes(0);
        run.awaitSuccess();
        assertThat(polls).isEqualTo(3);
        assertThat(output.getInfo().totalRowsSent()).isEqualTo(rows);
        if (rows == 2) {
            pages = getDone(output.get(OUTPUT, 1, DataSize.of(1, MEGABYTE))).serializedPages();
            assertThat(pages).hasSize(1);
            page = createTestingPagesSerdeFactory().createDeserializer(Optional.empty()).deserialize(pages.getFirst());
            assertThat(page.getPositionCount()).isOne();
            assertThat(BIGINT.getLong(page.getBlock(0), 0)).isOne();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testBatchConnectorGrowthOnBlockAccess(boolean underPressure)
            throws Exception
    {
        if (underPressure) {
            pressure.setBytes(pool.getFreeBytes() - HEADROOM);
        }
        TestingExchangeDriver run = submit(Read.ON_BLOCK);
        // The next source wait holds the reader open after synchronous
        // delivery, without supplying any pool credit.
        run.assertBlocked(SOURCE);
        assertThat(polls).isOne();
        assertThat(retainedAfterLoad).isPositive();
        assertThat(activeAtLoad).isEqualTo(roundUp64KiB(retainedAfterLoad));
        assertThat(firstReservation.isDone()).isEqualTo(!underPressure);
        if (underPressure) {
            assertPending(sizeOf(first));
        }
        assertOutput();
        assertThat(firstReservation.isDone()).isEqualTo(!underPressure);
        pressure.setBytes(0);
        endOfInput.complete(null);
        run.awaitSuccess();
    }

    @Test
    void testReadyAfterBlockAccess()
            throws Exception
    {
        pressure.setBytes(pool.getFreeBytes() - HEADROOM);
        TestingExchangeDriver run = submit(Read.READY_ON_BLOCK);
        run.assertBlocked(MEMORY);
        assertThat(retainedAfterLoad).isPositive();
        assertThat(activeAtLoad).isEqualTo(roundUp64KiB(retainedAfterLoad));
        assertThat(polls).isOne();
        assertThat(second).isNull();
        assertPending(sizeOf(first));
        assertThat(pool.getTaggedMemoryAllocations(task.getTaskId().queryId())).doesNotContainKey("active page");
        // Page one is already usable. Acknowledging it cannot grant the reader.
        assertOutput();
        assertPending(sizeOf(first));
        assertThat(second).isNull();

        pressure.setBytes(0);
        run.awaitSuccess();
        assertThat(polls).isEqualTo(2);
        assertThat(pendingAtSecondPoll).isFalse();
        assertThat(freeAtSecondPoll).isPositive();
        assertOutput(1);
    }

    @Test
    void testReservationAtOpen()
            throws Exception
    {
        pressure.setBytes(pool.getFreeBytes() - HEADROOM);
        TestingExchangeDriver run = submit(Read.ON_OPEN);
        run.assertBlocked(MEMORY);
        assertThat(polls).isZero();
        assertThat(output.getInfo().totalRowsSent()).isZero();
        assertPending(sizeOf(first));

        pressure.setBytes(0);
        run.awaitSuccess();
        assertThat(polls).isOne();
        assertOutput();
    }

    /// The source is finished when it opens, so the scan never reads a page,
    /// but it still records the connector's input.
    @Test
    void testFinishedAtOpenRecordsInput()
            throws Exception
    {
        submit(Read.FINISHED_AT_OPEN).awaitSuccess();
        assertThat(polls).isZero();
        assertThat(output.getInfo().totalRowsSent()).isZero();
        var stats = driver.getOperatorStats().getFirst();
        assertThat(stats.getPhysicalInputDataSize().toBytes()).isEqualTo(FOOTER_BYTES);
        assertThat(stats.getPhysicalInputPositions()).isZero();
        assertThat(stats.getPhysicalInputReadTime().roundTo(NANOSECONDS)).isEqualTo(FOOTER_READ_NANOS);
        assertThat(stats.getConnectorMetrics()).isEqualTo(FOOTER_METRICS);
        var totals = driver.getDriverStats();
        assertThat(totals.getPhysicalInputDataSize().toBytes()).isEqualTo(FOOTER_BYTES);
        assertThat(totals.getPhysicalInputPositions()).isZero();
        assertThat(totals.getPhysicalInputReadTime().roundTo(NANOSECONDS)).isEqualTo(FOOTER_READ_NANOS);
        assertThat(totals.getProcessedInputDataSize().toBytes()).isZero();
        assertThat(totals.getProcessedInputPositions()).isZero();
    }

    private void assertPending(long connectorBytes)
    {
        var scan = driver.getV2Accounting().operators().getFirst();
        assertThat(scan.memoryBlockedFuture()).isSameAs(firstReservation);
        assertThat(firstReservation.isDone()).isFalse();
        assertThat(pool.getFreeBytes()).isNegative();
        assertThat(pool.getTaggedMemoryAllocations(task.getTaskId().queryId()))
                .containsEntry(scan.operatorType() + "-ConnectorPageSource", connectorBytes);
        assertThat(closes).isZero();
    }

    private static long roundUp64KiB(long bytes)
    {
        return bytes == 0 ? 0 : ((bytes + 65_535L) & ~65_535L);
    }

    private void assertOutput()
            throws Exception
    {
        assertOutput(0);
    }

    private void assertOutput(int token)
            throws Exception
    {
        var info = output.getInfo();
        assertThat(info.totalRowsSent()).isEqualTo((token + 1L) * ROWS);
        assertThat(info.totalBufferedBytes()).isPositive();
        assertThat(pool.getTaggedMemoryAllocations(task.getTaskId().queryId())).containsEntry("output", info.totalBufferedBytes());
        var pages = getDone(output.get(OUTPUT, token, DataSize.of(1, MEGABYTE))).serializedPages();
        assertThat(pages).hasSize(1);
        Page page = createTestingPagesSerdeFactory().createDeserializer(Optional.empty()).deserialize(pages.getFirst());
        assertThat(page.getChannelCount()).isOne();
        assertThat(page.getPositionCount()).isEqualTo(ROWS);
        for (int position = 0; position < ROWS; position++) {
            assertThat(page.getBlock(0).isNull(position)).isFalse();
            assertThat(BIGINT.getLong(page.getBlock(0), position)).isEqualTo(token * ROWS + position);
        }
        output.acknowledge(OUTPUT, token + 1L);
    }

    private TestingExchangeDriver submit(Read read)
    {
        var id = new PlanNodeId("scan");
        PageSourceProviderFactory provider = (_, _) -> (_, _, _, _, _, _, memory) -> new Reader(read, memory);
        var column = new TestingColumnHandle("x");
        EndpointFactory<Source> scan = TableScanBatchSource.createOperatorFactory(0, id, provider, TEST_TABLE_HANDLE, Optional.empty(), List.of(column), List.of(BIGINT), DynamicFilter.EMPTY, newSimpleAggregatedMemoryContext());
        EndpointFactory<Sink> sink = read == Read.SOURCE_WAIT
                ? new EndpointFactory<>(1, id, "stop", context -> {
            context.control().stopWhen(downstreamFinished);
            return _ -> {
                throw new AssertionError("Unexpected output while waiting for memory");
            };
        })
                : TaskOutputSink.createFactory(1, id, output, identity(), Optional.of(List.of(0)), List.of(BIGINT), createTestingPagesSerdeFactory(), Optional.empty());
        return TestingExchangeDriver.submit(scheduler, driver, scan, List.of(), sink, Optional.of(new Split(TEST_CATALOG_HANDLE, TestingSplit.createLocalSplit())), () -> {
            scan.close();
            sink.close();
        });
    }

    private final class Reader
            implements ConnectorPageSource
    {
        private final Read read;
        private final MemoryContext memory;

        Reader(Read read, MemoryContext memory)
        {
            this.read = read;
            this.memory = memory;
            if (read == Read.ON_OPEN || read == Read.FINISHED_AT_OPEN) {
                reserveFirst();
            }
        }

        @Override
        public SourcePage getNextSourcePage()
        {
            polls++;
            assertThat(polls).isLessThanOrEqualTo(3);
            if (read == Read.BUFFERED_ROW || read == Read.BUFFERED_ROW_CONNECTOR_WAIT || read == Read.BUFFERED_ROW_LEND_WAIT) {
                if (polls == 1) {
                    return SourcePage.create(block.getRegion(0, 1));
                }
                if (polls == 2) {
                    assertThat(output.getInfo().totalRowsSent()).isZero();
                    reserveFirst();
                    if (read == Read.BUFFERED_ROW_CONNECTOR_WAIT) {
                        // like a reader waiting before it allocates a range
                        memory.waitForMemory();
                    }
                    if (read == Read.BUFFERED_ROW_LEND_WAIT) {
                        return SourcePage.create(block.getRegion(1, 1));
                    }
                }
                else {
                    assertThat(firstReservation.isDone()).isTrue();
                }
                return null;
            }
            if (polls == 1) {
                if (read != Read.ON_BLOCK && read != Read.READY_ON_BLOCK && read != Read.ON_OPEN) {
                    reserveFirst();
                }
                return switch (read) {
                    case NULL_PAGE, LEGACY_RELEASE, REPEATED_YIELD, SOURCE_WAIT, END -> null;
                    case BUFFERED_ROW, BUFFERED_ROW_CONNECTOR_WAIT, BUFFERED_ROW_LEND_WAIT, FINISHED_AT_OPEN -> throw new AssertionError();
                    case EMPTY_PAGE -> SourcePage.create(block.getRegion(0, 0));
                    case FIRST_PAGE, ON_OPEN -> SourcePage.create(block);
                    case ON_BLOCK, READY_ON_BLOCK -> pageWithReaderScratch();
                };
            }

            if (polls == 3) {
                assertThat(read).isEqualTo(Read.REPEATED_YIELD);
                assertThat(driver.getV2Accounting().operators().getFirst().memoryBlockedFuture().isDone()).isTrue();
                return SourcePage.create(block);
            }
            freeAtSecondPoll = pool.getFreeBytes();
            pendingAtSecondPoll = !firstReservation.isDone();
            if (read == Read.LEGACY_RELEASE) {
                first = null;
                memory.setBytes(0);
                return null;
            }
            second = new byte[BUFFER_SIZE];
            memory.setBytes(sizeOf(first) + sizeOf(second));
            assertThat(pool.getTaggedMemoryAllocations(task.getTaskId().queryId()))
                    .containsEntry(driver.getV2Accounting().operators().getFirst().operatorType() + "-ConnectorPageSource", sizeOf(first) + sizeOf(second));
            assertThat(pendingAtSecondPoll).isFalse();
            if (read == Read.READY_ON_BLOCK) {
                return SourcePage.create(new LongArrayBlock(ROWS, Optional.empty(), LongStream.range(ROWS, 2L * ROWS).toArray()));
            }
            if (read == Read.REPEATED_YIELD) {
                secondYield.complete(null);
                return SourcePage.create(block.getRegion(0, 0));
            }
            return SourcePage.create(block);
        }

        private SourcePage pageWithReaderScratch()
        {
            return new TestingSourcePage(ROWS, block)
            {
                @Override
                public Block getBlock(int channel)
                {
                    // The result already fits in the page. Only separate
                    // reader scratch grows on the first access.
                    if (!wasLoaded(channel)) {
                        activeAtLoad = pool.getTaggedMemoryAllocations(task.getTaskId().queryId()).getOrDefault("active page", 0L);
                        reserveFirst();
                    }
                    Block result = super.getBlock(channel);
                    retainedAfterLoad = getRetainedSizeInBytes();
                    return result;
                }
            };
        }

        private void reserveFirst()
        {
            first = new byte[BUFFER_SIZE];
            memory.setBytes(sizeOf(first));
            // Observe the operator future without using it to steer the reader.
            firstReservation = driver.getV2Accounting().operators().getFirst().memoryBlockedFuture();
        }

        @Override
        public boolean isFinished()
        {
            return switch (read) {
                case FINISHED_AT_OPEN -> true;
                case FIRST_PAGE, ON_OPEN, END -> polls >= 1;
                case NULL_PAGE, EMPTY_PAGE, READY_ON_BLOCK, LEGACY_RELEASE -> polls >= 2;
                case REPEATED_YIELD, BUFFERED_ROW, BUFFERED_ROW_CONNECTOR_WAIT, BUFFERED_ROW_LEND_WAIT -> polls >= 3;
                case SOURCE_WAIT -> false;
                case ON_BLOCK -> endOfInput.isDone();
            };
        }

        @Override
        public CompletableFuture<?> isBlocked()
        {
            return polls == 1 && (read == Read.ON_BLOCK || read == Read.SOURCE_WAIT) ? endOfInput : NOT_BLOCKED;
        }

        @Override
        public long getCompletedBytes()
        {
            return read == Read.FINISHED_AT_OPEN ? FOOTER_BYTES : 0;
        }

        @Override
        public long getReadTimeNanos()
        {
            return read == Read.FINISHED_AT_OPEN ? FOOTER_READ_NANOS : 0;
        }

        @Override
        public Metrics getMetrics()
        {
            return read == Read.FINISHED_AT_OPEN ? FOOTER_METRICS : Metrics.EMPTY;
        }

        @Override
        public void close()
        {
            closes++;
            pendingAtClose = firstReservation != null && !firstReservation.isDone();
            first = null;
            second = null;
            memory.setBytes(0);
        }
    }
}
