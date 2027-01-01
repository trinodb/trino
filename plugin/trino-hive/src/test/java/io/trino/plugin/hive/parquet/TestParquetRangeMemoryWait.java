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
package io.trino.plugin.hive.parquet;

import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import io.airlift.stats.TestingGcMonitor;
import io.airlift.units.DataSize;
import io.trino.execution.SplitRunner.BlockedReason;
import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import io.trino.execution.TaskStateMachine;
import io.trino.execution.executor.scheduler.FairScheduler;
import io.trino.execution.v2.Batch;
import io.trino.execution.v2.Driver;
import io.trino.execution.v2.EndpointFactory;
import io.trino.execution.v2.Sink;
import io.trino.execution.v2.Source;
import io.trino.execution.v2.scheduler.DriverScheduler;
import io.trino.execution.v2.scheduler.DriverScheduler.DownstreamFinishedException;
import io.trino.filesystem.TrinoInput;
import io.trino.filesystem.local.LocalInputFile;
import io.trino.memory.MemoryPool;
import io.trino.memory.QueryContext;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.metadata.Split;
import io.trino.operator.DriverContext;
import io.trino.operator.DriverYieldScanner;
import io.trino.operator.SourceOperator;
import io.trino.operator.TableScanOperator.TableScanOperatorFactory;
import io.trino.operator.TaskContext;
import io.trino.parquet.ParquetReaderOptions;
import io.trino.parquet.writer.ParquetWriterOptions;
import io.trino.plugin.base.metrics.FileFormatDataSourceStats;
import io.trino.plugin.hive.HiveColumnHandle;
import io.trino.plugin.hive.HiveConfig;
import io.trino.plugin.hive.StagedHiveScan.Route;
import io.trino.spi.Page;
import io.trino.spi.QueryId;
import io.trino.spi.block.Block;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.MemoryContext;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.type.Type;
import io.trino.spiller.SpillSpaceTracker;
import io.trino.split.PageSourceProviderFactory;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.testing.TestingSplit;
import jakarta.annotation.Nullable;
import org.joda.time.DateTimeZone;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Random;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.concurrent.MoreFutures.getFutureValue;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.units.DataSize.Unit.GIGABYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.execution.SplitRunner.BlockedReason.MEMORY;
import static io.trino.execution.SplitRunner.BlockedReason.OUTPUT;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.metastore.HiveType.HIVE_LONG;
import static io.trino.parquet.ParquetTestUtils.writeParquetFile;
import static io.trino.plugin.hive.HiveColumnHandle.ColumnType.REGULAR;
import static io.trino.plugin.hive.HiveColumnHandle.createBaseColumn;
import static io.trino.plugin.hive.StagedHiveScan.addExactV2TaskContext;
import static io.trino.plugin.hive.StagedHiveScan.createScanTask;
import static io.trino.plugin.hive.StagedHiveScan.inCall;
import static io.trino.plugin.hive.StagedHiveScan.operatorMemoryFuture;
import static io.trino.plugin.hive.StagedHiveScan.v2ScanSource;
import static io.trino.spi.predicate.Domain.singleValue;
import static io.trino.spi.predicate.TupleDomain.withColumnDomains;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.testing.TestingHandles.TEST_CATALOG_HANDLE;
import static io.trino.testing.TestingHandles.TEST_TABLE_HANDLE;
import static java.lang.Math.min;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * Reads a real Parquet file through the Hive factory, with the memory context
 * each engine gives a split, while another reservation leaves room for half of
 * a range. The range reader books its range before it requests the bytes in
 * every engine. Only the V2 batch scan loads blocks inside its connector call,
 * so only it can wait for that booking before the range is requested. Stock
 * requests the range at once and is held back only afterward.
 * <p>
 * The footer read fetches the end of the file, including the end of the column
 * chunk. A wait before the range request is not a wait before every payload byte.
 */
@Timeout(30)
final class TestParquetRangeMemoryWait
{
    private static final int ROWS = 10_000;
    // random values barely compress, so the column chunk outgrows the footer read
    private static final List<Long> VALUES = new Random(42).longs(ROWS).boxed().toList();
    private static final ParquetReaderOptions OPTIONS = ParquetReaderOptions.defaultOptions();
    private static final long FOOTER_READ = OPTIONS.getFooterReadSize().toBytes();
    // Hive's root memory context reports in 1 MiB steps, so the file's small range books one step
    private static final long BOOKING = DataSize.of(1, MEGABYTE).toBytes();
    private static final long HEADROOM = BOOKING / 2;
    private static final String RANGE_READER = "io.trino.parquet.AbstractParquetDataSource$ReferenceCountedReader";
    private static final String CONNECTOR_TAG = "-ConnectorPageSource";
    private static final HiveColumnHandle COLUMN = createBaseColumn("value", 0, HIVE_LONG, BIGINT, REGULAR, Optional.empty());
    private static final List<ColumnHandle> COLUMNS = List.of(COLUMN);
    private static final List<Type> TYPES = List.of(BIGINT);
    private static final PlanNodeId SCAN_ID = new PlanNodeId("scan");
    private static final PlanNodeId SINK_ID = new PlanNodeId("sink");

    private final ScheduledExecutorService executor = newSingleThreadScheduledExecutor(daemonThreadsNamed("test-parquet-range-memory-wait-%s"));
    private final FairScheduler scheduler = FairScheduler.newInstance(1);
    private final TaskContext task = addExactV2TaskContext(
            new QueryContext(
                    new QueryId("test_query"),
                    DataSize.of(256, MEGABYTE),
                    new MemoryPool(DataSize.of(8, MEGABYTE)),
                    0L,
                    new TestingGcMonitor(),
                    directExecutor(),
                    DriverYieldScanner.NOOP,
                    executor,
                    DataSize.of(1, GIGABYTE),
                    new SpillSpaceTracker(DataSize.of(1, GIGABYTE))),
            new TaskStateMachine(new TaskId(new StageId("test_query", 0), 0, 0), directExecutor()),
            TEST_SESSION);
    private final MemoryPool pool = task.getQueryContext().getMemoryPool();

    @AfterEach
    void tearDown()
    {
        scheduler.close();
        executor.shutdownNow();
        assertThat(task.getMemoryReservation().toBytes()).isZero();
        assertThat(pool.getReservedBytes()).isZero();
    }

    @Test
    void testPruningBooksQueryMemoryBeforeReading(@TempDir Path directory)
            throws Exception
    {
        File file = writeFile(directory);
        ScanReads reads = new ScanReads(task.getQueryContext(), file);
        List<Read> openingReads = new ArrayList<>();
        PageSourceProviderFactory provider = (_, _) -> (_, _, _, _, _, _, memoryContext) -> {
            // Keep the index outside the footer read and record only the reads made before scanning the first page.
            var options = ParquetReaderOptions.builder(OPTIONS).withFooterReadSize(DataSize.ofBytes(8)).build();
            var predicate = withColumnDomains(Map.of(COLUMN, singleValue(BIGINT, VALUES.getFirst())));
            ConnectorPageSource source = openParquet(file, reads, memoryContext, options, predicate);
            openingReads.addAll(reads.reads());
            return source;
        };
        TableScanOperatorFactory factory = new TableScanOperatorFactory(0, SCAN_ID, SCAN_ID, provider, TEST_TABLE_HANDLE, Optional.empty(), COLUMNS, TYPES, newSimpleAggregatedMemoryContext());
        try (SourceOperator operator = factory.createOperator(newDriver(task))) {
            operator.addSplit(split());
            operator.getOutput();
            assertThat(openingReads).filteredOn(Read::viaRangeReader).isNotEmpty().allSatisfy(read -> {
                assertThat(read.position()).isGreaterThan(4);
                assertThat(read.booked()).isGreaterThanOrEqualTo(read.length());
            });
        }
        assertThat(reads.booking()).isZero();
    }

    /**
     * Like {@code SELECT value FROM t} over one row group while the pool has
     * room for half of the range's booking, until the pressure is relieved.
     */
    @ParameterizedTest
    @EnumSource(Route.class)
    void testRangeBookedBeforeRead(Route route, @TempDir Path directory)
            throws Exception
    {
        File file = writeFile(directory);
        ScanReads reads = new ScanReads(task.getQueryContext(), file);
        List<Long> values = new ArrayList<>();
        DriverContext driver = newDriver(task);
        LocalMemoryContext pressure = task.aggregateUserMemoryContext().newLocalMemoryContext("pressure");
        long pressureBytes = pool.getFreeBytes() - HEADROOM;
        pressure.setBytes(pressureBytes);
        Waiting waiting;
        try {
            waiting = switch (route) {
                case STOCK -> readStock(driver, file, reads, values, pressure);
                case BATCH -> readV2(driver, file, reads, values, pressure);
            };
        }
        finally {
            pressure.close();
        }

        assertThat(values).isEqualTo(VALUES);
        // the scan waited for memory, and the pool held only the pressure and the scan
        assertThat(waiting.memoryPending()).isTrue();
        assertThat(waiting.poolReserved()).isEqualTo(pressureBytes + waiting.driverMemory());
        assertThat(reads.reads()).hasSize(2);
        // the footer is read when the split opens, before anything is booked
        Read footer = reads.reads().get(0);
        assertThat(footer.tail()).isTrue();
        assertThat(footer.length()).isEqualTo(min(file.length(), FOOTER_READ));
        assertThat(footer.end()).isEqualTo(file.length());
        assertThat(footer.viaTrinoDataSource()).isTrue();
        assertThat(footer.viaRangeReader()).isFalse();
        assertThat(footer.booked()).isZero();
        // the demanded range is the file's only column chunk, which follows its 4 byte magic
        Read range = reads.reads().get(1);
        assertThat(range.tail()).isFalse();
        assertThat(range.position()).isEqualTo(4);
        // so part of the range lies before the footer read
        assertThat(range.position()).isLessThan(footer.position());
        assertThat(range.viaTrinoDataSource()).isTrue();
        assertThat(range.viaRangeReader()).isTrue();
        // every engine, stock included, books the range before requesting it
        assertThat(range.booked()).isEqualTo(BOOKING);
        assertThat(reads.booking()).isZero();
        assertThat(reads.closes()).isOne();
        assertThat(driver.getMemoryUsage()).isZero();

        // last, as only this tells the engines apart: whether the scan waited before requesting its range
        if (route == Route.BATCH) {
            assertThat(waiting.reads()).isEqualTo(1);
            assertThat(waiting.booked()).isEqualTo(BOOKING);
            assertThat(range.freeBytes()).isPositive();
        }
        else {
            assertThat(waiting.reads()).isEqualTo(2);
            assertThat(range.freeBytes()).isNegative();
        }
    }

    private enum Stop
    {
        DOWNSTREAM_FINISHED,
        // an operation the driver observes fails as the downstream finishes
        FAILURE_WITH_DOWNSTREAM_FINISHED,
    }

    /**
     * A stop while the batch scan waits for its booking unwinds through Hive's
     * exception wrapper as the stop itself, releases the booking, and never
     * requests the range. A failure the driver observes during the stop
     * surfaces as itself, so it does not pass for a clean stop. The driver
     * is run directly, so this shows what reaches the driver's caller, not
     * how a task fails.
     */
    @ParameterizedTest
    @EnumSource(Stop.class)
    void testStopDuringWaitNeverRequestsRange(Stop stop, @TempDir Path directory)
            throws Exception
    {
        File file = writeFile(directory);
        SettableFuture<Waiting> atStop = SettableFuture.create();
        SettableFuture<Void> operation = SettableFuture.create();
        RuntimeException operationFailure = new IllegalStateException("observed operation failed");
        long pressureBytes = pool.getFreeBytes() - HEADROOM;
        Throwable failure;
        long reservedAfterStop;
        LocalMemoryContext pressure = task.aggregateUserMemoryContext().newLocalMemoryContext("pressure");
        pressure.setBytes(pressureBytes);
        V2Run run = new V2Run(task, file, Optional.of(operation));
        try {
            try (run) {
                assertThat(run.blocked.get(10, SECONDS)).isEqualTo(MEMORY);
                // the stop runs on the only slot, which the waiting scan gave up, so
                // the scan resumes only after everything the stop does is visible
                scheduler.submit(scheduler.createGroup("stop"), 0, _ -> {
                    atStop.set(run.waiting());
                    run.downstreamFinished.set(null);
                    if (stop == Stop.FAILURE_WITH_DOWNSTREAM_FINISHED) {
                        operation.setException(operationFailure);
                    }
                }).get(10, SECONDS);
                failure = catchThrowable(() -> run.done.get(10, SECONDS));
                reservedAfterStop = pool.getReservedBytes();
            }
        }
        finally {
            pressure.close();
        }

        Waiting waiting = getFutureValue(atStop);
        assertThat(waiting.memoryPending()).isTrue();
        assertThat(waiting.poolReserved()).isEqualTo(pressureBytes + waiting.driverMemory());
        assertThat(waiting.booked()).isEqualTo(BOOKING);
        switch (stop) {
            // a clean stop for the split runner, not a Hive read failure
            case DOWNSTREAM_FINISHED -> assertThat(failure).cause()
                    .isInstanceOf(DownstreamFinishedException.class)
                    .hasNoSuppressedExceptions();
            case FAILURE_WITH_DOWNSTREAM_FINISHED -> assertThat(failure).cause()
                    .isSameAs(operationFailure)
                    .hasNoSuppressedExceptions();
        }
        assertThat(operation.isDone()).isEqualTo(stop == Stop.FAILURE_WITH_DOWNSTREAM_FINISHED);
        // only the pressure was still reserved
        assertThat(reservedAfterStop).isEqualTo(pressureBytes);
        assertThat(run.values).isEmpty();
        // a stop is not the end of the input
        assertThat(run.finishes).hasValue(0);
        assertThat(run.reads.reads().getFirst().tail()).isTrue();
        assertThat(run.reads.booking()).isZero();
        assertThat(run.reads.closes()).isOne();
        assertThat(run.driver.getMemoryUsage()).isZero();

        // last, as a scan that reads before it waits has already requested its range
        assertThat(waiting.reads()).isEqualTo(1);
        assertThat(run.reads.reads()).hasSize(1);
    }

    /**
     * Two queries share a pool with room for either batch scan's booking but
     * not both. V2 tasks carry zero guaranteed memory, so both scans first
     * pass their initial active-page charge and lend a page before the holder
     * fills the pool; each scan then books its range and waits. Once the holder
     * leaves, the pool cannot grant either booking, so neither scan requests its
     * range until one of them stops.
     */
    @Test
    void testBookingsOfTwoQueriesOutlastRelief(@TempDir Path directory)
            throws Exception
    {
        File file = writeFile(directory);
        MemoryPool shared = new MemoryPool(DataSize.ofBytes(BOOKING + HEADROOM));
        TaskContext holder = newQuery("holder", shared);
        TaskContext first = newQuery("first", shared);
        TaskContext second = newQuery("second", shared);
        SettableFuture<Waiting> firstAtRelief = SettableFuture.create();
        SettableFuture<Waiting> secondAtRelief = SettableFuture.create();
        SettableFuture<Void> readyToBook = SettableFuture.create();

        LocalMemoryContext pressure = holder.aggregateUserMemoryContext().newLocalMemoryContext("pressure");
        Throwable secondFailure;
        V2Run firstRun = new V2Run(first, file, Optional.empty(), Optional.of(readyToBook));
        V2Run secondRun = new V2Run(second, file, Optional.empty(), Optional.of(readyToBook));
        try (firstRun; secondRun) {
            try {
                // Both scans pass their active-page charge and park in the sink before the holder fills the pool.
                firstRun.pageLent.get(10, SECONDS);
                secondRun.pageLent.get(10, SECONDS);
                scheduler.submit(scheduler.createGroup("fill"), 0, _ -> pressure.setBytes(shared.getMaxBytes())).get(10, SECONDS);
                readyToBook.set(null);
                assertThat(firstRun.blocked.get(10, SECONDS)).isEqualTo(MEMORY);
                assertThat(secondRun.blocked.get(10, SECONDS)).isEqualTo(MEMORY);
                // the holder leaves, and the pool frees nothing until a waiting scan releases its booking
                pressure.setBytes(0);
                // a task gets the only slot, so neither scan is running
                scheduler.submit(scheduler.createGroup("observer"), 0, _ -> {
                    firstAtRelief.set(firstRun.waiting());
                    secondAtRelief.set(secondRun.waiting());
                }).get(10, SECONDS);
                // stopping one scan releases its booking, which lets the other request its range
                secondRun.downstreamFinished.set(null);
                secondFailure = catchThrowable(() -> secondRun.done.get(10, SECONDS));
                firstRun.done.get(10, SECONDS);
            }
            finally {
                readyToBook.set(null);
                pressure.close();
            }
        }

        // after the holder left, both scans still waited, and the pool held only their charges
        Waiting firstWaiting = getFutureValue(firstAtRelief);
        Waiting secondWaiting = getFutureValue(secondAtRelief);
        for (Waiting waiting : List.of(firstWaiting, secondWaiting)) {
            assertThat(waiting.memoryPending()).isTrue();
            assertThat(waiting.booked()).isEqualTo(BOOKING);
            assertThat(waiting.poolFree()).isNegative();
            assertThat(waiting.poolReserved()).isEqualTo(firstWaiting.driverMemory() + secondWaiting.driverMemory());
        }
        assertThat(secondFailure).cause()
                .isInstanceOf(DownstreamFinishedException.class)
                .hasNoSuppressedExceptions();
        assertThat(firstRun.values).isEqualTo(VALUES);
        assertThat(secondRun.values).isEmpty();
        assertThat(firstRun.reads.reads()).hasSize(2);
        assertThat(firstRun.reads.reads().get(1).viaRangeReader()).isTrue();
        assertThat(firstRun.reads.closes()).isOne();
        assertThat(secondRun.reads.closes()).isOne();
        assertThat(firstRun.reads.booking()).isZero();
        assertThat(secondRun.reads.booking()).isZero();
        assertThat(first.getMemoryReservation().toBytes()).isZero();
        assertThat(second.getMemoryReservation().toBytes()).isZero();
        assertThat(shared.getReservedBytes()).isZero();

        // last, as scans that read before they wait have already requested their ranges
        assertThat(firstWaiting.reads()).isEqualTo(1);
        assertThat(secondWaiting.reads()).isEqualTo(1);
        assertThat(firstRun.reads.reads().get(1).freeBytes()).isPositive();
        assertThat(secondRun.reads.reads()).hasSize(1);
    }

    private Waiting readStock(DriverContext driver, File file, ScanReads reads, List<Long> values, LocalMemoryContext pressure)
            throws Exception
    {
        TableScanOperatorFactory factory = new TableScanOperatorFactory(0, SCAN_ID, SCAN_ID, provider(file, reads), TEST_TABLE_HANDLE, Optional.empty(), COLUMNS, TYPES, newSimpleAggregatedMemoryContext());
        try (SourceOperator operator = factory.createOperator(driver)) {
            operator.addSplit(split());
            // the operator requests the range without waiting, and its driver would block only now
            addValues(operator.getOutput(), values);
            Waiting waiting = waiting(reads, driver);
            pressure.setBytes(0);
            while (!operator.isFinished()) {
                addValues(operator.getOutput(), values);
            }
            return waiting;
        }
    }

    private Waiting readV2(DriverContext driver, File file, ScanReads reads, List<Long> values, LocalMemoryContext pressure)
            throws Exception
    {
        SettableFuture<Waiting> atRelief = SettableFuture.create();
        try (V2Run run = new V2Run(driver, file, reads, values)) {
            try {
                assertThat(run.blocked.get(10, SECONDS)).isEqualTo(MEMORY);
                // the relief runs on the only slot, which the waiting scan gave up
                scheduler.submit(scheduler.createGroup("relief"), 0, _ -> {
                    try {
                        atRelief.set(run.waiting());
                    }
                    finally {
                        pressure.setBytes(0);
                    }
                }).get(10, SECONDS);
                run.done.get(10, SECONDS);
                return getFutureValue(atRelief);
            }
            finally {
                pressure.setBytes(0);
            }
        }
    }

    // what a waiting scan holds, read while it is parked
    private static Waiting waiting(ScanReads reads, DriverContext driver)
    {
        MemoryPool memoryPool = reads.query.getMemoryPool();
        return new Waiting(
                reads.reads().size(),
                reads.booking(),
                !operatorMemoryFuture(driver, 0).isDone(),
                driver.getMemoryUsage(),
                memoryPool.getReservedBytes(),
                memoryPool.getFreeBytes());
    }

    private final class V2Run
            implements AutoCloseable
    {
        private final ScanReads reads;
        private final DriverContext driver;
        private final List<Long> values;
        private final SettableFuture<Void> downstreamFinished = SettableFuture.create();
        private final AtomicInteger finishes = new AtomicInteger();
        private final SettableFuture<DriverScheduler> control = SettableFuture.create();
        private final SettableFuture<BlockedReason> blocked = SettableFuture.create();
        private final SettableFuture<Void> pageLent = SettableFuture.create();
        private final ListenableFuture<Void> done;

        private V2Run(TaskContext taskContext, File file, Optional<ListenableFuture<Void>> operation)
        {
            this(taskContext, file, operation, Optional.empty());
        }

        private V2Run(TaskContext taskContext, File file, Optional<ListenableFuture<Void>> operation, Optional<ListenableFuture<Void>> beforeLoad)
        {
            this(newDriver(taskContext), file, new ScanReads(taskContext.getQueryContext(), file), new ArrayList<>(), operation, beforeLoad);
        }

        private V2Run(DriverContext driver, File file, ScanReads reads, List<Long> values)
        {
            this(driver, file, reads, values, Optional.empty(), Optional.empty());
        }

        private V2Run(
                DriverContext driver,
                File file,
                ScanReads reads,
                List<Long> values,
                Optional<ListenableFuture<Void>> operation,
                Optional<ListenableFuture<Void>> beforeLoad)
        {
            this.driver = driver;
            this.reads = reads;
            this.values = values;
            EndpointFactory<Source> scan = v2ScanSource(Route.BATCH, SCAN_ID, provider(file, reads), TEST_TABLE_HANDLE, COLUMNS, TYPES, newSimpleAggregatedMemoryContext());
            EndpointFactory<Sink> sink = sink(values, downstreamFinished, operation, beforeLoad, pageLent, finishes);
            this.done = scheduler.submit(scheduler.createGroup("scan"), 0, slot -> {
                try (DriverScheduler driverControl = new DriverScheduler(driver, slot, reason -> {
                    if (beforeLoad.isEmpty() || beforeLoad.get().isDone()) {
                        blocked.set(reason);
                    }
                    return () -> {};
                }, _ -> {})) {
                    control.set(driverControl);
                    Driver.run(driver, driverControl, scan, List.of(), sink, Optional.of(split()), () -> {
                        scan.close();
                        sink.close();
                    });
                }
            });
        }

        private Waiting waiting()
        {
            return TestParquetRangeMemoryWait.waiting(reads, driver);
        }

        // a check that failed early can leave a scan waiting, so stop it and let it release its memory
        @Override
        public void close()
                throws InterruptedException
        {
            if (!done.isDone() && control.isDone()) {
                getFutureValue(control).cancel();
            }
            try {
                done.get(10, SECONDS);
            }
            catch (ExecutionException | TimeoutException _) {
                // the checks report how the scan ended
            }
        }
    }

    private static EndpointFactory<Sink> sink(
            List<Long> values,
            ListenableFuture<Void> downstreamFinished,
            Optional<ListenableFuture<Void>> operation,
            Optional<ListenableFuture<Void>> beforeLoad,
            SettableFuture<Void> pageLent,
            AtomicInteger finishes)
    {
        return new EndpointFactory<>(1, SINK_ID, "sink", context -> new Sink()
        {
            @Override
            public void start()
            {
                context.control().stopWhen(downstreamFinished);
                // the driver watches an independent operation while it waits on anything else
                operation.ifPresent(context::observe);
            }

            @Override
            public void finish()
            {
                finishes.incrementAndGet();
            }

            @Override
            public boolean emit(Batch input)
            {
                if (beforeLoad.isPresent()) {
                    pageLent.set(null);
                    context.control().await(beforeLoad.get(), OUTPUT);
                }
                Block block = input.block(0);
                for (int position = 0; position < input.positionCount(); position++) {
                    values.add(BIGINT.getLong(block, position));
                }
                return true;
            }
        });
    }

    // the engine passes the split's memory context to the Hive factory
    private static PageSourceProviderFactory provider(File file, ScanReads reads)
    {
        return (_, _) -> (_, _, _, _, _, _, memoryContext) -> openParquet(file, reads, memoryContext, OPTIONS, TupleDomain.all());
    }

    private static ConnectorPageSource openParquet(File file, ScanReads reads, MemoryContext memoryContext, ParquetReaderOptions options, TupleDomain<HiveColumnHandle> predicate)
    {
        return ParquetPageSourceFactory.createPageSource(
                new RecordingInputFile(file, reads),
                0,
                file.length(),
                List.of(COLUMN),
                List.of(predicate),
                true,
                DateTimeZone.UTC,
                new FileFormatDataSourceStats(),
                options,
                Optional.empty(),
                Optional.empty(),
                new HiveConfig().getDomainCompactionThreshold(),
                // an unknown size takes the ranged data source, as a file above the small file threshold does
                OptionalLong.empty(),
                memoryContext);
    }

    private TaskContext newQuery(String name, MemoryPool memoryPool)
    {
        TaskId taskId = TaskId.valueOf(name + ".0.0.0");
        return createScanTask(taskId, new TaskStateMachine(taskId, directExecutor()), executor, Route.BATCH, memoryPool, DataSize.of(8, MEGABYTE));
    }

    private static DriverContext newDriver(TaskContext task)
    {
        return task.addPipelineContext(0, true, true, false).addDriverContext();
    }

    private static void addValues(@Nullable Page page, List<Long> values)
    {
        if (page == null) {
            return;
        }
        Block block = page.getBlock(0);
        for (int position = 0; position < page.getPositionCount(); position++) {
            values.add(BIGINT.getLong(block, position));
        }
    }

    private static File writeFile(Path directory)
            throws IOException
    {
        Page page = new Page(createLongsBlock(VALUES));
        File file = directory.resolve("values.parquet").toFile();
        Files.write(file.toPath(), writeParquetFile(ParquetWriterOptions.builder().build(), TYPES, List.of("value"), List.of(page)).getBytes());
        return file;
    }

    private static Split split()
    {
        return new Split(TEST_CATALOG_HANDLE, TestingSplit.createLocalSplit());
    }

    /**
     * A read of the file: the bytes it fetched, whether the Trino data source
     * and its range reader made it, and the scan's connector booking and the
     * pool's free bytes before it.
     */
    private record Read(boolean tail, long position, long length, boolean viaTrinoDataSource, boolean viaRangeReader, long booked, long freeBytes)
    {
        long end()
        {
            return position + length;
        }

        Read at(long position, long length)
        {
            return new Read(tail, position, length, viaTrinoDataSource, viaRangeReader, booked, freeBytes);
        }
    }

    /**
     * What a waiting scan holds: how many reads it made, its connector booking,
     * whether its memory wait is pending, its driver's memory, and the pool.
     */
    private record Waiting(int reads, long booked, boolean memoryPending, long driverMemory, long poolReserved, long poolFree) {}

    /**
     * The reads of one scan, which runs in its own query.
     */
    private static final class ScanReads
    {
        private final QueryContext query;
        private final long fileSize;
        private final List<Read> reads = new CopyOnWriteArrayList<>();
        private final AtomicInteger closes = new AtomicInteger();

        private ScanReads(QueryContext query, File file)
        {
            this.query = requireNonNull(query, "query is null");
            this.fileSize = file.length();
        }

        public List<Read> reads()
        {
            return reads;
        }

        public int closes()
        {
            return closes.get();
        }

        // what the connector has reported through the scan's memory context
        public long booking()
        {
            return query.getMemoryPool().getTaggedMemoryAllocations(query.getQueryId()).entrySet().stream()
                    .filter(entry -> entry.getKey().endsWith(CONNECTOR_TAG))
                    .mapToLong(Map.Entry::getValue)
                    .sum();
        }

        // the caller, the connector booking and the pool before a read
        private Read observe(boolean tail, long position, int length)
        {
            return new Read(
                    tail,
                    position,
                    length,
                    inCall(TrinoParquetDataSource.class),
                    inCall(RANGE_READER),
                    booking(),
                    query.getMemoryPool().getFreeBytes());
        }

        private void record(Read read)
        {
            reads.add(read);
        }
    }

    private static final class RecordingInputFile
            extends LocalInputFile
    {
        private final ScanReads reads;

        private RecordingInputFile(File file, ScanReads reads)
        {
            super(file);
            this.reads = reads;
        }

        @Override
        public TrinoInput newInput()
                throws IOException
        {
            TrinoInput input = super.newInput();
            return new TrinoInput()
            {
                @Override
                public void readFully(long position, byte[] buffer, int bufferOffset, int length)
                        throws IOException
                {
                    reads.record(reads.observe(false, position, length));
                    input.readFully(position, buffer, bufferOffset, length);
                }

                @Override
                public int readTail(byte[] buffer, int bufferOffset, int maxLength)
                        throws IOException
                {
                    Read before = reads.observe(true, 0, 0);
                    int length = input.readTail(buffer, bufferOffset, maxLength);
                    // the bytes the tail read actually fetched
                    reads.record(before.at(reads.fileSize - length, length));
                    return length;
                }

                @Override
                public void close()
                        throws IOException
                {
                    reads.closes.incrementAndGet();
                    input.close();
                }
            };
        }
    }
}
