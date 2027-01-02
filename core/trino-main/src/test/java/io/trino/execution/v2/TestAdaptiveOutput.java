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
import com.google.common.collect.ImmutableSet;
import com.google.common.primitives.Longs;
import io.airlift.configuration.secrets.SecretsResolver;
import io.airlift.stats.CounterStat;
import io.airlift.stats.TestingGcMonitor;
import io.airlift.units.DataSize;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.trace.Span;
import io.trino.FeaturesConfig;
import io.trino.Session;
import io.trino.exchange.ExchangeManagerConfig;
import io.trino.exchange.ExchangeManagerRegistry;
import io.trino.execution.ScheduledSplit;
import io.trino.execution.SplitAssignment;
import io.trino.execution.SqlTask;
import io.trino.execution.SqlTaskExecutionFactory;
import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import io.trino.execution.TaskInitialization;
import io.trino.execution.TaskManagerConfig;
import io.trino.execution.TaskState;
import io.trino.execution.TaskStatus;
import io.trino.execution.buffer.BufferResult;
import io.trino.execution.buffer.LazyOutputBuffer;
import io.trino.execution.buffer.OutputBuffers;
import io.trino.execution.buffer.PageDeserializer;
import io.trino.execution.buffer.PipelinedOutputBuffers;
import io.trino.execution.buffer.PipelinedOutputBuffers.BufferType;
import io.trino.execution.buffer.PipelinedOutputBuffers.OutputBufferId;
import io.trino.execution.buffer.UndecidedOutput;
import io.trino.execution.buffer.UndecidedOutputStatus;
import io.trino.execution.executor.dedicated.ThreadPerDriverTaskExecutor;
import io.trino.execution.executor.scheduler.FairScheduler;
import io.trino.execution.v2.AdaptiveOutput.BufferedPage;
import io.trino.execution.v2.memory.DynamicQueryBudget;
import io.trino.execution.v2.memory.MaintenanceHeadroom;
import io.trino.execution.v2.spill.LocalSpillStorage;
import io.trino.execution.v2.spill.SpillRunHandle;
import io.trino.execution.v2.spill.SpillRunHints;
import io.trino.execution.v2.spill.SpillRunReader;
import io.trino.execution.v2.spill.SpillRunWriter;
import io.trino.execution.v2.spill.TieredSpillConfig;
import io.trino.memory.LocalMemoryManager;
import io.trino.memory.MemoryPool;
import io.trino.memory.NodeMemoryConfig;
import io.trino.memory.NodeMemoryConfig.V2BudgetMode;
import io.trino.memory.QueryContext;
import io.trino.memory.context.SimpleLocalMemoryContext;
import io.trino.operator.DriverYieldScanner;
import io.trino.operator.TaskContext;
import io.trino.operator.TestingSourcePage;
import io.trino.plugin.base.util.Lazy;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.RowBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.ConnectorPageSourceProvider;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorSplit;
import io.trino.spi.connector.ConnectorTableCredentials;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.ConnectorTransactionHandle;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.connector.MemoryContext;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.spiller.SpillSpaceTracker;
import io.trino.spiller.SpillerStats;
import io.trino.sql.planner.Partitioning;
import io.trino.sql.planner.PartitioningScheme;
import io.trino.sql.planner.PlanFragment;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.collect.Iterables.getOnlyElement;
import static com.google.common.collect.Sets.intersection;
import static com.google.common.util.concurrent.Futures.immediateFailedFuture;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static com.google.common.util.concurrent.MoreExecutors.newDirectExecutorService;
import static io.airlift.tracing.Tracing.noopTracer;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.SystemSessionProperties.SPILL_ENABLED;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.execution.SplitRunner.BlockedReason.MEMORY;
import static io.trino.execution.SqlTask.createSqlTask;
import static io.trino.execution.TaskTestUtils.PLAN_FRAGMENT;
import static io.trino.execution.TaskTestUtils.SPLIT;
import static io.trino.execution.TaskTestUtils.SYMBOL;
import static io.trino.execution.TaskTestUtils.TABLE_SCAN_NODE_ID;
import static io.trino.execution.TaskTestUtils.createTestingPlanner;
import static io.trino.execution.TestingV2Tasks.v2SessionPropertyManager;
import static io.trino.execution.buffer.CompressionCodec.NONE;
import static io.trino.execution.buffer.PagesSerdes.createExchangePagesSerdeFactory;
import static io.trino.execution.buffer.PipelinedOutputBuffers.BufferType.BROADCAST;
import static io.trino.execution.v2.BatchCopy.expandedSizeInBytes;
import static io.trino.execution.v2.TestingBatches.withAcquired;
import static io.trino.execution.v2.TestingV2LocalExecutionPlanner.createTestingV2Planner;
import static io.trino.execution.v2.V2SessionProperties.V2_EXECUTION_ENABLED;
import static io.trino.execution.v2.memory.ReclaimPriority.EVACUATION;
import static io.trino.execution.v2.memory.ReclaimPriority.ROUTINE;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.metadata.InternalBlockEncodingSerde.TESTING_BLOCK_ENCODING_SERDE;
import static io.trino.spi.block.PageBuilderStatus.DEFAULT_MAX_PAGE_SIZE_IN_BYTES;
import static io.trino.spi.connector.ConnectorPageSource.NOT_BLOCKED;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_HASH_DISTRIBUTION;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.testing.assertions.Assert.assertEventually;
import static io.trino.util.EmbedVersion.testingVersionEmbedder;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.lang.Math.toIntExact;
import static java.util.concurrent.Executors.newScheduledThreadPool;
import static java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

@TestInstance(PER_CLASS)
final class TestAdaptiveOutput
{
    private static final int CONSUMERS = 2;
    private static final int THREADS = 4;
    // More splits than driver threads, so a writer that waited for the choice would stall the rest
    private static final int SPLITS = 3 * THREADS;
    private static final int PAGES_PER_SPLIT = 24;
    private static final int ROWS_PER_PAGE = 4096;
    private static final int ROWS_PER_SMALL_PAGE = 4;
    private static final long ROWS = (long) SPLITS * PAGES_PER_SPLIT * ROWS_PER_PAGE;
    private static final long ROW_BYTES = Long.BYTES + Byte.BYTES;
    private static final DataSize AMPLE_MEMORY = DataSize.of(40, MEGABYTE);
    // Too little for the rows of every split
    private static final DataSize SPILL_MEMORY = DataSize.of(3, MEGABYTE);
    // Without spill the copied rows get only a quarter of this, still too little for all of them.
    // The rest must hold a partitioner for each driver thread.
    private static final DataSize NO_SPILL_MEMORY = DataSize.of(6, MEGABYTE);
    private static final DataSize BUFFER_SIZE = DataSize.of(256, KILOBYTE);

    // What the task has done when the coordinator chooses the output type
    private enum Moment
    {
        NOT_STARTED,
        HALF_BUFFERED,
        ALL_BUFFERED,
        OUT_OF_MEMORY,
        SPILLED,
        PAUSED,
        NO_ROWS,
    }

    private enum Stop
    {
        CANCEL,
        FAIL,
        CONSUMERS_LEAVE,
    }

    @TempDir
    private Path spillPath;
    private ScheduledExecutorService executor;
    private ExecutorService consumers;
    private ThreadPerDriverTaskExecutor taskExecutor;
    private final AtomicInteger nextTaskId = new AtomicInteger();

    @BeforeAll
    void setUp()
    {
        executor = newScheduledThreadPool(4);
        consumers = newVirtualThreadPerTaskExecutor();
        taskExecutor = new ThreadPerDriverTaskExecutor(noopTracer(), testingVersionEmbedder(), FairScheduler.newInstance(THREADS), 1, Integer.MAX_VALUE, THREADS);
        taskExecutor.start();
    }

    @AfterAll
    void tearDown()
    {
        taskExecutor.stop();
        // A failed test can leave a read that never completes
        consumers.shutdownNow();
        executor.shutdownNow();
    }

    @ParameterizedTest
    @CsvSource({
            "NOT_STARTED,   BROADCAST",
            "NOT_STARTED,   PARTITIONED",
            "HALF_BUFFERED, BROADCAST",
            "HALF_BUFFERED, PARTITIONED",
            "ALL_BUFFERED,  BROADCAST",
            "ALL_BUFFERED,  PARTITIONED",
            "OUT_OF_MEMORY, BROADCAST",
            "OUT_OF_MEMORY, PARTITIONED",
            "SPILLED,       BROADCAST",
            "SPILLED,       PARTITIONED",
            "PAUSED,        BROADCAST",
            "NO_ROWS,       BROADCAST",
            "NO_ROWS,       PARTITIONED",
    })
    @Timeout(20)
    void testDecision(Moment moment, BufferType type)
            throws Exception
    {
        TestingTask testing = new TestingTask(moment);
        SqlTask task = testing.task;
        testing.update(Optional.of(fragment(type)), ImmutableList.of(), undecided());
        // Consumers can ask for pages before the choice
        List<Future<long[]>> results = IntStream.range(0, CONSUMERS)
                .mapToObj(consumer -> consumers.submit(() -> read(testing, consumer)))
                .toList();
        if (moment != Moment.NOT_STARTED) {
            testing.addSplits();
        }
        testing.await(moment);
        testing.decide(type);
        testing.gate.complete(null);
        if (moment == Moment.NOT_STARTED) {
            testing.addSplits();
        }

        assertThat(testing.awaitDone()).describedAs("%s", task.getTaskStatus().failures()).isEqualTo(TaskState.FINISHED);
        List<Page> input = IntStream.range(0, moment == Moment.NO_ROWS ? 0 : SPLITS)
                .mapToObj(TestAdaptiveOutput::splitPages)
                .flatMap(List::stream)
                .toList();
        long[] expected = sortedValues(input);
        if (type == BROADCAST) {
            for (Future<long[]> result : results) {
                assertThat(result.get()).isEqualTo(expected);
            }
        }
        else {
            long[] first = results.get(0).get();
            long[] second = results.get(1).get();
            assertThat(intersection(Longs.asList(first).stream().collect(toImmutableSet()), Longs.asList(second).stream().collect(toImmutableSet()))).isEmpty();
            assertThat(Stream.of(first, second).flatMapToLong(Arrays::stream).sorted().toArray()).isEqualTo(expected);
        }
        assertThat(task.getTaskInfo().stats().outputPositions()).isEqualTo(expected.length);
        assertThat(task.getTaskStatus().undecidedOutput().orElseThrow().inputFinished()).isTrue();
        testing.assertReleased();
    }

    @ParameterizedTest
    @CsvSource({
            "OUT_OF_MEMORY, false, CANCEL",
            "OUT_OF_MEMORY, false, FAIL",
            "OUT_OF_MEMORY, false, CONSUMERS_LEAVE",
            "SPILLED,       false, CANCEL",
            "SPILLED,       false, FAIL",
            "SPILLED,       true,  CANCEL",
            "SPILLED,       true,  FAIL",
            "SPILLED,       true,  CONSUMERS_LEAVE",
    })
    @Timeout(20)
    void testStop(Moment moment, boolean draining, Stop stop)
            throws Exception
    {
        TestingTask testing = new TestingTask(moment);
        SqlTask task = testing.task;
        testing.update(Optional.of(fragment(BROADCAST)), ImmutableList.of(), undecided());
        testing.addSplits();
        testing.await(moment);
        if (draining) {
            testing.decide(BROADCAST);
            // The consumers take no more than this, so the drain waits for room
            assertThat(task.getTaskResults(new OutputBufferId(0), 0, BUFFER_SIZE).get().serializedPages()).isNotEmpty();
            assertEventually(() -> assertThat(task.getTaskStatus().outputBufferStatus().overutilized()).isTrue());
        }
        TaskState expected = switch (stop) {
            case CANCEL -> {
                task.cancel();
                yield TaskState.CANCELED;
            }
            case FAIL -> {
                task.failed(new RuntimeException("test failure"));
                yield TaskState.FAILED;
            }
            case CONSUMERS_LEAVE -> {
                for (int consumer = 0; consumer < CONSUMERS; consumer++) {
                    task.destroyTaskResults(new OutputBufferId(consumer));
                }
                if (!draining) {
                    testing.decide(BROADCAST);
                }
                yield TaskState.FINISHED;
            }
        };
        assertThat(testing.awaitDone()).isEqualTo(expected);
        testing.assertReleased();
    }

    @Test
    @Timeout(20)
    void testSpillFailure()
            throws Exception
    {
        // Less than one run
        TestingTask testing = new TestingTask(Moment.SPILLED, DataSize.of(64, KILOBYTE));
        SqlTask task = testing.task;
        testing.update(Optional.of(fragment(BROADCAST)), ImmutableList.of(), undecided());
        testing.addSplits();
        assertThat(testing.awaitDone()).isEqualTo(TaskState.FAILED);
        assertThat(getOnlyElement(task.getTaskStatus().failures()).message()).contains("spill limit of 64kB");
        testing.assertReleased();
    }

    @ParameterizedTest
    @CsvSource({
            // The sink keeps the dictionary of a large page
            "256kB, 200, 40MB",
            // It merges a small one and copies the entry for each row. A quarter of the memory holds
            // the rows, but not the spare room of their copy.
            "4kB,   100, 2MB",
    })
    @Timeout(20)
    void testBufferedRowsAreCharged(DataSize entrySize, int rows, DataSize memory)
    {
        Page input = rowPage(skewedDictionary(entrySize, rows));

        try (V2DriverHarness harness = V2DriverHarness.create()) {
            TaskContext task = harness.budgetedTask(memory, memory, MaintenanceHeadroom.NONE, new SpillSpaceTracker(DataSize.ofBytes(0)));
            AdaptiveOutput output = new AdaptiveOutput(
                    task,
                    new UndecidedOutput(AMPLE_MEMORY, () -> {}),
                    ImmutableList.of(RowType.anonymousRow(VARCHAR)),
                    _ -> {
                        throw new AssertionError("The output type is not chosen");
                    },
                    Optional.empty(),
                    DataSize.of(1, MEGABYTE).toBytes());
            ExecutionContext context = V2DriverHarness.executionContext(task.addPipelineContext(0, true, true, false).addDriverContext());
            Sink sink = output.writerFactory(0, TABLE_SCAN_NODE_ID, new int[] {0}).create(context);
            withAcquired(Batch.stable(input), sink::emit);
            sink.flush();

            BufferedPage buffered = output.pollPage();
            assertThat(buffered.page().getPositionCount()).isEqualTo(rows);
            assertThat(buffered.retainedBytes()).isGreaterThanOrEqualTo(min(buffered.page().getSizeInBytes(), buffered.page().getRetainedSizeInBytes()));
            assertThat(task.getMemoryReservation().toBytes()).isEqualTo(buffered.retainedBytes());
            output.free(buffered.retainedBytes());
            sink.close();
            assertThat(task.getMemoryReservation().toBytes()).isZero();
        }
    }

    @Test
    @Timeout(20)
    void testWritersWaitForDrain()
            throws Exception
    {
        try (V2DriverHarness harness = V2DriverHarness.create()) {
            TaskContext task = harness.budgetedTask(AMPLE_MEMORY, AMPLE_MEMORY, MaintenanceHeadroom.NONE, new SpillSpaceTracker(DataSize.ofBytes(0)));
            LazyOutputBuffer outputBuffer = undecidedBuffer(task);
            List<String> events = new CopyOnWriteArrayList<>();
            AdaptiveOutput output = new AdaptiveOutput(
                    task,
                    outputBuffer.getUndecidedOutput().orElseThrow(),
                    ImmutableList.of(BIGINT),
                    _ -> V2DriverHarness.sink(1, _ -> {
                        events.add("sink created");
                        return new Sink()
                        {
                            @Override
                            public boolean emit(Batch input)
                            {
                                return true;
                            }

                            @Override
                            public void close()
                            {
                                events.add("sink closed");
                            }
                        };
                    }),
                    Optional.empty(),
                    DataSize.of(1, MEGABYTE).toBytes());
            output.drained().addListener(() -> events.add("writers released"), directExecutor());
            buffer(output, new Page(longs(0, 1)));
            outputBuffer.setOutputBuffers(PipelinedOutputBuffers.createInitial(BROADCAST));

            TestingExchangeDriver writer = harness.submit(
                    task.addPipelineContext(0, true, true, false).addDriverContext(),
                    V2DriverHarness.values(ImmutableList.of(new Page(longs(1, 1)))),
                    ImmutableList.of(),
                    output.writerFactory(1, TABLE_SCAN_NODE_ID, new int[] {0}),
                    Optional.empty());
            // The type is already chosen, so the writer can only wait for the buffered page to be sent
            writer.assertBlocked(MEMORY);
            assertThat(events).isEmpty();

            TestingExchangeDriver drain = harness.submit(
                    task.addPipelineContext(1, true, true, false).addDriverContext(),
                    output.drainSourceFactory(TABLE_SCAN_NODE_ID),
                    ImmutableList.of(),
                    output.drainSinkFactory(TABLE_SCAN_NODE_ID),
                    Optional.empty());
            drain.awaitSuccess();
            writer.awaitSuccess();
            // The writers' sinks could need the memory that the drain's sink gives back when it closes
            assertThat(events).containsExactly("sink created", "sink closed", "writers released", "sink created", "sink closed");
            assertThat(task.getMemoryReservation().toBytes()).isZero();
        }
    }

    @Test
    void testSpillSplitsByDecodedSize()
    {
        // Small as written, but reading it back whole would need more than 2 GiB
        int largeRows = 3 * 1024;
        String[] entries = new String[1 + 1024];
        Arrays.setAll(entries, Integer::toString);
        entries[0] = "x".repeat(toIntExact(DataSize.of(768, KILOBYTE).toBytes()));
        int[] ids = new int[largeRows + 1024];
        Arrays.setAll(ids, row -> max(0, row - largeRows + 1));
        Block dictionary = createStringsBlock(entries);
        Page page = new Page(DictionaryBlock.create(ids.length, dictionary, ids));

        List<Page> parts = AdaptiveOutputDrain.splitForSpill(page);
        assertThat(parts.stream().mapToInt(Page::getPositionCount).sum()).isEqualTo(ids.length);
        assertThat(parts).allSatisfy(part -> assertThat(expandedSizeInBytes(part.getBlock(0))).isLessThanOrEqualTo(DEFAULT_MAX_PAGE_SIZE_IN_BYTES));

        // No row uses the large entry that its dictionary holds
        int[] smallIds = new int[2 * 1024];
        Arrays.setAll(smallIds, row -> 1 + row % 1024);
        Page ordinary = new Page(DictionaryBlock.create(smallIds.length, dictionary, smallIds));
        assertThat(AdaptiveOutputDrain.splitForSpill(ordinary)).containsExactly(ordinary);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    @Timeout(20)
    void testSpillOfLargeRows(boolean chosen)
            throws Exception
    {
        MaintenanceHeadroom headroom = new MaintenanceHeadroom(DataSize.of(8, MEGABYTE).toBytes());
        List<Long> writeHeadroom = new CopyOnWriteArrayList<>();
        List<Long> readMemory = new CopyOnWriteArrayList<>();
        var storage = new ForwardingSpillStorage(new LocalSpillStorage(newDirectExecutorService(), TESTING_BLOCK_ENCODING_SERDE, new SpillerStats(), ImmutableList.of(spillPath), 1.0, NONE, false))
        {
            // Object storage holds a copy of the page it writes or reads
            @Override
            public long writerSerdeBufferBytes(long pageBytes)
            {
                return pageBytes;
            }

            @Override
            public long readerSerdeBufferBytes(long pageBytes)
            {
                return pageBytes;
            }

            @Override
            public SpillRunWriter createRun(List<Type> types, long bufferBytes, SpillRunHints hints, ExecutionContext context)
            {
                writeHeadroom.add(headroom.maxBytes() - headroom.availableBytes() - bufferBytes);
                return super.createRun(types, bufferBytes, hints, context);
            }

            @Override
            public SpillRunReader openRun(SpillRunHandle handle, List<Type> types, long bufferBytes, ExecutionContext context)
            {
                readMemory.add(context.dynamicQueryBudget().orElseThrow().usedBytes());
                return super.openRun(handle, types, bufferBytes, context);
            }
        };
        try (V2DriverHarness harness = V2DriverHarness.create()) {
            TaskContext task = harness.budgetedTask(AMPLE_MEMORY, AMPLE_MEMORY, headroom, new SpillSpaceTracker(AMPLE_MEMORY));
            LazyOutputBuffer outputBuffer = undecidedBuffer(task);
            List<Page> sent = new CopyOnWriteArrayList<>();
            AdaptiveOutput output = new AdaptiveOutput(
                    task,
                    outputBuffer.getUndecidedOutput().orElseThrow(),
                    ImmutableList.of(RowType.anonymousRow(VARCHAR)),
                    _ -> V2DriverHarness.collect(1, sent),
                    Optional.of(storage),
                    DataSize.of(1, MEGABYTE).toBytes());
            TestingExchangeDriver drain = harness.submit(
                    task.addPipelineContext(0, true, true, false).addDriverContext(),
                    output.drainSourceFactory(TABLE_SCAN_NODE_ID),
                    ImmutableList.of(),
                    output.drainSinkFactory(TABLE_SCAN_NODE_ID),
                    Optional.empty());

            // Read back, every one of these rows has its own copy of the entry they share
            buffer(output, rowPage(skewedDictionary(DataSize.of(256, KILOBYTE), 20)));
            // The run holds these small rows in pages of an ordinary size
            String[] smallRows = new String[5 * 1024];
            Arrays.fill(smallRows, "x".repeat(1024));
            buffer(output, rowPage(createStringsBlock(smallRows)));
            output.requestSpill().get(10, SECONDS);
            assertThat(writeHeadroom).containsExactly((long) DEFAULT_MAX_PAGE_SIZE_IN_BYTES);
            assertThat(task.getMemoryReservation().toBytes()).isZero();

            Page small = rowPage(stringBlock(DataSize.of(4, MEGABYTE)));
            // More than all the headroom
            Page large = rowPage(stringBlock(DataSize.of(12, MEGABYTE)));
            buffer(output, small);
            buffer(output, large);
            output.requestSpill().get(10, SECONDS);
            assertThat(writeHeadroom).hasSize(2);
            assertThat(writeHeadroom.getLast()).isGreaterThanOrEqualTo(small.getSizeInBytes());
            // The other row stays in memory, and no writer waits for it to spill
            assertThat(task.getMemoryReservation().toBytes()).isEqualTo(large.getRetainedSizeInBytes());
            assertThat(output.requestSpill()).isNull();
            // It is more than the join and the probe can spare
            assertThat(output.tryReserve(1)).isFalse();

            if (chosen) {
                outputBuffer.setOutputBuffers(PipelinedOutputBuffers.createInitial(BROADCAST));
            }
            else {
                outputBuffer.abort();
            }
            drain.awaitSuccess();
            if (chosen) {
                assertThat(sent.stream().mapToInt(Page::getPositionCount).sum()).isEqualTo(20 + smallRows.length + 2);
                // Only a single row is read back as more than a page of an ordinary size
                assertThat(sent).filteredOn(page -> page.getPositionCount() > 1)
                        .allSatisfy(page -> assertThat(page.getSizeInBytes()).isLessThanOrEqualTo(DEFAULT_MAX_PAGE_SIZE_IN_BYTES));
                // Reading the runs can need its memory
                assertThat(sent.getFirst().getSizeInBytes()).isEqualTo(large.getSizeInBytes());
                // The reader holds the row twice, as stored and as decoded
                assertThat(readMemory).hasSize(2);
                assertThat(readMemory.getLast()).isGreaterThanOrEqualTo(2 * small.getSizeInBytes());
            }
            else {
                assertThat(sent).isEmpty();
            }
            assertThat(task.getMemoryReservation().toBytes()).isZero();
        }
    }

    private LazyOutputBuffer undecidedBuffer(TaskContext task)
    {
        LazyOutputBuffer outputBuffer = new LazyOutputBuffer(
                task.getTaskId(),
                0,
                executor,
                BUFFER_SIZE,
                BUFFER_SIZE,
                Lazy.from(() -> new SimpleLocalMemoryContext(newSimpleAggregatedMemoryContext(), "output buffer")),
                () -> {},
                new ExchangeManagerRegistry(OpenTelemetry.noop(), noopTracer(), new SecretsResolver(ImmutableMap.of()), new ExchangeManagerConfig()),
                Optional.empty());
        outputBuffer.setOutputBuffers(undecided());
        return outputBuffer;
    }

    private static void buffer(AdaptiveOutput output, Page page)
    {
        long bytes = page.getRetainedSizeInBytes();
        assertThat(output.tryReserve(bytes)).isTrue();
        assertThat(output.add(page, bytes, bytes)).isTrue();
    }

    // Every position has the one large entry of a dictionary of otherwise empty strings
    private static Block skewedDictionary(DataSize entrySize, int positionCount)
    {
        String[] entries = new String[256];
        Arrays.fill(entries, "");
        entries[7] = "x".repeat(toIntExact(entrySize.toBytes()));
        int[] ids = new int[positionCount];
        Arrays.fill(ids, 7);
        return DictionaryBlock.create(positionCount, createStringsBlock(entries), ids);
    }

    private static Block stringBlock(DataSize size)
    {
        return createStringsBlock("x".repeat(toIntExact(size.toBytes())));
    }

    private static Page rowPage(Block field)
    {
        return new Page(RowBlock.fromFieldBlocks(field.getPositionCount(), new Block[] {field}));
    }

    private static PipelinedOutputBuffers undecided()
    {
        return PipelinedOutputBuffers.createUndecided(DataSize.ofBytes(ROWS * ROW_BYTES / 2 - 1));
    }

    // The fragment always carries the partitioned output. A broadcast ignores that it replicates rows.
    private static PlanFragment fragment(BufferType type)
    {
        return new PlanFragment(
                PLAN_FRAGMENT.getId(),
                PLAN_FRAGMENT.getRoot(),
                PLAN_FRAGMENT.getSymbols(),
                PLAN_FRAGMENT.getPartitioning(),
                OptionalInt.empty(),
                PLAN_FRAGMENT.getPartitionedSources(),
                new PartitioningScheme(
                        Partitioning.create(FIXED_HASH_DISTRIBUTION, ImmutableList.of(SYMBOL)),
                        ImmutableList.of(SYMBOL),
                        type == BROADCAST,
                        Optional.of(new int[] {0, 1}),
                        OptionalInt.empty(),
                        OptionalInt.empty()),
                OptionalInt.empty(),
                PLAN_FRAGMENT.getStatsAndCosts(),
                ImmutableList.of(),
                ImmutableMap.of());
    }

    // Many small pages, a dictionary and a run-length page in turn. No value repeats across splits.
    private static List<Page> splitPages(int split)
    {
        List<Page> pages = new ArrayList<>();
        for (int index = 0; index < PAGES_PER_SPLIT; index++) {
            long first = ((long) split * PAGES_PER_SPLIT + index) * ROWS_PER_PAGE;
            switch (index % 3) {
                case 0 -> {
                    for (int row = 0; row < ROWS_PER_PAGE; row += ROWS_PER_SMALL_PAGE) {
                        pages.add(new Page(longs(first + row, ROWS_PER_SMALL_PAGE)));
                    }
                }
                case 1 -> pages.add(new Page(DictionaryBlock.create(ROWS_PER_PAGE, longs(first, 16), IntStream.range(0, ROWS_PER_PAGE).map(position -> position % 16).toArray())));
                default -> pages.add(new Page(RunLengthEncodedBlock.create(longs(first, 1), ROWS_PER_PAGE)));
            }
        }
        return pages;
    }

    private static LongArrayBlock longs(long first, int count)
    {
        long[] values = new long[count];
        Arrays.setAll(values, index -> first + index);
        return new LongArrayBlock(count, Optional.empty(), values);
    }

    private static long[] sortedValues(List<Page> pages)
    {
        return pages.stream()
                .flatMapToLong(page -> IntStream.range(0, page.getPositionCount()).mapToLong(position -> BIGINT.getLong(page.getBlock(0), position)))
                .sorted()
                .toArray();
    }

    // The sorted values one consumer receives
    private static long[] read(TestingTask testing, int consumer)
            throws Exception
    {
        OutputBufferId bufferId = new OutputBufferId(consumer);
        PageDeserializer deserializer = createExchangePagesSerdeFactory(TESTING_BLOCK_ENCODING_SERDE, testing.session).createDeserializer(Optional.empty());
        List<Page> pages = new ArrayList<>();
        long token = 0;
        while (true) {
            BufferResult result = testing.task.getTaskResults(bufferId, token, BUFFER_SIZE).get();
            result.serializedPages().forEach(page -> pages.add(deserializer.deserialize(page)));
            token = result.nextToken();
            if (result.bufferComplete()) {
                testing.task.destroyTaskResults(bufferId);
                return sortedValues(pages);
            }
        }
    }

    private final class TestingTask
    {
        private final Session session;
        private final MemoryPool pool;
        private final QueryContext queryContext;
        private final SqlTask task;
        // The second half of the splits waits here before its first page
        private final CompletableFuture<Void> gate = new CompletableFuture<>();
        // Runs when the sink copies a page that waited for the gate
        private volatile Runnable beforeGatedLoad = () -> {};

        private TestingTask(Moment moment)
        {
            this(moment, DataSize.of(100, MEGABYTE));
        }

        private TestingTask(Moment moment, DataSize spillLimit)
        {
            TaskId taskId = new TaskId(new StageId("adaptive", 0), nextTaskId.incrementAndGet(), 0);
            session = testSessionBuilder(v2SessionPropertyManager())
                    .setQueryId(taskId.queryId())
                    .setSystemProperty(V2_EXECUTION_ENABLED, "true")
                    .setSystemProperty(SPILL_ENABLED, String.valueOf(moment == Moment.SPILLED || moment == Moment.PAUSED))
                    .build();
            if (moment != Moment.HALF_BUFFERED && moment != Moment.PAUSED) {
                gate.complete(null);
            }

            TaskManagerConfig taskManagerConfig = new TaskManagerConfig()
                    .setSinkMaxBufferSize(BUFFER_SIZE)
                    .setMaxPagePartitioningBufferSize(BUFFER_SIZE);
            AtomicInteger nextSplit = new AtomicInteger();
            SqlTaskExecutionFactory factory = new SqlTaskExecutionFactory(
                    executor,
                    taskExecutor,
                    createTestingPlanner(),
                    Optional.of(createTestingV2Planner(
                            _ -> new TestingPageSourceProvider(() -> {
                                int split = nextSplit.getAndIncrement();
                                boolean gated = split >= SPLITS / 2;
                                return new GatedPageSource(
                                        moment == Moment.NO_ROWS ? ImmutableList.of() : splitPages(split),
                                        gated ? gate : NOT_BLOCKED,
                                        () -> {
                                            if (gated) {
                                                beforeGatedLoad.run();
                                            }
                                        });
                            }),
                            taskManagerConfig,
                            new LocalSpillStorage(newDirectExecutorService(), TESTING_BLOCK_ENCODING_SERDE, new SpillerStats(), ImmutableList.of(spillPath), 1.0, NONE, false))),
                    noopTracer(),
                    taskManagerConfig,
                    true,
                    V2BudgetMode.FIXED,
                    () -> {});

            LocalMemoryManager memoryManager = new LocalMemoryManager(
                    new NodeMemoryConfig().setHeapHeadroom("20MB").setMaxQueryMemoryPerNode("40MB"),
                    new TaskManagerConfig().setV2ExecutionEnabled(true),
                    new FeaturesConfig().setSpillerSpillPaths(ImmutableList.of(spillPath.toString())),
                    new TieredSpillConfig(),
                    DataSize.of(100, MEGABYTE).toBytes());
            pool = memoryManager.getMemoryPool();
            queryContext = new QueryContext(
                    session.getQueryId(),
                    switch (moment) {
                        case OUT_OF_MEMORY -> NO_SPILL_MEMORY;
                        case SPILLED -> SPILL_MEMORY;
                        default -> AMPLE_MEMORY;
                    },
                    pool,
                    new TestingGcMonitor(),
                    executor,
                    DriverYieldScanner.NOOP,
                    executor,
                    spillLimit,
                    new SpillSpaceTracker(spillLimit),
                    memoryManager.getMaintenanceHeadroom());
            task = createSqlTask(
                    taskId,
                    URI.create("fake://task/" + taskId),
                    "fake",
                    queryContext,
                    noopTracer(),
                    factory,
                    executor,
                    _ -> {},
                    _ -> {},
                    BUFFER_SIZE,
                    // The query's memory bounds a chosen broadcast buffer instead
                    AMPLE_MEMORY,
                    new ExchangeManagerRegistry(OpenTelemetry.noop(), noopTracer(), new SecretsResolver(ImmutableMap.of()), new ExchangeManagerConfig()),
                    _ -> immediateFailedFuture(new UnsupportedOperationException()),
                    Optional.empty(),
                    new CounterStat());
        }

        private void update(Optional<PlanFragment> fragment, List<SplitAssignment> splitAssignments, OutputBuffers outputBuffers)
        {
            task.updateTask(fragment.map(present -> new TaskInitialization(session, Span.getInvalid(), present, ImmutableMap.of())), splitAssignments, Optional.of(outputBuffers), ImmutableMap.of(), Optional.empty(), false, ImmutableList.of(), Optional.empty(), 0, false);
        }

        private void addSplits()
        {
            ImmutableSet.Builder<ScheduledSplit> splits = ImmutableSet.builder();
            for (int split = 0; split < SPLITS; split++) {
                splits.add(new ScheduledSplit(split, TABLE_SCAN_NODE_ID, SPLIT.split()));
            }
            update(Optional.empty(), ImmutableList.of(new SplitAssignment(TABLE_SCAN_NODE_ID, splits.build(), true)), undecided());
        }

        private void decide(BufferType type)
        {
            PipelinedOutputBuffers buffers = PipelinedOutputBuffers.createInitial(type);
            for (int consumer = 0; consumer < CONSUMERS; consumer++) {
                buffers = buffers.withBuffer(new OutputBufferId(consumer), type == BROADCAST ? PipelinedOutputBuffers.BROADCAST_PARTITION_ID : consumer);
            }
            update(Optional.empty(), ImmutableList.of(), buffers.withNoMoreBufferIds());
        }

        private void await(Moment moment)
                throws Exception
        {
            switch (moment) {
                case NOT_STARTED -> {}
                case HALF_BUFFERED -> awaitOutput(status -> status.bufferedSize().toBytes() == ROWS * ROW_BYTES / 2);
                case ALL_BUFFERED -> {
                    awaitAllBuffered();
                    // Buffering each small page on its own would charge several times its size
                    assertThat(pool.getReservedBytes()).isLessThan(ROWS * ROW_BYTES);
                }
                case OUT_OF_MEMORY -> {
                    assertThat(awaitOutput(UndecidedOutputStatus::cannotBufferMore).inputFinished()).isFalse();
                    // The rest of the memory is for the join and the probe
                    assertThat(pool.getTaggedMemoryAllocations(session.getQueryId()).get(AdaptiveOutput.class.getSimpleName()))
                            .isBetween(1L, NO_SPILL_MEMORY.toBytes() / 4);
                }
                case SPILLED -> {
                    awaitAllBuffered();
                    assertThat(spillFiles()).isNotEmpty();
                }
                case PAUSED -> {
                    awaitOutput(status -> status.bufferedSize().toBytes() == ROWS * ROW_BYTES / 2);
                    DynamicQueryBudget budget = queryContext.getDynamicQueryBudget().orElseThrow();
                    long budgetBytes = budget.budgetBytes();
                    // No writer needs memory now, so only the budget asks for the spill
                    budget.setBudget(0, EVACUATION);
                    assertEventually(() -> assertThat(spillFiles()).isNotEmpty());
                    budget.setBudget(budgetBytes, ROUTINE);

                    // The scan pauses with the budget, so take the memory while the sink copies a page
                    AtomicBoolean paused = new AtomicBoolean();
                    beforeGatedLoad = () -> {
                        if (paused.compareAndSet(false, true)) {
                            budget.setBudget(0, EVACUATION);
                        }
                    };
                    gate.complete(null);
                    assertEventually(() -> {
                        assertThat(budget.isPaused()).isTrue();
                        // The writer that copied the page waits for memory too
                        assertThat(task.getTaskInfo().stats().runningDrivers()).isZero();
                    });
                    budget.setBudget(budgetBytes, ROUTINE);
                    awaitAllBuffered();
                }
                case NO_ROWS -> assertThat(awaitOutput(UndecidedOutputStatus::inputFinished))
                        .isEqualTo(new UndecidedOutputStatus(DataSize.ofBytes(0), true, false));
            }
        }

        private void awaitAllBuffered()
                throws Exception
        {
            assertThat(awaitOutput(status -> status.inputFinished() || status.cannotBufferMore()))
                    .isEqualTo(new UndecidedOutputStatus(DataSize.ofBytes(ROWS * ROW_BYTES), true, false));
        }

        // Follows the status as the coordinator does, so the task must announce what the coordinator waits for
        private UndecidedOutputStatus awaitOutput(Predicate<UndecidedOutputStatus> condition)
                throws Exception
        {
            TaskStatus status = task.getTaskStatus();
            while (!condition.test(status.undecidedOutput().orElseThrow())) {
                assertThat(status.state()).isEqualTo(TaskState.RUNNING);
                status = task.getTaskStatus(status.version()).get(10, SECONDS);
            }
            return status.undecidedOutput().orElseThrow();
        }

        private TaskState awaitDone()
                throws Exception
        {
            TaskStatus status = task.getTaskStatus();
            while (!status.state().isDone()) {
                status = task.getTaskStatus(status.version()).get(10, SECONDS);
            }
            return status.state();
        }

        private void assertReleased()
        {
            assertEventually(() -> {
                assertThat(pool.getReservedBytes()).isZero();
                assertThat(spillFiles()).isEmpty();
            });
        }

        private List<Path> spillFiles()
        {
            try (Stream<Path> files = Files.walk(spillPath)) {
                return files.filter(Files::isRegularFile).toList();
            }
            catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
    }

    private record TestingPageSourceProvider(Supplier<ConnectorPageSource> pageSources)
            implements ConnectorPageSourceProvider
    {
        @Override
        public ConnectorPageSource createPageSource(
                ConnectorTransactionHandle transaction,
                ConnectorSession session,
                ConnectorSplit split,
                ConnectorTableHandle table,
                Optional<ConnectorTableCredentials> tableCredentials,
                List<ColumnHandle> columns,
                DynamicFilter dynamicFilter,
                MemoryContext memoryContext)
        {
            return pageSources.get();
        }
    }

    // Delivers no page until the gate opens
    private static final class GatedPageSource
            implements ConnectorPageSource
    {
        private final List<Page> pages;
        private final CompletableFuture<?> gate;
        // Runs when the sink copies a page
        private final Runnable beforeLoad;
        private int next;

        private GatedPageSource(List<Page> pages, CompletableFuture<?> gate, Runnable beforeLoad)
        {
            this.pages = ImmutableList.copyOf(pages);
            this.gate = gate;
            this.beforeLoad = beforeLoad;
        }

        @Override
        public CompletableFuture<?> isBlocked()
        {
            return gate;
        }

        @Override
        public SourcePage getNextSourcePage()
        {
            if (!gate.isDone()) {
                return null;
            }
            Page page = pages.get(next++);
            return new TestingSourcePage(page.getPositionCount(), page.getBlock(0))
            {
                @Override
                public Block getBlock(int channel)
                {
                    beforeLoad.run();
                    return super.getBlock(channel);
                }
            };
        }

        @Override
        public boolean isFinished()
        {
            return next == pages.size();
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
        public void close() {}
    }
}
