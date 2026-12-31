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
package io.trino.execution.v2.spill;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import io.airlift.stats.TestingGcMonitor;
import io.airlift.units.DataSize;
import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import io.trino.execution.TaskStateMachine;
import io.trino.execution.buffer.CompressionCodec;
import io.trino.execution.v2.ExecutionContext;
import io.trino.execution.v2.V2DriverHarness;
import io.trino.memory.MemoryPool;
import io.trino.memory.QueryContext;
import io.trino.operator.DriverContext;
import io.trino.operator.DriverYieldScanner;
import io.trino.operator.PageWithPositionComparator;
import io.trino.operator.SimplePageWithPositionComparator;
import io.trino.operator.TaskContext;
import io.trino.plugin.base.metrics.LongCount;
import io.trino.plugin.base.metrics.TDigestHistogram;
import io.trino.spi.Page;
import io.trino.spi.QueryId;
import io.trino.spi.metrics.Metric;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.spiller.SpillSpaceTracker;
import io.trino.spiller.SpillerStats;
import io.trino.sql.planner.plan.PlanNodeId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.concurrent.ScheduledExecutorService;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.io.MoreFiles.listFiles;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static com.google.common.util.concurrent.MoreExecutors.newDirectExecutorService;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.units.DataSize.Unit.GIGABYTE;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.execution.buffer.CompressionCodec.LZ4;
import static io.trino.execution.buffer.CompressionCodec.NONE;
import static io.trino.execution.buffer.PagesSerdeFactory.SERIALIZED_PAGE_DEFAULT_BLOCK_SIZE_IN_BYTES;
import static io.trino.execution.v2.V2DriverHarness.syncControl;
import static io.trino.execution.v2.memory.DynamicQueryBudget.BudgetMode.FAIL_AT_BUDGET;
import static io.trino.execution.v2.spill.SortedRunMerger.bytesPerReader;
import static io.trino.execution.v2.spill.SortedRunMerger.finalFanIn;
import static io.trino.execution.v2.spill.SortedRunMerger.finalMergeBytes;
import static io.trino.execution.v2.spill.SortedRunMerger.minPassBytes;
import static io.trino.execution.v2.spill.SpillRunMetrics.DISK_BYTES_READ;
import static io.trino.execution.v2.spill.SpillRunMetrics.MAX_MERGE_FAN_IN;
import static io.trino.execution.v2.spill.SpillRunMetrics.MERGE_PASSES;
import static io.trino.execution.v2.spill.SpillRunMetrics.RUNS_WRITTEN;
import static io.trino.metadata.InternalBlockEncodingSerde.TESTING_BLOCK_ENCODING_SERDE;
import static io.trino.operator.PageAssertions.assertSameDataInOrder;
import static io.trino.spi.StandardErrorCode.EXCEEDED_SPILL_LIMIT;
import static io.trino.spi.block.PageBuilderStatus.DEFAULT_MAX_PAGE_SIZE_IN_BYTES;
import static io.trino.spi.connector.SortOrder.ASC_NULLS_LAST;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static org.assertj.core.api.Assertions.assertThat;

@Timeout(30)
final class TestSortedRunMerger
{
    private static final QueryId QUERY_ID = new QueryId("test_query");
    private static final List<Type> TYPES = ImmutableList.of(BIGINT, VARCHAR);
    private static final PageWithPositionComparator BY_KEY = new SimplePageWithPositionComparator(
            ImmutableList.of(BIGINT),
            ImmutableList.of(0),
            ImmutableList.of(ASC_NULLS_LAST),
            new TypeOperators());

    @TempDir
    private Path spillPath;

    private final ScheduledExecutorService executor = newSingleThreadScheduledExecutor(daemonThreadsNamed("test-sorted-run-merger-%s"));
    private SpillSpaceTracker spillSpace = new SpillSpaceTracker(DataSize.of(1, GIGABYTE));

    @AfterEach
    void tearDown()
    {
        executor.shutdownNow();
    }

    @ParameterizedTest
    @CsvSource({"2, true", "1, false"})
    void testMultiPassMerge(int finalFanIn, boolean inMemoryInput)
            throws Exception
    {
        ExecutionContext context = context();
        LocalSpillStorage storage = storage(LZ4);

        // Deal shuffled keys into seven sorted runs and any sorted remainder in memory.
        int keyCount = inMemoryInput ? 8000 : 7000;
        List<Long> keys = new ArrayList<>(range(0, keyCount));
        Collections.shuffle(keys, new Random(42));
        List<SpillRunHandle> runs = new ArrayList<>();
        for (int run = 0; run < 7; run++) {
            runs.add(writeRun(storage, context, Lists.partition(sorted(keys.subList(run * 1000, (run + 1) * 1000)), 300).stream().map(chunk -> rows(chunk, "row ")).toList()));
        }
        Optional<Iterator<Page>> inMemory = Optional.empty();
        if (inMemoryInput) {
            inMemory = Optional.of(ImmutableList.of(rows(sorted(keys.subList(7000, 8000)), "row ")).iterator());
        }

        SpillRunMetrics metrics = new SpillRunMetrics();
        List<Page> merged = new ArrayList<>();
        try (SortedRunMerger merger = new SortedRunMerger(storage, runs, TYPES, BY_KEY, 3, metrics, context)) {
            // The budget funds a wide pass, so the cap of 3 alone forces several passes.
            while (merger.runCount() > finalFanIn) {
                merger.mergeIntermediatePass(finalFanIn, DataSize.of(64, MEGABYTE).toBytes());
            }
            assertThat(merger.runCount()).isEqualTo(finalFanIn);
            // With nothing in memory, the passes leave a lone run, which the final merge passes straight through.
            merger.startFinalMerge(inMemory, finalMergeBytes(storage, finalFanIn, inMemoryInput));
            for (Page page = merger.nextPage(); page != null; page = merger.nextPage()) {
                merged.add(page);
            }
        }

        assertSameDataInOrder(TYPES, merged, ImmutableList.of(rows(range(0, keyCount), "row ")));
        // Seven runs merge down to two in passes of 2, 3 and 3, or to one in three passes of 3,
        // and then the final pass reads what is left.
        Map<String, Metric<?>> values = metrics.getMetrics().getMetrics();
        assertThat(values.get(MERGE_PASSES)).isEqualTo(new LongCount(4));
        assertThat(((TDigestHistogram) values.get(MAX_MERGE_FAN_IN)).getMax()).isEqualTo(3);
        assertThat(values.get(RUNS_WRITTEN)).isEqualTo(new LongCount(3));
        // Every consumed run, intermediate ones included, is gone.
        assertNoSpill();
    }

    @Test
    void testIntermediatePassKeepsPagesWithinLimit()
            throws Exception
    {
        ExecutionContext context = context();
        LocalSpillStorage storage = storage(LZ4);
        // Runs that do not overlap merge page by page, and two of these pages together are over the limit.
        String prefix = "x".repeat(900);
        List<SpillRunHandle> runs = new ArrayList<>();
        for (int run = 0; run < 2; run++) {
            int start = run * 3000;
            runs.add(writeRun(storage, context, IntStream.range(0, 3)
                    .mapToObj(page -> rows(range(start + page * 1000, start + (page + 1) * 1000), prefix))
                    .toList()));
        }

        List<Page> merged = new ArrayList<>();
        try (SortedRunMerger merger = new SortedRunMerger(storage, runs, TYPES, BY_KEY, 2, new SpillRunMetrics(), context)) {
            merger.mergeIntermediatePass(1, minPassBytes(storage));
            // A lone run passes straight through, so these are the pages the pass wrote.
            merger.startFinalMerge(Optional.empty(), merger.finalMergeBytes(false));
            for (Page page = merger.nextPage(); page != null; page = merger.nextPage()) {
                merged.add(page);
            }
        }
        assertThat(merged).allSatisfy(page -> assertThat(page.getSizeInBytes()).isLessThanOrEqualTo(DEFAULT_MAX_PAGE_SIZE_IN_BYTES));
        assertSameDataInOrder(TYPES, merged, ImmutableList.of(rows(range(0, 6000), prefix)));
        assertNoSpill();
    }

    @Test
    void testCloseBeforeFinalMergeEnds()
            throws Exception
    {
        ExecutionContext context = context();
        LocalSpillStorage storage = storage(NONE);
        // The first run is far longer than its reader's buffers, so the merge closes before reading all of it.
        String prefix = "x".repeat(900);
        List<SpillRunHandle> runs = ImmutableList.of(
                writeRun(storage, context, IntStream.range(0, 5)
                        .mapToObj(page -> rows(range(page * 1000, (page + 1) * 1000), prefix))
                        .toList()),
                writeRun(storage, context, ImmutableList.of(rows(range(5000, 6000), prefix))));
        SpillRunMetrics metrics = new SpillRunMetrics();
        try (SortedRunMerger merger = new SortedRunMerger(storage, runs, TYPES, BY_KEY, 2, metrics, context)) {
            merger.startFinalMerge(Optional.empty(), merger.finalMergeBytes(false));
            assertThat(merger.nextPage()).isNotNull();
        }
        assertThat(((LongCount) metrics.getMetrics().getMetrics().get(DISK_BYTES_READ)).getTotal())
                .isPositive()
                .isLessThan(runs.stream().mapToLong(SpillRunHandle::diskBytes).sum());
        assertNoSpill();
    }

    @Test
    void testCloseAfterFailedPass()
            throws Exception
    {
        // The two runs fit the limit, but not next to the run they merge into.
        spillSpace = new SpillSpaceTracker(DataSize.of(64, KILOBYTE));
        ExecutionContext context = context();
        LocalSpillStorage storage = storage(NONE);
        List<SpillRunHandle> runs = ImmutableList.of(
                writeRun(storage, context, ImmutableList.of(rows(range(0, 1000), "row "))),
                writeRun(storage, context, ImmutableList.of(rows(range(1000, 2000), "row "))));
        try (SortedRunMerger merger = new SortedRunMerger(storage, runs, TYPES, BY_KEY, 2, new SpillRunMetrics(), context)) {
            assertTrinoExceptionThrownBy(() -> merger.mergeIntermediatePass(1, minPassBytes(storage)))
                    .hasErrorCode(EXCEEDED_SPILL_LIMIT);
            assertThat(merger.runCount()).isEqualTo(2);
        }
        assertNoSpill();
    }

    @Test
    void testFinalMergeOfNothing()
    {
        try (SortedRunMerger merger = new SortedRunMerger(storage(LZ4), ImmutableList.of(), TYPES, BY_KEY, 2, new SpillRunMetrics(), context())) {
            merger.startFinalMerge(Optional.empty(), merger.finalMergeBytes(false));
            assertThat(merger.nextPage()).isNull();
        }
    }

    @Test
    void testFinalMergeSizing()
    {
        long page = DEFAULT_MAX_PAGE_SIZE_IN_BYTES;
        LocalSpillStorage storage = storage(NONE);
        long reader = bytesPerReader(storage);
        // The merged page can pass the limit by one input page, and an input in memory adds its head.
        assertThat(finalMergeBytes(storage, 0, false)).isEqualTo(2 * page);
        assertThat(finalMergeBytes(storage, 0, true)).isEqualTo(3 * page);
        // A lone run passes through without a merge.
        assertThat(finalMergeBytes(storage, 1, false)).isEqualTo(reader);
        assertThat(finalMergeBytes(storage, 1, true)).isEqualTo(reader + 3 * page);
        assertThat(finalMergeBytes(storage, 3, false)).isEqualTo(3 * reader + 2 * page);

        assertThat(finalFanIn(storage, finalMergeBytes(storage, 3, false), 8, false)).isEqualTo(3);
        assertThat(finalFanIn(storage, finalMergeBytes(storage, 3, false), 2, false)).isEqualTo(2);
        assertThat(finalFanIn(storage, finalMergeBytes(storage, 3, false), 8, true)).isEqualTo(2);
        // One run streams even when the room is too small for it.
        assertThat(finalFanIn(storage, finalMergeBytes(storage, 2, false) - 1, 8, false)).isEqualTo(1);
        assertThat(finalFanIn(storage, 0, 8, true)).isEqualTo(1);

        // Short runs need only twice their disk bytes for buffers, and their own size for each page.
        SpillRunHandle shortRun = new SpillRunHandle("short", 1, 100 * 1024, 16 * 1024, 16 * 1024);
        SpillRunHandle tinyRun = new SpillRunHandle("tiny", 1, 1, 1, 1);
        long shortBytes = (32 + 2 * 100) * 1024;
        long tinyBytes = (8 + 2 * 64) * 1024;
        try (SortedRunMerger merger = new SortedRunMerger(storage, ImmutableList.of(shortRun, tinyRun), TYPES, BY_KEY, 2, new SpillRunMetrics(), context())) {
            assertThat(merger.finalMergeBytes(false)).isEqualTo(shortBytes + tinyBytes + 2 * page);
        }
        try (SortedRunMerger merger = new SortedRunMerger(storage, ImmutableList.of(shortRun), TYPES, BY_KEY, 2, new SpillRunMetrics(), context())) {
            assertThat(merger.finalMergeBytes(false)).isEqualTo(shortBytes);
            assertThat(merger.finalMergeBytes(true)).isEqualTo(shortBytes + 3 * page);
        }
    }

    @ParameterizedTest
    @CsvSource({"NONE, false, 0", "LZ4, false, 1", "NONE, true, 1", "ZSTD, true, 2"})
    void testSerdeBufferSizing(CompressionCodec codec, boolean encryption, int serdeBuffers)
    {
        LocalSpillStorage storage = storage(codec, encryption);
        long block = SERIALIZED_PAGE_DEFAULT_BLOCK_SIZE_IN_BYTES;
        assertThat(storage.writerSerdeBufferBytes(DEFAULT_MAX_PAGE_SIZE_IN_BYTES)).isEqualTo(serdeBuffers * block);
        assertThat(storage.readerSerdeBufferBytes(DEFAULT_MAX_PAGE_SIZE_IN_BYTES)).isEqualTo(serdeBuffers * block);
        // Two readers and a writer
        assertThat(minPassBytes(storage)).isEqualTo(DataSize.of(9, MEGABYTE).toBytes() + 3L * serdeBuffers * block);
        // A short run's blocks are no larger than its pages.
        SpillRunHandle shortRun = new SpillRunHandle("short", 1, 100 * 1024, 16 * 1024, 16 * 1024);
        try (SortedRunMerger merger = new SortedRunMerger(storage, ImmutableList.of(shortRun), TYPES, BY_KEY, 2, new SpillRunMetrics(), context())) {
            assertThat(merger.finalMergeBytes(false)).isEqualTo((32 + (2 + serdeBuffers) * 100) * 1024L);
        }
    }

    private ExecutionContext context()
    {
        QueryContext queryContext = new QueryContext(
                QUERY_ID,
                DataSize.of(256, MEGABYTE),
                new MemoryPool(DataSize.of(1, GIGABYTE)),
                0L,
                new TestingGcMonitor(),
                directExecutor(),
                DriverYieldScanner.NOOP,
                executor,
                DataSize.of(1, GIGABYTE),
                spillSpace);
        TaskContext task = queryContext.addV2TaskContext(
                new TaskStateMachine(new TaskId(new StageId(QUERY_ID, 0), 0, 0), directExecutor()),
                ImmutableMap.of(),
                TEST_SESSION,
                () -> {},
                true,
                true,
                FAIL_AT_BUDGET);
        DriverContext driver = task.addPipelineContext(0, true, true, false).addDriverContext();
        return V2DriverHarness.executionContext(driver, 0, new PlanNodeId("merge"), "merge", syncControl());
    }

    private LocalSpillStorage storage(CompressionCodec codec)
    {
        return storage(codec, false);
    }

    private LocalSpillStorage storage(CompressionCodec codec, boolean encryption)
    {
        return new LocalSpillStorage(newDirectExecutorService(), TESTING_BLOCK_ENCODING_SERDE, new SpillerStats(), ImmutableList.of(spillPath), 1.0, codec, encryption);
    }

    private static SpillRunHandle writeRun(SpillStorage storage, ExecutionContext context, List<Page> pages)
    {
        try (SpillRunWriter writer = storage.createRun(TYPES, DataSize.of(1, MEGABYTE).toBytes(), context)) {
            pages.forEach(writer::append);
            return writer.seal();
        }
    }

    private void assertNoSpill()
            throws Exception
    {
        assertThat(listFiles(spillPath)).isEmpty();
        assertThat(spillSpace.getCurrentBytes()).isZero();
    }

    private static List<Long> range(int start, int end)
    {
        return LongStream.range(start, end).boxed().toList();
    }

    private static List<Long> sorted(List<Long> keys)
    {
        return keys.stream().sorted().collect(toImmutableList());
    }

    private static Page rows(List<Long> keys, String prefix)
    {
        return new Page(createLongsBlock(keys), createStringsBlock(keys.stream().map(key -> prefix + key).collect(toImmutableList())));
    }
}
