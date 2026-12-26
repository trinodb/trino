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
import io.trino.sql.planner.plan.PlanNodeId;
import org.junit.jupiter.api.AfterEach;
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
import java.util.stream.LongStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.io.MoreFiles.listFiles;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static com.google.common.util.concurrent.MoreExecutors.newDirectExecutorService;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.units.DataSize.Unit.GIGABYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.execution.buffer.CompressionCodec.LZ4;
import static io.trino.execution.v2.V2DriverHarness.syncControl;
import static io.trino.execution.v2.memory.DynamicQueryBudget.BudgetMode.FAIL_AT_BUDGET;
import static io.trino.execution.v2.spill.SpillRunMetrics.MAX_MERGE_FAN_IN;
import static io.trino.execution.v2.spill.SpillRunMetrics.MERGE_PASSES;
import static io.trino.execution.v2.spill.SpillRunMetrics.RUNS_WRITTEN;
import static io.trino.metadata.InternalBlockEncodingSerde.TESTING_BLOCK_ENCODING_SERDE;
import static io.trino.operator.PageAssertions.assertSameDataInOrder;
import static io.trino.spi.connector.SortOrder.ASC_NULLS_LAST;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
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
    private final SpillSpaceTracker spillSpace = new SpillSpaceTracker(DataSize.of(1, GIGABYTE));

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
        ExecutionContext context = V2DriverHarness.executionContext(driver, 0, new PlanNodeId("merge"), "merge", syncControl());
        LocalSpillStorage storage = new LocalSpillStorage(newDirectExecutorService(), TESTING_BLOCK_ENCODING_SERDE, ImmutableList.of(spillPath), 1.0, LZ4, false);

        // Deal shuffled keys into seven sorted runs and any sorted remainder in memory.
        int keyCount = inMemoryInput ? 8000 : 7000;
        List<Long> keys = new ArrayList<>(LongStream.range(0, keyCount).boxed().toList());
        Collections.shuffle(keys, new Random(42));
        List<SpillRunHandle> runs = new ArrayList<>();
        for (int run = 0; run < 7; run++) {
            try (SpillRunWriter writer = storage.createRun(QUERY_ID, TYPES, DataSize.of(1, MEGABYTE).toBytes(), context)) {
                for (List<Long> chunk : Lists.partition(sorted(keys.subList(run * 1000, (run + 1) * 1000)), 300)) {
                    writer.append(rows(chunk));
                }
                runs.add(writer.seal());
            }
        }
        Optional<Iterator<Page>> inMemory = Optional.empty();
        if (inMemoryInput) {
            inMemory = Optional.of(ImmutableList.of(rows(sorted(keys.subList(7000, 8000)))).iterator());
        }

        SpillRunMetrics metrics = new SpillRunMetrics();
        List<Page> merged = new ArrayList<>();
        try (SortedRunMerger merger = new SortedRunMerger(storage, runs, TYPES, BY_KEY, 3, metrics, context)) {
            // The budget funds a wide pass, so the cap of 3 alone forces several passes.
            while (merger.runCount() > finalFanIn) {
                merger.mergeIntermediatePass(finalFanIn, DataSize.of(64, MEGABYTE).toBytes());
            }
            // With nothing in memory, the passes leave a lone run, which the final merge passes straight through.
            merger.startFinalMerge(inMemory, SortedRunMerger.finalMergeBytes(finalFanIn, inMemoryInput));
            for (Page page = merger.nextPage(); page != null; page = merger.nextPage()) {
                merged.add(page);
            }
        }

        assertSameDataInOrder(TYPES, merged, ImmutableList.of(rows(LongStream.range(0, keyCount).boxed().toList())));
        // Seven runs merge down to two in passes of 2, 3 and 3, or to one in three passes of 3,
        // and then the final pass reads what is left.
        Map<String, Metric<?>> values = metrics.getMetrics().getMetrics();
        assertThat(values.get(MERGE_PASSES)).isEqualTo(new LongCount(4));
        assertThat(((TDigestHistogram) values.get(MAX_MERGE_FAN_IN)).getMax()).isEqualTo(3);
        assertThat(values.get(RUNS_WRITTEN)).isEqualTo(new LongCount(3));
        // Every consumed run, intermediate ones included, is gone.
        assertThat(listFiles(spillPath)).isEmpty();
        assertThat(spillSpace.getCurrentBytes()).isZero();
    }

    private static List<Long> sorted(List<Long> keys)
    {
        return keys.stream().sorted().collect(toImmutableList());
    }

    private static Page rows(List<Long> keys)
    {
        return new Page(createLongsBlock(keys), createStringsBlock(keys.stream().map(key -> "row " + key).collect(toImmutableList())));
    }
}
