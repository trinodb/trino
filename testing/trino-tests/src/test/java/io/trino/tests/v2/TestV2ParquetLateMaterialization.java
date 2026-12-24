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
package io.trino.tests.v2;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import io.airlift.stats.TestingGcMonitor;
import io.airlift.units.DataSize;
import io.opentelemetry.api.trace.Span;
import io.trino.Session;
import io.trino.connector.CatalogHandle;
import io.trino.execution.SplitRunner.BlockedReason;
import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import io.trino.execution.TaskStateMachine;
import io.trino.execution.executor.scheduler.FairScheduler;
import io.trino.execution.v2.Batch;
import io.trino.execution.v2.Driver;
import io.trino.execution.v2.EndpointFactory;
import io.trino.execution.v2.ExecutionContext;
import io.trino.execution.v2.Operator;
import io.trino.execution.v2.OperatorFactory;
import io.trino.execution.v2.OperatorOutput;
import io.trino.execution.v2.Sink;
import io.trino.execution.v2.Source;
import io.trino.execution.v2.TableScanBatchSource;
import io.trino.execution.v2.TopNOperator;
import io.trino.execution.v2.V2OperatorStats;
import io.trino.execution.v2.memory.V2TaskMemory;
import io.trino.execution.v2.scheduler.DriverScheduler;
import io.trino.memory.MemoryPool;
import io.trino.memory.QueryContext;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.metadata.Metadata;
import io.trino.metadata.QualifiedObjectName;
import io.trino.metadata.Split;
import io.trino.metadata.TableHandle;
import io.trino.operator.DriverContext;
import io.trino.operator.DriverYieldScanner;
import io.trino.operator.TaskContext;
import io.trino.plugin.hive.TestingHivePlugin;
import io.trino.spi.QueryId;
import io.trino.spi.block.Block;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.ConnectorTableCredentials;
import io.trino.spi.connector.Constraint;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.connector.MemoryContext;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.spiller.SpillSpaceTracker;
import io.trino.split.PageSourceProvider;
import io.trino.split.PageSourceProviderFactory;
import io.trino.split.SplitSource;
import io.trino.sql.gen.OrderingCompiler;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.testing.DistributedQueryRunner;
import io.trino.testing.MaterializedRow;
import io.trino.tests.v2.EngineParity.Engine;
import io.trino.tests.v2.EngineParity.Outcome;
import io.trino.tests.v2.ExecutionRoute.OperatorStep;
import io.trino.tests.v2.ExecutionRoute.PipelineRoute;
import io.trino.tests.v2.ExecutionRoute.TaskRoute;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.stream.IntStream;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Throwables.getStackTraceAsString;
import static com.google.common.base.Throwables.throwIfUnchecked;
import static com.google.common.collect.MoreCollectors.onlyElement;
import static com.google.common.util.concurrent.Futures.getDone;
import static com.google.common.util.concurrent.Futures.immediateVoidFuture;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.concurrent.MoreFutures.getFutureValue;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.units.DataSize.Unit.GIGABYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.SystemSessionProperties.TASK_CONCURRENCY;
import static io.trino.execution.SplitRunner.BlockedReason.MEMORY;
import static io.trino.execution.SplitRunner.BlockedReason.OUTPUT;
import static io.trino.execution.v2.V2SessionProperties.V2_EXECUTION_ENABLED;
import static io.trino.execution.v2.memory.DynamicQueryBudget.BudgetMode.FAIL_AT_BUDGET;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.plugin.base.util.Closables.closeAllSuppress;
import static io.trino.spi.connector.SortOrder.ASC_NULLS_LAST;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.testing.TransactionBuilder.transaction;
import static io.trino.testing.assertions.Assert.assertEventually;
import static io.trino.tests.v2.OperatorFamily.WRITE_AND_SPECIALIZED;
import static io.trino.tests.v2.QualificationCase.statement;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static java.util.concurrent.TimeUnit.SECONDS;
import static java.util.stream.Collectors.joining;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.SAME_THREAD;

/**
 * Late materialization on a real Parquet file, read through the Hive connector and its page reader.
 * One file, sorted on {@code k}, holds 65,536 rows of the key, a scrambled key {@code s} and 256
 * payload columns. Each case runs under one session on stock, V2, and V2 with a 1MB read buffer.
 * The test proves each route and checks the
 * exact answer. The memory cases run early TopN through the batch scan in a task of their own,
 * while a peer query or a second query presses on its pool, and check what the reads hold while
 * the scan or the second query waits and that the pool gets all of it back.
 */
@TestInstance(PER_CLASS)
@Execution(SAME_THREAD)
public class TestV2ParquetLateMaterialization
{
    private static final int ROWS = 65_536;
    private static final int PAYLOAD_COLUMNS = 256;
    // Odd, so it permutes the keys modulo 2^16 and moves neighbors far apart
    private static final long SCRAMBLE = 40_503;
    private static final int ROW_GROUP_ROWS = 16_384;
    // The pool of the task each memory case runs in, with room for the scan's peak once the peer lets go
    private static final DataSize MEMORY_POOL = DataSize.of(1, GIGABYTE);
    // What a peer pressing from the start leaves free for the scan to read the first row group in, with or without the reads it no longer needs
    private static final long HEADROOM_FREE = DataSize.of(45, MEGABYTE).toBytes();
    // The connector reports the reader's memory to the scan rounded up to this granule
    private static final long CONNECTOR_GRANULARITY = DataSize.of(1, MEGABYTE).toBytes();
    // A query apart from the scan's, which presses on the pool and reserves from it
    private static final TaskId PEER = new TaskId(new StageId("peer", 0), 0, 0);
    // A query apart from the scan's, with a task of its own on the scan's pool, which reads the key and the first payload columns
    private static final QueryId SECOND_QUERY = new QueryId("second_query");
    private static final int SECOND_PAYLOAD_COLUMNS = 8;
    // The pool's tag for the connector's charge
    private static final String CONNECTOR_TAG = "TableScanBatchSource-ConnectorPageSource";
    // The methods that tell apart what ended the second query's wait, found as the innermost of them on the stack
    private static final Set<String> RELEASES = ImmutableSet.of(
            "PageReader.releaseInputIfExhausted",
            "ParquetReader.advanceToNextRowGroup",
            "ParquetReader.close",
            "MemoryScan.relievePressure");
    private static final OrderingCompiler ORDERING = new OrderingCompiler(new TypeOperators());
    private static final Set<String> SCANS = ImmutableSet.of(
            "TableScanOperator",
            "ScanFilterAndProjectOperator",
            "TableScanBatchSource");

    private enum Arm
    {
        STOCK(Engine.STOCK, Buffer.DEFAULT),
        V2(Engine.V2, Buffer.DEFAULT),
        // The smallest read buffer the connector allows, which bounds the merged ranges the reader loads column
        // chunks in
        V2_BUFFER_1MB(Engine.V2, Buffer.BUFFER_1MB);

        private final Engine engine;
        private final Buffer buffer;

        Arm(Engine engine, Buffer buffer)
        {
            this.engine = engine;
            this.buffer = buffer;
        }
    }

    // The read buffer of the catalog a scan reads through, with the default merge distance of 1MB
    private enum Buffer
    {
        DEFAULT("hive"),
        BUFFER_1MB("hive_buffer_1mb");

        private final String catalog;

        Buffer(String catalog)
        {
            this.catalog = catalog;
        }
    }

    // How the waiting scan's memory goes back to the pool
    private enum Release
    {
        // The peer frees what it took, and the scan finishes
        RESUME,
        // The scan is cancelled while it waits
        CANCEL,
    }

    // How a second query meets the scan while the scan holds the first row group, with HEADROOM_FREE left from the start
    enum Overlap
    {
        // Starts while the scan waits on its consumer after TopN's first batch, reads into the free bytes and holds
        // what it read while the scan reads on to the end of the first row group, then finishes before the scan does
        SPEND(Release.RESUME),
        // Starts once the scan waits at the end of the first row group and every free byte is taken, so it waits
        // for memory, and the scan then reads on
        TAKEN_RESUME(Release.RESUME),
        // As TAKEN_RESUME, but the scan is cancelled while the second query waits
        TAKEN_CANCEL(Release.CANCEL);

        private final Release release;

        Overlap(Release release)
        {
            this.release = release;
        }
    }

    enum Case
    {
        // Positive control: every engine pushes the 1-in-400 filter selection to the reader
        FILTER_LIMIT("SELECT * FROM wide WHERE k % 400 = 7 LIMIT 100", false, true),
        // The first 100 rows win, so later batches lose every row
        TOPN_EARLY("SELECT * FROM wide ORDER BY k LIMIT 100", true, false),
        // Every batch replaces the winners with its last 100 rows
        TOPN_REPLACING("SELECT * FROM wide ORDER BY k DESC LIMIT 100", true, false),
        // The winners are scattered through the file, and grow sparse as the heap fills
        TOPN_SCATTERED("SELECT * FROM wide ORDER BY s LIMIT 100", true, false),
        // Negative control: half the rows pass, too dense for the reader to skip any, and the batch
        // planner runs the filter, projection and batch global aggregation directly over the scan
        DENSE_AGGREGATE("SELECT count(*), %s FROM wide WHERE k %% 2 = 0".formatted(sums()), false, false),
        // Work control: half the rows pass, and the batch planner runs the filter and a projection of every payload column
        DENSE_PROJECTION("SELECT k, %s AS total FROM wide WHERE k %% 2 = 0".formatted(total()), false, false);

        private final String sql;
        private final boolean ordered;
        private final boolean stopsEarly;

        Case(String sql, boolean ordered, boolean stopsEarly)
        {
            this.sql = sql;
            this.ordered = ordered;
            this.stopsEarly = stopsEarly;
        }

        private QualificationCase qualification(Arm arm)
        {
            QualificationCase.Builder builder = statement("parquet_%s_%s".formatted(this, arm), sql);
            if (ordered) {
                builder.ordered();
            }
            if (stopsEarly) {
                builder.drawnFrom(sql.substring(0, sql.indexOf(" LIMIT"))).stopsEarly();
            }
            return builder.build();
        }
    }

    // The reader's and the pool's memory at one point of a scan, with the bytes read so far
    private record MemoryPoint(
            String point,
            long readerBytes,
            long connectorBytes,
            long queryBytes,
            long poolFreeBytes,
            long readBytes,
            long memoryWaits,
            String waitingOperators) {}

    // What the peer could reserve while the scan waited, and once the scan's memory went back to the pool
    private record PeerUse(
            boolean reservedWhileBlocked,
            boolean waitedWhileBlocked,
            boolean servedOnRelease,
            boolean spentAll,
            boolean fullAfterSpend,
            long poolReservedAtEnd) {}

    // How a driver ended, by witnesses apart from one another: its scheduler's future, what it threw and what that
    // suppressed, what its context recorded once the scheduler scope closed (a finished driver completes in its pipeline
    // and has an end time, a failed one fails its task), and whether the context counts as done
    private record DriverEnd(
            String future,
            String failure,
            int suppressed,
            int completedDrivers,
            boolean endTime,
            String taskState,
            boolean contextDone)
    {
        private static final DriverEnd UNRECORDED = new DriverEnd("-", "-", -1, -1, false, "-", false);
        private static final DriverEnd FINISHED = new DriverEnd("SUCCESS", "-", 0, 1, true, "RUNNING", true);
        private static final DriverEnd CANCELLED = new DriverEnd("CancellationException", "CancellationException", 0, 0, false, "FAILING", true);
    }

    // One step of a run beside a second query: what each query holds, how far each has read and what each waits on
    private record OverlapStep(
            String step,
            long scanBatches,
            long scanQueryBytes,
            long scanReaderBytes,
            String scanWaiting,
            long secondRows,
            long secondQueryBytes,
            String secondWaiting,
            long poolFreeBytes) {}

    // The second query's memory as each batch arrives and once it is summed
    private record SecondPoint(String point, long firstRow, long queryBytes) {}

    private DistributedQueryRunner queryRunner;
    private final Map<Buffer, EngineParity> parities = new EnumMap<>(Buffer.class);

    @BeforeAll
    public void setUp()
            throws Exception
    {
        Session session = session(Buffer.DEFAULT);
        queryRunner = DistributedQueryRunner.builder(session)
                .setWorkerCount(0)
                .addExtraProperty("experimental.v2-execution-enabled", "true")
                // Cleanup checks read every task's final state, which the default purges after 10 seconds
                .addExtraProperty("task.info.max-age", "1m")
                .build();
        try {
            queryRunner.installPlugin(new TestingHivePlugin(queryRunner.getCoordinator().getBaseDataDir().resolve("hive_data")));
            // The sorted write spills past the sort buffer. Keep the spill files beside the table file,
            // since the testing file system serves only the catalog's local directory.
            queryRunner.createCatalog("hive", "hive", ImmutableMap.of("hive.temporary-staging-directory-enabled", "false"));
            queryRunner.execute("CREATE SCHEMA hive.v2");
            Session writer = Session.builder(session)
                    .setCatalogSessionProperty("hive", "parquet_writer_row_group_max_row_count", String.valueOf(ROW_GROUP_ROWS))
                    .build();
            queryRunner.execute(writer, createTable());
            assertThat(queryRunner.execute(session, "SELECT count(*), count(DISTINCT s), count(DISTINCT \"$path\") FROM wide").getMaterializedRows())
                    .singleElement()
                    .satisfies(row -> assertThat(row.getFields()).containsExactly((long) ROWS, (long) ROWS, 1L));
            // The same table through the same metastore, read with the smallest read buffer the connector allows
            queryRunner.createCatalog(Buffer.BUFFER_1MB.catalog, "hive", ImmutableMap.of(
                    "hive.temporary-staging-directory-enabled", "false",
                    "hive.metastore.catalog.dir", "local:///hive",
                    "parquet.max-buffer-size", "1MB"));
            assertThat(queryRunner.execute(session(Buffer.BUFFER_1MB), "SELECT DISTINCT \"$path\" FROM wide").getOnlyColumnAsSet())
                    .isEqualTo(queryRunner.execute(session, "SELECT DISTINCT \"$path\" FROM wide").getOnlyColumnAsSet());
        }
        catch (Exception e) {
            throw closeAllSuppress(e, queryRunner);
        }
        parities.put(Buffer.DEFAULT, new EngineParity(queryRunner, session, Optional.empty()));
        parities.put(Buffer.BUFFER_1MB, new EngineParity(queryRunner, session(Buffer.BUFFER_1MB), Optional.empty()));
    }

    private static Session session(Buffer buffer)
    {
        // V2 is on for the cluster; statements outside a parity arm stay on stock
        return testSessionBuilder()
                .setCatalog(buffer.catalog)
                .setSchema("v2")
                .setSystemProperty(V2_EXECUTION_ENABLED, "false")
                .setSystemProperty(TASK_CONCURRENCY, "4")
                // One split, so one reader grows its batches through every row group of the file
                .setCatalogSessionProperty(buffer.catalog, "max_split_size", "1GB")
                .setCatalogSessionProperty(buffer.catalog, "parquet_max_split_size", "1GB")
                .build();
    }

    @AfterAll
    public void tearDown()
    {
        if (queryRunner != null) {
            queryRunner.close();
            queryRunner = null;
        }
    }

    @ParameterizedTest
    @EnumSource(Case.class)
    public void testLateMaterialization(Case testCase)
    {
        Map<Arm, Outcome> outcomes = new EnumMap<>(Arm.class);
        for (Arm arm : Arm.values()) {
            outcomes.put(arm, parities.get(arm.buffer).run(testCase.qualification(arm), arm.engine));
        }

        // Check every arm, so a failure in one does not hide the others
        List<AssertionError> failures = new ArrayList<>();
        for (Map.Entry<Arm, Outcome> entry : outcomes.entrySet()) {
            try {
                verify(testCase, entry.getKey(), entry.getValue(), outcomes.get(Arm.STOCK));
            }
            catch (AssertionError failure) {
                failures.add(failure);
            }
        }
        if (!failures.isEmpty()) {
            AssertionError failure = new AssertionError("%s of %s arms failed for %s".formatted(failures.size(), outcomes.size(), testCase));
            failures.forEach(failure::addSuppressed);
            throw failure;
        }
    }

    // Hive collects write statistics for each partition, which V2 computes in its writers and finisher
    @Test
    public void testPartitionedWriteStatistics()
    {
        QualificationCase insert = statement("hive_partitioned_insert", WRITE_AND_SPECIALIZED, "INSERT INTO ${target} VALUES (1, 0.5, 'a'), (2, 1.5, 'b'), (3, 2.5, 'a'), (4, NULL, 'b')")
                .writes("hive.v2")
                .setup("CREATE TABLE ${target} (k bigint, v double, p varchar) WITH (partitioned_by = ARRAY['p'])")
                .effect("SHOW STATS FOR (SELECT * FROM ${target} WHERE p = 'b')")
                .statistics()
                .operators("TableWriterOperator", "TableFinishOperator")
                .runsOnV2("TableWriterOperator", "TableFinishOperator")
                .build();
        EngineParity.assertV2Route(insert, insert.name(), parities.get(Buffer.DEFAULT).assertParity(insert).v2());
    }

    /**
     * Early TopN over the batch planner's scan of the file, in a task of its own whose pool a peer query presses on.
     * The reader loads a merged range whole on the first read of a column chunk in it, and frees it once it has
     * freed every chunk in it, which it does for a row group's chunks when it moves past the group and for the rest
     * when it closes. The scan and TopN wait for memory only between reads, so a waiting scan holds what its reader
     * has charged. When the first batch of the second row group arrives, the peer takes every free byte, so the scan
     * or TopN waits for memory. The waiting scan either finishes once the peer lets go or is cancelled, and either
     * way gives back everything, which the peer can then spend.
     */
    @Test
    public void testMergedReadsUnderPressure()
    {
        // Check every run, so a failure in one does not hide the others
        List<AssertionError> failures = new ArrayList<>();
        for (Buffer buffer : Buffer.values()) {
            for (Release release : Release.values()) {
                MemoryScan scan = scanUnderPressure(buffer, release);
                try {
                    verifyMemory(buffer, release, scan);
                }
                catch (AssertionError failure) {
                    failures.add(failure);
                }
            }
        }
        if (!failures.isEmpty()) {
            int runs = Buffer.values().length * Release.values().length;
            AssertionError failure = new AssertionError("%s of %s runs failed under pressure".formatted(failures.size(), runs));
            failures.forEach(failure::addSuppressed);
            throw failure;
        }
    }

    /**
     * Early TopN over the batch planner's scan of the file, in a task whose pool a peer query leaves
     * {@link #HEADROOM_FREE} from the start, beside a second query: the driver of another query, with a task of its own
     * on the scan's pool, which the scan's scheduler runs over the same file. The coordinator neither plans nor
     * dispatches it. Once TopN has processed the first batch, and again at the end of the first row group, the scan
     * waits on its consumer's credit, as a slow consumer makes it, holding what the first row group charged. The second
     * query reads the key and the first payload columns of every row and sums them. It either reads into the free bytes
     * and holds them across the scan's batches, or finds every free byte taken and waits for memory until the scan moves
     * past the first row group or is cancelled. Each run checks, in order, what each query holds and how far it has
     * read, what ended the second query's wait, and how each driver ended.
     */
    @ParameterizedTest
    @EnumSource(Overlap.class)
    public void testSecondQueryWhileScanOpen(Overlap overlap)
    {
        // Check every run, so a failure in one does not hide the others
        List<AssertionError> failures = new ArrayList<>();
        for (Buffer buffer : Buffer.values()) {
            MemoryScan scan = scanBesideSecondQuery(buffer, overlap);
            try {
                verifyOverlap(buffer, overlap, scan);
            }
            catch (AssertionError failure) {
                failures.add(failure);
            }
        }
        if (!failures.isEmpty()) {
            AssertionError failure = new AssertionError("%s of %s runs failed beside a second query %s".formatted(failures.size(), Buffer.values().length, overlap));
            failures.forEach(failure::addSuppressed);
            throw failure;
        }
    }

    private MemoryScan scanUnderPressure(Buffer buffer, Release release)
    {
        Metadata metadata = queryRunner.getPlannerContext().getMetadata();
        // A transaction checks the catalog's session properties with the session's own manager, which the coordinator
        // replaces for a query, so the same session is bound to the coordinator's manager here
        Session bound = session(buffer).toSessionRepresentation().toSession(queryRunner.getSessionPropertyManager());
        return transaction(queryRunner.getTransactionManager(), metadata, queryRunner.getAccessControl())
                .execute(bound, session -> {
                    TableHandle table = metadata.getTableHandle(session, new QualifiedObjectName(buffer.catalog, "v2", "wide")).orElseThrow();
                    Map<String, ColumnHandle> handles = metadata.getColumnHandles(session, table);
                    List<ColumnMetadata> columns = metadata.getTableMetadata(session, table).columns().stream()
                            .filter(column -> !column.isHidden())
                            .toList();
                    try (MemoryScan scan = new MemoryScan(session, release, Optional.empty(), queryRunner.getPageSourceManager())) {
                        scan.run(
                                onlySplit(session, table),
                                table,
                                columns.stream().map(column -> handles.get(column.getName())).toList(),
                                columns.stream().map(ColumnMetadata::getType).toList());
                        return scan;
                    }
                });
    }

    private MemoryScan scanBesideSecondQuery(Buffer buffer, Overlap overlap)
    {
        Metadata metadata = queryRunner.getPlannerContext().getMetadata();
        Session bound = session(buffer).toSessionRepresentation().toSession(queryRunner.getSessionPropertyManager());
        List<String> secondNames = Stream.concat(Stream.of("k"), IntStream.range(0, SECOND_PAYLOAD_COLUMNS).mapToObj(TestV2ParquetLateMaterialization::payload)).toList();
        return transaction(queryRunner.getTransactionManager(), metadata, queryRunner.getAccessControl())
                .execute(bound, session -> {
                    TableHandle table = metadata.getTableHandle(session, new QualifiedObjectName(buffer.catalog, "v2", "wide")).orElseThrow();
                    Map<String, ColumnHandle> handles = metadata.getColumnHandles(session, table);
                    List<ColumnMetadata> columns = metadata.getTableMetadata(session, table).columns().stream()
                            .filter(column -> !column.isHidden())
                            .toList();
                    List<ColumnMetadata> secondColumns = columns.stream()
                            .filter(column -> secondNames.contains(column.getName()))
                            .toList();
                    checkState(secondColumns.size() == secondNames.size(), "The second query's columns are %s", secondColumns);
                    try (MemoryScan scan = new MemoryScan(session, overlap.release, Optional.of(overlap), queryRunner.getPageSourceManager())) {
                        scan.runBesideSecondQuery(
                                onlySplit(session, table),
                                table,
                                columns.stream().map(column -> handles.get(column.getName())).toList(),
                                columns.stream().map(ColumnMetadata::getType).toList(),
                                secondColumns.stream().map(column -> handles.get(column.getName())).toList(),
                                secondColumns.stream().map(ColumnMetadata::getType).toList());
                        return scan;
                    }
                });
    }

    // The session's split size keeps the table's one file whole
    private Split onlySplit(Session session, TableHandle table)
    {
        SplitSource source = queryRunner.getSplitManager().getSplits(session, Span.getInvalid(), table, DynamicFilter.EMPTY, Constraint.alwaysTrue());
        try {
            List<Split> splits = new ArrayList<>();
            while (!source.isFinished()) {
                splits.addAll(getFutureValue(source.getNextBatch(1000)).getSplits());
            }
            return splits.stream().collect(onlyElement());
        }
        finally {
            source.close();
        }
    }

    private static void verifyMemory(Buffer buffer, Release release, MemoryScan scan)
    {
        String description = "%s %s".formatted(buffer, release);
        assertThat(scan.failures).describedAs("%s harness failures", description).isEmpty();
        List<MemoryPoint> points = scan.points;
        MemoryPoint blocked = point(points, "BLOCKED");
        MemoryPoint closed = point(points, "CLOSED");
        // The connector reports the reader's memory rounded up to the granule, whatever the reader holds
        assertThat(points).allSatisfy(point -> assertThat(point.connectorBytes())
                .describedAs("%s connector charge at %s", description, point)
                .isEqualTo(roundUpToGranule(point.readerBytes())));

        // One wait for memory, with the pool full and the peer unable to reserve any of it
        assertThat(blocked.memoryWaits()).describedAs("%s waits for memory", description).isOne();
        assertThat(blocked.waitingOperators()).describedAs("%s operators waiting for memory", description).isNotEmpty();
        assertThat(blocked.poolFreeBytes()).describedAs("%s free bytes while waiting", description).isNotPositive();
        PeerUse peer = scan.peer.orElseThrow();
        assertThat(peer.reservedWhileBlocked()).describedAs("%s peer reserved while the scan waited", description).isFalse();
        assertThat(peer.waitedWhileBlocked()).describedAs("%s peer waited with the scan", description).isTrue();

        // Once the scan lets go it holds nothing, and the peer can spend every byte of the pool it does not hold
        assertThat(closed.readerBytes()).describedAs("%s reader memory after close", description).isZero();
        assertThat(closed.queryBytes()).describedAs("%s query memory after close", description).isZero();
        assertThat(peer.servedOnRelease()).describedAs("%s peer served once the scan let go", description).isTrue();
        assertThat(peer.spentAll()).describedAs("%s peer spent the free pool", description).isTrue();
        assertThat(peer.fullAfterSpend()).describedAs("%s pool full after the peer spent it", description).isTrue();
        assertThat(peer.poolReservedAtEnd()).describedAs("%s pool reserved at the end", description).isZero();

        switch (release) {
            case RESUME -> verifyEarlyTopN(description, scan);
            case CANCEL -> {
                assertThat(scan.cancelled).describedAs("%s cancelled", description).isTrue();
                assertThat(scan.rows).describedAs("%s rows", description).isEmpty();
                // The cancelled scan reads nothing after its wait
                assertThat(closed.readBytes()).describedAs("%s bytes read after the wait", description).isEqualTo(blocked.readBytes());
            }
        }
    }

    private static void verifyEarlyTopN(String description, MemoryScan scan)
    {
        assertThat(scan.cancelled).describedAs("%s cancelled", description).isFalse();
        List<List<Long>> rows = scan.rows;
        assertThat(rows.stream().map(List::getFirst).toList()).describedAs("%s keys", description).isEqualTo(LongStream.range(0, 100).boxed().toList());
        for (List<Long> row : rows) {
            long key = row.getFirst();
            assertThat(row.get(1)).describedAs("%s scrambled key of row %s", description, key).isEqualTo(scramble(key));
            for (int column = 0; column < PAYLOAD_COLUMNS; column++) {
                assertThat(row.get(2 + column)).describedAs("%s %s of row %s", description, payload(column), key).isEqualTo(payloadValue(key, column));
            }
        }
    }

    private static void verifyOverlap(Buffer buffer, Overlap overlap, MemoryScan scan)
    {
        String description = "%s %s".formatted(buffer, overlap);
        assertThat(scan.failures).describedAs("%s harness failures", description).isEmpty();
        List<MemoryPoint> points = scan.points;
        assertThat(points).allSatisfy(point -> assertThat(point.connectorBytes())
                .describedAs("%s connector charge at %s", description, point)
                .isEqualTo(roundUpToGranule(point.readerBytes())));
        // The first row group's reads fit in the headroom, so the scan reaches its consumer's first wait and never waits for memory
        assertThat(scan.blocked).describedAs("%s scan waited for memory before its first batch", description).isFalse();
        assertThat(scan.waits).describedAs("%s scan waits", description).doesNotContain(MEMORY);
        SecondQuery second = scan.second.orElseThrow();
        OverlapStep firstBatch = step(scan, "SCAN_AT_FIRST_BATCH");
        OverlapStep rowGroupEnd = step(scan, "SCAN_AT_ROW_GROUP_END");
        assertThat(firstBatch.scanBatches()).describedAs("%s batches TopN processed before the first wait", description).isOne();
        assertThat(firstBatch.poolFreeBytes()).describedAs("%s free bytes once TopN processed the first batch", description).isPositive();
        // The scan reads on to the end of the first row group, where its reader still holds what the first batch charged
        assertThat(rowGroupEnd.scanBatches()).describedAs("%s batches of the first row group", description).isGreaterThan(firstBatch.scanBatches());
        assertThat(rowGroupEnd.scanReaderBytes()).describedAs("%s reader memory at the end of the first row group", description).isEqualTo(firstBatch.scanReaderBytes());
        switch (overlap) {
            case SPEND -> verifySpend(description, scan, second, firstBatch, rowGroupEnd);
            case TAKEN_RESUME, TAKEN_CANCEL -> verifyTaken(description, overlap, scan, second, rowGroupEnd);
        }

        // The second query's answer is exact, from every chunk of its columns
        assertThat(second.rows.get()).describedAs("%s second query rows", description).isEqualTo(ROWS);
        long keys = (long) ROWS * (ROWS - 1) / 2;
        List<Long> sums = new ArrayList<>();
        sums.add(keys);
        for (int column = 0; column < SECOND_PAYLOAD_COLUMNS; column++) {
            sums.add(1000 * keys + (long) column * ROWS);
        }
        assertThat(LongStream.of(second.sums).boxed().toList()).describedAs("%s second query sums", description).isEqualTo(sums);

        // Every byte either query held is back in the pool
        MemoryPoint closed = point(points, "CLOSED");
        assertThat(closed.readerBytes()).describedAs("%s reader memory after close", description).isZero();
        assertThat(closed.queryBytes()).describedAs("%s query memory after close", description).isZero();
        assertThat(second.queryBytesAtEnd).describedAs("%s second query memory at the end", description).isZero();
        PeerUse peer = scan.peer.orElseThrow();
        assertThat(peer.spentAll()).describedAs("%s peer spent the free pool", description).isTrue();
        assertThat(peer.fullAfterSpend()).describedAs("%s pool full after the peer spent it", description).isTrue();
        assertThat(peer.poolReservedAtEnd()).describedAs("%s pool reserved at the end", description).isZero();
        switch (overlap.release) {
            case RESUME -> verifyEarlyTopN(description, scan);
            case CANCEL -> {
                assertThat(scan.cancelled).describedAs("%s cancelled", description).isTrue();
                assertThat(scan.rows).describedAs("%s rows", description).isEmpty();
            }
        }

        // Both drivers ended as V2DriverSplitRunner records it: the cancelled scan fails its task with the cancellation,
        // suppressing nothing, and every other driver finishes
        DriverEnd scanEnd = switch (overlap.release) {
            case RESUME -> DriverEnd.FINISHED;
            case CANCEL -> DriverEnd.CANCELLED;
        };
        assertThat(scan.driverEnd).describedAs("%s scan driver end", description).isEqualTo(scanEnd);
        assertThat(second.driverEnd).describedAs("%s second query driver end", description).isEqualTo(DriverEnd.FINISHED);
    }

    // The second query reads into the free bytes while the scan waits, and holds them while the scan reads on
    private static void verifySpend(String description, MemoryScan scan, SecondQuery second, OverlapStep firstBatch, OverlapStep rowGroupEnd)
    {
        OverlapStep holds = step(scan, "SECOND_HOLDS");
        OverlapStep finished = step(scan, "SECOND_FINISHED");
        assertThat(second.waits).describedAs("%s second query waits", description).doesNotContain(MEMORY);
        assertThat(holds.secondWaiting()).describedAs("%s second query waits once it summed its first row group", description).isEqualTo(OUTPUT.name());
        assertThat(holds.secondRows()).describedAs("%s rows the second query summed before it held", description).isEqualTo(ROW_GROUP_ROWS);
        assertThat(holds.secondQueryBytes()).describedAs("%s second query memory while it holds", description).isGreaterThanOrEqualTo(CONNECTOR_GRANULARITY);
        // Only the second query's reads changed the pool while the scan waited
        assertThat(holds.scanQueryBytes()).describedAs("%s scan memory while the second query read", description).isEqualTo(firstBatch.scanQueryBytes());
        assertThat(holds.poolFreeBytes()).describedAs("%s free bytes while the second query holds", description).isEqualTo(firstBatch.poolFreeBytes() - holds.secondQueryBytes());
        // It held memory through every batch of its first row group, within what the scan left free
        assertThat(second.points.stream().filter(point -> point.firstRow() < ROW_GROUP_ROWS).toList())
                .describedAs("%s second query points in its first row group", description)
                .isNotEmpty()
                .allSatisfy(point -> assertThat(point.queryBytes()).isPositive().isLessThanOrEqualTo(firstBatch.poolFreeBytes()));
        // And held it unchanged while the scan read on to the end of the first row group
        assertThat(rowGroupEnd.secondQueryBytes()).describedAs("%s second query memory as the scan read on", description).isEqualTo(holds.secondQueryBytes());
        assertThat(rowGroupEnd.secondRows()).describedAs("%s second query rows as the scan read on", description).isEqualTo(holds.secondRows());
        // It finishes while the scan still waits holding the first row group, and gives back all it held
        assertThat(finished.scanWaiting()).describedAs("%s scan waits as the second query finishes", description).isEqualTo(OUTPUT.name());
        assertThat(finished.scanReaderBytes()).describedAs("%s scan reader memory as the second query finishes", description).isEqualTo(rowGroupEnd.scanReaderBytes());
        assertThat(finished.secondQueryBytes()).describedAs("%s second query memory once it finished", description).isZero();
    }

    // The second query finds every free byte taken and waits for memory, until the scan moves past the first row group or closes
    private static void verifyTaken(String description, Overlap overlap, MemoryScan scan, SecondQuery second, OverlapStep rowGroupEnd)
    {
        OverlapStep taken = step(scan, "TAKEN");
        OverlapStep waits = step(scan, "SECOND_WAITS");
        assertThat(scan.takenBytes).describedAs("%s bytes taken", description).isPositive().isEqualTo(rowGroupEnd.poolFreeBytes());
        assertThat(taken.poolFreeBytes()).describedAs("%s free bytes once taken", description).isZero();
        assertThat(waits.secondWaiting()).describedAs("%s second query waits", description).isEqualTo(MEMORY.name());
        assertThat(waits.scanWaiting()).describedAs("%s scan waits while the second query waits", description).isEqualTo(OUTPUT.name());
        // It waits with what it reserved charged, so the pool is over committed by exactly that
        assertThat(waits.secondQueryBytes()).describedAs("%s second query memory while it waits", description).isPositive();
        assertThat(waits.poolFreeBytes()).describedAs("%s free bytes while the second query waits", description).isEqualTo(-waits.secondQueryBytes());
        assertThat(waits.scanQueryBytes()).describedAs("%s scan memory while the second query waits", description).isEqualTo(rowGroupEnd.scanQueryBytes());
        // The release that ends the wait comes once the scan moves past the first row group, or closes once cancelled
        String release = switch (overlap.release) {
            case RESUME -> "ParquetReader.advanceToNextRowGroup";
            case CANCEL -> "ParquetReader.close";
        };
        assertThat(scan.wake.get()).describedAs("%s what ended the second query's wait", description).isEqualTo(release);
        assertThat(scan.wakeScanBatches.get()).describedAs("%s batches TopN processed when the wait ended", description).isEqualTo(rowGroupEnd.scanBatches());
        assertThat(scan.wakeFreeBytes.get()).describedAs("%s free bytes when the wait ended", description).isPositive();
        assertThat(second.waits.stream().filter(MEMORY::equals).count()).describedAs("%s second query waits for memory", description).isOne();
    }

    private static OverlapStep step(MemoryScan scan, String name)
    {
        return scan.steps.stream()
                .filter(step -> step.step().equals(name))
                .collect(onlyElement());
    }

    private static MemoryPoint point(List<MemoryPoint> points, String name)
    {
        return points.stream()
                .filter(point -> point.point().equals(name))
                .collect(onlyElement());
    }

    private static long roundUpToGranule(long bytes)
    {
        return (bytes + CONNECTOR_GRANULARITY - 1) / CONNECTOR_GRANULARITY * CONNECTOR_GRANULARITY;
    }

    // What freed the memory: the innermost of the methods that tell the releases apart, by their class's simple name
    private static String freedBy(StackTraceElement[] frames)
    {
        for (StackTraceElement frame : frames) {
            String className = frame.getClassName();
            String method = className.substring(Math.max(className.lastIndexOf('.'), className.lastIndexOf('$')) + 1) + "." + frame.getMethodName();
            if (RELEASES.contains(method)) {
                return method;
            }
        }
        return "other";
    }

    private void verify(Case testCase, Arm arm, Outcome outcome, Outcome stock)
    {
        QualificationCase qualification = testCase.qualification(arm);
        assertThat(outcome.errorCode()).describedAs("%s failure\n%s", qualification, outcome.failure().orElse("")).isEmpty();
        EngineParity.assertTerminalStates(qualification, outcome);
        assertRoute(qualification, testCase, arm, outcome);
        answer(testCase).accept(outcome.result().orElseThrow().getMaterializedRows());
        // The same tasks and drivers in every pipeline as stock
        EngineParity.assertSameOutcome(qualification, stock, outcome);
    }

    private static void assertRoute(QualificationCase qualification, Case testCase, Arm arm, Outcome outcome)
    {
        List<TaskRoute> tasks = outcome.route().tasks();
        String route = EngineParity.describe(outcome.route());
        assertThat(tasks).describedAs("%s tasks\n%s", qualification, route).isNotEmpty();
        PipelineRoute scan = scanPipeline(outcome);
        TaskRoute scanTask = tasks.stream()
                .filter(task -> task.pipelines().contains(scan))
                .collect(onlyElement());
        assertThat(scan.operators())
                .extracting(OperatorStep::operatorType)
                .describedAs("%s scan pipeline\n%s", qualification, route)
                .containsExactlyElementsOf(scanChain(testCase, arm));
        if (arm == Arm.STOCK) {
            assertThat(tasks).describedAs("%s engines\n%s", qualification, route).allSatisfy(task -> assertThat(task.engine()).contains("stock"));
            assertThat(scan.driverStartedEvents()).describedAs("%s V2 drivers", qualification).isZero();
            return;
        }
        assertThat(scanTask.engine()).describedAs("%s scan engine\n%s", qualification, route).contains("v2");
        assertThat(scanTask.fallback()).describedAs("%s scan fallback\n%s", qualification, route).isEmpty();
        assertThat(scan.driverStartedEvents()).describedAs("%s V2 drivers\n%s", qualification, route).isEqualTo(scan.totalDrivers());
    }

    // The scan pipeline each arm runs
    private static List<String> scanChain(Case testCase, Arm arm)
    {
        return switch (arm) {
            case STOCK -> switch (testCase) {
                case FILTER_LIMIT -> ImmutableList.of("ScanFilterAndProjectOperator", "LimitOperator", "TaskOutputOperator");
                case TOPN_EARLY, TOPN_REPLACING, TOPN_SCATTERED -> ImmutableList.of("TableScanOperator", "TopNOperator", "LocalExchangeSinkOperator");
                case DENSE_AGGREGATE -> ImmutableList.of("ScanFilterAndProjectOperator", "AggregationOperator", "TaskOutputOperator");
                case DENSE_PROJECTION -> ImmutableList.of("ScanFilterAndProjectOperator", "TaskOutputOperator");
            };
            case V2, V2_BUFFER_1MB -> switch (testCase) {
                case FILTER_LIMIT -> ImmutableList.of("TableScanBatchSource", "FilterOperator", "LimitOperator", "TaskOutputSink");
                case TOPN_EARLY, TOPN_REPLACING, TOPN_SCATTERED -> ImmutableList.of("TableScanBatchSource", "TopNOperator", "LocalExchangeSink");
                case DENSE_AGGREGATE -> ImmutableList.of("TableScanBatchSource", "FilterOperator", "ProjectOperator", "GlobalAggregationOperator", "TaskOutputSink");
                case DENSE_PROJECTION -> ImmutableList.of("TableScanBatchSource", "FilterOperator", "ProjectOperator", "TaskOutputSink");
            };
        };
    }

    private static PipelineRoute scanPipeline(Outcome outcome)
    {
        return outcome.route().tasks().stream()
                .flatMap(task -> task.pipelines().stream())
                .filter(pipeline -> !pipeline.operators().isEmpty() && SCANS.contains(pipeline.operators().getFirst().operatorType()))
                .collect(onlyElement());
    }

    private static Consumer<List<MaterializedRow>> answer(Case testCase)
    {
        return switch (testCase) {
            case FILTER_LIMIT -> rows -> {
                assertThat(rows).hasSize(100);
                assertThat(rows.stream().map(row -> (long) row.getField(0)).distinct()).hasSize(100);
                rows.forEach(row -> {
                    assertRow(row);
                    assertThat((long) row.getField(0) % 400).isEqualTo(7);
                });
            };
            case TOPN_EARLY -> rows -> assertRows(rows, LongStream.range(0, 100).boxed().toList());
            case TOPN_REPLACING -> rows -> assertRows(rows, LongStream.range(0, 100).map(rank -> ROWS - 1 - rank).boxed().toList());
            case TOPN_SCATTERED -> rows -> assertRows(rows, LongStream.range(0, ROWS)
                    .filter(key -> scramble(key) < 100)
                    .boxed()
                    .sorted(Comparator.comparingLong(TestV2ParquetLateMaterialization::scramble))
                    .toList());
            case DENSE_AGGREGATE -> rows -> {
                // Sum of the even keys below 2^16
                long evenKeys = (long) (ROWS / 2 - 1) * (ROWS / 2);
                List<Object> expected = new ArrayList<>();
                expected.add((long) ROWS / 2);
                for (int column = 0; column < PAYLOAD_COLUMNS; column++) {
                    expected.add(1000 * evenKeys + (long) column * (ROWS / 2));
                }
                assertThat(rows).singleElement().satisfies(row -> assertThat(row.getFields()).containsExactlyElementsOf(expected));
            };
            case DENSE_PROJECTION -> rows -> {
                assertThat(rows.stream().map(row -> (long) row.getField(0)).sorted().toList())
                        .isEqualTo(LongStream.range(0, ROWS / 2).map(half -> half * 2).boxed().toList());
                rows.forEach(row -> {
                    long key = (long) row.getField(0);
                    assertThat(row.getField(1)).describedAs("total of row %s", key).isEqualTo(totalValue(key));
                });
            };
        };
    }

    private static void assertRows(List<MaterializedRow> rows, List<Long> keys)
    {
        assertThat(rows.stream().map(row -> (long) row.getField(0)).toList()).isEqualTo(keys);
        rows.forEach(TestV2ParquetLateMaterialization::assertRow);
    }

    private static void assertRow(MaterializedRow row)
    {
        long key = (long) row.getField(0);
        assertThat(row.getFieldCount()).isEqualTo(2 + PAYLOAD_COLUMNS);
        assertThat(row.getField(1)).isEqualTo(scramble(key));
        for (int column = 0; column < PAYLOAD_COLUMNS; column++) {
            assertThat(row.getField(2 + column)).describedAs("%s of row %s", payload(column), key).isEqualTo(payloadValue(key, column));
        }
    }

    /**
     * One early TopN over the file in a task of its own: the batch planner's scan over the connector's page source,
     * an operator that records the memory and the reads, the TopN operator and a sink that keeps the rows. The task's
     * pool is real, and so is the peer query's pressure on it. Without a second query, the peer takes every free byte
     * when the first batch of the second row group arrives.
     */
    private static final class MemoryScan
            implements AutoCloseable
    {
        // As in the early TopN case
        private static final int TOP_N_ROWS = 100;
        private static final int CHANNELS = 2 + PAYLOAD_COLUMNS;

        private final Release release;
        private final PageSourceProviderFactory pageSourceManager;
        private final ScheduledExecutorService executor = newSingleThreadScheduledExecutor(daemonThreadsNamed("test-v2-parquet-memory-%s"));
        private final FairScheduler scheduler = FairScheduler.newInstance(1);
        private final MemoryPool pool;
        private final QueryId queryId;
        private final DriverContext driver;
        private final AtomicReference<ConnectorPageSource> pageSource = new AtomicReference<>();
        private final AtomicReference<BlockedReason> waiting = new AtomicReference<>();
        private final AtomicLong pressureBytes = new AtomicLong();
        private final List<BlockedReason> waits = new CopyOnWriteArrayList<>();
        // In the order they were taken, by the driver and by the test while the driver waits or after it ends
        private final List<MemoryPoint> points = new CopyOnWriteArrayList<>();
        private final List<List<Long>> rows = new CopyOnWriteArrayList<>();
        private final List<String> failures = new ArrayList<>();
        // What ended the second query's wait
        private final AtomicReference<String> wake = new AtomicReference<>("-");
        private boolean blocked;
        private Optional<PeerUse> peer = Optional.empty();
        private boolean cancelled;
        // How a second query meets the scan, if one does
        private final Optional<Overlap> overlap;
        private final Optional<SecondQuery> second;
        // The credit the scan's consumer withholds once TopN has processed the first batch, and at the end of the first row group
        private final SettableFuture<Void> firstBatchCredit = SettableFuture.create();
        private final SettableFuture<Void> rowGroupEndCredit = SettableFuture.create();
        private volatile boolean atFirstBatch;
        private volatile boolean atRowGroupEnd;
        // In order, what each query holds and how far each has read at each step
        private final List<OverlapStep> steps = new CopyOnWriteArrayList<>();
        // The batches TopN had processed, and the pool's free bytes, when the second query's wait ended
        private final AtomicLong wakeScanBatches = new AtomicLong(-1);
        private final AtomicLong wakeFreeBytes = new AtomicLong(-1);
        private long takenBytes;
        private final AtomicReference<Throwable> thrown = new AtomicReference<>();
        private DriverEnd driverEnd = DriverEnd.UNRECORDED;

        private MemoryScan(Session session, Release release, Optional<Overlap> overlap, PageSourceProviderFactory pageSourceManager)
        {
            this.release = release;
            this.overlap = requireNonNull(overlap, "overlap is null");
            this.pageSourceManager = pageSourceManager;
            QueryContext query = new QueryContext(
                    new QueryId("test_query"),
                    MEMORY_POOL,
                    new MemoryPool(MEMORY_POOL),
                    0L,
                    new TestingGcMonitor(),
                    directExecutor(),
                    DriverYieldScanner.NOOP,
                    executor,
                    MEMORY_POOL,
                    new SpillSpaceTracker(MEMORY_POOL));
            TaskStateMachine state = new TaskStateMachine(new TaskId(new StageId(query.getQueryId(), 0), 0, 0), directExecutor());
            TaskContext task = query.addV2TaskContext(
                    state,
                    ImmutableMap.of(),
                    session,
                    () -> {},
                    true,
                    true,
                    FAIL_AT_BUDGET);
            V2TaskMemory exact = new V2TaskMemory(state.getTaskId(), query.getDynamicQueryBudget().orElseThrow(), 0L);
            state.addStateChangeListener(taskState -> {
                if (taskState.isDone()) {
                    exact.close();
                }
            });
            task.attachV2TaskMemory(exact);
            pool = task.getQueryContext().getMemoryPool();
            queryId = task.getTaskId().queryId();
            driver = task.addPipelineContext(0, true, true, false).addDriverContext();
            second = overlap.map(_ -> new SecondQuery(session, pool, scheduler, executor));
        }

        private void run(Split split, TableHandle table, List<ColumnHandle> columns, List<Type> types)
        {
            SettableFuture<DriverScheduler> owner = SettableFuture.create();
            ListenableFuture<Void> done = immediateVoidFuture();
            try {
                done = submit(owner, split, table, columns, types);

                // The scan or TopN waits for the memory the peer holds
                assertEventually(() -> {
                    assertThat(waiting.get()).isEqualTo(MEMORY);
                    assertThat(driver.isFullyBlocked()).isTrue();
                });
                points.add(snapshot("BLOCKED"));
                // No reservation of the peer's succeeds, and one it waits on stays pending
                boolean reservedWhileBlocked = pool.tryReserve(PEER, "probe", 1);
                if (reservedWhileBlocked) {
                    pool.free(PEER, "probe", 1);
                }
                ListenableFuture<Void> peerWaiting = pool.reserve(PEER, "waiting", 1);
                boolean waitedWhileBlocked = !peerWaiting.isDone();

                switch (release) {
                    case RESUME -> {
                        relievePressure();
                        done.get(60, SECONDS);
                    }
                    case CANCEL -> {
                        owner.get(10, SECONDS).cancel();
                        try {
                            done.get(60, SECONDS);
                        }
                        catch (ExecutionException e) {
                            cancelled = e.getCause() instanceof CancellationException;
                        }
                    }
                }
                points.add(snapshot("CLOSED"));
                boolean servedOnRelease = peerWaiting.isDone();

                // Everything the scan held is back in the pool, and the peer can spend every free byte, but no more
                long spendable = pool.getFreeBytes();
                boolean spentAll = pool.tryReserve(PEER, "spend", spendable);
                boolean fullAfterSpend = !pool.tryReserve(PEER, "probe", 1);
                if (!fullAfterSpend) {
                    pool.free(PEER, "probe", 1);
                }
                if (spentAll) {
                    pool.free(PEER, "spend", spendable);
                }
                pool.free(PEER, "waiting", 1);
                if (release == Release.CANCEL) {
                    relievePressure();
                }
                peer = Optional.of(new PeerUse(reservedWhileBlocked, waitedWhileBlocked, servedOnRelease, spentAll, fullAfterSpend, pool.getReservedBytes()));
            }
            catch (Exception | AssertionError e) {
                failures.add(getStackTraceAsString(e));
            }
            finally {
                if (!done.isDone() && owner.isDone()) {
                    getFutureValue(owner).cancel();
                }
            }
        }

        // The batch planner's scan, the observer, TopN and a sink that keeps the rows, on the scan's driver
        private ListenableFuture<Void> submit(SettableFuture<DriverScheduler> owner, Split split, TableHandle table, List<ColumnHandle> columns, List<Type> types)
        {
            EndpointFactory<Source> scan = TableScanBatchSource.createOperatorFactory(
                    0,
                    new PlanNodeId("scan"),
                    this::pageSourceProvider,
                    table,
                    Optional.empty(),
                    columns,
                    types,
                    DynamicFilter.EMPTY,
                    newSimpleAggregatedMemoryContext());
            List<OperatorFactory> operators = ImmutableList.of(
                    new OperatorFactory(1, new PlanNodeId("observe"), "observe", Observer::new),
                    TopNOperator.createOperatorFactory(
                            2,
                            new PlanNodeId("topN"),
                            types,
                            ImmutableList.of(0),
                            TOP_N_ROWS,
                            ORDERING.compilePageOrdering(ImmutableList.of(BIGINT), ImmutableList.of(0), ImmutableList.of(ASC_NULLS_LAST))));
            EndpointFactory<Sink> output = new EndpointFactory<>(3, new PlanNodeId("output"), "output", _ -> this::collect);
            return scheduler.submit(scheduler.createGroup("scan"), 0, context -> runDriver(driver, thrown, () -> {
                try (DriverScheduler control = new DriverScheduler(driver, context, reason -> {
                    waits.add(reason);
                    waiting.set(reason);
                    return () -> waiting.set(null);
                }, _ -> {})) {
                    owner.set(control);
                    Driver.run(driver, control, scan, operators, output, Optional.of(split), () -> {
                        scan.close();
                        output.close();
                    });
                }
            }));
        }

        // Early TopN with HEADROOM_FREE left from the start, beside a second query that meets it as the overlap says
        private void runBesideSecondQuery(
                Split split,
                TableHandle table,
                List<ColumnHandle> columns,
                List<Type> types,
                List<ColumnHandle> secondColumns,
                List<Type> secondTypes)
        {
            Overlap overlap = this.overlap.orElseThrow();
            SecondQuery second = this.second.orElseThrow();
            SettableFuture<DriverScheduler> owner = SettableFuture.create();
            ListenableFuture<Void> done = immediateVoidFuture();
            try {
                press(pool.getFreeBytes() - HEADROOM_FREE);
                done = submit(owner, split, table, columns, types);

                // The scan waits on its consumer once TopN has processed the first batch, unless it waits for memory before then
                ListenableFuture<Void> finished = done;
                assertEventually(() -> assertThat(waitsOnCredit(atFirstBatch) || waiting.get() == MEMORY || finished.isDone()).isTrue());
                if (!atFirstBatch) {
                    // The first row group's reads do not fit, so no second query meets the scan
                    blocked = true;
                    relievePressure();
                    firstBatchCredit.set(null);
                    rowGroupEndCredit.set(null);
                    done.get(60, SECONDS);
                }
                else {
                    step("SCAN_AT_FIRST_BATCH", second);
                    switch (overlap) {
                        case SPEND -> {
                            second.start(split, table, secondColumns, secondTypes, this::secondPageSourceProvider);
                            // The second query reads its first row group beside the waiting scan, then waits on its consumer holding it
                            assertEventually(() -> assertThat(second.waitsOnCredit() || second.waitsForMemory() || second.done.isDone()).isTrue());
                            step("SECOND_HOLDS", second);
                            firstBatchCredit.set(null);
                            // The scan reads on to the end of the first row group beside what the second query holds
                            assertEventually(() -> assertThat(waitsOnCredit(atRowGroupEnd) || waiting.get() == MEMORY || finished.isDone()).isTrue());
                            step("SCAN_AT_ROW_GROUP_END", second);
                            second.credit.set(null);
                            second.done.get(60, SECONDS);
                            step("SECOND_FINISHED", second);
                            rowGroupEndCredit.set(null);
                            done.get(60, SECONDS);
                        }
                        case TAKEN_RESUME, TAKEN_CANCEL -> {
                            firstBatchCredit.set(null);
                            assertEventually(() -> assertThat(waitsOnCredit(atRowGroupEnd) || waiting.get() == MEMORY || finished.isDone()).isTrue());
                            step("SCAN_AT_ROW_GROUP_END", second);
                            // Every byte the scan leaves free is taken, as by a peer that holds it until the end
                            takenBytes = pool.getFreeBytes();
                            boolean took = takenBytes > 0 && pool.tryReserve(PEER, "taken", takenBytes);
                            step("TAKEN", second);
                            // The second query does not wait on its consumer here, only for memory
                            second.credit.set(null);
                            second.start(split, table, secondColumns, secondTypes, this::secondPageSourceProvider);
                            assertEventually(() -> assertThat(second.waitsForMemory() || second.done.isDone()).isTrue());
                            // Records what ends the wait from the pool's callback, which must not reserve or free
                            second.onWake(() -> {
                                wakeScanBatches.set(processedBatches());
                                wakeFreeBytes.set(pool.getFreeBytes());
                                wake.set(freedBy(Thread.currentThread().getStackTrace()));
                            });
                            step("SECOND_WAITS", second);
                            switch (overlap.release) {
                                case RESUME -> {
                                    rowGroupEndCredit.set(null);
                                    done.get(60, SECONDS);
                                }
                                case CANCEL -> {
                                    owner.get(10, SECONDS).cancel();
                                    try {
                                        done.get(60, SECONDS);
                                    }
                                    catch (ExecutionException e) {
                                        cancelled = e.getCause() instanceof CancellationException;
                                    }
                                }
                            }
                            second.done.get(60, SECONDS);
                            if (took) {
                                pool.free(PEER, "taken", takenBytes);
                            }
                        }
                    }
                    relievePressure();
                }
                driverEnd = driverEnd(driver, done, thrown);
                points.add(snapshot("CLOSED"));
                second.finish();

                // Everything both queries held is back in the pool, and the peer can spend every free byte, but no more
                long spendable = pool.getFreeBytes();
                boolean spentAll = pool.tryReserve(PEER, "spend", spendable);
                boolean fullAfterSpend = !pool.tryReserve(PEER, "probe", 1);
                if (!fullAfterSpend) {
                    pool.free(PEER, "probe", 1);
                }
                if (spentAll) {
                    pool.free(PEER, "spend", spendable);
                }
                peer = Optional.of(new PeerUse(false, false, false, spentAll, fullAfterSpend, pool.getReservedBytes()));
            }
            catch (Exception | AssertionError e) {
                failures.add(getStackTraceAsString(e));
            }
            finally {
                // Let a driver that still waits on its consumer go on, and stop the scan if it has not ended
                firstBatchCredit.set(null);
                rowGroupEndCredit.set(null);
                second.credit.set(null);
                if (!done.isDone() && owner.isDone()) {
                    getFutureValue(owner).cancel();
                }
                second.stopIfRunning();
            }
        }

        private boolean waitsOnCredit(boolean atBarrier)
        {
            return atBarrier && waiting.get() == OUTPUT && driver.isFullyBlocked();
        }

        private long processedBatches()
        {
            return points.stream()
                    .filter(point -> point.point().equals("PROCESSED"))
                    .count();
        }

        private void step(String name, SecondQuery second)
        {
            ConnectorPageSource source = requireNonNull(pageSource.get(), "The scan opened no page source");
            @SuppressWarnings("deprecation")
            long scanReaderBytes = source.getMemoryUsage();
            Map<QueryId, Long> reservations = pool.getQueryMemoryReservations();
            steps.add(new OverlapStep(
                    name,
                    processedBatches(),
                    reservations.getOrDefault(queryId, 0L),
                    scanReaderBytes,
                    waitingName(waiting),
                    second.rows.get(),
                    reservations.getOrDefault(SECOND_QUERY, 0L),
                    waitingName(second.waiting),
                    pool.getFreeBytes()));
        }

        private static String waitingName(AtomicReference<BlockedReason> waiting)
        {
            return Optional.ofNullable(waiting.get())
                    .map(Enum::name)
                    .orElse("-");
        }

        // The peer takes the bytes from the pool, and holds them until the release
        private void press(long bytes)
        {
            pressureBytes.set(bytes);
            ListenableFuture<Void> _ = pool.reserve(PEER, "pressure", bytes);
        }

        // The peer frees what it took
        private void relievePressure()
        {
            pool.free(PEER, "pressure", pressureBytes.get());
        }

        private PageSourceProvider pageSourceProvider(CatalogHandle catalog, AggregatedMemoryContext sharedMemory)
        {
            return openingProvider(catalog, sharedMemory, pageSource);
        }

        private PageSourceProvider secondPageSourceProvider(CatalogHandle catalog, AggregatedMemoryContext sharedMemory)
        {
            SecondQuery second = this.second.orElseThrow();
            return openingProvider(catalog, sharedMemory, second.pageSource);
        }

        // Opens one page source for a query, and keeps it to read the reader's own memory and bytes read
        private PageSourceProvider openingProvider(CatalogHandle catalog, AggregatedMemoryContext sharedMemory, AtomicReference<ConnectorPageSource> opened)
        {
            PageSourceProvider provider = pageSourceManager.createPageSourceProvider(catalog, sharedMemory);
            return new PageSourceProvider()
            {
                @Override
                public ConnectorPageSource createPageSource(
                        Session session,
                        Split split,
                        TableHandle table,
                        Optional<ConnectorTableCredentials> tableCredentials,
                        List<ColumnHandle> columns,
                        DynamicFilter dynamicFilter,
                        MemoryContext memoryContext)
                {
                    // The connector's own page source, which reports the reader's memory before the connector rounds it. Only
                    // the connector's charges are passed on, so its own waits for memory return at once, and the scan and
                    // TopN wait between reads.
                    MemoryContext charges = bytes -> memoryContext.setBytes(bytes);
                    ConnectorPageSource created = provider.createPageSource(session, split, table, tableCredentials, columns, dynamicFilter, charges);
                    checkState(opened.compareAndSet(null, created), "The query opened a second page source");
                    return created;
                }

                @Override
                public void retain()
                {
                    provider.retain();
                }

                @Override
                public void release()
                {
                    provider.release();
                }
            };
        }

        private boolean collect(Batch input)
        {
            List<Block> blocks = IntStream.range(0, CHANNELS).mapToObj(input::block).toList();
            for (int position = 0; position < input.positionCount(); position++) {
                int row = position;
                rows.add(blocks.stream().map(block -> BIGINT.getLong(block, row)).toList());
            }
            return true;
        }

        private MemoryPoint snapshot(String point)
        {
            ConnectorPageSource source = requireNonNull(pageSource.get(), "The scan opened no page source");
            // The reader's memory before the connector rounds it, which only the page source's own report shows
            @SuppressWarnings("deprecation")
            long readerBytes = source.getMemoryUsage();
            return new MemoryPoint(
                    point,
                    readerBytes,
                    pool.getTaggedMemoryAllocations(queryId).getOrDefault(CONNECTOR_TAG, 0L),
                    pool.getQueryMemoryReservations().getOrDefault(queryId, 0L),
                    pool.getFreeBytes(),
                    source.getCompletedBytes(),
                    waits.stream().filter(MEMORY::equals).count(),
                    driver.getV2Accounting().operators().stream()
                            .filter(operator -> !operator.memoryBlockedFuture().isDone())
                            .map(V2OperatorStats::operatorType)
                            .collect(joining(",")));
        }

        @Override
        public void close()
        {
            scheduler.close();
            executor.shutdownNow();
        }

        // Records the memory as each batch arrives and once TopN has processed it, and presses at the second row group.
        // Beside a second query, it waits on the consumer's credit as a slow consumer makes it, after TopN's first batch
        // and at the end of the first row group, with what the first row group charged held.
        private final class Observer
                implements Operator
        {
            private final ExecutionContext context;
            private int batch;
            private long nextRow;

            private Observer(ExecutionContext context)
            {
                this.context = requireNonNull(context, "context is null");
            }

            @Override
            public boolean process(Batch input, OperatorOutput output)
            {
                long firstRow = nextRow;
                nextRow += input.positionCount();
                points.add(snapshot("FETCHED"));
                if (overlap.isEmpty() && firstRow == ROW_GROUP_ROWS) {
                    // TopN then waits before it reads the second row group's keys
                    press(pool.getFreeBytes());
                }
                // A final delivery, as from the scan, so the reader may still narrow to the rows TopN keeps
                boolean more = output.emitFinal(input);
                points.add(snapshot("PROCESSED"));
                if (overlap.isPresent() && batch == 0 && !waits.contains(MEMORY)) {
                    atFirstBatch = true;
                    context.await(firstBatchCredit, OUTPUT);
                }
                if (overlap.isPresent() && nextRow == ROW_GROUP_ROWS) {
                    // The scan has not moved past the first row group
                    atRowGroupEnd = true;
                    context.await(rowGroupEndCredit, OUTPUT);
                }
                batch++;
                return more;
            }
        }
    }

    /**
     * A query apart from the scan's, with a task of its own on the scan's pool and the same limits, whose driver the scan's
     * scheduler runs. The batch planner's scan reads the key and the first payload columns of every row of the file, and a
     * sink sums them. Once it has summed the first row group it waits on its consumer's credit, holding what it read. The
     * coordinator neither plans nor dispatches it.
     */
    private static final class SecondQuery
    {
        private final MemoryPool pool;
        private final FairScheduler scheduler;
        private final TaskContext task;
        private final DriverContext driver;
        private final SettableFuture<DriverScheduler> owner = SettableFuture.create();
        private final SettableFuture<Void> credit = SettableFuture.create();
        private final AtomicReference<ConnectorPageSource> pageSource = new AtomicReference<>();
        private final AtomicReference<BlockedReason> waiting = new AtomicReference<>();
        private final List<BlockedReason> waits = new CopyOnWriteArrayList<>();
        private final List<SecondPoint> points = new CopyOnWriteArrayList<>();
        private final AtomicLong rows = new AtomicLong();
        // The sums of the key and of each payload column, which the driver adds to and the test reads once it is done
        private final long[] sums = new long[1 + SECOND_PAYLOAD_COLUMNS];
        private volatile boolean held;
        private ListenableFuture<Void> done = SettableFuture.create();
        private final AtomicReference<Throwable> thrown = new AtomicReference<>();
        private DriverEnd driverEnd = DriverEnd.UNRECORDED;
        private long queryBytesAtEnd = -1;

        private SecondQuery(
                Session session,
                MemoryPool pool,
                FairScheduler scheduler,
                ScheduledExecutorService executor)
        {
            this.pool = requireNonNull(pool, "pool is null");
            this.scheduler = requireNonNull(scheduler, "scheduler is null");
            // As the scan's task has, with no memory guaranteed beyond what the pool has free
            QueryContext query = new QueryContext(
                    SECOND_QUERY,
                    MEMORY_POOL,
                    pool,
                    0L,
                    new TestingGcMonitor(),
                    directExecutor(),
                    DriverYieldScanner.NOOP,
                    executor,
                    MEMORY_POOL,
                    new SpillSpaceTracker(MEMORY_POOL));
            TaskStateMachine state = new TaskStateMachine(new TaskId(new StageId(query.getQueryId(), 0), 0, 0), directExecutor());
            task = query.addV2TaskContext(
                    state,
                    ImmutableMap.of(),
                    session,
                    () -> {},
                    true,
                    true,
                    FAIL_AT_BUDGET);
            V2TaskMemory exact = new V2TaskMemory(state.getTaskId(), query.getDynamicQueryBudget().orElseThrow(), 0L);
            state.addStateChangeListener(taskState -> {
                if (taskState.isDone()) {
                    exact.close();
                }
            });
            task.attachV2TaskMemory(exact);
            driver = task.addPipelineContext(0, true, true, false).addDriverContext();
        }

        private void start(Split split, TableHandle table, List<ColumnHandle> columns, List<Type> types, PageSourceProviderFactory pageSources)
        {
            EndpointFactory<Source> scan = TableScanBatchSource.createOperatorFactory(
                    0,
                    new PlanNodeId("second-scan"),
                    pageSources,
                    table,
                    Optional.empty(),
                    columns,
                    types,
                    DynamicFilter.EMPTY,
                    newSimpleAggregatedMemoryContext());
            List<OperatorFactory> operators = ImmutableList.of(new OperatorFactory(1, new PlanNodeId("second-hold"), "hold", Hold::new));
            EndpointFactory<Sink> output = new EndpointFactory<>(2, new PlanNodeId("second-output"), "output", _ -> this::sum);
            done = scheduler.submit(scheduler.createGroup("second"), 0, context -> runDriver(driver, thrown, () -> {
                try (DriverScheduler control = new DriverScheduler(driver, context, reason -> {
                    waits.add(reason);
                    waiting.set(reason);
                    return () -> waiting.set(null);
                }, _ -> {})) {
                    owner.set(control);
                    Driver.run(driver, control, scan, operators, output, Optional.of(split), () -> {
                        scan.close();
                        output.close();
                    });
                }
            }));
        }

        private boolean waitsOnCredit()
        {
            return held && waiting.get() == OUTPUT && driver.isFullyBlocked();
        }

        private boolean waitsForMemory()
        {
            return waiting.get() == MEMORY && driver.isFullyBlocked();
        }

        // Runs the callback from the pool's callback once the wait for memory ends
        private void onWake(Runnable callback)
        {
            driver.getV2Accounting().operators().stream()
                    .map(V2OperatorStats::memoryBlockedFuture)
                    .filter(future -> !future.isDone())
                    .findFirst()
                    .orElseThrow(() -> new IllegalStateException("The second query waits on no operator's memory"))
                    .addListener(callback, directExecutor());
        }

        // Once the driver is done, how it ended and what its task still holds
        private void finish()
        {
            driverEnd = driverEnd(driver, done, thrown);
            queryBytesAtEnd = task.getMemoryReservation().toBytes();
        }

        private void stopIfRunning()
        {
            if (!done.isDone() && owner.isDone()) {
                getFutureValue(owner).cancel();
            }
        }

        private boolean sum(Batch input)
        {
            for (int channel = 0; channel < sums.length; channel++) {
                Block block = input.block(channel);
                for (int position = 0; position < input.positionCount(); position++) {
                    sums[channel] += BIGINT.getLong(block, position);
                }
            }
            rows.addAndGet(input.positionCount());
            return true;
        }

        private SecondPoint snapshot(String point, long firstRow)
        {
            return new SecondPoint(point, firstRow, pool.getQueryMemoryReservations().getOrDefault(SECOND_QUERY, 0L));
        }

        // Records the memory as each batch arrives and once it is summed, and waits on the consumer's credit once the
        // first row group is summed
        private final class Hold
                implements Operator
        {
            private final ExecutionContext context;
            private long nextRow;

            private Hold(ExecutionContext context)
            {
                this.context = requireNonNull(context, "context is null");
            }

            @Override
            public boolean process(Batch input, OperatorOutput output)
            {
                long firstRow = nextRow;
                nextRow += input.positionCount();
                points.add(snapshot("FETCHED", firstRow));
                boolean more = output.emitFinal(input);
                points.add(snapshot("SUMMED", firstRow));
                if (nextRow == ROW_GROUP_ROWS) {
                    held = true;
                    context.await(credit, OUTPUT);
                }
                return more;
            }
        }
    }

    // Runs a driver as V2DriverSplitRunner does: once the scheduler scope closes, its context records that it finished, or
    // that it failed and why, and the failure goes on to the scheduler
    private static void runDriver(DriverContext driver, AtomicReference<Throwable> thrown, Runnable scope)
    {
        try {
            scope.run();
            driver.finished();
        }
        catch (Throwable failure) {
            thrown.set(failure);
            driver.failed(failure);
            throwIfUnchecked(failure);
            throw new RuntimeException(failure);
        }
    }

    // How the driver ended, once its scheduler's future is done
    private static DriverEnd driverEnd(DriverContext driver, ListenableFuture<?> done, AtomicReference<Throwable> thrown)
    {
        String future = "PENDING";
        if (done.isDone()) {
            try {
                getDone(done);
                future = "SUCCESS";
            }
            catch (ExecutionException e) {
                future = e.getCause().getClass().getSimpleName();
            }
            catch (CancellationException e) {
                future = "CANCELLED";
            }
        }
        Throwable failure = thrown.get();
        return new DriverEnd(
                future,
                failure == null ? "-" : failure.getClass().getSimpleName(),
                failure == null ? 0 : failure.getSuppressed().length,
                driver.getPipelineContext().getPipelineStats().getCompletedDrivers(),
                driver.getDriverStats().getEndTime() != null,
                driver.getPipelineContext().getTaskContext().getState().name(),
                driver.isTerminatingOrDone());
    }

    private static String sums()
    {
        return IntStream.range(0, PAYLOAD_COLUMNS)
                .mapToObj(column -> "sum(%s)".formatted(payload(column)))
                .collect(joining(", "));
    }

    private static String total()
    {
        return IntStream.range(0, PAYLOAD_COLUMNS)
                .mapToObj(TestV2ParquetLateMaterialization::payload)
                .collect(joining(" + "));
    }

    private static String createTable()
    {
        StringBuilder columns = new StringBuilder("k, k * %s %% %s AS s".formatted(SCRAMBLE, ROWS));
        for (int column = 0; column < PAYLOAD_COLUMNS; column++) {
            columns.append(", k * 1000 + %s AS %s".formatted(column, payload(column)));
        }
        // Sorted on k in a single bucket, so the file holds the keys in order however the rows arrive
        return """
               CREATE TABLE wide WITH (format = 'PARQUET', bucketed_by = ARRAY['k'], bucket_count = 1, sorted_by = ARRAY['k']) AS
               SELECT %s
               FROM (SELECT high * 256 + low AS k FROM UNNEST(sequence(0, 255)) high_keys(high) CROSS JOIN UNNEST(sequence(0, 255)) low_keys(low))
               """.formatted(columns);
    }

    private static long scramble(long key)
    {
        return key * SCRAMBLE % ROWS;
    }

    private static String payload(int column)
    {
        return "p%03d".formatted(column);
    }

    private static long payloadValue(long key, int column)
    {
        return key * 1000 + column;
    }

    private static long totalValue(long key)
    {
        return PAYLOAD_COLUMNS * payloadValue(key, 0) + (long) PAYLOAD_COLUMNS * (PAYLOAD_COLUMNS - 1) / 2;
    }
}
