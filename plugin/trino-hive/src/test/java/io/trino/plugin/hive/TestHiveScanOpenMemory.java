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
package io.trino.plugin.hive;

import com.google.common.util.concurrent.ListenableFuture;
import io.airlift.slice.Slice;
import io.airlift.units.DataSize;
import io.trino.execution.SplitRunner.BlockedReason;
import io.trino.execution.TaskId;
import io.trino.execution.TaskStateMachine;
import io.trino.execution.executor.scheduler.FairScheduler;
import io.trino.execution.executor.scheduler.SchedulerContext;
import io.trino.execution.v2.ExecutionContext;
import io.trino.execution.v2.TableScanBatchSource;
import io.trino.execution.v2.V2OperatorStats;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystemFactory;
import io.trino.filesystem.TrinoInput;
import io.trino.filesystem.TrinoInputFile;
import io.trino.filesystem.local.LocalFileSystem;
import io.trino.filesystem.local.LocalFileSystemFactory;
import io.trino.filesystem.local.LocalInputFile;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.metadata.Split;
import io.trino.metadata.TableHandle;
import io.trino.operator.OperatorContext;
import io.trino.operator.TableScanOperator;
import io.trino.operator.TaskContext;
import io.trino.orc.MemoryOrcDataSource;
import io.trino.orc.OrcCorruptionException;
import io.trino.orc.OrcDataSourceId;
import io.trino.orc.OrcPredicate;
import io.trino.orc.OrcReader;
import io.trino.orc.OrcReaderOptions;
import io.trino.orc.OrcRecordReader;
import io.trino.orc.OrcWriterOptions;
import io.trino.orc.metadata.CompressionKind;
import io.trino.orc.metadata.OrcColumnId;
import io.trino.parquet.reader.ParquetReader;
import io.trino.parquet.writer.ParquetSchemaConverter;
import io.trino.parquet.writer.ParquetWriter;
import io.trino.parquet.writer.ParquetWriterOptions;
import io.trino.plugin.base.metrics.FileFormatDataSourceStats;
import io.trino.plugin.base.metrics.LongCount;
import io.trino.plugin.hive.StagedHiveScan.Route;
import io.trino.plugin.hive.orc.OrcPageSource;
import io.trino.plugin.hive.orc.OrcPageSourceFactory;
import io.trino.plugin.hive.orc.OrcReaderConfig;
import io.trino.plugin.hive.parquet.MemoryParquetDataSource;
import io.trino.plugin.hive.parquet.ParquetPageSource;
import io.trino.plugin.hive.parquet.ParquetPageSourceFactory;
import io.trino.plugin.hive.parquet.ParquetReaderConfig;
import io.trino.spi.Page;
import io.trino.spi.SplitWeight;
import io.trino.spi.TrinoException;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.EmptyPageSource;
import io.trino.spi.connector.MemoryContext;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.metrics.Metrics;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.TupleDomain;
import io.trino.split.PageSourceProviderFactory;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.testing.TestingTaskContext;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.concurrent.ExecutionException;

import static com.google.common.util.concurrent.Futures.getDone;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.slice.Slices.wrappedBuffer;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.execution.SplitRunner.BlockedReason.MEMORY;
import static io.trino.execution.TaskState.FAILED;
import static io.trino.execution.TaskState.FAILING;
import static io.trino.execution.TaskState.FINISHED;
import static io.trino.memory.context.AggregatedMemoryContext.newAggregatedMemoryContext;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.metastore.HiveType.HIVE_BOOLEAN;
import static io.trino.metastore.HiveType.HIVE_LONG;
import static io.trino.plugin.base.util.Closables.closeAllSuppress;
import static io.trino.plugin.hive.HiveColumnHandle.ColumnType.REGULAR;
import static io.trino.plugin.hive.HiveColumnHandle.createBaseColumn;
import static io.trino.plugin.hive.HiveErrorCode.HIVE_BAD_DATA;
import static io.trino.plugin.hive.HiveStorageFormat.ORC;
import static io.trino.plugin.hive.HiveStorageFormat.PARQUET;
import static io.trino.plugin.hive.HiveTestUtils.SESSION;
import static io.trino.plugin.hive.StagedHiveScan.assertPoolEmpty;
import static io.trino.plugin.hive.StagedHiveScan.blockStock;
import static io.trino.plugin.hive.StagedHiveScan.createScanTask;
import static io.trino.plugin.hive.StagedHiveScan.inCall;
import static io.trino.plugin.hive.StagedHiveScan.read;
import static io.trino.plugin.hive.StagedHiveScan.scanSession;
import static io.trino.plugin.hive.StagedHiveScan.sha256;
import static io.trino.plugin.hive.acid.AcidTransaction.NO_ACID_TRANSACTION;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.testing.TestingHandles.TEST_CATALOG_HANDLE;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static org.apache.parquet.format.CompressionCodec.UNCOMPRESSED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowableOfType;
import static org.joda.time.DateTimeZone.UTC;

final class TestHiveScanOpenMemory
{
    private enum Selection
    {
        PRUNED,
        MATCH,
    }

    private static final long MIB = 1L << 20;
    private static final TaskId BACKGROUND = TaskId.valueOf("background.0.0.0");
    private static final TaskId SCAN = TaskId.valueOf("scan.0.0.0");
    private static final PlanNodeId ID = new PlanNodeId("scan");
    private static final HiveColumnHandle COLUMN = createBaseColumn("x", 0, HIVE_LONG, BIGINT, REGULAR, Optional.empty());

    @Test
    @Timeout(60)
    void testPrunedSplit(@TempDir Path directory)
            throws Exception
    {
        compareSmallSplits(directory, MIB / 2, Selection.PRUNED, Selection.MATCH);
    }

    @Test
    @Timeout(60)
    void testPrunedSplitWithFullPool(@TempDir Path directory)
            throws Exception
    {
        compareSmallSplits(directory, 0, Selection.PRUNED);
    }

    private static void compareSmallSplits(Path directory, long headroom, Selection... selections)
            throws Exception
    {
        var page = new Page(new LongArrayBlock(1, Optional.empty(), new long[] {0}));
        for (HiveStorageFormat format : List.of(ORC, PARQUET)) {
            Location file = Location.of("local:///small." + format.name());
            Path path = directory.resolve(file.path());
            if (format == ORC) {
                writeOrc(path, page);
            }
            else {
                var schema = new ParquetSchemaConverter(List.of(BIGINT), List.of("x"), false, false);
                var writer = new ParquetWriter(
                        Files.newOutputStream(path),
                        schema.getMessageType(),
                        schema.getPrimitiveTypes(),
                        ParquetWriterOptions.builder().build(),
                        UNCOMPRESSED,
                        "test-version",
                        Optional.empty(),
                        Optional.empty());
                try (writer) {
                    writer.write(page);
                }
                var groups = writer.getFileMetaData().getRow_groups();
                assertThat(groups).hasSize(1);
                assertThat(groups.getFirst().getNum_rows()).isOne();
                var stats = groups.getFirst().getColumns().getFirst().getMeta_data().getStatistics();
                assertThat(stats.getMin_value()).isEqualTo(new byte[Long.BYTES]);
                assertThat(stats.getMax_value()).isEqualTo(new byte[Long.BYTES]);
            }
            String digest = digest(path);
            for (Selection selection : selections) {
                compare(directory, format, file, selection, digest, headroom);
            }
        }
    }

    @Test
    void testTerminalCloseFailure(@TempDir Path directory)
            throws Exception
    {
        // Isolate Hive's internal advance from a caller that stops after receiving the page.
        Path path = directory.resolve("close.orc");
        writeOrc(path, new Page(new LongArrayBlock(1, Optional.empty(), new long[] {0})));
        for (boolean discard : List.of(true, false)) {
            var failure = new IOException("injected ORC close failure");
            var data = new MemoryOrcDataSource(new OrcDataSourceId("close.orc"), wrappedBuffer(Files.readAllBytes(path)))
            {
                private int closes;

                @Override
                public void close()
                        throws IOException
                {
                    closes++;
                    assertThat(inCall(OrcPageSource.class, "finishIfLastPageDiscarded")).isEqualTo(discard);
                    throw failure;
                }
            };
            var reader = OrcReader.createOrcReader(data, new OrcReaderOptions()).orElseThrow();
            var memory = newSimpleAggregatedMemoryContext();
            try {
                var records = reader.createRecordReader(
                        reader.getRootColumn().getNestedColumns(),
                        List.of(BIGINT),
                        false,
                        OrcPredicate.TRUE,
                        UTC,
                        memory,
                        1,
                        RuntimeException::new);
                var orc = new OrcPageSource(records, data, Optional.empty(), Optional.empty(), memory, new FileFormatDataSourceStats(), reader.getCompressionKind());
                try (var source = TransformConnectorPageSource.create(orc, page -> discard ? null : page)) {
                    if (discard) {
                        assertThatThrownBy(source::getNextSourcePage).isInstanceOf(UncheckedIOException.class).cause().isSameAs(failure);
                    }
                    else {
                        assertThat(source.getNextSourcePage()).isNotNull();
                        assertThat(source.isFinished()).isFalse();
                        assertThatThrownBy(source::close).isInstanceOf(UncheckedIOException.class).cause().isSameAs(failure);
                    }
                    assertThat(source.getCompletedPositions()).hasValue(1);
                    assertThat(source.isFinished()).isTrue();
                }
                assertThat(data.closes).isOne();
            }
            finally {
                memory.close();
            }
            assertThat(memory.getBytes()).isZero();
        }
    }

    private static void writeOrc(Path path, Page page)
            throws IOException
    {
        var writer = StagedHiveScan.writeOrc(path, List.of("x"), List.of(BIGINT), CompressionKind.NONE, new OrcWriterOptions(), output -> output.write(page));
        assertThat(writer.getFileRowCount()).isEqualTo(page.getPositionCount());
        assertThat(writer.getStripeOffsets()).hasSize(1);
        var stats = writer.getFileStats().orElseThrow().get(new OrcColumnId(1)).getIntegerStatistics();
        assertThat(stats.getMin()).isZero();
        assertThat(stats.getMax()).isEqualTo(page.getPositionCount() - 1L);
    }

    private static String digest(Path path)
            throws Exception
    {
        assertThat(Files.size(path)).isBetween(1L, MIB / 2);
        return sha256(path);
    }

    private static Split split(Path path, HiveStorageFormat format, Location file)
            throws IOException
    {
        long size = Files.size(path);
        return new Split(TEST_CATALOG_HANDLE, new HiveSplit(
                "",
                file.toString(),
                0,
                size,
                size,
                Files.getLastModifiedTime(path).toMillis(),
                new Schema(format.getSerde(), false, Map.of()),
                List.of(),
                OptionalInt.empty(),
                OptionalInt.empty(),
                false,
                Map.of(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                SplitWeight.standard()));
    }

    private static TableHandle table(long value)
    {
        var predicate = TupleDomain.withColumnDomains(Map.of(COLUMN, Domain.singleValue(BIGINT, value)));
        return new TableHandle(TEST_CATALOG_HANDLE, new HiveTableHandle(
                "test",
                "small",
                List.of(),
                List.of(COLUMN),
                predicate,
                TupleDomain.all(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                NO_ACID_TRANSACTION), new HiveTransactionHandle(false));
    }

    private static void compare(Path directory, HiveStorageFormat format, Location file, Selection selection, String digest, long headroom)
            throws Exception
    {
        Path path = directory.resolve(file.path());
        Split split = split(path, format, file);
        long value = switch (selection) {
            case PRUNED -> 1;
            case MATCH -> 0;
        };
        TableHandle handle = table(value);
        var config = new HiveConfig();
        var observed = new ObservedFileSystem(directory, Optional.empty());
        TrinoFileSystemFactory files = _ -> observed;
        var stats = new FileFormatDataSourceStats();
        HivePageSourceFactory factory = format == ORC
                ? new OrcPageSourceFactory(new OrcReaderConfig(), files, stats, config)
                : new ParquetPageSourceFactory(files, stats, Optional.empty(), new ParquetReaderConfig(), config);
        var hive = new HivePageSourceProvider(TESTING_TYPE_MANAGER, config, Set.of(factory));

        for (Route route : Route.values()) {
            try (var executor = newSingleThreadScheduledExecutor(); var scheduler = FairScheduler.newInstance(1)) {
                var state = new TaskStateMachine(SCAN, directExecutor());
                var task = createScanTask(SCAN, state, executor, route, DataSize.of(32, MEGABYTE), DataSize.of(32, MEGABYTE));
                assertThat(digest(path)).isEqualTo(digest);
                new Scan(task, scheduler, route, format, selection, headroom).run(hive, handle, split, observed);
                assertThat(state.getFailureCauses()).isEmpty();
                state.finished();
                assertThat(state.getState()).isEqualTo(FINISHED);
                assertThat(digest(path)).isEqualTo(digest);
            }
        }
        assertThat(observed.reads).isEqualTo(Route.values().length);
        assertThat(observed.closes).isEqualTo(Route.values().length);
    }

    @Test
    @Timeout(60)
    void testPrunedFailures(@TempDir Path directory)
            throws Exception
    {
        Location file = Location.of("local:///small.ORC");
        Path path = directory.resolve(file.path());
        writeOrc(path, new Page(new LongArrayBlock(1, Optional.empty(), new long[] {0})));
        String digest = digest(path);
        Split split = split(path, ORC, file);
        TableHandle handle = table(1);

        // Keep the input open until reader close. A cached ORC file closes it before selection.
        var config = new HiveConfig();
        var options = new OrcReaderConfig().setTinyStripeThreshold(DataSize.ofBytes(0));
        var session = HiveTestUtils.getHiveSession(config, options);
        var failure = new IOException("pruned input close");
        var files = new ObservedFileSystem(directory, Optional.of(failure));
        var factory = new OrcPageSourceFactory(options, _ -> files, new FileFormatDataSourceStats(), config);
        var hive = new HivePageSourceProvider(TESTING_TYPE_MANAGER, config, Set.of(factory));
        PageSourceProviderFactory provider = (_, _) -> (_, input, table, credentials, columns, filter, memory) ->
                hive.createPageSource(table.transaction(), session, input.getConnectorSplit(), table.connectorHandle(), credentials, columns, filter, memory);
        try (var executor = newSingleThreadScheduledExecutor(); var scheduler = FairScheduler.newInstance(1)) {
            var state = new TaskStateMachine(SCAN, directExecutor());
            var task = TestingTaskContext.builder(directExecutor(), executor, scanSession(SCAN))
                    .setQueryId(SCAN.queryId())
                    .setTaskStateMachine(state)
                    .build();
            var scan = new Scan(task, scheduler, Route.STOCK, ORC, Selection.PRUNED, MIB / 2);
            var result = scheduler.submit(scan.group, 0, context -> scan.runStock(context, provider, handle, split));
            var thrown = catchThrowableOfType(ExecutionException.class, result::get);
            assertThat(thrown).cause().isInstanceOf(UncheckedIOException.class).cause().isSameAs(failure);
            assertThat(state.getFailureCauses()).containsExactly(thrown.getCause());
            assertThat(state.getState()).isEqualTo(FAILING);
            assertThat(files.reads).isOne();
            assertThat(files.closes).isOne();
            assertThat(scan.output).isEmpty();
            assertThat(scheduler.getTasks(scan.group)).isEmpty();
            assertThat(scan.driver.getMemoryUsage()).isZero();
            assertPoolEmpty(scan.pool);
            state.terminationComplete();
            assertThat(state.getState()).isEqualTo(FAILED);
        }

        // The very same pruned x = 1 split must still validate the stream type.
        var invalid = createBaseColumn("x", 0, HIVE_BOOLEAN, BOOLEAN, REGULAR, Optional.empty());
        var input = (HiveSplit) split.getConnectorSplit();
        var local = new OrcPageSourceFactory(options, new LocalFileSystemFactory(directory), new FileFormatDataSourceStats(), config);
        var rejected = catchThrowableOfType(TrinoException.class, () -> local.createPageSource(
                session,
                file,
                0,
                input.getLength(),
                input.getEstimatedFileSize(),
                input.getFileModifiedTime(),
                input.getSchema(),
                List.of(invalid),
                TupleDomain.withColumnDomains(Map.of(COLUMN, Domain.singleValue(BIGINT, 1L))),
                Optional.empty(),
                OptionalInt.empty(),
                false,
                NO_ACID_TRANSACTION,
                _ -> {}));
        assertThat(rejected.getErrorCode()).isEqualTo(HIVE_BAD_DATA.toErrorCode());
        assertThat(rejected).cause().isInstanceOf(OrcCorruptionException.class).hasMessageContaining("Cannot read SQL type 'boolean'");
        assertThat(digest(path)).isEqualTo(digest);
    }

    @Test
    void testPrunedCleanupSuppression()
    {
        var primary = new UncheckedIOException(new IOException("close"));
        var cleanup = new IllegalStateException("release");
        var source = new EmptyPageSource()
        {
            private int closes;

            @Override
            public void close()
            {
                closes++;
                throw primary;
            }
        };
        var callbacks = new ArrayList<Long>();
        var memory = newAggregatedMemoryContext(bytes -> {
            callbacks.add(bytes);
            if (bytes == 0) {
                throw cleanup;
            }
        });
        memory.newLocalMemoryContext("file").setBytes(1);
        assertThatThrownBy(() -> PrunedPageSource.finish(source, memory)).isSameAs(primary);
        assertThat(primary.getSuppressed()).containsExactly(cleanup);
        assertThat(callbacks).containsExactly(MIB, 0L);
        assertThat(source.closes).isOne();
    }

    private static final class ObservedFileSystem
            extends LocalFileSystem
    {
        private final Path directory;
        private final Optional<IOException> failure;
        private long retained;
        private int reads;
        private int closes;

        private ObservedFileSystem(Path directory, Optional<IOException> failure)
        {
            super(directory);
            this.directory = directory;
            this.failure = failure;
        }

        @Override
        public TrinoInputFile newInputFile(Location location, long fileSize, Instant lastModified)
        {
            return new LocalInputFile(location, directory.resolve(location.path()), fileSize, lastModified)
            {
                @Override
                public TrinoInput newInput()
                        throws IOException
                {
                    return new ObservedInput(super.newInput(), fileSize);
                }
            };
        }

        private final class ObservedInput
                implements TrinoInput
        {
            private final TrinoInput input;
            private final long fileSize;
            private int tailReads;

            private ObservedInput(TrinoInput input, long fileSize)
            {
                this.input = input;
                this.fileSize = fileSize;
            }

            @Override
            public void readFully(long position, byte[] buffer, int offset, int size)
            {
                throw new AssertionError("Unexpected read outside the file tail");
            }

            @Override
            public int readTail(byte[] buffer, int offset, int size)
                    throws IOException
            {
                return input.readTail(buffer, offset, size);
            }

            @Override
            public Slice readTail(int size)
                    throws IOException
            {
                Slice data = input.readTail(size);
                assertThat(data.length()).isEqualTo(fileSize);
                retained = data.getRetainedSize();
                reads++;
                tailReads++;
                return data;
            }

            @Override
            public Metrics getMetrics()
            {
                return new Metrics(Map.of("fileReads", new LongCount(tailReads)));
            }

            @Override
            public void close()
                    throws IOException
            {
                closes++;
                input.close();
                if (failure.isPresent()) {
                    assertThat(inCall(PrunedPageSource.class, "finish")).isTrue();
                    assertThat(inCall(TableScanOperator.class, "getOutput")).isTrue();
                    throw failure.orElseThrow();
                }
            }
        }
    }

    private static final class Scan
            extends StagedHiveScan
    {
        private final HiveStorageFormat format;
        private final Selection selection;
        private final long headroom;
        private final List<Long> callbacks = new ArrayList<>();
        private final List<Long> output = new ArrayList<>();

        private ConnectorPageSource source;
        private Object cache;
        private LocalMemoryContext fileMemory;
        private long fileBytes;
        private ListenableFuture<Void> scanWait;
        private ListenableFuture<?> poolWait;
        private ListenableFuture<Void> relief;
        private String grantSite = "pending";
        private int polls;
        private boolean polledToEnd;
        private int closes;

        Scan(TaskContext task, FairScheduler scheduler, Route route, HiveStorageFormat format, Selection selection, long headroom)
        {
            super(task, scheduler, route, ID, List.of(COLUMN), List.of(BIGINT));
            this.format = format;
            this.selection = selection;
            this.headroom = headroom;
        }

        void run(HivePageSourceProvider hive, TableHandle handle, Split split, ObservedFileSystem observed)
                throws Exception
        {
            PageSourceProviderFactory provider = (_, _) -> (_, input, table, credentials, columns, filter, memory) -> {
                assertThat(input).isSameAs(split);
                assertThat(source).isNull();
                source = hive.createPageSource(
                        table.transaction(),
                        SESSION,
                        input.getConnectorSplit(),
                        table.connectorHandle(),
                        credentials,
                        columns,
                        filter,
                        bytes -> reserve(memory, bytes));
                try {
                    verifyOpen(((HiveSplit) input.getConnectorSplit()).getLength(), observed);
                }
                catch (Throwable failure) {
                    closeAllSuppress(failure, source);
                    throw failure;
                }
                return this;
            };

            long background = pool.getMaxBytes() - headroom;
            var backgroundWait = pool.reserve(BACKGROUND, "pressure", background);
            try {
                assertThat(backgroundWait.isDone()).isEqualTo(headroom > 0);
                if (headroom == 0) {
                    assertThat(selection).isEqualTo(Selection.PRUNED);
                    poolWait = backgroundWait;
                    assertThat(read(pool, "future")).isSameAs(poolWait);
                    checkFullPool(0);
                }
                scheduler.submit(group, 0, context -> {
                    if (route == Route.STOCK) {
                        runStock(context, provider, handle, split);
                    }
                    else {
                        runV2(context, provider, handle, split, singleRowSink(this::collect), this::onBlocked);
                    }
                }).get();
                if (relief != null) {
                    relief.get();
                }
                assertThat(scheduler.getTasks(group)).isEmpty();
                assertThat(polledToEnd).isEqualTo(selection != Selection.PRUNED);
                assertThat(closes).isOne();
                assertThat(polls).isEqualTo(selection == Selection.PRUNED ? 0 : 2);
                assertThat(output).isEqualTo(selection == Selection.MATCH ? List.of(0L) : List.of());
                assertThat(callbacks).isEqualTo(expectedCallbacks());
                assertDriverClean();
                assertThat(task.getQueryMemoryReservation().toBytes()).isZero();
                checkFuture(headroom == 0);
                verifyStatistics();
                if (headroom == 0) {
                    assertThat(relief).isNull();
                    assertThat(grantSite).isEqualTo("pending");
                }
                else if (selection == Selection.PRUNED) {
                    assertThat(relief).isNull();
                    assertThat(grantSite).isEqualTo(format == ORC ? "splitClose" : "parquetClose");
                    assertThat(pool.getTaskMemoryReservations()).isEqualTo(Map.of(BACKGROUND, background));
                    assertThat(pool.getFreeBytes()).isEqualTo(headroom);
                }
                else {
                    assertThat(relief).isNotNull();
                    assertThat(grantSite).isEqualTo("relief");
                    assertThat(pool.getFreeBytes()).isEqualTo(pool.getMaxBytes());
                }
                checkCache();
            }
            finally {
                if (pool.getTaskMemoryReservations().containsKey(BACKGROUND)) {
                    pool.free(BACKGROUND, "pressure", background);
                }
            }
            // At zero headroom both futures must remain pending until the fixture frees the background.
            checkFuture(false);
            getDone(scanWait);
            getDone(poolWait);
            if (headroom == 0) {
                assertThat(poolWait).isSameAs(backgroundWait);
                assertThat(grantSite).isEqualTo("cleanup");
            }
            assertPoolEmpty();
        }

        private void verifyOpen(long size, ObservedFileSystem observed)
        {
            assertThat(inCall(TableScanOperator.class, "getOutput")).isEqualTo(route == Route.STOCK);
            assertThat(operatorType(driver, 0)).isEqualTo(route.operatorType());
            assertThat(source.isFinished()).isEqualTo(selection == Selection.PRUNED);
            assertThat(source.isBlocked().isDone()).isTrue();
            assertThat(source.getCompletedPositions()).hasValue(0);
            assertThat(polls).isZero();
            if (selection == Selection.PRUNED) {
                assertThat(source).isExactlyInstanceOf(PrunedPageSource.class);
                for (var field : PrunedPageSource.class.getDeclaredFields()) {
                    assertThat(field.getType()).isIn(long.class, Metrics.class);
                }
                assertThat(source.getMetrics()).isExactlyInstanceOf(Metrics.class);
                assertThat(source.getMetrics().getMetrics().values()).allSatisfy(metric -> assertThat(metric).isExactlyInstanceOf(LongCount.class));
                assertThat(source.getMetrics().getMetrics()).containsEntry("fileReads", new LongCount(1));
                assertThat(source.getMetrics().getMetrics()).containsEntry(
                        format == ORC ? "OrcReaderCompressionFormat_NONE" : ParquetReader.SELECTED_POSITIONS_PUSHDOWNS, new LongCount(0));
                assertThat(source.getCompletedBytes()).isEqualTo(size);
                assertThat(source.getReadTimeNanos()).isPositive();
                assertThat(source.getMemoryUsage()).isZero();
                assertThat(callbacks).containsExactly(MIB, 0L);
                checkCharge(0);
                checkFuture(headroom == 0);
                long cacheBytes = format == ORC ? observed.retained : size;
                assertThat(cacheBytes).isBetween(size, MIB - 1);
                return;
            }
            long selected;
            if (format == ORC) {
                assertThat(source).isInstanceOf(OrcPageSource.class);
                var orc = (OrcRecordReader) read(source, "recordReader");
                assertThat(orc.getSplitLength()).isEqualTo(size);
                assertThat(orc.getFileRowCount()).isOne();
                selected = orc.getReaderRowCount();
                cache = read(orc, "orcDataSource");
                var data = (MemoryOrcDataSource) cache;
                assertThat(data.getEstimatedSize()).isEqualTo(size);
                fileBytes = data.getRetainedSize();
                fileMemory = (LocalMemoryContext) read(orc, "orcDataSourceMemoryUsage");
            }
            else {
                assertThat(source).isInstanceOf(ParquetPageSource.class);
                var parquet = (ParquetReader) read(source, "parquetReader");
                selected = ((List<?>) read(parquet, "rowGroups")).size();
                cache = parquet.getDataSource();
                assertThat(cache).isInstanceOf(MemoryParquetDataSource.class);
                assertThat(source.getCompletedBytes()).isEqualTo(size);
                fileBytes = size;
                fileMemory = (LocalMemoryContext) read(cache, "memoryUsage");
            }
            assertThat(selected).isOne();
            assertThat(fileMemory.getBytes()).isEqualTo(fileBytes);
            assertThat(source.getMemoryUsage()).isEqualTo(fileBytes);
            assertThat(fileBytes).isBetween(size, MIB - 1);
            assertThat(callbacks).containsExactly(MIB);
            assertThat(read(cache, "data")).isNotNull();
            assertThat(fileBytes).isEqualTo(format == ORC ? observed.retained : size);
            checkCharge(MIB);
            assertThat(operatorMemoryFuture(driver, 0).isDone()).isFalse();
            checkFuture(true);
        }

        private void verifyStatistics()
        {
            var stats = driver.getOperatorStats().getFirst();
            assertThat(stats.getPhysicalInputDataSize().toBytes()).isEqualTo(source.getCompletedBytes());
            assertThat(stats.getPhysicalInputPositions()).isEqualTo(source.getCompletedPositions().orElseThrow());
            assertThat(stats.getPhysicalInputReadTime().roundTo(NANOSECONDS)).isEqualTo(source.getReadTimeNanos());
            assertThat(stats.getConnectorMetrics()).isEqualTo(source.getMetrics());
            if (selection == Selection.PRUNED) {
                var totals = driver.getDriverStats();
                assertThat(totals.getPhysicalInputDataSize().toBytes()).isEqualTo(source.getCompletedBytes());
                assertThat(totals.getPhysicalInputPositions()).isZero();
                assertThat(totals.getPhysicalInputReadTime().roundTo(NANOSECONDS)).isEqualTo(source.getReadTimeNanos());
                assertThat(totals.getProcessedInputDataSize().toBytes()).isZero();
                assertThat(totals.getProcessedInputPositions()).isZero();
            }
        }

        private void runStock(SchedulerContext context, PageSourceProviderFactory provider, TableHandle table, Split split)
        {
            runStock(provider, table, split, this::collect, (stock, blocked) -> {
                if (headroom == 0) {
                    assertThat(blocked.isDone()).isTrue();
                    assertThat(stock.getDestroyedFuture().isDone()).isTrue();
                    assertThat(stock.isFinished()).isTrue();
                    assertThat(polls).isZero();
                    assertThat(closes).isOne();
                    checkFuture(true);
                }
                blockStock(context, stock, blocked, scanWait, poolWait, this::onBlocked);
            });
        }

        private void reserve(MemoryContext memory, long bytes)
        {
            memory.setBytes(bytes);
            callbacks.add(bytes);
            var future = operatorMemoryFuture(driver, 0);
            if (bytes > 0 && !future.isDone()) {
                assertThat(scanWait).isNull();
                scanWait = future;
                if (headroom > 0) {
                    poolWait = (ListenableFuture<?>) read(pool, "future");
                }
                if (route == Route.STOCK) {
                    assertThat(poolWait).isNotNull().isNotSameAs(scanWait);
                }
                else {
                    assertThat(poolWait).isNotNull().isSameAs(scanWait);
                }
                checkFuture(true);
                // Observe the synchronous completion site. Do not wait inside setBytes.
                poolWait.addListener(() -> {
                    if (inCall(OperatorContext.class, "destroy") || inCall(V2OperatorStats.class, "destroy")) {
                        grantSite = "destroy";
                    }
                    else if (inCall(MemoryParquetDataSource.class, "close")) {
                        grantSite = "parquetClose";
                    }
                    else if (inCall(PrunedPageSource.class, "finish")) {
                        grantSite = "splitClose";
                    }
                    else if (inCall(Scan.class, "releasePressure")) {
                        grantSite = "relief";
                    }
                    else if (inCall(Scan.class, "run")) {
                        grantSite = "cleanup";
                    }
                }, directExecutor());
                assertThat(polls).isZero();
                assertThat(source).isNull();
                assertThat(bytes).isEqualTo(MIB);
                assertThat(inCall(format == ORC ? OrcRecordReader.class : MemoryParquetDataSource.class, "<init>")).isTrue();
                checkCharge(MIB);
            }
            if (bytes == 0) {
                assertThat(inCall(MemoryParquetDataSource.class, "close")).isEqualTo(format == PARQUET);
                assertThat(inCall(PrunedPageSource.class, "finish")).isEqualTo(selection == Selection.PRUNED);
                checkFuture(headroom == 0);
                if (selection == Selection.PRUNED) {
                    assertThat(source).isNull();
                    assertThat(polls).isZero();
                    checkCharge(0);
                }
                assertThat(closes).isZero();
            }
        }

        private void checkFuture(boolean pending)
        {
            if (route == Route.STOCK || (pending && !driver.isTerminatingOrDone())) {
                assertThat(operatorMemoryFuture(driver, 0)).isSameAs(scanWait);
            }
            else {
                assertThat(operatorMemoryFuture(driver, 0).isDone()).isTrue();
            }
            assertThat(scanWait.isDone()).isEqualTo(!pending);
            assertThat(poolWait.isDone()).isEqualTo(!pending);
            if (pending) {
                assertThat(read(pool, "future")).isSameAs(poolWait);
                if (headroom == 0) {
                    checkFullPool(callbacks.getLast());
                }
            }
            else {
                assertThat(read(pool, "future")).isNull();
            }
        }

        private void checkFullPool(long split)
        {
            long background = pool.getMaxBytes();
            assertThat(pool.getFreeBytes()).isEqualTo(-split);
            assertThat(pool.getReservedBytes()).isEqualTo(background + split);
            assertThat(pool.getReservedRevocableBytes()).isZero();
            assertThat(pool.getTaggedMemoryAllocations(BACKGROUND.queryId())).isEqualTo(Map.of("pressure", background));
            assertThat(pool.getTaskMemoryReservations()).isEqualTo(split == 0
                    ? Map.of(BACKGROUND, background)
                    : Map.of(BACKGROUND, background, SCAN, split));
            assertThat(pool.getQueryMemoryReservations()).isEqualTo(split == 0
                    ? Map.of(BACKGROUND.queryId(), background)
                    : Map.of(BACKGROUND.queryId(), background, SCAN.queryId(), split));
        }

        // Only check the split tag at boundaries with no active page.
        private void checkCharge(long bytes)
        {
            String tag = operatorType(driver, 0) + "-ConnectorPageSource";
            assertThat(pool.getTaggedMemoryAllocations(SCAN.queryId())).isEqualTo(bytes == 0 ? Map.of() : Map.of(tag, bytes));
            assertThat(task.getMemoryReservation().toBytes()).isEqualTo(bytes);
            assertThat(task.getQueryMemoryReservation().toBytes()).isEqualTo(bytes);
            assertThat(pool.getFreeBytes()).isEqualTo((relief == null ? headroom : pool.getMaxBytes()) - bytes);
        }

        private Runnable onBlocked(BlockedReason reason)
        {
            assertThat(reason).isEqualTo(MEMORY);
            assertThat(selection).isNotEqualTo(Selection.PRUNED);
            if (route != Route.STOCK) {
                verifyReadStack();
                assertThat(inCall("io.trino.execution.v2.TableScanReader", "nextSourcePage")).isTrue();
                assertThat(inCall(ExecutionContext.class, "waitForMemory")).isTrue();
            }
            assertThat(driver.isFullyBlocked()).isTrue();
            assertThat(source.isBlocked().isDone()).isTrue();
            assertThat(source.isFinished()).isFalse();
            assertThat(operatorCount(driver)).isEqualTo(2);
            assertThat(operatorMemoryFuture(driver, 1).isDone()).isTrue();
            assertThat(relief).isNull();
            assertThat(closes).isZero();
            assertThat(pool.getFreeBytes()).isEqualTo(-MIB / 2);
            checkFuture(true);
            checkCharge(callbacks.getLast());
            if (route == Route.STOCK) {
                assertThat(selection).isEqualTo(Selection.MATCH);
                assertThat(polls).isOne();
                assertThat(output).containsExactly(0L);
            }
            else {
                assertThat(polls).isZero();
                assertThat(output).isEmpty();
            }
            // The relief task can run only when the scan actually gives up the one scheduler slot.
            int waitPoll = polls;
            relief = scheduler.submit(group, 1, _ -> {
                try {
                    assertThat(driver.isFullyBlocked()).isTrue();
                    assertThat(polls).isEqualTo(waitPoll);
                    checkFuture(true);
                }
                finally {
                    releasePressure();
                }
                checkFuture(false);
                checkCharge(callbacks.getLast());
            });
            return () -> {};
        }

        private void releasePressure()
        {
            pool.free(BACKGROUND, "pressure", pool.getMaxBytes() - headroom);
        }

        private void verifyReadStack()
        {
            boolean expectedStack = switch (route) {
                case STOCK -> inCall(TableScanOperator.class, "getOutput");
                case BATCH -> inCall(TableScanBatchSource.class, "produce");
            };
            assertThat(expectedStack).isTrue();
        }

        @Override
        public SourcePage getNextSourcePage()
        {
            verifyReadStack();
            boolean pending = !operatorMemoryFuture(driver, 0).isDone();
            polls++;
            assertThat(polls).isLessThanOrEqualTo(2);
            assertThat(selection).isNotEqualTo(Selection.PRUNED);
            assertThat(pending).isEqualTo(route == Route.STOCK && polls == 1 && selection == Selection.MATCH);
            if (scanWait != null) {
                checkFuture(pending);
            }
            SourcePage page = source.getNextSourcePage();
            if (polls == 1) {
                assertThat(page).isNotNull();
                assertThat(source.isFinished()).isFalse();
                assertThat(source.getCompletedPositions()).hasValue(1);
            }
            else {
                assertThat(page).isNull();
                assertThat(source.isFinished()).isTrue();
                assertThat(source.getCompletedPositions()).hasValue(1);
                assertThat(closes).isZero();
                checkEnd();
                polledToEnd = true;
            }
            return page;
        }

        private void collect(Page page)
        {
            assertThat(selection).isEqualTo(Selection.MATCH);
            assertThat(polls).isOne();
            checkFuture(route == Route.STOCK);
            assertThat(page.getChannelCount()).isOne();
            assertThat(page.getPositionCount()).isOne();
            assertThat(page.getBlock(0).isNull(0)).isFalse();
            output.add(BIGINT.getLong(page.getBlock(0), 0));
        }

        private List<Long> expectedCallbacks()
        {
            return format == PARQUET || selection == Selection.PRUNED ? List.of(MIB, 0L) : List.of(MIB);
        }

        private void checkCache()
        {
            if (selection == Selection.PRUNED) {
                assertThat(source.getMemoryUsage()).isZero();
                return;
            }
            assertThat(fileMemory.getBytes()).isEqualTo(format == ORC ? fileBytes : 0);
            assertThat(read(cache, "data") != null).isEqualTo(format == ORC);
        }

        private void checkEnd()
        {
            checkCache();
            if (selection != Selection.PRUNED) {
                assertThat(source.getMemoryUsage()).isEqualTo(format == ORC ? fileBytes : 0);
            }
            checkCharge(expectedCallbacks().getLast());
            checkFuture(headroom == 0);
        }

        @Override
        protected ConnectorPageSource delegate()
        {
            return source;
        }

        @Override
        public void close()
                throws IOException
        {
            closes++;
            source.close();
            if (polledToEnd || selection == Selection.PRUNED) {
                checkEnd();
            }
        }
    }
}
