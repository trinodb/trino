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
package io.trino.plugin.hive.orc;

import com.google.common.util.concurrent.ListenableFuture;
import io.airlift.stats.TestingGcMonitor;
import io.airlift.units.DataSize;
import io.trino.ExceededMemoryLimitException;
import io.trino.execution.SplitRunner.BlockedReason;
import io.trino.execution.TaskId;
import io.trino.execution.TaskStateMachine;
import io.trino.execution.executor.scheduler.FairScheduler;
import io.trino.filesystem.Location;
import io.trino.filesystem.local.LocalFileSystemFactory;
import io.trino.memory.MemoryPool;
import io.trino.memory.QueryContext;
import io.trino.metadata.Split;
import io.trino.metadata.TableHandle;
import io.trino.operator.DriverYieldScanner;
import io.trino.operator.TaskContext;
import io.trino.orc.OrcWriterOptions;
import io.trino.orc.metadata.CompressionKind;
import io.trino.plugin.base.metrics.FileFormatDataSourceStats;
import io.trino.plugin.hive.AcidInfo;
import io.trino.plugin.hive.HiveColumnHandle;
import io.trino.plugin.hive.HiveConfig;
import io.trino.plugin.hive.HivePageSourceProvider;
import io.trino.plugin.hive.HiveSplit;
import io.trino.plugin.hive.HiveTableHandle;
import io.trino.plugin.hive.HiveTransactionHandle;
import io.trino.plugin.hive.Schema;
import io.trino.plugin.hive.StagedHiveScan;
import io.trino.plugin.hive.StagedHiveScan.Route;
import io.trino.plugin.hive.TransformConnectorPageSource;
import io.trino.plugin.hive.acid.AcidSchema;
import io.trino.spi.Page;
import io.trino.spi.SplitWeight;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.MemoryContext;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.type.Type;
import io.trino.spiller.SpillSpaceTracker;
import io.trino.split.PageSourceProviderFactory;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.testing.TestingTaskContext;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.stream.LongStream;

import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.units.DataSize.Unit.GIGABYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.execution.SplitRunner.BlockedReason.MEMORY;
import static io.trino.execution.TaskState.FAILED;
import static io.trino.execution.TaskState.FAILING;
import static io.trino.execution.TaskState.FINISHED;
import static io.trino.plugin.hive.HiveColumnHandle.ColumnType.REGULAR;
import static io.trino.plugin.hive.HiveColumnHandle.createBaseColumn;
import static io.trino.plugin.hive.HiveStorageFormat.ORC;
import static io.trino.plugin.hive.HiveTestUtils.SESSION;
import static io.trino.plugin.hive.StagedHiveScan.addExactV2TaskContext;
import static io.trino.plugin.hive.StagedHiveScan.blockStock;
import static io.trino.plugin.hive.StagedHiveScan.operatorMemoryFuture;
import static io.trino.plugin.hive.StagedHiveScan.read;
import static io.trino.plugin.hive.StagedHiveScan.scanSession;
import static io.trino.plugin.hive.StagedHiveScan.sha256;
import static io.trino.plugin.hive.StagedHiveScan.writeOrc;
import static io.trino.plugin.hive.orc.OrcFileWriter.computeBucketValue;
import static io.trino.plugin.hive.util.AcidTables.bucketFileName;
import static io.trino.plugin.hive.util.AcidTables.deleteDeltaSubdir;
import static io.trino.plugin.hive.util.HiveTypeTranslator.toHiveType;
import static io.trino.spi.StandardErrorCode.EXCEEDED_LOCAL_MEMORY_LIMIT;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RowType.field;
import static io.trino.spi.type.RowType.rowType;
import static io.trino.testing.TestingHandles.TEST_CATALOG_HANDLE;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static org.assertj.core.api.Assertions.assertThat;

/// Compare waiting at a delete yield with exceeding the limit before the first yield.
/// Background task IDs represent reservations only. No other query runs.
final class TestOrcDeleteDeltaLocalLimit
{
    private enum Pressure
    {
        OTHER_QUERY,
        SAME_QUERY,
        FIRST_CHUNK_LIMIT,
    }

    private static final long MIB = 1 << 20;
    private static final int DELETES = 2_250_000;
    private static final HiveColumnHandle COLUMN = createBaseColumn("x", 0, toHiveType(BIGINT), BIGINT, REGULAR, Optional.empty());
    private static final TaskId BACKGROUND = TaskId.valueOf("background.0.0.0");
    private static final TaskId SCAN = TaskId.valueOf("scan.0.0.0");
    private static final PlanNodeId ID = new PlanNodeId("scan");

    @Test
    @Timeout(180)
    void testDeleteDeltaLocalLimit(@TempDir Path directory)
            throws Exception
    {
        Location table = Location.of("local:///acid");
        Location original = table.appendPath("000000_0");
        Location delta = table.appendPath(deleteDeltaSubdir(1, 0));
        Path data = directory.resolve(original.path());
        Location deleteDeltaFile = bucketFileName(delta, 0);
        Path deletes = directory.resolve(deleteDeltaFile.path());
        long length = write(data, false);
        write(deletes, true);
        AcidInfo acid = AcidInfo.builder(table)
                .addOriginalFile(original, length, 0)
                .addDeleteDeltaFile(deleteDeltaFile, 0)
                .buildWithRequiredOriginalFiles(0);
        var split = new Split(TEST_CATALOG_HANDLE, new HiveSplit(
                "",
                original.toString(),
                0,
                length,
                length,
                0,
                new Schema(ORC.getSerde(), true, Map.of()),
                List.of(),
                OptionalInt.empty(),
                OptionalInt.empty(),
                false,
                Map.of(),
                Optional.empty(),
                Optional.empty(),
                Optional.of(acid),
                SplitWeight.standard()));
        TableHandle handle = new TableHandle(
                TEST_CATALOG_HANDLE,
                new HiveTableHandle("test", "acid", Map.of("transactional", "true"), List.of(), List.of(COLUMN), Optional.empty()),
                new HiveTransactionHandle(false));
        HiveConfig config = new HiveConfig();
        OrcPageSourceFactory factory = new OrcPageSourceFactory(new OrcReaderConfig(), new LocalFileSystemFactory(directory), new FileFormatDataSourceStats(), config);
        HivePageSourceProvider hive = new HivePageSourceProvider(TESTING_TYPE_MANAGER, config, Set.of(factory));
        String files = sha256(data) + "/" + sha256(deletes);

        // Keep 16 MiB free. In the last case this query already owns 92 MiB,
        // so even the first 38 MiB charge exceeds the 128 MiB limit.
        for (Pressure pressure : Pressure.values()) {
            for (Route route : Route.values()) {
                try (var executor = newSingleThreadScheduledExecutor(); var scheduler = FairScheduler.newInstance(1)) {
                    var state = new TaskStateMachine(SCAN, directExecutor());
                    TaskContext task;
                    if (route == Route.STOCK) {
                        task = TestingTaskContext.builder(directExecutor(), executor, scanSession(SCAN))
                                .setQueryId(SCAN.queryId())
                                .setTaskStateMachine(state)
                                .setMemoryPoolSize(DataSize.of(192, MEGABYTE))
                                .setQueryMaxMemory(DataSize.of(128, MEGABYTE))
                                .build();
                    }
                    else {
                        QueryContext query = new QueryContext(
                                SCAN.queryId(),
                                DataSize.of(128, MEGABYTE),
                                new MemoryPool(DataSize.of(192, MEGABYTE)),
                                0L,
                                new TestingGcMonitor(),
                                directExecutor(),
                                DriverYieldScanner.NOOP,
                                executor,
                                DataSize.of(1, GIGABYTE),
                                new SpillSpaceTracker(DataSize.of(1, GIGABYTE)));
                        task = addExactV2TaskContext(query, state, scanSession(SCAN));
                    }
                    new Scan(task, scheduler, route, pressure).run(hive, handle, split, state);
                    assertThat(sha256(data) + "/" + sha256(deletes)).isEqualTo(files);
                }
            }
        }
    }

    // Original row IDs are positional. Delete the entire interior, leaving both endpoints.
    private static long write(Path path, boolean delete)
            throws IOException
    {
        List<String> names = delete ? AcidSchema.ACID_COLUMN_NAMES : List.of("x");
        List<Type> types = delete ? AcidSchema.createAcidColumnTrinoTypes(rowType(field("x", BIGINT))) : List.of(BIGINT);
        int rows = delete ? DELETES : DELETES + 2;
        var writer = writeOrc(path, names, types, CompressionKind.ZSTD, new OrcWriterOptions(), output -> {
            for (int start = 0; start < rows; start += 8192) {
                int count = Math.min(8192, rows - start);
                long first = delete ? start + 1 : start;
                var values = new LongArrayBlock(count, Optional.empty(), LongStream.range(first, first + count).toArray());
                if (delete) {
                    output.write(new Page(
                            RunLengthEncodedBlock.create(INTEGER, 2L, count),
                            RunLengthEncodedBlock.create(BIGINT, 0L, count),
                            RunLengthEncodedBlock.create(INTEGER, (long) computeBucketValue(0, 0), count),
                            values,
                            RunLengthEncodedBlock.create(BIGINT, 1L, count),
                            RunLengthEncodedBlock.create(types.getLast().createNullBlock(), count)));
                }
                else {
                    output.write(new Page(values));
                }
            }
        });
        assertThat(writer.getFileRowCount()).isEqualTo(rows);
        return Files.size(path);
    }

    private static final class Scan
            extends StagedHiveScan
    {
        private final Pressure pressure;
        private final long releasableBytes;
        private final long fixedBytes;
        private final TaskId releasable;
        private final List<Long> output = new ArrayList<>();

        private OrcPageSource orc;
        private TransformConnectorPageSource source;
        private OrcDeletedRows deleted;
        private OrcDeleteDeltaPageSource delta;
        private ListenableFuture<Void> scanWait;
        private ListenableFuture<?> poolWait;
        private ListenableFuture<Void> relief;
        private ExceededMemoryLimitException rejection;
        private long reported;
        private long rawAtFirstYield;
        private int polls;
        private int yields;
        private int waitPoll;
        private long activeAtWait;
        private int closes;

        Scan(TaskContext task, FairScheduler scheduler, Route route, Pressure pressure)
        {
            super(task, scheduler, route, ID, List.of(COLUMN), List.of(BIGINT));
            this.pressure = pressure;
            releasable = TaskId.valueOf(pressure == Pressure.OTHER_QUERY ? "control.1.0.0" : "scan.1.0.0");
            releasableBytes = (pressure == Pressure.FIRST_CHUNK_LIMIT ? 92 : 84) * MIB;
            fixedBytes = 176 * MIB - releasableBytes;
        }

        void run(HivePageSourceProvider hive, TableHandle handle, Split split, TaskStateMachine state)
                throws Exception
        {
            PageSourceProviderFactory provider = (_, _) -> (_, input, table, credentials, columns, filter, memory) -> {
                assertThat(input).isSameAs(split);
                assertThat(source).isNull();
                orc = (OrcPageSource) hive.createPageSource(
                        table.transaction(),
                        SESSION,
                        input.getConnectorSplit(),
                        table.connectorHandle(),
                        credentials,
                        columns,
                        filter,
                        bytes -> reserve(memory, bytes));
                deleted = (OrcDeletedRows) ((Optional<?>) read(orc, "deletedRows")).orElseThrow();
                // Exercise a Hive transform above the real delete yields on every route.
                source = TransformConnectorPageSource.create(orc, page -> {
                    assertThat(polls).isGreaterThan(2);
                    return page;
                });
                return this;
            };

            assertThat(releasable.queryId().equals(SCAN.queryId())).isEqualTo(pressure != Pressure.OTHER_QUERY);
            assertThat(pool.reserve(BACKGROUND, "fixed", fixedBytes).isDone()).isTrue();
            try {
                assertThat(pool.reserve(releasable, "pressure", releasableBytes).isDone()).isTrue();
                assertThat(pool.getFreeBytes()).isEqualTo(16 * MIB);
                assertThat(task.getQueryMemoryReservation().toBytes()).isEqualTo(pressure == Pressure.OTHER_QUERY ? 0 : releasableBytes);
                var done = scheduler.submit(group, 0, context -> {
                    if (route != Route.STOCK) {
                        runV2(context, provider, handle, split, singleRowSink(this::collect), this::onBlocked);
                    }
                    else {
                        runStock(provider, handle, split, this::collect, (stock, blocked) -> blockStock(context, stock, blocked, scanWait, poolWait, this::onBlocked));
                    }
                });
                try {
                    done.get();
                    assertThat(rejection).isNull();
                    assertThat(state.getFailureCauses()).isEmpty();
                }
                catch (ExecutionException e) {
                    if (rejection == null || e.getCause() != rejection) {
                        throw e;
                    }
                    assertThat(rejection.getSuppressed()).isEmpty();
                    assertThat(state.getFailureCauses()).containsExactly(rejection);
                    assertThat(state.getState()).isEqualTo(FAILING);
                }

                if (relief != null) {
                    relief.get();
                }
                assertThat(scheduler.getTasks(group)).isEmpty();
                assertThat(closes).isOne();
                assertThat(source.isFinished()).isTrue();
                assertThat(delta.isFinished()).isTrue();
                assertThat(read(deleted, "loader")).isNull();
                assertDriverClean();
                assertThat(scanWait.isDone()).isTrue();
                scanWait.get();
                if (pressure == Pressure.FIRST_CHUNK_LIMIT) {
                    assertThat(poolWait).isNull();
                }
                else {
                    assertThat(poolWait.isDone()).isTrue();
                    poolWait.get();
                }

                // The harness owns task completion after the driver has unwound.
                if (pressure == Pressure.FIRST_CHUNK_LIMIT) {
                    assertThat(rejection).isNotNull();
                    assertThat(rejection.getErrorCode()).isEqualTo(EXCEEDED_LOCAL_MEMORY_LIMIT.toErrorCode());
                    assertThat(rejection.getMessage())
                            .startsWith("Query exceeded per-node memory limit of 128MB [Allocated: 93MB, Delta: 37MB,")
                            .contains("pressure=92MB", route.connectorTag() + "=1MB");
                    assertThat(polls).isOne();
                    assertThat(yields).isZero();
                    assertThat(relief).isNull();
                    assertThat(waitPoll).isZero();
                    assertThat(output).isEmpty();
                    // The initial 1 MiB charge is gone. Both background reservations remain.
                    assertThat(pool.getFreeBytes()).isEqualTo(16 * MIB);
                    assertThat(task.getQueryMemoryReservation().toBytes()).isEqualTo(releasableBytes);
                    assertThat(pool.getTaskMemoryReservations()).isEqualTo(Map.of(BACKGROUND, fixedBytes, releasable, releasableBytes));
                    state.terminationComplete();
                }
                else {
                    assertThat(rejection).isNull();
                    assertThat(yields).isEqualTo(2);
                    assertThat(waitPoll).isOne();
                    assertThat(activeAtWait).isZero();
                    assertThat(output).containsExactly(0L, 2_250_001L);
                    assertThat(pool.getFreeBytes()).isEqualTo(100 * MIB);
                    assertThat(pool.getTaskMemoryReservations()).isEqualTo(Map.of(BACKGROUND, fixedBytes));
                    state.finished();
                }
            }
            finally {
                if (pool.getTaskMemoryReservations().containsKey(releasable)) {
                    pool.free(releasable, "pressure", releasableBytes);
                }
                pool.free(BACKGROUND, "fixed", fixedBytes);
            }
            assertThat(state.getState()).isEqualTo(pressure == Pressure.FIRST_CHUNK_LIMIT ? FAILED : FINISHED);
            assertPoolEmpty();
        }

        // No credit is released by the reader. Only a real blocked driver can
        // schedule relief, which needs the same single slot as the scan.
        private Runnable onBlocked(BlockedReason reason)
        {
            assertThat(reason).isEqualTo(MEMORY);
            assertThat(driver.isFullyBlocked()).isTrue();
            assertThat(source.isBlocked().isDone()).isTrue();
            if (driver.getV2Accounting() != null) {
                assertThat(driver.getV2Accounting().operators()).hasSize(2);
            }
            else {
                assertThat(driver.getOperatorContexts()).hasSize(2).allSatisfy(operator -> {
                    assertThat(operator.isWaitingForRevocableMemory().isDone()).isTrue();
                    assertThat(operator.isMemoryRevokingRequested()).isFalse();
                });
            }
            assertThat(operatorMemoryFuture(driver, 1).isDone()).isTrue();
            assertThat(relief).isNull();
            assertThat(output).isEmpty();
            checkCredit(false);
            assertThat(polls).isOne();
            assertThat(yields).isOne();
            assertThat(Thread.holdsLock(read(deleted, "memoryUsage"))).isFalse();
            assertThat(reported).isEqualTo(38 * MIB);
            assertThat(read(read(deleted, "loader"), "deletedRowsBuilderSize")).isEqualTo(893_000);
            waitPoll = polls;
            activeAtWait = task.getMemoryReservation().toBytes() - reported;
            long free = pool.getFreeBytes();
            relief = scheduler.submit(group, 1, _ -> {
                try {
                    assertThat(driver.isFullyBlocked()).isTrue();
                    assertThat(polls).isOne();
                    assertThat(output).isEmpty();
                    checkCredit(false);
                }
                finally {
                    pool.free(releasable, "pressure", releasableBytes);
                }
                assertThat(pool.getFreeBytes()).isEqualTo(free + releasableBytes);
                checkCredit(true);
            });
            return () -> {};
        }

        private void collect(Page page)
        {
            assertThat(waitPoll).isPositive();
            checkCredit(true);
            assertThat(page.getChannelCount()).isOne();
            assertThat(page.getPositionCount()).isOne();
            assertThat(page.getBlock(0).isNull(0)).isFalse();
            output.add(BIGINT.getLong(page.getBlock(0), 0));
        }

        private void checkCredit(boolean granted)
        {
            if (route == Route.STOCK || !granted) {
                assertThat(operatorMemoryFuture(driver, 0)).isSameAs(scanWait);
            }
            else {
                assertThat(operatorMemoryFuture(driver, 0).isDone()).isTrue();
            }
            assertThat(scanWait.isDone()).isEqualTo(granted);
            assertThat(poolWait.isDone()).isEqualTo(granted);
            if (!granted) {
                assertThat(read(pool, "future")).isSameAs(poolWait);
            }
            var tags = pool.getTaggedMemoryAllocations(SCAN.queryId());
            assertThat(tags).containsEntry(route.connectorTag(), reported);
            long scan = reported + (route == Route.BATCH ? tags.getOrDefault("active page", 0L) : 0);
            assertThat(task.getMemoryReservation().toBytes()).isEqualTo(scan);
            assertThat(task.getQueryMemoryReservation().toBytes()).isEqualTo(scan + (!granted && pressure == Pressure.SAME_QUERY ? releasableBytes : 0));
            assertThat(pool.getFreeBytes()).isEqualTo((granted ? 100 : 16) * MIB - scan);
            assertThat(pool.getFreeBytes() > 0).isEqualTo(granted);
        }

        private void reserve(MemoryContext memory, long bytes)
        {
            if (rejection != null) {
                // Let any additional callback during cleanup reach the engine unchanged.
                memory.setBytes(bytes);
                reported = bytes;
                return;
            }
            if (polls == 2) {
                assertThat(waitPoll).isOne();
                checkCredit(true);
                int rows = (int) read(read(deleted, "loader"), "deletedRowsBuilderSize");
                assertThat(rows).isEqualTo(1_791_000);
                assertThat(source.getMemoryUsage()).isEqualTo(rawAtFirstYield - 104);
                assertThat(reported).isEqualTo(38 * MIB);
                assertThat(bytes).isEqualTo(76 * MIB);
            }
            try {
                memory.setBytes(bytes);
            }
            catch (ExceededMemoryLimitException e) {
                assertThat(driver.isFullyBlocked()).isFalse();
                assertThat(pressure).isEqualTo(Pressure.FIRST_CHUNK_LIMIT);
                assertThat(polls).isOne();
                assertThat(waitPoll).isZero();
                assertThat(output).isEmpty();
                Object loader = read(deleted, "loader");
                int rows = (int) read(loader, "deletedRowsBuilderSize");
                assertThat(rows).isEqualTo(893_000);
                delta = (OrcDeleteDeltaPageSource) read(loader, "currentPageSource");
                assertThat(delta.isFinished()).isFalse();
                assertThat(bytes).isEqualTo(38 * MIB);
                assertThat(reported).isEqualTo(MIB);
                assertThat(task.getMemoryReservation().toBytes()).isEqualTo(MIB);
                assertThat(task.getQueryMemoryReservation().toBytes()).isEqualTo(93 * MIB);
                assertThat(pool.getFreeBytes()).isEqualTo(15 * MIB);
                scanWait = operatorMemoryFuture(driver, 0);
                assertThat(scanWait.isDone()).isTrue();
                assertThat(read(pool, "future")).isNull();
                rejection = e;
                throw e;
            }
            reported = bytes;
        }

        @Override
        public SourcePage getNextSourcePage()
        {
            polls++;
            if (polls == 2 || polls == 3) {
                assertThat(waitPoll).isOne();
                checkCredit(true);
            }
            SourcePage result = source.getNextSourcePage();
            if (polls <= 2) {
                assertThat(result).isNull();
                assertThat(source.isFinished()).isFalse();
                assertThat(source.isBlocked().isDone()).isTrue();
                yields++;
                Object loader = read(deleted, "loader");
                var page = (SourcePage) ((Optional<?>) read(orc, "outstandingPage")).orElseThrow();
                assertThat(page.getRetainedSizeInBytes()).isEqualTo(104);
                if (polls == 1) {
                    rawAtFirstYield = source.getMemoryUsage();
                    assertThat(read(loader, "deletedRowsBuilderSize")).isEqualTo(893_000);
                    delta = (OrcDeleteDeltaPageSource) read(loader, "currentPageSource");
                    scanWait = operatorMemoryFuture(driver, 0);
                    poolWait = (ListenableFuture<?>) read(pool, "future");
                    if (route == Route.STOCK) {
                        assertThat(poolWait).isNotNull().isNotSameAs(scanWait);
                    }
                    else {
                        assertThat(poolWait).isNotNull().isSameAs(scanWait);
                    }
                }
                assertThat(read(loader, "currentPageSource")).isSameAs(delta);
                assertThat(delta.isFinished()).isFalse();
                assertThat(reported).isEqualTo((long) polls * 38 * MIB);
                checkCredit(waitPoll != 0);
            }
            if (polls == 3) {
                assertThat(result).isNotNull();
                assertThat(((Set<?>) read(deleted, "deletedRows")).size()).isEqualTo(2_250_000);
                assertThat(delta.isFinished()).isTrue();
                assertThat(reported).isEqualTo(95 * MIB);
                checkCredit(waitPoll != 0);
            }
            return result;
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
            boolean alreadyClosed = source.isFinished();
            source.close();
            if (rejection != null) {
                // TransformConnectorPageSource closes its delegate on the failed read.
                assertThat(alreadyClosed).isTrue();
                assertThat(scanWait.isDone()).isTrue();
                assertThat(read(pool, "future")).isNull();
                assertThat(delta.isFinished()).isTrue();
            }
        }
    }
}
