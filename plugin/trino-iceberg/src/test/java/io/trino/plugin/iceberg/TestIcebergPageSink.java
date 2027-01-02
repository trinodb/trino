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
package io.trino.plugin.iceberg;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.airlift.concurrent.BoundedExecutor;
import io.airlift.json.JsonCodec;
import io.airlift.slice.Slice;
import io.airlift.testing.TestingTicker;
import io.airlift.units.DataSize;
import io.trino.disk.ControlledDiskSpaceManager;
import io.trino.disk.LocalDiskSpaceManager;
import io.trino.disk.RecordingDiskSpaceManager;
import io.trino.disk.RecordingDiskSpaceManager.Event;
import io.trino.disk.TestingDiskDevice;
import io.trino.disk.TestingReclaimableDiskCache;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.memory.MemoryFileSystemFactory;
import io.trino.operator.FlatHashStrategyCompiler;
import io.trino.operator.GroupByHashPageIndexerFactory;
import io.trino.operator.NullSafeHashCompiler;
import io.trino.parquet.writer.VariantShreddingMode;
import io.trino.plugin.base.metrics.FileFormatDataSourceStats;
import io.trino.plugin.hive.RollbackAction;
import io.trino.plugin.hive.orc.OrcReaderConfig;
import io.trino.plugin.hive.orc.OrcWriterConfig;
import io.trino.plugin.hive.parquet.ParquetReaderConfig;
import io.trino.plugin.hive.parquet.ParquetWriterConfig;
import io.trino.plugin.iceberg.encryption.IcebergEncryptionConfig;
import io.trino.spi.NodeVersion;
import io.trino.spi.Page;
import io.trino.spi.PageIndexerFactory;
import io.trino.spi.PageSorter;
import io.trino.spi.TrinoException;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.SortOrder;
import io.trino.spi.disk.DiskSpaceCacheAccount;
import io.trino.spi.disk.DiskSpaceManager;
import io.trino.spi.type.TypeOperators;
import io.trino.testing.TestingConnectorSession;
import org.apache.iceberg.LocationProviders;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.MetricsConfig;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.IntFunction;
import java.util.stream.Stream;

import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static com.google.common.util.concurrent.Uninterruptibles.awaitUninterruptibly;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.units.DataSize.Unit.BYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.disk.RecordingDiskSpaceManager.Event.CLOSE;
import static io.trino.disk.RecordingDiskSpaceManager.Event.WRITE;
import static io.trino.operator.FlatSortPageSorter.createTestingPageSorter;
import static io.trino.plugin.iceberg.IcebergErrorCode.ICEBERG_WRITER_CLOSE_ERROR;
import static io.trino.plugin.iceberg.IcebergFileFormat.ORC;
import static io.trino.plugin.iceberg.IcebergFileFormat.PARQUET;
import static io.trino.plugin.iceberg.IcebergTestUtils.SESSION;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static java.util.concurrent.CompletableFuture.runAsync;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

@TestInstance(PER_CLASS)
final class TestIcebergPageSink
{
    private static final Schema SCHEMA = new Schema(
            Types.NestedField.optional(1, "part", Types.LongType.get()),
            Types.NestedField.optional(2, "val", Types.LongType.get()));
    private static final Schema VARIANT_SCHEMA = new Schema(
            Types.NestedField.optional(1, "part", Types.LongType.get()),
            Types.NestedField.optional(2, "val", Types.VariantType.get()));
    private static final PartitionSpec PARTITIONED_SPEC = PartitionSpec.builderFor(SCHEMA).identity("part").build();
    private static final List<IcebergColumnHandle> COLUMNS = ImmutableList.of(
            new IcebergColumnHandle(ColumnIdentity.primitiveColumnIdentity(1, "part"), BIGINT, ImmutableList.of(), BIGINT, false, Optional.empty(), ImmutableSet.of()),
            new IcebergColumnHandle(ColumnIdentity.primitiveColumnIdentity(2, "val"), BIGINT, ImmutableList.of(), BIGINT, false, Optional.empty(), ImmutableSet.of()));
    private static final JsonCodec<CommitTaskData> CODEC = JsonCodec.jsonCodec(CommitTaskData.class);
    private static final PageIndexerFactory PAGE_INDEXER_FACTORY = new GroupByHashPageIndexerFactory(
            new FlatHashStrategyCompiler(new TypeOperators(), new NullSafeHashCompiler(new TypeOperators())));
    private static final PageSorter PAGE_SORTER = createTestingPageSorter();
    private final ExecutorService executor = newCachedThreadPool(daemonThreadsNamed("test-iceberg-sink-%s"));
    private final ExecutorService commitExecutor = newCachedThreadPool(daemonThreadsNamed("test-iceberg-commit-%s"));

    @AfterAll
    void tearDown()
    {
        executor.shutdownNow();
        commitExecutor.shutdownNow();
    }

    @Test
    void testParallelAsyncFinish()
            throws Exception
    {
        CountDownLatch allFourCommitting = new CountDownLatch(4);
        CountDownLatch releaseCommits = new CountDownLatch(1);
        FakeWriterFactory factory = new FakeWriterFactory(_ -> new FakeWriter(1000, 500, 250, 77, () -> {
            allFourCommitting.countDown();
            assertThat(awaitUninterruptibly(releaseCommits, 5, SECONDS)).isTrue();
        }));

        try {
            IcebergPageSink sink = createPageSink(PARTITIONED_SPEC, factory, DataSize.of(100, MEGABYTE), ImmutableList.of(), executor);
            assertThat(sink.appendPage(page(new long[] {1, 2, 3, 4})).isDone()).isTrue();
            assertThat(sink.getMemoryUsage()).isEqualTo(4 * 500L);

            CompletableFuture<Collection<Slice>> finishFuture = sink.finish();
            assertThat(finishFuture.isDone()).isFalse();
            assertThat(sink.getMemoryUsage()).isZero();
            assertThat(allFourCommitting.await(5, SECONDS)).isTrue();

            releaseCommits.countDown();
            assertThat(finishFuture.get(5, SECONDS)).hasSize(4);
            assertThat(sink.getCompletedBytes()).isEqualTo(4 * 1000L + 4 * 250L);
            assertThat(sink.getValidationCpuNanos()).isEqualTo(4 * 77L);
            assertThat(sink.getMemoryUsage()).isZero();
        }
        finally {
            releaseCommits.countDown();
        }
    }

    @Test
    void testFilesShareWriteSchema()
    {
        FakeWriterFactory factory = new FakeWriterFactory(_ -> new FakeWriter(500, 250, 50, 12, () -> {}));
        // Each page exceeds the target file size, so the second page starts new files
        IcebergPageSink sink = createPageSink(PARTITIONED_SPEC, factory, DataSize.of(1, BYTE), ImmutableList.of(), directExecutor());
        assertThat(sink.appendPage(page(new long[] {1, 2}))).isCompleted();
        assertThat(sink.appendPage(page(new long[] {1, 2}))).isCompleted();
        assertThat(sink.finish()).isCompleted();

        assertThat(factory.writeSchemas).hasSize(4);
        IcebergWriteSchema writeSchema = factory.writeSchemas.getFirst();
        assertThat(factory.writeSchemas).allSatisfy(schema -> assertThat(schema).isSameAs(writeSchema));

        // Opening another file must reuse the format-specific schema as well.
        assertThat(writeSchema.parquetSchema()).isSameAs(writeSchema.parquetSchema());
        assertThat(writeSchema.parquetPrimitiveTypes()).isSameAs(writeSchema.parquetPrimitiveTypes());
        assertThat(writeSchema.orcTypes()).isSameAs(writeSchema.orcTypes());
        assertThat(writeSchema.fileSchema()).isSameAs(writeSchema.fileSchema());
    }

    @Test
    void testSynchronousFinishMode()
            throws Exception
    {
        FakeWriterFactory factory = new FakeWriterFactory(_ -> new FakeWriter(500, 250, 50, 12, () -> {}));
        IcebergPageSink sink = createPageSink(PARTITIONED_SPEC, factory, DataSize.of(100, MEGABYTE), ImmutableList.of(), directExecutor());
        sink.appendPage(page(new long[] {1, 2}));

        CompletableFuture<Collection<Slice>> finishFuture = sink.finish();
        assertThat(finishFuture.isDone()).isTrue();
        assertThat(finishFuture.get(5, SECONDS)).hasSize(2);
        assertThat(sink.getMemoryUsage()).isZero();
    }

    @Test
    void testSortedTableClosesSynchronouslyOnDriverThread()
            throws Exception
    {
        Thread driverThread = Thread.currentThread();
        AtomicReference<Thread> commitThread = new AtomicReference<>();
        AtomicInteger asyncSubmissions = new AtomicInteger();
        Executor countingAsyncExecutor = task -> {
            asyncSubmissions.incrementAndGet();
            executor.execute(task);
        };
        FakeWriterFactory factory = new FakeWriterFactory(_ -> new FakeWriter(500, 250, 50, 12, () -> commitThread.set(Thread.currentThread())));
        List<TrinoSortField> sortFields = ImmutableList.of(new TrinoSortField(2, "identity", SortOrder.ASC_NULLS_FIRST));

        IcebergPageSink sink = createPageSink(PartitionSpec.unpartitioned(), factory, DataSize.of(100, MEGABYTE), sortFields, countingAsyncExecutor);
        sink.appendPage(page(new long[] {1, 2}));

        CompletableFuture<Collection<Slice>> finishFuture = sink.finish();
        assertThat(finishFuture.isDone()).isTrue();
        assertThat(finishFuture.get(5, SECONDS)).hasSize(1);
        assertThat(commitThread.get()).isSameAs(driverThread);
        assertThat(asyncSubmissions.get()).isZero();
    }

    @Test
    void testAppendPageBlocksWhileSortedWriterWaitsForDiskSpace(@TempDir Path stagingDirectory)
    {
        long diskBytes = DataSize.of(64, MEGABYTE).toBytes();
        TestingDiskDevice device = new TestingDiskDevice(diskBytes);
        TestingReclaimableDiskCache cache = new TestingReclaimableDiskCache(device, diskBytes);
        LocalDiskSpaceManager diskSpaceManager = new LocalDiskSpaceManager(_ -> device, new TestingTicker());
        FakeWriterFactory factory = new FakeWriterFactory(_ -> new FakeWriter(500, 250, 50, 0, () -> {}));
        List<TrinoSortField> sortFields = ImmutableList.of(new TrinoSortField(2, "identity", SortOrder.ASC_NULLS_FIRST));
        try (DiskSpaceCacheAccount _ = diskSpaceManager.createCacheAccount("cache", stagingDirectory, diskBytes, cache)) {
            IcebergPageSink sink = createPageSink(
                    PartitionSpec.unpartitioned(),
                    factory,
                    DataSize.of(100, MEGABYTE),
                    sortFields,
                    executor,
                    SESSION,
                    PARQUET,
                    DataSize.of(1, BYTE),
                    Optional.of(stagingDirectory.toString()),
                    diskSpaceManager);

            CompletableFuture<?> blocked = sink.appendPage(page(new long[] {1, 2}));
            assertThat(blocked).isNotDone();
            assertThat(cache.pendingReclaims()).isEqualTo(1);

            cache.completeReclaims();
            assertThat(blocked).isCompleted();
            sink.abort();
        }
    }

    @Test
    void testFinishWaitsForSortedWriterDiskSpace(@TempDir Path stagingDirectory)
    {
        long diskBytes = DataSize.of(64, MEGABYTE).toBytes();
        TestingDiskDevice device = new TestingDiskDevice(diskBytes);
        TestingReclaimableDiskCache cache = new TestingReclaimableDiskCache(device, diskBytes);
        LocalDiskSpaceManager diskSpaceManager = new LocalDiskSpaceManager(_ -> device, new TestingTicker());
        AtomicReference<String> commitThreadName = new AtomicReference<>();
        FakeWriterFactory factory = new FakeWriterFactory(_ -> new FakeWriter(500, 250, 50, 0, () -> commitThreadName.set(Thread.currentThread().getName())));
        List<TrinoSortField> sortFields = ImmutableList.of(new TrinoSortField(2, "identity", SortOrder.ASC_NULLS_FIRST));
        try (DiskSpaceCacheAccount _ = diskSpaceManager.createCacheAccount("cache", stagingDirectory, diskBytes, cache)) {
            IcebergPageSink sink = createPageSink(
                    SCHEMA,
                    PartitionSpec.unpartitioned(),
                    factory,
                    DataSize.of(100, MEGABYTE),
                    sortFields,
                    executor,
                    commitExecutor,
                    SESSION,
                    PARQUET,
                    DataSize.of(1, BYTE),
                    Optional.of(stagingDirectory.toString()),
                    diskSpaceManager);

            assertThat(sink.appendPage(page(new long[] {1, 2}))).isNotDone();
            cache.completeReclaims();
            assertThat(sink.appendPage(page(new long[] {3, 4}))).isNotDone();

            CompletableFuture<Collection<Slice>> finished = sink.finish();
            assertThat(finished).isNotDone();

            cache.completeReclaims();
            assertThat(finished).succeedsWithin(5, SECONDS)
                    .satisfies(fragments -> assertThat(fragments).hasSize(1));
            assertThat(commitThreadName.get()).startsWith("test-iceberg-commit");
            // One merged append and the commit footer
            assertThat(sink.getCompletedBytes()).isEqualTo(550);
        }
    }

    @Test
    void testFinishClosesOneSortedWriterAtATime(@TempDir Path stagingDirectory)
    {
        RecordingDiskSpaceManager diskSpaceManager = new RecordingDiskSpaceManager();
        FakeWriterFactory factory = new FakeWriterFactory(_ -> new FakeWriter(500, 250, 50, 0, () -> {}));
        List<TrinoSortField> sortFields = ImmutableList.of(new TrinoSortField(2, "identity", SortOrder.ASC_NULLS_FIRST));
        IcebergPageSink sink = createPageSink(
                PARTITIONED_SPEC,
                factory,
                DataSize.of(100, MEGABYTE),
                sortFields,
                executor,
                SESSION,
                PARQUET,
                DataSize.of(1, BYTE),
                Optional.of(stagingDirectory.toString()),
                diskSpaceManager);
        sink.appendPage(page(new long[] {1, 1, 2, 2}));
        sink.appendPage(page(new long[] {1, 1, 2, 2}));
        assertThat(sink.finish()).succeedsWithin(5, SECONDS)
                .satisfies(fragments -> assertThat(fragments).hasSize(2));

        // The second writer writes its last temp file after the first writer released its disk space
        List<Event> events = diskSpaceManager.events();
        assertThat(events.subList(events.indexOf(CLOSE) + 1, events.size()))
                .startsWith(WRITE)
                .containsOnlyOnce(CLOSE)
                .endsWith(CLOSE);
    }

    @Test
    void testAbortWhileFinishWaitsForSortedWriterDiskSpace(@TempDir Path stagingDirectory)
    {
        long diskBytes = DataSize.of(64, MEGABYTE).toBytes();
        TestingDiskDevice device = new TestingDiskDevice(diskBytes);
        TestingReclaimableDiskCache cache = new TestingReclaimableDiskCache(device, diskBytes);
        LocalDiskSpaceManager diskSpaceManager = new LocalDiskSpaceManager(_ -> device, new TestingTicker());
        FakeWriterFactory factory = new FakeWriterFactory(_ -> new FakeWriter(500, 250, 50, 0, () -> {}));
        List<TrinoSortField> sortFields = ImmutableList.of(new TrinoSortField(2, "identity", SortOrder.ASC_NULLS_FIRST));
        try (DiskSpaceCacheAccount _ = diskSpaceManager.createCacheAccount("cache", stagingDirectory, diskBytes, cache)) {
            IcebergPageSink sink = createPageSink(
                    PartitionSpec.unpartitioned(),
                    factory,
                    DataSize.of(100, MEGABYTE),
                    sortFields,
                    executor,
                    SESSION,
                    PARQUET,
                    DataSize.of(1, BYTE),
                    Optional.of(stagingDirectory.toString()),
                    diskSpaceManager);

            assertThat(sink.appendPage(page(new long[] {1, 2}))).isNotDone();
            cache.completeReclaims();
            assertThat(sink.appendPage(page(new long[] {3, 4}))).isNotDone();

            CompletableFuture<Collection<Slice>> finished = sink.finish();
            assertThat(finished).isNotDone();

            sink.abort();
            assertThat(finished).failsWithin(5, SECONDS)
                    .withThrowableOfType(ExecutionException.class)
                    .withCauseInstanceOf(CancellationException.class);
            assertThat(factory.writers.getFirst().writerRollbacks).hasValue(1);
        }
    }

    // Abort during a sorted writer commit that resumed after a disk space wait
    @Test
    void testAbortDuringResumedSortedWriterCommit(@TempDir Path stagingDirectory)
            throws Exception
    {
        ControlledDiskSpaceManager diskSpaceManager = new ControlledDiskSpaceManager();
        CountDownLatch commitStarted = new CountDownLatch(1);
        CountDownLatch releaseCommit = new CountDownLatch(1);
        AtomicReference<String> commitThreadName = new AtomicReference<>();
        FakeWriterFactory factory = new FakeWriterFactory(_ -> new FakeWriter(500, 250, 50, 0, () -> {
            commitThreadName.set(Thread.currentThread().getName());
            commitStarted.countDown();
            assertThat(awaitUninterruptibly(releaseCommit, 5, SECONDS)).isTrue();
        }));
        List<TrinoSortField> sortFields = ImmutableList.of(new TrinoSortField(2, "identity", SortOrder.ASC_NULLS_FIRST));
        IcebergPageSink sink = createPageSink(
                SCHEMA,
                PARTITIONED_SPEC,
                factory,
                DataSize.of(100, MEGABYTE),
                sortFields,
                executor,
                commitExecutor,
                SESSION,
                PARQUET,
                DataSize.of(1, BYTE),
                Optional.of(stagingDirectory.toString()),
                diskSpaceManager);
        try {
            CompletableFuture<?> blocked = sink.appendPage(page(new long[] {1, 1, 2, 2}));
            diskSpaceManager.grantReservations();
            assertThat(blocked).isCompleted();
            assertThat(sink.appendPage(page(new long[] {1, 1, 2, 2}))).isNotDone();
            assertThat(factory.writers).hasSize(2);
            FakeWriter committingWriter = factory.writers.get(0);
            FakeWriter untouchedWriter = factory.writers.get(1);

            CompletableFuture<Collection<Slice>> finished = sink.finish();
            assertThat(finished).isNotDone();
            diskSpaceManager.grantReservations();
            assertThat(commitStarted.await(5, SECONDS)).isTrue();
            assertThat(commitThreadName.get()).startsWith("test-iceberg-commit");
            assertThat(committingWriter.commitCalled).isTrue();

            // The abort returns and rolls back the untouched writer while the first writer commits
            assertThat(runAsync(sink::abort, executor)).succeedsWithin(5, SECONDS);
            assertThat(untouchedWriter.writerRollbacks).hasValue(1);
            assertThat(committingWriter.writerRollbacks).hasValue(0);
            assertThat(committingWriter.committedRollbacks).hasValue(0);
            assertThat(finished).isNotDone();

            releaseCommit.countDown();
            assertThat(finished).failsWithin(5, SECONDS)
                    .withThrowableOfType(ExecutionException.class)
                    .withCauseInstanceOf(CancellationException.class);
            // The committed sorting writer rolls back through its own action, which only removes temporary files
            assertThat(committingWriter.writerRollbacks).hasValue(0);
            assertThat(untouchedWriter.commitCalled).isFalse();
            assertThat(untouchedWriter.writerRollbacks).hasValue(1);
            assertThat(untouchedWriter.committedRollbacks).hasValue(0);
        }
        finally {
            diskSpaceManager.grantReservations();
            releaseCommit.countDown();
        }
    }

    // Abort during a sorted writer flush that resumed after a disk space wait
    @Test
    void testAbortDuringResumedSortedWriterFlush(@TempDir Path stagingDirectory)
            throws Exception
    {
        ControlledDiskSpaceManager diskSpaceManager = new ControlledDiskSpaceManager();
        CountDownLatch flushStarted = new CountDownLatch(1);
        CountDownLatch releaseFlush = new CountDownLatch(1);
        AtomicReference<String> flushThreadName = new AtomicReference<>();
        FakeWriterFactory factory = new FakeWriterFactory(_ -> new FakeWriter(500, 250, 50, 0, () -> {}));
        List<TrinoSortField> sortFields = ImmutableList.of(new TrinoSortField(2, "identity", SortOrder.ASC_NULLS_FIRST));
        IcebergPageSink sink = createPageSink(
                SCHEMA,
                PARTITIONED_SPEC,
                factory,
                DataSize.of(100, MEGABYTE),
                sortFields,
                executor,
                commitExecutor,
                SESSION,
                PARQUET,
                DataSize.of(1, BYTE),
                Optional.of(stagingDirectory.toString()),
                diskSpaceManager);
        try {
            CompletableFuture<?> blocked = sink.appendPage(page(new long[] {1, 1, 2, 2}));
            diskSpaceManager.grantReservations();
            assertThat(blocked).isCompleted();
            assertThat(sink.appendPage(page(new long[] {1, 1, 2, 2}))).isNotDone();
            assertThat(factory.writers).hasSize(2);
            FakeWriter flushingWriter = factory.writers.get(0);
            FakeWriter untouchedWriter = factory.writers.get(1);

            CompletableFuture<Collection<Slice>> finished = sink.finish();
            assertThat(finished).isNotDone();
            diskSpaceManager.onWrittenBytesAdded(_ -> {
                if (flushThreadName.compareAndSet(null, Thread.currentThread().getName())) {
                    flushStarted.countDown();
                    assertThat(awaitUninterruptibly(releaseFlush, 5, SECONDS)).isTrue();
                }
            });
            diskSpaceManager.grantReservations();
            assertThat(flushStarted.await(5, SECONDS)).isTrue();
            assertThat(flushThreadName.get()).startsWith("test-iceberg-commit");

            // The abort returns and rolls back the untouched writer while the first writer flushes
            assertThat(runAsync(sink::abort, executor)).succeedsWithin(5, SECONDS);
            assertThat(untouchedWriter.writerRollbacks).hasValue(1);
            assertThat(flushingWriter.writerRollbacks).hasValue(0);
            assertThat(countFiles(stagingDirectory)).isPositive();
            assertThat(finished).isNotDone();

            releaseFlush.countDown();
            assertThat(finished).failsWithin(5, SECONDS)
                    .withThrowableOfType(ExecutionException.class)
                    .withCauseInstanceOf(CancellationException.class);
            assertThat(flushingWriter.commitCalled).isFalse();
            assertThat(flushingWriter.writerRollbacks).hasValue(1);
            assertThat(untouchedWriter.commitCalled).isFalse();
            assertThat(untouchedWriter.writerRollbacks).hasValue(1);
            assertThat(diskSpaceManager.accounts()).allSatisfy(account -> assertThat(account.closeCount()).isEqualTo(1));
            assertThat(countFiles(stagingDirectory)).isZero();
        }
        finally {
            diskSpaceManager.grantReservations();
            releaseFlush.countDown();
        }
    }

    private static long countFiles(Path directory)
            throws IOException
    {
        try (Stream<Path> files = Files.walk(directory)) {
            return files.filter(Files::isRegularFile).count();
        }
    }

    @Test
    void testValidatedOrcClosesSynchronouslyOnDriverThread()
            throws Exception
    {
        Thread driverThread = Thread.currentThread();
        AtomicReference<Thread> commitThread = new AtomicReference<>();
        AtomicInteger asyncSubmissions = new AtomicInteger();
        Executor countingAsyncExecutor = task -> {
            asyncSubmissions.incrementAndGet();
            executor.execute(task);
        };
        ConnectorSession validatedOrcSession = TestingConnectorSession.builder()
                .setPropertyMetadata(new IcebergSessionProperties(
                        new IcebergConfig(),
                        new IcebergEncryptionConfig(),
                        new OrcReaderConfig(),
                        new OrcWriterConfig().setValidationPercentage(50.0),
                        new ParquetReaderConfig(),
                        new ParquetWriterConfig()).getSessionProperties())
                .build();
        FakeWriterFactory factory = new FakeWriterFactory(_ -> new FakeWriter(500, 250, 50, 12, () -> commitThread.set(Thread.currentThread())));

        IcebergPageSink sink = createPageSink(PartitionSpec.unpartitioned(), factory, DataSize.of(100, MEGABYTE), ImmutableList.of(), countingAsyncExecutor, validatedOrcSession, ORC);
        sink.appendPage(page(new long[] {1, 2}));

        CompletableFuture<Collection<Slice>> finishFuture = sink.finish();
        assertThat(finishFuture.isDone()).isTrue();
        assertThat(finishFuture.get(5, SECONDS)).hasSize(1);
        assertThat(commitThread.get()).isSameAs(driverThread);
        assertThat(asyncSubmissions.get()).isZero();
    }

    @Test
    void testChosenVariantShreddingClosesSynchronouslyOnDriverThread()
    {
        // Choosing the columns takes much memory and CPU time when the file is closed
        assertThat(closesSynchronously(VARIANT_SCHEMA, VariantShreddingMode.AUTO)).isTrue();
        assertThat(closesSynchronously(VARIANT_SCHEMA, VariantShreddingMode.PRESERVE)).isFalse();
        assertThat(closesSynchronously(VARIANT_SCHEMA, VariantShreddingMode.DISABLED)).isFalse();
        assertThat(closesSynchronously(SCHEMA, VariantShreddingMode.AUTO)).isFalse();
    }

    private static boolean closesSynchronously(Schema schema, VariantShreddingMode mode)
    {
        AtomicInteger asyncSubmissions = new AtomicInteger();
        Executor countingAsyncExecutor = task -> {
            asyncSubmissions.incrementAndGet();
            task.run();
        };
        ConnectorSession session = TestingConnectorSession.builder()
                .setPropertyMetadata(new IcebergSessionProperties(
                        new IcebergConfig(),
                        new IcebergEncryptionConfig(),
                        new OrcReaderConfig(),
                        new OrcWriterConfig(),
                        new ParquetReaderConfig(),
                        new ParquetWriterConfig()).getSessionProperties())
                .setPropertyValues(ImmutableMap.of("parquet_variant_shredding_mode", mode.name()))
                .build();
        FakeWriterFactory factory = new FakeWriterFactory(_ -> new FakeWriter(500, 250, 50, 12, () -> {}));

        IcebergPageSink sink = createPageSink(schema, PartitionSpec.unpartitioned(), factory, DataSize.of(100, MEGABYTE), ImmutableList.of(), countingAsyncExecutor, session, PARQUET);
        sink.appendPage(page(new long[] {1, 2}));
        assertThat(sink.finish()).isCompleted();
        return asyncSubmissions.get() == 0;
    }

    @Test
    void testPartialFailureDuringFinishRollsBackAllWriters()
            throws Exception
    {
        CountDownLatch writer0Started = new CountDownLatch(1);
        CountDownLatch writer1Started = new CountDownLatch(1);
        CountDownLatch releaseWriter0 = new CountDownLatch(1);
        CountDownLatch releaseWriter1 = new CountDownLatch(1);
        CountDownLatch writer1TaskFinished = new CountDownLatch(1);
        FakeWriterFactory factory = new FakeWriterFactory(index -> new FakeWriter(1000, 500, 100, 0, () -> {
            if (index == 0) {
                writer0Started.countDown();
                assertThat(awaitUninterruptibly(releaseWriter0, 5, SECONDS)).isTrue();
            }
            else if (index == 1) {
                writer1Started.countDown();
                assertThat(awaitUninterruptibly(releaseWriter1, 5, SECONDS)).isTrue();
                throw new TrinoException(ICEBERG_WRITER_CLOSE_ERROR, "Simulated commit failure");
            }
        }));

        BoundedExecutor boundedExecutor = new BoundedExecutor(executor, 2);
        AtomicInteger submittedTasks = new AtomicInteger();
        Executor trackingExecutor = task -> {
            int taskIndex = submittedTasks.getAndIncrement();
            boundedExecutor.execute(() -> {
                try {
                    task.run();
                }
                finally {
                    if (taskIndex == 1) {
                        writer1TaskFinished.countDown();
                    }
                }
            });
        };

        try {
            IcebergPageSink sink = createPageSink(PARTITIONED_SPEC, factory, DataSize.of(100, MEGABYTE), ImmutableList.of(), trackingExecutor);
            sink.appendPage(page(new long[] {1, 2, 3, 4}));
            CompletableFuture<Collection<Slice>> finishFuture = sink.finish();
            assertThat(writer0Started.await(5, SECONDS)).isTrue();
            assertThat(writer1Started.await(5, SECONDS)).isTrue();

            // Let writer 1 fail and claim queued writers 2 and 3 before releasing writer 0
            releaseWriter1.countDown();
            assertThat(writer1TaskFinished.await(5, SECONDS)).isTrue();
            releaseWriter0.countDown();

            assertThatThrownBy(() -> finishFuture.get(5, SECONDS))
                    .isInstanceOf(ExecutionException.class)
                    .hasCauseInstanceOf(TrinoException.class)
                    .hasMessageContaining("Simulated commit failure");

            sink.abort();
            List<FakeWriter> writers = factory.writers;
            assertThat(writers.get(0).committedRollbacks.get()).isEqualTo(1);
            assertThat(writers.get(1).writerRollbacks.get()).isEqualTo(1);
            assertThat(writers.get(2).commitCalled.get()).isFalse();
            assertThat(writers.get(2).writerRollbacks.get()).isEqualTo(1);
            assertThat(writers.get(3).commitCalled.get()).isFalse();
            assertThat(writers.get(3).writerRollbacks.get()).isEqualTo(1);
        }
        finally {
            releaseWriter0.countDown();
            releaseWriter1.countDown();
        }
    }

    @Test
    void testFailureDuringFinishFailsFastWithoutWaitingForQueuedCloses()
            throws Exception
    {
        CountDownLatch releaseWriter0 = new CountDownLatch(1);
        FakeWriterFactory factory = new FakeWriterFactory(index -> new FakeWriter(1000, 500, 100, 0, () -> {
            if (index == 0) {
                assertThat(awaitUninterruptibly(releaseWriter0, 5, SECONDS)).isTrue();
                throw new TrinoException(ICEBERG_WRITER_CLOSE_ERROR, "Simulated commit failure");
            }
        }));

        // Run only task 0; keep task 1 parked indefinitely to simulate a backed-up shared queue
        AtomicInteger submissions = new AtomicInteger();
        AtomicReference<Runnable> parkedTask = new AtomicReference<>();
        Executor partiallyDrainingExecutor = task -> {
            if (submissions.getAndIncrement() == 0) {
                executor.execute(task);
            }
            else {
                parkedTask.set(task);
            }
        };

        try {
            IcebergPageSink sink = createPageSink(PARTITIONED_SPEC, factory, DataSize.of(100, MEGABYTE), ImmutableList.of(), partiallyDrainingExecutor);
            sink.appendPage(page(new long[] {1, 2}));
            CompletableFuture<Collection<Slice>> finishFuture = sink.finish();
            assertThat(parkedTask.get()).isNotNull();

            // Failing writer 0 claims queued writer 1 immediately so finish() fails without waiting for the queue
            releaseWriter0.countDown();
            assertThatThrownBy(() -> finishFuture.get(5, SECONDS))
                    .isInstanceOf(ExecutionException.class)
                    .hasCauseInstanceOf(TrinoException.class)
                    .hasMessageContaining("Simulated commit failure");

            sink.abort();
            List<FakeWriter> writers = factory.writers;
            assertThat(writers.get(0).writerRollbacks.get()).isEqualTo(1);
            assertThat(writers.get(1).commitCalled.get()).isFalse();
            assertThat(writers.get(1).writerRollbacks.get()).isEqualTo(1);

            // Even if the parked runnable runs later, writer 1 was already claimed and does not commit or double-rollback
            parkedTask.get().run();
            assertThat(writers.get(1).commitCalled.get()).isFalse();
            assertThat(writers.get(1).writerRollbacks.get()).isEqualTo(1);
        }
        finally {
            releaseWriter0.countDown();
        }
    }

    @Test
    void testFailureBeforeRemainingWritersSubmittedSkipsSubmittingThem()
    {
        FakeWriterFactory factory = new FakeWriterFactory(index -> new FakeWriter(1000, 500, 100, 0, () -> {
            if (index == 0) {
                throw new TrinoException(ICEBERG_WRITER_CLOSE_ERROR, "Simulated commit failure");
            }
        }));

        // Run task 0 synchronously so it fails before finish() calls startClose() for writer 1
        AtomicInteger submissions = new AtomicInteger();
        Executor failFastCheckExecutor = task -> {
            if (submissions.getAndIncrement() == 0) {
                task.run();
                return;
            }
            throw new AssertionError("Should not submit writer 1 after writer 0 already failed");
        };

        IcebergPageSink sink = createPageSink(PARTITIONED_SPEC, factory, DataSize.of(100, MEGABYTE), ImmutableList.of(), failFastCheckExecutor);
        sink.appendPage(page(new long[] {1, 2}));
        CompletableFuture<Collection<Slice>> finishFuture = sink.finish();

        assertThat(submissions.get()).isEqualTo(1);
        assertThatThrownBy(() -> finishFuture.get(5, SECONDS))
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(TrinoException.class)
                .hasMessageContaining("Simulated commit failure");

        sink.abort();
        List<FakeWriter> writers = factory.writers;
        assertThat(writers.get(0).writerRollbacks.get()).isEqualTo(1);
        assertThat(writers.get(1).commitCalled.get()).isFalse();
        assertThat(writers.get(1).writerRollbacks.get()).isEqualTo(1);
    }

    @Test
    void testPostCommitMetricsFailureKeepsFullWriterRollback()
    {
        FakeWriterFactory factory = new FakeWriterFactory(_ -> new FakeWriter(500, 250, 50, 0, () -> {}, () -> {}, true));
        IcebergPageSink sink = createPageSink(PartitionSpec.unpartitioned(), factory, DataSize.of(100, MEGABYTE), ImmutableList.of(), executor);
        sink.appendPage(page(new long[] {1}));

        CompletableFuture<Collection<Slice>> finishFuture = sink.finish();
        assertThatThrownBy(() -> finishFuture.get(5, SECONDS))
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(IllegalStateException.class)
                .hasMessageContaining("metrics failure");

        sink.abort();
        FakeWriter writer = factory.writers.getFirst();
        assertThat(writer.commitCalled.get()).isTrue();
        assertThat(writer.committedRollbacks.get()).isZero();
        assertThat(writer.writerRollbacks.get()).isEqualTo(1);
    }

    @Test
    void testAbortWhileFinishInProgressReturnsImmediatelyAndSelfRollsBack()
            throws Exception
    {
        CountDownLatch firstTwoStarted = new CountDownLatch(2);
        CountDownLatch releaseCommits = new CountDownLatch(1);
        CountDownLatch committingRolledBack = new CountDownLatch(2);
        FakeWriterFactory factory = new FakeWriterFactory(_ -> new FakeWriter(
                1000,
                500,
                100,
                0,
                () -> {
                    firstTwoStarted.countDown();
                    assertThat(awaitUninterruptibly(releaseCommits, 5, SECONDS)).isTrue();
                },
                committingRolledBack::countDown,
                false));

        try {
            IcebergPageSink sink = createPageSink(PARTITIONED_SPEC, factory, DataSize.of(100, MEGABYTE), ImmutableList.of(), new BoundedExecutor(executor, 2));
            sink.appendPage(page(new long[] {1, 2, 3, 4}));
            CompletableFuture<Collection<Slice>> finishFuture = sink.finish();
            assertThat(firstTwoStarted.await(5, SECONDS)).isTrue();

            // abort() must return immediately without waiting for committing writers 0 and 1,
            // roll back queued writers 2 and 3 right away, and unblock finishFuture with cancellation
            sink.abort();
            assertThat(finishFuture.isDone()).isTrue();
            assertThatThrownBy(() -> finishFuture.get(5, SECONDS))
                    .isInstanceOf(ExecutionException.class)
                    .hasCauseInstanceOf(CancellationException.class)
                    .hasMessageContaining("Page sink aborted");

            List<FakeWriter> writers = factory.writers;
            assertThat(writers.get(0).committedRollbacks.get()).isZero();
            assertThat(writers.get(1).committedRollbacks.get()).isZero();
            assertThat(writers.get(2).commitCalled.get()).isFalse();
            assertThat(writers.get(2).writerRollbacks.get()).isEqualTo(1);
            assertThat(writers.get(3).commitCalled.get()).isFalse();
            assertThat(writers.get(3).writerRollbacks.get()).isEqualTo(1);

            // Releasing committing writers lets each close task run its own rollback once it sees sinkAborted
            releaseCommits.countDown();
            assertThat(committingRolledBack.await(5, SECONDS)).isTrue();
            assertThat(writers.get(0).committedRollbacks.get()).isEqualTo(1);
            assertThat(writers.get(1).committedRollbacks.get()).isEqualTo(1);
            assertThat(writers.get(2).commitCalled.get()).isFalse();
            assertThat(writers.get(2).writerRollbacks.get()).isEqualTo(1);
            assertThat(writers.get(3).commitCalled.get()).isFalse();
            assertThat(writers.get(3).writerRollbacks.get()).isEqualTo(1);
        }
        finally {
            releaseCommits.countDown();
        }
    }

    @Test
    void testFinishAfterAbortFailsEvenWithoutClosingWriters()
    {
        FakeWriterFactory factory = new FakeWriterFactory(_ -> new FakeWriter(500, 250, 50, 0, () -> {}));
        IcebergPageSink sink = createPageSink(PARTITIONED_SPEC, factory, DataSize.of(100, MEGABYTE), ImmutableList.of(), executor);
        sink.abort();

        CompletableFuture<Collection<Slice>> finishFuture = sink.finish();
        assertThatThrownBy(() -> finishFuture.get(5, SECONDS))
                .isInstanceOf(CancellationException.class)
                .hasRootCauseMessage("Page sink aborted");
    }

    private static IcebergPageSink createPageSink(
            PartitionSpec spec,
            IcebergFileWriterFactory writerFactory,
            DataSize targetMaxFileSize,
            List<TrinoSortField> sortFields,
            Executor writerCloseExecutor)
    {
        return createPageSink(spec, writerFactory, targetMaxFileSize, sortFields, writerCloseExecutor, SESSION, PARQUET);
    }

    private static IcebergPageSink createPageSink(
            PartitionSpec spec,
            IcebergFileWriterFactory writerFactory,
            DataSize targetMaxFileSize,
            List<TrinoSortField> sortFields,
            Executor writerCloseExecutor,
            ConnectorSession session,
            IcebergFileFormat fileFormat)
    {
        return createPageSink(SCHEMA, spec, writerFactory, targetMaxFileSize, sortFields, writerCloseExecutor, session, fileFormat);
    }

    private static IcebergPageSink createPageSink(
            Schema schema,
            PartitionSpec spec,
            IcebergFileWriterFactory writerFactory,
            DataSize targetMaxFileSize,
            List<TrinoSortField> sortFields,
            Executor writerCloseExecutor,
            ConnectorSession session,
            IcebergFileFormat fileFormat)
    {
        return createPageSink(schema, spec, writerFactory, targetMaxFileSize, sortFields, writerCloseExecutor, writerCloseExecutor, session, fileFormat, DataSize.of(16, MEGABYTE), Optional.empty(), DiskSpaceManager.NO_OP);
    }

    private static IcebergPageSink createPageSink(
            PartitionSpec spec,
            IcebergFileWriterFactory writerFactory,
            DataSize targetMaxFileSize,
            List<TrinoSortField> sortFields,
            Executor writerCloseExecutor,
            ConnectorSession session,
            IcebergFileFormat fileFormat,
            DataSize sortingFileWriterBufferSize,
            Optional<String> sortedWritingLocalStagingPath,
            DiskSpaceManager diskSpaceManager)
    {
        return createPageSink(
                SCHEMA,
                spec,
                writerFactory,
                targetMaxFileSize,
                sortFields,
                writerCloseExecutor,
                writerCloseExecutor,
                session,
                fileFormat,
                sortingFileWriterBufferSize,
                sortedWritingLocalStagingPath,
                diskSpaceManager);
    }

    private static IcebergPageSink createPageSink(
            Schema schema,
            PartitionSpec spec,
            IcebergFileWriterFactory writerFactory,
            DataSize targetMaxFileSize,
            List<TrinoSortField> sortFields,
            Executor writerCloseExecutor,
            Executor writerCommitExecutor,
            ConnectorSession session,
            IcebergFileFormat fileFormat,
            DataSize sortingFileWriterBufferSize,
            Optional<String> sortedWritingLocalStagingPath,
            DiskSpaceManager diskSpaceManager)
    {
        return new IcebergPageSink(
                schema,
                spec,
                LocationProviders.locationsFor("memory:///table", ImmutableMap.of()),
                new DefaultIcebergFileNameProvider(),
                writerFactory,
                PAGE_INDEXER_FACTORY,
                new MemoryFileSystemFactory().create(session),
                COLUMNS,
                CODEC,
                session,
                fileFormat,
                ImmutableMap.of(),
                100,
                sortFields,
                sortFields.isEmpty() ? 0 : 1,
                targetMaxFileSize,
                sortingFileWriterBufferSize,
                10,
                sortedWritingLocalStagingPath,
                TESTING_TYPE_MANAGER,
                PAGE_SORTER,
                diskSpaceManager,
                writerCloseExecutor,
                writerCommitExecutor);
    }

    private static Page page(long[] parts)
    {
        BlockBuilder partBuilder = BIGINT.createFixedSizeBlockBuilder(parts.length);
        BlockBuilder valueBuilder = BIGINT.createFixedSizeBlockBuilder(parts.length);
        for (long part : parts) {
            BIGINT.writeLong(partBuilder, part);
            BIGINT.writeLong(valueBuilder, part * 10);
        }
        return new Page(partBuilder.build(), valueBuilder.build());
    }

    private static final class FakeWriterFactory
            extends IcebergFileWriterFactory
    {
        private final IntFunction<FakeWriter> writerSupplier;
        private final AtomicInteger nextIndex = new AtomicInteger();
        final List<FakeWriter> writers = new CopyOnWriteArrayList<>();
        final List<IcebergWriteSchema> writeSchemas = new CopyOnWriteArrayList<>();

        private FakeWriterFactory(IntFunction<FakeWriter> writerSupplier)
        {
            super(TESTING_TYPE_MANAGER, new NodeVersion("test"), new FileFormatDataSourceStats(), new IcebergConfig(), new OrcReaderConfig(), new OrcWriterConfig(), new ParquetWriterConfig());
            this.writerSupplier = writerSupplier;
        }

        @Override
        public IcebergFileWriter createDataFileWriter(
                TrinoFileSystem fileSystem,
                Location path,
                IcebergWriteSchema schema,
                ConnectorSession session,
                IcebergFileFormat format,
                MetricsConfig metrics,
                Map<String, String> properties)
        {
            FakeWriter writer = writerSupplier.apply(nextIndex.getAndIncrement());
            writers.add(writer);
            writeSchemas.add(schema);
            return writer;
        }
    }

    private static final class FakeWriter
            implements IcebergFileWriter
    {
        private final long bytesPerAppend;
        private final long commitFooterBytes;
        private final long validationNanosOnCommit;
        private final Runnable onCommit;
        private final Runnable onCommittedRollback;
        private final boolean failOnMetrics;
        private final AtomicLong writtenBytes = new AtomicLong();
        private final AtomicLong memoryUsage;
        private final AtomicLong validationCpuNanos = new AtomicLong();
        final AtomicBoolean commitCalled = new AtomicBoolean();
        final AtomicInteger committedRollbacks = new AtomicInteger();
        final AtomicInteger writerRollbacks = new AtomicInteger();

        private FakeWriter(long bytesPerAppend, long initialMemory, long commitFooterBytes, long validationNanosOnCommit, Runnable onCommit)
        {
            this(bytesPerAppend, initialMemory, commitFooterBytes, validationNanosOnCommit, onCommit, () -> {}, false);
        }

        private FakeWriter(
                long bytesPerAppend,
                long initialMemory,
                long commitFooterBytes,
                long validationNanosOnCommit,
                Runnable onCommit,
                Runnable onCommittedRollback,
                boolean failOnMetrics)
        {
            this.bytesPerAppend = bytesPerAppend;
            this.commitFooterBytes = commitFooterBytes;
            this.validationNanosOnCommit = validationNanosOnCommit;
            this.onCommit = onCommit;
            this.onCommittedRollback = onCommittedRollback;
            this.failOnMetrics = failOnMetrics;
            this.memoryUsage = new AtomicLong(initialMemory);
        }

        @Override
        public FileMetrics getFileMetrics()
        {
            if (failOnMetrics) {
                throw new IllegalStateException("metrics failure");
            }
            return new FileMetrics(new Metrics(1L, null, null, null, null, null, null), Optional.empty());
        }

        @Override
        public long getWrittenBytes()
        {
            return writtenBytes.get();
        }

        @Override
        public long getMemoryUsage()
        {
            return memoryUsage.get();
        }

        @Override
        public void appendRows(Page dataPage)
        {
            writtenBytes.addAndGet(bytesPerAppend);
        }

        @Override
        public RollbackAction commit()
        {
            commitCalled.set(true);
            onCommit.run();
            writtenBytes.addAndGet(commitFooterBytes);
            validationCpuNanos.addAndGet(validationNanosOnCommit);
            memoryUsage.set(0);
            return () -> {
                committedRollbacks.incrementAndGet();
                onCommittedRollback.run();
            };
        }

        @Override
        public void rollback()
        {
            writerRollbacks.incrementAndGet();
            memoryUsage.set(0);
        }

        @Override
        public long getValidationCpuNanos()
        {
            return validationCpuNanos.get();
        }
    }
}
