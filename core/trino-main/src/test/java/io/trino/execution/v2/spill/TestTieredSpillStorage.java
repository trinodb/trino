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
import com.google.common.collect.ImmutableSet;
import com.google.common.util.concurrent.ListenableFuture;
import com.sun.management.ThreadMXBean;
import io.airlift.json.JsonCodec;
import io.airlift.json.JsonCodecFactory;
import io.airlift.json.JsonMapperProvider;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.airlift.slice.XxHash64;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.trino.disk.TestingReclaimableDiskCache;
import io.trino.execution.buffer.OutputBufferSpill;
import io.trino.execution.buffer.OutputBufferStateMachine;
import io.trino.execution.buffer.PageSerializer;
import io.trino.execution.buffer.PagesSerdeFactory;
import io.trino.execution.buffer.PipelinedOutputBuffers;
import io.trino.execution.buffer.PipelinedOutputBuffers.OutputBufferId;
import io.trino.execution.buffer.SpillableMultiConsumerOutputBuffer;
import io.trino.execution.buffer.SpillableMultiConsumerOutputBuffer.PartitionPages;
import io.trino.execution.buffer.SpillableMultiConsumerOutputBuffer.PublishedSegment;
import io.trino.execution.v2.ExecutionContext;
import io.trino.execution.v2.memory.MaintenanceHeadroom;
import io.trino.execution.v2.spill.SpillRunHints.DurabilityMode;
import io.trino.execution.v2.spill.SpillRunHints.ReadPattern;
import io.trino.execution.v2.spill.SpillSegmentStore.SpilledSegment;
import io.trino.execution.v2.spill.SpillStorage.AttachMode;
import io.trino.execution.v2.spill.TestingSpillObjectStore.Hold;
import io.trino.execution.v2.spill.TestingSpillObjectStore.Operation;
import io.trino.execution.v2.spill.TestingSpillObjectStore.Read;
import io.trino.operator.TaskContext;
import io.trino.plugin.base.util.Lazy;
import io.trino.server.SliceSerialization.SliceDeserializer;
import io.trino.server.SliceSerialization.SliceSerializer;
import io.trino.spi.Page;
import io.trino.spi.QueryId;
import io.trino.spi.block.VariableWidthBlock;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.BrokenBarrierException;
import java.util.concurrent.Callable;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterables.getOnlyElement;
import static com.google.common.io.MoreFiles.listFiles;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static com.google.common.util.concurrent.MoreExecutors.newDirectExecutorService;
import static com.google.common.util.concurrent.Uninterruptibles.awaitUninterruptibly;
import static com.google.common.util.concurrent.Uninterruptibles.sleepUninterruptibly;
import static io.airlift.concurrent.MoreFutures.getFutureValue;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.slice.Slices.utf8Slice;
import static io.airlift.units.DataSize.Unit.GIGABYTE;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.execution.buffer.CompressionCodec.LZ4;
import static io.trino.execution.buffer.CompressionCodec.NONE;
import static io.trino.execution.buffer.PagesSerdeFactory.SERIALIZED_PAGE_DEFAULT_BLOCK_SIZE_IN_BYTES;
import static io.trino.execution.buffer.PagesSerdes.createSpillingPagesSerdeFactory;
import static io.trino.execution.buffer.PipelinedOutputBuffers.BufferType.PARTITIONED;
import static io.trino.execution.v2.spill.SpillRunHints.DurabilityMode.EAGER_REMOTE;
import static io.trino.execution.v2.spill.SpillRunHints.DurabilityMode.LOCAL_FIRST;
import static io.trino.execution.v2.spill.SpillRunHints.ReadPattern.MULTI_READ;
import static io.trino.execution.v2.spill.SpillRunHints.ReadPattern.READ_ONCE;
import static io.trino.execution.v2.spill.TestLocalSpillStorage.TYPES;
import static io.trino.execution.v2.spill.TestLocalSpillStorage.readAll;
import static io.trino.execution.v2.spill.TestLocalSpillStorage.readRange;
import static io.trino.execution.v2.spill.TestLocalSpillStorage.typesPage;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.metadata.InternalBlockEncodingSerde.TESTING_BLOCK_ENCODING_SERDE;
import static io.trino.operator.PageAssertions.assertPagesEqual;
import static io.trino.spi.StandardErrorCode.CORRUPT_PAGE;
import static io.trino.spi.StandardErrorCode.EXCEEDED_SPILL_LIMIT;
import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static io.trino.spi.StandardErrorCode.SERVER_SHUTTING_DOWN;
import static io.trino.testing.assertions.Assert.assertEventually;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static io.trino.util.Ciphers.createRandomAesEncryptionKey;
import static java.lang.Math.ceilDiv;
import static java.lang.Math.min;
import static java.util.concurrent.Executors.newFixedThreadPool;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestTieredSpillStorage
        extends AbstractTestTieredSpill
{
    private enum Placement
    {
        LOCAL,
        EVICTED,
        SMALL_DIRECT,
        BUNDLED,
        LARGE_DIRECT,
        UNHEALTHY_DISK,
        MOVED_MID_WRITE,
        DISK_FULL_MID_WRITE,
        DISK_FAILED_MID_WRITE,
        ATTACHED,
    }

    @ParameterizedTest
    @EnumSource
    void testReadsBackTheSameFromAnywhere(Placement placement)
            throws Exception
    {
        TieredSpillStorage storage = switch (placement) {
            case SMALL_DIRECT, BUNDLED, LARGE_DIRECT -> storage(noDisk, LZ4);
            default -> storage(diskManager, LZ4);
        };
        DataSize queryMaxSpill = placement == Placement.MOVED_MID_WRITE ? DataSize.of(100, KILOBYTE) : DataSize.of(1, GIGABYTE);
        ExecutionContext writeContext = context(task(queryMaxSpill));
        ExecutionContext context = writeContext;
        if (placement == Placement.UNHEALTHY_DISK) {
            Files.delete(spillPath);
        }

        if (placement == Placement.DISK_FULL_MID_WRITE) {
            disk.setTotal(100 * KB);
        }
        if (placement == Placement.DISK_FAILED_MID_WRITE) {
            // Too little to reserve ahead, so every page asks the disk.
            disk.setTotal(900 * KB);
        }
        ticker.increment(1, SECONDS);
        boolean small = placement == Placement.SMALL_DIRECT || placement == Placement.BUNDLED;
        long neighborBytes = 0;
        if (placement == Placement.BUNDLED) {
            neighborBytes = writeRun(storage, context, 1, 10 * KB).diskBytes();
        }

        List<Page> pages = new ArrayList<>();
        List<Long> offsets = new ArrayList<>();
        SpillRunHandle run;
        long pageRows = small ? 100 : 300;
        try (SpillRunWriter writer = storage.createRun(TYPES, SMALL_BUFFERS, context)) {
            for (int i = 0; i < (small ? 2 : 8); i++) {
                Page page = typesPage(LongStream.range(i * pageRows, (i + 1) * pageRows).toArray());
                offsets.add(writer.writtenDiskBytes());
                if (placement == Placement.DISK_FAILED_MID_WRITE && i == 2) {
                    disk.setUnreadable(true);
                    ticker.increment(1, SECONDS);
                }
                writer.append(page);
                pages.add(page);
            }
            run = writer.seal();
            offsets.add(run.diskBytes());
        }
        if (placement == Placement.UNHEALTHY_DISK) {
            Files.createDirectory(spillPath);
        }
        if (placement == Placement.DISK_FAILED_MID_WRITE) {
            disk.setUnreadable(false);
            ticker.increment(1, SECONDS);
        }
        if (placement == Placement.EVICTED) {
            fillDisk();
        }

        TieredSpillStorage reader = storage;
        SpillRunHandle readRun = run;
        if (placement == Placement.ATTACHED) {
            SpillRunDescriptor descriptor = storage.publishRun(run, context);
            // The original task ends before the run is read elsewhere.
            storage.deleteTaskRuns(context.taskId());
            reader = storage(noDisk, NONE);
            context = context(task());
            readRun = reader.attachRun(descriptor, TYPES, context.taskId(), AttachMode.EXCLUSIVE);
        }

        long maxFrameBytes = IntStream.range(0, pages.size()).mapToLong(i -> offsets.get(i + 1) - offsets.get(i)).max().orElseThrow();
        assertThat(readRun.maxFrameBytes()).isEqualTo(maxFrameBytes);

        if (small) {
            // The run stays in memory until someone needs it.
            assertThat(store.usedKeys()).isEmpty();
            assertThat(storage.getWriteBufferBytes()).isEqualTo(neighborBytes + run.diskBytes());
            reader.openRun(readRun, TYPES, SMALL_BUFFERS, context).close();
            assertThat(storage.getWriteBufferBytes()).isZero();
        }

        boolean remote = placement != Placement.LOCAL;
        assertThat(reader.isRemote(readRun)).isEqualTo(remote);
        assertThat(listFiles(spillPath)).hasSize(remote ? 0 : 1);
        assertThat(spillSpace.getCurrentBytes()).isEqualTo(remote ? 0 : run.diskBytes());
        // What was reserved ahead is free again.
        assertThat(disks.headroomBytes()).isEqualTo(disk.totalBytes() - spillSpace.getCurrentBytes());
        if (remote) {
            Map.Entry<String, byte[]> object = getOnlyElement(store.objects().entrySet());
            assertThat(object.getValue()).hasSize((int) (neighborBytes + run.diskBytes()));
            String[] key = object.getKey().split("/");
            assertThat(key).hasSize(4);
            String objectId = key[3].substring(0, key[3].length() - ".bin".length());
            assertThat(key[0]).isEqualTo("%04x".formatted(XxHash64.hash(utf8Slice(QUERY_ID + ":" + objectId)) & 0xFFFF));
            assertThat(key[1]).isEqualTo("test-cluster");
            assertThat(key[2]).isEqualTo(QUERY_ID.toString());
        }
        assertThat(storage.getRemoteSpillSpace().getCurrentBytes()).isEqualTo(remote && placement != Placement.ATTACHED ? neighborBytes + run.diskBytes() : 0);
        assertThat(storage.getStats().getRunsMovedMidWrite().getTotalCount()).isEqualTo(switch (placement) {
            case LOCAL, EVICTED, SMALL_DIRECT, BUNDLED, LARGE_DIRECT, UNHEALTHY_DISK, ATTACHED -> 0;
            case MOVED_MID_WRITE, DISK_FULL_MID_WRITE, DISK_FAILED_MID_WRITE -> 1;
        });

        assertPagesEqual(TYPES, readAll(reader, readRun, SMALL_BUFFERS, context), pages);
        for (int start = 0; start < pages.size(); start++) {
            int end = min(start + 2, pages.size());
            assertPagesEqual(
                    TYPES,
                    readRange(reader, readRun, offsets.get(start), offsets.get(end) - offsets.get(start), SMALL_BUFFERS, context),
                    pages.subList(start, end));
        }
        assertThat(readRange(reader, readRun, offsets.get(1), 0, SMALL_BUFFERS, context)).isEmpty();

        // The spill counts once, wherever it went and whoever read it.
        assertThat(writeContext.stats().toOperatorStats().getSpilledDataSize().toBytes()).isEqualTo(neighborBytes + run.diskBytes());
        assertThat(spillerStats.getTotalSpilledBytes()).isEqualTo(neighborBytes + run.diskBytes());

        reader.deleteRun(readRun);
        reader.deleteRun(readRun);
        SpillRunHandle deleted = readRun;
        ExecutionContext readContext = context;
        TieredSpillStorage deletedFrom = reader;
        assertThatThrownBy(() -> deletedFrom.openRun(deleted, TYPES, SMALL_BUFFERS, readContext))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("does not exist");
        storage.deleteTaskRuns(writeContext.taskId());
    }

    @ParameterizedTest
    @EnumSource(names = {"LOCAL", "EVICTED", "SMALL_DIRECT", "LARGE_DIRECT", "MOVED_MID_WRITE", "DISK_FULL_MID_WRITE", "DISK_FAILED_MID_WRITE", "ATTACHED"})
    void testSegmentReadsBackTheSameFromAnywhere(Placement placement)
            throws Exception
    {
        TieredSpillStorage storage = placement == Placement.SMALL_DIRECT || placement == Placement.LARGE_DIRECT ? storage(noDisk, LZ4) : storage(diskManager, LZ4);
        TaskContext task = task(placement == Placement.MOVED_MID_WRITE ? DataSize.of(100, KILOBYTE) : DataSize.of(1, GIGABYTE));
        List<Slice> pages = segmentPages(1, switch (placement) {
            case SMALL_DIRECT -> 10 * KB;
            // This takes several chunks.
            case LARGE_DIRECT -> 2500 * KB;
            default -> 300 * KB;
        });
        if (placement == Placement.DISK_FULL_MID_WRITE) {
            disk.setTotal(100 * KB);
            ticker.increment(1, SECONDS);
        }
        AtomicInteger requests = new AtomicInteger();
        SpilledSegment segment = getFutureValue(storage.writeSegment(task.getTaskId(), spillContext(task), () -> {
            // The storage asks for the second time right before it charges the file and opens it.
            if (placement == Placement.DISK_FAILED_MID_WRITE && requests.incrementAndGet() == 2) {
                try {
                    Files.delete(getOnlyElement(listFiles(spillPath)));
                }
                catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            }
            return pages;
        }));
        if (placement == Placement.EVICTED) {
            fillDisk();
        }
        boolean remote = placement != Placement.LOCAL && placement != Placement.ATTACHED;
        assertThat(storage.isRemote(segment.handle())).isEqualTo(remote);
        assertThat(listFiles(spillPath)).hasSize(remote ? 0 : 1);
        assertThat(spillSpace.getCurrentBytes()).isEqualTo(remote ? 0 : segment.handle().diskBytes());
        // What was reserved ahead is free again.
        assertThat(disks.headroomBytes()).isEqualTo(disk.totalBytes() - spillSpace.getCurrentBytes());

        if (placement != Placement.ATTACHED) {
            assertSegmentPages(storage, segment, pages);
            assertThat(storage.getRemoteSpillSpace().getCurrentBytes()).isEqualTo(remote ? segment.handle().diskBytes() : 0);
            storage.deleteSegment(segment.handle());
            storage.deleteSegment(segment.handle());
            assertThatThrownBy(() -> readSegment(storage, segment, 0, 1))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("does not exist");
            return;
        }

        SpillRunDescriptor descriptor = getOnlyElement(getFutureValue(storage.publishSegments(ImmutableList.of(segment.handle()))));
        // The segment goes with the other runs of its task, but the object stays.
        storage.deleteTaskRuns(task.getTaskId());
        TieredSpillStorage reader = storage(noDisk, NONE);
        SpilledSegment attached = new SpilledSegment(reader.attachSegment(descriptor, task().getTaskId(), MULTI_READ), segment.pageOffsets());
        assertSegmentPages(reader, attached, pages);
        reader.deleteSegment(attached.handle());
        remoteIo.awaitIdle();
        assertThat(store.objects()).containsOnlyKeys(descriptor.remoteKey());
        reader.deleteQueryRuns(QUERY_ID, ImmutableList.of(descriptor.remoteKey()));
    }

    /// The caller pays for the stored bytes and the pages. Before there are pages, the memory of
    /// the store's client has to fit in their share.
    @ParameterizedTest
    @CsvSource({"true, 0, 1", "true, 1, 1", "true, 3, 3", "false, 3, 3"})
    void testSegmentReadSizes(boolean cacheEnabled, int inputBufferFactor, int requests)
    {
        store.setInputBufferFactor(inputBufferFactor);
        // Without memory for a block, the cache reads from the store straight to the caller.
        config.setReadCacheEnabled(cacheEnabled)
                .setReadBufferPoolSize(DataSize.ofBytes(0));
        TieredSpillStorage storage = storage(noDisk, NONE);
        List<Slice> pages = segmentPages(1, 300 * KB);
        SpilledSegment segment = writeSegment(storage, task(), pages);

        assertThat(readSegment(storage, segment, 0, pages.size())).isEqualTo(pages);
        long maxReadBytes = ceilDiv(segment.handle().diskBytes(), requests);
        assertThat(store.reads())
                .hasSize(requests)
                .allMatch(read -> read.length() <= maxReadBytes);
        storage.deleteSegment(segment.handle());
    }

    /// Other workers can read every partition of an output buffer, after the buffer itself is gone.
    @Test
    void testPublishOutputBuffer()
    {
        TieredSpillStorage storage = storage();
        TaskContext task = task();
        SpillableMultiConsumerOutputBuffer buffer = new SpillableMultiConsumerOutputBuffer(
                task.getTaskId(),
                1,
                new OutputBufferStateMachine(task.getTaskId(), directExecutor()),
                PipelinedOutputBuffers.createInitial(PARTITIONED)
                        .withBuffer(new OutputBufferId(0), 0)
                        .withBuffer(new OutputBufferId(1), 1)
                        .withNoMoreBufferIds(),
                DataSize.ofBytes(100 * KB),
                Lazy.from(() -> newSimpleAggregatedMemoryContext().newLocalMemoryContext("test")),
                directExecutor(),
                () -> {},
                new OutputBufferSpill(storage, spillContext(task), Optional::empty, MaintenanceHeadroom.NONE, DataSize.ofBytes(50 * KB), DataSize.ofBytes(500 * KB)));
        List<List<Slice>> partitions = ImmutableList.of(segmentPages(1, 200 * KB), segmentPages(2, 200 * KB));
        for (int i = 0; i < partitions.getFirst().size(); i++) {
            buffer.enqueue(0, ImmutableList.of(partitions.get(0).get(i)));
            buffer.enqueue(1, ImmutableList.of(partitions.get(1).get(i)));
        }
        buffer.setNoMorePages();
        ListenableFuture<List<PublishedSegment>> publish;
        try (Hold upload = store.hold(Operation.WRITE)) {
            publish = buffer.publishSegments();
            upload.awaitReached();
            // The buffer keeps its segments until they are published.
            buffer.destroy();
        }
        List<PublishedSegment> published = getFutureValue(publish);
        assertThat(published).hasSizeGreaterThan(4);

        TieredSpillStorage reader = storage(noDisk, NONE);
        List<List<Slice>> result = ImmutableList.of(new ArrayList<>(), new ArrayList<>());
        for (PublishedSegment segment : published) {
            SpilledSegment attached = new SpilledSegment(reader.attachSegment(segment.descriptor(), task().getTaskId(), MULTI_READ), segment.pageOffsets());
            for (PartitionPages pages : segment.partitions()) {
                List<Slice> partition = result.get(pages.partition());
                assertThat(pages.firstSequence()).isEqualTo(partition.size());
                partition.addAll(readSegment(reader, attached, pages.firstPage(), pages.firstPage() + pages.pageCount()));
            }
            reader.deleteSegment(attached.handle());
        }
        assertThat(result).isEqualTo(partitions);
        reader.deleteQueryRuns(QUERY_ID, published.stream()
                .map(segment -> segment.descriptor().remoteKey())
                .collect(toImmutableList()));
    }

    @Test
    void testLeavesDiskOnlyAsNeeded()
    {
        TieredSpillStorage storage = storage();
        ExecutionContext context = context(task());
        // Runs in memory hold no disk space, so they change nothing below.
        List<ExecutionContext> otherTasks = IntStream.range(0, 8).mapToObj(_ -> context(task())).collect(toImmutableList());
        spillSpace.reserve(DISK_BUDGET);
        otherTasks.forEach(otherTask -> writeRun(storage, otherTask, 7, 50 * KB));
        spillSpace.free(DISK_BUDGET);
        SpillRunHandle small = writeRun(storage, context, 1, 40 * KB);
        SpillRunHandle large = writeRun(storage, context, 2, 200 * KB);
        SpillRunHandle smaller = writeRun(storage, context, 3, 150 * KB);
        SpillRunHandle pinned = writeRun(storage, context, 4, 90 * KB);
        ticker.increment(8, SECONDS);
        SpillRunHandle newer = writeRun(storage, context, 8, 160 * KB);
        ticker.increment(15, SECONDS);
        SpillRunHandle recent = writeRun(storage, context, 5, 210 * KB);
        SpillRunReader reader = storage.openRun(pinned, LONGS, SMALL_BUFFERS, context);
        List<SpillRunHandle> runs = ImmutableList.of(small, large, smaller, pinned, recent);

        // Eviction first uploads what is needed of the runs that are old, large enough, and not being read. Size
        // counts as much as age.
        assertThat(spillSpace.getCurrentBytes()).isGreaterThan(DISK_BUDGET * 80 / 100);
        reclaim();
        assertThat(store.objects()).hasSize(2);
        assertThat(runs).noneMatch(storage::isRemote);
        // The next pass frees their space.
        reclaim();
        assertThat(runs.stream().filter(storage::isRemote)).containsExactly(large, smaller);
        assertThat(storage.isRemote(newer)).isFalse();

        // Below the low watermark nothing else moves.
        assertThat(spillSpace.getCurrentBytes()).isLessThan(DISK_BUDGET * 60 / 100);
        reclaim();
        assertThat(store.objects()).hasSize(2);
        storage.deleteRun(newer);

        // Above the routine watermark, nothing is left that may go. The space is used by other spill of the node.
        long otherBytes = DISK_BUDGET * 70 / 100 - spillSpace.getCurrentBytes();
        spillSpace.reserve(otherBytes);
        reclaim();
        assertThat(store.objects()).hasSize(2);
        // Once the recent run is old enough, it is copied, but only once, and stays for reads until space is needed.
        ticker.increment(15, SECONDS);
        reclaim();
        reclaim();
        assertThat(store.objects()).hasSize(3);
        assertThat(storage.isRemote(recent)).isFalse();

        // An emergency also takes the small run, but not the one that is read. New runs bypass the disk.
        long moreBytes = DISK_BUDGET * 95 / 100 - spillSpace.getCurrentBytes();
        spillSpace.reserve(moreBytes);
        SpillRunHandle direct = writeRun(storage, context, 6, 10 * KB);
        assertThat(storage.isRemote(direct)).isTrue();
        reclaim();
        reclaim();
        assertThat(runs.stream().filter(run -> !storage.isRemote(run))).containsExactly(pinned);
        // The two small runs share an object.
        assertThat(store.objects()).hasSize(4);
        assertRunPages(readPages(reader), pinned, 4);
        reader.close();
        reclaim();
        reclaim();
        assertThat(runs).allMatch(storage::isRemote);

        for (int i = 0; i < runs.size(); i++) {
            assertRunPages(readRun(storage, runs.get(i), context), runs.get(i), i + 1);
        }
        spillSpace.free(otherBytes + moreBytes);
        storage.deleteTaskRuns(context.taskId());
        otherTasks.forEach(otherTask -> storage.deleteTaskRuns(otherTask.taskId()));
    }

    @Test
    void testLeavesDiskInTierOrder()
            throws Exception
    {
        TieredSpillStorage storage = storage();
        TaskContext task = task();
        // The run is larger and older, so it would go first if it were in the same tier.
        SpillRunHandle run = writeRun(storage, context(task), 1, 280 * KB);
        ticker.increment(10, SECONDS);
        SpilledSegment segment = writeSegment(storage, task, segmentPages(2, 230 * KB));
        ticker.increment(1, MINUTES);

        // The segment counts exactly once.
        long localBytes = run.diskBytes() + segment.handle().diskBytes();
        assertThat(spillSpace.getCurrentBytes()).isEqualTo(localBytes);
        long otherBytes = DISK_BUDGET * 90 / 100 - localBytes;
        spillSpace.reserve(otherBytes);
        assertThat(diskManager.admitLocalSpill()).isTrue();
        spillSpace.reserve(1);
        assertThat(diskManager.admitLocalSpill()).isFalse();
        spillSpace.free(otherBytes + 1);

        // Above the routine watermark, a copy of the segment is enough.
        reclaimWithSpill(DISK_BUDGET * 73 / 100);
        assertThat(listFiles(spillPath)).hasSize(2);
        assertThat(getOnlyElement(store.objects().values())).hasSize((int) segment.handle().diskBytes());

        // Above the high watermark, the segment is enough.
        reclaimWithSpill(DISK_BUDGET * 805 / 1000);
        assertThat(storage.isRemote(segment.handle())).isTrue();
        assertThat(storage.isRemote(run)).isFalse();
        assertThat(store.objects()).hasSize(1);

        reclaimWithSpill(DISK_BUDGET * 805 / 1000);
        assertThat(storage.isRemote(run)).isTrue();
        storage.deleteTaskRuns(task.getTaskId());
    }

    /// Reclaim while other spill of the node brings its local spill to this many bytes.
    private void reclaimWithSpill(long bytes)
    {
        long otherBytes = bytes - spillSpace.getCurrentBytes();
        spillSpace.reserve(otherBytes);
        reclaim();
        reclaim();
        spillSpace.free(otherBytes);
    }

    @Test
    void testReaderKeepsLocalFile()
            throws Exception
    {
        TieredSpillStorage storage = storage();
        ExecutionContext context = context(task());
        SpillRunHandle run = writeRun(storage, context, 1, 100 * KB, EAGER_REMOTE);
        remoteIo.awaitIdle();
        SpillRunReader reader = storage.openRun(run, LONGS, SMALL_BUFFERS, context);
        fillDisk();
        assertThat(storage.isRemote(run)).isFalse();
        storage.deleteRun(run);
        remoteIo.awaitIdle();
        assertThat(store.objects()).isEmpty();
        assertThat(spillSpace.getCurrentBytes()).isEqualTo(run.diskBytes());
        assertRunPages(readPages(reader), run, 1);
        reader.close();
        assertThat(listFiles(spillPath)).isEmpty();
        assertThat(spillSpace.getCurrentBytes()).isZero();
    }

    private enum UploadStage
    {
        QUEUED,
        CREATING,
        COPYING,
        COMMITTING,
        COMMITTED,
        TIERED,
        FAILED,
    }

    @ParameterizedTest
    @EnumSource
    void testDeleteAtEachStageOfUpload(UploadStage stage)
            throws Exception
    {
        config.setMaxConcurrentUploads(1);
        TieredSpillStorage storage = storage();
        ExecutionContext context = context(task());
        if (stage == UploadStage.FAILED) {
            store.fail(Operation.WRITE, 1);
        }
        try (Hold hold = switch (stage) {
            case QUEUED, COPYING -> store.hold(Operation.WRITE);
            case CREATING -> store.hold(Operation.CREATE);
            case COMMITTING -> store.hold(Operation.COMMIT);
            case COMMITTED -> store.hold(Operation.COMMITTED);
            case TIERED, FAILED -> null;
        }) {
            Optional<SpillRunHandle> blocking = Optional.empty();
            if (stage == UploadStage.QUEUED) {
                blocking = Optional.of(writeRun(storage, context(task()), 1, 100 * KB, EAGER_REMOTE));
            }
            SpillRunHandle run = writeRun(storage, context, 2, 2100 * KB, EAGER_REMOTE);
            if (hold != null) {
                hold.awaitReached();
            }
            else {
                remoteIo.awaitIdle();
            }

            storage.deleteRun(run);
            // The disk space is back at once, whatever the network does.
            assertThat(listFiles(spillPath)).hasSize(blocking.isPresent() ? 1 : 0);
            assertThat(spillSpace.getCurrentBytes()).isEqualTo(blocking.map(SpillRunHandle::diskBytes).orElse(0L));
            if (blocking.isPresent()) {
                // Nothing of a queued upload is left either.
                assertThat(storage.getRemoteSpillSpace().getCurrentBytes()).isEqualTo(blocking.get().diskBytes());
                storage.deleteRun(blocking.get());
            }
        }
        remoteIo.awaitIdle();
        assertThat(store.objects()).isEmpty();
        // Before the commit, the upload stops, and there is no object to delete.
        assertThat(store.deletedKeys()).hasSize(switch (stage) {
            case QUEUED, CREATING, COPYING, FAILED -> 0;
            case COMMITTING, COMMITTED, TIERED -> 1;
        });
    }

    @Test
    void testDeleteTaskRuns()
            throws Exception
    {
        TieredSpillStorage storage = storage();
        ExecutionContext context = context(task());
        ExecutionContext otherContext = context(task());
        SpillRunHandle run = writeRun(storage, context, 1, 100 * KB);
        SpillRunHandle otherRun = writeRun(storage, otherContext, 2, 100 * KB);
        SpillRunReader reader = storage.openRun(run, LONGS, SMALL_BUFFERS, context);
        SpillRunReader otherReader = storage.openRun(otherRun, LONGS, SMALL_BUFFERS, otherContext);
        SpillRunWriter writer = storage.createRun(LONGS, SMALL_BUFFERS, context);
        writer.append(page(3, 0));

        try (Hold upload = store.hold(Operation.WRITE)) {
            writeRun(storage, context, 4, 100 * KB, EAGER_REMOTE);
            upload.awaitReached();
            storage.deleteTaskRuns(context.taskId());
        }
        assertThatThrownBy(reader::nextPage)
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Spill run reader is closed");
        assertThatThrownBy(() -> writer.append(page(3, 1)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Spill run is already sealed or closed");
        assertThatThrownBy(() -> storage.openRun(run, LONGS, SMALL_BUFFERS, context))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("does not exist");
        // The other task keeps its run and its reader.
        assertThat(listFiles(spillPath)).hasSize(1);
        assertThat(spillSpace.getCurrentBytes()).isEqualTo(otherRun.diskBytes());
        assertRunPages(readPages(otherReader), otherRun, 2);
        otherReader.close();
        storage.deleteTaskRuns(otherContext.taskId());
    }

    @ParameterizedTest
    @EnumSource(value = Operation.class, names = {"CREATE", "WRITE", "COMMIT", "COMMITTED", "ABORT"})
    void testFailedUploadLeavesRunLocalAndIsRetried(Operation failed)
    {
        TieredSpillStorage storage = storage();
        ExecutionContext context = context(task());
        fail(failed, 1);
        SpillRunHandle run = writeRun(storage, context, 1, 950 * KB, EAGER_REMOTE);
        remoteIo.awaitIdle();
        assertThat(storage.isRemote(run)).isFalse();
        assertThat(storage.getRemoteSpillSpace().getCurrentBytes()).isZero();
        assertThat(store.objects()).isEmpty();
        assertThat(storage.getStats().getRemoteWriteFailures().getTotalCount()).isEqualTo(1);
        assertRunPages(readRun(storage, run, context), run, 1);

        // Not even an emergency tries again right away.
        reclaim();
        assertThat(store.usedKeys()).hasSize(failed == Operation.CREATE ? 0 : 1);
        ticker.increment(1, SECONDS);
        reclaim();
        reclaim();
        assertThat(storage.isRemote(run)).isTrue();
        assertRunPages(readRun(storage, run, context), run, 1);
        storage.deleteRun(run);
    }

    @ParameterizedTest
    @EnumSource(value = Operation.class, names = {"CREATE", "WRITE", "COMMIT", "COMMITTED", "ABORT"})
    void testFailedRemoteWriteFailsWriter(Operation failed)
    {
        for (boolean moved : new boolean[] {false, true}) {
            TieredSpillStorage storage = moved ? storage() : storage(noDisk, NONE);
            TaskContext task = task(DataSize.of(100, KILOBYTE));
            fail(failed, 1);
            assertTrinoExceptionThrownBy(() -> writeSegment(storage, task, segmentPages(1, 300 * KB)))
                    .hasErrorCode(GENERIC_INTERNAL_ERROR)
                    .hasMessage("Failed to write spill to remote storage");
            assertThat(storage.getRemoteSpillSpace().getCurrentBytes()).isZero();
            ExecutionContext context = context(task);
            fail(failed, 1);
            assertTrinoExceptionThrownBy(() -> writeRun(storage, context, 1, 300 * KB))
                    .hasErrorCode(GENERIC_INTERNAL_ERROR)
                    .hasMessage("Failed to write spill to remote storage");
            remoteIo.awaitIdle();
            assertThat(store.objects()).isEmpty();
            assertThat(storage.getStats().getRunsMovedMidWrite().getTotalCount()).isEqualTo(moved ? 1 : 0);
        }
    }

    /// The writer can lose interest whenever the storage asks for the pages. Nothing is left then.
    @Test
    void testCanceledSegmentWrite()
            throws Exception
    {
        for (boolean moved : new boolean[] {false, true}) {
            TieredSpillStorage storage = moved ? storage() : storage(noDisk, NONE);
            TaskContext task = task(DataSize.of(100, KILOBYTE));
            List<Slice> pages = segmentPages(1, 300 * KB);
            // The storage asks before each of the two writes and after the waits of each. Without local disk there is one write.
            for (int lastRequest = 1; lastRequest <= (moved ? 4 : 2); lastRequest++) {
                AtomicInteger requests = new AtomicInteger(lastRequest);
                assertThatThrownBy(() -> getFutureValue(storage.writeSegment(task.getTaskId(), spillContext(task), () -> {
                    if (requests.decrementAndGet() == 0) {
                        throw new CancellationException("canceled");
                    }
                    return pages;
                }))).isInstanceOf(CancellationException.class).hasMessage("canceled");
                assertThat(requests.get()).isZero();
                assertThat(storage.getRemoteSpillSpace().getCurrentBytes()).isZero();
            }
        }

        // The writer loses interest while a cache gives back disk space.
        TieredSpillStorage storage = storage();
        TaskContext task = task();
        TestingReclaimableDiskCache cache = fillDiskWithCache();
        AtomicBoolean canceled = new AtomicBoolean();
        List<Slice> pages = segmentPages(1, 300 * KB);
        ListenableFuture<SpilledSegment> write = storage.writeSegment(task.getTaskId(), spillContext(task), () -> {
            if (canceled.get()) {
                throw new CancellationException("canceled");
            }
            return pages;
        });
        awaitReclaim(cache);
        canceled.set(true);
        cache.completeReclaims();
        assertThatThrownBy(() -> getFutureValue(write)).isInstanceOf(CancellationException.class).hasMessage("canceled");
        assertThat(listFiles(spillPath)).isEmpty();
        assertThat(spillSpace.getCurrentBytes()).isZero();
        assertThat(disks.headroomBytes()).isEqualTo(disk.totalBytes());
    }

    /// The threads that write local files also serve every read of a local file, and the deletions that make room.
    @Test
    void testSegmentWriteWaitingForDiskLeavesLocalIoToOthers()
            throws Exception
    {
        ExecutorService localIo = newFixedThreadPool(1, daemonThreadsNamed("test-local-io-%s"));
        TieredSpillStorage storage = storage(diskManager, NONE, localIo);
        TaskContext task = task();
        ExecutionContext context = context(task);
        SpillRunHandle run = writeRun(storage, context, 1, 100 * KB);
        List<Slice> pages = segmentPages(2, 100 * KB);
        SpilledSegment segment = writeSegment(storage, task, pages);

        TestingReclaimableDiskCache cache = fillDiskWithCache();
        List<Slice> waitingPages = segmentPages(3, 300 * KB);
        ListenableFuture<SpilledSegment> waiting = storage.writeSegment(task.getTaskId(), spillContext(task), () -> waitingPages);
        awaitReclaim(cache);
        assertThat(drivers.submit(() -> readSegment(storage, segment, 0, pages.size())).get(10, SECONDS)).isEqualTo(pages);
        assertRunPages(drivers.submit(() -> readRun(storage, run, context)).get(10, SECONDS), run, 1);
        storage.deleteSegment(segment.handle());
        // The only thread has done the deletion once it gets to this.
        localIo.submit(() -> {}).get(10, SECONDS);
        assertThat(spillSpace.getCurrentBytes()).isEqualTo(run.diskBytes());
        assertThat(waiting).isNotDone();

        cache.completeReclaims();
        SpilledSegment written = getFutureValue(waiting);
        assertThat(storage.isRemote(written.handle())).isFalse();
        assertSegmentPages(storage, written, waitingPages);
        storage.deleteTaskRuns(task.getTaskId());
    }

    /// A cache has all the free space of the disk, and gives some back when the test completes its reclaims.
    private TestingReclaimableDiskCache fillDiskWithCache()
    {
        TestingReclaimableDiskCache cache = new TestingReclaimableDiskCache(disk, disks.headroomBytes());
        // The account stays open, because the cache still holds bytes at the end.
        diskSpaceManager.createCacheAccount("test-cache", spillPath, DISK_BYTES, cache);
        return cache;
    }

    private static void awaitReclaim(TestingReclaimableDiskCache cache)
    {
        assertEventually(() -> assertThat(cache.pendingReclaims()).isPositive());
    }

    /// The limit has room for the run once, also while the object of the failed
    /// commit is not deleted yet.
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testRetryAfterFailedCommitFitsLimit(boolean published)
    {
        config.setQueryMaxRemoteSpillPerNode(DataSize.of(50, KILOBYTE));
        TieredSpillStorage storage = published ? storage() : storage(noDisk, NONE);
        ExecutionContext context = context(task());
        SpillRunHandle run = writeRun(storage, context, 1, 40 * KB);
        store.fail(Operation.COMMIT, 1);
        try (Hold hold = store.hold(Operation.DELETE)) {
            if (published) {
                storage.publishRun(run, context);
            }
            assertRunPages(readRun(storage, run, context), run, 1);
            hold.awaitReached();
            assertThat(store.usedKeys()).hasSize(2);
            assertThat(storage.getRemoteSpillSpace().getCurrentBytes()).isEqualTo(published ? 0 : run.diskBytes());
        }
        storage.deleteTaskRuns(context.taskId());
        storage.deleteQueryRuns(QUERY_ID, store.objects().keySet());
    }

    @ParameterizedTest
    @CsvSource({"false, false", "false, true", "true, false", "true, true"})
    void testRemoteSpillLimit(boolean moved, boolean queryLimit)
    {
        DataSize limit = DataSize.of(200, KILOBYTE);
        if (queryLimit) {
            config.setQueryMaxRemoteSpillPerNode(limit);
        }
        else {
            config.setMaxRemoteSpillPerNode(limit);
        }
        TieredSpillStorage storage = moved ? storage() : storage(noDisk, NONE);
        // The local limit is above the remote one, so the move itself passes the remote limit.
        TaskContext task = task(DataSize.of(250, KILOBYTE));
        ExecutionContext context = context(task);
        for (ThrowingCallable write : ImmutableList.<ThrowingCallable>of(
                () -> writeRun(storage, context, 1, 400 * KB),
                () -> writeSegment(storage, task, segmentPages(1, 400 * KB)))) {
            assertTrinoExceptionThrownBy(write)
                    .hasErrorCode(EXCEEDED_SPILL_LIMIT)
                    .hasMessageStartingWith(queryLimit ? "Query exceeded per-query remote spill limit" : "Query exceeded remote spill limit");
        }

        if (moved) {
            // Uploads over the limit are skipped, and publishing fails. The run is still good.
            SpillRunHandle run = writeRun(storage, context, 2, 220 * KB, EAGER_REMOTE);
            assertThat(storage.getStats().getSkippedUploads().getTotalCount()).isEqualTo(1);
            assertTrinoExceptionThrownBy(() -> storage.publishRun(run, context)).hasErrorCode(EXCEEDED_SPILL_LIMIT);
            assertRunPages(readRun(storage, run, context), run, 2);
            storage.deleteRun(run);

            // A run that cannot move also says why it could not stay on disk.
            try (SpillRunWriter writer = storage.createRun(TYPES, SMALL_BUFFERS, context)) {
                disk.setUnreadable(true);
                ticker.increment(1, SECONDS);
                assertTrinoExceptionThrownBy(() -> writer.append(typesPage(LongStream.range(0, 30_000).toArray())))
                        .hasErrorCode(EXCEEDED_SPILL_LIMIT)
                        .satisfies(failure -> assertThat(failure.getSuppressed()).singleElement()
                                .satisfies(refusal -> assertThat(refusal).hasMessage("Failed to reserve local disk space").hasCauseInstanceOf(IOException.class)));
            }
            disk.setUnreadable(false);
            ticker.increment(1, SECONDS);
        }
        assertThat(store.usedKeys()).hasSize(moved ? 0 : 1);
    }

    @Test
    void testUploadsOverLimitAreRetriedLater()
    {
        config.setMaxRemoteSpillPerNode(DataSize.of(250, KILOBYTE));
        TieredSpillStorage storage = storage();
        ExecutionContext context = context(task());
        SpillRunHandle uploaded = writeRun(storage, context, 1, 180 * KB, EAGER_REMOTE);
        List<SpillRunHandle> skipped = ImmutableList.of(writeRun(storage, context, 2, 80 * KB), writeRun(storage, context, 3, 80 * KB));
        SpillRunHandle small = writeRun(storage, context, 4, 40 * KB);
        remoteIo.awaitIdle();

        spillSpace.reserve(DISK_BUDGET);
        reclaim();
        reclaim();
        // Smaller runs that fit still go.
        assertThat(storage.isRemote(small)).isTrue();
        assertThat(skipped).noneMatch(storage::isRemote);
        assertThat(storage.getStats().getSkippedUploads().getTotalCount()).isEqualTo(2);

        storage.deleteRun(uploaded);
        remoteIo.awaitIdle();
        ticker.increment(1, SECONDS);
        reclaim();
        reclaim();
        assertThat(skipped).allMatch(storage::isRemote);
        assertThat(storage.getStats().getSkippedUploads().getTotalCount()).isEqualTo(2);
        spillSpace.free(DISK_BUDGET);
        storage.deleteTaskRuns(context.taskId());
    }

    @Test
    void testPublishedRunOutlivesItsTask()
            throws Exception
    {
        TieredSpillStorage storage = storage();
        ExecutionContext context = context(task());
        SpillRunHandle run;
        List<SpillRunDescriptor> descriptors;
        try (Hold hold = store.hold(Operation.WRITE)) {
            run = writeRun(storage, context, 1, 200 * KB, EAGER_REMOTE);
            hold.awaitReached();
            // Both callers join the upload under way.
            List<BlockingControl> controls = ImmutableList.of(new BlockingControl(), new BlockingControl());
            List<Future<SpillRunDescriptor>> publishers = controls.stream()
                    .map(control -> drivers.submit(() -> storage.publishRun(run, context(task(), control))))
                    .collect(toImmutableList());
            controls.forEach(BlockingControl::awaitBlocked);
            hold.release();
            descriptors = ImmutableList.of(publishers.get(0).get(), publishers.get(1).get(), storage.publishRun(run, context));
        }
        SpillRunDescriptor descriptor = descriptors.getFirst();
        assertThat(descriptors).allMatch(descriptor::equals);
        assertThat(store.usedKeys()).containsExactly(descriptor.remoteKey());
        assertThat(storage.getRemoteSpillSpace().getCurrentBytes()).isZero();
        // The local copy serves reads until the task ends.
        assertThat(storage.isRemote(run)).isFalse();
        storage.deleteTaskRuns(context.taskId());
        remoteIo.awaitIdle();
        assertThat(listFiles(spillPath)).isEmpty();
        assertThat(store.objects()).hasSize(1);

        // The descriptor reaches the next worker as JSON, but never a log.
        JsonCodec<SpillRunDescriptor> codec = new JsonCodecFactory(new JsonMapperProvider()
                .withJsonSerializers(ImmutableMap.of(Slice.class, new SliceSerializer()))
                .withJsonDeserializers(ImmutableMap.of(Slice.class, new SliceDeserializer())))
                .jsonCodec(SpillRunDescriptor.class);
        SpillRunDescriptor received = codec.fromJson(codec.toJson(descriptor));
        assertThat(received).isEqualTo(descriptor);
        assertThat(descriptor.toString()).contains("encryptionKey=[REDACTED]");

        TieredSpillStorage other = storage();
        ExecutionContext otherContext = context(task());
        SpillRunDescriptor bundled = new SpillRunDescriptor(
                received.id(),
                received.remoteKey(),
                0,
                received.remoteObjectLength(),
                true,
                received.rowCount(),
                received.uncompressedBytes(),
                received.diskBytes(),
                received.maxFrameBytes(),
                received.compressionCodec(),
                received.encryptionKey());
        SpillRunHandle shared = other.attachRun(received, LONGS, otherContext.taskId(), AttachMode.SHARED);
        SpillRunHandle member = other.attachRun(bundled, LONGS, otherContext.taskId(), AttachMode.EXCLUSIVE);
        SpillRunHandle exclusive = other.attachRun(received, LONGS, otherContext.taskId(), AttachMode.EXCLUSIVE);
        for (SpillRunHandle attached : ImmutableList.of(shared, member, exclusive)) {
            assertRunPages(readRun(other, attached, otherContext), run, 1);
        }
        // Publishing an attached run passes it on, and with it the claim to the object.
        assertThat(other.publishRun(exclusive, otherContext)).isEqualTo(descriptor);
        other.deleteRun(shared);
        other.deleteRun(member);
        other.deleteTaskRuns(otherContext.taskId());
        remoteIo.awaitIdle();
        assertThat(store.objects()).hasSize(1);
        assertThatThrownBy(() -> other.publishRun(shared, otherContext))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("does not exist");

        // The end of the query takes the published objects, and what the query left on the worker.
        writeRun(other, otherContext, 2, 100 * KB);
        other.deleteQueryRuns(QUERY_ID, ImmutableList.of(descriptor.remoteKey()));
        remoteIo.awaitIdle();
        assertThat(store.objects()).isEmpty();
    }

    @Test
    void testPublishRetriesFailedUpload()
    {
        TieredSpillStorage storage = storage();
        ExecutionContext context = context(task());
        List<SpillRunHandle> runs = ImmutableList.of(writeRun(storage, context, 1, 40 * KB), writeRun(storage, context, 2, 40 * KB));
        store.fail(Operation.WRITE, 3);
        assertTrinoExceptionThrownBy(() -> storage.publishRun(runs.getFirst(), context)).hasErrorCode(GENERIC_INTERNAL_ERROR);
        assertRunPages(readRun(storage, runs.getFirst(), context), runs.getFirst(), 1);
        store.fail(Operation.WRITE, 2);
        assertThat(storage.publishRuns(runs, context)).hasSize(2);
        // The runs still share an object after the retries.
        assertThat(store.objects()).hasSize(1);
        storage.deleteQueryRuns(QUERY_ID, store.objects().keySet());
    }

    @Test
    void testPublishRunsHandsOverAllOrNothing()
    {
        TieredSpillStorage storage = storage();
        ExecutionContext context = context(task());
        List<SpillRunHandle> runs = ImmutableList.of(
                writeRun(storage, context, 1, 100 * KB, EAGER_REMOTE),
                writeRun(storage, context, 2, 100 * KB));
        remoteIo.awaitIdle();
        store.fail(Operation.WRITE, 10);
        assertTrinoExceptionThrownBy(() -> storage.publishRuns(runs, context)).hasErrorCode(GENERIC_INTERNAL_ERROR);
        assertThat(store.objects()).hasSize(1);
        // The objects still belong to the runs.
        storage.deleteTaskRuns(context.taskId());
        remoteIo.awaitIdle();
        assertThat(store.objects()).isEmpty();
    }

    /// Uploads that free local disk get a turn while others keep coming that someone waits for.
    @Test
    void testBackgroundUploadsTakeTurns()
    {
        config.setMaxConcurrentUploads(1);
        TieredSpillStorage storage = storage();
        SpillRunHandle first;
        List<SpillRunHandle> background;
        List<SpillRunHandle> awaited;
        try (Hold hold = store.hold(Operation.WRITE)) {
            first = writeEagerRunInMemory(storage);
            hold.awaitReached();
            background = ImmutableList.of(
                    writeRun(storage, context(task()), 1, 100 * KB, EAGER_REMOTE),
                    writeRun(storage, context(task()), 2, 100 * KB, EAGER_REMOTE));
            awaited = ImmutableList.of(writeEagerRunInMemory(storage), writeEagerRunInMemory(storage));
        }
        remoteIo.awaitIdle();
        assertUploadedInOrder(first, background.get(0), awaited.get(0), background.get(1), awaited.get(1));
        storage.deleteRun(first);
        background.forEach(storage::deleteRun);
        awaited.forEach(storage::deleteRun);
    }

    @Test
    void testBackgroundUploadsLeaveWorkersToOthers()
    {
        config.setMaxConcurrentUploads(2);
        TieredSpillStorage storage = storage();
        SpillRunHandle first;
        SpillRunHandle slow;
        SpillRunHandle queued;
        List<SpillRunHandle> awaited;
        try (Hold otherWorker = store.holdNext(Operation.COMMIT); Hold hold = store.holdNext(Operation.WRITE)) {
            slow = writeRun(storage, context(task()), 1, 100 * KB, EAGER_REMOTE);
            hold.awaitReached();
            first = writeEagerRunInMemory(storage);
            otherWorker.awaitReached();
            queued = writeRun(storage, context(task()), 2, 100 * KB, EAGER_REMOTE);
            awaited = ImmutableList.of(writeEagerRunInMemory(storage), writeEagerRunInMemory(storage));
            otherWorker.release();
            // These wait for their uploads.
            awaited.forEach(run -> storage.openRun(run, LONGS, SMALL_BUFFERS, context(task())).close());
        }
        remoteIo.awaitIdle();
        assertUploadedInOrder(slow, first, awaited.get(0), awaited.get(1), queued);
        ImmutableList.of(slow, first, queued).forEach(storage::deleteRun);
        awaited.forEach(storage::deleteRun);
    }

    /// Write a small run while there is no room on local disk, and start its upload.
    private SpillRunHandle writeEagerRunInMemory(TieredSpillStorage storage)
    {
        spillSpace.reserve(DISK_BUDGET);
        try {
            return writeRun(storage, context(task()), 3, 10 * KB, EAGER_REMOTE);
        }
        finally {
            spillSpace.free(DISK_BUDGET);
        }
    }

    private void assertUploadedInOrder(SpillRunHandle... runs)
    {
        assertThat(store.usedKeys().stream().map(key -> key.substring(key.lastIndexOf('/') + 1, key.lastIndexOf('.'))))
                .containsExactly(Arrays.stream(runs).map(SpillRunHandle::id).toArray(String[]::new));
    }

    /// Either the run is published, and the object stays, or it is deleted together with the object.
    @Test
    void testPublishRacesDelete()
            throws Exception
    {
        TieredSpillStorage storage = storage(noDisk, NONE);
        ExecutionContext context = context(task());
        SpillRunDescriptor descriptor = storage.publishRun(writeRun(storage, context, 1, KB), context);
        CyclicBarrier start = new CyclicBarrier(2);
        // Attached runs need no IO, which makes room for many tries.
        List<SpillRunHandle> runs = IntStream.range(0, 20_000)
                .mapToObj(i -> storage.attachRun(withKey(descriptor, "key" + i), LONGS, context.taskId(), AttachMode.EXCLUSIVE))
                .collect(toImmutableList());
        Future<Set<String>> publisher = drivers.submit(() -> {
            ImmutableSet.Builder<String> published = ImmutableSet.builder();
            for (SpillRunHandle run : runs) {
                start.await(10, SECONDS);
                try {
                    published.add(storage.publishRun(run, context).remoteKey());
                }
                catch (IllegalArgumentException e) {
                    assertThat(e).hasMessageContaining("does not exist");
                }
            }
            return published.build();
        });
        try {
            for (SpillRunHandle run : runs) {
                start.await(10, SECONDS);
                storage.deleteRun(run);
            }
        }
        catch (BrokenBarrierException | TimeoutException _) {
            // The publisher failed, and reports why.
        }
        Set<String> published = publisher.get(10, SECONDS);
        remoteIo.awaitIdle();
        assertThat(store.deletedKeys()).doesNotContainAnyElementsOf(published).hasSize(runs.size() - published.size());
        storage.deleteTaskRuns(context.taskId());
        storage.deleteQueryRuns(QUERY_ID, ImmutableList.of(descriptor.remoteKey()));
    }

    private static SpillRunDescriptor withKey(SpillRunDescriptor descriptor, String key)
    {
        return new SpillRunDescriptor(
                descriptor.id(),
                key,
                descriptor.remoteOffset(),
                descriptor.remoteObjectLength(),
                descriptor.bundled(),
                descriptor.rowCount(),
                descriptor.uncompressedBytes(),
                descriptor.diskBytes(),
                descriptor.maxFrameBytes(),
                descriptor.compressionCodec(),
                descriptor.encryptionKey());
    }

    @Test
    void testWriterLeasesStagedBytesAndOutputBuffers()
    {
        // The defaults for GCS, whose client allocates its whole block at the first write
        long minObjectBytes = 8 * MEGABYTE.inBytes();
        long outputBufferBytes = 8 * MEGABYTE.inBytes() + 8 * KB;
        config.setMinRemoteObjectSize(DataSize.ofBytes(minObjectBytes));
        store.setOutputBufferBytes(outputBufferBytes);
        // The server creates the storage before it loads the store.
        store.setLoaded(false);
        TieredSpillStorage storage = storage(noDisk, NONE);
        store.setLoaded(true);
        try (SpillRunWriter writer = storage.createRun(LONGS, 2 * MEGABYTE.inBytes(), context(task())); Hold hold = store.hold(Operation.WRITE)) {
            // Nothing is written until the chunk after the floor.
            for (int i = 0; writer.writtenDiskBytes() < minObjectBytes + MEGABYTE.inBytes(); i++) {
                writer.append(page(1, i));
            }
            hold.awaitReached();
            // The output has all of its buffer now, while the staged bytes are still here. A run passes the floor
            // by up to one chunk, and the chunk on its way is there twice.
            assertThat(storage.getWriteBufferBytes()).isEqualTo(minObjectBytes + 2 * MEGABYTE.inBytes() + outputBufferBytes);
            hold.release();
            remoteIo.awaitIdle();
            // Only the output and the chunk on its way are left.
            assertThat(storage.getWriteBufferBytes()).isEqualTo(outputBufferBytes + MEGABYTE.inBytes());
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 16})
    void testFramingStaysWithinWriterReservation(int megabytes)
    {
        PagesSerdeFactory serdeFactory = createSpillingPagesSerdeFactory(TESTING_BLOCK_ENCODING_SERDE, LZ4);
        SpillFrameCodec codec = new SpillFrameCodec("test_run", createRandomAesEncryptionKey());
        // The first use of a cipher can load a library.
        codec.createPageFramer(serdeFactory.createSerializer(Optional.empty())).frame(incompressiblePage(1), 0);

        int pageBytes = megabytes * 1024 * 1024;
        Page page = incompressiblePage(pageBytes);
        SpillPageFramer framer = codec.createPageFramer(serdeFactory.createSerializer(Optional.empty()));
        ThreadMXBean threads = (ThreadMXBean) ManagementFactory.getThreadMXBean();
        long before = threads.getCurrentThreadAllocatedBytes();
        framer.frame(page, 0);
        long allocated = threads.getCurrentThreadAllocatedBytes() - before;
        assertThat(allocated).isBetween((long) pageBytes, storage(noDisk, LZ4).writerSerdeBufferBytes(pageBytes));
    }

    @Test
    void testWriterReservesPageBufferGrowth()
    {
        int pageBytes = 1024 * 1024;
        PageSerializer serializer = createSpillingPagesSerdeFactory(TESTING_BLOCK_ENCODING_SERDE, LZ4).createSerializer(Optional.empty());
        serializer.serialize(incompressiblePage(pageBytes * 99 / 100));
        long smallerRetained = serializer.getRetainedSizeInBytes();
        serializer.serialize(incompressiblePage(pageBytes));
        // Both page buffers are alive while one replaces the other, next to a single compression block. The sum also
        // counts the serializer's few kilobytes of fixed state twice, which the slightly smaller first page makes room for.
        long held = smallerRetained + serializer.getRetainedSizeInBytes() - SERIALIZED_PAGE_DEFAULT_BLOCK_SIZE_IN_BYTES;
        assertThat(held).isLessThanOrEqualTo(storage(noDisk, LZ4).writerSerdeBufferBytes(pageBytes));
    }

    private static Page incompressiblePage(int bytes)
    {
        byte[] value = new byte[bytes];
        new Random(bytes).nextBytes(value);
        return new Page(new VariableWidthBlock(1, Slices.wrappedBuffer(value), new int[] {0, bytes}, Optional.empty()));
    }

    private enum Wait
    {
        WRITE_LEASE,
        MOVE_LEASE,
        DISK_SPACE,
        WRITE,
        SEAL,
        READ,
        READ_PENDING,
        READ_CACHED,
        PUBLISH,
    }

    @ParameterizedTest
    @EnumSource
    void testCanceledDriverStopsWaiting(Wait wait)
            throws Exception
    {
        // The pool has room for one writer.
        config.setWriteBufferPoolSize(DataSize.ofBytes(SIZE_FLOOR));
        TieredSpillStorage storage = switch (wait) {
            case MOVE_LEASE, DISK_SPACE, READ_CACHED, PUBLISH -> storage();
            case WRITE_LEASE, WRITE, SEAL, READ, READ_PENDING -> storage(noDisk, NONE);
        };
        ExecutionContext context = context(task(DataSize.of(100, KILOBYTE)));
        BlockingControl control = new BlockingControl();
        ExecutionContext canceledContext = context(task(DataSize.of(100, KILOBYTE)), control);

        TestingReclaimableDiskCache cache = null;
        if (wait == Wait.DISK_SPACE) {
            cache = fillDiskWithCache();
        }
        SpillRunWriter holder = null;
        if (wait == Wait.WRITE_LEASE || wait == Wait.MOVE_LEASE) {
            // Another writer has the pool, from the start or once it moves.
            holder = storage.createRun(LONGS, SMALL_BUFFERS, context);
            for (int i = 0; storage.getWriteBufferBytes() == 0; i++) {
                holder.append(page(1, i));
            }
        }
        SpillRunHandle run = switch (wait) {
            case WRITE_LEASE, MOVE_LEASE, DISK_SPACE, WRITE, SEAL -> null;
            case READ, PUBLISH -> writeRun(storage, context, 3, 90 * KB);
            case READ_PENDING -> writeRun(storage, context, 3, 50 * KB);
            case READ_CACHED -> writeRun(storage, context, 3, 90 * KB, new SpillRunHints(MULTI_READ, LOCAL_FIRST));
        };
        if (wait == Wait.READ_CACHED) {
            fillDisk();
        }

        Callable<Object> driver = switch (wait) {
            case WRITE_LEASE, DISK_SPACE, SEAL -> () -> writeRun(storage, canceledContext, 4, 90 * KB);
            case MOVE_LEASE -> () -> writeRun(storage, canceledContext, 4, 200 * KB);
            case WRITE -> () -> writeRun(storage, canceledContext, 4, 500 * KB);
            case READ, READ_PENDING, READ_CACHED -> () -> readRun(storage, run, canceledContext);
            case PUBLISH -> () -> storage.publishRun(run, canceledContext);
        };
        try (Hold hold = switch (wait) {
            // These wait for memory or disk space, and make no request.
            case WRITE_LEASE, MOVE_LEASE, DISK_SPACE -> null;
            case READ, READ_CACHED -> store.hold(Operation.READ);
            case WRITE, READ_PENDING, PUBLISH -> store.hold(Operation.WRITE);
            case SEAL -> store.hold(Operation.COMMIT);
        }) {
            Future<Object> running = drivers.submit(driver);
            if (hold != null) {
                hold.awaitReached();
            }
            control.awaitBlocked();
            control.cancel();
            if (wait == Wait.WRITE || wait == Wait.READ || wait == Wait.READ_CACHED) {
                // The IO in flight uses a buffer that the driver pays for.
                assertThat(running).isNotDone();
                hold.release();
            }
            assertThatThrownBy(() -> running.get(10, SECONDS)).hasCauseInstanceOf(CancellationException.class);
            if (wait == Wait.SEAL) {
                // The commit still runs, on memory that the lease pays for.
                assertThat(store.openOutputs()).hasSize(1);
                assertThat(storage.getWriteBufferBytes()).isPositive();
            }
        }
        remoteIo.awaitIdle();
        if (wait == Wait.PUBLISH) {
            // The upload went on, and the run is still the task's.
            assertThat(store.objects()).hasSize(1);
            assertThat(storage.getRemoteSpillSpace().getCurrentBytes()).isEqualTo(run.diskBytes());
        }
        if (wait == Wait.READ_PENDING) {
            assertRunPages(readRun(storage, run, context), run, 3);
        }
        if (wait == Wait.READ_CACHED) {
            // The next reader finds what the canceled one loaded.
            assertRunPages(readRun(storage, run, context), run, 3);
            assertThat(store.reads()).hasSize(2);
        }
        if (holder != null) {
            holder.close();
        }
        if (cache != null) {
            assertThat(cache.pendingReclaims()).isEqualTo(1);
            cache.completeReclaims();
        }
        storage.deleteTaskRuns(context.taskId());
        storage.deleteTaskRuns(canceledContext.taskId());
    }

    @ParameterizedTest
    // range, caller's buffers, read buffer pool, buffer factor of the store, read size, whether the size is under the floor
    @CsvSource({
            "400, 8, 1024, 0, 64, false",
            "400, 8, 1024, 3, 64, false",
            "400, 256, 1024, 0, 128, false",
            "400, 8, 56, 0, 32, true",
            "400, 8, 152, 3, 32, true",
            "400, 8, 0, 0, 4, true",
            "30, 8, 1024, 0, 30, false",
    })
    void testRemoteReadSizes(int rangeKilobytes, int bufferKilobytes, int poolKilobytes, int inputBufferFactor, int readKilobytes, boolean underFloor)
    {
        store.setInputBufferFactor(inputBufferFactor);
        config.setReadBufferPoolSize(DataSize.of(poolKilobytes, KILOBYTE));
        TieredSpillStorage storage = storage(noDisk, NONE);
        ExecutionContext context = context(task());
        long start;
        long end;
        SpillRunHandle run;
        try (SpillRunWriter writer = storage.createRun(LONGS, SMALL_BUFFERS, context)) {
            writer.append(page(1, 0));
            start = writer.writtenDiskBytes();
            for (int i = 1; writer.writtenDiskBytes() - start < rangeKilobytes * KB; i++) {
                writer.append(page(1, i));
            }
            end = writer.writtenDiskBytes();
            writer.append(page(1, 0));
            run = writer.seal();
        }

        // A range shorter than a read is one request of its own size.
        long readBytes = rangeKilobytes * KB < SIZE_FLOOR ? end - start : readKilobytes * KB;
        try (SpillRunReader reader = storage.openRunRange(run, LONGS, start, end - start, bufferKilobytes * KB, context)) {
            // The pool pays for what the caller does not: two buffers, and the client's memory for one read.
            assertThat(storage.getReadBufferBytes()).isEqualTo((2 + inputBufferFactor) * readBytes - bufferKilobytes * KB);
            readPages(reader);
            assertThat(reader.readDiskBytes()).isEqualTo(end - start);
        }
        long position = start;
        for (Read read : store.reads()) {
            assertThat(read.offset()).isEqualTo(position);
            assertThat(read.length()).isEqualTo(min(readBytes, end - position));
            position += read.length();
        }
        assertThat(position).isEqualTo(end);
        assertThat(storage.getStats().getRemoteReadBytes().getTotalCount()).isEqualTo(end - start);
        assertThat(storage.getStats().getSmallChunkReaders().getTotalCount()).isEqualTo(underFloor ? 1 : 0);
        storage.deleteRun(run);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testRunsReadMoreThanOnceAreCached(boolean cacheEnabled)
            throws Exception
    {
        config.setReadCacheEnabled(cacheEnabled);
        TieredSpillStorage storage = storage();
        ExecutionContext context = context(task());
        SpillRunHandle neighbor = writeRun(storage, context, 1, 20 * KB);
        SpillRunHandle written = writeRun(storage, context, 2, 60 * KB, new SpillRunHints(MULTI_READ, LOCAL_FIRST));
        List<SpillRunDescriptor> descriptors = storage.publishRuns(ImmutableList.of(neighbor, written), context);
        int objectBytes = getOnlyElement(store.objects().values()).length;
        fillDisk();
        SpillRunHandle one = storage.attachRun(descriptors.get(1), LONGS, context.taskId(), AttachMode.SHARED);
        SpillRunHandle two = storage.attachRun(descriptors.get(1), LONGS, context.taskId(), AttachMode.SHARED);
        SpillRunHandle exclusive = storage.attachRun(descriptors.get(1), LONGS, context.taskId(), AttachMode.EXCLUSIVE);

        // The run spans two blocks of the object, which every reader shares, whichever run it reads.
        for (SpillRunHandle run : ImmutableList.of(written, one, two, one)) {
            assertRunPages(readRun(storage, run, context), run, 2);
        }
        remoteIo.awaitIdle();
        if (cacheEnabled) {
            assertThat(store.reads().stream().map(Read::offset)).containsExactlyInAnyOrder(0L, (long) SIZE_FLOOR);
            assertThat(store.reads().stream().mapToInt(Read::length).sum()).isEqualTo(objectBytes);
            assertThat(listFiles(spillPath)).hasSize(2);
            assertThat(storage.getStats().getCachedReadBytes().getTotalCount()).isEqualTo(3 * written.diskBytes());
        }
        else {
            assertThat(store.reads()).hasSize(4);
        }
        // Blocks do not count as spill of any query.
        assertThat(spillSpace.getCurrentBytes()).isZero();

        // A run that is read once goes to the object.
        int reads = store.reads().size();
        assertRunPages(readRun(storage, exclusive, context), exclusive, 2);
        assertThat(store.reads()).hasSize(reads + 1);

        // The blocks stay as long as any run here refers to the object.
        for (SpillRunHandle run : ImmutableList.of(neighbor, written, one, two)) {
            storage.deleteRun(run);
        }
        assertThat(listFiles(spillPath)).hasSize(cacheEnabled ? 2 : 0);
        storage.deleteRun(exclusive);
        assertThat(listFiles(spillPath)).isEmpty();
        storage.deleteQueryRuns(QUERY_ID, store.objects().keySet());
    }

    /// An eighth of the pool is left for blocks. Nothing is when there is no cache or no disk for it, or when
    /// loading a block takes more than that.
    @ParameterizedTest
    // cache enabled, has a disk, buffer factor of the store, blocks that fit in the pool, and in the reserve
    @CsvSource({
            "true, true, 0, 16, 2",
            "false, true, 0, 16, 0",
            "true, false, 0, 16, 0",
            "true, true, 3, 32, 4",
            "true, true, 3, 16, 0",
    })
    void testReadAheadLeavesRoomForCachedBlocks(boolean cacheEnabled, boolean hasDisk, int inputBufferFactor, long poolBlocks, long reservedBlocks)
            throws Exception
    {
        store.setInputBufferFactor(inputBufferFactor);
        config.setReadCacheEnabled(cacheEnabled)
                .setReadBufferPoolSize(DataSize.ofBytes(poolBlocks * SIZE_FLOOR));
        SpillDisks withoutPaths = new SpillDisks(diskSpaceManager, _ -> disk, ImmutableList.of(), 1.0, DataSize.ofBytes(DISK_BUDGET));
        TieredSpillStorage storage = hasDisk ? storage() : storage(withoutPaths, noDisk, NONE, newDirectExecutorService());
        ExecutionContext context = context(task());
        SpillRunHandle run = writeRun(storage, context, 1, 300 * KB);
        List<Slice> pages = segmentPages(2, 300 * KB);
        SpilledSegment segment = writeSegment(storage, task(), pages);
        fillDisk();

        // more readers than the pool has full read-ahead for
        List<SpillRunReader> readers = IntStream.range(0, 20)
                .mapToObj(_ -> storage.openRun(run, LONGS, SMALL_BUFFERS, context))
                .collect(toImmutableList());
        for (int page = 0; page < pages.size(); page++) {
            assertThat(readSegment(storage, segment, page, page + 1)).isEqualTo(pages.subList(page, page + 1));
            // The block gives its memory back once it is in a file.
            remoteIo.awaitIdle();
        }
        long cachedBytes = storage.getStats().getCachedReadBytes().getTotalCount();
        assertThat(readSegment(storage, segment, 0, pages.size())).isEqualTo(pages);
        assertThat(storage.getStats().getCachedReadBytes().getTotalCount() - cachedBytes).isEqualTo(reservedBlocks > 0 ? segment.handle().diskBytes() : 0);
        assertThat(storage.getReadBufferBytes()).isEqualTo((poolBlocks - reservedBlocks) * SIZE_FLOOR);
        readers.forEach(SpillRunReader::close);
        storage.deleteRun(run);
        storage.deleteSegment(segment.handle());
    }

    @ParameterizedTest
    // megabytes of the read buffer pool, to load a block, and of the reserve
    @CsvSource({
            "256, 4, 32",
            "1024, 4, 32",
            "32, 4, 4",
            "31, 4, 0",
            "1024, 64, 64",
            "511, 64, 0",
    })
    void testCacheFillReserve(long poolMegabytes, long loadMegabytes, long reserveMegabytes)
    {
        long megabyte = MEGABYTE.inBytes();
        assertThat(TieredSpillStorage.cacheFillReserveBytes(poolMegabytes * megabyte, loadMegabytes * megabyte)).isEqualTo(reserveMegabytes * megabyte);
    }

    @Test
    void testDamagedCacheFallsBackToObject()
            throws Exception
    {
        TieredSpillStorage storage = storage();
        ExecutionContext context = context(task());
        SpillRunHandle run = writeRun(storage, context, 1, 300 * KB, new SpillRunHints(MULTI_READ, LOCAL_FIRST));
        fillDisk();
        assertRunPages(readRun(storage, run, context), run, 1);
        remoteIo.awaitIdle();

        // The first bytes of the third block belong to a frame that starts in the second.
        String key = getOnlyElement(store.objects().keySet());
        byte[] object = store.objects().get(key);
        byte[] block = Arrays.copyOfRange(object, 2 * SIZE_FLOOR, 3 * SIZE_FLOOR);
        Path damagedFile = findCachedBlock(block);
        block[0]++;
        Files.write(damagedFile, block);
        int files = listFiles(spillPath).size();
        // Without the first block, the reader that finds the damage has the object open. It does not matter if that fails to close.
        Files.delete(findCachedBlock(Arrays.copyOf(object, SIZE_FLOOR)));
        store.fail(Operation.CLOSE_INPUT, 1);
        int reads = store.reads().size();
        try (SpillRunReader reader = storage.openRun(run, LONGS, SMALL_BUFFERS, context)) {
            assertRunPages(readPages(reader), run, 1);
            // What was damaged is read twice.
            assertThat(reader.readDiskBytes()).isGreaterThan(run.diskBytes());
        }
        remoteIo.awaitIdle();
        assertThat(store.reads().get(reads)).isEqualTo(new Read(key, 0, SIZE_FLOOR));
        // The rest of the run came from the object, starting with the damaged frame.
        List<Read> direct = store.reads().subList(reads + 1, store.reads().size());
        assertThat(direct.getFirst().offset()).isBetween(2L * SIZE_FLOOR - 2 * KB, 2L * SIZE_FLOOR - 1);
        assertThat(direct.stream().mapToLong(Read::length).sum()).isEqualTo(run.diskBytes() - direct.getFirst().offset());
        assertThat(listFiles(spillPath)).hasSizeLessThan(files);

        // The damaged block is replaced, so it does no harm again.
        assertRunPages(readRun(storage, run, context), run, 1);
        remoteIo.awaitIdle();
        assertThat(listFiles(spillPath)).hasSize(files);
        reads = store.reads().size();
        assertRunPages(readRun(storage, run, context), run, 1);
        assertThat(store.reads()).hasSize(reads);

        // When the object is damaged, reading it once more does not help.
        storage.deleteRun(run);
        remoteIo.awaitIdle();
        SpillRunHandle damaged = writeRun(storage, context, 2, 300 * KB, new SpillRunHints(MULTI_READ, LOCAL_FIRST));
        fillDisk();
        store.damage(getOnlyElement(store.objects().keySet()), 2 * SIZE_FLOOR);
        int readsBefore = store.reads().size();
        assertTrinoExceptionThrownBy(() -> readRun(storage, damaged, context)).hasErrorCode(CORRUPT_PAGE);
        remoteIo.awaitIdle();
        assertThat(store.reads().size() - readsBefore).isLessThanOrEqualTo(2 * 5);
        storage.deleteRun(damaged);
    }

    @Test
    void testDamagedCacheFallsBackToObjectForSegment()
            throws Exception
    {
        TieredSpillStorage storage = storage();
        List<Slice> pages = segmentPages(1, 300 * KB);
        SpilledSegment segment = writeSegment(storage, task(), pages);
        fillDisk();
        assertThat(readSegment(storage, segment, 0, pages.size())).isEqualTo(pages);
        remoteIo.awaitIdle();

        byte[] block = Arrays.copyOfRange(getOnlyElement(store.objects().values()), SIZE_FLOOR, 2 * SIZE_FLOOR);
        Path damagedFile = findCachedBlock(block);
        block[100]++;
        Files.write(damagedFile, block);
        int reads = store.reads().size();
        assertThat(readSegment(storage, segment, 0, pages.size())).isEqualTo(pages);
        assertThat(store.reads().subList(reads, store.reads().size()))
                .containsExactly(new Read(getOnlyElement(store.objects().keySet()), 0, (int) segment.handle().diskBytes()));
        assertThat(damagedFile).doesNotExist();
        storage.deleteSegment(segment.handle());
    }

    @Test
    void testDeleteSegmentDuringRemoteRead()
    {
        TieredSpillStorage storage = storage(noDisk, NONE);
        SpilledSegment segment = writeSegment(storage, task(), segmentPages(1, 100 * KB));
        try (Hold hold = store.hold(Operation.READ)) {
            ListenableFuture<List<Slice>> read = storage.readPages(segment.handle(), 0, segment.handle().diskBytes());
            hold.awaitReached();
            storage.deleteSegment(segment.handle());
            assertThat(read).isNotDone();
        }
        // Whether the read succeeds does not matter, but it must not leave anything.
        remoteIo.awaitIdle();
    }

    private Path findCachedBlock(byte[] block)
            throws Exception
    {
        for (Path file : listFiles(spillPath)) {
            if (Arrays.equals(Files.readAllBytes(file), block)) {
                return file;
            }
        }
        throw new AssertionError("Block is not cached");
    }

    @Test
    void testDeletionIsBatchedAndRetried()
    {
        TieredSpillStorage storage = storage(noDisk, NONE);
        ExecutionContext context = context(task());
        SpillRunHandle retried = writeRun(storage, context, 1, 100 * KB);
        store.fail(Operation.DELETE, 1);
        storage.deleteRun(retried);
        remoteIo.awaitIdle();
        // The object is still there, and so is its charge.
        assertThat(store.objects()).hasSize(1);
        assertThat(storage.getRemoteSpillSpace().getCurrentBytes()).isEqualTo(retried.diskBytes());
        scheduler.runRetries();
        remoteIo.awaitIdle();
        assertThat(store.objects()).isEmpty();
        assertThat(storage.getRemoteSpillSpace().getCurrentBytes()).isZero();

        // Deletions that arrive during a request go together, a thousand at a time.
        SpillRunHandle first = writeRun(storage, context, 2, 100 * KB);
        try (Hold hold = store.hold(Operation.DELETE)) {
            storage.deleteRun(first);
            hold.awaitReached();
            storage.deleteQueryRuns(new QueryId("other_query"), LongStream.range(0, 1500).mapToObj(id -> "key" + id).toList());
        }
        remoteIo.awaitIdle();
        assertThat(store.deleteRequests()).containsExactly(1, 1, 1, 1000, 500);

        // An object that cannot be deleted is left to the storage, and stops counting.
        SpillRunHandle orphan = writeRun(storage, context, 3, 100 * KB);
        store.fail(Operation.DELETE, 5);
        storage.deleteRun(orphan);
        for (int retry = 0; retry < 4; retry++) {
            remoteIo.awaitIdle();
            assertThat(storage.getRemoteSpillSpace().getCurrentBytes()).isEqualTo(orphan.diskBytes());
            scheduler.runRetries();
        }
        remoteIo.awaitIdle();
        assertThat(storage.getRemoteSpillSpace().getCurrentBytes()).isZero();
        storage.deleteQueryRuns(QUERY_ID, store.objects().keySet());
    }

    @Test
    void testFailedLocalDeleteReleasesEverything()
            throws Exception
    {
        TieredSpillStorage storage = storage();
        ExecutionContext context = context(task());
        SpillRunHandle run = writeRun(storage, context, 1, 100 * KB, EAGER_REMOTE);
        remoteIo.awaitIdle();
        // A directory with something in it cannot be deleted like a file.
        Path file = getOnlyElement(listFiles(spillPath));
        Files.delete(file);
        Files.createDirectory(file);
        Path blocker = Files.createFile(file.resolve("blocker"));
        assertTrinoExceptionThrownBy(() -> storage.deleteRun(run)).hasMessage("Failed to delete spill file " + file);
        assertThat(spillSpace.getCurrentBytes()).isZero();
        storage.deleteRun(run);
        Files.delete(blocker);
        Files.delete(file);
        // The next reading of the disk finds the space.
        ticker.increment(1, SECONDS);
    }

    @Test
    void testDestroy()
            throws Exception
    {
        config.setMaxConcurrentUploads(1);
        config.setWriteBufferPoolSize(DataSize.ofBytes(SIZE_FLOOR));
        TieredSpillStorage storage = storage();
        ExecutionContext context = context(task());
        SpillRunHandle uploading = writeRun(storage, context, 1, 100 * KB);
        SpillRunHandle queued = writeRun(storage, context, 2, 100 * KB);
        List<SpillRunHandle> deleted = ImmutableList.of(3, 4).stream()
                .map(seed -> writeRun(storage, context, seed, 50 * KB, EAGER_REMOTE))
                .collect(toImmutableList());
        remoteIo.awaitIdle();
        TieredSpillStorage remoteOnly = storage(noDisk, NONE);
        SpillRunHandle pending = writeRun(remoteOnly, context, 6, 10 * KB);

        spillSpace.reserve(DISK_BUDGET);
        SpillRunWriter writer = storage.createRun(LONGS, SMALL_BUFFERS, context);
        writer.append(page(5, 0));
        BlockingControl waitingControl = new BlockingControl();
        Future<?> waitingWriter = drivers.submit(() -> storage.createRun(LONGS, SMALL_BUFFERS, context(task(), waitingControl)));
        waitingControl.awaitBlocked();
        spillSpace.free(DISK_BUDGET);

        try (Hold upload = store.hold(Operation.WRITE); Hold delete = store.hold(Operation.DELETE)) {
            BlockingControl uploadingControl = new BlockingControl();
            BlockingControl queuedControl = new BlockingControl();
            Future<?> uploadingPublisher = drivers.submit(() -> storage.publishRun(uploading, context(task(), uploadingControl)));
            uploadingControl.awaitBlocked();
            upload.awaitReached();
            Future<?> queuedPublisher = drivers.submit(() -> storage.publishRun(queued, context(task(), queuedControl)));
            queuedControl.awaitBlocked();
            deleted.forEach(storage::deleteRun);
            delete.awaitReached();

            AtomicBoolean storeIdle = new AtomicBoolean();
            Thread destroyer = Thread.ofPlatform().daemon().start(() -> {
                storage.destroy();
                storeIdle.set(remoteIo.isTerminated());
            });
            // Waiting drivers fail. Shutdown waits for the pending deletions, and for the upload that was running.
            for (Future<?> failed : ImmutableList.of(waitingWriter, queuedPublisher)) {
                assertTrinoExceptionThrownBy(() -> getFutureValue(failed)).hasErrorCode(SERVER_SHUTTING_DOWN);
            }
            awaitTimedWait(destroyer);
            assertThat(remoteIo.isShutdown()).isFalse();
            delete.release();
            assertEventually(new Duration(10, SECONDS), () -> assertThat(remoteIo.isShutdown()).isTrue());
            awaitTimedWait(destroyer);
            assertThat(store.objects()).isEmpty();
            upload.release();
            assertTrinoExceptionThrownBy(() -> getFutureValue(uploadingPublisher)).hasErrorCode(SERVER_SHUTTING_DOWN);
            destroyer.join(SECONDS.toMillis(10));
            assertThat(destroyer.isAlive()).isFalse();
            assertThat(storeIdle).isTrue();
        }
        writer.close();
        storage.deleteTaskRuns(context.taskId());

        // A run that is only in memory does not survive, and does not leave its memory behind.
        remoteOnly.destroy();
        assertThat(remoteOnly.getWriteBufferBytes()).isZero();
        assertThat(remoteOnly.getRemoteSpillSpace().getCurrentBytes()).isZero();
        assertTrinoExceptionThrownBy(() -> readRun(remoteOnly, pending, context))
                .hasErrorCode(SERVER_SHUTTING_DOWN)
                .hasMessageContaining("was lost")
                .hasRootCauseMessage("Spill storage is shut down");
        remoteOnly.deleteTaskRuns(context.taskId());
    }

    private static void awaitTimedWait(Thread thread)
    {
        assertEventually(new Duration(10, SECONDS), () -> assertThat(thread.getState()).isEqualTo(Thread.State.TIMED_WAITING));
    }

    /// A driver that is still ending waits for its write in `close`, so the write has to run.
    @Test
    void testDestroyKeepsQueuedLocalWrites()
            throws Exception
    {
        ExecutorService localIo = newFixedThreadPool(1, daemonThreadsNamed("test-local-io-%s"));
        TieredSpillStorage storage = storage(diskManager, NONE, localIo);
        CountDownLatch released = new CountDownLatch(1);
        localIo.execute(() -> awaitUninterruptibly(released));
        SpillRunWriter writer = storage.createRun(LONGS, SMALL_BUFFERS, context(task()));
        // The first of the two buffers is full.
        for (int i = 0; writer.writtenDiskBytes() < 5 * KB; i++) {
            writer.append(page(1, i));
        }
        storage.destroy();
        released.countDown();
        drivers.submit(writer::close).get(10, SECONDS);
    }

    @Test
    void testSegmentsAfterDestroy()
            throws Exception
    {
        ThreadPoolExecutor localIo = new ThreadPoolExecutor(1, 1, 0, SECONDS, new LinkedBlockingQueue<>(), daemonThreadsNamed("test-local-io-%s"));
        TieredSpillStorage storage = storage(diskManager, NONE, localIo);
        TaskContext task = task();
        List<Slice> pages = segmentPages(1, 100 * KB);
        CountDownLatch released = new CountDownLatch(1);
        localIo.execute(() -> awaitUninterruptibly(released));
        ListenableFuture<SpilledSegment> write = storage.writeSegment(task.getTaskId(), spillContext(task), () -> pages);
        while (localIo.getQueue().isEmpty()) {
            Thread.onSpinWait();
        }
        TestingReclaimableDiskCache cache = fillDiskWithCache();
        ListenableFuture<SpilledSegment> waiting = storage.writeSegment(task.getTaskId(), spillContext(task), () -> pages);
        awaitReclaim(cache);
        // The write belongs to the caller, also when the task ends.
        storage.deleteTaskRuns(task.getTaskId());
        // Shutdown waits for the write that already has its place in the queue.
        Future<?> destroyed = drivers.submit(storage::destroy);
        while (!localIo.isShutdown()) {
            Thread.onSpinWait();
        }
        // The other write gets its disk space too late.
        cache.completeReclaims();
        assertTrinoExceptionThrownBy(() -> getFutureValue(waiting)).hasErrorCode(SERVER_SHUTTING_DOWN);
        released.countDown();
        SpilledSegment segment = getFutureValue(write);
        destroyed.get(10, SECONDS);
        assertThat(listFiles(spillPath)).hasSize(1);
        assertThat(spillSpace.getCurrentBytes()).isEqualTo(segment.handle().diskBytes());
        assertThat(disks.headroomBytes()).isEqualTo(disk.totalBytes() - segment.handle().diskBytes());

        for (ListenableFuture<?> failed : ImmutableList.of(
                storage.writeSegment(task.getTaskId(), spillContext(task), () -> pages),
                storage.readPages(segment.handle(), 0, segment.handle().diskBytes()),
                storage.publishSegments(ImmutableList.of(segment.handle())))) {
            assertTrinoExceptionThrownBy(() -> getFutureValue(failed)).hasErrorCode(SERVER_SHUTTING_DOWN);
        }
        storage.deleteSegment(segment.handle());
    }

    /// Everything at once, on a disk and pools that are too small for it. This
    /// checks that every run reads back what was written, whatever moves it
    /// meanwhile, that nobody gets stuck, and through [#tearDown] that nothing
    /// is left.
    @RepeatedTest(5)
    void testConcurrentUse()
            throws Exception
    {
        int threads = 16;
        int runsPerThread = 40;
        config
                .setMaxConcurrentUploads(2)
                // Two writers that still stage bytes, or more once they stream
                .setWriteBufferPoolSize(DataSize.ofBytes(2 * (SIZE_FLOOR + 2048 * KB + store.outputBufferBytes())))
                .setReadBufferPoolSize(DataSize.ofBytes(3 * SIZE_FLOOR));
        ExecutorService localIo = newFixedThreadPool(2, daemonThreadsNamed("test-local-io-%s"));
        // Room to reserve ahead for some of the writers only
        disk.setTotal(4 * MEGABYTE.inBytes());
        ticker.increment(1, SECONDS);
        TieredSpillStorage storage = storage(diskManager, NONE, localIo);
        // Runs that any thread may read, while any thread may delete them.
        ConcurrentLinkedQueue<SharedRun> sharedRuns = new ConcurrentLinkedQueue<>();
        ConcurrentLinkedQueue<SharedSegment> sharedSegments = new ConcurrentLinkedQueue<>();
        ConcurrentLinkedQueue<SpillRunDescriptor> published = new ConcurrentLinkedQueue<>();
        AtomicBoolean finished = new AtomicBoolean();
        Future<?> reclaimer = drivers.submit(() -> {
            while (!finished.get()) {
                ticker.increment(1, SECONDS);
                diskManager.reconcile();
                // Each step makes the last reading of the disk stale, and the drivers wait for the next one.
                sleepUninterruptibly(1, MILLISECONDS);
            }
        });
        CountDownLatch start = new CountDownLatch(1);
        List<Future<?>> workers = new ArrayList<>();
        for (int thread = 0; thread < threads; thread++) {
            int seed = thread;
            // One query limit is so small that its runs also move while they are written.
            TaskContext task = task(DataSize.of(seed % 4 == 0 ? 150 : 1_000_000, KILOBYTE));
            ExecutionContext context = context(task);
            workers.add(drivers.submit(() -> {
                Random random = new Random(seed);
                List<SharedRun> ownRuns = new ArrayList<>();
                List<SharedSegment> ownSegments = new ArrayList<>();
                awaitUninterruptibly(start);
                for (int i = 0; i < runsPerThread; i++) {
                    int runSeed = seed * runsPerThread + i;
                    long bytes = random.nextInt(1, random.nextBoolean() ? 300 : 40) * KB;
                    if (random.nextInt(10) == 0) {
                        SpillRunWriter aborted = storage.createRun(LONGS, SMALL_BUFFERS, context);
                        for (int page = 0; aborted.writtenDiskBytes() < bytes; page++) {
                            aborted.append(page(runSeed, page));
                        }
                        aborted.close();
                        continue;
                    }
                    DurabilityMode durability = random.nextInt(4) == 0 ? EAGER_REMOTE : LOCAL_FIRST;
                    ReadPattern readPattern = random.nextBoolean() ? MULTI_READ : READ_ONCE;
                    SpillRunHandle handle = writeRun(storage, context, runSeed, bytes, new SpillRunHints(readPattern, durability));
                    SharedRun written = new SharedRun(handle, runSeed, new AtomicBoolean());
                    ownRuns.add(written);
                    sharedRuns.add(written);
                    Optional<SpillRunDescriptor> descriptor = Optional.empty();
                    if (random.nextInt(5) == 0) {
                        // Only this thread's own run, which may be deleted at any time.
                        try {
                            descriptor = Optional.of(storage.publishRun(written.handle(), context));
                            published.add(descriptor.get());
                        }
                        catch (RuntimeException e) {
                            checkDeleted(written.deleted(), e);
                        }
                    }
                    for (SharedRun run : sharedRuns) {
                        if (random.nextInt(4) == 0) {
                            try {
                                assertRunPages(readRun(storage, run.handle(), context), run.handle(), run.seed());
                            }
                            catch (RuntimeException e) {
                                checkDeleted(run.deleted(), e);
                            }
                        }
                    }
                    if (random.nextInt(3) == 0) {
                        List<Slice> pages = segmentPages(runSeed, bytes);
                        SharedSegment segment = new SharedSegment(writeSegment(storage, task, pages), pages, new AtomicBoolean());
                        ownSegments.add(segment);
                        sharedSegments.add(segment);
                    }
                    for (SharedSegment segment : sharedSegments) {
                        if (random.nextInt(4) == 0) {
                            int startPage = random.nextInt(segment.pages().size());
                            int endPage = random.nextInt(startPage, segment.pages().size()) + 1;
                            try {
                                assertThat(readSegment(storage, segment.segment(), startPage, endPage)).isEqualTo(segment.pages().subList(startPage, endPage));
                            }
                            catch (RuntimeException e) {
                                checkDeleted(segment.deleted(), e);
                            }
                        }
                    }
                    if (sharedSegments.size() > 6) {
                        SharedSegment victim = sharedSegments.poll();
                        if (victim != null) {
                            victim.deleted().set(true);
                            storage.deleteSegment(victim.segment().handle());
                        }
                    }
                    if (random.nextInt(5) == 0) {
                        // A task hands over many small runs, and two consumers attach each of them.
                        List<SpillRunHandle> movedRuns = IntStream.range(0, 4)
                                .mapToObj(_ -> writeRun(storage, context, runSeed, random.nextInt(1, 40) * KB))
                                .collect(toImmutableList());
                        storage.deleteRun(movedRuns.getFirst());
                        List<SpillRunHandle> remaining = movedRuns.subList(1, 4);
                        List<SpillRunDescriptor> moved = storage.publishRuns(remaining, context);
                        published.addAll(moved);
                        remaining.forEach(storage::deleteRun);
                        for (SpillRunDescriptor member : moved) {
                            SpillRunHandle one = storage.attachRun(member, LONGS, context.taskId(), AttachMode.SHARED);
                            SpillRunHandle two = storage.attachRun(member, LONGS, context.taskId(), AttachMode.SHARED);
                            assertRunPages(readRun(storage, one, context), one, runSeed);
                            storage.deleteRun(one);
                            assertRunPages(readRun(storage, two, context), two, runSeed);
                        }
                    }
                    if (sharedRuns.size() > 6) {
                        SharedRun victim = sharedRuns.poll();
                        if (victim != null) {
                            victim.deleted().set(true);
                            storage.deleteRun(victim.handle());
                        }
                    }
                    if (descriptor.isPresent()) {
                        SpillRunHandle attached = storage.attachRun(descriptor.get(), LONGS, context.taskId(), AttachMode.EXCLUSIVE);
                        assertRunPages(readRun(storage, attached, context), attached, runSeed);
                        // Others may still read the object through the original run.
                        written.deleted().set(true);
                        storage.deleteRun(attached);
                    }
                }
                ownRuns.forEach(run -> run.deleted().set(true));
                ownSegments.forEach(segment -> segment.deleted().set(true));
                storage.deleteTaskRuns(context.taskId());
            }));
        }
        start.countDown();
        try {
            for (Future<?> worker : workers) {
                worker.get(50, SECONDS);
            }
        }
        finally {
            finished.set(true);
        }
        reclaimer.get();
        storage.deleteQueryRuns(QUERY_ID, published.stream().map(SpillRunDescriptor::remoteKey).collect(toImmutableList()));
        // Segments are deleted in the background.
        localIo.shutdown();
        assertThat(localIo.awaitTermination(10, SECONDS)).isTrue();
        // The test is only worth something if runs took every way out.
        assertThat(storage.getStats().getRunsMovedMidWrite().getTotalCount()).isPositive();
        assertThat(storage.getStats().getRemoteReadBytes().getTotalCount()).isPositive();
        assertThat(storage.getStats().getSmallChunkReaders().getTotalCount()).isPositive();
        assertThat(published).anyMatch(SpillRunDescriptor::bundled);
        assertThat(storage.getStats().getCachedReadBytes().getTotalCount()).isPositive();
    }

    private record SharedRun(SpillRunHandle handle, int seed, AtomicBoolean deleted) {}

    private record SharedSegment(SpilledSegment segment, List<Slice> pages, AtomicBoolean deleted) {}

    private static void checkDeleted(AtomicBoolean deleted, RuntimeException failure)
    {
        if (!deleted.get()) {
            throw failure;
        }
    }
}
