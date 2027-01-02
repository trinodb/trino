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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.ListeningExecutorService;
import com.google.inject.Inject;
import io.airlift.slice.Slice;
import io.airlift.units.DataSize;
import io.trino.FeaturesConfig;
import io.trino.disk.LocalDiskDevice;
import io.trino.disk.LocalDiskSpaceManager;
import io.trino.execution.TaskId;
import io.trino.execution.buffer.CompressionCodec;
import io.trino.execution.buffer.PageDeserializer;
import io.trino.execution.buffer.PageSerializer;
import io.trino.execution.buffer.PagesSerdeFactory;
import io.trino.execution.v2.ExecutionContext;
import io.trino.operator.SpillContext;
import io.trino.plugin.base.util.UncheckedCloser;
import io.trino.spi.Page;
import io.trino.spi.QueryId;
import io.trino.spi.block.BlockEncodingSerde;
import io.trino.spi.disk.DiskSpaceManager;
import io.trino.spi.type.Type;
import io.trino.spiller.NodeSpillConfig;
import io.trino.spiller.SpillerStats;
import jakarta.annotation.Nullable;
import jakarta.annotation.PreDestroy;

import javax.crypto.SecretKey;

import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Future;
import java.util.function.Supplier;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.Iterators.transform;
import static com.google.common.util.concurrent.MoreExecutors.listeningDecorator;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.concurrent.Threads.virtualThreadsNamed;
import static io.trino.execution.buffer.CompressionCodec.NONE;
import static io.trino.execution.buffer.PagesSerdeFactory.SERIALIZED_PAGE_DEFAULT_BLOCK_SIZE_IN_BYTES;
import static io.trino.execution.buffer.PagesSerdeUtil.readSerializedPages;
import static io.trino.execution.buffer.PagesSerdes.createSpillingPagesSerdeFactory;
import static io.trino.plugin.base.util.Closables.closeAllSuppress;
import static io.trino.util.Ciphers.createRandomAesEncryptionKey;
import static java.lang.Math.min;
import static java.lang.Math.toIntExact;
import static java.nio.file.StandardOpenOption.READ;
import static java.nio.file.StandardOpenOption.WRITE;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.Executors.newFixedThreadPool;
import static java.util.concurrent.Executors.newThreadPerTaskExecutor;

/// Spill runs on local disk as stock's spill serialization: compressed with
/// the node's spill codec, and encrypted with a key per run when spill
/// encryption is on. The key stays with the run until it is deleted, so a run
/// can be read more than once. Each run charges its serialized bytes to the
/// spill context of the operator that wrote it, which enforces the query and
/// node spill limits, and releases exactly that charge when deleted.
/// It also reserves its disk space from the node's [DiskSpaceManager] before it
/// writes.
///
/// The segments of [SpillSegmentStore] are always encrypted, because their format
/// is the same everywhere.
///
/// The driver thread serializes and deserializes. Disk IO runs on the IO
/// executor, at most one buffer in flight per writer or reader, so each keeps
/// within its two buffers of `bufferBytes / 2`.
public final class LocalSpillStorage
        implements SpillStorage, SpillSegmentStore
{
    @VisibleForTesting
    static final int MIN_BUFFER_BYTES = 4 * 1024;
    static final int MAX_BUFFER_BYTES = 1024 * 1024;

    private final ListeningExecutorService executor;
    private final PagesSerdeFactory serdeFactory;
    private final SpillerStats spillerStats;
    private final boolean encryptionEnabled;
    private final int serdeBufferCount;
    // Waits for disk space ahead of a segment, which can take long, so it must not hold an IO thread.
    private final ListeningExecutorService segmentExecutor = listeningDecorator(newThreadPerTaskExecutor(virtualThreadsNamed("v2-spill-segment#v%s")));
    private final SpillDisks disks;
    private final Map<String, SealedRun> runs = new ConcurrentHashMap<>();
    private final Map<String, TieredRun> segments = new ConcurrentHashMap<>();
    private final Map<LocalRunOutput, SpillRunWriter> writers = new ConcurrentHashMap<>();
    private final Map<LocalRunInput, SpillRunReader> readers = new ConcurrentHashMap<>();

    @Inject
    public LocalSpillStorage(BlockEncodingSerde blockEncodingSerde, SpillerStats spillerStats, DiskSpaceManager diskSpaceManager, FeaturesConfig featuresConfig, NodeSpillConfig nodeSpillConfig)
    {
        // TODO: share the stock spiller's IO executor, so a node keeps to `spiller-threads` across both engines
        this(listeningDecorator(newFixedThreadPool(featuresConfig.getSpillerThreads(), daemonThreadsNamed("v2-spill-io-%s"))),
                blockEncodingSerde,
                spillerStats,
                new SpillDisks(diskSpaceManager, featuresConfig, nodeSpillConfig),
                nodeSpillConfig.getSpillCompressionCodec(),
                nodeSpillConfig.isSpillEncryptionEnabled());
    }

    @VisibleForTesting
    public LocalSpillStorage(
            ListeningExecutorService executor,
            BlockEncodingSerde blockEncodingSerde,
            SpillerStats spillerStats,
            List<Path> spillPaths,
            double maxUsedSpaceThreshold,
            CompressionCodec compressionCodec,
            boolean encryptionEnabled)
    {
        this(executor, blockEncodingSerde, spillerStats, new LocalDiskSpaceManager(), spillPaths, maxUsedSpaceThreshold, compressionCodec, encryptionEnabled);
    }

    @VisibleForTesting
    public LocalSpillStorage(
            ListeningExecutorService executor,
            BlockEncodingSerde blockEncodingSerde,
            SpillerStats spillerStats,
            DiskSpaceManager diskSpaceManager,
            List<Path> spillPaths,
            double maxUsedSpaceThreshold,
            CompressionCodec compressionCodec,
            boolean encryptionEnabled)
    {
        this(executor,
                blockEncodingSerde,
                spillerStats,
                new SpillDisks(diskSpaceManager, LocalDiskDevice::resolve, spillPaths, maxUsedSpaceThreshold, DataSize.ofBytes(Long.MAX_VALUE)),
                compressionCodec,
                encryptionEnabled);
    }

    /// The storage owns the executor and the disks.
    private LocalSpillStorage(
            ListeningExecutorService executor,
            BlockEncodingSerde blockEncodingSerde,
            SpillerStats spillerStats,
            SpillDisks disks,
            CompressionCodec compressionCodec,
            boolean encryptionEnabled)
    {
        this.executor = requireNonNull(executor, "executor is null");
        this.serdeFactory = createSpillingPagesSerdeFactory(blockEncodingSerde, compressionCodec);
        this.spillerStats = requireNonNull(spillerStats, "spillerStats is null");
        this.encryptionEnabled = encryptionEnabled;
        // The page serde keeps one block to compress and one to encrypt.
        this.serdeBufferCount = (compressionCodec == NONE ? 0 : 1) + (encryptionEnabled ? 1 : 0);
        this.disks = requireNonNull(disks, "disks is null");
    }

    @PreDestroy
    public void destroy()
    {
        // Segments that wait for disk space give up.
        segmentExecutor.shutdownNow();
        // Dropped IO would otherwise never complete, and closing its writer or reader waits for it.
        for (Runnable task : executor.shutdownNow()) {
            if (task instanceof Future<?> io) {
                io.cancel(false);
            }
            else {
                // Nobody waits for the deletion of a segment, and nobody else would do it.
                task.run();
            }
        }
        disks.close();
    }

    @Override
    public long writerSerdeBufferBytes(long pageBytes)
    {
        return blockBufferBytes(pageBytes);
    }

    @Override
    public long readerSerdeBufferBytes(long pageBytes)
    {
        return blockBufferBytes(pageBytes);
    }

    private long blockBufferBytes(long pageBytes)
    {
        // TODO (https://github.com/trinodb/trino/issues/33039) Count the serialized page too. Local spill does not
        //  reserve memory for it yet.
        return serdeBufferCount * min(SERIALIZED_PAGE_DEFAULT_BLOCK_SIZE_IN_BYTES, pageBytes);
    }

    /// The hints are about placement, and there is only one place.
    @Override
    public SpillRunWriter createRun(List<Type> types, long bufferBytes, SpillRunHints hints, ExecutionContext context)
    {
        requireNonNull(hints, "hints is null");
        List<Type> runTypes = ImmutableList.copyOf(types);
        int buffer = bufferSize(bufferBytes);
        requireNonNull(context, "context is null");
        Optional<SecretKey> encryptionKey = Optional.empty();
        if (encryptionEnabled) {
            encryptionKey = Optional.of(createRandomAesEncryptionKey());
        }
        PageSerializer serializer = serdeFactory.createSerializer(encryptionKey);
        // Closing the run's own space and context releases exactly what the run reserved.
        Path path = disks.nextPath();
        LocalRunSpace space = new LocalRunSpace(disks.openAccount(path), context.newLocalSpillContext());
        LocalSpillFile file = disks.createFile(path, context.queryId(), space);
        FileChannel channel;
        try {
            channel = file.open(WRITE);
        }
        catch (Throwable failure) {
            closeAllSuppress(failure, file::delete);
            throw failure;
        }
        LocalRunOutput output = new LocalRunOutput(context, file, space, channel, runTypes, encryptionKey);
        SpillRunWriter writer;
        try {
            writer = new BufferedRunWriter(runTypes.size(), (page, _) -> ImmutableList.of(serializer.serialize(page)), output, spillerStats, buffer, context);
        }
        catch (Throwable failure) {
            closeAllSuppress(failure, channel, file::delete);
            throw failure;
        }
        writers.put(output, writer);
        return writer;
    }

    @Override
    public SpillRunReader openRun(SpillRunHandle handle, List<Type> types, long bufferBytes, ExecutionContext context)
    {
        SealedRun run = getRun(handle, types);
        return openRunRange(run, 0, run.diskBytes(), bufferBytes, context);
    }

    @Override
    public SpillRunReader openRunRange(SpillRunHandle handle, List<Type> types, long offset, long length, long bufferBytes, ExecutionContext context)
    {
        SealedRun run = getRun(handle, types);
        checkRange(handle, offset, length);
        return openRunRange(run, offset, length, bufferBytes, context);
    }

    private SealedRun getRun(SpillRunHandle handle, List<Type> types)
    {
        SealedRun run = runs.get(handle.id());
        checkArgument(run != null, "Spill run %s does not exist", handle.id());
        checkArgument(run.types().equals(types), "Spill run %s has types %s, not %s", handle.id(), run.types(), types);
        return run;
    }

    private SpillRunReader openRunRange(SealedRun run, long offset, long length, long bufferBytes, ExecutionContext context)
    {
        int requestedBuffer = bufferSize(bufferBytes);
        requireNonNull(context, "context is null");
        if (length == 0) {
            return new EmptyRunReader();
        }
        // A short range needs no more than its own size.
        int buffer = toIntExact(min(requestedBuffer, length));
        FileChannel channel = run.file().open(READ);
        LocalRunInput input = new LocalRunInput(context.taskId(), run.file(), channel, offset + length);
        SpillRunReader reader;
        try {
            PageDeserializer deserializer = serdeFactory.createDeserializer(run.encryptionKey());
            reader = new BufferedRunReader(
                    input,
                    offset,
                    offset + length,
                    // Each serialized page is copied out of the stream, so a page never shares a buffer that IO reuses.
                    stream -> transform(readSerializedPages(stream), deserializer::deserialize),
                    buffer,
                    executor,
                    context);
        }
        catch (Throwable failure) {
            closeAllSuppress(failure, channel);
            throw failure;
        }
        readers.put(input, reader);
        return reader;
    }

    @Override
    public void deleteRun(SpillRunHandle handle)
    {
        deleteRun(handle.id());
    }

    private void deleteRun(String id)
    {
        SealedRun run = runs.remove(id);
        if (run != null) {
            run.file().delete();
        }
    }

    /// Backstop for task teardown, once every driver of the task has finished:
    /// close the task's open readers, abort its unsealed runs, and delete its
    /// remaining runs and segments, releasing their spill space.
    @Override
    public void deleteTaskRuns(TaskId taskId)
    {
        requireNonNull(taskId, "taskId is null");
        // The closer runs last registered first, so readers and writers settle
        // their IO and close their files before any run is deleted.
        try (UncheckedCloser closer = UncheckedCloser.create()) {
            runs.forEach((id, run) -> {
                if (run.taskId().equals(taskId)) {
                    closer.register(() -> deleteRun(id));
                }
            });
            segments.forEach((id, segment) -> {
                if (segment.identity().taskId().equals(taskId) && segments.remove(id, segment)) {
                    closer.register(segment::delete);
                }
            });
            writers.forEach((output, writer) -> {
                if (output.context.taskId().equals(taskId)) {
                    closer.register(writer);
                }
            });
            readers.forEach((input, reader) -> {
                if (input.taskId.equals(taskId)) {
                    closer.register(reader);
                }
            });
        }
    }

    @Override
    public boolean isRemote(SpillRunHandle handle)
    {
        return false;
    }

    @Override
    public int maxRemoteMergeFanIn()
    {
        return Integer.MAX_VALUE;
    }

    @Override
    public List<SpillRunDescriptor> publishRuns(List<SpillRunHandle> handles, ExecutionContext context)
    {
        throw new UnsupportedOperationException("Runs on local disk cannot be published");
    }

    @Override
    public SpillRunHandle attachRun(SpillRunDescriptor descriptor, List<Type> types, TaskId taskId, AttachMode mode)
    {
        throw new UnsupportedOperationException("Runs on local disk cannot be attached");
    }

    @Override
    public void deleteQueryRuns(QueryId queryId, Collection<String> publishedRemoteKeys) {}

    /// Waits for local disk space on a thread of its own, and takes an IO thread only to write the file.
    @Override
    public ListenableFuture<SpilledSegment> writeSegment(TaskId taskId, SpillContext spillContext, Supplier<List<Slice>> pages)
    {
        requireNonNull(taskId, "taskId is null");
        requireNonNull(spillContext, "spillContext is null");
        requireNonNull(pages, "pages is null");
        return SpillSegments.submit(segmentExecutor, () -> {
            RunIdentity identity = SpillSegments.newIdentity(taskId);
            // The waits for disk space and for a thread can be long, so ask for the pages again after them instead of holding them.
            SpilledSegment segment = SpillSegments.layOut(identity, pages.get());
            LocalSpillFile file = SpillSegments.createLocalFile(identity, segment, pages, disks, spillContext.newLocalSpillContext(), executor);
            segments.put(identity.runId(), TieredRun.local(identity, segment.handle(), System.nanoTime(), file));
            return segment;
        });
    }

    @Override
    public ListenableFuture<List<Slice>> readPages(SpillRunHandle segment, long offset, long length)
    {
        return SpillSegments.submit(executor, () -> {
            TieredRun run = segments.get(segment.id());
            checkArgument(run != null, "Spill segment %s does not exist", segment.id());
            checkRange(segment, offset, length);
            return SpillSegments.readLocalFile(run, offset, toIntExact(length))
                    .orElseThrow(() -> new IllegalArgumentException("Spill segment %s does not exist".formatted(segment.id())));
        });
    }

    @Override
    public ListenableFuture<List<SpillRunDescriptor>> publishSegments(List<SpillRunHandle> segments)
    {
        throw new UnsupportedOperationException("Segments on local disk cannot be published");
    }

    @Override
    public SpillRunHandle attachSegment(SpillRunDescriptor descriptor, TaskId taskId)
    {
        throw new UnsupportedOperationException("Segments on local disk cannot be attached");
    }

    @Override
    public void deleteSegment(SpillRunHandle segment)
    {
        TieredRun run = segments.remove(segment.id());
        if (run != null) {
            SpillSegments.deleteInBackground(run, executor);
        }
    }

    static int bufferSize(long bufferBytes)
    {
        // Two buffers per writer or reader: one on the driver, one in flight.
        long size = bufferBytes / 2;
        checkArgument(size >= MIN_BUFFER_BYTES, "%s bytes cannot fund two buffers of %s bytes", bufferBytes, MIN_BUFFER_BYTES);
        return toIntExact(min(size, MAX_BUFFER_BYTES));
    }

    static void checkRange(SpillRunHandle handle, long offset, long length)
    {
        checkArgument(offset >= 0, "offset is negative: %s", offset);
        checkArgument(length >= 0, "length is negative: %s", length);
        checkArgument(
                offset <= handle.diskBytes() && length <= handle.diskBytes() - offset,
                "Range [%s, %s + %s) exceeds spill run %s of %s bytes",
                offset,
                offset,
                length,
                handle.id(),
                handle.diskBytes());
    }

    private record SealedRun(TaskId taskId, LocalSpillFile file, List<Type> types, Optional<SecretKey> encryptionKey, long diskBytes) {}

    private final class LocalRunOutput
            implements SpillRunOutput
    {
        private final ExecutionContext context;
        private final LocalSpillFile file;
        // The file owns and closes this.
        private final LocalRunSpace space;
        private final FileChannel channel;
        private final List<Type> types;
        private final Optional<SecretKey> encryptionKey;

        private LocalRunOutput(ExecutionContext context, LocalSpillFile file, LocalRunSpace space, FileChannel channel, List<Type> types, Optional<SecretKey> encryptionKey)
        {
            this.context = context;
            this.file = file;
            this.space = space;
            this.channel = channel;
            this.types = types;
            this.encryptionKey = encryptionKey;
        }

        @Override
        public void charge(long bytes)
        {
            space.reserveOrThrow(bytes, context::awaitSpillIo);
            file.charge(bytes);
        }

        @Override
        public ListeningExecutorService prepareWrite()
        {
            return executor;
        }

        @Override
        public void write(ByteBuffer source)
        {
            space.write(file, channel, source);
        }

        @Override
        public SpillRunHandle seal(long rowCount, long uncompressedBytes, long diskBytes, int maxFrameBytes)
        {
            file.close(channel);
            space.releaseUnused();
            SpillRunHandle handle = new SpillRunHandle(file.path().toString(), rowCount, uncompressedBytes, diskBytes, maxFrameBytes);
            runs.put(handle.id(), new SealedRun(context.taskId(), file, types, encryptionKey, diskBytes));
            writers.remove(this);
            return handle;
        }

        @Override
        public void abort()
        {
            writers.remove(this);
            file.abort(channel);
        }
    }

    private static final class EmptyRunReader
            implements SpillRunReader
    {
        private boolean closed;

        @Nullable
        @Override
        public Page nextPage()
        {
            checkState(!closed, "Spill run reader is closed");
            return null;
        }

        @Override
        public long readDiskBytes()
        {
            return 0;
        }

        @Override
        public void close()
        {
            closed = true;
        }
    }

    private final class LocalRunInput
            implements SpillRunInput
    {
        private final TaskId taskId;
        private final LocalSpillFile file;
        private final FileChannel channel;
        private final long endOffset;

        private LocalRunInput(TaskId taskId, LocalSpillFile file, FileChannel channel, long endOffset)
        {
            this.taskId = taskId;
            this.file = file;
            this.channel = channel;
            this.endOffset = endOffset;
        }

        @Override
        public int read(long runOffset, ByteBuffer destination)
        {
            return file.read(channel, runOffset, endOffset, destination);
        }

        @Override
        public void close()
        {
            readers.remove(this);
            file.close(channel);
        }
    }
}
