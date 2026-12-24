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
import com.google.common.io.Closer;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.ListeningExecutorService;
import com.google.inject.Inject;
import io.airlift.log.Logger;
import io.airlift.slice.Slice;
import io.trino.FeaturesConfig;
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
import io.trino.spi.TrinoException;
import io.trino.spi.block.BlockEncodingSerde;
import io.trino.spi.type.Type;
import io.trino.spiller.NodeSpillConfig;
import io.trino.spiller.SpillPathSelector;
import io.trino.spiller.SpillerStats;
import jakarta.annotation.Nullable;
import jakarta.annotation.PreDestroy;

import javax.crypto.SecretKey;

import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicLong;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.util.concurrent.Futures.immediateVoidFuture;
import static com.google.common.util.concurrent.MoreExecutors.listeningDecorator;
import static com.google.common.util.concurrent.Uninterruptibles.getUninterruptibly;
import static io.airlift.concurrent.MoreFutures.getDone;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.trino.execution.buffer.CompressionCodec.NONE;
import static io.trino.execution.buffer.PagesSerdeFactory.SERIALIZED_PAGE_DEFAULT_BLOCK_SIZE_IN_BYTES;
import static io.trino.execution.buffer.PagesSerdeUtil.readSerializedPages;
import static io.trino.execution.buffer.PagesSerdes.createSpillingPagesSerdeFactory;
import static io.trino.plugin.base.util.Closables.closeAllSuppress;
import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static io.trino.util.Ciphers.createRandomAesEncryptionKey;
import static java.lang.Math.min;
import static java.lang.Math.toIntExact;
import static java.nio.file.StandardOpenOption.READ;
import static java.nio.file.StandardOpenOption.WRITE;
import static java.util.Objects.checkFromIndexSize;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.Executors.newFixedThreadPool;

/// Spill runs on local disk as stock's spill serialization: compressed with
/// the node's spill codec, and encrypted with a key per run when spill
/// encryption is on. The key stays with the run until it is deleted, so a run
/// can be read more than once. Each run charges its serialized bytes to the
/// spill context of the operator that wrote it, which enforces the query and
/// node spill limits, and releases exactly that charge when deleted.
///
/// The driver thread serializes and deserializes. Disk IO runs on the IO
/// executor, at most one buffer in flight per writer or reader, so each keeps
/// within its two buffers of `bufferBytes / 2`.
public final class LocalSpillStorage
        implements SpillStorage
{
    private static final Logger log = Logger.get(LocalSpillStorage.class);

    // Matches stock's spill file glob, so its startup cleanup also removes runs left by a crash.
    private static final String RUN_FILE_PREFIX = "spill-v2-";
    private static final String RUN_FILE_SUFFIX = ".bin";
    @VisibleForTesting
    static final int MIN_BUFFER_BYTES = 4 * 1024;
    private static final int MAX_BUFFER_BYTES = 1024 * 1024;

    private final ListeningExecutorService executor;
    private final PagesSerdeFactory serdeFactory;
    private final SpillerStats spillerStats;
    private final boolean encryptionEnabled;
    private final int serdeBufferCount;
    private final SpillPathSelector spillPaths;
    private final Map<String, SealedRun> runs = new ConcurrentHashMap<>();
    private final Set<RunWriter> writers = ConcurrentHashMap.newKeySet();
    private final Set<RunReader> readers = ConcurrentHashMap.newKeySet();

    @Inject
    public LocalSpillStorage(BlockEncodingSerde blockEncodingSerde, SpillerStats spillerStats, FeaturesConfig featuresConfig, NodeSpillConfig nodeSpillConfig)
    {
        // TODO: share the stock spiller's IO executor, so a node keeps to `spiller-threads` across both engines
        this(listeningDecorator(newFixedThreadPool(featuresConfig.getSpillerThreads(), daemonThreadsNamed("v2-spill-io-%s"))),
                blockEncodingSerde,
                spillerStats,
                featuresConfig.getSpillerSpillPaths(),
                featuresConfig.getSpillMaxUsedSpaceThreshold().toDouble(),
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
        this.executor = requireNonNull(executor, "executor is null");
        this.serdeFactory = createSpillingPagesSerdeFactory(blockEncodingSerde, compressionCodec);
        this.spillerStats = requireNonNull(spillerStats, "spillerStats is null");
        this.encryptionEnabled = encryptionEnabled;
        // The page serde keeps one block to compress and one to encrypt.
        this.serdeBufferCount = (compressionCodec == NONE ? 0 : 1) + (encryptionEnabled ? 1 : 0);
        this.spillPaths = new SpillPathSelector(spillPaths, maxUsedSpaceThreshold, log);
    }

    @PreDestroy
    public void destroy()
    {
        // Dropped IO would otherwise never complete, and closing its writer or reader waits for it.
        for (Runnable task : executor.shutdownNow()) {
            if (task instanceof Future<?> io) {
                io.cancel(false);
            }
        }
    }

    @Override
    public long serdeBufferBytes(long pageBytes)
    {
        return serdeBufferCount * min(SERIALIZED_PAGE_DEFAULT_BLOCK_SIZE_IN_BYTES, pageBytes);
    }

    @Override
    public SpillRunWriter createRun(List<Type> types, long bufferBytes, ExecutionContext context)
    {
        List<Type> runTypes = ImmutableList.copyOf(types);
        int buffer = bufferSize(bufferBytes);
        requireNonNull(context, "context is null");
        Optional<SecretKey> encryptionKey = Optional.empty();
        if (encryptionEnabled) {
            encryptionKey = Optional.of(createRandomAesEncryptionKey());
        }
        Path path = createRunFile(context.queryId());
        FileChannel channel;
        try {
            channel = FileChannel.open(path, WRITE);
        }
        catch (IOException e) {
            deleteFile(path);
            throw spillFailure("Failed to open spill file", path, e);
        }
        RunWriter writer;
        try {
            writer = new RunWriter(path, channel, runTypes, encryptionKey, buffer, context);
        }
        catch (Throwable failure) {
            closeAllSuppress(failure, channel, () -> deleteFile(path));
            throw failure;
        }
        writers.add(writer);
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
        checkArgument(offset >= 0, "offset is negative: %s", offset);
        checkArgument(length >= 0, "length is negative: %s", length);
        checkArgument(
                offset <= run.diskBytes() && length <= run.diskBytes() - offset,
                "Range [%s, %s + %s) exceeds spill run %s of %s bytes",
                offset,
                offset,
                length,
                handle.id(),
                run.diskBytes());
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
        FileChannel channel;
        try {
            channel = FileChannel.open(run.path(), READ);
        }
        catch (IOException e) {
            throw spillFailure("Failed to open spill file", run.path(), e);
        }
        RunReader reader;
        try {
            reader = new RunReader(run.path(), channel, offset, offset + length, serdeFactory.createDeserializer(run.encryptionKey()), buffer, context);
        }
        catch (Throwable failure) {
            closeAllSuppress(failure, channel);
            throw failure;
        }
        readers.add(reader);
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
        if (run == null) {
            return;
        }
        // Release the spill space even when the file cannot be deleted.
        try (Closer closer = Closer.create()) {
            closer.register(run.spillContext());
            closer.register(() -> deleteFile(run.path()));
        }
        catch (IOException e) {
            throw spillFailure("Failed to delete spill run", run.path(), e);
        }
    }

    /// Backstop for task teardown, once every driver of the task has finished:
    /// close the task's open readers, abort its unsealed runs, and delete its
    /// remaining runs, releasing their spill space.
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
            for (RunWriter writer : writers) {
                if (writer.taskId.equals(taskId)) {
                    closer.register(writer);
                }
            }
            for (RunReader reader : readers) {
                if (reader.taskId.equals(taskId)) {
                    closer.register(reader);
                }
            }
        }
    }

    private static int bufferSize(long bufferBytes)
    {
        // Two buffers per writer or reader: one on the driver, one in flight.
        long size = bufferBytes / 2;
        checkArgument(size >= MIN_BUFFER_BYTES, "%s bytes cannot fund two buffers of %s bytes", bufferBytes, MIN_BUFFER_BYTES);
        return toIntExact(min(size, MAX_BUFFER_BYTES));
    }

    private Path createRunFile(QueryId queryId)
    {
        Path directory = spillPaths.nextSpillPath();
        try {
            return Files.createTempFile(directory, RUN_FILE_PREFIX + queryId + "-", RUN_FILE_SUFFIX);
        }
        catch (IOException e) {
            throw spillFailure("Failed to create spill file in", directory, e);
        }
    }

    private void deleteFile(Path path)
    {
        try {
            Files.deleteIfExists(path);
        }
        catch (IOException e) {
            throw spillFailure("Failed to delete spill file", path, e);
        }
    }

    private TrinoException spillFailure(String message, Path path, IOException cause)
    {
        spillPaths.invalidateHealth();
        return new TrinoException(GENERIC_INTERNAL_ERROR, message + " " + path, cause);
    }

    /// Wait for IO without the driver, which cannot wait once it is canceled.
    /// The wait is bounded by one buffer. A failure here reached, or will
    /// reach, the owner through its own wait, so closing only needs the IO to
    /// stop using its buffer.
    private static void settle(Future<?> io)
    {
        try {
            getUninterruptibly(io);
        }
        catch (ExecutionException | CancellationException _) {
            // the owner sees the failure through its own wait
        }
    }

    private record SealedRun(TaskId taskId, Path path, List<Type> types, Optional<SecretKey> encryptionKey, SpillContext spillContext, long diskBytes) {}

    private final class RunWriter
            implements SpillRunWriter
    {
        private final TaskId taskId;
        private final Path path;
        private final FileChannel channel;
        private final List<Type> types;
        private final Optional<SecretKey> encryptionKey;
        private final PageSerializer serializer;
        private final ExecutionContext context;
        private final SpillContext spillContext;
        private final int bufferBytes;

        // filled on the driver; the spare buffer belongs to the write in flight
        @Nullable
        private byte[] buffer;
        private int bufferPosition;
        @Nullable
        private byte[] spare;
        private ListenableFuture<?> write = immediateVoidFuture();

        private long rowCount;
        private long uncompressedBytes;
        private long diskBytes;
        private boolean failed;
        private boolean sealed;
        private boolean closed;
        // Stops the IO in flight early, so close waits for at most one system call.
        private volatile boolean aborted;

        private RunWriter(Path path, FileChannel channel, List<Type> types, Optional<SecretKey> encryptionKey, int bufferBytes, ExecutionContext context)
        {
            this.taskId = context.taskId();
            this.path = path;
            this.channel = channel;
            this.types = types;
            this.encryptionKey = encryptionKey;
            this.serializer = serdeFactory.createSerializer(encryptionKey);
            this.context = context;
            // Closing the run's own context releases exactly what the run reserved.
            this.spillContext = context.newLocalSpillContext();
            this.bufferBytes = bufferBytes;
            this.buffer = new byte[bufferBytes];
        }

        @Override
        public void append(Page page)
        {
            checkArgument(page.getChannelCount() == types.size(), "Page has %s channels, but the run has %s", page.getChannelCount(), types.size());
            checkWritable();
            if (page.getPositionCount() == 0) {
                return;
            }
            try {
                Slice serialized = serializer.serialize(page);
                // Charge the disk before writing, so a query or node over its spill limit fails here.
                spillContext.updateBytes(serialized.length());
                diskBytes += serialized.length();
                spillerStats.addToTotalSpilledBytes(serialized.length());
                rowCount += page.getPositionCount();
                uncompressedBytes += page.getSizeInBytes();
                write(serialized);
            }
            catch (Throwable failure) {
                failed = true;
                throw failure;
            }
        }

        @Override
        public long writtenDiskBytes()
        {
            checkState(!closed, "Spill run is closed");
            return diskBytes;
        }

        @Override
        public SpillRunHandle seal()
        {
            checkWritable();
            try {
                if (bufferPosition > 0) {
                    flush();
                }
                context.awaitSpillIo(write);
                channel.close();
            }
            catch (IOException e) {
                failed = true;
                throw spillFailure("Failed to close spill file", path, e);
            }
            catch (Throwable failure) {
                failed = true;
                throw failure;
            }
            sealed = true;
            buffer = null;
            spare = null;
            SpillRunHandle handle = new SpillRunHandle(path.toString(), rowCount, uncompressedBytes, diskBytes);
            runs.put(handle.id(), new SealedRun(taskId, path, types, encryptionKey, spillContext, diskBytes));
            writers.remove(this);
            return handle;
        }

        @Override
        public void close()
        {
            if (closed) {
                return;
            }
            closed = true;
            buffer = null;
            if (sealed) {
                // The sealed run owns the file and its spill space.
                return;
            }
            aborted = true;
            settle(write);
            spare = null;
            writers.remove(this);
            // Release the spill space even when the file cannot be deleted.
            try (Closer closer = Closer.create()) {
                closer.register(spillContext);
                closer.register(() -> deleteFile(path));
                closer.register(channel);
            }
            catch (IOException e) {
                throw spillFailure("Failed to abort spill run", path, e);
            }
        }

        private void checkWritable()
        {
            checkState(!closed && !sealed, "Spill run is already sealed or closed");
            checkState(!failed, "Spill run failed");
        }

        private void write(Slice bytes)
        {
            int offset = 0;
            while (offset < bytes.length()) {
                int length = min(bufferBytes - bufferPosition, bytes.length() - offset);
                bytes.getBytes(offset, buffer, bufferPosition, length);
                bufferPosition += length;
                offset += length;
                if (bufferPosition == bufferBytes) {
                    flush();
                }
            }
        }

        private void flush()
        {
            // The spare buffer stays with the previous write until it settles.
            context.awaitSpillIo(write);
            byte[] full = buffer;
            int length = bufferPosition;
            if (spare == null) {
                spare = new byte[bufferBytes];
            }
            buffer = spare;
            spare = full;
            bufferPosition = 0;
            write = executor.submit(() -> writeFully(full, length));
        }

        private void writeFully(byte[] bytes, int length)
        {
            ByteBuffer source = ByteBuffer.wrap(bytes, 0, length);
            try {
                while (source.hasRemaining() && !aborted) {
                    channel.write(source);
                }
            }
            catch (IOException e) {
                throw spillFailure("Failed to spill pages to", path, e);
            }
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

    private final class RunReader
            implements SpillRunReader
    {
        private final TaskId taskId;
        private final Path path;
        private final FileChannel channel;
        private final long endOffset;
        private final PageDeserializer deserializer;
        private final int bufferBytes;
        private final ExecutionContext context;
        private final Iterator<Slice> pages;
        private final AtomicLong diskBytesRead = new AtomicLong();

        // read on the driver; the prefetch buffer belongs to the read in flight
        @Nullable
        private byte[] chunk;
        private int chunkPosition;
        private int chunkLength;
        @Nullable
        private byte[] prefetchBuffer;
        @Nullable
        private ListenableFuture<Integer> prefetch;
        private long nextReadOffset;
        private boolean closed;
        // Stops the IO in flight early, so close waits for at most one system call.
        private volatile boolean aborted;

        private RunReader(Path path, FileChannel channel, long startOffset, long endOffset, PageDeserializer deserializer, int bufferBytes, ExecutionContext context)
        {
            this.taskId = context.taskId();
            this.path = path;
            this.channel = channel;
            this.nextReadOffset = startOffset;
            this.endOffset = endOffset;
            this.deserializer = deserializer;
            this.bufferBytes = bufferBytes;
            this.context = context;
            // Each serialized page is copied out of the chunks, so a page never shares a buffer that IO reuses.
            this.pages = readSerializedPages(new ChunkInput());
            startPrefetch();
        }

        @Nullable
        @Override
        public Page nextPage()
        {
            checkState(!closed, "Spill run reader is closed");
            if (!pages.hasNext()) {
                return null;
            }
            return deserializer.deserialize(pages.next());
        }

        @Override
        public long readDiskBytes()
        {
            return diskBytesRead.get();
        }

        @Override
        public void close()
        {
            if (closed) {
                return;
            }
            closed = true;
            aborted = true;
            if (prefetch != null) {
                settle(prefetch);
                prefetch = null;
            }
            readers.remove(this);
            chunk = null;
            prefetchBuffer = null;
            try {
                channel.close();
            }
            catch (IOException e) {
                throw spillFailure("Failed to close spill file", path, e);
            }
        }

        private void startPrefetch()
        {
            if (nextReadOffset == endOffset) {
                prefetch = null;
                return;
            }
            if (prefetchBuffer == null) {
                // A range that fits one buffer never needs the second.
                prefetchBuffer = new byte[bufferBytes];
            }
            byte[] target = prefetchBuffer;
            long offset = nextReadOffset;
            int length = toIntExact(min(target.length, endOffset - offset));
            nextReadOffset += length;
            prefetch = executor.submit(() -> readFully(target, offset, length));
        }

        private int readFully(byte[] target, long offset, int length)
        {
            ByteBuffer destination = ByteBuffer.wrap(target, 0, length);
            try {
                while (destination.hasRemaining() && !aborted) {
                    int read = channel.read(destination, offset + destination.position());
                    if (read < 0) {
                        throw new EOFException("Spill file ended at %s before range end %s".formatted(offset + destination.position(), endOffset));
                    }
                    diskBytesRead.addAndGet(read);
                }
            }
            catch (IOException e) {
                throw spillFailure("Failed to read spilled pages from", path, e);
            }
            return length;
        }

        /// Returns false at the end of the run.
        private boolean nextChunk()
        {
            if (prefetch == null) {
                return false;
            }
            context.awaitSpillIo(prefetch);
            int length = getDone(prefetch);
            byte[] filled = prefetchBuffer;
            prefetchBuffer = chunk;
            chunk = filled;
            chunkPosition = 0;
            chunkLength = length;
            startPrefetch();
            return true;
        }

        private final class ChunkInput
                extends InputStream
        {
            @Override
            public int read()
            {
                if (!fillChunk()) {
                    return -1;
                }
                return chunk[chunkPosition++] & 0xFF;
            }

            @Override
            public int read(byte[] bytes, int offset, int length)
            {
                checkFromIndexSize(offset, length, bytes.length);
                if (length == 0) {
                    return 0;
                }
                if (!fillChunk()) {
                    return -1;
                }
                int read = min(length, chunkLength - chunkPosition);
                System.arraycopy(chunk, chunkPosition, bytes, offset, read);
                chunkPosition += read;
                return read;
            }

            private boolean fillChunk()
            {
                while (chunkPosition == chunkLength) {
                    if (!nextChunk()) {
                        return false;
                    }
                }
                return true;
            }
        }
    }
}
