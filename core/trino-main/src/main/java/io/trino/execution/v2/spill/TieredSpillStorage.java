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
import com.google.common.base.Ticker;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.ListeningExecutorService;
import com.google.inject.Inject;
import io.airlift.log.Logger;
import io.airlift.node.NodeInfo;
import io.trino.ExceededSpillLimitException;
import io.trino.FeaturesConfig;
import io.trino.execution.TaskId;
import io.trino.execution.buffer.CompressionCodec;
import io.trino.execution.buffer.PagesSerdeFactory;
import io.trino.execution.v2.ExecutionContext;
import io.trino.execution.v2.spill.SpillBufferPool.Lease;
import io.trino.execution.v2.spill.SpillFrameCodec.FrameReader;
import io.trino.execution.v2.spill.SpillRunHints.ReadPattern;
import io.trino.plugin.base.util.UncheckedCloser;
import io.trino.spi.Page;
import io.trino.spi.QueryId;
import io.trino.spi.TrinoException;
import io.trino.spi.block.BlockEncodingSerde;
import io.trino.spi.spill.SpillObjectStore;
import io.trino.spi.type.Type;
import io.trino.spiller.LocalSpillManager;
import io.trino.spiller.NodeSpillConfig;
import io.trino.spiller.SpillSpaceTracker;
import io.trino.spiller.SpillerStats;
import jakarta.annotation.Nullable;
import jakarta.annotation.PreDestroy;
import org.weakref.jmx.Flatten;
import org.weakref.jmx.Managed;
import org.weakref.jmx.Nested;

import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.util.Collection;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Predicate;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Maps.toMap;
import static com.google.common.util.concurrent.MoreExecutors.listeningDecorator;
import static io.airlift.concurrent.MoreFutures.getDone;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.concurrent.Threads.virtualThreadsNamed;
import static io.trino.execution.buffer.CompressionCodec.NONE;
import static io.trino.execution.buffer.PagesSerdeFactory.SERIALIZED_PAGE_DEFAULT_BLOCK_SIZE_IN_BYTES;
import static io.trino.execution.buffer.PagesSerdes.createSpillingPagesSerdeFactory;
import static io.trino.execution.v2.spill.DiskTier.SPILL_HOT;
import static io.trino.execution.v2.spill.LocalSpillStorage.MAX_BUFFER_BYTES;
import static io.trino.execution.v2.spill.LocalSpillStorage.bufferSize;
import static io.trino.execution.v2.spill.LocalSpillStorage.checkRange;
import static io.trino.execution.v2.spill.SpillFrameCodec.FRAME_OVERHEAD_BYTES;
import static io.trino.execution.v2.spill.SpillRunHints.DurabilityMode.EAGER_REMOTE;
import static io.trino.execution.v2.spill.SpillRunHints.ReadPattern.MULTI_READ;
import static io.trino.execution.v2.spill.SpillRunHints.ReadPattern.READ_ONCE;
import static io.trino.plugin.base.util.Closables.closeAllSuppress;
import static io.trino.util.Ciphers.createRandomAesEncryptionKey;
import static io.trino.util.Ciphers.deserializeAesEncryptionKey;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.lang.Math.toIntExact;
import static java.nio.file.StandardOpenOption.READ;
import static java.nio.file.StandardOpenOption.WRITE;
import static java.util.Arrays.asList;
import static java.util.Objects.requireNonNull;
import static java.util.UUID.randomUUID;
import static java.util.concurrent.Executors.newFixedThreadPool;
import static java.util.concurrent.Executors.newThreadPerTaskExecutor;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.NANOSECONDS;

/// Spill runs that start on local disk and move to remote object storage when
/// the disk fills up. New runs also go straight to remote storage while the
/// worker has no local disk, or no room or healthy path on it, and a run that
/// reaches a local spill limit, or a full disk, while it is written continues
/// there.
///
/// Runs under a size floor share an object with others of their task. When such
/// a run is written remotely, its bytes stay in memory until there are enough
/// for an object, one of the runs is needed or was written to be uploaded
/// eagerly, or a writer needs the memory.
///
/// Every run is encrypted with a key of its own, in frames that read the same
/// from either place. A run charges its local bytes to the spill context of the
/// operator that wrote it, like [LocalSpillStorage], and also reserves their
/// disk space, as [LocalRunSpace] describes. It charges its remote bytes to the
/// [RemoteSpillTracker]. Each charge is made before the bytes are written and
/// released once they are gone. Publishing a run gives up its charge. An object
/// that is given up, because a write or the commit failed or the run was aborted
/// first, stops counting before it is deleted.
///
/// The [NodeDiskManager] decides when local disk has to be freed, and in which
/// [DiskTier] first. Then the [LocalRunReclaimer] of that tier picks runs for
/// the [RunUploader], and evicts those that have an object. A [RemoteObject]
/// goes to the [SpillObjectDeleter] once no run needs it. The [SpillFrameCodec]
/// turns pages into frames and back. One [SpillBufferPool] limits the memory of
/// remote reads, and another that of direct remote writes. Runs that are read
/// more than once are read from remote storage in blocks that the
/// [RemoteBlockCache] keeps on local disk.
///
/// Drivers wait for IO, for local disk space, and for memory from the write
/// buffer pool, through their context. Closing a reader or writer waits neither
/// for memory nor for the remote requests it starts, but it waits for the one
/// read or write under way, which still uses the caller's buffers. Remote IO
/// blocks threads for long, so it stays off the local IO threads. [TieredRun]
/// describes how a sealed run changes places.
public final class TieredSpillStorage
        implements SpillStorage
{
    private static final Logger log = Logger.get(TieredSpillStorage.class);

    // Remote reads use all that the caller funds, up to a size past which a read gains nothing.
    private static final long MAX_REMOTE_CHUNK_BYTES = 64 * 1024 * 1024;
    // Publishing starts over when an upload fails, because it may have joined one that was started long before.
    private static final int MAX_PUBLISH_ATTEMPTS = 3;
    private static final long SHUTDOWN_TIMEOUT_MILLIS = 5_000;

    private final SpillObjectStore store;
    private final CompressionCodec compressionCodec;
    // An attached run may have been written with another codec.
    private final Map<CompressionCodec, PagesSerdeFactory> serdeFactories;
    private final SpillerStats spillerStats;
    private final SpillDisks disks;
    private final NodeDiskManager diskManager;
    private final ListeningExecutorService localExecutor;
    private final ListeningExecutorService remoteExecutor;
    private final Ticker ticker;

    private final long minRemoteObjectBytes;
    private final int maxRemoteMergeFanIn;
    private final long minReadChunkBytes;
    private final SpillBufferPool readBuffers;
    private final SpillBufferPool writeBuffers;
    private final LocalSpillUsage localSpillUsage;
    private final RemoteSpillTracker remoteSpillSpace;
    private final SpillObjectDeleter deleter;
    private final boolean readCacheEnabled;
    private final RemoteBlockCache blockCache;
    private final RemoteObjectWriter.Factory objects;
    private final RunUploader uploader;
    private final TieredSpillStats stats = new TieredSpillStats();

    private final Map<String, TieredRun> runs = new ConcurrentHashMap<>();
    private final Map<TieredRunOutput, SpillRunWriter> writers = new ConcurrentHashMap<>();
    private final Map<TrackedInput, SpillRunReader> readers = new ConcurrentHashMap<>();

    @Inject
    public TieredSpillStorage(
            SpillObjectStoreRegistry registry,
            NodeInfo nodeInfo,
            BlockEncodingSerde blockEncodingSerde,
            SpillerStats spillerStats,
            FeaturesConfig featuresConfig,
            NodeSpillConfig nodeSpillConfig,
            TieredSpillConfig config,
            SpillDisks disks,
            NodeDiskManager diskManager,
            LocalSpillManager localSpillManager,
            @ForTieredSpill ScheduledExecutorService scheduler)
    {
        this(new SpillObjectStoreBridge(registry),
                nodeInfo.getEnvironment(),
                blockEncodingSerde,
                nodeSpillConfig.getSpillCompressionCodec(),
                spillerStats,
                config,
                disks,
                diskManager,
                localSpillManager.getSpillSpaceTracker(),
                listeningDecorator(newFixedThreadPool(featuresConfig.getSpillerThreads(), daemonThreadsNamed("v2-spill-io-%s"))),
                listeningDecorator(newThreadPerTaskExecutor(virtualThreadsNamed("v2-spill-remote-io#v%s"))),
                scheduler,
                Ticker.systemTicker());
    }

    /// The storage owns the two IO executors. It does not use the store until
    /// the first run needs it, so the store may still be loading.
    ///
    /// @param cluster separates the objects of clusters that share a bucket
    /// @param localSpillSpace what the spill contexts of this node charge
    /// @param remoteExecutor runs each task on a thread that may block for long
    /// @param scheduler starts the retries of failed deletions
    @VisibleForTesting
    public TieredSpillStorage(
            SpillObjectStore store,
            String cluster,
            BlockEncodingSerde blockEncodingSerde,
            CompressionCodec compressionCodec,
            SpillerStats spillerStats,
            TieredSpillConfig config,
            SpillDisks disks,
            NodeDiskManager diskManager,
            SpillSpaceTracker localSpillSpace,
            ListeningExecutorService localExecutor,
            ListeningExecutorService remoteExecutor,
            ScheduledExecutorService scheduler,
            Ticker ticker)
    {
        this.store = requireNonNull(store, "store is null");
        this.compressionCodec = requireNonNull(compressionCodec, "compressionCodec is null");
        this.serdeFactories = toMap(asList(CompressionCodec.values()), codec -> createSpillingPagesSerdeFactory(blockEncodingSerde, codec));
        this.spillerStats = requireNonNull(spillerStats, "spillerStats is null");
        this.disks = requireNonNull(disks, "disks is null");
        this.diskManager = requireNonNull(diskManager, "diskManager is null");
        this.localExecutor = requireNonNull(localExecutor, "localExecutor is null");
        this.remoteExecutor = requireNonNull(remoteExecutor, "remoteExecutor is null");
        this.ticker = requireNonNull(ticker, "ticker is null");

        this.minRemoteObjectBytes = config.getMinRemoteObjectSize().toBytes();
        this.maxRemoteMergeFanIn = config.getMaxRemoteMergeFanIn();
        this.minReadChunkBytes = config.getMinReadChunkSize().toBytes();
        this.readBuffers = new SpillBufferPool(config.getReadBufferPoolSize().toBytes());
        this.writeBuffers = new SpillBufferPool(config.getWriteBufferPoolSize().toBytes());
        this.localSpillUsage = new LocalSpillUsage(localSpillSpace);
        this.remoteSpillSpace = new RemoteSpillTracker(config.getMaxRemoteSpillPerNode(), config.getQueryMaxRemoteSpillPerNode());
        this.deleter = new SpillObjectDeleter(store, remoteExecutor, scheduler);
        this.readCacheEnabled = config.isReadCacheEnabled();
        long maxCacheBytes = 0;
        if (readCacheEnabled) {
            maxCacheBytes = localSpillSpace.getMaxBytes();
        }
        this.blockCache = new RemoteBlockCache(toIntExact(minReadChunkBytes), maxCacheBytes, disks, readBuffers, store::inputBufferFactor, remoteExecutor, ticker, stats);
        this.objects = new RemoteObjectWriter.Factory(store, cluster, remoteSpillSpace, deleter, blockCache, stats);
        this.uploader = new RunUploader(objects, remoteSpillSpace, config.getMaxConcurrentUploads(), minRemoteObjectBytes, remoteExecutor, ticker, stats);
        for (DiskTier tier : DiskTier.values()) {
            diskManager.register(new LocalRunReclaimer(tier, runs.values(), localSpillUsage, uploader, minRemoteObjectBytes, config.getMinResidency().roundTo(NANOSECONDS), ticker));
        }
    }

    @Managed
    @Flatten
    public TieredSpillStats getStats()
    {
        return stats;
    }

    @Managed
    @Nested
    public RemoteSpillTracker getRemoteSpillSpace()
    {
        return remoteSpillSpace;
    }

    /// Bytes of remote read buffers beyond what the readers' callers fund,
    /// including what the store's client uses for reads, and blocks on their way
    /// into the cache.
    @Managed
    public long getReadBufferBytes()
    {
        return readBuffers.leasedBytes();
    }

    @Managed
    public long getWriteBufferBytes()
    {
        return writeBuffers.leasedBytes();
    }

    @VisibleForTesting
    int cachedObjects()
    {
        return blockCache.retainedObjects();
    }

    /// Called once no driver runs anymore, except that some may still be ending.
    /// Waits a few seconds for what still uses the store.
    @PreDestroy
    public void destroy()
    {
        writeBuffers.close();
        uploader.stop();
        blockCache.close();
        long deadlineNanos = System.nanoTime() + MILLISECONDS.toNanos(SHUTDOWN_TIMEOUT_MILLIS);
        deleter.stop(SHUTDOWN_TIMEOUT_MILLIS);
        // Queued writes and reads still run, because a driver that is ending waits for its own.
        localExecutor.shutdown();
        // Let remote tasks under way finish, so that they abort their uploads before the store is shut down.
        remoteExecutor.shutdown();
        try {
            if (!remoteExecutor.awaitTermination(deadlineNanos - System.nanoTime(), NANOSECONDS)) {
                log.warn("Remote spill requests are still running after shutdown");
            }
        }
        catch (InterruptedException _) {
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public long writerSerdeBufferBytes(long pageBytes)
    {
        // The serializer holds the most when it replaces the page buffer it kept from a smaller page. Both are alive
        // then, each up to 1.2 times the page. Copying a page out, or growing the buffer of one over 16 MiB, takes less.
        return compressionBlockBytes(pageBytes) + pageBytes * 12 / 5 + FRAME_OVERHEAD_BYTES;
    }

    @Override
    public long readerSerdeBufferBytes(long pageBytes)
    {
        // The encrypted page, which is decrypted in place.
        return compressionBlockBytes(pageBytes) + pageBytes;
    }

    private long compressionBlockBytes(long pageBytes)
    {
        return compressionCodec != NONE ? min(SERIALIZED_PAGE_DEFAULT_BLOCK_SIZE_IN_BYTES, pageBytes) : 0;
    }

    @Override
    public SpillRunWriter createRun(List<Type> types, long bufferBytes, SpillRunHints hints, ExecutionContext context)
    {
        requireNonNull(hints, "hints is null");
        int buffer = bufferSize(bufferBytes);
        requireNonNull(context, "context is null");
        RunIdentity identity = new RunIdentity(randomUUID().toString(), context.taskId(), types, compressionCodec, createRandomAesEncryptionKey(), hints.readPattern(), SPILL_HOT);
        SpillPageFramer framer = frameCodec(identity).createPageFramer();

        TieredRunOutput output = new TieredRunOutput(identity, hints, context);
        SpillRunWriter writer;
        try {
            output.open();
            writer = new BufferedRunWriter(identity.types().size(), framer, output, spillerStats, buffer, context);
        }
        catch (Throwable failure) {
            closeAllSuppress(failure, output::abort);
            throw failure;
        }
        writers.put(output, writer);
        return writer;
    }

    @Override
    public SpillRunReader openRun(SpillRunHandle handle, List<Type> types, long bufferBytes, ExecutionContext context)
    {
        TieredRun run = findRun(handle, types);
        return openRunRange(run, 0, run.diskBytes(), bufferBytes, context);
    }

    @Override
    public SpillRunReader openRunRange(SpillRunHandle handle, List<Type> types, long offset, long length, long bufferBytes, ExecutionContext context)
    {
        TieredRun run = findRun(handle, types);
        checkRange(handle, offset, length);
        return openRunRange(run, offset, length, bufferBytes, context);
    }

    private SpillRunReader openRunRange(TieredRun run, long offset, long length, long bufferBytes, ExecutionContext context)
    {
        int requestedBuffer = bufferSize(bufferBytes);
        requireNonNull(context, "context is null");

        Optional<LocalSpillFile> localFile = run.pinLocalFile();
        if (localFile.isPresent()) {
            FileChannel channel;
            try {
                channel = localFile.get().open(READ);
            }
            catch (Throwable failure) {
                run.unpinLocalFile();
                throw failure;
            }
            // A short range needs no more than its own size.
            int buffer = toIntExact(min(requestedBuffer, length));
            return openReader(new PinnedRunInput(run, localFile.get(), channel, offset + length), offset, length, stream -> readPages(run, stream, offset, length), buffer, localExecutor, context);
        }

        boolean cached = readCacheEnabled && run.identity().readPattern() == MULTI_READ;
        awaitObjects(ImmutableList.of(run), context);
        RemoteLocation remote = run.remoteLocation().orElseThrow();
        return openRemoteRange(run, remote, offset, length, bufferBytes, cached, context);
    }

    private SpillRunReader openRemoteRange(TieredRun run, RemoteLocation remote, long offset, long length, long bufferBytes, boolean cached, ExecutionContext context)
    {
        long chunk = min(length, max(min(bufferBytes / 2, MAX_REMOTE_CHUNK_BYTES), minReadChunkBytes));
        // The reader has two buffers, and the store's client uses memory of its own for the one read under way.
        long buffers = 2L + store.inputBufferFactor();
        // Waiting for the rest could deadlock readers that each hold part of the pool, so take what is there.
        Lease lease = readBuffers.takeAvailable(max(0, buffers * chunk - bufferBytes));
        int buffer = toIntExact(min(chunk, (bufferBytes + lease.bytes()) / buffers));
        if (buffer < min(length, minReadChunkBytes)) {
            stats.recordSmallChunkReader();
        }
        RemoteRunInput input = new RemoteRunInput(store, blockCache, stats, remote, run.identity().queryId(), lease, cached);
        AtomicReference<FrameReader> pages = new AtomicReference<>();
        SpillRunReader reader = openReader(
                input,
                offset,
                length,
                stream -> {
                    pages.set(readPages(run, stream, offset, length));
                    return pages.get();
                },
                buffer,
                remoteExecutor,
                context);
        if (!cached) {
            return reader;
        }
        return new CachedRunReader(reader, () -> pages.get().offset(), startOffset -> {
            input.dropCachedBlocks(startOffset);
            return openRemoteRange(run, remote, startOffset, offset + length - startOffset, bufferBytes, false, context);
        });
    }

    /// Takes ownership of `input`.
    private SpillRunReader openReader(
            SpillRunInput input,
            long offset,
            long length,
            Function<InputStream, Iterator<Page>> decoder,
            int buffer,
            ListeningExecutorService executor,
            ExecutionContext context)
    {
        TrackedInput trackedInput = new TrackedInput(input, context.taskId());
        SpillRunReader reader;
        try {
            reader = new BufferedRunReader(trackedInput, offset, offset + length, decoder, buffer, executor, context);
        }
        catch (Throwable failure) {
            closeAllSuppress(failure, input);
            throw failure;
        }
        readers.put(trackedInput, reader);
        return reader;
    }

    @Override
    public boolean isRemote(SpillRunHandle handle)
    {
        return findRun(handle).isRemote();
    }

    @Override
    public int maxRemoteMergeFanIn()
    {
        return maxRemoteMergeFanIn;
    }

    @Override
    public void deleteRun(SpillRunHandle handle)
    {
        deleteRun(handle.id());
    }

    private void deleteRun(String id)
    {
        TieredRun run = runs.remove(id);
        if (run != null) {
            run.delete();
        }
    }

    /// Backstop for task teardown, once every driver of the task has finished:
    /// close the task's open readers, abort its unsealed runs, and delete its
    /// remaining runs. Objects of published runs stay.
    @Override
    public void deleteTaskRuns(TaskId taskId)
    {
        requireNonNull(taskId, "taskId is null");
        release(taskId::equals);
    }

    @Override
    public void deleteQueryRuns(QueryId queryId, Collection<String> publishedRemoteKeys)
    {
        requireNonNull(queryId, "queryId is null");
        requireNonNull(publishedRemoteKeys, "publishedRemoteKeys is null");
        try {
            release(taskId -> taskId.queryId().equals(queryId));
        }
        finally {
            // Runs that share an object come with the same key.
            for (String key : ImmutableSet.copyOf(publishedRemoteKeys)) {
                deleter.delete(key, null);
            }
        }
    }

    private void release(Predicate<TaskId> releaseTask)
    {
        // The closer runs last registered first, so readers and writers settle
        // their IO and close their files before any run is deleted.
        try (UncheckedCloser closer = UncheckedCloser.create()) {
            runs.forEach((id, run) -> {
                if (releaseTask.test(run.identity().taskId())) {
                    closer.register(() -> deleteRun(id));
                }
            });
            writers.forEach((output, writer) -> {
                if (releaseTask.test(output.identity.taskId())) {
                    closer.register(writer);
                }
            });
            readers.forEach((input, reader) -> {
                if (releaseTask.test(input.taskId)) {
                    closer.register(reader);
                }
            });
        }
    }

    @Override
    public List<SpillRunDescriptor> publishRuns(List<SpillRunHandle> handles, ExecutionContext context)
    {
        requireNonNull(context, "context is null");
        List<TieredRun> published = handles.stream()
                .map(this::findRun)
                .collect(toImmutableList());
        awaitObjects(published, context);
        // Nothing waits from here on, so a driver cannot be canceled when only some of the objects are handed over.
        return published.stream()
                .map(TieredRun::publish)
                .collect(toImmutableList());
    }

    /// Upload the runs that have no object, and wait until all of them have one.
    private void awaitObjects(List<TieredRun> runs, ExecutionContext context)
    {
        int attempt = 1;
        while (true) {
            List<TieredRun> remaining = runs.stream()
                    .filter(run -> run.remoteLocation().isEmpty())
                    .collect(toImmutableList());
            if (remaining.isEmpty()) {
                return;
            }
            boolean failed = false;
            // All of them go together, also when tried again, so that small runs share objects. Runs that
            // change meanwhile are left out, and looked at again.
            for (RunUploader.Member upload : uploader.uploadNow(remaining)) {
                ListenableFuture<Void> uploaded = upload.done();
                try {
                    // A driver that is canceled here leaves the uploads to the runs, which are still the task's.
                    context.awaitSpillIo(uploaded);
                }
                catch (Throwable failure) {
                    if (uploaded.state() != Future.State.FAILED || attempt == MAX_PUBLISH_ATTEMPTS) {
                        throw failure;
                    }
                    failed = true;
                }
            }
            if (failed) {
                attempt++;
            }
        }
    }

    @Override
    public SpillRunHandle attachRun(SpillRunDescriptor descriptor, List<Type> types, TaskId taskId, AttachMode mode)
    {
        requireNonNull(mode, "mode is null");
        ReadPattern readPattern = switch (mode) {
            case EXCLUSIVE -> READ_ONCE;
            case SHARED -> MULTI_READ;
        };
        RunIdentity identity = new RunIdentity(
                descriptor.id(),
                taskId,
                types,
                descriptor.compressionCodec(),
                deserializeAesEncryptionKey(descriptor.encryptionKey()),
                readPattern,
                SPILL_HOT);
        // The run may be attached where it was written, or more than once, so it needs a new id.
        SpillRunHandle handle = new SpillRunHandle(randomUUID().toString(), descriptor.rowCount(), descriptor.uncompressedBytes(), descriptor.diskBytes(), descriptor.maxFrameBytes());
        RemoteObject object = RemoteObject.attached(descriptor.remoteKey(), descriptor.remoteObjectLength(), descriptor.bundled(), mode == AttachMode.EXCLUSIVE, deleter, blockCache);
        runs.put(handle.id(), TieredRun.remote(identity, handle, ticker.read(), new RemoteLocation(object, descriptor.remoteOffset())));
        return handle;
    }

    private TieredRun findRun(SpillRunHandle handle, List<Type> types)
    {
        TieredRun run = findRun(handle);
        checkArgument(run.identity().types().equals(types), "Spill run %s has types %s, not %s", handle.id(), run.identity().types(), types);
        return run;
    }

    private TieredRun findRun(SpillRunHandle handle)
    {
        TieredRun run = runs.get(handle.id());
        checkArgument(run != null, "Spill run %s does not exist", handle.id());
        return run;
    }

    private SpillFrameCodec frameCodec(RunIdentity identity)
    {
        return new SpillFrameCodec(serdeFactories.get(identity.compressionCodec()), identity.runId(), identity.encryptionKey());
    }

    private FrameReader readPages(TieredRun run, InputStream stream, long offset, long length)
    {
        return frameCodec(run.identity()).readPages(stream, offset, offset + length, run.handle().maxFrameBytes());
    }

    /// Writes one run to local disk or to remote storage. When a local run
    /// reaches a spill limit, or its disk has no more room, it moves: the bytes
    /// on disk go to remote storage unchanged, the file is deleted, and the rest
    /// of the run follows. So offsets that the caller noted stay valid.
    ///
    /// The driver finds out when it charges bytes, maybe with a local
    /// write in flight. It then gets the remote end ready, and [#prepareWrite]
    /// switches over once that write is done. The next write runs on the remote
    /// executor and moves the file first.
    private final class TieredRunOutput
            implements SpillRunOutput
    {
        private final RunIdentity identity;
        private final SpillRunHints hints;
        private final ExecutionContext context;

        // Used on the driver only.
        private long chargedBytes;
        @Nullable
        private RemoteRunSink nextRemote;

        // Set by the write in flight, or by the driver when there is none. The
        // driver also reads them to charge bytes during a write.
        // An open output has a file, a remote end, or during a move both.
        @Nullable
        private LocalSpillFile localFile;
        // The file owns and closes this.
        @Nullable
        private LocalRunSpace localSpace;
        @Nullable
        private FileChannel localChannel;
        private long localBytes;
        private long movedBytes;
        @Nullable
        private RemoteRunSink remote;

        private TieredRunOutput(RunIdentity identity, SpillRunHints hints, ExecutionContext context)
        {
            this.identity = identity;
            this.hints = hints;
            this.context = context;
        }

        /// Pick where the run starts. After a failure, abort releases what this got.
        private void open()
        {
            if (diskManager.admitLocalSpill() && openLocalFile()) {
                return;
            }
            remote = createRemoteSink();
            context.awaitSpillIo(remote.ready());
        }

        private boolean openLocalFile()
        {
            try {
                createLocalFile();
                localChannel = localFile.open(READ, WRITE);
                return true;
            }
            catch (TrinoException e) {
                log.debug(e, "Local disk cannot take a spill run, so it goes to remote storage");
                if (localFile != null) {
                    localFile.deleteQuietly();
                    localFile = null;
                }
                return false;
            }
        }

        private void createLocalFile()
        {
            Path path = disks.nextPath();
            localSpace = new LocalRunSpace(disks.openAccount(path), context.newLocalSpillContext());
            try {
                localFile = disks.createFile(path, identity.queryId(), localSpace);
            }
            catch (Throwable failure) {
                closeAllSuppress(failure, localSpace);
                throw failure;
            }
        }

        private RemoteRunSink createRemoteSink()
        {
            RemoteObjectWriter object = objects.create(identity.queryId(), identity.runId());
            long outputBufferBytes = store.outputBufferBytes();
            // One lease covers the staged bytes and the output, which may allocate
            // all of its buffers at the first write, while nearly all staged bytes
            // are still here. The run passes the size floor by up to one chunk, and
            // the chunk on its way is there twice. Once the staged bytes are
            // written, only the output is left, and a chunk that a move reads from
            // local disk.
            Lease lease = writeBuffers.request(minRemoteObjectBytes + 2 * MAX_BUFFER_BYTES + outputBufferBytes);
            if (!lease.granted().isDone()) {
                // Bundles that are not needed yet may hold the memory. A bundle that
                // gets its first run after this finds this request, in seal.
                uploader.startBundles();
            }
            return new RemoteRunSink(object, lease, minRemoteObjectBytes, outputBufferBytes + MAX_BUFFER_BYTES);
        }

        @Override
        public void charge(long bytes)
        {
            if (remote != null) {
                chargeRemote(remote, bytes);
            }
            else if (nextRemote != null) {
                chargeRemote(nextRemote, bytes);
            }
            else {
                Optional<TrinoException> refusal = tryChargeLocal(bytes);
                if (refusal.isPresent()) {
                    try {
                        prepareMove(bytes);
                    }
                    catch (Throwable failure) {
                        failure.addSuppressed(refusal.get());
                        throw failure;
                    }
                }
            }
        }

        /// Returns why the run cannot continue on local disk, if so.
        private Optional<TrinoException> tryChargeLocal(long bytes)
        {
            // Reserve first, because the spill context counts the bytes it charges as spilled, and a move counts them itself.
            Optional<TrinoException> refusal = localSpace.reserve(bytes, context);
            if (refusal.isPresent()) {
                return refusal;
            }
            try {
                localFile.charge(bytes);
            }
            catch (ExceededSpillLimitException e) {
                return Optional.of(e);
            }
            chargedBytes += bytes;
            diskManager.usageIncreased();
            return Optional.empty();
        }

        private void chargeRemote(RemoteRunSink sink, long bytes)
        {
            sink.charge(bytes);
            context.recordSpilledData(bytes);
        }

        private void prepareMove(long bytes)
        {
            // The local charge stays until the move has deleted the file.
            nextRemote = createRemoteSink();
            nextRemote.charge(chargedBytes + bytes);
            // The spill context has counted the bytes before these.
            context.recordSpilledData(bytes);
            context.awaitSpillIo(nextRemote.ready());
            stats.recordRunMovedMidWrite();
        }

        @Override
        public ListeningExecutorService prepareWrite()
        {
            if (nextRemote != null) {
                remote = nextRemote;
                nextRemote = null;
            }
            if (remote == null) {
                return localExecutor;
            }
            return remoteExecutor;
        }

        /// Does one bounded step per call, without taking any of `source` while
        /// older bytes are in the way. The writer checks between calls whether
        /// it was closed.
        @Override
        public void write(ByteBuffer source)
        {
            if (remote == null) {
                writeLocal(source);
            }
            else if (remote.hasBacklog()) {
                remote.writeStagedChunk();
            }
            else if (movedBytes < localBytes) {
                ByteBuffer chunk = ByteBuffer.allocate(toIntExact(min(MAX_BUFFER_BYTES, localBytes - movedBytes)));
                localFile.readFully(localChannel, movedBytes, chunk);
                movedBytes += chunk.position();
                remote.write(chunk.flip());
            }
            else {
                if (localFile != null) {
                    localFile.close(localChannel);
                    LocalSpillFile moved = localFile;
                    localFile = null;
                    moved.deleteQuietly();
                }
                remote.write(source);
            }
        }

        private void writeLocal(ByteBuffer source)
        {
            // A failed write can leave any part of the bytes on disk.
            int length = source.remaining();
            try {
                localFile.write(localChannel, source);
                length -= source.remaining();
            }
            finally {
                localSpace.addWrittenBytes(length);
            }
            localBytes += length;
        }

        @Override
        public SpillRunHandle seal(long rowCount, long uncompressedBytes, long diskBytes, int maxFrameBytes)
        {
            SpillRunHandle handle = new SpillRunHandle(identity.runId(), rowCount, uncompressedBytes, diskBytes, maxFrameBytes);
            TieredRun run;
            if (remote == null) {
                localFile.close(localChannel);
                localSpace.releaseUnused();
                run = TieredRun.local(identity, handle, ticker.read(), localFile);
            }
            else if (remote.isStaged()) {
                run = TieredRun.pending(identity, handle, ticker.read());
                uploader.addStaged(run, remote.takeStaged(), remote.charge(), hints.durabilityMode() == EAGER_REMOTE);
                if (writeBuffers.hasWaiting()) {
                    uploader.startBundles();
                }
            }
            else {
                ListenableFuture<RemoteLocation> committed = remote.commit(remoteExecutor);
                context.awaitSpillIo(committed);
                run = TieredRun.remote(identity, handle, ticker.read(), getDone(committed));
            }
            runs.put(handle.id(), run);
            writers.remove(this);
            if (remote == null && hints.durabilityMode() == EAGER_REMOTE) {
                uploader.uploadInBackground(ImmutableList.of(run), Long.MAX_VALUE);
            }
            return handle;
        }

        @Override
        public void abort()
        {
            writers.remove(this);
            if (remote != null) {
                remote.abort(remoteExecutor);
            }
            else if (nextRemote != null) {
                nextRemote.abort(remoteExecutor);
            }
            if (localFile == null) {
                return;
            }
            if (localChannel == null) {
                localFile.delete();
            }
            else {
                localFile.abort(localChannel);
            }
        }
    }

    /// Reads for one task, which may not be the one that wrote the run.
    private final class TrackedInput
            implements SpillRunInput
    {
        private final SpillRunInput input;
        private final TaskId taskId;

        private TrackedInput(SpillRunInput input, TaskId taskId)
        {
            this.input = input;
            this.taskId = taskId;
        }

        @Override
        public int read(long runOffset, ByteBuffer destination)
        {
            return input.read(runOffset, destination);
        }

        @Override
        public void close()
        {
            readers.remove(this);
            input.close();
        }
    }
}
