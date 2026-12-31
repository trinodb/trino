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
import com.google.common.util.concurrent.SettableFuture;
import com.google.errorprone.annotations.ThreadSafe;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.log.Logger;
import io.trino.execution.v2.spill.SpillBufferPool.Lease;
import io.trino.operator.SpillContext;
import io.trino.plugin.base.util.UncheckedCloser;
import io.trino.spi.QueryId;
import io.trino.spi.disk.DiskSpaceCacheAccount;
import io.trino.spi.disk.ReclaimableDiskCache;
import jakarta.annotation.Nullable;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.SequencedSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.function.IntSupplier;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.util.concurrent.Uninterruptibles.getUninterruptibly;
import static java.lang.Math.min;
import static java.lang.Math.toIntExact;
import static java.nio.file.StandardOpenOption.READ;
import static java.nio.file.StandardOpenOption.WRITE;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.CompletableFuture.completedFuture;
import static java.util.concurrent.CompletableFuture.supplyAsync;
import static java.util.concurrent.TimeUnit.MINUTES;
import static java.util.function.Function.identity;

/// Keeps blocks of objects on local disk for runs that are read more than once.
/// Blocks are aligned to the object and hold its bytes as they are, so the runs
/// of a bundle and repeated attaches share them, and nothing on disk is in the
/// clear.
///
/// The cache has a part on each spill disk, which the node's
/// [io.trino.spi.disk.DiskSpaceManager] budgets with everything else there. A
/// block is loaded only while a disk allows the cache that much more, and while
/// all blocks together fit within a limit. When a disk needs the space, its part
/// drops the blocks that were used longest ago.
///
/// The first reader that misses a block reads all of it, into memory from the
/// read buffer pool. Everyone else who needs the block meanwhile waits for that
/// read, and gets the bytes from memory until they are in a file. The pool also
/// pays for what the store's client uses during the read. Without the memory or
/// the room on a disk, readers go to the object themselves. A disk where a file
/// could not be written takes no new blocks for a while. A failure of the cache
/// never fails a reader.
///
/// A block exists only while a run of this worker refers to its object. Once it
/// is dropped, for that reason or for its disk space, no one finds it anymore,
/// and whoever still uses it last deletes the file or gives back the memory. A
/// load that finishes after that writes no file.
///
/// The lock guards the blocks and what they take on each disk. It is never held
/// during IO, or together with any other lock. The disk space manager calls the
/// parts and takes locks of its own, so no account is called under the lock.
@ThreadSafe
final class RemoteBlockCache
{
    private static final Logger log = Logger.get(RemoteBlockCache.class);

    // After a failed store the next ones likely fail too, and then each read would load a whole block for nothing.
    private static final long STORE_FAILURE_PAUSE_NANOS = MINUTES.toNanos(1);

    private final int blockBytes;
    private final long maxBytes;
    private final SpillDisks disks;
    private final SpillBufferPool buffers;
    private final IntSupplier inputBufferFactor;
    private final Executor executor;
    private final Ticker ticker;
    private final TieredSpillStats stats;
    private final List<CachePart> parts;

    @GuardedBy("this")
    private final Map<String, CachedObject> objects = new HashMap<>();
    @GuardedBy("this")
    private boolean closed;

    /// Reads bytes of an object from remote storage until the buffer is full.
    interface ObjectReader
    {
        void readFully(long position, ByteBuffer destination);
    }

    /// `executor` writes and deletes files. It may run each task on a thread of
    /// its own, because the buffer pool limits how many files are written, and
    /// each disk asks for space once at a time.
    ///
    /// @param maxBytes the most that all blocks on disk may take. Without any, the
    ///         cache stays empty, and takes no part in the budgets of the disks.
    /// @param inputBufferFactor returns [io.trino.spi.spill.SpillObjectStore#inputBufferFactor].
    ///         Nothing asks for it before the first read, because the server creates the cache
    ///         before the store.
    RemoteBlockCache(int blockBytes, long maxBytes, SpillDisks disks, SpillBufferPool buffers, IntSupplier inputBufferFactor, Executor executor, Ticker ticker, TieredSpillStats stats)
    {
        checkArgument(blockBytes > 0, "blockBytes must be positive: %s", blockBytes);
        checkArgument(maxBytes >= 0, "maxBytes is negative: %s", maxBytes);
        this.blockBytes = blockBytes;
        this.maxBytes = maxBytes;
        this.disks = requireNonNull(disks, "disks is null");
        this.buffers = requireNonNull(buffers, "buffers is null");
        this.inputBufferFactor = requireNonNull(inputBufferFactor, "inputBufferFactor is null");
        this.executor = requireNonNull(executor, "executor is null");
        this.ticker = requireNonNull(ticker, "ticker is null");
        this.stats = requireNonNull(stats, "stats is null");
        ImmutableList.Builder<CachePart> parts = ImmutableList.builder();
        if (maxBytes > 0) {
            for (Path directory : disks.directories()) {
                parts.add(new CachePart(directory));
            }
        }
        this.parts = parts.build();
    }

    /// Bytes of all files, including those that are being written or deleted,
    /// and of the blocks that have yet to get one.
    @VisibleForTesting
    synchronized long claimedBytes()
    {
        long claimedBytes = 0;
        for (CachePart part : parts) {
            claimedBytes += part.claimedBytes();
        }
        return claimedBytes;
    }

    /// Blocks of the object may be kept from now on, until as many calls to [#releaseObject].
    synchronized void retainObject(String key)
    {
        objects.computeIfAbsent(requireNonNull(key, "key is null"), _ -> new CachedObject()).references++;
    }

    /// The objects that blocks may be kept of.
    @VisibleForTesting
    synchronized int retainedObjects()
    {
        return objects.size();
    }

    void releaseObject(String key)
    {
        List<LocalSpillFile> unused = new ArrayList<>();
        synchronized (this) {
            CachedObject object = objects.get(key);
            checkState(object != null, "Object %s is not retained", key);
            object.references--;
            if (object.references > 0) {
                return;
            }
            objects.remove(key);
            for (Block block : ImmutableList.copyOf(object.blocks.values())) {
                drop(block, unused);
            }
        }
        unused.forEach(LocalSpillFile::deleteQuietly);
    }

    /// Drop the blocks that hold the bytes in `[startPosition, endPosition)` of an object.
    void dropBlocks(String key, long startPosition, long endPosition)
    {
        List<LocalSpillFile> unused = new ArrayList<>();
        synchronized (this) {
            CachedObject object = objects.get(key);
            if (object == null) {
                return;
            }
            for (Block block : ImmutableList.copyOf(object.blocks.values())) {
                if (block.position() < endPosition && block.position() + block.length > startPosition) {
                    drop(block, unused);
                }
            }
        }
        unused.forEach(LocalSpillFile::deleteQuietly);
    }

    /// Drop everything, keep nothing new, and leave the budgets of the disks.
    void close()
    {
        List<LocalSpillFile> unused = new ArrayList<>();
        synchronized (this) {
            closed = true;
            for (CachedObject object : objects.values()) {
                for (Block block : ImmutableList.copyOf(object.blocks.values())) {
                    drop(block, unused);
                }
            }
        }
        unused.forEach(LocalSpillFile::deleteQuietly);
        parts.forEach(part -> part.account.close());
    }

    /// The memory to load a block: the block itself, and what the store's client uses until it is read.
    long loadBytes(long blockLength)
    {
        return (1L + inputBufferFactor.getAsInt()) * blockLength;
    }

    /// Read some bytes at `position` of an object into the remaining space of
    /// `destination`, which has an array, and return how many. `reader` is only
    /// used during the call.
    int read(String key, long objectLength, long position, ByteBuffer destination, QueryId queryId, ObjectReader reader)
    {
        long index = position / blockBytes;
        int blockLength = toIntExact(min(blockBytes, objectLength - index * blockBytes));
        int blockOffset = toIntExact(position % blockBytes);
        int length = min(destination.remaining(), blockLength - blockOffset);
        ByteBuffer blockDestination = destination.slice(destination.position(), length);
        if (!readBlock(key, index, blockLength, blockOffset, blockDestination, queryId, reader)) {
            // There is no reason to end this read with the block, except to use another one.
            if (length < destination.remaining()) {
                length = bytesUntilBlock(key, index + 1, position, destination.remaining());
            }
            reader.readFully(position, destination.slice(destination.position(), length));
        }
        destination.position(destination.position() + length);
        return length;
    }

    private synchronized int bytesUntilBlock(String key, long index, long position, int length)
    {
        CachedObject object = objects.get(key);
        long end = position + length;
        if (object != null && !object.blocks.isEmpty()) {
            while (index * blockBytes < end && !object.blocks.containsKey(index)) {
                index++;
            }
            end = min(end, index * blockBytes);
        }
        return toIntExact(end - position);
    }

    /// Returns false, and leaves the position of `destination` alone, when the
    /// block is not here and cannot be loaded, or turns out to be unusable.
    private boolean readBlock(String key, long index, int blockLength, int blockOffset, ByteBuffer destination, QueryId queryId, ObjectReader reader)
    {
        Optional<BlockUse> existing = useBlock(key, index);
        if (existing.isPresent()) {
            return readExisting(existing.get(), blockOffset, destination);
        }

        Map<CachePart, Long> allowedBytes = parts.stream().collect(toImmutableMap(identity(), part -> part.account.getAllowedBytes()));
        if (partWithRoom(allowedBytes, blockLength).isEmpty()) {
            return false;
        }
        Optional<Lease> lease = buffers.tryTake(loadBytes(blockLength));
        if (lease.isEmpty()) {
            return false;
        }
        MemoryCopy memory = new MemoryCopy(lease.get());
        Block block = null;
        synchronized (this) {
            CachedObject object = objects.get(key);
            if (object != null && !closed) {
                existing = useBlock(key, index);
                Optional<CachePart> part = partWithRoom(allowedBytes, blockLength);
                if (existing.isEmpty() && part.isPresent()) {
                    block = new Block(part.get(), object, index, blockLength, memory);
                    object.blocks.put(index, block);
                }
            }
        }
        if (block == null) {
            lease.get().close();
            return existing.isPresent() && readExisting(existing.get(), blockOffset, destination);
        }

        try {
            byte[] bytes = load(block, memory, queryId, reader);
            destination.duplicate().put(bytes, blockOffset, destination.remaining());
            return true;
        }
        finally {
            releaseMemory(memory);
        }
    }

    /// The part that can grow the most, if any can take a block of `length`.
    /// `allowedBytes` has what each part may hold.
    private synchronized Optional<CachePart> partWithRoom(Map<CachePart, Long> allowedBytes, int length)
    {
        long claimedBytes = 0;
        long mostRoom = 0;
        Optional<CachePart> best = Optional.empty();
        for (CachePart part : parts) {
            claimedBytes += part.claimedBytes();
            long room = allowedBytes.get(part) - part.claimedBytes();
            if (room >= length && room > mostRoom && !isPaused(part)) {
                mostRoom = room;
                best = Optional.of(part);
            }
        }
        if (claimedBytes + length > maxBytes) {
            return Optional.empty();
        }
        return best;
    }

    @GuardedBy("this")
    private boolean isPaused(CachePart part)
    {
        if (part.pausedUntilNanos.isPresent() && ticker.read() - part.pausedUntilNanos.orElseThrow() >= 0) {
            part.pausedUntilNanos = OptionalLong.empty();
        }
        return part.pausedUntilNanos.isPresent();
    }

    /// Returns false when loads for this part are paused already.
    private synchronized boolean pause(CachePart part)
    {
        if (isPaused(part)) {
            return false;
        }
        part.pausedUntilNanos = OptionalLong.of(ticker.read() + STORE_FAILURE_PAUSE_NANOS);
        return true;
    }

    /// Find a block and keep its bytes, until they are read with [#readExisting].
    private synchronized Optional<BlockUse> useBlock(String key, long index)
    {
        CachedObject object = objects.get(key);
        if (object == null) {
            return Optional.empty();
        }
        Block block = object.blocks.get(index);
        if (block == null) {
            return Optional.empty();
        }
        if (block.memory != null) {
            block.memory.users++;
            return Optional.of(new BlockUse(block, block.memory));
        }
        block.fileReaders++;
        block.part.chargedBlocks.addLast(block);
        return Optional.of(new BlockUse(block, null));
    }

    /// Returns false when the block cannot be read after all.
    private boolean readExisting(BlockUse use, int blockOffset, ByteBuffer destination)
    {
        Block block = use.block();
        MemoryCopy memory = use.memory();
        if (memory != null) {
            try {
                destination.duplicate().put(getUninterruptibly(memory.bytes), blockOffset, destination.remaining());
            }
            catch (ExecutionException _) {
                // The reader that loaded the block reports this. Others can try on their own.
                return false;
            }
            finally {
                releaseMemory(memory);
            }
        }
        else {
            try (FileChannel channel = block.file.open(READ)) {
                block.file.readFully(channel, blockOffset, destination.duplicate());
            }
            catch (IOException | RuntimeException e) {
                log.warn(e, "Failed to read cached spill block, so it is read from remote storage");
                dropUsed(block);
                return false;
            }
            finally {
                releaseFile(block);
            }
        }
        stats.recordCachedRead(destination.remaining());
        return true;
    }

    private byte[] load(Block block, MemoryCopy memory, QueryId queryId, ObjectReader reader)
    {
        byte[] bytes;
        try {
            bytes = new byte[block.length];
            reader.readFully(block.position(), ByteBuffer.wrap(bytes));
            // This reader still uses the memory, so the lease is open.
            memory.lease.shrinkTo(block.length);
        }
        catch (Throwable e) {
            dropUsed(block);
            memory.bytes.setException(e);
            // The part of the task that would have stored the block.
            endStore(block, memory);
            throw e;
        }
        memory.bytes.set(bytes);
        try {
            executor.execute(() -> store(block, memory, bytes, queryId));
        }
        catch (RejectedExecutionException _) {
            dropUsed(block);
            endStore(block, memory);
        }
        return bytes;
    }

    private void store(Block block, MemoryCopy memory, byte[] bytes, QueryId queryId)
    {
        LocalSpillFile file = null;
        try {
            long allowedBytes = block.part.account.getAllowedBytes();
            synchronized (this) {
                // Others may have taken the space since the block was loaded.
                if (block.part.claimedBytes() > allowedBytes) {
                    dropUsed(block);
                }
                if (block.dropped) {
                    return;
                }
            }
            file = disks.createFile(block.part.directory, queryId, block);
            file.charge(block.length);
            writeFile(file, bytes);
            synchronized (this) {
                if (!block.dropped) {
                    block.file = file;
                    block.memory = null;
                    file = null;
                }
            }
        }
        catch (Throwable e) {
            if (pause(block.part)) {
                log.warn(e, "Failed to write spill block to the local cache in %s, which takes no new blocks for a while", block.part.directory);
            }
            dropUsed(block);
        }
        finally {
            if (file != null) {
                file.deleteQuietly();
            }
            // Who comes from now on finds the file, or nothing.
            endStore(block, memory);
        }
    }

    private static void writeFile(LocalSpillFile file, byte[] bytes)
    {
        try (UncheckedCloser closer = UncheckedCloser.create()) {
            FileChannel channel = file.open(WRITE);
            closer.register(() -> file.close(channel));
            ByteBuffer source = ByteBuffer.wrap(bytes);
            while (source.hasRemaining()) {
                file.write(channel, source);
            }
        }
    }

    /// The task that stores the block is done with it, or never ran.
    private void endStore(Block block, MemoryCopy memory)
    {
        synchronized (this) {
            block.releaseClaim();
        }
        releaseMemory(memory);
    }

    private void releaseMemory(MemoryCopy memory)
    {
        boolean unused;
        synchronized (this) {
            memory.users--;
            unused = memory.users == 0;
        }
        if (unused) {
            memory.lease.close();
        }
    }

    private void releaseFile(Block block)
    {
        boolean unused;
        synchronized (this) {
            block.fileReaders--;
            unused = block.dropped && block.fileReaders == 0;
        }
        if (unused) {
            block.file.deleteQuietly();
        }
    }

    /// Drop a block that has no file yet, or whose file the caller is still reading.
    private synchronized void dropUsed(Block block)
    {
        drop(block, new ArrayList<>());
    }

    /// Adds the file to `unused` when nobody reads it, for the caller to delete after it leaves the lock.
    @GuardedBy("this")
    private void drop(Block block, List<LocalSpillFile> unused)
    {
        if (block.dropped) {
            return;
        }
        block.dropped = true;
        block.object.blocks.remove(block.index);
        if (block.part.chargedBlocks.remove(block)) {
            block.part.chargedBlocks.addFirst(block);
        }
        if (block.file != null && block.fileReaders == 0) {
            unused.add(block.file);
        }
    }

    /// The blocks on one disk. The enclosing cache guards what they take.
    private final class CachePart
            implements ReclaimableDiskCache
    {
        private final Path directory;
        private final DiskSpaceCacheAccount account;
        // The blocks that `usedBytes` counts: first those that are dropped, then the others, least recently used first.
        private final SequencedSet<Block> chargedBlocks = new LinkedHashSet<>();
        // Bytes of blocks that are being loaded, or wait to be written.
        private long loadingBytes;
        // Bytes of all files, including those that are being written, and those of dropped blocks.
        private long usedBytes;
        // No new blocks are loaded until this time, if there is one.
        private OptionalLong pausedUntilNanos = OptionalLong.empty();

        private CachePart(Path directory)
        {
            this.directory = requireNonNull(directory, "directory is null");
            this.account = disks.openCacheAccount(directory, maxBytes, this);
        }

        private long claimedBytes()
        {
            return usedBytes + loadingBytes;
        }

        @Override
        public long getUsedBytes()
        {
            synchronized (RemoteBlockCache.this) {
                return usedBytes;
            }
        }

        @Override
        public CompletableFuture<Void> reclaim(long bytes)
        {
            try {
                return supplyAsync(() -> dropOldest(bytes), executor).thenCompose(identity());
            }
            catch (RejectedExecutionException _) {
                // The worker is shutting down.
                return completedFuture(null);
            }
        }

        /// The returned future completes when the files are gone, which may take
        /// until they are written, or until readers are done with them.
        private CompletableFuture<Void> dropOldest(long bytes)
        {
            long leavingBytes = 0;
            List<LocalSpillFile> unused = new ArrayList<>();
            List<CompletableFuture<Void>> deletions = new ArrayList<>();
            synchronized (RemoteBlockCache.this) {
                List<Block> leaving = new ArrayList<>();
                for (Block block : chargedBlocks) {
                    if (leavingBytes >= bytes) {
                        break;
                    }
                    leavingBytes += block.length;
                    leaving.add(block);
                }
                for (Block block : leaving) {
                    deletions.add(block.deletion);
                    drop(block, unused);
                }
            }
            unused.forEach(LocalSpillFile::deleteQuietly);
            return CompletableFuture.allOf(deletions.toArray(CompletableFuture[]::new));
        }
    }

    /// An object that runs of this worker refer to.
    private static final class CachedObject
    {
        private final Map<Long, Block> blocks = new HashMap<>();
        private int references;
    }

    /// One block, first in memory only and then in a file. It claims its bytes on
    /// disk from the start, and is also the charge of its file.
    private final class Block
            implements SpillContext
    {
        private final CachePart part;
        private final CachedObject object;
        private final long index;
        private final int length;
        // Done once the file is gone.
        private final CompletableFuture<Void> deletion = new CompletableFuture<>();
        // Whether the bytes are claimed for a file that has not charged them.
        private boolean claimed = true;
        // Null once there is a file.
        @Nullable
        private MemoryCopy memory;
        // Set once, unless the block is dropped before.
        @Nullable
        private LocalSpillFile file;
        private int fileReaders;
        private boolean dropped;

        private Block(CachePart part, CachedObject object, long index, int length, MemoryCopy memory)
        {
            this.part = part;
            part.loadingBytes += length;
            this.object = object;
            this.index = index;
            this.length = length;
            this.memory = memory;
        }

        private long position()
        {
            return index * blockBytes;
        }

        private void releaseClaim()
        {
            if (claimed) {
                claimed = false;
                part.loadingBytes -= length;
            }
        }

        @Override
        public void updateBytes(long bytes)
        {
            synchronized (RemoteBlockCache.this) {
                releaseClaim();
                part.usedBytes += bytes;
                if (dropped) {
                    part.chargedBlocks.addFirst(this);
                }
                else {
                    part.chargedBlocks.addLast(this);
                }
            }
        }

        @Override
        public void close()
        {
            synchronized (RemoteBlockCache.this) {
                if (part.chargedBlocks.remove(this)) {
                    part.usedBytes -= length;
                }
            }
            deletion.complete(null);
        }
    }

    /// The bytes of a block from when someone starts to load it, and the lease that pays for them.
    private static final class MemoryCopy
    {
        private final Lease lease;
        private final SettableFuture<byte[]> bytes = SettableFuture.create();
        // The reader that loads the block, and the task that will store it.
        private int users = 2;

        private MemoryCopy(Lease lease)
        {
            this.lease = lease;
        }
    }

    /// A block that must not lose its bytes, which are in its file if they are not in memory.
    private record BlockUse(Block block, @Nullable MemoryCopy memory) {}
}
