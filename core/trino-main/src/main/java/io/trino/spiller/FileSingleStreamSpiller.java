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
package io.trino.spiller;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.AbstractIterator;
import com.google.common.collect.ImmutableList;
import com.google.common.io.Closer;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.ListeningExecutorService;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.slice.Slice;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.trino.annotation.NotThreadSafe;
import io.trino.execution.buffer.PageDeserializer;
import io.trino.execution.buffer.PageSerializer;
import io.trino.execution.buffer.PagesSerdeFactory;
import io.trino.execution.buffer.PagesSerdeUtil;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.SpillContext;
import io.trino.plugin.base.disk.DiskSpaceReservations.Outcome;
import io.trino.spi.Page;
import io.trino.spi.TrinoException;
import io.trino.spi.disk.DiskSpaceReservationAccount;

import javax.crypto.SecretKey;

import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicLongArray;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.Iterators.transform;
import static com.google.common.util.concurrent.Futures.immediateFuture;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.airlift.units.DataSize.succinctBytes;
import static io.trino.plugin.base.disk.DiskSpaceReservations.DISK_SPACE_WAIT_TIMEOUT;
import static io.trino.plugin.base.disk.DiskSpaceReservations.Outcome.GRANTED;
import static io.trino.plugin.base.disk.DiskSpaceReservations.Outcome.REFUSED;
import static io.trino.plugin.base.disk.DiskSpaceReservations.awaitReservation;
import static io.trino.plugin.base.disk.DiskSpaceReservations.reservationFailure;
import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static io.trino.spi.StandardErrorCode.OUT_OF_SPILL_SPACE;
import static io.trino.spiller.FileSingleStreamSpillerFactory.SPILL_FILE_PREFIX;
import static io.trino.spiller.FileSingleStreamSpillerFactory.SPILL_FILE_SUFFIX;
import static java.lang.Math.max;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.NANOSECONDS;

@NotThreadSafe
public class FileSingleStreamSpiller
        implements SingleStreamSpiller
{
    // Disk space reserved at once for a spill directory, so that one cache reclaim covers many pages
    @VisibleForTesting
    static final DataSize DISK_EXTENT = DataSize.of(16, MEGABYTE);

    private final List<SpillDirectory> spillDirectories;
    private final List<SpillFile> spillFiles;
    // bytes each spill file holds as written on the account of its directory
    private final AtomicLongArray writtenBytes;
    private final Duration diskSpaceWaitTimeout;
    // set while a spill thread writes
    @GuardedBy("this")
    private boolean writing;
    // set once close has deleted the spill files
    @GuardedBy("this")
    private boolean filesDeleted;
    private volatile Optional<CompletableFuture<Boolean>> diskSpaceReservation = Optional.empty();
    private volatile boolean closed;
    private volatile int currentFileIndex;

    private final Closer closer = Closer.create();
    private final PagesSerdeFactory serdeFactory;
    private volatile Optional<SecretKey> encryptionKey;
    private final boolean encrypted;
    private final SpillerStats spillerStats;
    private final SpillContext localSpillContext;
    private final LocalMemoryContext memoryContext;
    private final long fileBufferBytes;

    private final ListeningExecutorService executor;

    private final AtomicBoolean writable = new AtomicBoolean(true);
    private final AtomicLong spilledPagesInMemorySize = new AtomicLong();
    private ListenableFuture<DataSize> spillInProgress = immediateFuture(DataSize.ofBytes(0L));

    private final Runnable fileSystemErrorHandler;

    public FileSingleStreamSpiller(
            PagesSerdeFactory serdeFactory,
            Optional<SecretKey> encryptionKey,
            ListeningExecutorService executor,
            List<SpillDirectory> spillDirectories,
            SpillerStats spillerStats,
            SpillContext spillContext,
            LocalMemoryContext memoryContext,
            Runnable fileSystemErrorHandler)
    {
        this(serdeFactory, encryptionKey, executor, spillDirectories, spillerStats, spillContext, memoryContext, fileSystemErrorHandler, DISK_SPACE_WAIT_TIMEOUT);
    }

    @VisibleForTesting
    FileSingleStreamSpiller(
            PagesSerdeFactory serdeFactory,
            Optional<SecretKey> encryptionKey,
            ListeningExecutorService executor,
            List<SpillDirectory> spillDirectories,
            SpillerStats spillerStats,
            SpillContext spillContext,
            LocalMemoryContext memoryContext,
            Runnable fileSystemErrorHandler,
            Duration diskSpaceWaitTimeout)
    {
        requireNonNull(spillDirectories, "spillDirectories is null");
        checkArgument(!spillDirectories.isEmpty(), "spillDirectories is empty");
        this.spillDirectories = ImmutableList.copyOf(spillDirectories);
        this.writtenBytes = new AtomicLongArray(spillDirectories.size());
        this.diskSpaceWaitTimeout = requireNonNull(diskSpaceWaitTimeout, "diskSpaceWaitTimeout is null");

        this.serdeFactory = requireNonNull(serdeFactory, "serdeFactory is null");
        this.encryptionKey = requireNonNull(encryptionKey, "encryptionKey is null");
        this.encrypted = encryptionKey.isPresent();
        this.executor = requireNonNull(executor, "executor is null");
        this.spillerStats = requireNonNull(spillerStats, "spillerStats is null");
        this.localSpillContext = spillContext.newLocalSpillContext();
        this.memoryContext = requireNonNull(memoryContext, "memoryContext is null");
        this.fileBufferBytes = (long) SpillFile.BUFFER_SIZE * spillDirectories.size();
        // HACK!
        // The writePages() method is called in a separate thread pool and it's possible that
        // these spiller thread can run concurrently with the close() method.
        // Due to this race when the spiller thread is running, the driver thread:
        // 1. Can zero out the memory reservation even though the spiller thread physically holds onto that memory.
        // 2. Can close/delete the temp file(s) used for spilling, which doesn't have any visible side effects, but still not desirable.
        // To hack around the first issue we reserve the memory in the constructor and we release it in the close() method.
        // This means we start accounting for the memory before the spiller thread allocates it, and we release the memory reservation
        // before/after the spiller thread allocates that memory -- whether before or after depends on whether writePages() is in the
        // middle of execution when close() is called (note that this applies to both getAllSpilledPages() and writePages()).
        // getSpilledPages() reads on the driver thread, so it adds its deserializer buffers to this reservation directly.
        // The serializer of writePages() and the deserializers of getAllSpilledPages() run on the spiller threads, so they
        // are counted through updateSerdeRetainedBytes(), which drops updates once close() has released the reservation.
        this.memoryContext.setBytes(fileBufferBytes);
        this.fileSystemErrorHandler = requireNonNull(fileSystemErrorHandler, "filesystemErrorHandler is null");
        // Resources close in reverse order, so the disk space is released after the files are deleted.
        // A spill that is still writing holds its disk space until its thread leaves writePages.
        closer.register(this::releaseDiskSpaceAfterFilesDeleted);
        try {
            ImmutableList.Builder<SpillFile> builder = ImmutableList.builderWithExpectedSize(spillDirectories.size());
            for (SpillDirectory directory : spillDirectories) {
                SpillFile spillFile = new SpillFile(Files.createTempFile(directory.path(), SPILL_FILE_PREFIX, SPILL_FILE_SUFFIX));
                closer.register(spillFile::close);
                builder.add(spillFile);
            }
            this.spillFiles = builder.build();
        }
        catch (IOException e) {
            try {
                closeResources();
            }
            catch (IOException | RuntimeException closeException) {
                e.addSuppressed(closeException);
            }
            this.fileSystemErrorHandler.run();
            throw new TrinoException(GENERIC_INTERNAL_ERROR, "Failed to create spill file", e);
        }
    }

    @Override
    public ListenableFuture<DataSize> spill(Iterator<Page> pageIterator)
    {
        requireNonNull(pageIterator, "pageIterator is null");
        checkNoSpillInProgress();
        spillInProgress = Futures.submit(() -> writePages(pageIterator), executor);
        return spillInProgress;
    }

    @Override
    public long getSpilledPagesInMemorySize()
    {
        return spilledPagesInMemorySize.longValue();
    }

    @Override
    public Iterator<Page> getSpilledPages()
    {
        checkNoSpillInProgress();
        checkState(writable.getAndSet(false), "Repeated reads are disallowed to prevent potential resource leaks");

        try {
            Optional<SecretKey> encryptionKey = this.encryptionKey;
            checkState(encrypted == encryptionKey.isPresent(), "encryptionKey has been discarded");

            PageDeserializer deserializer = serdeFactory.createDeserializer(encryptionKey);
            this.encryptionKey = Optional.empty();

            int fileCount = spillFiles.size();
            List<Iterator<Page>> iterators = new ArrayList<>(fileCount);
            for (SpillFile file : spillFiles) {
                iterators.add(readFilePages(deserializer, file, closer));
            }

            return new AbstractIterator<>()
            {
                int fileIndex;

                @Override
                protected Page computeNext()
                {
                    Iterator<Page> iterator = iterators.get(fileIndex);
                    if (!iterator.hasNext()) {
                        memoryContext.setBytes(fileBufferBytes);
                        checkAllIteratorsExhausted(iterators);
                        return endOfData();
                    }

                    Page page = iterator.next();
                    memoryContext.setBytes(fileBufferBytes + deserializer.getRetainedSizeInBytes());
                    fileIndex = (fileIndex + 1) % fileCount;
                    return page;
                }
            };
        }
        catch (IOException e) {
            fileSystemErrorHandler.run();
            throw new TrinoException(GENERIC_INTERNAL_ERROR, "Failed to read spilled pages", e);
        }
    }

    @Override
    public ListenableFuture<List<Page>> getAllSpilledPages()
    {
        checkNoSpillInProgress();
        checkState(writable.getAndSet(false), "Repeated reads are disallowed to prevent potential resource leaks");

        Optional<SecretKey> encryptionKey = this.encryptionKey;
        checkState(encrypted == encryptionKey.isPresent(), "encryptionKey has been discarded");

        this.encryptionKey = Optional.empty();

        List<ListenableFuture<List<Page>>> futures = new ArrayList<>();
        for (SpillFile file : spillFiles) {
            futures.add(executor.submit(() -> {
                PageDeserializer deserializer = serdeFactory.createDeserializer(encryptionKey);
                ImmutableList.Builder<Page> pages = ImmutableList.builder();
                long reportedDeserializerBytes = 0;
                try (Closer closer = Closer.create()) {
                    Iterator<Page> filePages = readFilePages(deserializer, file, closer);
                    while (filePages.hasNext()) {
                        pages.add(filePages.next());
                        long deserializerBytes = deserializer.getRetainedSizeInBytes();
                        updateSerdeRetainedBytes(deserializerBytes - reportedDeserializerBytes);
                        reportedDeserializerBytes = deserializerBytes;
                    }
                }
                finally {
                    updateSerdeRetainedBytes(-reportedDeserializerBytes);
                }
                return pages.build();
            }));
        }

        // Combine pages from all spill files according to the round-robin order.
        return Futures.transform(Futures.allAsList(futures), pagesPerFile -> {
            ImmutableList.Builder<Page> builder = ImmutableList.builderWithExpectedSize(pagesPerFile.stream().mapToInt(List::size).sum());
            int fileCount = spillFiles.size();

            List<Iterator<Page>> iterators = new ArrayList<>(fileCount);
            for (List<Page> pages : pagesPerFile) {
                iterators.add(pages.iterator());
            }

            int fileIndex = 0;
            while (iterators.get(fileIndex).hasNext()) {
                builder.add(iterators.get(fileIndex).next());
                fileIndex = (fileIndex + 1) % fileCount;
            }
            checkAllIteratorsExhausted(iterators);
            return builder.build();
        }, executor);
    }

    private static void checkAllIteratorsExhausted(List<Iterator<Page>> iterators)
    {
        iterators.forEach(iterator -> checkState(!iterator.hasNext(), "spill file iterator not fully consumed"));
    }

    private DataSize writePages(Iterator<Page> pages)
    {
        if (!startWriting()) {
            throw new TrinoException(GENERIC_INTERNAL_ERROR, "Spiller is closed");
        }
        try {
            return writeSpillFiles(pages);
        }
        finally {
            finishWriting();
        }
    }

    private synchronized boolean startWriting()
    {
        if (closed) {
            return false;
        }
        writing = true;
        return true;
    }

    private void finishWriting()
    {
        synchronized (this) {
            writing = false;
            if (!filesDeleted) {
                return;
            }
        }
        releaseAllDiskSpace();
    }

    private void releaseDiskSpaceAfterFilesDeleted()
    {
        synchronized (this) {
            filesDeleted = true;
            if (writing) {
                return;
            }
        }
        releaseAllDiskSpace();
    }

    private DataSize writeSpillFiles(Iterator<Page> pages)
    {
        checkState(writable.get(), "Spilling no longer allowed. The spiller has been made non-writable on first read for subsequent reads to be consistent");

        Optional<SecretKey> encryptionKey = this.encryptionKey;
        checkState(encrypted == encryptionKey.isPresent(), "encryptionKey has been discarded");
        PageSerializer serializer = serdeFactory.createSerializer(encryptionKey);

        long spilledPagesBytes = 0;
        long reportedSerializerBytes = 0;
        int fileIndex = currentFileIndex;
        int fileCount = spillFiles.size();
        boolean firstPage = true;

        spillDirectories.forEach(SpillDirectory::addWriter);
        try {
            while (pages.hasNext()) {
                Page page = pages.next();
                long pageSizeInBytes = page.getSizeInBytes();
                Slice serialized = serializer.serialize(page);
                long serializedPageSize = serialized.length();

                long serializerBytes = serializer.getRetainedSizeInBytes();
                updateSerdeRetainedBytes(serializerBytes - reportedSerializerBytes);
                reportedSerializerBytes = serializerBytes;

                writePage(fileIndex, serialized, firstPage, pages);
                firstPage = false;

                spilledPagesBytes += pageSizeInBytes;

                spilledPagesInMemorySize.addAndGet(pageSizeInBytes);
                localSpillContext.updateBytes(serializedPageSize);
                spillerStats.addToTotalSpilledBytes(serializedPageSize);

                fileIndex = (fileIndex + 1) % fileCount;
            }

            currentFileIndex = fileIndex;

            for (SpillFile file : spillFiles) {
                file.closeOutput();
            }
        }
        catch (UncheckedIOException | IOException e) {
            fileSystemErrorHandler.run();
            throw new TrinoException(GENERIC_INTERNAL_ERROR, "Failed to spill pages", e);
        }
        finally {
            updateSerdeRetainedBytes(-reportedSerializerBytes);
            // the last spill writing to a directory returns the reserved bytes that no page claimed
            spillDirectories.forEach(SpillDirectory::removeWriter);
        }

        return DataSize.ofBytes(spilledPagesBytes);
    }

    private void writePage(int fileIndex, Slice serialized, boolean firstPage, Iterator<Page> remainingPages)
            throws IOException
    {
        SpillDirectory directory = spillDirectories.get(fileIndex);
        long bytes = serialized.length();
        claimDiskSpace(directory, bytes, firstPage, remainingPages);
        try {
            spillFiles.get(fileIndex).writeBytes(serialized);
        }
        finally {
            // a failed write can leave part of the page on disk, so its claim stays until close deletes the file
            directory.account().addWrittenBytes(bytes);
            writtenBytes.addAndGet(fileIndex, bytes);
        }
    }

    /**
     * Claims disk space for the next page. A spill of several pages reserves a whole extent when the page is smaller
     * than an extent and the account has room for one. A spill of one page, a page at least as large as an extent
     * and a spill whose extent was refused reserve only the bytes that the directory does not already hold.
     * Blocks the spill thread while caches give space back, until the wait times out or the spiller closes.
     */
    private void claimDiskSpace(SpillDirectory directory, long pageBytes, boolean firstPage, Iterator<Page> remainingPages)
            throws IOException
    {
        if (directory.claim(pageBytes)) {
            return;
        }
        long bytes = DISK_EXTENT.toBytes();
        boolean extentWanted = pageBytes < bytes;
        if (extentWanted && firstPage) {
            // a spill of several pages shares an extent from its first page, and the check can build the next page
            extentWanted = remainingPages.hasNext();
        }
        // the extent and the request that follows a refused extent share one deadline
        long deadline = System.nanoTime() + diskSpaceWaitTimeout.roundTo(NANOSECONDS);
        Outcome outcome = REFUSED;
        // an extent that the account has no room for is refused, so the spill goes straight to the bytes it is short of
        if (extentWanted && directory.account().getAvailableBytes() >= bytes) {
            outcome = reserveAndWait(directory.account(), bytes, deadline);
            if (outcome == GRANTED) {
                directory.addUnclaimedBytes(bytes - pageBytes);
                return;
            }
        }
        if (outcome == REFUSED) {
            long heldBytes = directory.claimUpTo(pageBytes);
            bytes = pageBytes - heldBytes;
            if (bytes == 0) {
                // another spill reserved an extent for the directory in the meantime
                return;
            }
            boolean granted = false;
            try {
                outcome = reserveAndWait(directory.account(), bytes, deadline);
                granted = outcome == GRANTED;
            }
            finally {
                if (!granted) {
                    directory.addUnclaimedBytes(heldBytes);
                }
            }
            if (granted) {
                return;
            }
            if (outcome == REFUSED && directory.claim(pageBytes)) {
                // another spill returned bytes to the directory while this one waited
                return;
            }
        }
        if (closed) {
            throw new TrinoException(GENERIC_INTERNAL_ERROR, "Spiller closed while waiting for disk space");
        }
        throw reservationFailure(OUT_OF_SPILL_SPACE, outcome, bytes, diskSpaceWaitTimeout, "a spill page of %s".formatted(succinctBytes(pageBytes)), directory.path());
    }

    private Outcome reserveAndWait(DiskSpaceReservationAccount account, long bytes, long deadline)
            throws IOException
    {
        CompletableFuture<Boolean> reservation = account.reserve(bytes);
        diskSpaceReservation = Optional.of(reservation);
        if (closed) {
            reservation.cancel(false);
        }
        try {
            Duration timeout = new Duration(max(0, deadline - System.nanoTime()), NANOSECONDS);
            return awaitReservation(account, bytes, reservation, timeout);
        }
        finally {
            diskSpaceReservation = Optional.empty();
        }
    }

    private void releaseAllDiskSpace()
    {
        for (int fileIndex = 0; fileIndex < spillDirectories.size(); fileIndex++) {
            spillDirectories.get(fileIndex).account().releaseWritten(writtenBytes.getAndSet(fileIndex, 0));
        }
    }

    @Override
    public void close()
    {
        encryptionKey = Optional.empty();
        synchronized (this) {
            closed = true;
        }
        diskSpaceReservation.ifPresent(reservation -> reservation.cancel(false));

        try {
            closeResources();
        }
        catch (IOException e) {
            fileSystemErrorHandler.run();
            throw new TrinoException(GENERIC_INTERNAL_ERROR, "Failed to close spiller", e);
        }
    }

    private void closeResources()
            throws IOException
    {
        closer.register(localSpillContext::close);
        closer.register(this::releaseMemory);
        closer.close();
    }

    private void updateSerdeRetainedBytes(long delta)
    {
        if (delta == 0) {
            return;
        }
        synchronized (this) {
            if (!closed) {
                memoryContext.addBytes(delta);
            }
        }
    }

    private synchronized void releaseMemory()
    {
        memoryContext.setBytes(0);
    }

    private void checkNoSpillInProgress()
    {
        checkState(spillInProgress.isDone(), "spill in progress");
    }

    /**
     * Returns an iterator that exposes all pages stored in the given file.
     * Pages are lazily deserialized as the iterator is consumed.
     */
    private Iterator<Page> readFilePages(PageDeserializer deserializer, SpillFile file, Closer closer)
            throws IOException
    {
        InputStream input = closer.register(file.newInputStream());
        return transform(closeWhenExhausted(PagesSerdeUtil.readSerializedPages(input), input), deserializer::deserialize);
    }

    private static <T> Iterator<T> closeWhenExhausted(Iterator<T> iterator, Closeable resource)
    {
        requireNonNull(iterator, "iterator is null");
        requireNonNull(resource, "resource is null");

        return new AbstractIterator<>()
        {
            @Override
            protected T computeNext()
            {
                if (iterator.hasNext()) {
                    return iterator.next();
                }
                try {
                    resource.close();
                }
                catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
                return endOfData();
            }
        };
    }
}
