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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.Iterators;
import com.google.common.io.Closer;
import io.airlift.log.Logger;
import io.airlift.units.DataSize;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.plugin.base.disk.DiskSpaceReservations.Outcome;
import io.trino.plugin.hive.util.MergingPageIterator;
import io.trino.plugin.hive.util.SortBuffer;
import io.trino.plugin.hive.util.TempFileReader;
import io.trino.plugin.hive.util.TempFileWriter;
import io.trino.spi.Page;
import io.trino.spi.PageSorter;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.connector.SortOrder;
import io.trino.spi.disk.DiskSpaceManager;
import io.trino.spi.disk.DiskSpaceReservationAccount;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.PriorityQueue;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.IntStream;

import static com.google.common.base.MoreObjects.toStringHelper;
import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.trino.plugin.base.disk.DiskSpaceReservations.DISK_SPACE_WAIT_TIMEOUT;
import static io.trino.plugin.base.disk.DiskSpaceReservations.awaitReservation;
import static io.trino.plugin.base.disk.DiskSpaceReservations.reservationFailure;
import static io.trino.plugin.hive.HiveErrorCode.HIVE_WRITER_CLOSE_ERROR;
import static io.trino.plugin.hive.HiveErrorCode.HIVE_WRITER_DATA_ERROR;
import static io.trino.spi.StandardErrorCode.GENERIC_INSUFFICIENT_RESOURCES;
import static io.trino.spi.connector.ConnectorPageSink.NOT_BLOCKED;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.util.Comparator.comparing;
import static java.util.Objects.requireNonNull;

public final class SortingFileWriter
        implements FileWriter
{
    private static final Logger log = Logger.get(SortingFileWriter.class);

    private static final int INSTANCE_SIZE = instanceSize(SortingFileWriter.class);
    // The temporary files add no limit of their own to the disk budget
    private static final double MAX_USED_DISK_FRACTION = 1.0;

    // A sort key extracted or computed from each input page, appended after the original channels while sorting and stripped before writing.
    public record DerivedSortColumn(Type type, Function<Page, Block> blockProvider)
    {
        public DerivedSortColumn
        {
            requireNonNull(type, "type is null");
            requireNonNull(blockProvider, "blockProvider is null");
        }
    }

    private final TrinoFileSystem fileSystem;
    private final Location tempFilePrefix;
    private final int maxOpenTempFiles;
    private final List<Type> types;
    private final List<Type> sortTypes;
    private final List<Integer> sortFields;
    private final List<SortOrder> sortOrders;
    private final FileWriter outputWriter;
    private final SortBuffer sortBuffer;
    private final Queue<TempFile> tempFiles = new PriorityQueue<>(comparing(TempFile::size));
    private final AtomicLong nextFileId = new AtomicLong();
    private final TypeOperators typeOperators;
    private final List<DerivedSortColumn> derivedSortColumns;
    private final int originalChannelCount;
    private final int[] keepChannels;
    // Directory of the temporary files on this node's disk, empty when they are not on local disk
    private final Optional<Path> localTempDirectory;
    private final DiskSpaceManager diskSpaceManager;

    private boolean flushed;
    private long tempFilesWrittenBytes;
    // Reservation account for the temporary files, opened with the first reservation when the staging directory is on local disk
    private Optional<DiskSpaceReservationAccount> diskSpaceAccount = Optional.empty();
    // Reservation for the next flush of the sort buffer, requested when the buffer fills
    private Optional<DiskSpaceRequest> flushDiskSpaceRequest = Optional.empty();
    // Reservation for the next temporary file of the commit
    private Optional<DiskSpaceRequest> commitDiskSpaceRequest = Optional.empty();
    // Bytes of the temporary file in progress that the account counts as written
    private long reportedTempFileBytes;

    public SortingFileWriter(
            TrinoFileSystem fileSystem,
            Location tempFilePrefix,
            FileWriter outputWriter,
            DataSize maxMemory,
            int maxOpenTempFiles,
            List<Type> types,
            List<Integer> sortFields,
            List<SortOrder> sortOrders,
            PageSorter pageSorter,
            TypeOperators typeOperators,
            List<DerivedSortColumn> derivedSortColumns,
            Optional<Path> localTempDirectory,
            DiskSpaceManager diskSpaceManager)
    {
        checkArgument(maxOpenTempFiles >= 2, "maxOpenTempFiles must be at least two");
        this.fileSystem = requireNonNull(fileSystem, "fileSystem is null");
        this.tempFilePrefix = requireNonNull(tempFilePrefix, "tempFilePrefix is null");
        this.maxOpenTempFiles = maxOpenTempFiles;
        this.types = ImmutableList.copyOf(requireNonNull(types, "types is null"));
        this.sortFields = ImmutableList.copyOf(requireNonNull(sortFields, "sortFields is null"));
        this.sortOrders = ImmutableList.copyOf(requireNonNull(sortOrders, "sortOrders is null"));
        this.outputWriter = requireNonNull(outputWriter, "outputWriter is null");
        this.typeOperators = requireNonNull(typeOperators, "typeOperators is null");
        this.derivedSortColumns = ImmutableList.copyOf(requireNonNull(derivedSortColumns, "derivedSortColumns is null"));
        this.localTempDirectory = requireNonNull(localTempDirectory, "localTempDirectory is null");
        this.diskSpaceManager = requireNonNull(diskSpaceManager, "diskSpaceManager is null");
        this.originalChannelCount = types.size();
        this.keepChannels = derivedSortColumns.isEmpty() ? new int[0] : IntStream.range(0, types.size()).toArray();

        this.sortTypes = ImmutableList.<Type>builderWithExpectedSize(types.size() + derivedSortColumns.size())
                .addAll(types)
                .addAll(derivedSortColumns.stream().map(DerivedSortColumn::type).toList())
                .build();

        this.sortBuffer = new SortBuffer(maxMemory, sortTypes, sortFields, sortOrders, pageSorter);
    }

    @Override
    public long getWrittenBytes()
    {
        if (flushed) {
            return outputWriter.getWrittenBytes();
        }

        // This is an approximation, since the outputWriter is not used until this write is committed.
        // Returning an approximation is important as the value is used by the PageSink to split files
        // into a reasonable size.
        return tempFilesWrittenBytes;
    }

    @Override
    public long getMemoryUsage()
    {
        return INSTANCE_SIZE + sortBuffer.getRetainedBytes() + outputWriter.getMemoryUsage();
    }

    @Override
    public void appendRows(Page page)
    {
        Page sortPage = expandPage(page);
        if (!sortBuffer.canAdd(sortPage)) {
            flushToTempFile();
        }
        sortBuffer.add(sortPage);
        if (sortBuffer.isFull() && flushDiskSpaceRequest.isEmpty()) {
            // the next page flushes the buffer, so its disk space is requested ahead
            flushDiskSpaceRequest = requestDiskSpace(sortBuffer.getRetainedBytes());
        }
    }

    @Override
    public CompletableFuture<?> isBlocked()
    {
        if (flushDiskSpaceRequest.isEmpty() || flushDiskSpaceRequest.get().reservation().isDone()) {
            return NOT_BLOCKED;
        }
        return flushDiskSpaceRequest.get().reservation().handle((_, _) -> null);
    }

    @Override
    public CompletableFuture<?> prepareCommit()
    {
        while (hasTempFileToWrite()) {
            if (commitDiskSpaceRequest.isEmpty()) {
                commitDiskSpaceRequest = requestNextTempFileDiskSpace();
            }
            if (commitDiskSpaceRequest.isPresent() && !commitDiskSpaceRequest.get().reservation().isDone()) {
                return commitDiskSpaceRequest.get().reservation().handle((_, _) -> null);
            }
            writeNextTempFile();
        }
        return NOT_BLOCKED;
    }

    @Override
    public RollbackAction commit()
    {
        flushed = true;

        RollbackAction rollbackAction = createRollbackAction(fileSystem, tempFiles);
        // skip temporary files entirely if the total output size is small
        if (!sortBuffer.isEmpty() && tempFiles.isEmpty()) {
            sortBuffer.flushTo(page -> outputWriter.appendRows(stripPage(page)));
            outputWriter.commit();
            closeDiskSpaceAccount();
            return rollbackAction;
        }

        try {
            while (hasTempFileToWrite()) {
                writeNextTempFile();
            }
            mergeFiles(tempFiles, outputWriter::appendRows);
            outputWriter.commit();
        }
        catch (UncheckedIOException e) {
            throw new TrinoException(HIVE_WRITER_CLOSE_ERROR, "Error committing write to Hive", e);
        }
        closeDiskSpaceAccount();

        return rollbackAction;
    }

    @Override
    public void rollback()
    {
        sortBuffer.clear();
        RollbackAction rollbackAction = createRollbackAction(fileSystem, tempFiles);
        try (Closer closer = Closer.create()) {
            closer.register(outputWriter::rollback);
            closer.register(this::closeDiskSpaceAccount);
            closer.register(rollbackAction::run);
        }
        catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    private static RollbackAction createRollbackAction(TrinoFileSystem fileSystem, Queue<TempFile> tempFiles)
    {
        return () -> cleanupFiles(fileSystem, tempFiles.stream()
                .map(TempFile::location)
                .collect(toImmutableList()));
    }

    @Override
    public long getValidationCpuNanos()
    {
        return outputWriter.getValidationCpuNanos();
    }

    @Override
    public String toString()
    {
        return toStringHelper(this)
                .add("tempFilePrefix", tempFilePrefix)
                .add("outputWriter", outputWriter)
                .toString();
    }

    private void flushToTempFile()
    {
        flushToTempFile(takeFlushDiskSpaceRequest());
    }

    private void flushToTempFile(Optional<DiskSpaceRequest> diskSpaceRequest)
    {
        writeTempFile(pageConsumer -> sortBuffer.flushTo(page -> pageConsumer.accept(stripPage(page))), diskSpaceRequest);
    }

    private Optional<DiskSpaceRequest> takeFlushDiskSpaceRequest()
    {
        Optional<DiskSpaceRequest> diskSpaceRequest = flushDiskSpaceRequest;
        flushDiskSpaceRequest = Optional.empty();
        if (diskSpaceRequest.isEmpty() || isRefused(diskSpaceRequest.get())) {
            // space refused ahead of the flush is requested again
            return requestDiskSpace(sortBuffer.getRetainedBytes());
        }
        return diskSpaceRequest;
    }

    private static boolean isRefused(DiskSpaceRequest diskSpaceRequest)
    {
        CompletableFuture<Boolean> reservation = diskSpaceRequest.reservation();
        return reservation.state() == Future.State.SUCCESS && !reservation.resultNow();
    }

    // The output file is merged from at most maxOpenTempFiles temporary files that hold all rows
    private boolean hasTempFileToWrite()
    {
        return !tempFiles.isEmpty() && (!sortBuffer.isEmpty() || tempFiles.size() > maxOpenTempFiles);
    }

    private Optional<DiskSpaceRequest> requestNextTempFileDiskSpace()
    {
        if (!sortBuffer.isEmpty()) {
            return takeFlushDiskSpaceRequest();
        }
        if (localTempDirectory.isEmpty()) {
            return Optional.empty();
        }
        long inputBytes = tempFiles.stream()
                .mapToLong(TempFile::size)
                .sorted()
                .limit(combinedFileCount())
                .sum();
        return requestDiskSpace(inputBytes);
    }

    // TODO: change connector SPI to make this resumable and have memory tracking
    private void writeNextTempFile()
    {
        Optional<DiskSpaceRequest> diskSpaceRequest = commitDiskSpaceRequest;
        commitDiskSpaceRequest = Optional.empty();
        if (diskSpaceRequest.isEmpty()) {
            diskSpaceRequest = requestNextTempFileDiskSpace();
        }
        if (!sortBuffer.isEmpty()) {
            flushToTempFile(diskSpaceRequest);
            return;
        }
        combineSmallestFiles(diskSpaceRequest);
    }

    private int combinedFileCount()
    {
        return min(maxOpenTempFiles, tempFiles.size() - (maxOpenTempFiles - 1));
    }

    private void combineSmallestFiles(Optional<DiskSpaceRequest> diskSpaceRequest)
    {
        List<TempFile> smallestFiles = IntStream.range(0, combinedFileCount())
                .mapToObj(_ -> tempFiles.poll())
                .collect(toImmutableList());

        boolean merged = false;
        try {
            writeTempFile(pageConsumer -> mergeFiles(smallestFiles, pageConsumer), diskSpaceRequest);
            merged = true;
        }
        finally {
            if (!merged) {
                // rollback deletes the inputs of a failed merge
                tempFiles.addAll(smallestFiles);
            }
        }
    }

    private void mergeFiles(Collection<TempFile> files, Consumer<Page> consumer)
    {
        try (Closer closer = Closer.create()) {
            Collection<Iterator<Page>> iterators = new ArrayList<>();

            for (TempFile tempFile : files) {
                TempFileReader reader = new TempFileReader(types, fileSystem, tempFile.location());
                closer.register(reader);
                iterators.add(Iterators.transform(reader, this::expandPage));
            }

            new MergingPageIterator(iterators, sortTypes, sortFields, sortOrders, typeOperators)
                    .forEachRemaining(page -> consumer.accept(stripPage(page)));

            fileSystem.deleteFiles(files.stream()
                    .map(TempFile::location)
                    .collect(toImmutableList()));
            long deletedBytes = files.stream()
                    .mapToLong(TempFile::size)
                    .sum();
            diskSpaceAccount.ifPresent(account -> account.releaseWritten(deletedBytes));
            tempFilesWrittenBytes -= deletedBytes;
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * Writes a temporary file once the disk space requested for its estimated size is granted.
     * Blocks the calling thread while the request waits for caches to give space back.
     * Bytes written beyond the estimate are reported as they are written.
     */
    private void writeTempFile(Consumer<Consumer<Page>> writePages, Optional<DiskSpaceRequest> diskSpaceRequest)
    {
        Location tempFile = getTempFileName();
        long reservedBytes = awaitDiskSpace(diskSpaceRequest);
        reportedTempFileBytes = 0;
        boolean done = false;

        try (TempFileWriter pageWriter = new TempFileWriter(types, fileSystem, tempFile)) {
            writePages.accept(page -> {
                pageWriter.writePage(page);
                reportWrittenBytes(pageWriter.getWrittenBytes());
            });
            pageWriter.close();
            long writtenBytes = pageWriter.getWrittenBytes();
            reportWrittenBytes(writtenBytes);
            tempFiles.add(new TempFile(tempFile, writtenBytes));
            tempFilesWrittenBytes += writtenBytes;
            done = true;
        }
        catch (IOException | UncheckedIOException e) {
            throw new TrinoException(HIVE_WRITER_DATA_ERROR, "Failed to write temporary file: " + tempFile, e);
        }
        finally {
            long writtenBytes = reportedTempFileBytes;
            // the part of the estimate that was not written goes back
            long unwrittenBytes = max(0, reservedBytes - writtenBytes);
            diskSpaceAccount.ifPresent(account -> account.releaseReserved(unwrittenBytes));
            if (!done) {
                cleanupFiles(fileSystem, ImmutableList.of(tempFile));
                diskSpaceAccount.ifPresent(account -> account.releaseWritten(writtenBytes));
            }
        }
    }

    private void reportWrittenBytes(long writtenBytes)
    {
        long bytes = writtenBytes - reportedTempFileBytes;
        if (bytes > 0 && diskSpaceAccount.isPresent()) {
            diskSpaceAccount.get().addWrittenBytes(bytes);
            reportedTempFileBytes = writtenBytes;
        }
    }

    private Optional<DiskSpaceReservationAccount> openDiskSpaceAccount()
    {
        if (diskSpaceAccount.isEmpty()) {
            diskSpaceAccount = localTempDirectory
                    .map(directory -> diskSpaceManager.createReservationAccount("sorting-file-writer", directory, MAX_USED_DISK_FRACTION));
        }
        return diskSpaceAccount;
    }

    // Returns no request when the temporary files are not on local disk
    private Optional<DiskSpaceRequest> requestDiskSpace(long bytes)
    {
        return openDiskSpaceAccount()
                .map(account -> new DiskSpaceRequest(bytes, account.reserve(bytes)));
    }

    // Returns the bytes reserved
    private long awaitDiskSpace(Optional<DiskSpaceRequest> diskSpaceRequest)
    {
        if (diskSpaceRequest.isEmpty()) {
            return 0;
        }
        DiskSpaceRequest request = diskSpaceRequest.get();
        DiskSpaceReservationAccount account = diskSpaceAccount.orElseThrow();
        Outcome outcome;
        try {
            outcome = awaitReservation(account, request.bytes(), request.reservation(), DISK_SPACE_WAIT_TIMEOUT);
        }
        catch (IOException e) {
            throw new TrinoException(HIVE_WRITER_DATA_ERROR, "Failed to reserve disk space for sorted write temporary files in " + localTempDirectory.orElseThrow(), e);
        }
        if (outcome == Outcome.GRANTED) {
            return request.bytes();
        }
        throw reservationFailure(GENERIC_INSUFFICIENT_RESOURCES, outcome, request.bytes(), DISK_SPACE_WAIT_TIMEOUT, "sorted write temporary files", localTempDirectory.orElseThrow());
    }

    private void closeDiskSpaceAccount()
    {
        flushDiskSpaceRequest.ifPresent(request -> request.reservation().cancel(false));
        flushDiskSpaceRequest = Optional.empty();
        commitDiskSpaceRequest.ifPresent(request -> request.reservation().cancel(false));
        commitDiskSpaceRequest = Optional.empty();
        diskSpaceAccount.ifPresent(DiskSpaceReservationAccount::close);
    }

    private Page expandPage(Page page)
    {
        if (derivedSortColumns.isEmpty()) {
            return page;
        }
        Block[] blocks = new Block[originalChannelCount + derivedSortColumns.size()];
        for (int i = 0; i < originalChannelCount; i++) {
            blocks[i] = page.getBlock(i);
        }
        for (int i = 0; i < derivedSortColumns.size(); i++) {
            blocks[originalChannelCount + i] = derivedSortColumns.get(i).blockProvider().apply(page);
        }
        return new Page(page.getPositionCount(), blocks);
    }

    private Page stripPage(Page page)
    {
        if (derivedSortColumns.isEmpty()) {
            return page;
        }
        return page.getColumns(keepChannels);
    }

    private static void cleanupFiles(TrinoFileSystem fileSystem, List<Location> locations)
    {
        try {
            fileSystem.deleteFiles(locations);
        }
        catch (IOException e) {
            log.warn(e, "Failed to bulk delete %s temporary files, deleting one at a time", locations.size());
            for (Location location : locations) {
                try {
                    fileSystem.deleteFile(location);
                }
                catch (IOException fileException) {
                    log.warn(fileException, "Failed to delete temporary file: %s", location);
                }
            }
        }
    }

    private Location getTempFileName()
    {
        return Location.of(tempFilePrefix + "." + nextFileId.getAndIncrement());
    }

    private record DiskSpaceRequest(long bytes, CompletableFuture<Boolean> reservation)
    {
        DiskSpaceRequest
        {
            requireNonNull(reservation, "reservation is null");
        }
    }

    private record TempFile(Location location, long size)
    {
        public TempFile
        {
            checkArgument(size >= 0, "size is negative");
            requireNonNull(location, "location is null");
        }
    }
}
