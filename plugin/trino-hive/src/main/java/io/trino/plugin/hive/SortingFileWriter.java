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
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.IntStream;

import static com.google.common.base.MoreObjects.toStringHelper;
import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.trino.plugin.base.disk.DiskSpaceReservations.reserveAndWait;
import static io.trino.plugin.hive.HiveErrorCode.HIVE_WRITER_CLOSE_ERROR;
import static io.trino.plugin.hive.HiveErrorCode.HIVE_WRITER_DATA_ERROR;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.lang.String.format;
import static java.util.Comparator.comparing;
import static java.util.Objects.requireNonNull;

public final class SortingFileWriter
        implements FileWriter
{
    private static final Logger log = Logger.get(SortingFileWriter.class);

    private static final int INSTANCE_SIZE = instanceSize(SortingFileWriter.class);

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
    // Reservation account for the temporary files, opened on the first temporary file when the staging directory is on local disk
    private Optional<DiskSpaceReservationAccount> diskSpaceAccount = Optional.empty();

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
    }

    @Override
    public RollbackAction commit()
    {
        flushed = true;

        RollbackAction rollbackAction = createRollbackAction(fileSystem, tempFiles);
        if (!sortBuffer.isEmpty()) {
            // skip temporary files entirely if the total output size is small
            if (tempFiles.isEmpty()) {
                sortBuffer.flushTo(page -> outputWriter.appendRows(stripPage(page)));
                outputWriter.commit();
                return rollbackAction;
            }

            flushToTempFile();
        }

        try {
            writeSorted();
            outputWriter.commit();
        }
        catch (UncheckedIOException e) {
            throw new TrinoException(HIVE_WRITER_CLOSE_ERROR, "Error committing write to Hive", e);
        }
        closeDiskSpaceReservationAccount();

        return rollbackAction;
    }

    @Override
    public void rollback()
    {
        sortBuffer.clear();
        RollbackAction rollbackAction = createRollbackAction(fileSystem, tempFiles);
        try (Closer closer = Closer.create()) {
            closer.register(outputWriter::rollback);
            closer.register(this::closeDiskSpaceReservationAccount);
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
        writeTempFile(pageConsumer -> sortBuffer.flushTo(page -> pageConsumer.accept(stripPage(page))), sortBuffer.getRetainedBytes());
    }

    // TODO: change connector SPI to make this resumable and have memory tracking
    private void writeSorted()
    {
        combineFiles();

        mergeFiles(tempFiles, outputWriter::appendRows);
    }

    private void combineFiles()
    {
        while (tempFiles.size() > maxOpenTempFiles) {
            int count = min(maxOpenTempFiles, tempFiles.size() - (maxOpenTempFiles - 1));

            List<TempFile> smallestFiles = IntStream.range(0, count)
                    .mapToObj(_ -> tempFiles.poll())
                    .collect(toImmutableList());

            long inputBytes = smallestFiles.stream()
                    .mapToLong(TempFile::size)
                    .sum();
            boolean merged = false;
            try {
                writeTempFile(pageConsumer -> mergeFiles(smallestFiles, pageConsumer), inputBytes);
                merged = true;
            }
            finally {
                if (!merged) {
                    // rollback deletes the inputs of a failed merge
                    tempFiles.addAll(smallestFiles);
                }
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
            releaseDiskSpace(files.stream()
                    .mapToLong(TempFile::size)
                    .sum());
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    // Reserves the estimate before writing and settles the reservation to the written size afterwards
    private void writeTempFile(Consumer<Consumer<Page>> pages, long estimatedBytes)
    {
        Location tempFile = getTempFileName();
        long estimateReservedBytes = reserveDiskSpace(estimatedBytes);
        long reservedBytes = estimateReservedBytes;
        setUnwrittenBytes(estimateReservedBytes);
        boolean done = false;

        try (TempFileWriter writer = new TempFileWriter(types, fileSystem, tempFile)) {
            pages.accept(page -> {
                writer.writePage(page);
                setUnwrittenBytes(max(0, estimateReservedBytes - writer.getWrittenBytes()));
            });
            writer.close();
            long writtenBytes = writer.getWrittenBytes();
            if (writtenBytes > reservedBytes) {
                reservedBytes += reserveDiskSpace(writtenBytes - reservedBytes);
            }
            else {
                releaseDiskSpace(reservedBytes - writtenBytes);
                reservedBytes = writtenBytes;
            }
            tempFiles.add(new TempFile(tempFile, writtenBytes));
            tempFilesWrittenBytes += writtenBytes;
            done = true;
        }
        catch (IOException | UncheckedIOException e) {
            throw new TrinoException(HIVE_WRITER_DATA_ERROR, "Failed to write temporary file: " + tempFile, e);
        }
        finally {
            if (!done) {
                cleanupFiles(fileSystem, ImmutableList.of(tempFile));
                releaseDiskSpace(reservedBytes);
            }
            setUnwrittenBytes(0);
        }
    }

    private Optional<DiskSpaceReservationAccount> diskSpaceAccount()
    {
        if (diskSpaceAccount.isEmpty()) {
            diskSpaceAccount = localTempDirectory
                    .map(directory -> diskSpaceManager.createReservationAccount("sorting-file-writer", directory, 1.0));
        }
        return diskSpaceAccount;
    }

    // Returns the bytes reserved, which is zero when the temporary files are not on local disk
    private long reserveDiskSpace(long bytes)
    {
        Optional<DiskSpaceReservationAccount> account = diskSpaceAccount();
        if (account.isEmpty() || bytes == 0) {
            return 0;
        }
        if (!reserveAndWait(account.get(), bytes)) {
            throw new TrinoException(HIVE_WRITER_DATA_ERROR, format("Not enough disk space in %s for sorted write temporary files", tempFilePrefix.parentDirectory()));
        }
        return bytes;
    }

    private void releaseDiskSpace(long bytes)
    {
        if (bytes > 0) {
            diskSpaceAccount.ifPresent(account -> account.release(bytes));
        }
    }

    private void setUnwrittenBytes(long bytes)
    {
        diskSpaceAccount.ifPresent(account -> account.setUnwrittenBytes(bytes));
    }

    private void closeDiskSpaceReservationAccount()
    {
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

    private record TempFile(Location location, long size)
    {
        public TempFile
        {
            checkArgument(size >= 0, "size is negative");
            requireNonNull(location, "location is null");
        }
    }
}
