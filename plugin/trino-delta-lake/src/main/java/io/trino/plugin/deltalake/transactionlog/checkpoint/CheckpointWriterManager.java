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
package io.trino.plugin.deltalake.transactionlog.checkpoint;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.inject.Inject;
import io.airlift.concurrent.BoundedExecutor;
import io.airlift.json.JsonCodec;
import io.airlift.json.JsonMapperProvider;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoInputFile;
import io.trino.filesystem.TrinoOutputFile;
import io.trino.parquet.writer.ParquetWriterOptions;
import io.trino.plugin.base.metrics.FileFormatDataSourceStats;
import io.trino.plugin.deltalake.DeltaLakeColumnHandle;
import io.trino.plugin.deltalake.DeltaLakeConfig;
import io.trino.plugin.deltalake.DeltaLakeFileSystemFactory;
import io.trino.plugin.deltalake.DeltaLakeTableCredentials;
import io.trino.plugin.deltalake.ForDeltaLakeMetadata;
import io.trino.plugin.deltalake.transactionlog.AddFileEntry;
import io.trino.plugin.deltalake.transactionlog.CheckpointMetadataEntry;
import io.trino.plugin.deltalake.transactionlog.DeltaLakeTransactionLogEntry;
import io.trino.plugin.deltalake.transactionlog.FileEntryKey;
import io.trino.plugin.deltalake.transactionlog.MetadataEntry;
import io.trino.plugin.deltalake.transactionlog.ProtocolEntry;
import io.trino.plugin.deltalake.transactionlog.RemoveFileEntry;
import io.trino.plugin.deltalake.transactionlog.SidecarEntry;
import io.trino.plugin.deltalake.transactionlog.TableSnapshot;
import io.trino.plugin.deltalake.transactionlog.TableSnapshot.MetadataAndProtocolEntry;
import io.trino.plugin.deltalake.transactionlog.TransactionEntry;
import io.trino.plugin.deltalake.transactionlog.TransactionLogAccess;
import io.trino.plugin.deltalake.transactionlog.V2Checkpoint;
import io.trino.plugin.deltalake.transactionlog.checkpoint.CheckpointWriter.CheckpointFileWriter;
import io.trino.spi.NodeVersion;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.type.TypeManager;
import io.trino.spi.type.TypeOperators;
import jakarta.annotation.Nullable;
import tools.jackson.databind.json.JsonMapper;

import java.io.ByteArrayOutputStream;
import java.io.Closeable;
import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.lang.invoke.MethodHandle;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.function.Function;
import java.util.stream.Stream;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Predicates.alwaysTrue;
import static com.google.common.base.Throwables.throwIfUnchecked;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.plugin.deltalake.DeltaLakeErrorCode.DELTA_LAKE_INVALID_SCHEMA;
import static io.trino.plugin.deltalake.DeltaLakeSessionProperties.isParquetWriterPageIndexEnabled;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeSchemaSupport.extractPartitionColumns;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeTableFeatures.V2_CHECKPOINT_FEATURE_NAME;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeTransactionLogEntry.checkpointMetadataEntry;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeTransactionLogEntry.metadataEntry;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeTransactionLogEntry.protocolEntry;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeTransactionLogEntry.sidecarEntry;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeTransactionLogEntry.transactionEntry;
import static io.trino.plugin.deltalake.transactionlog.TransactionLogParser.LAST_CHECKPOINT_FILENAME;
import static io.trino.plugin.deltalake.transactionlog.TransactionLogParser.deserializePartitionValue;
import static io.trino.plugin.deltalake.transactionlog.TransactionLogUtil.getTransactionLogDir;
import static io.trino.plugin.deltalake.transactionlog.checkpoint.CheckpointEntryIterator.EntryType.ADD;
import static io.trino.plugin.deltalake.transactionlog.checkpoint.CheckpointEntryIterator.EntryType.METADATA;
import static io.trino.plugin.deltalake.transactionlog.checkpoint.CheckpointEntryIterator.EntryType.PROTOCOL;
import static io.trino.plugin.deltalake.transactionlog.checkpoint.CheckpointEntryIterator.EntryType.REMOVE;
import static io.trino.plugin.deltalake.transactionlog.checkpoint.CheckpointEntryIterator.EntryType.TRANSACTION;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.NEVER_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.function.InvocationConvention.simpleConvention;
import static java.util.Objects.requireNonNull;
import static java.util.UUID.randomUUID;

/**
 * Writes a checkpoint from the last checkpoint and the commits after it.
 * Only metadata, protocol, transaction and log tail entries are held in memory.
 * Add and remove entries of the last checkpoint are copied to the new file as they are read,
 * skipping files that a later commit touched.
 * V2 checkpoints sorted by partition are the exception: their add and remove entries are all held in memory, to sort them over the sidecar files.
 */
public class CheckpointWriterManager
{
    private static final JsonMapper JSON_MAPPER = new JsonMapperProvider().get();
    private static final String SIDECARS_DIRECTORY = "_sidecars";

    private final TypeManager typeManager;
    private final CheckpointSchemaManager checkpointSchemaManager;
    private final DeltaLakeFileSystemFactory fileSystemFactory;
    private final Function<ConnectorSession, CheckpointWriter> checkpointWriterFactory;
    private final TransactionLogAccess transactionLogAccess;
    private final FileFormatDataSourceStats fileFormatDataSourceStats;
    private final JsonCodec<LastCheckpoint> lastCheckpointCodec;
    private final Executor executorService;
    private final int checkpointProcessingParallelism;
    private final long checkpointSidecarMaxEntries;
    private final boolean checkpointSidecarSortByPartitionEnabled;

    @Inject
    public CheckpointWriterManager(
            TypeManager typeManager,
            CheckpointSchemaManager checkpointSchemaManager,
            DeltaLakeFileSystemFactory fileSystemFactory,
            NodeVersion nodeVersion,
            TransactionLogAccess transactionLogAccess,
            FileFormatDataSourceStats fileFormatDataSourceStats,
            JsonCodec<LastCheckpoint> lastCheckpointCodec,
            DeltaLakeConfig deltaLakeConfig,
            @ForDeltaLakeMetadata ExecutorService executorService)
    {
        this(typeManager,
                checkpointSchemaManager,
                fileSystemFactory,
                session -> new CheckpointWriter(typeManager, checkpointSchemaManager, nodeVersion.toString(), ParquetWriterOptions.builder()
                        .setPageIndexEnabled(isParquetWriterPageIndexEnabled(session))
                        .build()),
                transactionLogAccess,
                fileFormatDataSourceStats,
                lastCheckpointCodec,
                deltaLakeConfig,
                executorService);
    }

    @VisibleForTesting
    CheckpointWriterManager(
            TypeManager typeManager,
            CheckpointSchemaManager checkpointSchemaManager,
            DeltaLakeFileSystemFactory fileSystemFactory,
            Function<ConnectorSession, CheckpointWriter> checkpointWriterFactory,
            TransactionLogAccess transactionLogAccess,
            FileFormatDataSourceStats fileFormatDataSourceStats,
            JsonCodec<LastCheckpoint> lastCheckpointCodec,
            DeltaLakeConfig deltaLakeConfig,
            ExecutorService executorService)
    {
        this.typeManager = requireNonNull(typeManager, "typeManager is null");
        this.checkpointSchemaManager = requireNonNull(checkpointSchemaManager, "checkpointSchemaManager is null");
        this.fileSystemFactory = requireNonNull(fileSystemFactory, "fileSystemFactory is null");
        this.checkpointWriterFactory = requireNonNull(checkpointWriterFactory, "checkpointWriterFactory is null");
        this.transactionLogAccess = requireNonNull(transactionLogAccess, "transactionLogAccess is null");
        this.fileFormatDataSourceStats = requireNonNull(fileFormatDataSourceStats, "fileFormatDataSourceStats is null");
        this.lastCheckpointCodec = requireNonNull(lastCheckpointCodec, "lastCheckpointCodec is null");
        this.executorService = requireNonNull(executorService, "ExecutorService is null");
        this.checkpointProcessingParallelism = deltaLakeConfig.getCheckpointProcessingParallelism();
        this.checkpointSidecarMaxEntries = deltaLakeConfig.getCheckpointSidecarMaxEntries();
        this.checkpointSidecarSortByPartitionEnabled = deltaLakeConfig.isCheckpointSidecarSortByPartitionEnabled();
    }

    public void writeCheckpoint(ConnectorSession session, TableSnapshot snapshot, Optional<DeltaLakeTableCredentials> tableCredentials)
    {
        try {
            SchemaTableName table = snapshot.getTable();
            long newCheckpointVersion = snapshot.getVersion();
            snapshot.getLastCheckpointVersion().ifPresent(
                    lastCheckpoint -> checkArgument(
                            newCheckpointVersion > lastCheckpoint,
                            "written checkpoint %s for table %s must be greater than last checkpoint version %s",
                            newCheckpointVersion,
                            table,
                            lastCheckpoint));

            TrinoFileSystem fileSystem = fileSystemFactory.create(session, tableCredentials);
            Executor checkpointReadExecutor = new BoundedExecutor(executorService, checkpointProcessingParallelism);

            // Holds the metadata, protocol, transaction and log tail entries of the new checkpoint
            CheckpointBuilder checkpointBuilder = new CheckpointBuilder();
            List<DeltaLakeTransactionLogEntry> checkpointLogEntries;
            try (Stream<DeltaLakeTransactionLogEntry> checkpointLogEntriesStream = snapshot.getCheckpointTransactionLogEntries(
                    session,
                    ImmutableSet.of(METADATA, PROTOCOL, TRANSACTION),
                    checkpointSchemaManager,
                    typeManager,
                    fileSystem,
                    fileFormatDataSourceStats,
                    Optional.empty(),
                    TupleDomain.all(),
                    Optional.empty(),
                    checkpointReadExecutor)) {
                // V2 checkpoints in JSON format return every entry type, so only the requested types are kept
                checkpointLogEntries = checkpointLogEntriesStream
                        .filter(entry -> entry.getMetaData() != null || entry.getProtocol() != null || entry.getTxn() != null)
                        .collect(toImmutableList());
            }

            Optional<MetadataAndProtocolEntry> lastCheckpointMetadataAndProtocol = Optional.empty();
            if (!checkpointLogEntries.isEmpty()) {
                // TODO HACK: this call is required only to ensure that cachedMetadataEntry is set in snapshot (https://github.com/trinodb/trino/issues/12032),
                // so we can read add entries below this should be reworked so we pass metadata entry explicitly to getCheckpointTransactionLogEntries,
                // and we should get rid of `setCachedMetadata` in TableSnapshot to make it immutable.
                // Also more proper would be to use metadata entry obtained above in snapshot.getCheckpointTransactionLogEntries to read other checkpoint entries, but using newer one should not do harm.
                transactionLogAccess.getMetadataEntry(session, fileSystem, snapshot);

                MetadataEntry lastCheckpointMetadata = checkpointLogEntries.stream()
                        .map(DeltaLakeTransactionLogEntry::getMetaData)
                        .filter(Objects::nonNull)
                        .findFirst()
                        .orElseThrow(() -> new TrinoException(DELTA_LAKE_INVALID_SCHEMA, "Metadata not found in transaction log for " + snapshot.getTable()));
                ProtocolEntry lastCheckpointProtocol = checkpointLogEntries.stream()
                        .map(DeltaLakeTransactionLogEntry::getProtocol)
                        .filter(Objects::nonNull)
                        .findFirst()
                        .orElseThrow(() -> new TrinoException(DELTA_LAKE_INVALID_SCHEMA, "Protocol not found in transaction log for " + snapshot.getTable()));
                lastCheckpointMetadataAndProtocol = Optional.of(new MetadataAndProtocolEntry(lastCheckpointMetadata, lastCheckpointProtocol));

                checkpointLogEntries.forEach(checkpointBuilder::addLogEntry);
            }

            snapshot.getJsonTransactionLogEntries(fileSystem)
                    .forEach(checkpointBuilder::addLogEntry);
            CheckpointEntries logTailEntries = checkpointBuilder.build();

            Location transactionLogDir = Location.of(getTransactionLogDir(snapshot.getTableLocation()));
            CheckpointWriter checkpointWriter = checkpointWriterFactory.apply(session);
            LastCheckpoint newLastCheckpoint;
            if (isV2CheckpointEnabled(logTailEntries.metadataEntry(), logTailEntries.protocolEntry())) {
                Sidecars sidecars;
                if (checkpointSidecarSortByPartitionEnabled) {
                    // Sorting the file entries over the sidecars requires all of them in memory
                    ImmutableSet.Builder<AddFileEntry> addFileEntries = ImmutableSet.builder();
                    ImmutableSet.Builder<RemoveFileEntry> removeFileEntries = ImmutableSet.builder();
                    readLastCheckpointFileEntries(session, snapshot, fileSystem, lastCheckpointMetadataAndProtocol, logTailEntries, checkpointReadExecutor, addFileEntries::add, removeFileEntries::add);
                    CheckpointEntries checkpointEntries = new CheckpointEntries(
                            logTailEntries.metadataEntry(),
                            logTailEntries.protocolEntry(),
                            logTailEntries.transactionEntries(),
                            addFileEntries.addAll(logTailEntries.addFileEntries()).build(),
                            removeFileEntries.addAll(logTailEntries.removeFileEntries()).build());
                    sidecars = writeSortedSidecars(fileSystem, transactionLogDir, newCheckpointVersion, checkpointEntries, checkpointWriter);
                }
                else {
                    try (StreamingSidecarWriter sidecarWriter = new StreamingSidecarWriter(
                            fileSystem,
                            transactionLogDir,
                            newCheckpointVersion,
                            logTailEntries.metadataEntry(),
                            logTailEntries.protocolEntry(),
                            checkpointWriter,
                            checkpointSidecarMaxEntries)) {
                        readLastCheckpointFileEntries(session, snapshot, fileSystem, lastCheckpointMetadataAndProtocol, logTailEntries, checkpointReadExecutor, sidecarWriter::writeAddFile, sidecarWriter::writeRemoveFile);
                        for (AddFileEntry addFileEntry : logTailEntries.addFileEntries()) {
                            sidecarWriter.writeAddFile(addFileEntry);
                        }
                        for (RemoveFileEntry removeFileEntry : logTailEntries.removeFileEntries()) {
                            sidecarWriter.writeRemoveFile(removeFileEntry);
                        }
                        sidecars = sidecarWriter.finish();
                    }
                }
                newLastCheckpoint = writeV2Checkpoint(fileSystem, transactionLogDir, newCheckpointVersion, logTailEntries, sidecars);
            }
            else {
                Location targetFile = transactionLogDir.appendPath("%020d.checkpoint.parquet".formatted(newCheckpointVersion));
                TrinoOutputFile checkpointFile = fileSystem.newOutputFile(targetFile);
                try (CheckpointFileWriter checkpointFileWriter = checkpointWriter.createWriter(logTailEntries.metadataEntry(), logTailEntries.protocolEntry(), checkpointFile)) {
                    for (TransactionEntry transactionEntry : logTailEntries.transactionEntries()) {
                        checkpointFileWriter.writeTransaction(transactionEntry);
                    }
                    readLastCheckpointFileEntries(session, snapshot, fileSystem, lastCheckpointMetadataAndProtocol, logTailEntries, checkpointReadExecutor, checkpointFileWriter::writeAddFile, checkpointFileWriter::writeRemoveFile);
                    for (AddFileEntry addFileEntry : logTailEntries.addFileEntries()) {
                        checkpointFileWriter.writeAddFile(addFileEntry);
                    }
                    for (RemoveFileEntry removeFileEntry : logTailEntries.removeFileEntries()) {
                        checkpointFileWriter.writeRemoveFile(removeFileEntry);
                    }
                    checkpointFileWriter.finish();
                    newLastCheckpoint = new LastCheckpoint(newCheckpointVersion, checkpointFileWriter.getEntryCount(), Optional.empty(), Optional.empty());
                }
            }

            // update last checkpoint file
            Location checkpointPath = transactionLogDir.appendPath(LAST_CHECKPOINT_FILENAME);
            TrinoOutputFile outputFile = fileSystem.newOutputFile(checkpointPath);
            outputFile.createOrOverwrite(lastCheckpointCodec.toJsonBytes(newLastCheckpoint));
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * Passes on the add and remove entries of the last checkpoint one at a time, skipping files that a later commit touched
     */
    private void readLastCheckpointFileEntries(
            ConnectorSession session,
            TableSnapshot snapshot,
            TrinoFileSystem fileSystem,
            Optional<MetadataAndProtocolEntry> lastCheckpointMetadataAndProtocol,
            CheckpointEntries logTailEntries,
            Executor checkpointReadExecutor,
            FileEntryConsumer<AddFileEntry> addFileConsumer,
            FileEntryConsumer<RemoveFileEntry> removeFileConsumer)
            throws IOException
    {
        if (lastCheckpointMetadataAndProtocol.isEmpty()) {
            return;
        }

        // Files touched by commits after the last checkpoint supersede the entries the last checkpoint holds for them
        Set<FileEntryKey> logTailFileKeys = Stream.concat(
                        logTailEntries.addFileEntries().stream().map(FileEntryKey::of),
                        logTailEntries.removeFileEntries().stream().map(FileEntryKey::of))
                .collect(toImmutableSet());
        try (Stream<DeltaLakeTransactionLogEntry> checkpointLogEntriesStream = snapshot.getCheckpointTransactionLogEntries(
                session,
                ImmutableSet.of(ADD, REMOVE),
                checkpointSchemaManager,
                typeManager,
                fileSystem,
                fileFormatDataSourceStats,
                lastCheckpointMetadataAndProtocol,
                TupleDomain.all(),
                Optional.of(alwaysTrue()),
                checkpointReadExecutor)) {
            // forEach receives entries one at a time, iterator() on this stream buffers the whole checkpoint
            checkpointLogEntriesStream.forEach(logEntry -> {
                try {
                    AddFileEntry addFileEntry = logEntry.getAdd();
                    if (addFileEntry != null && !logTailFileKeys.contains(FileEntryKey.of(addFileEntry))) {
                        addFileConsumer.accept(addFileEntry);
                    }
                    RemoveFileEntry removeFileEntry = logEntry.getRemove();
                    if (removeFileEntry != null && !logTailFileKeys.contains(FileEntryKey.of(removeFileEntry))) {
                        removeFileConsumer.accept(removeFileEntry);
                    }
                }
                catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            });
        }
    }

    private interface FileEntryConsumer<T>
    {
        void accept(T entry)
                throws IOException;
    }

    private static boolean isV2CheckpointEnabled(MetadataEntry metadataEntry, ProtocolEntry protocolEntry)
    {
        // Writers may always produce classic V1 checkpoints, so only switch to V2 checkpoints when the table asks for them
        // https://github.com/delta-io/delta/blob/master/PROTOCOL.md#checkpoints
        return protocolEntry.writerFeaturesContains(V2_CHECKPOINT_FEATURE_NAME) && metadataEntry.isV2CheckpointPolicy();
    }

    /**
     * The sidecar files of a V2 checkpoint, and the total number of add and remove entries they hold
     */
    private record Sidecars(List<SidecarEntry> entries, long fileEntryCount)
    {
        private Sidecars
        {
            entries = ImmutableList.copyOf(entries);
        }
    }

    /**
     * Writes add and remove entries to sidecar files as it receives them, starting a new file every {@code maxEntriesPerSidecar} entries.
     * Closing the writer before calling finish discards the open file, but leaves the sidecars already written behind, as unreferenced files.
     */
    private static class StreamingSidecarWriter
            implements Closeable
    {
        private final TrinoFileSystem fileSystem;
        private final Location sidecarsDirectory;
        private final long version;
        private final MetadataEntry metadataEntry;
        private final ProtocolEntry protocolEntry;
        private final CheckpointWriter checkpointWriter;
        private final long maxEntriesPerSidecar;
        private final List<SidecarEntry> sidecarEntries = new ArrayList<>();
        private long fileEntryCount;
        @Nullable
        private String currentName;
        @Nullable
        private CheckpointFileWriter currentWriter;

        private StreamingSidecarWriter(
                TrinoFileSystem fileSystem,
                Location transactionLogDir,
                long version,
                MetadataEntry metadataEntry,
                ProtocolEntry protocolEntry,
                CheckpointWriter checkpointWriter,
                long maxEntriesPerSidecar)
        {
            this.fileSystem = requireNonNull(fileSystem, "fileSystem is null");
            this.sidecarsDirectory = transactionLogDir.appendPath(SIDECARS_DIRECTORY);
            this.version = version;
            this.metadataEntry = requireNonNull(metadataEntry, "metadataEntry is null");
            this.protocolEntry = requireNonNull(protocolEntry, "protocolEntry is null");
            this.checkpointWriter = requireNonNull(checkpointWriter, "checkpointWriter is null");
            this.maxEntriesPerSidecar = maxEntriesPerSidecar;
        }

        public void writeAddFile(AddFileEntry addFileEntry)
                throws IOException
        {
            openSidecarIfNeeded();
            currentWriter.writeAddFile(addFileEntry);
            entryWritten();
        }

        public void writeRemoveFile(RemoveFileEntry removeFileEntry)
                throws IOException
        {
            openSidecarIfNeeded();
            currentWriter.writeRemoveFile(removeFileEntry);
            entryWritten();
        }

        /**
         * Completes the last sidecar. Without any entry written, there are no sidecars.
         */
        public Sidecars finish()
                throws IOException
        {
            if (currentWriter != null) {
                finishSidecar();
            }
            return new Sidecars(sidecarEntries, fileEntryCount);
        }

        private void openSidecarIfNeeded()
                throws IOException
        {
            if (currentWriter == null) {
                // The total number of sidecars is not known yet, so unlike for sorted sidecars the name only has the part number
                currentName = "%020d.checkpoint.%010d.%s.parquet".formatted(version, sidecarEntries.size() + 1, randomUUID());
                currentWriter = checkpointWriter.createSidecarWriter(metadataEntry, protocolEntry, fileSystem.newOutputFile(sidecarsDirectory.appendPath(currentName)));
            }
        }

        private void entryWritten()
                throws IOException
        {
            fileEntryCount++;
            if (currentWriter.getEntryCount() >= maxEntriesPerSidecar) {
                finishSidecar();
            }
        }

        private void finishSidecar()
                throws IOException
        {
            currentWriter.finish();
            currentWriter = null;
            sidecarEntries.add(createSidecarEntry(fileSystem, sidecarsDirectory, currentName));
        }

        @Override
        public void close()
                throws IOException
        {
            if (currentWriter != null) {
                currentWriter.close();
            }
        }
    }

    private static SidecarEntry createSidecarEntry(TrinoFileSystem fileSystem, Location sidecarsDirectory, String sidecarName)
            throws IOException
    {
        TrinoInputFile sidecarFile = fileSystem.newInputFile(sidecarsDirectory.appendPath(sidecarName));
        return new SidecarEntry(sidecarName, sidecarFile.length(), sidecarFile.lastModified().toEpochMilli(), Optional.empty());
    }

    /**
     * Sorts the add and remove file actions and writes them in sidecar files of at most {@code checkpointSidecarMaxEntries} entries each,
     * in parallel. A failed write leaves the sidecars already written behind, as unreferenced files.
     */
    private Sidecars writeSortedSidecars(
            TrinoFileSystem fileSystem,
            Location transactionLogDir,
            long version,
            CheckpointEntries entries,
            CheckpointWriter checkpointWriter)
            throws IOException
    {
        CheckpointEntries sortedEntries = sortForRangeSidecars(entries, extractPartitionColumns(entries.metadataEntry(), entries.protocolEntry(), typeManager), typeManager.getTypeOperators());
        List<CheckpointEntries> parts = splitFileActions(sortedEntries, checkpointSidecarMaxEntries);
        if (parts.isEmpty()) {
            // A checkpoint without file actions needs no sidecar
            return new Sidecars(ImmutableList.of(), 0);
        }

        Location sidecarsDirectory = transactionLogDir.appendPath(SIDECARS_DIRECTORY);
        Executor executor = new BoundedExecutor(executorService, checkpointProcessingParallelism);
        List<CompletableFuture<SidecarEntry>> futures = new ArrayList<>();
        for (int part = 0; part < parts.size(); part++) {
            // Same naming as Delta Lake for Spark, the part number is informational
            String sidecarName = "%020d.checkpoint.%010d.%010d.%s.parquet".formatted(version, part + 1, parts.size(), randomUUID());
            CheckpointEntries partEntries = parts.get(part);
            futures.add(CompletableFuture.supplyAsync(() -> {
                try {
                    checkpointWriter.writeSidecar(partEntries, fileSystem.newOutputFile(sidecarsDirectory.appendPath(sidecarName)));
                    return createSidecarEntry(fileSystem, sidecarsDirectory, sidecarName);
                }
                catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            }, executor));
        }

        try {
            CompletableFuture.allOf(futures.toArray(CompletableFuture[]::new)).join();
        }
        catch (CompletionException e) {
            futures.forEach(future -> future.cancel(true));
            Throwable cause = e.getCause();
            if (cause instanceof UncheckedIOException uncheckedIOException) {
                throw uncheckedIOException.getCause();
            }
            throwIfUnchecked(cause);
            throw new RuntimeException(cause);
        }
        List<SidecarEntry> sidecarEntries = futures.stream()
                .map(CompletableFuture::join)
                .collect(toImmutableList());
        return new Sidecars(sidecarEntries, (long) entries.addFileEntries().size() + entries.removeFileEntries().size());
    }

    /**
     * Orders the add entries by their typed partition values, nulls first, then by path, and the remove entries by path.
     * {@link #splitFileActions} keeps adds before removes, so removes fill their own sidecars, each add sidecar covers a
     * narrow range of {@code partitionValues_parsed}, and the path splits large partitions.
     */
    @VisibleForTesting
    static CheckpointEntries sortForRangeSidecars(CheckpointEntries entries, List<DeltaLakeColumnHandle> partitionColumns, TypeOperators typeOperators)
    {
        List<MethodHandle> comparators = partitionColumns.stream()
                .map(column -> typeOperators.getComparisonUnorderedFirstOperator(column.type(), simpleConvention(FAIL_ON_NULL, NEVER_NULL, NEVER_NULL)))
                .collect(toImmutableList());
        Comparator<Object[]> partitionValuesComparator = (left, right) -> {
            for (int i = 0; i < comparators.size(); i++) {
                int result = compareNullsFirst(comparators.get(i), left[i], right[i]);
                if (result != 0) {
                    return result;
                }
            }
            return 0;
        };

        record SortKey(AddFileEntry entry, Object[] partitionValues) {}

        List<AddFileEntry> sortedAddFileEntries = entries.addFileEntries().stream()
                .map(entry -> {
                    Map<String, Optional<String>> partitionValues = entry.getCanonicalPartitionValues();
                    Object[] values = new Object[partitionColumns.size()];
                    for (int i = 0; i < values.length; i++) {
                        DeltaLakeColumnHandle column = partitionColumns.get(i);
                        values[i] = deserializePartitionValue(column, partitionValues.getOrDefault(column.basePhysicalColumnName(), Optional.empty()));
                    }
                    return new SortKey(entry, values);
                })
                .sorted(Comparator.comparing(SortKey::partitionValues, partitionValuesComparator)
                        .thenComparing(key -> key.entry().getPath()))
                .map(SortKey::entry)
                .collect(toImmutableList());
        List<RemoveFileEntry> sortedRemoveFileEntries = entries.removeFileEntries().stream()
                .sorted(Comparator.comparing(RemoveFileEntry::path))
                .collect(toImmutableList());
        return new CheckpointEntries(
                entries.metadataEntry(),
                entries.protocolEntry(),
                entries.transactionEntries(),
                ImmutableSet.copyOf(sortedAddFileEntries),
                ImmutableSet.copyOf(sortedRemoveFileEntries));
    }

    private static int compareNullsFirst(MethodHandle comparator, @Nullable Object left, @Nullable Object right)
    {
        if (left == null || right == null) {
            return Boolean.compare(left != null, right != null);
        }
        try {
            return (int) (long) comparator.invoke(left, right);
        }
        catch (Throwable throwable) {
            throwIfUnchecked(throwable);
            throw new RuntimeException(throwable);
        }
    }

    @VisibleForTesting
    static List<CheckpointEntries> splitFileActions(CheckpointEntries entries, long maxActionsPerPart)
    {
        checkArgument(maxActionsPerPart > 0, "maxActionsPerPart must be positive");
        ImmutableList.Builder<CheckpointEntries> parts = ImmutableList.builder();
        Iterator<AddFileEntry> addFileEntries = entries.addFileEntries().iterator();
        Iterator<RemoveFileEntry> removeFileEntries = entries.removeFileEntries().iterator();
        while (addFileEntries.hasNext() || removeFileEntries.hasNext()) {
            ImmutableSet.Builder<AddFileEntry> partAddFileEntries = ImmutableSet.builder();
            ImmutableSet.Builder<RemoveFileEntry> partRemoveFileEntries = ImmutableSet.builder();
            long actions = 0;
            while (actions < maxActionsPerPart && addFileEntries.hasNext()) {
                partAddFileEntries.add(addFileEntries.next());
                actions++;
            }
            while (actions < maxActionsPerPart && removeFileEntries.hasNext()) {
                partRemoveFileEntries.add(removeFileEntries.next());
                actions++;
            }
            parts.add(new CheckpointEntries(
                    entries.metadataEntry(),
                    entries.protocolEntry(),
                    ImmutableSet.of(),
                    partAddFileEntries.build(),
                    partRemoveFileEntries.build()));
        }
        return parts.build();
    }

    /**
     * Writes the top-level file of a V2 checkpoint, with the non-file actions of {@code entries} and references to the sidecars holding the file actions
     */
    private static LastCheckpoint writeV2Checkpoint(
            TrinoFileSystem fileSystem,
            Location transactionLogDir,
            long version,
            CheckpointEntries entries,
            Sidecars sidecars)
            throws IOException
    {
        ByteArrayOutputStream topLevelContents = new ByteArrayOutputStream();
        writeJsonEntry(topLevelContents, checkpointMetadataEntry(new CheckpointMetadataEntry(version, Optional.empty())));
        writeJsonEntry(topLevelContents, metadataEntry(entries.metadataEntry()));
        writeJsonEntry(topLevelContents, protocolEntry(entries.protocolEntry()));
        for (TransactionEntry transactionEntry : entries.transactionEntries()) {
            writeJsonEntry(topLevelContents, transactionEntry(transactionEntry));
        }
        for (SidecarEntry sidecarEntry : sidecars.entries()) {
            writeJsonEntry(topLevelContents, sidecarEntry(sidecarEntry));
        }

        String checkpointName = "%020d.checkpoint.%s.json".formatted(version, randomUUID());
        Location checkpointLocation = transactionLogDir.appendPath(checkpointName);
        try (OutputStream outputStream = fileSystem.newOutputFile(checkpointLocation).create()) {
            outputStream.write(topLevelContents.toByteArray());
        }
        TrinoInputFile checkpointFile = fileSystem.newInputFile(checkpointLocation);

        // checkpointMetadata, metaData, protocol and sidecar actions are counted in, as they are actions stored in the checkpoint
        long size = 3L + entries.transactionEntries().size() + sidecars.fileEntryCount() + sidecars.entries().size();
        return new LastCheckpoint(
                version,
                size,
                Optional.empty(),
                Optional.of(new V2Checkpoint(checkpointName, checkpointFile.length(), checkpointFile.lastModified().toEpochMilli())));
    }

    private static void writeJsonEntry(OutputStream outputStream, DeltaLakeTransactionLogEntry entry)
            throws IOException
    {
        outputStream.write(JSON_MAPPER.writeValueAsBytes(entry));
        outputStream.write('\n');
    }
}
