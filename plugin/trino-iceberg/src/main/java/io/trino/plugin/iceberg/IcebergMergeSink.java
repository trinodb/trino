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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.VerifyException;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.airlift.json.JsonCodec;
import io.airlift.slice.Slice;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.plugin.iceberg.delete.DeletionVector;
import io.trino.plugin.iceberg.delete.PositionDeleteWriter;
import io.trino.spi.Page;
import io.trino.spi.block.Bitmap;
import io.trino.spi.block.Block;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.RowBlock;
import io.trino.spi.connector.ConnectorMergeSink;
import io.trino.spi.connector.ConnectorPageSink;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.MemoryContext;
import io.trino.spi.connector.MergePage;
import io.trino.spi.type.VarcharType;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.Metrics;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.SortOrder;
import org.apache.iceberg.io.LocationProvider;

import java.util.AbstractMap;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

import static com.google.common.base.Verify.verify;
import static io.airlift.slice.SizeOf.estimatedSizeOf;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.Slices.wrappedBuffer;
import static io.trino.plugin.base.util.Closables.closeAllSuppress;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.TinyintType.TINYINT;
import static java.util.Objects.requireNonNull;

public class IcebergMergeSink
        implements ConnectorMergeSink
{
    // Map entry with its FileDeletion value, excluding the key and the deletion vector
    private static final int FILE_DELETION_ENTRY_SIZE = instanceSize(AbstractMap.SimpleEntry.class) + instanceSize(FileDeletion.class);

    private final int formatVersion;
    private final LocationProvider locationProvider;
    private final IcebergFileNameProvider fileNameProvider;
    private final IcebergFileWriterFactory fileWriterFactory;
    private final TrinoFileSystem fileSystem;
    private final JsonCodec<CommitTaskData> jsonCodec;
    private final ConnectorSession session;
    private final IcebergFileFormat fileFormat;
    private final Map<String, String> storageProperties;
    private final Map<Integer, PartitionSpec> partitionsSpecs;
    private final ConnectorPageSink insertPageSink;
    private final int columnCount;
    private final MemoryContext memoryContext;
    private final Map<Slice, FileDeletion> fileDeletions = new HashMap<>();
    private long fileDeletionsRetainedBytes;
    private volatile long writtenBytes;

    public IcebergMergeSink(
            int formatVersion,
            LocationProvider locationProvider,
            IcebergFileNameProvider fileNameProvider,
            IcebergFileWriterFactory fileWriterFactory,
            TrinoFileSystem fileSystem,
            JsonCodec<CommitTaskData> jsonCodec,
            ConnectorSession session,
            IcebergFileFormat fileFormat,
            Map<String, String> storageProperties,
            Map<Integer, PartitionSpec> partitionsSpecs,
            ConnectorPageSink insertPageSink,
            int columnCount,
            MemoryContext memoryContext)
    {
        this.formatVersion = formatVersion;
        this.locationProvider = requireNonNull(locationProvider, "locationProvider is null");
        this.fileNameProvider = requireNonNull(fileNameProvider, "fileNameProvider is null");
        this.fileWriterFactory = requireNonNull(fileWriterFactory, "fileWriterFactory is null");
        this.fileSystem = requireNonNull(fileSystem, "fileSystem is null");
        this.jsonCodec = requireNonNull(jsonCodec, "jsonCodec is null");
        this.session = requireNonNull(session, "session is null");
        this.fileFormat = requireNonNull(fileFormat, "fileFormat is null");
        this.storageProperties = ImmutableMap.copyOf(requireNonNull(storageProperties, "storageProperties is null"));
        this.partitionsSpecs = ImmutableMap.copyOf(requireNonNull(partitionsSpecs, "partitionsSpecs is null"));
        this.insertPageSink = requireNonNull(insertPageSink, "insertPageSink is null");
        this.columnCount = columnCount;
        this.memoryContext = requireNonNull(memoryContext, "memoryContext is null");
    }

    @Override
    public void storeMergedRows(Page page)
    {
        MergePage mergePage = MergePage.createDeleteAndInsertPages(page, columnCount);

        mergePage.getDeletionsPage().ifPresent(this::processRemovals);
        mergePage.getInsertionsPage().ifPresent(insertionsPage -> {
            if (formatVersion >= 3) {
                insertPageSink.appendPage(createInsertionsPageWithRowId(insertionsPage, page));
            }
            else {
                insertPageSink.appendPage(insertionsPage);
            }
        });

        writtenBytes = insertPageSink.getCompletedBytes();
        memoryContext.setBytes(insertPageSink.getMemoryUsage() + fileDeletionsRetainedBytes);
    }

    private void processRemovals(Page removals)
    {
        List<Block> fields = RowBlock.getRowFieldsFromBlock(removals.getBlock(removals.getChannelCount() - 1));
        Block filePathBlock = fields.get(0);
        Block rowPositionBlock = fields.get(1);
        Block partitionSpecIdBlock = fields.get(2);
        Block partitionDataBlock = fields.get(3);
        // Rows for the same file arrive in runs, so the map is consulted only when the file path changes
        Slice currentFilePath = null;
        FileDeletion currentDeletion = null;
        for (int position = 0; position < filePathBlock.getPositionCount(); position++) {
            Slice filePath = VarcharType.VARCHAR.getSlice(filePathBlock, position);
            if (currentFilePath == null || !currentFilePath.equals(filePath)) {
                if (currentDeletion != null) {
                    fileDeletionsRetainedBytes += currentDeletion.updateRetainedSize();
                }
                currentDeletion = fileDeletions.get(filePath);
                if (currentDeletion == null) {
                    int partitionSpecId = INTEGER.getInt(partitionSpecIdBlock, position);
                    String partitionData = VarcharType.VARCHAR.getSlice(partitionDataBlock, position).toStringUtf8();
                    currentDeletion = new FileDeletion(
                            partitionSpecId,
                            partitionData,
                            BIGINT.getLong(fields.get(5), position),
                            BIGINT.getLong(fields.get(6), position),
                            IcebergFileFormat.valueOf(VarcharType.VARCHAR.getSlice(fields.get(7), position).toStringUtf8()));
                    // Copy the path so the map key does not pin the whole file path block
                    Slice filePathCopy = filePath.copy();
                    fileDeletions.put(filePathCopy, currentDeletion);
                    fileDeletionsRetainedBytes += filePathCopy.getRetainedSize() + FILE_DELETION_ENTRY_SIZE + estimatedSizeOf(partitionData);
                }
                currentFilePath = filePath;
            }

            currentDeletion.rowsToDelete().add(BIGINT.getLong(rowPositionBlock, position));
        }
        if (currentDeletion != null) {
            fileDeletionsRetainedBytes += currentDeletion.updateRetainedSize();
        }
    }

    @VisibleForTesting
    Set<Slice> deletedFilePaths()
    {
        return fileDeletions.keySet();
    }

    @Override
    public long getCompletedBytes()
    {
        return writtenBytes;
    }

    @Override
    public CompletableFuture<Collection<Slice>> finish()
    {
        CompletableFuture<Collection<Slice>> insertFragments = insertPageSink.finish();
        DeleteFragments deleteFragments = writeDeletes();
        return insertFragments.thenApply(insertTasks -> {
            writtenBytes = insertPageSink.getCompletedBytes() + deleteFragments.writtenBytes();
            return ImmutableList.<Slice>builderWithExpectedSize(insertTasks.size() + deleteFragments.fragments().size())
                    .addAll(insertTasks)
                    .addAll(deleteFragments.fragments())
                    .build();
        });
    }

    private DeleteFragments writeDeletes()
    {
        ImmutableList.Builder<Slice> fragments = ImmutableList.builder();
        long deleteBytes = 0;
        if (formatVersion < 2) {
            // position deletes are only supported in Iceberg format v2 and above
            verify(fileDeletions.isEmpty(), "Position deletes are not supported in Iceberg format version %s", formatVersion);
        }
        else if (formatVersion == 2) {
            for (Map.Entry<Slice, FileDeletion> entry : fileDeletions.entrySet()) {
                Slice dataFilePath = entry.getKey();
                FileDeletion deletion = entry.getValue();
                Optional<DeletionVector> deletionVector = deletion.rowsToDelete().build();
                if (deletionVector.isPresent()) {
                    PositionDeleteWriter writer = createPositionDeleteWriter(
                            deletion.referencedDataFile(dataFilePath.toStringUtf8()),
                            partitionsSpecs.get(deletion.partitionSpecId()),
                            deletion.partitionDataJson());
                    CommitTaskData task = writePositionDeletes(writer, deletionVector.get());
                    deleteBytes += task.fileSizeInBytes();
                    fragments.add(wrappedBuffer(jsonCodec.toJsonBytes(task)));
                }
            }
        }
        else if (formatVersion == 3) {
            for (Map.Entry<Slice, FileDeletion> entry : fileDeletions.entrySet()) {
                Slice dataFilePath = entry.getKey();
                FileDeletion deletion = entry.getValue();
                Optional<DeletionVector> deletionVector = deletion.rowsToDelete().build();
                if (deletionVector.isPresent()) {
                    PartitionSpec partitionSpec = partitionsSpecs.get(deletion.partitionSpecId());
                    Optional<PartitionData> partitionData = partitionSpec.isPartitioned()
                            ? Optional.of(PartitionData.fromJson(deletion.partitionDataJson(), partitionSpec))
                            : Optional.empty();
                    CommitTaskData task = new CommitTaskData(
                            "", // path of the v2 delete file
                            fileFormat,
                            0, // size of the v2 delete file
                            new MetricsWrapper(new Metrics(deletionVector.get().cardinality())),
                            partitionSpec.specId(),
                            partitionData.map(PartitionData::toJson),
                            FileContent.POSITION_DELETES,
                            Optional.of(deletion.referencedDataFile(dataFilePath.toStringUtf8())),
                            Optional.empty(), // unused for v3
                            SortOrder.unsorted().orderId(),
                            Optional.of(deletionVector.get().serialize().getBytes()));
                    fragments.add(wrappedBuffer(jsonCodec.toJsonBytes(task)));
                }
            }
        }
        else {
            throw new VerifyException("Unsupported Iceberg format version: " + formatVersion);
        }
        return new DeleteFragments(fragments.build(), deleteBytes);
    }

    @Override
    public void abort()
    {
        insertPageSink.abort();
    }

    private PositionDeleteWriter createPositionDeleteWriter(ReferencedDataFile referencedDataFile, PartitionSpec partitionSpec, String partitionDataJson)
    {
        Optional<PartitionData> partitionData = partitionSpec.isPartitioned()
                ? Optional.of(PartitionData.fromJson(partitionDataJson, partitionSpec))
                : Optional.empty();
        return new PositionDeleteWriter(
                referencedDataFile,
                partitionSpec,
                partitionData,
                locationProvider,
                fileNameProvider,
                fileWriterFactory,
                fileSystem,
                session,
                fileFormat,
                storageProperties);
    }

    private CommitTaskData writePositionDeletes(PositionDeleteWriter writer, DeletionVector rowsToDelete)
    {
        try {
            return writer.write(rowsToDelete);
        }
        catch (Throwable t) {
            closeAllSuppress(t, writer::abort);
            throw t;
        }
    }

    private Page createInsertionsPageWithRowId(Page insertionsPage, Page inputPage)
    {
        Block[] blocks = new Block[columnCount + 1];
        for (int channel = 0; channel < columnCount; channel++) {
            blocks[channel] = insertionsPage.getBlock(channel);
        }
        blocks[columnCount] = createRowIdBlock(inputPage, columnCount, insertionsPage.getPositionCount());
        return new Page(insertionsPage.getPositionCount(), blocks);
    }

    private static Block createRowIdBlock(Page inputPage, int dataColumnCount, int additionCount)
    {
        // For V3, preserve source_row_id on UPDATE_INSERT rows when it is available.
        // Rows updated from pre-lineage files in upgraded v2->v3 tables legitimately have
        // a null source_row_id, in which case Iceberg assigns a fresh row ID to the new row.
        Block operationBlock = inputPage.getBlock(dataColumnCount);
        Block mergeRowIdBlock = inputPage.getBlock(dataColumnCount + 2);
        List<Block> mergeRowIdFields = RowBlock.getRowFieldsFromBlock(mergeRowIdBlock);
        Block sourceRowIdBlock = mergeRowIdFields.get(4);

        long[] rowIdValues = new long[additionCount];
        long[] rowIdValidity = new long[Bitmap.wordsForBits(additionCount)];
        boolean foundNull = false;

        int additionIndex = 0;
        for (int position = 0; position < inputPage.getPositionCount(); position++) {
            byte operation = TINYINT.getByte(operationBlock, position);
            switch (operation) {
                case INSERT_OPERATION_NUMBER -> {
                    verify(additionIndex < additionCount, "INSERT row must be selected as an addition");
                    foundNull = true;
                    additionIndex++;
                }
                case UPDATE_INSERT_OPERATION_NUMBER -> {
                    verify(additionIndex < additionCount, "UPDATE_INSERT row must be selected as an addition");
                    if (sourceRowIdBlock.isNull(position)) {
                        foundNull = true;
                    }
                    else {
                        rowIdValues[additionIndex] = BIGINT.getLong(sourceRowIdBlock, position);
                        Bitmap.set(rowIdValidity, 0, additionIndex);
                    }
                    additionIndex++;
                }
                case DELETE_OPERATION_NUMBER, UPDATE_DELETE_OPERATION_NUMBER -> {
                    // This helper produces source row IDs only for additions (INSERT/UPDATE_INSERT).
                    // DELETE and UPDATE_DELETE rows are consumed by the deletion path, not this additions block.
                }
                case UPDATE_OPERATION_NUMBER -> throw new IllegalArgumentException("UPDATE must be represented as UPDATE_DELETE followed by UPDATE_INSERT in Iceberg");
                default -> throw new IllegalArgumentException("Invalid merge operation: " + operation);
            }
        }
        verify(additionIndex == additionCount, "Additions produced did not match planned additions");

        return new LongArrayBlock(additionCount, foundNull ? Optional.of(rowIdValidity) : Optional.empty(), rowIdValues);
    }

    private record DeleteFragments(List<Slice> fragments, long writtenBytes) {}

    private static class FileDeletion
    {
        private final int partitionSpecId;
        private final String partitionDataJson;
        private final long fileRecordCount;
        private final long fileSizeInBytes;
        private final IcebergFileFormat fileFormat;
        private final DeletionVector.Builder rowsToDelete = DeletionVector.builder();
        private long rowsToDeleteRetainedBytes;

        public FileDeletion(int partitionSpecId, String partitionDataJson, long fileRecordCount, long fileSizeInBytes, IcebergFileFormat fileFormat)
        {
            this.partitionSpecId = partitionSpecId;
            this.partitionDataJson = requireNonNull(partitionDataJson, "partitionDataJson is null");
            this.fileRecordCount = fileRecordCount;
            this.fileSizeInBytes = fileSizeInBytes;
            this.fileFormat = requireNonNull(fileFormat, "fileFormat is null");
        }

        // Returns the change in retained bytes of the deletion vector since the previous call
        public long updateRetainedSize()
        {
            long previousRetainedBytes = rowsToDeleteRetainedBytes;
            rowsToDeleteRetainedBytes = rowsToDelete.retainedSizeInBytes();
            return rowsToDeleteRetainedBytes - previousRetainedBytes;
        }

        public int partitionSpecId()
        {
            return partitionSpecId;
        }

        public String partitionDataJson()
        {
            return partitionDataJson;
        }

        public ReferencedDataFile referencedDataFile(String path)
        {
            return new ReferencedDataFile(path, fileRecordCount, fileSizeInBytes, fileFormat);
        }

        public DeletionVector.Builder rowsToDelete()
        {
            return rowsToDelete;
        }
    }
}
