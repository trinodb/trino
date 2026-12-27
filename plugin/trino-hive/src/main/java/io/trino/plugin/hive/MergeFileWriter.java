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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.common.io.Closer;
import io.trino.filesystem.Location;
import io.trino.metastore.HiveType;
import io.trino.plugin.hive.HiveWriterFactory.RowIdSortingFileWriterMaker;
import io.trino.plugin.hive.SortingFileWriter.DerivedSortColumn;
import io.trino.plugin.hive.acid.AcidTransaction;
import io.trino.plugin.hive.orc.OrcFileWriterFactory;
import io.trino.plugin.hive.util.AcidBucketCodec;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.IntArrayBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.RowBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.MergePage;
import io.trino.spi.type.TypeManager;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.orc.OrcWriter.OrcOperation.DELETE;
import static io.trino.orc.OrcWriter.OrcOperation.INSERT;
import static io.trino.plugin.hive.HivePageSourceProvider.BUCKET_CHANNEL;
import static io.trino.plugin.hive.HivePageSourceProvider.ORIGINAL_TRANSACTION_CHANNEL;
import static io.trino.plugin.hive.HivePageSourceProvider.ROW_ID_CHANNEL;
import static io.trino.plugin.hive.HiveStorageFormat.ORC;
import static io.trino.plugin.hive.acid.AcidSchema.ACID_COLUMN_NAMES;
import static io.trino.plugin.hive.acid.AcidSchema.createAcidSchema;
import static io.trino.plugin.hive.orc.OrcFileWriter.computeBucketValue;
import static io.trino.plugin.hive.util.AcidTables.bucketFileName;
import static io.trino.plugin.hive.util.AcidTables.deleteDeltaSubdir;
import static io.trino.plugin.hive.util.AcidTables.deltaSubdir;
import static io.trino.plugin.hive.util.HiveTypeUtil.getTypeDescriptor;
import static io.trino.spi.block.RowBlock.getRowFieldsFromBlock;
import static io.trino.spi.connector.MergePage.createDeleteAndInsertPages;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.TypeUtils.writeNativeValue;
import static java.util.Objects.requireNonNull;

public final class MergeFileWriter
        implements FileWriter
{
    // The bucketPath looks like this: /root/dir/delta_nnnnnnn_mmmmmmm_ssss/bucket_bbbbb(_aaaa)?
    private static final Pattern BUCKET_PATH_MATCHER = Pattern.compile("(?s)(?<rootDir>.*)/(?<dirStart>delta_\\d+_\\d+)_(?<statementId>\\d+)/(?<filenameBase>bucket_(?<bucketNumber>\\d+))(?<attemptId>_\\d+)?$");

    // After compaction, the bucketPath looks like this: /root/dir/base_nnnnnnn(_vmmmmmmm)?/bucket_bbbbb(_aaaa)?
    private static final Pattern BASE_PATH_MATCHER = Pattern.compile("(?s)(?<rootDir>.*)/(?<dirStart>base_-?\\d+(_v\\d+)?)/(?<filenameBase>bucket_(?<bucketNumber>\\d+))(?<attemptId>_\\d+)?$");

    private static final Block DELETE_OPERATION_BLOCK = writeNativeValue(INTEGER, (long) DELETE.getOperationNumber());
    private static final Block INSERT_OPERATION_BLOCK = writeNativeValue(INTEGER, (long) INSERT.getOperationNumber());

    // Sorts the rows of each writer together, so the delete files of an unbucketed table can be written one at a time
    private static final DerivedSortColumn WRITER_ID_SORT_COLUMN = new DerivedSortColumn(INTEGER, page -> {
        int[] writerIds = decodeWriterIds(page.getBlock(BUCKET_CHANNEL));
        return new IntArrayBlock(writerIds.length, Optional.empty(), writerIds);
    });

    private final AcidTransaction transaction;
    private final OptionalInt bucketNumber;
    private final Block bucketValueBlock;
    private final ConnectorSession session;
    private final Block hiveRowTypeNullsBlock;
    private final Location deltaDirectory;
    private final Location deleteDeltaDirectory;
    private final List<HiveColumnHandle> inputColumns;
    private final RowIdSortingFileWriterMaker sortingFileWriterMaker;
    private final OrcFileWriterFactory orcFileWriterFactory;
    private final HiveCompressionCodec compressionCodec;
    private final Map<String, String> hiveAcidSchema;
    private Optional<FileWriter> deleteFileWriter = Optional.empty();
    private Optional<FileWriter> insertFileWriter = Optional.empty();

    private int deleteRowCount;
    private int insertRowCount;

    public MergeFileWriter(
            AcidTransaction transaction,
            int statementId,
            OptionalInt bucketNumber,
            RowIdSortingFileWriterMaker sortingFileWriterMaker,
            String bucketPath,
            OrcFileWriterFactory orcFileWriterFactory,
            HiveCompressionCodec compressionCodec,
            List<HiveColumnHandle> inputColumns,
            ConnectorSession session,
            TypeManager typeManager,
            HiveType hiveRowType)
    {
        this.transaction = requireNonNull(transaction, "transaction is null");
        this.bucketNumber = requireNonNull(bucketNumber, "bucketNumber is null");
        this.sortingFileWriterMaker = requireNonNull(sortingFileWriterMaker, "sortingFileWriterMaker is null");
        this.bucketValueBlock = writeNativeValue(INTEGER, (long) computeBucketValue(bucketNumber.orElse(0), statementId));
        this.orcFileWriterFactory = requireNonNull(orcFileWriterFactory, "orcFileWriterFactory is null");
        this.compressionCodec = requireNonNull(compressionCodec, "compressionCodec is null");
        this.session = requireNonNull(session, "session is null");
        checkArgument(transaction.isTransactional(), "Not in a transaction: %s", transaction);
        this.hiveAcidSchema = createAcidSchema(hiveRowType);
        this.hiveRowTypeNullsBlock = writeNativeValue(typeManager.getType(getTypeDescriptor(hiveRowType)), null);
        Matcher matcher = BASE_PATH_MATCHER.matcher(bucketPath);
        if (!matcher.matches()) {
            matcher = BUCKET_PATH_MATCHER.matcher(bucketPath);
            checkArgument(matcher.matches(), "bucketPath doesn't have the required format: %s", bucketPath);
        }
        long writeId = transaction.getWriteId();
        this.deltaDirectory = Location.of(matcher.group("rootDir")).appendPath(deltaSubdir(writeId, statementId));
        this.deleteDeltaDirectory = Location.of(matcher.group("rootDir")).appendPath(deleteDeltaSubdir(writeId, statementId));
        this.inputColumns = requireNonNull(inputColumns, "inputColumns is null");
    }

    @Override
    public void appendRows(Page page)
    {
        if (page.getPositionCount() == 0) {
            return;
        }

        MergePage mergePage = createDeleteAndInsertPages(page, inputColumns.size());
        mergePage.getDeletionsPage().ifPresent(deletePage -> {
            Block acidBlock = deletePage.getBlock(deletePage.getChannelCount() - 1);
            getOrCreateDeleteFileWriter().appendRows(buildRowIdPage(acidBlock));
            deleteRowCount += deletePage.getPositionCount();
        });
        mergePage.getInsertionsPage().ifPresent(insertPage -> {
            Page orcInsertPage = buildInsertPage(insertPage, transaction.getWriteId(), inputColumns, bucketValueBlock, insertRowCount);
            getOrCreateInsertFileWriter().appendRows(orcInsertPage);
            insertRowCount += insertPage.getPositionCount();
        });
    }

    @VisibleForTesting
    public static Page buildInsertPage(Page insertPage, long writeId, List<HiveColumnHandle> columns, Block bucketValueBlock, int insertRowCount)
    {
        int positionCount = insertPage.getPositionCount();
        List<Block> dataColumns = columns.stream()
                .filter(column -> !column.isPartitionKey() && !column.isHidden())
                .map(column -> insertPage.getBlock(column.getBaseHiveColumnIndex()))
                .collect(toImmutableList());
        Block mergedColumnsBlock = RowBlock.fromFieldBlocks(positionCount, dataColumns.toArray(new Block[] {}));
        Block currentTransactionBlock = RunLengthEncodedBlock.create(BIGINT, writeId, positionCount);
        Block[] blockArray = {
                RunLengthEncodedBlock.create(INSERT_OPERATION_BLOCK, positionCount),
                currentTransactionBlock,
                RunLengthEncodedBlock.create(bucketValueBlock, positionCount),
                createRowIdBlock(positionCount, insertRowCount),
                currentTransactionBlock,
                mergedColumnsBlock,
        };

        return new Page(blockArray);
    }

    @Override
    public long getWrittenBytes()
    {
        return deleteFileWriter.map(FileWriter::getWrittenBytes).orElse(0L) +
                insertFileWriter.map(FileWriter::getWrittenBytes).orElse(0L);
    }

    @Override
    public long getMemoryUsage()
    {
        return deleteFileWriter.map(FileWriter::getMemoryUsage).orElse(0L) +
                insertFileWriter.map(FileWriter::getMemoryUsage).orElse(0L);
    }

    @Override
    public RollbackAction commit()
    {
        Optional<RollbackAction> deleteRollbackAction = deleteFileWriter.map(FileWriter::commit);
        Optional<RollbackAction> insertRollbackAction = insertFileWriter.map(FileWriter::commit);
        return () -> {
            try (Closer closer = Closer.create()) {
                insertRollbackAction.ifPresent(rollbackAction -> closer.register(rollbackAction::run));
                deleteRollbackAction.ifPresent(rollbackAction -> closer.register(rollbackAction::run));
            }
        };
    }

    @Override
    public void rollback()
    {
        // Make sure both writers get rolled back
        try (Closer closer = Closer.create()) {
            closer.register(() -> insertFileWriter.ifPresent(FileWriter::rollback));
            closer.register(() -> deleteFileWriter.ifPresent(FileWriter::rollback));
        }
        catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    @Override
    public long getValidationCpuNanos()
    {
        return deleteFileWriter.map(FileWriter::getValidationCpuNanos).orElse(0L) +
                insertFileWriter.map(FileWriter::getValidationCpuNanos).orElse(0L);
    }

    public PartitionUpdateAndMergeResults getPartitionUpdateAndMergeResults(PartitionUpdate partitionUpdate)
    {
        return new PartitionUpdateAndMergeResults(
                partitionUpdate.withRowCount(insertRowCount - deleteRowCount),
                insertRowCount,
                insertFileWriter.isPresent() ? Optional.of(deltaDirectory.toString()) : Optional.empty(),
                deleteRowCount,
                deleteFileWriter.isPresent() ? Optional.of(deleteDeltaDirectory.toString()) : Optional.empty());
    }

    private static Page buildRowIdPage(Block rowIds)
    {
        int positionCount = rowIds.getPositionCount();
        if (rowIds.mayHaveNull()) {
            for (int position = 0; position < positionCount; position++) {
                checkArgument(!rowIds.isNull(position), "The rowIdsRowBlock may not have null rows");
            }
        }
        List<Block> fields = getRowFieldsFromBlock(rowIds);
        return new Page(
                fields.get(ORIGINAL_TRANSACTION_CHANNEL),
                fields.get(BUCKET_CHANNEL),
                fields.get(ROW_ID_CHANNEL));
    }

    private FileWriter getOrCreateInsertFileWriter()
    {
        if (insertFileWriter.isEmpty()) {
            int bucket = bucketNumber.orElse(0);
            insertFileWriter = Optional.of(createOrcFileWriter(bucketFileName(deltaDirectory, bucket), bucket, WriterKind.INSERT));
        }
        return insertFileWriter.orElseThrow();
    }

    private FileWriter getOrCreateDeleteFileWriter()
    {
        if (deleteFileWriter.isEmpty()) {
            // In an unbucketed table, this path only names the temporary sort files; the delete files are named by writer
            Location deletePath = bucketFileName(deleteDeltaDirectory, bucketNumber.orElse(0));
            List<DerivedSortColumn> derivedSortColumns = bucketNumber.isPresent() ? ImmutableList.of() : ImmutableList.of(WRITER_ID_SORT_COLUMN);
            deleteFileWriter = Optional.of(sortingFileWriterMaker.makeFileWriter(new DeleteFileWriter(), deletePath, derivedSortColumns));
        }
        return deleteFileWriter.orElseThrow();
    }

    private FileWriter createOrcFileWriter(Location path, int bucket, WriterKind writerKind)
    {
        return orcFileWriterFactory.createFileWriter(
                        path,
                        ACID_COLUMN_NAMES,
                        ORC.toStorageFormat(),
                        compressionCodec,
                        hiveAcidSchema,
                        session,
                        OptionalInt.of(bucket),
                        transaction,
                        true,
                        writerKind)
                .orElseThrow(() -> new IllegalArgumentException("writer is not present"));
    }

    private static int[] decodeWriterIds(Block bucketBlock)
    {
        int[] writerIds = new int[bucketBlock.getPositionCount()];
        for (int position = 0; position < writerIds.length; position++) {
            int bucketValue = INTEGER.getInt(bucketBlock, position);
            writerIds[position] = AcidBucketCodec.forBucket(bucketValue).decodeWriterId(bucketValue);
        }
        return writerIds;
    }

    private static Block createRowIdBlock(int positionCount, int rowCounter)
    {
        long[] rowIds = new long[positionCount];
        for (int index = 0; index < positionCount; index++) {
            rowIds[index] = rowCounter;
            rowCounter++;
        }
        return new LongArrayBlock(positionCount, Optional.empty(), rowIds);
    }

    /**
     * Writes the sorted row ids of the deleted rows. Readers apply only the delete file named like the data file. In a
     * bucketed table that is the file of this writer's bucket. In an unbucketed table, every Hive writer has its own
     * data file, and a merge writer may receive deletes of rows written by any of them, so the rows of each writer go
     * to the file named for that writer. The rows arrive sorted by writer ID, so the files are written one at a time.
     * The other ACID columns have the same value in every row, so they are added here instead of being sorted with the
     * row ids.
     */
    private final class DeleteFileWriter
            implements FileWriter
    {
        private final List<RollbackAction> committedFileRollbackActions = new ArrayList<>();
        private long committedFilesWrittenBytes;
        private long committedFilesValidationCpuNanos;
        private Optional<FileWriter> orcFileWriter = Optional.empty();
        // The writer ID of the file being written, or of the last file written. In a bucketed table, this is the bucket
        // number, which names the file.
        private int fileWriterId = -1;

        @Override
        public long getWrittenBytes()
        {
            return committedFilesWrittenBytes + orcFileWriter.map(FileWriter::getWrittenBytes).orElse(0L);
        }

        @Override
        public long getMemoryUsage()
        {
            return orcFileWriter.map(FileWriter::getMemoryUsage).orElse(0L);
        }

        @Override
        public void appendRows(Page rowIdPage)
        {
            if (bucketNumber.isPresent()) {
                appendRows(bucketNumber.orElseThrow(), rowIdPage);
                return;
            }
            int[] writerIds = decodeWriterIds(rowIdPage.getBlock(BUCKET_CHANNEL));
            int start = 0;
            for (int position = 1; position <= writerIds.length; position++) {
                if (position == writerIds.length || writerIds[position] != writerIds[start]) {
                    appendRows(writerIds[start], rowIdPage.getRegion(start, position - start));
                    start = position;
                }
            }
        }

        private void appendRows(int writerId, Page rowIdPage)
        {
            if (writerId != fileWriterId) {
                // A committed file cannot be reopened, so the rows of each writer must arrive together
                checkState(writerId > fileWriterId, "Deleted rows are not sorted by writer ID: %s after %s", writerId, fileWriterId);
                commitFile();
                orcFileWriter = Optional.of(createOrcFileWriter(bucketFileName(deleteDeltaDirectory, writerId), writerId, WriterKind.DELETE));
                fileWriterId = writerId;
            }
            int positionCount = rowIdPage.getPositionCount();
            orcFileWriter.orElseThrow().appendRows(new Page(
                    RunLengthEncodedBlock.create(DELETE_OPERATION_BLOCK, positionCount),
                    rowIdPage.getBlock(ORIGINAL_TRANSACTION_CHANNEL),
                    rowIdPage.getBlock(BUCKET_CHANNEL),
                    rowIdPage.getBlock(ROW_ID_CHANNEL),
                    RunLengthEncodedBlock.create(BIGINT, transaction.getWriteId(), positionCount),
                    RunLengthEncodedBlock.create(hiveRowTypeNullsBlock, positionCount)));
        }

        private void commitFile()
        {
            if (orcFileWriter.isEmpty()) {
                return;
            }
            FileWriter writer = orcFileWriter.orElseThrow();
            committedFileRollbackActions.add(writer.commit());
            committedFilesWrittenBytes += writer.getWrittenBytes();
            committedFilesValidationCpuNanos += writer.getValidationCpuNanos();
            orcFileWriter = Optional.empty();
        }

        @Override
        public RollbackAction commit()
        {
            commitFile();
            List<RollbackAction> rollbackActions = ImmutableList.copyOf(committedFileRollbackActions);
            return () -> {
                try (Closer closer = Closer.create()) {
                    rollbackActions.forEach(rollbackAction -> closer.register(rollbackAction::run));
                }
            };
        }

        @Override
        public void rollback()
        {
            // Make sure the file being written and the files already committed all get rolled back
            try (Closer closer = Closer.create()) {
                orcFileWriter.ifPresent(writer -> closer.register(writer::rollback));
                committedFileRollbackActions.forEach(rollbackAction -> closer.register(rollbackAction::run));
            }
            catch (IOException e) {
                throw new RuntimeException(e);
            }
        }

        @Override
        public long getValidationCpuNanos()
        {
            return committedFilesValidationCpuNanos + orcFileWriter.map(FileWriter::getValidationCpuNanos).orElse(0L);
        }
    }
}
