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
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Iterables;
import com.google.common.primitives.Primitives;
import io.trino.filesystem.TrinoOutputFile;
import io.trino.filesystem.TrinoOutputStream;
import io.trino.parquet.writer.ParquetSchemaConverter;
import io.trino.parquet.writer.ParquetWriter;
import io.trino.parquet.writer.ParquetWriterOptions;
import io.trino.plugin.deltalake.DeltaLakeColumnHandle;
import io.trino.plugin.deltalake.DeltaLakeColumnMetadata;
import io.trino.plugin.deltalake.transactionlog.AddFileEntry;
import io.trino.plugin.deltalake.transactionlog.DeletionVectorEntry;
import io.trino.plugin.deltalake.transactionlog.MetadataEntry;
import io.trino.plugin.deltalake.transactionlog.ProtocolEntry;
import io.trino.plugin.deltalake.transactionlog.RemoveFileEntry;
import io.trino.plugin.deltalake.transactionlog.TableSnapshot.MetadataAndProtocolEntry;
import io.trino.plugin.deltalake.transactionlog.TransactionEntry;
import io.trino.plugin.deltalake.transactionlog.statistics.DeltaLakeFileStatistics;
import io.trino.plugin.deltalake.transactionlog.statistics.DeltaLakeJsonFileStatistics;
import io.trino.plugin.deltalake.transactionlog.statistics.DeltaLakeParquetFileStatistics;
import io.trino.spi.PageBuilder;
import io.trino.spi.block.ArrayBlockBuilder;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.MapBlockBuilder;
import io.trino.spi.block.RowBlockBuilder;
import io.trino.spi.block.SqlRow;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.RowType.Field;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeManager;
import jakarta.annotation.Nullable;
import org.apache.parquet.format.CompressionCodec;
import org.joda.time.DateTimeZone;
import tools.jackson.core.JacksonException;

import java.io.Closeable;
import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Predicates.alwaysTrue;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.MoreCollectors.onlyElement;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeParquetStatisticsUtils.convertParquetToJsonStatistics;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeParquetStatisticsUtils.jsonValueToTrinoValue;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeParquetStatisticsUtils.jsonValueToTrinoValueUpperBound;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeSchemaSupport.extractPartitionColumns;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeSchemaSupport.extractSchema;
import static io.trino.plugin.deltalake.transactionlog.DeltaLakeSchemaSupport.serializeStatsAsJson;
import static io.trino.plugin.deltalake.transactionlog.MetadataEntry.DELTA_CHECKPOINT_WRITE_STATS_AS_JSON_PROPERTY;
import static io.trino.plugin.deltalake.transactionlog.MetadataEntry.DELTA_CHECKPOINT_WRITE_STATS_AS_STRUCT_PROPERTY;
import static io.trino.plugin.deltalake.transactionlog.TransactionLogParser.deserializePartitionValue;
import static io.trino.spi.block.RowValueBuilder.buildRowValue;
import static io.trino.spi.type.TimestampType.TIMESTAMP_MICROS;
import static io.trino.spi.type.TypeUtils.writeNativeValue;
import static java.util.Locale.ENGLISH;
import static java.util.Objects.requireNonNull;
import static java.util.stream.Collectors.toMap;

public class CheckpointWriter
{
    private static final int METADATA_BLOCK_CHANNEL = 0;
    private static final int PROTOCOL_BLOCK_CHANNEL = 1;
    private static final int TXN_BLOCK_CHANNEL = 2;
    private static final int ADD_BLOCK_CHANNEL = 3;
    private static final int REMOVE_BLOCK_CHANNEL = 4;
    // must match channel list above
    private static final int CHANNELS_COUNT = 5;

    // A V2 checkpoint sidecar file only holds add and remove file actions https://github.com/delta-io/delta/blob/master/PROTOCOL.md#sidecar-files
    private static final int SIDECAR_ADD_BLOCK_CHANNEL = 0;
    private static final int SIDECAR_REMOVE_BLOCK_CHANNEL = 1;
    private static final int SIDECAR_CHANNELS_COUNT = 2;

    private final TypeManager typeManager;
    private final CheckpointSchemaManager checkpointSchemaManager;
    private final String trinoVersion;
    private final ParquetWriterOptions parquetWriterOptions;

    @VisibleForTesting
    public CheckpointWriter(TypeManager typeManager, CheckpointSchemaManager checkpointSchemaManager, String trinoVersion)
    {
        this(typeManager, checkpointSchemaManager, trinoVersion, ParquetWriterOptions.builder().build());
    }

    public CheckpointWriter(TypeManager typeManager, CheckpointSchemaManager checkpointSchemaManager, String trinoVersion, ParquetWriterOptions parquetWriterOptions)
    {
        this.typeManager = requireNonNull(typeManager, "typeManager is null");
        this.checkpointSchemaManager = requireNonNull(checkpointSchemaManager, "checkpointSchemaManager is null");
        this.trinoVersion = requireNonNull(trinoVersion, "trinoVersion is null");
        this.parquetWriterOptions = requireNonNull(parquetWriterOptions, "parquetWriterOptions is null");
    }

    @VisibleForTesting
    public void write(CheckpointEntries entries, TrinoOutputFile outputFile)
            throws IOException
    {
        try (CheckpointFileWriter writer = createWriter(entries.metadataEntry(), entries.protocolEntry(), Optional.empty(), outputFile)) {
            for (TransactionEntry transactionEntry : entries.transactionEntries()) {
                writer.writeTransaction(transactionEntry);
            }
            for (AddFileEntry addFileEntry : entries.addFileEntries()) {
                writer.writeAddFile(addFileEntry);
            }
            for (RemoveFileEntry removeFileEntry : entries.removeFileEntries()) {
                writer.writeRemoveFile(removeFileEntry);
            }
            writer.finish();
        }
    }

    /**
     * Writes the add and remove file actions of {@code entries} to a V2 checkpoint sidecar file.
     * The non-file actions belong to the top-level V2 checkpoint file, see https://github.com/delta-io/delta/blob/master/PROTOCOL.md#v2-spec
     *
     * @param lastCheckpoint the metadata and protocol the add entries carried over from the last checkpoint were read with
     */
    public void writeSidecar(CheckpointEntries entries, Optional<MetadataAndProtocolEntry> lastCheckpoint, TrinoOutputFile outputFile)
            throws IOException
    {
        try (CheckpointFileWriter writer = createSidecarWriter(entries.metadataEntry(), entries.protocolEntry(), lastCheckpoint, outputFile)) {
            for (AddFileEntry addFileEntry : entries.addFileEntries()) {
                writer.writeAddFile(addFileEntry);
            }
            for (RemoveFileEntry removeFileEntry : entries.removeFileEntries()) {
                writer.writeRemoveFile(removeFileEntry);
            }
            writer.finish();
        }
    }

    /**
     * Opens a checkpoint file and buffers the metadata and protocol entries. Callers stream the remaining entries through the returned writer
     * and call {@link CheckpointFileWriter#finish()} to create the file. Closing the writer before calling finish discards the file.
     * A failed finish may leave a partially written file.
     *
     * @param lastCheckpoint the metadata and protocol the add entries carried over from the last checkpoint were read with
     */
    public CheckpointFileWriter createWriter(MetadataEntry metadataEntry, ProtocolEntry protocolEntry, Optional<MetadataAndProtocolEntry> lastCheckpoint, TrinoOutputFile outputFile)
            throws IOException
    {
        return new CheckpointFileWriter(metadataEntry, protocolEntry, lastCheckpoint, outputFile, false);
    }

    /**
     * Opens a V2 checkpoint sidecar file, which only accepts add and remove entries.
     * The returned writer follows the same contract as the one of {@link #createWriter}.
     */
    public CheckpointFileWriter createSidecarWriter(MetadataEntry metadataEntry, ProtocolEntry protocolEntry, Optional<MetadataAndProtocolEntry> lastCheckpoint, TrinoOutputFile outputFile)
            throws IOException
    {
        return new CheckpointFileWriter(metadataEntry, protocolEntry, lastCheckpoint, outputFile, true);
    }

    public class CheckpointFileWriter
            implements Closeable
    {
        private final MetadataEntry metadataEntry;
        private final ProtocolEntry protocolEntry;
        private final boolean writeStatsAsJson;
        private final boolean writeStatsAsStruct;
        private final boolean sidecar;
        private final int addChannel;
        private final int removeChannel;
        private final int channelCount;
        private final RowType txnEntryType;
        private final RowType addEntryType;
        private final RowType removeEntryType;
        private final List<DeltaLakeColumnHandle> partitionColumns;
        private final List<RowType.Field> partitionValuesParsedFieldTypes;
        private final Map<String, Map<String, String>> statisticsFieldNames;
        private final Map<String, Map<String, RowTypeChange>> lastCheckpointRowTypeChanges;
        private final PageBuilder pageBuilder;
        private final TrinoOutputStream outputStream;
        private final ParquetWriter parquetWriter;
        private long entryCount;
        private boolean finished;

        private CheckpointFileWriter(MetadataEntry metadataEntry, ProtocolEntry protocolEntry, Optional<MetadataAndProtocolEntry> lastCheckpoint, TrinoOutputFile outputFile, boolean sidecar)
                throws IOException
        {
            this.metadataEntry = requireNonNull(metadataEntry, "metadataEntry is null");
            this.protocolEntry = requireNonNull(protocolEntry, "protocolEntry is null");
            this.sidecar = sidecar;
            this.addChannel = sidecar ? SIDECAR_ADD_BLOCK_CHANNEL : ADD_BLOCK_CHANNEL;
            this.removeChannel = sidecar ? SIDECAR_REMOVE_BLOCK_CHANNEL : REMOVE_BLOCK_CHANNEL;
            this.channelCount = sidecar ? SIDECAR_CHANNELS_COUNT : CHANNELS_COUNT;

            Map<String, String> configuration = metadataEntry.getConfiguration();
            this.writeStatsAsJson = Boolean.parseBoolean(configuration.getOrDefault(DELTA_CHECKPOINT_WRITE_STATS_AS_JSON_PROPERTY, "true"));
            // The default value is false in https://github.com/delta-io/delta/blob/master/PROTOCOL.md#checkpoint-format, but Databricks defaults to true
            this.writeStatsAsStruct = Boolean.parseBoolean(configuration.getOrDefault(DELTA_CHECKPOINT_WRITE_STATS_AS_STRUCT_PROPERTY, "true"));

            RowType metadataEntryType = checkpointSchemaManager.getMetadataEntryType();
            RowType protocolEntryType = checkpointSchemaManager.getProtocolEntryType(protocolEntry.readerFeatures().isPresent(), protocolEntry.writerFeatures().isPresent());
            this.txnEntryType = checkpointSchemaManager.getTxnEntryType();
            this.addEntryType = checkpointSchemaManager.getAddEntryType(
                    metadataEntry,
                    protocolEntry,
                    alwaysTrue(),
                    writeStatsAsJson,
                    writeStatsAsStruct,
                    true);
            this.removeEntryType = checkpointSchemaManager.getRemoveEntryType();

            // commitInfo entries are not written to checkpoints
            List<String> columnNames = sidecar ? ImmutableList.of("add", "remove") : ImmutableList.of(
                    "metaData",
                    "protocol",
                    "txn",
                    "add",
                    "remove");
            List<Type> columnTypes = sidecar ? ImmutableList.of(addEntryType, removeEntryType) : ImmutableList.of(
                    metadataEntryType,
                    protocolEntryType,
                    txnEntryType,
                    addEntryType,
                    removeEntryType);

            this.partitionColumns = extractPartitionColumns(metadataEntry, protocolEntry, typeManager);
            this.partitionValuesParsedFieldTypes = partitionColumns.stream()
                    .map(column -> RowType.field(column.basePhysicalColumnName(), column.type()))
                    .collect(toImmutableList());
            this.statisticsFieldNames = addEntryType.getFields().stream()
                    .filter(field -> field.getName().orElseThrow().equals("stats_parsed"))
                    .flatMap(field -> ((RowType) field.getType()).getFields().stream())
                    .filter(field -> field.getType() instanceof RowType)
                    .collect(toImmutableMap(field -> field.getName().orElseThrow(), field -> getFieldNames((RowType) field.getType())));
            this.lastCheckpointRowTypeChanges = lastCheckpoint
                    .map(last -> getRowTypeChanges(
                            getStatisticsType(checkpointSchemaManager.getAddEntryType(last.metadataEntry(), last.protocolEntry(), alwaysTrue(), true, true, true)),
                            getStatisticsType(checkpointSchemaManager.getAddEntryType(metadataEntry, protocolEntry, alwaysTrue(), true, true, true))))
                    .orElse(ImmutableMap.of());

            this.pageBuilder = new PageBuilder(columnTypes);
            if (!sidecar) {
                writeMetadataEntry(pageBuilder, metadataEntryType, metadataEntry);
                writeProtocolEntry(pageBuilder, protocolEntryType, protocolEntry);
                entryCount = 2;
            }

            ParquetSchemaConverter schemaConverter = new ParquetSchemaConverter(columnTypes, columnNames, false, false);
            this.outputStream = outputFile.create();
            this.parquetWriter = new ParquetWriter(
                    outputStream,
                    schemaConverter.getMessageType(),
                    schemaConverter.getPrimitiveTypes(),
                    parquetWriterOptions,
                    CompressionCodec.SNAPPY,
                    trinoVersion,
                    Optional.of(DateTimeZone.UTC),
                    Optional.empty());
        }

        public void writeTransaction(TransactionEntry transactionEntry)
                throws IOException
        {
            checkState(!sidecar, "Transaction entries cannot be written to a sidecar file");
            writeTransactionEntry(pageBuilder, txnEntryType, transactionEntry);
            entryWritten();
        }

        public void writeAddFile(AddFileEntry addFileEntry)
                throws IOException
        {
            // Statistics carried over from the last checkpoint hold row columns in the fields they had then
            if (!lastCheckpointRowTypeChanges.isEmpty() && addFileEntry.getStats().orElse(null) instanceof DeltaLakeParquetFileStatistics statistics) {
                addFileEntry = withCurrentRowTypes(addFileEntry, statistics);
            }
            writeAddFileEntry(
                    pageBuilder,
                    addChannel,
                    channelCount,
                    addEntryType,
                    addFileEntry,
                    metadataEntry,
                    protocolEntry,
                    partitionColumns,
                    partitionValuesParsedFieldTypes,
                    statisticsFieldNames,
                    writeStatsAsJson,
                    writeStatsAsStruct);
            entryWritten();
        }

        private AddFileEntry withCurrentRowTypes(AddFileEntry addFileEntry, DeltaLakeParquetFileStatistics statistics)
        {
            DeltaLakeParquetFileStatistics currentStatistics = new DeltaLakeParquetFileStatistics(
                    statistics.getNumRecords(),
                    statistics.getMinValues().map(values -> toCurrentRowTypes(values, lastCheckpointRowTypeChanges.get("minValues"))),
                    statistics.getMaxValues().map(values -> toCurrentRowTypes(values, lastCheckpointRowTypeChanges.get("maxValues"))),
                    statistics.getNullCount().map(values -> toCurrentRowTypes(values, lastCheckpointRowTypeChanges.get("nullCount"))),
                    statistics.getTightBounds());
            return new AddFileEntry(
                    addFileEntry.getPath(),
                    addFileEntry.getPartitionValues(),
                    addFileEntry.getCanonicalPartitionValues(),
                    addFileEntry.getSize(),
                    addFileEntry.getModificationTime(),
                    addFileEntry.isDataChange(),
                    Optional.empty(),
                    Optional.of(currentStatistics),
                    addFileEntry.getTags(),
                    addFileEntry.getDeletionVector());
        }

        public void writeRemoveFile(RemoveFileEntry removeFileEntry)
                throws IOException
        {
            writeRemoveFileEntry(pageBuilder, removeChannel, channelCount, removeEntryType, removeFileEntry);
            entryWritten();
        }

        private void entryWritten()
                throws IOException
        {
            entryCount++;
            if (pageBuilder.isFull()) {
                flush();
            }
        }

        private void flush()
                throws IOException
        {
            if (!pageBuilder.isEmpty()) {
                parquetWriter.write(pageBuilder.build());
                pageBuilder.reset();
            }
        }

        /**
         * Number of entries written so far, including the metadata and protocol entries of a checkpoint file.
         */
        public long getEntryCount()
        {
            return entryCount;
        }

        /**
         * Writes the remaining entries and the file footer, and creates the file.
         */
        public void finish()
                throws IOException
        {
            flush();
            parquetWriter.close();
            finished = true;
        }

        @Override
        public void close()
                throws IOException
        {
            if (!finished) {
                outputStream.abort();
            }
        }
    }

    private void writeMetadataEntry(PageBuilder pageBuilder, RowType entryType, MetadataEntry metadataEntry)
    {
        pageBuilder.declarePosition();
        ((RowBlockBuilder) pageBuilder.getBlockBuilder(METADATA_BLOCK_CHANNEL)).buildEntry(fieldBuilders -> {
            writeString(fieldBuilders.get(0), entryType, 0, "id", metadataEntry.getId());
            writeString(fieldBuilders.get(1), entryType, 1, "name", metadataEntry.getName());
            writeString(fieldBuilders.get(2), entryType, 2, "description", metadataEntry.getDescription());

            RowType formatType = getInternalRowType(entryType, 3, "format");
            ((RowBlockBuilder) fieldBuilders.get(3)).buildEntry(formatBlockBuilders -> {
                writeString(formatBlockBuilders.get(0), formatType, 0, "provider", metadataEntry.getFormat().provider());
                writeStringMap(formatBlockBuilders.get(1), formatType, 1, "options", metadataEntry.getFormat().options());
            });

            writeString(fieldBuilders.get(4), entryType, 4, "schemaString", metadataEntry.getSchemaString());
            writeStringList(fieldBuilders.get(5), entryType, 5, "partitionColumns", metadataEntry.getOriginalPartitionColumns());
            writeStringMap(fieldBuilders.get(6), entryType, 6, "configuration", metadataEntry.getConfiguration());
            writeLong(fieldBuilders.get(7), entryType, 7, "createdTime", metadataEntry.getCreatedTime());
        });

        // null for others
        appendNullOtherBlocks(pageBuilder, METADATA_BLOCK_CHANNEL, CHANNELS_COUNT);
    }

    private void writeProtocolEntry(PageBuilder pageBuilder, RowType entryType, ProtocolEntry protocolEntry)
    {
        pageBuilder.declarePosition();
        ((RowBlockBuilder) pageBuilder.getBlockBuilder(PROTOCOL_BLOCK_CHANNEL)).buildEntry(fieldBuilders -> {
            int fieldId = 0;
            writeLong(fieldBuilders.get(fieldId), entryType, fieldId, "minReaderVersion", (long) protocolEntry.minReaderVersion());
            fieldId++;

            writeLong(fieldBuilders.get(fieldId), entryType, fieldId, "minWriterVersion", (long) protocolEntry.minWriterVersion());
            fieldId++;

            if (protocolEntry.readerFeatures().isPresent()) {
                writeStringList(fieldBuilders.get(fieldId), entryType, fieldId, "readerFeatures", protocolEntry.readerFeatures().get().stream().collect(toImmutableList()));
                fieldId++;
            }

            if (protocolEntry.writerFeatures().isPresent()) {
                writeStringList(fieldBuilders.get(fieldId), entryType, fieldId, "writerFeatures", protocolEntry.writerFeatures().get().stream().collect(toImmutableList()));
            }
        });

        // null for others
        appendNullOtherBlocks(pageBuilder, PROTOCOL_BLOCK_CHANNEL, CHANNELS_COUNT);
    }

    private void writeTransactionEntry(PageBuilder pageBuilder, RowType entryType, TransactionEntry transactionEntry)
    {
        pageBuilder.declarePosition();
        ((RowBlockBuilder) pageBuilder.getBlockBuilder(TXN_BLOCK_CHANNEL)).buildEntry(fieldBuilders -> {
            writeString(fieldBuilders.get(0), entryType, 0, "appId", transactionEntry.appId());
            writeLong(fieldBuilders.get(1), entryType, 1, "version", transactionEntry.version());
            writeLong(fieldBuilders.get(2), entryType, 2, "lastUpdated", transactionEntry.lastUpdated());
        });

        // null for others
        appendNullOtherBlocks(pageBuilder, TXN_BLOCK_CHANNEL, CHANNELS_COUNT);
    }

    private void writeAddFileEntry(
            PageBuilder pageBuilder,
            int channel,
            int channelCount,
            RowType entryType,
            AddFileEntry addFileEntry,
            MetadataEntry metadataEntry,
            ProtocolEntry protocolEntry,
            List<DeltaLakeColumnHandle> partitionColumns,
            List<RowType.Field> partitionValuesParsedFieldTypes,
            Map<String, Map<String, String>> statisticsFieldNames,
            boolean writeStatsAsJson,
            boolean writeStatsAsStruct)
    {
        pageBuilder.declarePosition();
        RowBlockBuilder blockBuilder = (RowBlockBuilder) pageBuilder.getBlockBuilder(channel);
        blockBuilder.buildEntry(fieldBuilders -> {
            int fieldId = 0;
            writeString(fieldBuilders.get(fieldId), entryType, fieldId, "path", addFileEntry.getPath());
            fieldId++;

            writeStringMap(fieldBuilders.get(fieldId), entryType, fieldId, "partitionValues", addFileEntry.getPartitionValues());
            fieldId++;

            writeLong(fieldBuilders.get(fieldId), entryType, fieldId, "size", addFileEntry.getSize());
            fieldId++;

            writeLong(fieldBuilders.get(fieldId), entryType, fieldId, "modificationTime", addFileEntry.getModificationTime());
            fieldId++;

            writeBoolean(fieldBuilders.get(fieldId), entryType, fieldId, "dataChange", addFileEntry.isDataChange());
            fieldId++;

            if (writeStatsAsJson) {
                writeJsonStats(fieldBuilders.get(fieldId), entryType, addFileEntry, metadataEntry, protocolEntry, fieldId);
                fieldId++;
            }

            if (writeStatsAsStruct) {
                if (!addFileEntry.getPartitionValues().isEmpty()) {
                    writeParsedPartitionValues(fieldBuilders.get(fieldId), entryType, addFileEntry, partitionColumns, partitionValuesParsedFieldTypes, fieldId);
                    fieldId++;
                }

                writeParsedStats(fieldBuilders.get(fieldId), entryType, addFileEntry, statisticsFieldNames, fieldId);
                fieldId++;
            }
            writeStringMap(fieldBuilders.get(fieldId), entryType, fieldId, "tags", addFileEntry.getTags());
            fieldId++;

            writeDeletionVector(fieldBuilders.get(fieldId), entryType, addFileEntry.getDeletionVector(), fieldId);
        });

        // null for others
        appendNullOtherBlocks(pageBuilder, channel, channelCount);
    }

    private void writeJsonStats(BlockBuilder entryBlockBuilder, RowType entryType, AddFileEntry addFileEntry, MetadataEntry metadataEntry, ProtocolEntry protocolEntry, int fieldId)
    {
        String statsJson = null;
        if (addFileEntry.getStats().isPresent()) {
            DeltaLakeFileStatistics statistics = addFileEntry.getStats().get();
            if (statistics instanceof DeltaLakeParquetFileStatistics parquetFileStatistics) {
                Map<String, Type> columnTypeMapping = getColumnTypeMapping(metadataEntry, protocolEntry);
                DeltaLakeJsonFileStatistics jsonFileStatistics = convertParquetToJsonStatistics(columnTypeMapping, parquetFileStatistics);
                statsJson = getStatsString(jsonFileStatistics).orElse(null);
            }
            else {
                statsJson = addFileEntry.getStatsString().orElse(null);
            }
        }
        writeString(entryBlockBuilder, entryType, fieldId, "stats", statsJson);
    }

    private Map<String, Type> getColumnTypeMapping(MetadataEntry deltaMetadata, ProtocolEntry protocolEntry)
    {
        return extractSchema(deltaMetadata, protocolEntry, typeManager).stream()
                .collect(toImmutableMap(DeltaLakeColumnMetadata::physicalName, DeltaLakeColumnMetadata::physicalColumnType));
    }

    private Optional<String> getStatsString(DeltaLakeJsonFileStatistics parsedStats)
    {
        try {
            return Optional.of(serializeStatsAsJson(parsedStats));
        }
        catch (JacksonException e) {
            return Optional.empty();
        }
    }

    private void writeParsedPartitionValues(
            BlockBuilder entryBlockBuilder,
            RowType entryType,
            AddFileEntry addFileEntry,
            List<DeltaLakeColumnHandle> partitionColumns,
            List<RowType.Field> partitionValuesParsedFieldTypes,
            int fieldId)
    {
        RowType partitionValuesParsedType = getInternalRowType(entryType, fieldId, "partitionValues_parsed");
        ((RowBlockBuilder) entryBlockBuilder).buildEntry(fieldBuilders -> {
            for (int i = 0; i < partitionValuesParsedFieldTypes.size(); i++) {
                RowType.Field partitionValueField = partitionValuesParsedFieldTypes.get(i);
                String partitionColumnName = partitionValueField.getName().orElseThrow();
                String partitionValue = addFileEntry.getPartitionValues().get(partitionColumnName);
                validateAndGetField(partitionValuesParsedType, i, partitionColumnName);
                if (partitionValue == null) {
                    fieldBuilders.get(i).appendNull();
                    continue;
                }
                DeltaLakeColumnHandle partitionColumn = partitionColumns.get(i);
                Object deserializedPartitionValue = deserializePartitionValue(partitionColumn, Optional.of(partitionValue));
                writeNativeValue(partitionValueField.getType(), fieldBuilders.get(i), deserializedPartitionValue);
            }
        });
    }

    private void writeParsedStats(BlockBuilder entryBlockBuilder, RowType entryType, AddFileEntry addFileEntry, Map<String, Map<String, String>> statisticsFieldNames, int fieldId)
    {
        RowType statsType = getInternalRowType(entryType, fieldId, "stats_parsed");
        if (addFileEntry.getStats().isEmpty()) {
            entryBlockBuilder.appendNull();
            return;
        }
        DeltaLakeFileStatistics stats = addFileEntry.getStats().get();
        boolean isJson = !(stats instanceof DeltaLakeParquetFileStatistics);
        ((RowBlockBuilder) entryBlockBuilder).buildEntry(fieldBuilders -> {
            int internalFieldId = 0;

            writeLong(fieldBuilders.get(internalFieldId), statsType, internalFieldId, "numRecords", stats.getNumRecords().orElse(null));
            internalFieldId++;

            // There are no minValues or maxValues fields when no column has bounds, such as in a table of only boolean columns
            if (statisticsFieldNames.containsKey("minValues")) {
                writeMinMaxMapAsFields(fieldBuilders.get(internalFieldId), statsType, internalFieldId, "minValues", stats.getMinValues(), statisticsFieldNames, isJson, false);
                internalFieldId++;
                writeMinMaxMapAsFields(fieldBuilders.get(internalFieldId), statsType, internalFieldId, "maxValues", stats.getMaxValues(), statisticsFieldNames, isJson, true);
                internalFieldId++;
            }
            writeNullCountAsFields(fieldBuilders.get(internalFieldId), statsType, internalFieldId, "nullCount", stats.getNullCount(), statisticsFieldNames);
            internalFieldId++;

            writeBoolean(fieldBuilders.get(internalFieldId), statsType, internalFieldId, "tightBounds", stats.getTightBounds().orElse(null));
        });
    }

    private void writeDeletionVector(BlockBuilder entryBlockBuilder, RowType entryType, Optional<DeletionVectorEntry> deletionVector, int fieldId)
    {
        if (deletionVector.isEmpty()) {
            entryBlockBuilder.appendNull();
            return;
        }

        RowType type = getInternalRowType(entryType, fieldId, "deletionVector");
        ((RowBlockBuilder) entryBlockBuilder).buildEntry(builders -> {
            writeString(builders.get(0), type, 0, "storageType", deletionVector.get().storageType());
            writeString(builders.get(1), type, 1, "pathOrInlineDv", deletionVector.get().pathOrInlineDv());
            writeLong(builders.get(2), type, 2, "offset", deletionVector.get().offset().isPresent() ? (long) deletionVector.get().offset().orElseThrow() : null);
            writeLong(builders.get(3), type, 3, "sizeInBytes", (long) deletionVector.get().sizeInBytes());
            writeLong(builders.get(4), type, 4, "cardinality", deletionVector.get().cardinality());
        });
    }

    private void writeMinMaxMapAsFields(
            BlockBuilder blockBuilder,
            RowType type,
            int fieldId,
            String fieldName,
            Optional<Map<String, Object>> values,
            Map<String, Map<String, String>> statisticsFieldNames,
            boolean isJson,
            boolean upperBound)
    {
        RowType.Field valuesField = validateAndGetField(type, fieldId, fieldName);
        RowType valuesFieldType = (RowType) valuesField.getType();
        writeObjectMapAsFields(blockBuilder, type, fieldId, fieldName, preprocessMinMaxValues(valuesFieldType, toFieldNames(statisticsFieldNames.get(fieldName), values), isJson, upperBound));
    }

    private void writeNullCountAsFields(BlockBuilder blockBuilder, RowType type, int fieldId, String fieldName, Optional<Map<String, Object>> values, Map<String, Map<String, String>> statisticsFieldNames)
    {
        writeObjectMapAsFields(blockBuilder, type, fieldId, fieldName, preprocessNullCount(toFieldNames(statisticsFieldNames.get(fieldName), values)));
    }

    /**
     * Keys each value by its field name, matched exactly or else ignoring case because logs can hold
     * an upper case name in lower case, and drops keys that match no field.
     */
    private static Optional<Map<String, Object>> toFieldNames(Map<String, String> fieldNames, Optional<Map<String, Object>> valuesOptional)
    {
        return valuesOptional.map(values -> {
            if (values.keySet().stream().allMatch(name -> name.equals(fieldNames.get(name)))) {
                return values;
            }
            Map<String, Object> valuesByFieldName = new HashMap<>();
            values.forEach((name, value) -> {
                String fieldName = fieldNames.get(name);
                if (name.equals(fieldName)) {
                    valuesByFieldName.put(fieldName, value);
                    return;
                }
                if (fieldName == null) {
                    fieldName = fieldNames.get(name.toLowerCase(ENGLISH));
                }
                if (fieldName != null) {
                    // An exact match wins
                    valuesByFieldName.putIfAbsent(fieldName, value);
                }
            });
            return valuesByFieldName;
        });
    }

    private void writeObjectMapAsFields(BlockBuilder blockBuilder, RowType type, int fieldId, String fieldName, Optional<Map<String, Object>> values)
    {
        if (values.isEmpty()) {
            blockBuilder.appendNull();
            return;
        }

        Field valuesField = validateAndGetField(type, fieldId, fieldName);
        List<Field> fields = ((RowType) valuesField.getType()).getFields();
        ((RowBlockBuilder) blockBuilder).buildEntry(fieldBuilders -> {
            for (int i = 0; i < fields.size(); i++) {
                Field field = fields.get(i);
                BlockBuilder fieldBlockBuilder = fieldBuilders.get(i);
                Object value = values.get().get(field.getName().orElseThrow());
                if (value instanceof Map<?, ?> && field.getType() instanceof RowType rowType) {
                    // JSON statistics store the null counts of a struct column as a nested object
                    value = jsonValueToTrinoValue(rowType, value);
                }
                writeNativeValue(field.getType(), fieldBlockBuilder, value);
            }
        });
    }

    private Optional<Map<String, Object>> preprocessMinMaxValues(RowType valuesType, Optional<Map<String, Object>> valuesOptional, boolean isJson, boolean upperBound)
    {
        return valuesOptional.map(
                values -> {
                    Map<String, Type> fieldTypes = valuesType.getFields().stream().collect(toImmutableMap(
                            // anonymous row fields are not expected here
                            field -> field.getName().orElseThrow(),
                            RowType.Field::getType));

                    return values.entrySet().stream()
                            .collect(toMap(
                                    Entry::getKey,
                                    entry -> {
                                        Type type = fieldTypes.get(entry.getKey());
                                        Object value = entry.getValue();
                                        if (isJson && upperBound) {
                                            return jsonValueToTrinoValueUpperBound(type, value);
                                        }
                                        if (isJson) {
                                            return jsonValueToTrinoValue(type, value);
                                        }
                                        if (type == TIMESTAMP_MICROS) {
                                            // This is TIMESTAMP_NTZ type in Delta Lake
                                            return value;
                                        }
                                        checkState(Primitives.wrap(type.getJavaType()).isInstance(value), "Unexpected value class for type %s, expected %s, got %s", type, type.getJavaType(), value.getClass());
                                        return value;
                                    }));
                });
    }

    private Optional<Map<String, Object>> preprocessNullCount(Optional<Map<String, Object>> valuesOptional)
    {
        return valuesOptional.map(
                values ->
                        values.entrySet().stream()
                                .collect(toMap(
                                        Entry::getKey,
                                        entry -> {
                                            Object value = entry.getValue();
                                            if (value instanceof Integer) {
                                                return (long) (int) value;
                                            }
                                            return value;
                                        })));
    }

    private void writeRemoveFileEntry(PageBuilder pageBuilder, int channel, int channelCount, RowType entryType, RemoveFileEntry removeFileEntry)
    {
        pageBuilder.declarePosition();
        ((RowBlockBuilder) pageBuilder.getBlockBuilder(channel)).buildEntry(fieldBuilders -> {
            writeString(fieldBuilders.get(0), entryType, 0, "path", removeFileEntry.path());
            writeStringMap(fieldBuilders.get(1), entryType, 1, "partitionValues", removeFileEntry.partitionValues());
            writeLong(fieldBuilders.get(2), entryType, 2, "deletionTimestamp", removeFileEntry.deletionTimestamp());
            writeBoolean(fieldBuilders.get(3), entryType, 3, "dataChange", removeFileEntry.dataChange());
            writeDeletionVector(fieldBuilders.get(4), entryType, removeFileEntry.deletionVector(), 4);
        });

        // null for others
        appendNullOtherBlocks(pageBuilder, channel, channelCount);
    }

    private void appendNullOtherBlocks(PageBuilder pageBuilder, int handledBlock, int channelCount)
    {
        for (int channel = 0; channel < channelCount; ++channel) {
            if (channel == handledBlock) {
                continue;
            }
            pageBuilder.getBlockBuilder(channel).appendNull();
        }
    }

    private void writeString(BlockBuilder blockBuilder, RowType type, int fieldId, String fieldName, @Nullable String value)
    {
        RowType.Field field = validateAndGetField(type, fieldId, fieldName);
        if (value == null) {
            blockBuilder.appendNull();
            return;
        }
        field.getType().writeSlice(blockBuilder, utf8Slice(value));
    }

    private void writeLong(BlockBuilder blockBuilder, RowType type, int fieldId, String fieldName, @Nullable Long value)
    {
        RowType.Field field = validateAndGetField(type, fieldId, fieldName);
        if (value == null) {
            blockBuilder.appendNull();
            return;
        }
        field.getType().writeLong(blockBuilder, value);
    }

    private void writeBoolean(BlockBuilder blockBuilder, RowType type, int fieldId, String fieldName, @Nullable Boolean value)
    {
        RowType.Field field = validateAndGetField(type, fieldId, fieldName);
        if (value == null) {
            blockBuilder.appendNull();
            return;
        }
        field.getType().writeBoolean(blockBuilder, value);
    }

    private void writeStringMap(BlockBuilder blockBuilder, RowType type, int fieldId, String fieldName, @Nullable Map<String, String> values)
    {
        RowType.Field field = validateAndGetField(type, fieldId, fieldName);
        checkArgument(field.getType() instanceof MapType, "Expected field %s/%s to by of MapType but got %s", fieldId, fieldName, field.getType());
        if (values == null) {
            blockBuilder.appendNull();
            return;
        }
        MapType mapType = (MapType) field.getType();
        ((MapBlockBuilder) blockBuilder).buildEntry((keyBlockBuilder, valueBlockBuilder) -> {
            for (Entry<String, String> entry : values.entrySet()) {
                mapType.getKeyType().writeSlice(keyBlockBuilder, utf8Slice(entry.getKey()));
                if (entry.getValue() == null) {
                    valueBlockBuilder.appendNull();
                }
                else {
                    mapType.getValueType().writeSlice(valueBlockBuilder, utf8Slice(entry.getValue()));
                }
            }
        });
    }

    private void writeStringList(BlockBuilder blockBuilder, RowType type, int fieldId, String fieldName, @Nullable List<String> values)
    {
        RowType.Field field = validateAndGetField(type, fieldId, fieldName);
        checkArgument(field.getType() instanceof ArrayType, "Expected field %s/%s to by of ArrayType but got %s", fieldId, fieldName, field.getType());
        if (values == null) {
            blockBuilder.appendNull();
            return;
        }
        ArrayType arrayType = (ArrayType) field.getType();
        ((ArrayBlockBuilder) blockBuilder).buildEntry(elementBuilder -> {
            for (String value : values) {
                if (value == null) {
                    elementBuilder.appendNull();
                }
                else {
                    arrayType.getElementType().writeSlice(elementBuilder, utf8Slice(value));
                }
            }
        });
    }

    private RowType getInternalRowType(RowType type, int fieldId, String fieldName)
    {
        RowType.Field field = validateAndGetField(type, fieldId, fieldName);
        checkArgument(field.getType() instanceof RowType, "Expected field %s/%s to by of RowType but got %s", fieldId, fieldName, field.getType());
        return (RowType) field.getType();
    }

    private RowType.Field validateAndGetField(RowType type, int fieldId, String fieldName)
    {
        checkArgument(type.getFields().size() > fieldId, "Field %s/%s not found for type %s", fieldId, fieldName, type);
        RowType.Field field = type.getFields().get(fieldId);
        // anonymous row fields are not expected here
        checkArgument(field.getName().orElseThrow().equals(fieldName), "Expected %s for field %s but got %s for type %s", fieldName, fieldId, field.getName(), type);
        return field;
    }

    private static RowType getStatisticsType(RowType addEntryType)
    {
        return (RowType) addEntryType.getFields().stream()
                .filter(field -> field.getName().orElseThrow().equals("stats_parsed"))
                .collect(onlyElement())
                .getType();
    }

    /**
     * Finds, for each kind of statistics, the row columns whose fields differ from those in the last checkpoint.
     */
    private static Map<String, Map<String, RowTypeChange>> getRowTypeChanges(RowType lastCheckpointStatisticsType, RowType statisticsType)
    {
        Map<String, Type> lastCheckpointStatistics = getFieldTypes(lastCheckpointStatisticsType);
        ImmutableMap.Builder<String, Map<String, RowTypeChange>> changes = ImmutableMap.builder();
        for (Field statistics : statisticsType.getFields()) {
            String statisticsName = statistics.getName().orElseThrow();
            if (!(statistics.getType() instanceof RowType columnsType) || !(lastCheckpointStatistics.get(statisticsName) instanceof RowType lastCheckpointColumnsType)) {
                continue;
            }
            Map<String, Type> lastCheckpointColumns = getFieldTypes(lastCheckpointColumnsType);
            ImmutableMap.Builder<String, RowTypeChange> columnChanges = ImmutableMap.builder();
            for (Field column : columnsType.getFields()) {
                String columnName = column.getName().orElseThrow();
                if (column.getType() instanceof RowType rowType && lastCheckpointColumns.get(columnName) instanceof RowType lastCheckpointRowType && !rowType.equals(lastCheckpointRowType)) {
                    columnChanges.put(columnName, new RowTypeChange(lastCheckpointRowType, rowType));
                }
            }
            Map<String, RowTypeChange> statisticsChanges = columnChanges.buildOrThrow();
            if (!statisticsChanges.isEmpty()) {
                changes.put(statisticsName, statisticsChanges);
            }
        }
        return changes.buildOrThrow();
    }

    private static Map<String, Type> getFieldTypes(RowType type)
    {
        return type.getFields().stream()
                .collect(toImmutableMap(field -> field.getName().orElseThrow(), Field::getType));
    }

    private static Map<String, Object> toCurrentRowTypes(Map<String, Object> values, @Nullable Map<String, RowTypeChange> changes)
    {
        if (changes == null) {
            return values;
        }
        Map<String, Object> currentValues = new HashMap<>(values);
        changes.forEach((column, change) -> {
            if (values.get(column) instanceof SqlRow row) {
                currentValues.put(column, toRowType(row, change.lastCheckpointType(), change.type()));
            }
        });
        return currentValues;
    }

    /**
     * Matches the fields of a row to those of the new type by name. Fields the new type does not have are left out,
     * and fields it adds, or whose type changed, are null.
     */
    private static SqlRow toRowType(SqlRow row, RowType type, RowType newType)
    {
        int rawIndex = row.getRawIndex();
        return buildRowValue(newType, fieldBuilders -> {
            List<Field> newFields = newType.getFields();
            for (int newIndex = 0; newIndex < newFields.size(); newIndex++) {
                Field newField = newFields.get(newIndex);
                BlockBuilder fieldBuilder = fieldBuilders.get(newIndex);
                int index = Iterables.indexOf(type.getFields(), field -> field.getName().equals(newField.getName()));
                if (index < 0 || row.getRawFieldBlock(index).isNull(rawIndex)) {
                    fieldBuilder.appendNull();
                    continue;
                }
                Type fieldType = type.getFields().get(index).getType();
                Block fieldBlock = row.getRawFieldBlock(index);
                if (fieldType.equals(newField.getType())) {
                    fieldBuilder.append(fieldBlock.getUnderlyingValueBlock(), fieldBlock.getUnderlyingValuePosition(rawIndex));
                }
                else if (fieldType instanceof RowType fieldRowType && newField.getType() instanceof RowType newFieldRowType) {
                    newFieldRowType.writeObject(fieldBuilder, toRowType(fieldRowType.getObject(fieldBlock, rawIndex), fieldRowType, newFieldRowType));
                }
                else {
                    fieldBuilder.appendNull();
                }
            }
        });
    }

    private record RowTypeChange(RowType lastCheckpointType, RowType type) {}

    /**
     * Maps each field name, and each field name in lower case, to the field name.
     */
    private static Map<String, String> getFieldNames(RowType type)
    {
        Map<String, String> fieldNames = new HashMap<>();
        for (RowType.Field field : type.getFields()) {
            // anonymous row fields are not expected here
            String name = field.getName().orElseThrow();
            fieldNames.put(name, name);
        }
        for (RowType.Field field : type.getFields()) {
            String name = field.getName().orElseThrow();
            fieldNames.putIfAbsent(name.toLowerCase(ENGLISH), name);
        }
        return ImmutableMap.copyOf(fieldNames);
    }
}
