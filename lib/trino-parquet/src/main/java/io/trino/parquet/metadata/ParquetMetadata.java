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
package io.trino.parquet.metadata;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.airlift.log.Logger;
import io.trino.parquet.ParquetCorruptionException;
import io.trino.parquet.ParquetDataSourceId;
import io.trino.parquet.PrefetchedSlice;
import io.trino.parquet.crypto.AesCipherUtils;
import io.trino.parquet.crypto.ColumnDecryptionContext;
import io.trino.parquet.crypto.FileDecryptionContext;
import io.trino.parquet.crypto.ModuleType;
import io.trino.parquet.reader.MetadataReader;
import org.apache.parquet.column.Encoding;
import org.apache.parquet.format.ColumnChunk;
import org.apache.parquet.format.ColumnCryptoMetaData;
import org.apache.parquet.format.ColumnMetaData;
import org.apache.parquet.format.EncryptionWithColumnKey;
import org.apache.parquet.format.FileMetaData;
import org.apache.parquet.format.KeyValue;
import org.apache.parquet.format.RowGroup;
import org.apache.parquet.format.SchemaElement;
import org.apache.parquet.format.Util;
import org.apache.parquet.hadoop.metadata.ColumnPath;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.schema.ColumnOrder;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.Type;
import org.apache.parquet.schema.Types;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.ListIterator;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.google.common.base.MoreObjects.toStringHelper;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static io.trino.parquet.ParquetMetadataConverter.convertEncodingStats;
import static io.trino.parquet.ParquetMetadataConverter.getEncoding;
import static io.trino.parquet.ParquetMetadataConverter.getLogicalTypeAnnotation;
import static io.trino.parquet.ParquetMetadataConverter.getPrimitive;
import static io.trino.parquet.ParquetMetadataConverter.toColumnIndexReference;
import static io.trino.parquet.ParquetMetadataConverter.toOffsetIndexReference;
import static io.trino.parquet.ParquetValidationUtils.validateParquet;
import static io.trino.parquet.ParquetValidationUtils.validateParquetCrypto;
import static java.util.Objects.requireNonNull;

public class ParquetMetadata
{
    private static final Logger log = Logger.get(ParquetMetadata.class);

    private final FileMetaData parquetMetadata;
    private final ParquetDataSourceId dataSourceId;
    private final FileMetadata fileMetadata;
    private final Optional<FileDecryptionContext> decryptionContext;
    private final Optional<PrefetchedSlice> prefetchedPageIndexes;

    public ParquetMetadata(
            FileMetaData parquetMetadata,
            ParquetDataSourceId dataSourceId,
            Optional<FileDecryptionContext> decryptionContext,
            Optional<PrefetchedSlice> prefetchedPageIndexes)
            throws ParquetCorruptionException
    {
        this.fileMetadata = new FileMetadata(
                readMessageType(parquetMetadata, dataSourceId),
                keyValueMetaData(parquetMetadata),
                parquetMetadata.getCreated_by());
        this.parquetMetadata = parquetMetadata;
        this.dataSourceId = requireNonNull(dataSourceId, "dataSourceId is null");
        this.decryptionContext = requireNonNull(decryptionContext, "decryptionContext is null");
        this.prefetchedPageIndexes = requireNonNull(prefetchedPageIndexes, "prefetchedPageIndexes is null");
    }

    public FileMetadata getFileMetaData()
    {
        return fileMetadata;
    }

    public Optional<FileDecryptionContext> getDecryptionContext()
    {
        return decryptionContext;
    }

    public Optional<PrefetchedSlice> getPrefetchedPageIndexes()
    {
        return prefetchedPageIndexes;
    }

    @Override
    public String toString()
    {
        return toStringHelper(this)
                .add("parquetMetadata", parquetMetadata)
                .toString();
    }

    public List<BlockMetadata> getBlocks()
            throws IOException
    {
        return getBlocks(0, Long.MAX_VALUE);
    }

    public List<BlockMetadata> getBlocks(long splitStart, long splitLength)
            throws IOException
    {
        MessageType messageType = fileMetadata.getSchema();
        List<BlockMetadata> blocks = new ArrayList<>();
        List<RowGroup> rowGroups = parquetMetadata.getRow_groups();

        long fileRowCount = 0;

        if (rowGroups != null) {
            for (RowGroup rowGroup : rowGroups) {
                long fileRowCountOffset = fileRowCount;
                fileRowCount += rowGroup.getNum_rows(); // Update fileRowCount for all row groups

                List<ColumnChunk> columns = rowGroup.getColumns();
                validateParquet(!columns.isEmpty(), dataSourceId, "No columns in row group: %s", rowGroup);
                String filePath = columns.get(0).getFile_path();

                ImmutableList.Builder<ColumnChunkMetadata> columnMetadataBuilder = ImmutableList.builderWithExpectedSize(columns.size());
                int columnOrdinal = -1;
                boolean splitContainsRowGroup = true;
                for (ColumnChunk columnChunk : columns) {
                    columnOrdinal++;
                    validateParquet(
                            (filePath == null && columnChunk.getFile_path() == null)
                                    || (filePath != null && filePath.equals(columnChunk.getFile_path())),
                            dataSourceId,
                            "all column chunks of the same row group must be in the same file");
                    ColumnCryptoMetaData cryptoMetaData = columnChunk.getCrypto_metadata();
                    ColumnMetaData metaData;
                    ColumnPath columnPath;
                    if (cryptoMetaData == null) {
                        // Plaintext column
                        metaData = columnChunk.getMeta_data();
                        columnPath = getPath(messageType, metaData.getPath_in_schema());
                        decryptionContext.ifPresent(context -> context.initPlaintextColumn(columnPath));
                    }
                    else {
                        validateParquetCrypto(decryptionContext.isPresent(), dataSourceId, "Column is encrypted, but no decryption context");
                        if (cryptoMetaData.isSetENCRYPTION_WITH_FOOTER_KEY()) {
                            // Column encrypted with footer key
                            validateParquetCrypto(columnChunk.getMeta_data() != null, dataSourceId, "Column metadata is null");
                            metaData = columnChunk.getMeta_data();
                            columnPath = getPath(messageType, metaData.getPath_in_schema());
                            decryptionContext.get().initializeColumnCryptoMetadata(columnPath, true, Optional.empty());
                        }
                        else {
                            // Column encrypted with column key
                            EncryptionWithColumnKey columnKeyStruct = cryptoMetaData.getENCRYPTION_WITH_COLUMN_KEY();
                            columnPath = getPath(messageType, columnKeyStruct.getPath_in_schema());
                            Optional<ColumnMetaData> decryptedMetadata = decryptColumnMetadata(columnPath, rowGroup, columnKeyStruct.getKey_metadata(), columnChunk, decryptionContext.get(), columnOrdinal);
                            if (decryptedMetadata.isEmpty()) {
                                // User does not have access to the column key. Column is considered hidden.
                                columnMetadataBuilder.add(new HiddenColumnChunkMetadata(dataSourceId, columnPath));
                                validateParquetCrypto(columnOrdinal != 0, dataSourceId, "First column of a row group is encrypted with an unknown column key. Cannot determine row group starting position.");
                                continue;
                            }
                            metaData = decryptedMetadata.get();
                        }
                    }

                    PrimitiveType primitiveType = messageType.getType(columnPath.toArray()).asPrimitiveType();
                    ColumnChunkMetadata column = ColumnChunkMetadata.get(
                            columnPath,
                            primitiveType,
                            CompressionCodecName.fromParquet(metaData.codec),
                            convertEncodingStats(metaData.encoding_stats),
                            readEncodings(metaData.encodings),
                            MetadataReader.readStats(Optional.ofNullable(parquetMetadata.getCreated_by()), Optional.ofNullable(metaData.statistics), primitiveType),
                            metaData.data_page_offset,
                            metaData.dictionary_page_offset,
                            metaData.num_values,
                            metaData.total_compressed_size,
                            metaData.total_uncompressed_size);
                    column.setColumnIndexReference(toColumnIndexReference(columnChunk));
                    column.setOffsetIndexReference(toOffsetIndexReference(columnChunk));
                    column.setBloomFilterOffset(metaData.bloom_filter_offset);
                    if (metaData.isSetBloom_filter_length()) {
                        column.setBloomFilterLength(metaData.bloom_filter_length);
                    }
                    if (rowGroup.isSetOrdinal()) {
                        column.setRowGroupOrdinal(rowGroup.getOrdinal());
                    }
                    column.setColumnOrdinal(columnOrdinal);
                    columnMetadataBuilder.add(column);

                    // Skip row group if it doesn't overlap the split. Only first column starting position matches row group start and can be used for the check.
                    long rowGroupStart = getRowGroupStart(column);
                    splitContainsRowGroup = columnOrdinal != 0 || (splitStart <= rowGroupStart && rowGroupStart < splitStart + splitLength);
                    if (!splitContainsRowGroup) {
                        break;
                    }
                }
                if (!splitContainsRowGroup) {
                    continue;
                }
                blocks.add(new BlockMetadata(fileRowCountOffset, rowGroup.getNum_rows(), columnMetadataBuilder.build()));
            }
        }

        return blocks;
    }

    @VisibleForTesting
    public FileMetaData getParquetMetadata()
    {
        return parquetMetadata;
    }

    private static long getRowGroupStart(ColumnChunkMetadata column)
    {
        // Note: Do not rely on org.apache.parquet.format.RowGroup.getFile_offset or org.apache.parquet.format.ColumnChunk.getFile_offset
        // because some versions of parquet-cpp-arrow (and potentially other writers) set it incorrectly
        return column.getStartingPos();
    }

    private static MessageType readMessageType(FileMetaData parquetMetadata, ParquetDataSourceId dataSourceId)
            throws ParquetCorruptionException
    {
        List<SchemaElement> schema = parquetMetadata.getSchema();
        validateParquet(!schema.isEmpty(), dataSourceId, "Schema is empty");

        ListIterator<SchemaElement> schemaIterator = schema.listIterator();
        Optional<Iterator<org.apache.parquet.format.ColumnOrder>> columnOrders = Optional.ofNullable(parquetMetadata.getColumn_orders()).map(List::iterator);
        SchemaElement rootSchema = schemaIterator.next();
        Types.MessageTypeBuilder builder = Types.buildMessage();
        readTypeSchema(builder, schema, schemaIterator, columnOrders, rootSchema.getNum_children(), false);
        return builder.named(rootSchema.name);
    }

    private static void readTypeSchema(
            Types.GroupBuilder<?> builder,
            List<SchemaElement> schema,
            ListIterator<SchemaElement> schemaIterator,
            Optional<Iterator<org.apache.parquet.format.ColumnOrder>> columnOrders,
            int typeCount,
            boolean insideVariant)
    {
        for (int i = 0; i < typeCount; i++) {
            int elementIndex = schemaIterator.nextIndex();
            SchemaElement element = schemaIterator.next();
            Types.Builder<?, ?> typeBuilder;
            if (element.type == null) {
                typeBuilder = builder.group(Type.Repetition.valueOf(element.repetition_type.name()));
                readTypeSchema((Types.GroupBuilder<?>) typeBuilder, schema, schemaIterator, columnOrders, element.num_children, insideVariant || isShreddedOrAnnotatedVariant(schema, elementIndex));
            }
            else {
                Types.PrimitiveBuilder<?> primitiveBuilder = builder.primitive(getPrimitive(element.type), Type.Repetition.valueOf(element.repetition_type.name()));
                if (element.isSetType_length()) {
                    primitiveBuilder.length(element.type_length);
                }
                if (element.isSetPrecision()) {
                    primitiveBuilder.precision(element.precision);
                }
                if (element.isSetScale()) {
                    primitiveBuilder.scale(element.scale);
                }
                // column_orders has one entry per leaf column, in schema order.
                // Statistics must be ignored when the column order is not known to the reader.
                if (columnOrders.isPresent() && !isKnownColumnOrder(columnOrders.get())) {
                    primitiveBuilder.columnOrder(ColumnOrder.undefined());
                }
                typeBuilder = primitiveBuilder;
            }

            // Reading of element.logicalType and element.converted_type corresponds to parquet-mr's code at
            // https://github.com/apache/parquet-mr/blob/apache-parquet-1.12.0/parquet-hadoop/src/main/java/org/apache/parquet/format/converter/ParquetMetadataConverter.java#L1568-L1582
            LogicalTypeAnnotation annotationFromLogicalType = null;
            if (element.isSetLogicalType()) {
                annotationFromLogicalType = getLogicalTypeAnnotation(element.logicalType);
                typeBuilder.as(annotationFromLogicalType);
            }
            if (element.isSetConverted_type()) {
                LogicalTypeAnnotation annotationFromConvertedType = getLogicalTypeAnnotation(element.converted_type, element);
                if (annotationFromLogicalType != null) {
                    // Both element.logicalType and element.converted_type set
                    if (annotationFromLogicalType.toOriginalType() == annotationFromConvertedType.toOriginalType()) {
                        // element.converted_type matches element.logicalType, even though annotationFromLogicalType may differ from annotationFromConvertedType
                        // Following parquet-mr behavior, we favor LogicalTypeAnnotation derived from element.logicalType, as potentially containing more information.
                    }
                    else {
                        // Following parquet-mr behavior, issue warning and let converted_type take precedence.
                        log.warn("Converted type and logical type metadata map to different OriginalType (convertedType: %s, logical type: %s). Using value in converted type.",
                                element.converted_type,
                                element.logicalType);
                        // parquet-mr reads only OriginalType from converted_type. We retain full LogicalTypeAnnotation
                        // 1. for compatibility, as previous Trino reader code would read LogicalTypeAnnotation from element.converted_type and some additional fields.
                        // 2. so that we override LogicalTypeAnnotation annotation read from element.logicalType in case of mismatch detected.
                        typeBuilder.as(annotationFromConvertedType);
                    }
                }
                else {
                    // parquet-mr reads only OriginalType from converted_type. We retain full LogicalTypeAnnotation for compatibility, as previous
                    // Trino reader code would read LogicalTypeAnnotation from element.converted_type and some additional fields.
                    typeBuilder.as(annotationFromConvertedType);
                }
            }

            if (element.isSetField_id()) {
                typeBuilder.id(element.field_id);
            }
            // The names inside a shredded variant are the keys of its objects, which are data
            typeBuilder.named(insideVariant ? element.name : element.name.toLowerCase(Locale.ENGLISH));
        }
    }

    /// Returns whether a group is annotated as a variant or has the columns of a shredded variant. Some writers do not annotate
    /// variant columns, but this can be wrong for a struct with the same columns.
    private static boolean isShreddedOrAnnotatedVariant(List<SchemaElement> schema, int groupIndex)
    {
        SchemaElement group = schema.get(groupIndex);
        if (group.isSetLogicalType() && group.getLogicalType().isSetVARIANT()) {
            return true;
        }
        if (group.getNum_children() != 2 && group.getNum_children() != 3) {
            return false;
        }
        boolean hasMetadata = false;
        boolean hasTypedValue = false;
        int childIndex = groupIndex + 1;
        for (int i = 0; i < group.getNum_children(); i++) {
            if (i > 0) {
                childIndex = skipElement(schema, childIndex);
            }
            SchemaElement child = schema.get(childIndex);
            switch (child.getName()) {
                case "metadata", "value" -> {
                    if (child.getType() != org.apache.parquet.format.Type.BYTE_ARRAY || child.isSetLogicalType() || child.isSetConverted_type()) {
                        return false;
                    }
                    hasMetadata |= child.getName().equals("metadata");
                }
                case "typed_value" -> hasTypedValue = true;
                default -> {
                    return false;
                }
            }
        }
        return hasMetadata && hasTypedValue;
    }

    /// Returns the index of the first element after an element and its descendants.
    private static int skipElement(List<SchemaElement> schema, int index)
    {
        int remaining = 1;
        while (remaining > 0) {
            remaining += schema.get(index).getNum_children() - 1;
            index++;
        }
        return index;
    }

    private static boolean isKnownColumnOrder(Iterator<org.apache.parquet.format.ColumnOrder> columnOrders)
    {
        if (!columnOrders.hasNext()) {
            return false;
        }
        org.apache.parquet.format.ColumnOrder columnOrder = columnOrders.next();
        return columnOrder.isSetTYPE_ORDER() || columnOrder.isSetIEEE_754_TOTAL_ORDER();
    }

    private static Optional<ColumnMetaData> decryptColumnMetadata(ColumnPath columnPath, RowGroup rowGroup, byte[] columnKeyMetadata, ColumnChunk columnChunk, FileDecryptionContext decryptionContext, int columnOrdinal)
            throws IOException
    {
        byte[] encryptedMetadataBuffer = columnChunk.getEncrypted_column_metadata();

        // Decrypt the ColumnMetaData
        Optional<ColumnDecryptionContext> columnDecryptionContext = decryptionContext.initializeColumnCryptoMetadata(columnPath, false, Optional.ofNullable(columnKeyMetadata));
        if (columnDecryptionContext.isEmpty()) {
            return Optional.empty();
        }

        ByteArrayInputStream tempInputStream = new ByteArrayInputStream(encryptedMetadataBuffer);
        byte[] columnMetaDataAAD = AesCipherUtils.createModuleAAD(decryptionContext.getFileAad(), ModuleType.ColumnMetaData, rowGroup.ordinal, columnOrdinal, -1);
        return Optional.of(Util.readColumnMetaData(tempInputStream, columnDecryptionContext.get().metadataDecryptor(), columnMetaDataAAD));
    }

    /// Returns the path with the names of the schema, which are lower case except inside a variant.
    private static ColumnPath getPath(MessageType schema, List<String> pathInSchema)
    {
        requireNonNull(pathInSchema, "pathInSchema is null");
        String[] path = new String[pathInSchema.size()];
        Type parent = schema;
        for (int i = 0; i < path.length; i++) {
            String name = pathInSchema.get(i);
            if (!(parent instanceof GroupType group) || !group.containsField(name)) {
                name = name.toLowerCase(Locale.ENGLISH);
            }
            path[i] = name;
            if (parent instanceof GroupType group && group.containsField(name)) {
                parent = group.getType(name);
            }
        }
        return ColumnPath.get(path);
    }

    private static Set<Encoding> readEncodings(List<org.apache.parquet.format.Encoding> encodings)
    {
        Set<org.apache.parquet.column.Encoding> columnEncodings = new HashSet<>();
        for (org.apache.parquet.format.Encoding encoding : encodings) {
            columnEncodings.add(getEncoding(encoding));
        }
        return Collections.unmodifiableSet(columnEncodings);
    }

    private static Map<String, String> keyValueMetaData(FileMetaData parquetMetadata)
    {
        if (parquetMetadata.getKey_value_metadata() == null) {
            return ImmutableMap.of();
        }
        return parquetMetadata.getKey_value_metadata()
                .stream()
                .collect(toImmutableMap(KeyValue::getKey, KeyValue::getValue, (_, second) -> second));
    }
}
