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
package io.trino.plugin.iceberg.system;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.plugin.iceberg.IcebergPartitionColumn;
import io.trino.plugin.iceberg.IcebergUtil;
import io.trino.spi.block.ArrayBlockBuilder;
import io.trino.spi.block.MapBlockBuilder;
import io.trino.spi.block.RowBlockBuilder;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.ConnectorTableMetadata;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.TimeZoneKey;
import io.trino.spi.type.TypeDescriptor;
import io.trino.spi.type.TypeManager;
import jakarta.annotation.Nullable;
import org.apache.iceberg.MetadataTableType;
import org.apache.iceberg.MetricsUtil.ReadableMetricsStruct;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.Table;
import org.apache.iceberg.transforms.Transforms;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Type.PrimitiveType;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.types.Types.NestedField;
import org.apache.iceberg.util.StructProjection;

import java.nio.ByteBuffer;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutorService;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.slice.Slices.wrappedHeapBuffer;
import static io.trino.plugin.iceberg.IcebergTypes.convertIcebergValueToTrino;
import static io.trino.plugin.iceberg.IcebergUtil.primitiveFieldTypes;
import static io.trino.plugin.iceberg.util.SystemTableUtil.getAllPartitionFields;
import static io.trino.plugin.iceberg.util.SystemTableUtil.getPartitionColumnType;
import static io.trino.plugin.iceberg.util.SystemTableUtil.partitionTypes;
import static io.trino.plugin.iceberg.util.SystemTableUtil.readableMetricsToJson;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.StandardTypes.JSON;
import static io.trino.spi.type.TypeUtils.writeNativeValue;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.util.Objects.requireNonNull;
import static org.apache.iceberg.MetadataColumns.DELETE_FILE_PATH;
import static org.apache.iceberg.MetadataColumns.DELETE_FILE_POS;
import static org.apache.iceberg.MetadataColumns.LAST_UPDATED_SEQUENCE_NUMBER;
import static org.apache.iceberg.MetadataColumns.ROW_ID;
import static org.apache.iceberg.MetadataTableType.ALL_ENTRIES;
import static org.apache.iceberg.MetadataTableType.ENTRIES;

// https://iceberg.apache.org/docs/latest/spark-queries/#all-entries
// https://iceberg.apache.org/docs/latest/spark-queries/#entries
public class EntriesTable
        extends BaseSystemTable
{
    private final Map<Integer, PrimitiveType> idToTypeMapping;
    private final List<NestedField> primitiveFields;
    private final Optional<IcebergPartitionColumn> partitionColumn;
    private final List<Type> partitionTypes;

    public EntriesTable(TypeManager typeManager, SchemaTableName tableName, Table icebergTable, MetadataTableType metadataTableType, ExecutorService executor)
    {
        super(requireNonNull(icebergTable, "icebergTable is null"),
                new ConnectorTableMetadata(
                        requireNonNull(tableName, "tableName is null"),
                        columns(requireNonNull(typeManager, "typeManager is null"), icebergTable)),
                metadataTableType,
                executor);
        checkArgument(metadataTableType == ALL_ENTRIES || metadataTableType == ENTRIES, "Unexpected metadata table type: %s", metadataTableType);
        idToTypeMapping = ImmutableMap.<Integer, PrimitiveType>builder()
                .putAll(primitiveFieldTypes(icebergTable.schema()))
                // Row id and last updated sequence number may be written to v3 file, so we need to have a type mapping for them
                .put(ROW_ID.fieldId(), (PrimitiveType) ROW_ID.type())
                .put(LAST_UPDATED_SEQUENCE_NUMBER.fieldId(), (PrimitiveType) LAST_UPDATED_SEQUENCE_NUMBER.type())
                .buildOrThrow();
        primitiveFields = IcebergUtil.primitiveFields(icebergTable.schema()).stream()
                .sorted(Comparator.comparing(NestedField::name))
                .collect(toImmutableList());
        List<PartitionField> partitionFields = getAllPartitionFields(icebergTable);
        partitionColumn = getPartitionColumnType(typeManager, partitionFields, icebergTable.schema());
        partitionTypes = partitionTypes(partitionFields, idToTypeMapping);
    }

    private static List<ColumnMetadata> columns(TypeManager typeManager, Table icebergTable)
    {
        return ImmutableList.<ColumnMetadata>builder()
                .add(new ColumnMetadata("status", INTEGER))
                .add(new ColumnMetadata("snapshot_id", BIGINT))
                .add(new ColumnMetadata("sequence_number", BIGINT))
                .add(new ColumnMetadata("file_sequence_number", BIGINT))
                .add(new ColumnMetadata("data_file", RowType.from(dataFileFieldMetadata(typeManager, icebergTable))))
                .add(new ColumnMetadata("readable_metrics", typeManager.getType(new TypeDescriptor(JSON))))
                .build();
    }

    private static List<RowType.Field> dataFileFieldMetadata(TypeManager typeManager, Table icebergTable)
    {
        List<PartitionField> partitionFields = getAllPartitionFields(icebergTable);
        Optional<IcebergPartitionColumn> partitionColumnType = getPartitionColumnType(typeManager, partitionFields, icebergTable.schema());

        ImmutableList.Builder<RowType.Field> fields = ImmutableList.builder();
        fields.add(new RowType.Field(Optional.of("content"), INTEGER));
        fields.add(new RowType.Field(Optional.of("file_path"), VARCHAR));
        fields.add(new RowType.Field(Optional.of("file_format"), VARCHAR));
        fields.add(new RowType.Field(Optional.of("spec_id"), INTEGER));
        partitionColumnType.ifPresent(type -> fields.add(new RowType.Field(Optional.of("partition"), type.rowType())));
        fields.add(new RowType.Field(Optional.of("record_count"), BIGINT));
        fields.add(new RowType.Field(Optional.of("file_size_in_bytes"), BIGINT));
        fields.add(new RowType.Field(Optional.of("column_sizes"), new MapType(INTEGER, BIGINT, typeManager.getTypeOperators())));
        fields.add(new RowType.Field(Optional.of("value_counts"), new MapType(INTEGER, BIGINT, typeManager.getTypeOperators())));
        fields.add(new RowType.Field(Optional.of("null_value_counts"), new MapType(INTEGER, BIGINT, typeManager.getTypeOperators())));
        fields.add(new RowType.Field(Optional.of("nan_value_counts"), new MapType(INTEGER, BIGINT, typeManager.getTypeOperators())));
        fields.add(new RowType.Field(Optional.of("lower_bounds"), new MapType(INTEGER, VARCHAR, typeManager.getTypeOperators())));
        fields.add(new RowType.Field(Optional.of("upper_bounds"), new MapType(INTEGER, VARCHAR, typeManager.getTypeOperators())));
        fields.add(new RowType.Field(Optional.of("key_metadata"), VARBINARY));
        fields.add(new RowType.Field(Optional.of("split_offsets"), new ArrayType(BIGINT)));
        fields.add(new RowType.Field(Optional.of("equality_ids"), new ArrayType(INTEGER)));
        fields.add(new RowType.Field(Optional.of("sort_order_id"), INTEGER));
        return fields.build();
    }

    @Override
    protected void addRow(IcebergSystemTablePageSource pageSource, Row row, TimeZoneKey timeZoneKey)
    {
        pageSource.appendInteger(row.get("status", Integer.class));
        pageSource.appendBigint(row.get("snapshot_id", Long.class));
        pageSource.appendBigint(row.get("sequence_number", Long.class));
        pageSource.appendBigint(row.get("file_sequence_number", Long.class));
        StructProjection dataFile = row.get("data_file", StructProjection.class);
        appendDataFile((RowBlockBuilder) pageSource.nextColumn(), dataFile);
        ReadableMetricsStruct readableMetrics = row.get("readable_metrics", ReadableMetricsStruct.class);
        String readableMetricsJson = readableMetricsToJson(readableMetrics, primitiveFields);
        pageSource.appendJson(readableMetricsJson);
    }

    private void appendDataFile(RowBlockBuilder blockBuilder, StructProjection dataFile)
    {
        blockBuilder.buildEntry(fieldBuilders -> {
            Integer content = dataFile.get(0, Integer.class);
            INTEGER.writeLong(fieldBuilders.get(0), content);

            String filePath = dataFile.get(1, String.class);
            VARCHAR.writeString(fieldBuilders.get(1), filePath);

            String fileFormat = dataFile.get(2, String.class);
            VARCHAR.writeString(fieldBuilders.get(2), fileFormat);

            Integer specId = dataFile.get(3, Integer.class);
            INTEGER.writeLong(fieldBuilders.get(3), Long.valueOf(specId));

            partitionColumn.ifPresent(type -> {
                StructProjection partition = dataFile.get(4, StructProjection.class);
                RowBlockBuilder partitionBlockBuilder = (RowBlockBuilder) fieldBuilders.get(4);
                partitionBlockBuilder.buildEntry(partitionBuilder -> {
                    for (int i = 0; i < type.rowType().getFields().size(); i++) {
                        Type icebergType = partitionTypes.get(i);
                        io.trino.spi.type.Type trinoType = type.rowType().getFields().get(i).getType();
                        Object value = null;
                        Integer fieldId = type.fieldIds().get(i);
                        if (fieldId != null) {
                            value = convertIcebergValueToTrino(icebergType, partition.get(i, icebergType.typeId().javaClass()));
                        }
                        writeNativeValue(trinoType, partitionBuilder.get(i), value);
                    }
                });
            });

            int position = partitionColumn.isEmpty() ? 4 : 5;
            Long recordCount = dataFile.get(position, Long.class);
            BIGINT.writeLong(fieldBuilders.get(position), recordCount);

            Long fileSizeInBytes = dataFile.get(++position, Long.class);
            BIGINT.writeLong(fieldBuilders.get(position), fileSizeInBytes);

            @SuppressWarnings("unchecked")
            Map<Integer, Long> columnSizes = dataFile.get(++position, Map.class);
            appendIntegerBigintMap((MapBlockBuilder) fieldBuilders.get(position), columnSizes);

            @SuppressWarnings("unchecked")
            Map<Integer, Long> valueCounts = dataFile.get(++position, Map.class);
            appendIntegerBigintMap((MapBlockBuilder) fieldBuilders.get(position), valueCounts);

            @SuppressWarnings("unchecked")
            Map<Integer, Long> nullValueCounts = dataFile.get(++position, Map.class);
            appendIntegerBigintMap((MapBlockBuilder) fieldBuilders.get(position), nullValueCounts);

            @SuppressWarnings("unchecked")
            Map<Integer, Long> nanValueCounts = dataFile.get(++position, Map.class);
            appendIntegerBigintMap((MapBlockBuilder) fieldBuilders.get(position), nanValueCounts);

            switch (ContentType.of(content)) {
                case DATA, EQUALITY_DELETE -> {
                    @SuppressWarnings("unchecked")
                    Map<Integer, ByteBuffer> lowerBounds = dataFile.get(++position, Map.class);
                    appendIntegerVarcharMap((MapBlockBuilder) fieldBuilders.get(position), lowerBounds);

                    @SuppressWarnings("unchecked")
                    Map<Integer, ByteBuffer> upperBounds = dataFile.get(++position, Map.class);
                    appendIntegerVarcharMap((MapBlockBuilder) fieldBuilders.get(position), upperBounds);
                }
                case POSITION_DELETE -> {
                    @SuppressWarnings("unchecked")
                    Map<Integer, ByteBuffer> lowerBounds = dataFile.get(++position, Map.class);
                    appendBoundsForPositionDelete((MapBlockBuilder) fieldBuilders.get(position), lowerBounds);

                    @SuppressWarnings("unchecked")
                    Map<Integer, ByteBuffer> upperBounds = dataFile.get(++position, Map.class);
                    appendBoundsForPositionDelete((MapBlockBuilder) fieldBuilders.get(position), upperBounds);
                }
            }

            ByteBuffer keyMetadata = dataFile.get(++position, ByteBuffer.class);
            if (keyMetadata == null) {
                fieldBuilders.get(position).appendNull();
            }
            else {
                VARBINARY.writeSlice(fieldBuilders.get(position), wrappedHeapBuffer(keyMetadata));
            }

            @SuppressWarnings("unchecked")
            List<Long> splitOffsets = dataFile.get(++position, List.class);
            appendBigintArray((ArrayBlockBuilder) fieldBuilders.get(position), splitOffsets);

            switch (ContentType.of(content)) {
                case DATA -> {
                    // data files don't have equality ids
                    fieldBuilders.get(++position).appendNull();

                    // sort_order_id is optional per the Iceberg spec — null means "unsorted"
                    Integer sortOrderId = dataFile.get(++position, Integer.class);
                    if (sortOrderId == null) {
                        fieldBuilders.get(position).appendNull();
                    }
                    else {
                        INTEGER.writeLong(fieldBuilders.get(position), sortOrderId.longValue());
                    }
                }
                case POSITION_DELETE -> {
                    // position delete files don't have equality ids
                    fieldBuilders.get(++position).appendNull();

                    // position delete files don't have sort order id
                    fieldBuilders.get(++position).appendNull();
                }
                case EQUALITY_DELETE -> {
                    @SuppressWarnings("unchecked")
                    List<Integer> equalityIds = dataFile.get(++position, List.class);
                    appendIntegerArray((ArrayBlockBuilder) fieldBuilders.get(position), equalityIds);

                    Integer sortOrderId = dataFile.get(++position, Integer.class);
                    if (sortOrderId == null) {
                        fieldBuilders.get(position).appendNull();
                    }
                    else {
                        INTEGER.writeLong(fieldBuilders.get(position), sortOrderId.longValue());
                    }
                }
            }
        });
    }

    public static void appendBigintArray(ArrayBlockBuilder blockBuilder, @Nullable List<Long> values)
    {
        if (values == null) {
            blockBuilder.appendNull();
            return;
        }
        blockBuilder.buildEntry(elementBuilder -> {
            for (Long value : values) {
                BIGINT.writeLong(elementBuilder, value);
            }
        });
    }

    public static void appendIntegerArray(ArrayBlockBuilder blockBuilder, @Nullable List<Integer> values)
    {
        if (values == null) {
            blockBuilder.appendNull();
            return;
        }
        blockBuilder.buildEntry(elementBuilder -> {
            for (Integer value : values) {
                INTEGER.writeLong(elementBuilder, value);
            }
        });
    }

    private static void appendIntegerBigintMap(MapBlockBuilder blockBuilder, @Nullable Map<Integer, Long> values)
    {
        if (values == null) {
            blockBuilder.appendNull();
            return;
        }
        blockBuilder.buildEntry((keyBuilder, valueBuilder) -> values.forEach((key, value) -> {
            INTEGER.writeLong(keyBuilder, key);
            BIGINT.writeLong(valueBuilder, value);
        }));
    }

    private void appendIntegerVarcharMap(MapBlockBuilder blockBuilder, @Nullable Map<Integer, ByteBuffer> values)
    {
        if (values == null) {
            blockBuilder.appendNull();
            return;
        }
        blockBuilder.buildEntry((keyBuilder, valueBuilder) -> values.forEach((key, value) -> {
            Type type = idToTypeMapping.get(key);
            if (type == null) {
                // Bounds of a column dropped from the current schema
                return;
            }
            INTEGER.writeLong(keyBuilder, key);
            VARCHAR.writeString(valueBuilder, Transforms.identity().toHumanString(type, Conversions.fromByteBuffer(type, value)));
        }));
    }

    private static void appendBoundsForPositionDelete(MapBlockBuilder blockBuilder, @Nullable Map<Integer, ByteBuffer> values)
    {
        if (values == null) {
            blockBuilder.appendNull();
            return;
        }

        // Bounds are optional, a writer may record none for the position or the path
        blockBuilder.buildEntry((keyBuilder, valueBuilder) -> {
            ByteBuffer pos = values.get(DELETE_FILE_POS.fieldId());
            if (pos != null) {
                INTEGER.writeLong(keyBuilder, DELETE_FILE_POS.fieldId());
                VARCHAR.writeString(valueBuilder, Transforms.identity().toHumanString(Types.LongType.get(), Conversions.fromByteBuffer(Types.LongType.get(), pos)));
            }

            ByteBuffer path = values.get(DELETE_FILE_PATH.fieldId());
            if (path != null) {
                INTEGER.writeLong(keyBuilder, DELETE_FILE_PATH.fieldId());
                VARCHAR.writeString(valueBuilder, Transforms.identity().toHumanString(Types.StringType.get(), Conversions.fromByteBuffer(Types.StringType.get(), path)));
            }
        });
    }

    private enum ContentType
    {
        DATA,
        POSITION_DELETE,
        EQUALITY_DELETE;

        static ContentType of(int content)
        {
            checkArgument(content >= 0 && content <= 2, "Unexpected content type: %s", content);
            if (content == 0) {
                return DATA;
            }
            if (content == 1) {
                return POSITION_DELETE;
            }
            return EQUALITY_DELETE;
        }
    }
}
