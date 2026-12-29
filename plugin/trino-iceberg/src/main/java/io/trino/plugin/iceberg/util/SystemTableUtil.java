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
package io.trino.plugin.iceberg.util;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.plugin.base.util.JsonUtils;
import io.trino.plugin.iceberg.IcebergPartitionColumn;
import io.trino.spi.type.RowType;
import io.trino.spi.type.TypeManager;
import jakarta.annotation.Nullable;
import org.apache.iceberg.MetricsUtil;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.SingleValueParser;
import org.apache.iceberg.Table;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Type.PrimitiveType;
import org.apache.iceberg.types.TypeUtil;
import org.apache.iceberg.types.Types.NestedField;
import tools.jackson.core.JsonGenerator;
import tools.jackson.core.ObjectWriteContext;
import tools.jackson.core.json.JsonFactory;

import java.io.StringWriter;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static io.trino.plugin.iceberg.IcebergTypes.isIcebergGeospatialType;
import static io.trino.plugin.iceberg.TypeConverter.toTrinoType;

public final class SystemTableUtil
{
    private static final JsonFactory JSON_FACTORY = JsonUtils.jsonFactoryBuilder().build();

    private SystemTableUtil() {}

    public static List<PartitionField> getAllPartitionFields(Table icebergTable)
    {
        return getAllPartitionFields(icebergTable.schema(), icebergTable.specs());
    }

    public static List<PartitionField> getAllPartitionFields(Schema schema, Map<Integer, PartitionSpec> specs)
    {
        Set<Integer> existingColumnsIds = TypeUtil.indexById(schema.asStruct()).keySet();

        List<PartitionField> visiblePartitionFields = specs
                .values().stream()
                .flatMap(partitionSpec -> partitionSpec.fields().stream())
                // skip columns that were dropped
                .filter(partitionField -> existingColumnsIds.contains(partitionField.sourceId()))
                .collect(toImmutableList());

        return filterOutDuplicates(visiblePartitionFields);
    }

    private static List<PartitionField> filterOutDuplicates(List<PartitionField> visiblePartitionFields)
    {
        Map<Integer, PartitionField> result = new LinkedHashMap<>();
        for (PartitionField partitionField : visiblePartitionFields) {
            // Use last occurrence of partition field in case of duplicates, except for the void placeholder that
            // a dropped partition field can leave behind under the same field id, which reports the source type
            // as its result type
            result.merge(partitionField.fieldId(), partitionField, (existing, duplicate) -> {
                if (duplicate.transform().isVoid()) {
                    return existing;
                }
                return duplicate;
            });
        }
        return result.values().stream().collect(toImmutableList());
    }

    public static Optional<IcebergPartitionColumn> getPartitionColumnType(TypeManager typeManager, List<PartitionField> fields, Schema schema)
    {
        if (fields.isEmpty()) {
            return Optional.empty();
        }
        Map<Integer, String> fieldNames = uniqueFieldNames(fields);
        List<RowType.Field> partitionFields = fields.stream()
                .map(field -> RowType.field(
                        fieldNames.get(field.fieldId()),
                        toTrinoType(field.transform().getResultType(schema.findType(field.sourceId())), typeManager)))
                .collect(toImmutableList());
        List<Integer> fieldIds = fields.stream()
                .map(PartitionField::fieldId)
                .collect(toImmutableList());
        return Optional.of(new IcebergPartitionColumn(RowType.from(partitionFields), fieldIds));
    }

    /**
     * Returns a unique name for each partition field, keyed by field id. The field with the highest id keeps a name
     * shared across specs; earlier fields get their field id appended, repeated until the name is unique.
     */
    private static Map<Integer, String> uniqueFieldNames(List<PartitionField> fields)
    {
        Map<String, Integer> latestFieldIds = fields.stream()
                .collect(toImmutableMap(PartitionField::name, PartitionField::fieldId, Math::max));
        Set<String> names = new HashSet<>(latestFieldIds.keySet());
        ImmutableMap.Builder<Integer, String> fieldNames = ImmutableMap.builder();
        for (PartitionField field : fields) {
            String name = field.name();
            if (latestFieldIds.get(name) != field.fieldId()) {
                do {
                    name += "_" + field.fieldId();
                }
                while (!names.add(name));
            }
            fieldNames.put(field.fieldId(), name);
        }
        return fieldNames.buildOrThrow();
    }

    public static List<Type> partitionTypes(List<PartitionField> partitionFields, Map<Integer, PrimitiveType> idToPrimitiveTypeMapping)
    {
        ImmutableList.Builder<Type> partitionTypeBuilder = ImmutableList.builder();
        for (PartitionField partitionField : partitionFields) {
            PrimitiveType sourceType = idToPrimitiveTypeMapping.get(partitionField.sourceId());
            Type type = partitionField.transform().getResultType(sourceType);
            partitionTypeBuilder.add(type);
        }
        return partitionTypeBuilder.build();
    }

    public static String readableMetricsToJson(MetricsUtil.ReadableMetricsStruct readableMetrics, List<NestedField> primitiveFields)
    {
        StringWriter writer = new StringWriter();
        JsonGenerator generator = JSON_FACTORY.createGenerator(ObjectWriteContext.empty(), writer);
        generator.writeStartObject();

        for (int i = 0; i < readableMetrics.size(); i++) {
            NestedField field = primitiveFields.get(i);
            generator.writeName(field.name());

            generator.writeStartObject();
            MetricsUtil.ReadableColMetricsStruct columnMetrics = readableMetrics.get(i, MetricsUtil.ReadableColMetricsStruct.class);

            generator.writeName("column_size");
            Long columnSize = columnMetrics.get(0, Long.class);
            if (columnSize == null) {
                generator.writeNull();
            }
            else {
                generator.writeNumber(columnSize);
            }

            generator.writeName("value_count");
            Long valueCount = columnMetrics.get(1, Long.class);
            if (valueCount == null) {
                generator.writeNull();
            }
            else {
                generator.writeNumber(valueCount);
            }

            generator.writeName("null_value_count");
            Long nullValueCount = columnMetrics.get(2, Long.class);
            if (nullValueCount == null) {
                generator.writeNull();
            }
            else {
                generator.writeNumber(nullValueCount);
            }

            generator.writeName("nan_value_count");
            Long nanValueCount = columnMetrics.get(3, Long.class);
            if (nanValueCount == null) {
                generator.writeNull();
            }
            else {
                generator.writeNumber(nanValueCount);
            }

            generator.writeName("lower_bound");
            writeBound(generator, field.type(), columnMetrics.get(4, Object.class));

            generator.writeName("upper_bound");
            writeBound(generator, field.type(), columnMetrics.get(5, Object.class));

            generator.writeEndObject();
        }

        generator.writeEndObject();
        generator.flush();
        return writer.toString();
    }

    private static void writeBound(JsonGenerator generator, Type type, @Nullable Object bound)
    {
        // Spatial bounds describe a bounding box, not a value of the column
        if (isIcebergGeospatialType(type)) {
            generator.writeNull();
            return;
        }
        generator.writeRawValue(SingleValueParser.toJson(type, bound));
    }
}
