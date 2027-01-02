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

import com.google.common.collect.ImmutableList;
import io.trino.orc.metadata.ColumnMetadata;
import io.trino.orc.metadata.OrcType;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.spi.type.VarbinaryType;
import org.apache.iceberg.Schema;
import org.apache.iceberg.types.Type.TypeID;
import org.apache.iceberg.types.Types;
import org.apache.parquet.schema.MessageType;

import java.util.List;
import java.util.Map;
import java.util.function.Supplier;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Suppliers.memoize;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.plugin.iceberg.GeoSpatialUtils.isGeospatialType;
import static io.trino.plugin.iceberg.util.IcebergParquetSchemaConverter.convert;
import static io.trino.plugin.iceberg.util.OrcTypeConverter.toOrcType;
import static io.trino.plugin.iceberg.util.PrimitiveTypeMapBuilder.makeTypeMap;
import static io.trino.spi.type.TypeUtils.containsType;
import static java.util.Objects.requireNonNull;

/// The types of the pages received by the sink and written to its files.
/// The schema for each file format is computed when the first file of that format is opened.
public final class IcebergWriteSchema
{
    private final Schema icebergSchema;
    private final List<Type> inputTypes;
    private final List<String> columnNames;
    private final List<Type> writerTypes;
    private final Supplier<Schema> fileSchema;
    private final Supplier<ColumnMetadata<OrcType>> orcTypes;
    private final Supplier<MessageType> parquetSchema;
    private final Supplier<Map<List<String>, Type>> parquetPrimitiveTypes;

    /// Input types must match the blocks passed to the sink, including the source types of partition fields.
    public IcebergWriteSchema(Schema icebergSchema, List<Type> inputTypes, TypeOperators typeOperators)
    {
        this.icebergSchema = requireNonNull(icebergSchema, "icebergSchema is null");
        this.inputTypes = ImmutableList.copyOf(requireNonNull(inputTypes, "inputTypes is null"));
        requireNonNull(typeOperators, "typeOperators is null");
        checkArgument(this.inputTypes.size() == icebergSchema.columns().size(), "Expected %s input types, but got %s", icebergSchema.columns().size(), this.inputTypes.size());

        this.columnNames = icebergSchema.columns().stream()
                .map(Types.NestedField::name)
                .collect(toImmutableList());
        this.writerTypes = this.inputTypes.stream()
                .map(type -> containsType(type, GeoSpatialUtils::isGeospatialType) ? toWriterType(type, typeOperators) : type)
                .collect(toImmutableList());
        this.fileSchema = memoize(() -> toFileSchema(icebergSchema));
        this.orcTypes = memoize(() -> toOrcType(fileSchema()));
        this.parquetSchema = memoize(() -> convert(icebergSchema, "table"));
        this.parquetPrimitiveTypes = memoize(() -> makeTypeMap(writerTypes, columnNames));
    }

    /// The table schema, including geospatial types
    public Schema icebergSchema()
    {
        return icebergSchema;
    }

    /// The types of the pages that the page sink receives
    public List<Type> inputTypes()
    {
        return inputTypes;
    }

    List<String> columnNames()
    {
        return columnNames;
    }

    /// The types of the pages that the file writers receive, with geospatial values converted to WKB
    List<Type> writerTypes()
    {
        return writerTypes;
    }

    /// The Iceberg schema for file formats without geospatial types
    Schema fileSchema()
    {
        return fileSchema.get();
    }

    ColumnMetadata<OrcType> orcTypes()
    {
        return orcTypes.get();
    }

    MessageType parquetSchema()
    {
        return parquetSchema.get();
    }

    Map<List<String>, Type> parquetPrimitiveTypes()
    {
        return parquetPrimitiveTypes.get();
    }

    /// Replace geospatial types with binary for ORC and Avro, preserving the original types in table metadata.
    private static Schema toFileSchema(Schema icebergSchema)
    {
        List<Types.NestedField> columns = icebergSchema.columns().stream()
                .map(IcebergWriteSchema::toFileType)
                .collect(toImmutableList());
        return new Schema(columns);
    }

    private static Types.NestedField toFileType(Types.NestedField field)
    {
        org.apache.iceberg.types.Type type = toFileType(field.type());
        if (type == field.type()) {
            return field;
        }
        return Types.NestedField.builder()
                .withId(field.fieldId())
                .isOptional(field.isOptional())
                .withName(field.name())
                .ofType(type)
                .withDoc(field.doc())
                .build();
    }

    private static org.apache.iceberg.types.Type toFileType(org.apache.iceberg.types.Type type)
    {
        if (type.typeId() == TypeID.GEOMETRY || type.typeId() == TypeID.GEOGRAPHY) {
            // Replace geometry/geography with binary for file writing
            return Types.BinaryType.get();
        }
        if (type instanceof Types.StructType structType) {
            return Types.StructType.of(structType.fields().stream()
                    .map(IcebergWriteSchema::toFileType)
                    .collect(toImmutableList()));
        }
        if (type instanceof Types.ListType listType) {
            org.apache.iceberg.types.Type elementType = toFileType(listType.elementType());
            if (elementType == listType.elementType()) {
                return type;
            }
            if (listType.isElementOptional()) {
                return Types.ListType.ofOptional(listType.elementId(), elementType);
            }
            return Types.ListType.ofRequired(listType.elementId(), elementType);
        }
        if (type instanceof Types.MapType mapType) {
            org.apache.iceberg.types.Type keyType = toFileType(mapType.keyType());
            org.apache.iceberg.types.Type valueType = toFileType(mapType.valueType());
            if (keyType == mapType.keyType() && valueType == mapType.valueType()) {
                return type;
            }
            if (mapType.isValueOptional()) {
                return Types.MapType.ofOptional(mapType.keyId(), mapType.valueId(), keyType, valueType);
            }
            return Types.MapType.ofRequired(mapType.keyId(), mapType.valueId(), keyType, valueType);
        }
        return type;
    }

    private static Type toWriterType(Type type, TypeOperators typeOperators)
    {
        if (isGeospatialType(type)) {
            return VarbinaryType.VARBINARY;
        }
        if (type instanceof ArrayType arrayType) {
            return new ArrayType(toWriterType(arrayType.getElementType(), typeOperators));
        }
        if (type instanceof MapType mapType) {
            return new MapType(toWriterType(mapType.getKeyType(), typeOperators), toWriterType(mapType.getValueType(), typeOperators), typeOperators);
        }
        if (type instanceof RowType rowType) {
            return RowType.from(rowType.getFields().stream()
                    .map(field -> new RowType.Field(field.getName(), toWriterType(field.getType(), typeOperators)))
                    .collect(toImmutableList()));
        }
        return type;
    }
}
