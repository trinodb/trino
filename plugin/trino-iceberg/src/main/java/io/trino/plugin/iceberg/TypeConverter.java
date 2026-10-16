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
import io.trino.geospatial.serde.JtsGeometrySerde;
import io.trino.spi.TrinoException;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.BooleanType;
import io.trino.spi.type.DateType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.DoubleType;
import io.trino.spi.type.IntegerType;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RealType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.StandardTypes;
import io.trino.spi.type.TimeType;
import io.trino.spi.type.TimestampType;
import io.trino.spi.type.TimestampWithTimeZoneType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeDescriptor;
import io.trino.spi.type.TypeManager;
import io.trino.spi.type.TypeParameter;
import io.trino.spi.type.UuidType;
import io.trino.spi.type.VarbinaryType;
import io.trino.spi.type.VarcharType;
import org.apache.iceberg.types.EdgeAlgorithm;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.types.Types.GeographyType;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.plugin.iceberg.GeoSpatialUtils.getGeometryType;
import static io.trino.plugin.iceberg.GeoSpatialUtils.getSphericalGeographyType;
import static io.trino.plugin.iceberg.GeoSpatialUtils.isGeometryType;
import static io.trino.plugin.iceberg.GeoSpatialUtils.isSphericalGeographyType;
import static io.trino.spi.StandardErrorCode.DUPLICATE_COLUMN_NAME;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.type.TimeType.TIME_MICROS;
import static io.trino.spi.type.TimestampType.TIMESTAMP_MICROS;
import static io.trino.spi.type.TimestampType.TIMESTAMP_NANOS;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MICROS;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_NANOS;
import static io.trino.spi.type.UuidType.UUID;
import static io.trino.spi.type.VariantType.VARIANT;
import static java.lang.String.format;
import static java.util.Locale.ENGLISH;
import static org.apache.iceberg.types.EdgeAlgorithm.SPHERICAL;

public final class TypeConverter
{
    private static final TypeDescriptor UNKNOWN_TYPE = new TypeDescriptor("unknown");

    private TypeConverter() {}

    public static Type toTrinoType(org.apache.iceberg.types.Type type, TypeManager typeManager)
    {
        return switch (type.typeId()) {
            case BOOLEAN -> BooleanType.BOOLEAN;
            case BINARY, FIXED -> VarbinaryType.VARBINARY;
            case DATE -> DateType.DATE;
            case DECIMAL -> {
                Types.DecimalType decimalType = (Types.DecimalType) type;
                yield DecimalType.createDecimalType(decimalType.precision(), decimalType.scale());
            }
            case DOUBLE -> DoubleType.DOUBLE;
            case LONG -> BigintType.BIGINT;
            case FLOAT -> RealType.REAL;
            case INTEGER -> IntegerType.INTEGER;
            case TIME -> TIME_MICROS;
            case TIMESTAMP -> ((Types.TimestampType) type).shouldAdjustToUTC() ? TIMESTAMP_TZ_MICROS : TIMESTAMP_MICROS;
            case TIMESTAMP_NANO -> ((Types.TimestampNanoType) type).shouldAdjustToUTC() ? TIMESTAMP_TZ_NANOS : TIMESTAMP_NANOS;
            case STRING -> VarcharType.createUnboundedVarcharType();
            case UUID -> UuidType.UUID;
            case LIST -> {
                Types.ListType listType = (Types.ListType) type;
                yield new ArrayType(toTrinoType(listType.elementType(), typeManager));
            }
            case MAP -> {
                Types.MapType mapType = (Types.MapType) type;
                TypeDescriptor keyType = toTrinoType(mapType.keyType(), typeManager).getTypeDescriptor();
                TypeDescriptor valueType = toTrinoType(mapType.valueType(), typeManager).getTypeDescriptor();
                yield typeManager.getParameterizedType(StandardTypes.MAP, ImmutableList.of(TypeParameter.typeParameter(keyType), TypeParameter.typeParameter(valueType)));
            }
            case STRUCT -> {
                List<Types.NestedField> fields = ((Types.StructType) type).fields();
                yield RowType.from(fields.stream()
                        .map(field -> new RowType.Field(Optional.of(field.name()), toTrinoType(field.type(), typeManager)))
                        .collect(toImmutableList()));
            }
            case VARIANT -> VARIANT;
            case GEOMETRY -> {
                Types.GeometryType geometryType = (Types.GeometryType) type;
                String geometryCrs = geometryType.crs();
                if (geometryCrs != null) {
                    try {
                        JtsGeometrySerde.crsToSrid(geometryCrs);
                    }
                    catch (IllegalArgumentException e) {
                        throw new TrinoException(NOT_SUPPORTED, "Unsupported geometry CRS '%s'. Supported values are OGC:CRS84/CRS84 and positive EPSG codes.".formatted(geometryCrs), e);
                    }
                }
                yield getGeometryType(typeManager);
            }
            case GEOGRAPHY -> {
                GeographyType geographyType = (GeographyType) type;
                // Validate WGS84 (OGC:CRS84) with spherical algorithm
                String crs = geographyType.crs();
                // CRS null is treated as WGS84
                if (crs != null && !crs.equalsIgnoreCase("OGC:CRS84") && !crs.equalsIgnoreCase("EPSG:4326")) {
                    throw new TrinoException(NOT_SUPPORTED, "Unsupported geography CRS '%s'. Only WGS84 (OGC:CRS84 or EPSG:4326) is supported.".formatted(crs));
                }
                EdgeAlgorithm algorithm = geographyType.algorithm();
                if (algorithm != null && algorithm != SPHERICAL) {
                    throw new TrinoException(NOT_SUPPORTED, "Unsupported geography algorithm '%s'. Only 'SPHERICAL' is supported.".formatted(algorithm));
                }
                yield getSphericalGeographyType(typeManager);
            }
            case UNKNOWN -> typeManager.getType(UNKNOWN_TYPE);
        };
    }

    public static org.apache.iceberg.types.Type toIcebergTypeForNewColumn(Type type, AtomicInteger nextFieldId)
    {
        return toIcebergTypeInternal(type, Optional.empty(), Optional.of(nextFieldId));
    }

    public static org.apache.iceberg.types.Type toIcebergType(Type type, ColumnIdentity columnIdentity)
    {
        return toIcebergTypeInternal(type, Optional.of(columnIdentity), Optional.empty());
    }

    private static org.apache.iceberg.types.Type toIcebergTypeInternal(Type type, Optional<ColumnIdentity> columnIdentity, Optional<AtomicInteger> nextFieldId)
    {
        if (type instanceof BooleanType) {
            return Types.BooleanType.get();
        }
        if (type instanceof IntegerType) {
            return Types.IntegerType.get();
        }
        if (type instanceof BigintType) {
            return Types.LongType.get();
        }
        if (type instanceof RealType) {
            return Types.FloatType.get();
        }
        if (type instanceof DoubleType) {
            return Types.DoubleType.get();
        }
        if (type instanceof DecimalType decimalType) {
            return fromDecimal(decimalType);
        }
        if (type instanceof VarcharType) {
            return Types.StringType.get();
        }
        if (type instanceof VarbinaryType) {
            return Types.BinaryType.get();
        }
        if (type instanceof DateType) {
            return Types.DateType.get();
        }
        if (type.equals(TIME_MICROS)) {
            return Types.TimeType.get();
        }
        if (type.equals(TIMESTAMP_MICROS)) {
            return Types.TimestampType.withoutZone();
        }
        if (type.equals(TIMESTAMP_TZ_MICROS)) {
            return Types.TimestampType.withZone();
        }
        if (type.equals(TIMESTAMP_NANOS)) {
            return Types.TimestampNanoType.withoutZone();
        }
        if (type.equals(TIMESTAMP_TZ_NANOS)) {
            return Types.TimestampNanoType.withZone();
        }
        if (type.equals(UUID)) {
            return Types.UUIDType.get();
        }
        if (type.equals(VARIANT)) {
            return Types.VariantType.get();
        }
        if (type.getTypeDescriptor().equals(UNKNOWN_TYPE)) {
            return Types.UnknownType.get();
        }
        if (type instanceof RowType rowType) {
            return fromRow(rowType, columnIdentity, nextFieldId);
        }
        if (type instanceof ArrayType arrayType) {
            return fromArray(arrayType, columnIdentity, nextFieldId);
        }
        if (type instanceof MapType mapType) {
            return fromMap(mapType, columnIdentity, nextFieldId);
        }
        if (isGeometryType(type)) {
            // Default to OGC:CRS84 (WGS84)
            return Types.GeometryType.of("OGC:CRS84");
        }
        if (isSphericalGeographyType(type)) {
            // Always WGS84 with spherical algorithm
            return GeographyType.of("OGC:CRS84", SPHERICAL);
        }
        if (type instanceof TimeType timeType) {
            throw new TrinoException(NOT_SUPPORTED, format("Time precision (%s) not supported for Iceberg. Use \"time(6)\" instead.", timeType.getPrecision()));
        }
        if (type instanceof TimestampType timestampType) {
            throw new TrinoException(NOT_SUPPORTED, format("Timestamp precision (%s) not supported for Iceberg. Use \"timestamp(6)\" or \"timestamp(9)\" instead.", timestampType.getPrecision()));
        }
        if (type instanceof TimestampWithTimeZoneType timestampWithTimeZoneType) {
            throw new TrinoException(NOT_SUPPORTED, format("Timestamp precision (%s) not supported for Iceberg. Use \"timestamp(6) with time zone\" or \"timestamp(9) with time zone\" instead.", timestampWithTimeZoneType.getPrecision()));
        }
        throw new TrinoException(NOT_SUPPORTED, "Type not supported for Iceberg: " + type.getDisplayName());
    }

    private static org.apache.iceberg.types.Type fromDecimal(DecimalType type)
    {
        return Types.DecimalType.of(type.getPrecision(), type.getScale());
    }

    private static org.apache.iceberg.types.Type fromRow(RowType type, Optional<ColumnIdentity> columnIdentity, Optional<AtomicInteger> nextFieldId)
    {
        checkExactlyOne(columnIdentity, nextFieldId);

        Set<String> fieldNames = new HashSet<>();
        List<Types.NestedField> fields = new ArrayList<>();
        for (int i = 0; i < type.getFields().size(); i++) {
            int fieldIndex = i;
            Optional<ColumnIdentity> childColumnIdentity = columnIdentity.map(column -> column.getChildren().get(fieldIndex));
            int id = childColumnIdentity
                    .map(ColumnIdentity::getId)
                    .orElseGet(() -> nextFieldId.get().getAndIncrement());

            RowType.Field field = type.getFields().get(fieldIndex);
            String name = field.getName().orElseThrow(() ->
                    new TrinoException(NOT_SUPPORTED, "Row type field does not have a name: " + type.getDisplayName()));
            if (!fieldNames.add(name.toLowerCase(ENGLISH))) {
                throw new TrinoException(DUPLICATE_COLUMN_NAME, "Field name '%s' specified more than once".formatted(name.toLowerCase(ENGLISH)));
            }
            fields.add(Types.NestedField.optional(id, name, toIcebergTypeInternal(field.getType(), childColumnIdentity, nextFieldId)));
        }
        return Types.StructType.of(fields);
    }

    private static org.apache.iceberg.types.Type fromArray(ArrayType type, Optional<ColumnIdentity> columnIdentity, Optional<AtomicInteger> nextFieldId)
    {
        checkExactlyOne(columnIdentity, nextFieldId);
        Optional<ColumnIdentity> childColumnIdentity = columnIdentity.map(identity -> getOnlyElement(identity.getChildren()));
        int id = childColumnIdentity
                .map(ColumnIdentity::getId)
                .orElseGet(() -> nextFieldId.get().getAndIncrement());
        return Types.ListType.ofOptional(id, toIcebergTypeInternal(type.getElementType(), childColumnIdentity, nextFieldId));
    }

    private static org.apache.iceberg.types.Type fromMap(MapType type, Optional<ColumnIdentity> columnIdentity, Optional<AtomicInteger> nextFieldId)
    {
        checkExactlyOne(columnIdentity, nextFieldId);
        Optional<ColumnIdentity> keyColumnIdentity = columnIdentity.map(column -> column.getChildren().get(0));
        Optional<ColumnIdentity> valueColumnIdentity = columnIdentity.map(column -> column.getChildren().get(1));
        int keyId = keyColumnIdentity
                .map(ColumnIdentity::getId)
                .orElseGet(() -> nextFieldId.get().getAndIncrement());
        int valueId = valueColumnIdentity
                .map(ColumnIdentity::getId)
                .orElseGet(() -> nextFieldId.get().getAndIncrement());
        if (type.getKeyType().getTypeDescriptor().equals(UNKNOWN_TYPE)) {
            throw new TrinoException(NOT_SUPPORTED, "Writing unknown type as a map key is not supported");
        }
        return Types.MapType.ofOptional(
                keyId,
                valueId,
                toIcebergTypeInternal(type.getKeyType(), keyColumnIdentity, nextFieldId),
                toIcebergTypeInternal(type.getValueType(), valueColumnIdentity, nextFieldId));
    }

    private static void checkExactlyOne(Optional<ColumnIdentity> columnIdentity, Optional<AtomicInteger> nextFieldId)
    {
        if ((columnIdentity.isPresent() && nextFieldId.isEmpty()) || (columnIdentity.isEmpty() && nextFieldId.isPresent())) {
            return;
        }
        throw new IllegalArgumentException("Either a column identity or nextFieldId is expected");
    }
}
