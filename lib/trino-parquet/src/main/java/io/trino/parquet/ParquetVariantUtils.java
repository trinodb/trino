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
package io.trino.parquet;

import com.google.common.collect.ImmutableList;
import io.airlift.slice.Slice;
import io.trino.parquet.VariantValueField.TypedArrayField;
import io.trino.parquet.VariantValueField.TypedObjectField;
import io.trino.parquet.VariantValueField.TypedPrimitiveField;
import io.trino.parquet.VariantValueField.UntypedField;
import io.trino.spi.block.VariantShreddingSchema.ArraySchema;
import io.trino.spi.block.VariantShreddingSchema.ObjectSchema;
import io.trino.spi.block.VariantShreddingSchema.PrimitiveSchema;
import io.trino.spi.type.Int128;
import io.trino.spi.type.Type;
import org.apache.parquet.io.ColumnIO;
import org.apache.parquet.io.GroupColumnIO;
import org.apache.parquet.io.PrimitiveColumnIO;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.DateLogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.DecimalLogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.IntLogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.ListLogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.StringLogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.TimeLogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.TimestampLogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.UUIDLogicalTypeAnnotation;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;

import java.util.HashSet;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.parquet.ParquetValidationUtils.validateParquet;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.Decimals.MAX_PRECISION;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TimeType.TIME_MICROS;
import static io.trino.spi.type.TimestampType.TIMESTAMP_MICROS;
import static io.trino.spi.type.TimestampType.TIMESTAMP_NANOS;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MICROS;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_NANOS;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.UuidType.UUID;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BINARY;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY;
import static org.apache.parquet.schema.Type.Repetition.OPTIONAL;
import static org.apache.parquet.schema.Type.Repetition.REPEATED;

/// Converts the Parquet schema of a variant column to the fields to read, following the
/// [Variant shredding specification](https://github.com/apache/parquet-format/blob/master/VariantShredding.md).
///
/// The names and types must follow the specification, because anything else could be a value that would be lost. The
/// repetition of a group or column is taken from the file, because some writers mark object fields as optional.
public final class ParquetVariantUtils
{
    private static final String METADATA = "metadata";
    private static final String VALUE = "value";
    private static final String TYPED_VALUE = "typed_value";

    private ParquetVariantUtils() {}

    public static VariantField constructVariantField(ParquetDataSourceId dataSourceId, Type type, ColumnIO columnIO)
            throws ParquetCorruptionException
    {
        GroupColumnIO variant = toGroup(dataSourceId, columnIO);
        Optional<PrimitiveField> metadata = constructBinaryField(dataSourceId, variant, METADATA);
        validateParquet(metadata.isPresent(), dataSourceId, "Variant column %s does not have a metadata column", columnName(variant));
        return new VariantField(
                type,
                variant.getRepetitionLevel(),
                variant.getDefinitionLevel(),
                variant.getType().getRepetition() != OPTIONAL,
                metadata.orElseThrow(),
                constructValueField(dataSourceId, variant, true));
    }

    private static VariantValueField constructValueField(ParquetDataSourceId dataSourceId, GroupColumnIO group, boolean root)
            throws ParquetCorruptionException
    {
        Set<String> names = new HashSet<>();
        for (int i = 0; i < group.getChildrenCount(); i++) {
            String name = group.getChild(i).getName();
            validateParquet(
                    name.equals(VALUE) || name.equals(TYPED_VALUE) || (root && name.equals(METADATA)),
                    dataSourceId,
                    "Unexpected column %s in a variant",
                    columnName(group.getChild(i)));
            validateParquet(names.add(name), dataSourceId, "Variant column %s is duplicated", columnName(group.getChild(i)));
        }

        Optional<PrimitiveField> untypedValue = constructBinaryField(dataSourceId, group, VALUE);
        ColumnIO typedValue = group.getChild(TYPED_VALUE);
        if (typedValue == null) {
            validateParquet(untypedValue.isPresent(), dataSourceId, "Variant column %s has neither a value nor a typed_value column", columnName(group));
            return new UntypedField(untypedValue.orElseThrow());
        }

        validateNotRepeated(dataSourceId, typedValue);
        if (typedValue instanceof PrimitiveColumnIO primitive) {
            Optional<Type> type = toTrinoType(primitive.getType().asPrimitiveType());
            validateParquet(type.isPresent(), dataSourceId, "Variant column %s has a type that is not allowed for shredded values: %s", columnName(primitive), primitive.getType());
            return new TypedPrimitiveField(
                    new PrimitiveSchema(type.orElseThrow(), untypedValue.isPresent()),
                    untypedValue,
                    constructPrimitiveField(type.orElseThrow(), primitive));
        }

        GroupColumnIO typedGroup = toGroup(dataSourceId, typedValue);
        LogicalTypeAnnotation annotation = typedGroup.getType().getLogicalTypeAnnotation();
        if (annotation instanceof ListLogicalTypeAnnotation) {
            return constructArrayField(dataSourceId, untypedValue, typedGroup);
        }
        validateParquet(annotation == null, dataSourceId, "Variant column %s has a type that is not allowed for shredded values: %s", columnName(typedGroup), annotation);
        return constructObjectField(dataSourceId, untypedValue, typedGroup);
    }

    private static TypedObjectField constructObjectField(ParquetDataSourceId dataSourceId, Optional<PrimitiveField> untypedValue, GroupColumnIO object)
            throws ParquetCorruptionException
    {
        validateParquet(object.getChildrenCount() > 0, dataSourceId, "Variant column %s does not have any fields", columnName(object));

        // ObjectSchema has the same order
        TreeMap<Slice, VariantValueField> fields = new TreeMap<>();
        for (int i = 0; i < object.getChildrenCount(); i++) {
            ColumnIO field = object.getChild(i);
            validateNotRepeated(dataSourceId, field);
            VariantValueField existing = fields.put(utf8Slice(field.getName()), constructValueField(dataSourceId, toGroup(dataSourceId, field), false));
            validateParquet(existing == null, dataSourceId, "Variant column %s is duplicated", columnName(field));
        }

        ObjectSchema schema = new ObjectSchema(
                fields.entrySet().stream()
                        .map(entry -> new ObjectSchema.Field(entry.getKey(), entry.getValue().schema()))
                        .collect(toImmutableList()),
                untypedValue.isPresent());
        return new TypedObjectField(schema, untypedValue, object.getDefinitionLevel(), ImmutableList.copyOf(fields.values()));
    }

    private static TypedArrayField constructArrayField(ParquetDataSourceId dataSourceId, Optional<PrimitiveField> untypedValue, GroupColumnIO array)
            throws ParquetCorruptionException
    {
        // Only the three level list is allowed, so the backward compatibility rules for lists do not apply
        GroupColumnIO list = toGroup(dataSourceId, getOnlyChild(dataSourceId, array));
        validateParquet(list.getType().isRepetition(REPEATED), dataSourceId, "Variant column %s must be repeated", columnName(list));
        ColumnIO element = getOnlyChild(dataSourceId, list);
        validateNotRepeated(dataSourceId, element);

        VariantValueField elementField = constructValueField(dataSourceId, toGroup(dataSourceId, element), false);
        return new TypedArrayField(
                new ArraySchema(elementField.schema(), untypedValue.isPresent()),
                untypedValue,
                array.getDefinitionLevel(),
                list.getDefinitionLevel(),
                elementField);
    }

    private static Optional<PrimitiveField> constructBinaryField(ParquetDataSourceId dataSourceId, GroupColumnIO group, String name)
            throws ParquetCorruptionException
    {
        ColumnIO columnIO = group.getChild(name);
        if (columnIO == null) {
            return Optional.empty();
        }
        validateNotRepeated(dataSourceId, columnIO);
        if (!(columnIO instanceof PrimitiveColumnIO primitive) || primitive.getType().asPrimitiveType().getPrimitiveTypeName() != BINARY) {
            throw new ParquetCorruptionException(dataSourceId, "Variant column %s must be binary: %s", columnName(columnIO), columnIO.getType());
        }
        validateParquet(primitive.getType().getLogicalTypeAnnotation() == null, dataSourceId, "Variant column %s must not have a logical type: %s", columnName(primitive), primitive.getType());
        return Optional.of(constructPrimitiveField(VARBINARY, primitive));
    }

    private static PrimitiveField constructPrimitiveField(Type type, PrimitiveColumnIO columnIO)
    {
        return new PrimitiveField(type, columnIO.getType().getRepetition() != OPTIONAL, columnIO.getColumnDescriptor(), columnIO.getId());
    }

    private static GroupColumnIO toGroup(ParquetDataSourceId dataSourceId, ColumnIO columnIO)
            throws ParquetCorruptionException
    {
        if (columnIO instanceof GroupColumnIO group) {
            return group;
        }
        throw new ParquetCorruptionException(dataSourceId, "Variant column %s must be a group: %s", columnName(columnIO), columnIO.getType());
    }

    private static ColumnIO getOnlyChild(ParquetDataSourceId dataSourceId, GroupColumnIO group)
            throws ParquetCorruptionException
    {
        validateParquet(group.getChildrenCount() == 1, dataSourceId, "Variant column %s must have exactly one child: %s", columnName(group), group.getType());
        return group.getChild(0);
    }

    private static void validateNotRepeated(ParquetDataSourceId dataSourceId, ColumnIO columnIO)
            throws ParquetCorruptionException
    {
        validateParquet(!columnIO.getType().isRepetition(REPEATED), dataSourceId, "Variant column %s must not be repeated", columnName(columnIO));
    }

    private static String columnName(ColumnIO columnIO)
    {
        return String.join(".", columnIO.getFieldPath());
    }

    /// Returns the type for a shredded primitive value, or empty if the specification does not allow the Parquet type. The
    /// Parquet library already rejects a logical type on the wrong physical type, and a decimal that does not fit it, but it
    /// allows a decimal in a fixed length column that is longer than any decimal.
    private static Optional<Type> toTrinoType(PrimitiveType type)
    {
        LogicalTypeAnnotation annotation = type.getLogicalTypeAnnotation();
        PrimitiveTypeName primitiveType = type.getPrimitiveTypeName();
        return switch (annotation) {
            case null -> switch (primitiveType) {
                case BOOLEAN -> Optional.of(BOOLEAN);
                case INT32 -> Optional.of(INTEGER);
                case INT64 -> Optional.of(BIGINT);
                case FLOAT -> Optional.of(REAL);
                case DOUBLE -> Optional.of(DOUBLE);
                case BINARY -> Optional.of(VARBINARY);
                case FIXED_LEN_BYTE_ARRAY, INT96 -> Optional.empty();
            };
            // INT(32, true) and INT(64, true) are explicit forms of a plain INT32 and INT64, and some writers use them
            case IntLogicalTypeAnnotation integer when integer.isSigned() -> switch (integer.getBitWidth()) {
                case 8 -> Optional.of(TINYINT);
                case 16 -> Optional.of(SMALLINT);
                case 32 -> Optional.of(INTEGER);
                case 64 -> Optional.of(BIGINT);
                default -> Optional.empty();
            };
            case DecimalLogicalTypeAnnotation _ when primitiveType == FIXED_LEN_BYTE_ARRAY && type.getTypeLength() > Int128.SIZE -> Optional.empty();
            case DecimalLogicalTypeAnnotation decimal when decimal.getPrecision() <= MAX_PRECISION -> Optional.of(createDecimalType(decimal.getPrecision(), decimal.getScale()));
            case DateLogicalTypeAnnotation _ -> Optional.of(DATE);
            case TimeLogicalTypeAnnotation time when !time.isAdjustedToUTC() -> switch (time.getUnit()) {
                case MICROS -> Optional.of(TIME_MICROS);
                case MILLIS, NANOS -> Optional.empty();
            };
            case TimestampLogicalTypeAnnotation timestamp -> switch (timestamp.getUnit()) {
                case MICROS -> Optional.of(timestamp.isAdjustedToUTC() ? TIMESTAMP_TZ_MICROS : TIMESTAMP_MICROS);
                case NANOS -> Optional.of(timestamp.isAdjustedToUTC() ? TIMESTAMP_TZ_NANOS : TIMESTAMP_NANOS);
                case MILLIS -> Optional.empty();
            };
            case StringLogicalTypeAnnotation _ -> Optional.of(VARCHAR);
            case UUIDLogicalTypeAnnotation _ -> Optional.of(UUID);
            default -> Optional.empty();
        };
    }
}
