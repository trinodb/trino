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
import com.google.common.collect.ListMultimap;
import io.airlift.slice.Slice;
import io.trino.parquet.VariantValueField.TypedArrayField;
import io.trino.parquet.VariantValueField.TypedObjectField;
import io.trino.parquet.VariantValueField.TypedPrimitiveField;
import io.trino.parquet.VariantValueField.UntypedField;
import io.trino.spi.block.VariantShreddingSchema.ArraySchema;
import io.trino.spi.block.VariantShreddingSchema.ObjectSchema;
import io.trino.spi.block.VariantShreddingSchema.PrimitiveSchema;
import io.trino.spi.type.FixedWidthType;
import io.trino.spi.type.Int128;
import io.trino.spi.type.Type;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.io.ColumnIO;
import org.apache.parquet.io.GroupColumnIO;
import org.apache.parquet.io.PrimitiveColumnIO;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.DateLogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.DecimalLogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.IntLogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.ListLogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.StringLogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.TimeLogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.TimestampLogicalTypeAnnotation;
import org.apache.parquet.schema.LogicalTypeAnnotation.UUIDLogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;

import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableListMultimap.toImmutableListMultimap;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.parquet.ParquetTypeUtils.getColumnIO;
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
import static io.trino.spi.type.VariantType.VARIANT;
import static java.util.Objects.requireNonNull;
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

    /// Parses the type of a variant column of a file, or returns empty if it is not a valid shredding.
    public static Optional<VariantValueField> parseValueField(ParquetDataSourceId dataSourceId, GroupType variant)
    {
        MessageType schema = new MessageType("schema", variant);
        try {
            return Optional.of(constructVariantField(dataSourceId, VARIANT, getColumnIO(schema, schema).getChild(0)).getValue());
        }
        catch (ParquetCorruptionException _) {
            return Optional.empty();
        }
    }

    /// Returns the type of a variant column without the shredded fields that are not on any of the paths. A path is a list of nested
    /// object field names. The variants that are read with this type have the same value for every path as the whole variants.
    ///
    /// A value on a path can be in the shredded field, or in the untyped value of any object around it, so all of these are kept.
    ///
    /// @param value the fields of the type, from [#parseValueField]
    public static GroupType pruneVariantType(GroupType variant, VariantValueField value, Collection<List<String>> paths)
    {
        checkArgument(!paths.isEmpty(), "paths is empty");
        return pruneFields(variant, value, paths);
    }

    private static GroupType pruneFields(GroupType group, VariantValueField value, Collection<List<String>> paths)
    {
        // A path into a value that is not a shredded object is an error if the value exists, and the error has its type
        if (!(value instanceof TypedObjectField object) || paths.stream().anyMatch(List::isEmpty)) {
            return group;
        }
        ListMultimap<String, List<String>> pathsByField = paths.stream()
                .collect(toImmutableListMultimap(List::getFirst, path -> path.subList(1, path.size())));
        GroupType objectType = group.getType(TYPED_VALUE).asGroupType();
        List<org.apache.parquet.schema.Type> fields = objectType.getFields().stream()
                .filter(field -> pathsByField.containsKey(field.getName()))
                .map(field -> pruneFields(field.asGroupType(), object.field(field.getName()).orElseThrow(), pathsByField.get(field.getName())))
                .collect(toImmutableList());
        if (fields.isEmpty()) {
            // The levels of any column in the object distinguish an object without the field from a value that is not an object
            fields = ImmutableList.of(keepCheapestField(objectType, object));
        }
        return replaceTypedValue(group, objectType.withNewFields(fields));
    }

    private static GroupType keepCheapestField(GroupType objectType, TypedObjectField object)
    {
        GroupType cheapestField = null;
        VariantValueField cheapestValue = null;
        int lowestCost = Integer.MAX_VALUE;
        for (org.apache.parquet.schema.Type field : objectType.getFields()) {
            VariantValueField value = object.field(field.getName()).orElseThrow();
            int cost = estimateCheapestColumnCost(value);
            if (cost < lowestCost) {
                cheapestField = field.asGroupType();
                cheapestValue = value;
                lowestCost = cost;
            }
            if (cost == 0) {
                break;
            }
        }
        return keepCheapestColumn(requireNonNull(cheapestField, "object has no fields"), cheapestValue);
    }

    private static GroupType keepCheapestColumn(GroupType group, VariantValueField value)
    {
        if (value.untypedValue().isPresent()) {
            return group.withNewFields(group.getType(VALUE));
        }
        return switch (value) {
            case UntypedField _, TypedPrimitiveField _ -> group;
            case TypedObjectField object -> {
                GroupType objectType = group.getType(TYPED_VALUE).asGroupType();
                yield replaceTypedValue(group, objectType.withNewFields(keepCheapestField(objectType, object)));
            }
            case TypedArrayField array -> {
                GroupType arrayType = group.getType(TYPED_VALUE).asGroupType();
                GroupType list = arrayType.getType(0).asGroupType();
                yield replaceTypedValue(group, arrayType.withNewFields(list.withNewFields(keepCheapestColumn(list.getType(0).asGroupType(), array.element()))));
            }
        };
    }

    /// Orders the columns that [#keepCheapestColumn] keeps by their likely size.
    private static int estimateCheapestColumnCost(VariantValueField value)
    {
        return switch (value) {
            case UntypedField _ -> 2;
            // The untyped value next to a typed value is normally null
            case VariantValueField _ when value.untypedValue().isPresent() -> 0;
            case TypedPrimitiveField primitive -> primitive.schema().typedValueType() instanceof FixedWidthType ? 1 : 2;
            case TypedObjectField object -> object.fields().stream()
                    .mapToInt(ParquetVariantUtils::estimateCheapestColumnCost)
                    .min()
                    .orElseThrow();
            // A column in an array has a value for every element
            case TypedArrayField _ -> 3;
        };
    }

    private static GroupType replaceTypedValue(GroupType group, GroupType typedValue)
    {
        return group.withNewFields(group.getFields().stream()
                .map(field -> field.getName().equals(TYPED_VALUE) ? typedValue : field)
                .collect(toImmutableList()));
    }

    /// Finds the column that holds the values of the path that have the type of the shredded field.
    ///
    /// @param value the fields of the variant, from [#parseValueField]
    public static Optional<ShreddedColumn> findShreddedColumn(VariantValueField value, List<String> path)
    {
        ImmutableList.Builder<ColumnDescriptor> untypedValues = ImmutableList.builder();
        for (String fieldName : path) {
            value.untypedValue().map(PrimitiveField::getDescriptor).ifPresent(untypedValues::add);
            if (!(value instanceof TypedObjectField object) || object.field(fieldName).isEmpty()) {
                return Optional.empty();
            }
            value = object.field(fieldName).orElseThrow();
        }
        if (!(value instanceof TypedPrimitiveField field)) {
            return Optional.empty();
        }
        field.untypedValue().map(PrimitiveField::getDescriptor).ifPresent(untypedValues::add);
        return Optional.of(new ShreddedColumn(field.typedValue().getDescriptor(), field.schema().typedValueType(), untypedValues.build()));
    }

    /// @param column the typed value column of the field
    /// @param type the type of the field, which can be narrower than the type that Parquet stores
    /// @param untypedValues the columns that hold the other values of the path. A value that does not have the type of the field is
    ///         in the untyped value of the field, and if an object around the field is not shredded, it is in the untyped value of the object.
    public record ShreddedColumn(ColumnDescriptor column, Type type, List<ColumnDescriptor> untypedValues)
    {
        public ShreddedColumn
        {
            requireNonNull(column, "column is null");
            requireNonNull(type, "type is null");
            untypedValues = ImmutableList.copyOf(untypedValues);
        }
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
