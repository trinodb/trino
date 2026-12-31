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
package io.trino.parquet.writer;

import com.google.common.collect.ImmutableList;
import io.airlift.slice.Slice;
import io.trino.parquet.ParquetCorruptionException;
import io.trino.parquet.ParquetDataSourceId;
import io.trino.spi.block.VariantShreddingSchema;
import io.trino.spi.block.VariantShreddingSchema.ArraySchema;
import io.trino.spi.block.VariantShreddingSchema.ObjectSchema;
import io.trino.spi.block.VariantShreddingSchema.PrimitiveSchema;
import io.trino.spi.block.VariantShreddingSchema.UntypedSchema;
import io.trino.spi.type.TimeType;
import io.trino.spi.type.UuidType;
import org.apache.parquet.io.ColumnIO;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.Type;
import org.apache.parquet.schema.Types;

import java.util.List;
import java.util.Optional;

import static com.google.common.base.Preconditions.checkArgument;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.parquet.ParquetTypeUtils.getColumnIO;
import static io.trino.parquet.ParquetVariantUtils.constructVariantField;
import static io.trino.spi.type.VariantType.VARIANT;
import static org.apache.parquet.schema.LogicalTypeAnnotation.TimeUnit.MICROS;
import static org.apache.parquet.schema.LogicalTypeAnnotation.timeType;
import static org.apache.parquet.schema.LogicalTypeAnnotation.uuidType;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BINARY;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT64;
import static org.apache.parquet.schema.Type.Repetition.OPTIONAL;
import static org.apache.parquet.schema.Type.Repetition.REQUIRED;

/// Converts between a shredding schema and the Parquet type of the variant column, following the
/// [Variant shredding specification](https://github.com/apache/parquet-format/blob/master/VariantShredding.md).
public final class ShreddedVariantSchemaConverter
{
    private static final String METADATA = "metadata";
    private static final String VALUE = "value";
    private static final String TYPED_VALUE = "typed_value";

    private ShreddedVariantSchemaConverter() {}

    /// Returns the type of the variant column when it is written with the shredding schema. The result keeps the name,
    /// repetition, and field id of the given type, and the shredded columns do not have a field id.
    ///
    /// Every typed value gets an untyped value next to it, whether or not the schema has one. The type of a file is fixed
    /// before all rows are known, and a later row may have a value of another type.
    public static GroupType shredVariantType(GroupType variant, VariantShreddingSchema schema)
    {
        checkArgument(!(schema instanceof UntypedSchema), "The root of a shredded variant must have typed values");
        return variant.withNewFields(ImmutableList.<Type>builder()
                .add(Types.required(BINARY).named(METADATA))
                .addAll(toValueColumns(schema))
                .build());
    }

    static boolean isShredded(GroupType variant)
    {
        return variant.containsField(TYPED_VALUE);
    }

    /// Returns the shredding schema of a variant column that Trino writes, or empty if the column is not shredded.
    static Optional<VariantShreddingSchema> findShreddingSchema(GroupType variant)
    {
        if (!isShredded(variant)) {
            return Optional.empty();
        }
        MessageType messageType = new MessageType("variant", variant);
        VariantShreddingSchema schema;
        try {
            ColumnIO columnIO = getColumnIO(messageType, messageType).getChild(0);
            schema = constructVariantField(new ParquetDataSourceId("variant"), VARIANT, columnIO).getValue().schema();
        }
        catch (ParquetCorruptionException e) {
            throw new IllegalArgumentException("Invalid shredded variant: " + variant, e);
        }
        // Everything else that can be read, such as a decimal stored as binary, is not needed for writing
        checkArgument(shredVariantType(variant, schema).equals(variant), "Unsupported shredded variant: %s", variant);
        return Optional.of(schema);
    }

    private static List<Type> toValueColumns(VariantShreddingSchema schema)
    {
        Type untypedValue = Types.optional(BINARY).named(VALUE);
        return switch (schema) {
            case UntypedSchema _ -> ImmutableList.of(untypedValue);
            case PrimitiveSchema(io.trino.spi.type.Type type, _) -> ImmutableList.of(untypedValue, toParquetType(type));
            case ObjectSchema objectSchema -> {
                checkArgument(!objectSchema.fields().isEmpty(), "The typed columns of an object must have a field");
                yield ImmutableList.of(
                        untypedValue,
                        new GroupType(OPTIONAL, TYPED_VALUE, objectSchema.fields().stream()
                                .<Type>map(field -> new GroupType(REQUIRED, toColumnName(field.name()), toValueColumns(field.schema())))
                                .toList()));
            }
            case ArraySchema(VariantShreddingSchema elementSchema, _) -> ImmutableList.of(
                    untypedValue,
                    Types.optionalList()
                            .element(new GroupType(REQUIRED, "element", toValueColumns(elementSchema)))
                            .named(TYPED_VALUE));
        };
    }

    private static String toColumnName(Slice fieldName)
    {
        String columnName = fieldName.toStringUtf8();
        checkArgument(utf8Slice(columnName).equals(fieldName), "Field name is not valid UTF-8: %s", columnName);
        return columnName;
    }

    /// Returns the type that the Parquet reader converts back to the given type.
    private static Type toParquetType(io.trino.spi.type.Type type)
    {
        return switch (type) {
            case TimeType _ -> Types.optional(INT64).as(timeType(false, MICROS)).named(TYPED_VALUE);
            case UuidType _ -> Types.optional(FIXED_LEN_BYTE_ARRAY).length(16).as(uuidType()).named(TYPED_VALUE);
            default -> new ParquetSchemaConverter(ImmutableList.of(type), ImmutableList.of(TYPED_VALUE), false, false).getMessageType().getType(0);
        };
    }
}
