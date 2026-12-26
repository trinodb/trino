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
package io.trino.parquet.reader;

import com.google.common.collect.ImmutableList;
import io.trino.spi.block.Block;
import io.trino.spi.block.ShreddedVariantNode;
import io.trino.spi.block.ShreddedVariantNode.ArrayNode;
import io.trino.spi.block.ShreddedVariantNode.ObjectNode;
import io.trino.spi.block.ShreddedVariantNode.PrimitiveNode;
import io.trino.spi.block.ShreddedVariantNode.UntypedNode;
import io.trino.spi.block.VariantBlock;
import io.trino.spi.block.VariantShreddingSchema;
import io.trino.spi.block.VariantShreddingSchema.ArraySchema;
import io.trino.spi.block.VariantShreddingSchema.ObjectSchema;
import io.trino.spi.block.VariantShreddingSchema.PrimitiveSchema;
import io.trino.spi.block.VariantShreddingSchema.UntypedSchema;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.LongTimestamp;
import io.trino.spi.type.LongTimestampWithTimeZone;
import io.trino.spi.type.SqlDecimal;
import io.trino.spi.type.Type;
import io.trino.spi.variant.Header;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.io.LocalOutputFile;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;
import org.apache.parquet.schema.Type.Repetition;
import org.apache.parquet.schema.Types;

import java.io.IOException;
import java.math.BigInteger;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.function.ObjIntConsumer;

import static com.google.common.base.Verify.verify;
import static io.trino.parquet.ParquetTypeUtils.paddingBigInteger;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TimeType.TIME_MICROS;
import static io.trino.spi.type.TimestampType.TIMESTAMP_MICROS;
import static io.trino.spi.type.TimestampType.TIMESTAMP_NANOS;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MICROS;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_NANOS;
import static io.trino.spi.type.Timestamps.MICROSECONDS_PER_MILLISECOND;
import static io.trino.spi.type.Timestamps.NANOSECONDS_PER_MICROSECOND;
import static io.trino.spi.type.Timestamps.NANOSECONDS_PER_MILLISECOND;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_MICROSECOND;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_NANOSECOND;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.UuidType.UUID;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.lang.Float.intBitsToFloat;
import static java.lang.Math.toIntExact;
import static org.apache.parquet.hadoop.ParquetFileWriter.Mode.OVERWRITE;
import static org.apache.parquet.schema.LogicalTypeAnnotation.TimeUnit.MICROS;
import static org.apache.parquet.schema.LogicalTypeAnnotation.TimeUnit.NANOS;
import static org.apache.parquet.schema.LogicalTypeAnnotation.dateType;
import static org.apache.parquet.schema.LogicalTypeAnnotation.decimalType;
import static org.apache.parquet.schema.LogicalTypeAnnotation.intType;
import static org.apache.parquet.schema.LogicalTypeAnnotation.listType;
import static org.apache.parquet.schema.LogicalTypeAnnotation.stringType;
import static org.apache.parquet.schema.LogicalTypeAnnotation.timeType;
import static org.apache.parquet.schema.LogicalTypeAnnotation.timestampType;
import static org.apache.parquet.schema.LogicalTypeAnnotation.uuidType;
import static org.apache.parquet.schema.LogicalTypeAnnotation.variantType;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BINARY;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.FLOAT;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT32;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT64;
import static org.apache.parquet.schema.Type.Repetition.OPTIONAL;
import static org.apache.parquet.schema.Type.Repetition.REQUIRED;

/// Converts shredded variants to the records that the Parquet library writes, because Trino does not write shredded variants.
final class ShreddedVariantGroups
{
    private static final int DECIMAL_LENGTH = 16;

    private ShreddedVariantGroups() {}

    /// Returns the type of a variant column. The specification leaves the order of the columns, and the physical type of
    /// decimals to the writer, and some writers make the fields of objects optional, so all of these are random.
    public static GroupType toParquetType(String name, Repetition repetition, VariantShreddingSchema schema, Random random)
    {
        List<org.apache.parquet.schema.Type> columns = new ArrayList<>(valueColumns(schema, random));
        columns.add(Types.required(BINARY).named("metadata"));
        Collections.shuffle(columns, random);
        return Types.buildGroup(repetition)
                .as(variantType(Header.VERSION))
                .addFields(columns.toArray(org.apache.parquet.schema.Type[]::new))
                .named(name);
    }

    private static List<org.apache.parquet.schema.Type> valueColumns(VariantShreddingSchema schema, Random random)
    {
        ImmutableList.Builder<org.apache.parquet.schema.Type> columns = ImmutableList.builder();
        if (schema.hasUntypedValue()) {
            columns.add(Types.optional(BINARY).named("value"));
        }
        switch (schema) {
            case UntypedSchema _ -> {}
            case PrimitiveSchema(Type type, _) -> columns.add(toPrimitiveType(type, random));
            case ObjectSchema objectSchema -> {
                List<org.apache.parquet.schema.Type> fields = new ArrayList<>();
                for (ObjectSchema.Field field : objectSchema.fields()) {
                    fields.add(valueGroup(field.name().toStringUtf8(), random.nextInt(4) == 0 ? OPTIONAL : REQUIRED, field.schema(), random));
                }
                Collections.shuffle(fields, random);
                columns.add(new GroupType(OPTIONAL, "typed_value", fields));
            }
            case ArraySchema(VariantShreddingSchema elementSchema, _) -> columns.add(Types.optionalGroup().as(listType())
                    .repeatedGroup()
                    .addField(valueGroup("element", REQUIRED, elementSchema, random))
                    .named("list")
                    .named("typed_value"));
        }
        return columns.build();
    }

    private static GroupType valueGroup(String name, Repetition repetition, VariantShreddingSchema schema, Random random)
    {
        List<org.apache.parquet.schema.Type> columns = new ArrayList<>(valueColumns(schema, random));
        Collections.shuffle(columns, random);
        return new GroupType(repetition, name, columns);
    }

    private static PrimitiveType toPrimitiveType(Type type, Random random)
    {
        return switch (type) {
            case Type _ when type == BOOLEAN -> typedValue(PrimitiveTypeName.BOOLEAN, null);
            case Type _ when type == TINYINT -> typedValue(INT32, intType(8, true));
            case Type _ when type == SMALLINT -> typedValue(INT32, intType(16, true));
            case Type _ when type == INTEGER -> typedValue(INT32, null);
            case Type _ when type == BIGINT -> typedValue(INT64, null);
            case Type _ when type == REAL -> typedValue(FLOAT, null);
            case Type _ when type == DOUBLE -> typedValue(PrimitiveTypeName.DOUBLE, null);
            case Type _ when type == DATE -> typedValue(INT32, dateType());
            case Type _ when type == TIME_MICROS -> typedValue(INT64, timeType(false, MICROS));
            case Type _ when type == TIMESTAMP_MICROS -> typedValue(INT64, timestampType(false, MICROS));
            case Type _ when type == TIMESTAMP_NANOS -> typedValue(INT64, timestampType(false, NANOS));
            case Type _ when type == TIMESTAMP_TZ_MICROS -> typedValue(INT64, timestampType(true, MICROS));
            case Type _ when type == TIMESTAMP_TZ_NANOS -> typedValue(INT64, timestampType(true, NANOS));
            case Type _ when type == VARCHAR -> typedValue(BINARY, stringType());
            case Type _ when type == VARBINARY -> typedValue(BINARY, null);
            case Type _ when type == UUID -> Types.optional(FIXED_LEN_BYTE_ARRAY).length(16).as(uuidType()).named("typed_value");
            case DecimalType decimalType -> {
                LogicalTypeAnnotation annotation = decimalType(decimalType.getScale(), decimalType.getPrecision());
                if (decimalType.isShort() && random.nextBoolean()) {
                    yield typedValue(decimalType.getPrecision() <= 9 ? INT32 : INT64, annotation);
                }
                if (random.nextBoolean()) {
                    yield typedValue(BINARY, annotation);
                }
                yield Types.optional(FIXED_LEN_BYTE_ARRAY).length(DECIMAL_LENGTH).as(annotation).named("typed_value");
            }
            default -> throw new IllegalArgumentException("Unsupported type: " + type);
        };
    }

    private static PrimitiveType typedValue(PrimitiveTypeName primitiveType, LogicalTypeAnnotation annotation)
    {
        return Types.optional(primitiveType).as(annotation).named("typed_value");
    }

    /// Writes a file with the block as its only column.
    public static void writeFile(Path file, MessageType schema, VariantBlock block)
            throws IOException
    {
        writeFile(ExampleParquetWriter.builder(new LocalOutputFile(file)), schema, block.getPositionCount(), (group, row) -> {
            if (!block.isNull(row)) {
                writeVariant(group.addGroup(0), block, row);
            }
        });
    }

    public static void writeFile(ExampleParquetWriter.Builder builder, MessageType schema, int rowCount, ObjIntConsumer<Group> rowWriter)
            throws IOException
    {
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);
        try (ParquetWriter<Group> writer = builder.withType(schema).withWriteMode(OVERWRITE).build()) {
            for (int row = 0; row < rowCount; row++) {
                Group group = factory.newGroup();
                rowWriter.accept(group, row);
                writer.write(group);
            }
        }
    }

    /// Adds the columns of a variant that is not null to the group of the variant.
    public static void writeVariant(Group group, VariantBlock block, int position)
    {
        verify(!block.isNull(position), "Null variant");
        group.append("metadata", toBinary(VARBINARY, block.getShreddedMetadata(), position));
        writeValue(group, block.getShreddingSchema(), block.getShreddedRoot(), position);
    }

    private static void writeValue(Group group, VariantShreddingSchema schema, ShreddedVariantNode node, int position)
    {
        Block untypedValues = node.getUntypedValues();
        if (untypedValues != null && !untypedValues.isNull(position)) {
            group.append("value", toBinary(VARBINARY, untypedValues, position));
        }
        if (!node.hasTypedValue(position)) {
            return;
        }
        switch (node) {
            case UntypedNode _ -> {}
            case PrimitiveNode primitiveNode -> writePrimitive(group, ((PrimitiveSchema) schema).typedValueType(), primitiveNode.getTypedValues(), position);
            case ObjectNode objectNode -> {
                Group object = group.addGroup("typed_value");
                List<ObjectSchema.Field> fields = ((ObjectSchema) schema).fields();
                for (int i = 0; i < fields.size(); i++) {
                    ObjectSchema.Field field = fields.get(i);
                    ShreddedVariantNode fieldNode = objectNode.getFieldNode(i);
                    String name = field.name().toStringUtf8();
                    if (object.getType().getType(name).isRepetition(REQUIRED) ||
                            fieldNode.hasTypedValue(position) ||
                            (fieldNode.getUntypedValues() != null && !fieldNode.getUntypedValues().isNull(position))) {
                        writeValue(object.addGroup(name), field.schema(), fieldNode, position);
                    }
                }
            }
            case ArrayNode arrayNode -> {
                Group array = group.addGroup("typed_value");
                for (int element = arrayNode.getRawOffsets()[position]; element < arrayNode.getRawOffsets()[position + 1]; element++) {
                    writeValue(array.addGroup("list").addGroup("element"), ((ArraySchema) schema).elementSchema(), arrayNode.getElementNode(), element);
                }
            }
        }
    }

    private static void writePrimitive(Group group, Type type, Block block, int position)
    {
        String name = "typed_value";
        switch (type) {
            case Type _ when type == BOOLEAN -> group.append(name, BOOLEAN.getBoolean(block, position));
            case Type _ when type == TINYINT || type == SMALLINT || type == INTEGER || type == DATE -> group.append(name, toIntExact(type.getLong(block, position)));
            case Type _ when type == BIGINT || type == TIMESTAMP_MICROS -> group.append(name, type.getLong(block, position));
            case Type _ when type == REAL -> group.append(name, intBitsToFloat(toIntExact(REAL.getLong(block, position))));
            case Type _ when type == DOUBLE -> group.append(name, DOUBLE.getDouble(block, position));
            case Type _ when type == TIME_MICROS -> group.append(name, TIME_MICROS.getLong(block, position) / PICOSECONDS_PER_MICROSECOND);
            case Type _ when type == TIMESTAMP_NANOS -> {
                LongTimestamp timestamp = (LongTimestamp) TIMESTAMP_NANOS.getObject(block, position);
                group.append(name, timestamp.getEpochMicros() * NANOSECONDS_PER_MICROSECOND + timestamp.getPicosOfMicro() / PICOSECONDS_PER_NANOSECOND);
            }
            case Type _ when type == TIMESTAMP_TZ_MICROS -> {
                LongTimestampWithTimeZone timestamp = (LongTimestampWithTimeZone) TIMESTAMP_TZ_MICROS.getObject(block, position);
                group.append(name, timestamp.getEpochMillis() * MICROSECONDS_PER_MILLISECOND + timestamp.getPicosOfMilli() / PICOSECONDS_PER_MICROSECOND);
            }
            case Type _ when type == TIMESTAMP_TZ_NANOS -> {
                LongTimestampWithTimeZone timestamp = (LongTimestampWithTimeZone) TIMESTAMP_TZ_NANOS.getObject(block, position);
                group.append(name, timestamp.getEpochMillis() * NANOSECONDS_PER_MILLISECOND + timestamp.getPicosOfMilli() / PICOSECONDS_PER_NANOSECOND);
            }
            case Type _ when type == VARCHAR || type == VARBINARY || type == UUID -> group.append(name, toBinary(type, block, position));
            case DecimalType decimalType -> {
                BigInteger unscaledValue = ((SqlDecimal) decimalType.getObjectValue(block, position)).getUnscaledValue();
                switch (group.getType().getType(name).asPrimitiveType().getPrimitiveTypeName()) {
                    case INT32 -> group.append(name, unscaledValue.intValueExact());
                    case INT64 -> group.append(name, unscaledValue.longValueExact());
                    case BINARY -> group.append(name, Binary.fromConstantByteArray(unscaledValue.toByteArray()));
                    case FIXED_LEN_BYTE_ARRAY -> group.append(name, Binary.fromConstantByteArray(paddingBigInteger(unscaledValue, DECIMAL_LENGTH)));
                    case BOOLEAN, FLOAT, DOUBLE, INT96 -> throw new IllegalArgumentException("Unsupported decimal: " + group.getType());
                }
            }
            default -> throw new IllegalArgumentException("Unsupported type: " + type);
        }
    }

    private static Binary toBinary(Type type, Block block, int position)
    {
        return Binary.fromConstantByteArray(type.getSlice(block, position).getBytes());
    }
}
