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
package io.trino.decoder.protobuf;

import com.google.protobuf.ByteString;
import com.google.protobuf.Descriptors.EnumValueDescriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import com.google.protobuf.util.JsonFormat;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.decoder.FieldValueProvider;
import io.trino.json.Json;
import io.trino.json.JsonItems;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.MapBlockBuilder;
import io.trino.spi.block.RowBlockBuilder;
import io.trino.spi.block.SqlMap;
import io.trino.spi.block.SqlRow;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.BooleanType;
import io.trino.spi.type.DoubleType;
import io.trino.spi.type.IntegerType;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RealType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.RowType.Field;
import io.trino.spi.type.SmallintType;
import io.trino.spi.type.TimestampType;
import io.trino.spi.type.TinyintType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeDescriptor;
import io.trino.spi.type.TypeManager;
import io.trino.spi.type.VarbinaryType;
import io.trino.spi.type.VarcharType;
import jakarta.annotation.Nullable;

import java.util.Collection;
import java.util.List;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.decoder.DecoderErrorCode.DECODER_CONVERSION_NOT_SUPPORTED;
import static io.trino.decoder.protobuf.ProtobufUtils.isJsonMessageType;
import static io.trino.decoder.protobuf.ProtobufUtils.isUnsetJsonField;
import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static io.trino.spi.block.MapValueBuilder.buildMapValue;
import static io.trino.spi.block.RowValueBuilder.buildRowValue;
import static io.trino.spi.type.StandardTypes.JSON;
import static io.trino.spi.type.TimestampType.MAX_SHORT_PRECISION;
import static io.trino.spi.type.Timestamps.MICROSECONDS_PER_SECOND;
import static io.trino.spi.type.Timestamps.NANOSECONDS_PER_MICROSECOND;
import static io.trino.spi.type.Timestamps.round;
import static io.trino.spi.type.Timestamps.roundDiv;
import static io.trino.spi.type.Varchars.truncateToLength;
import static java.lang.Float.floatToIntBits;
import static java.lang.String.format;
import static java.util.Objects.requireNonNull;

public class ProtobufValueProvider
        extends FieldValueProvider
{
    // Trino JSON types are expected to be sorted by key
    private static final JsonFormat.Printer JSON_PRINTER = JsonFormat.printer()
            .omittingInsignificantWhitespace()
            .sortingMapKeys();

    @Nullable
    private final Object value;
    private final Type columnType;
    private final String columnName;
    private final Type jsonType;

    public ProtobufValueProvider(@Nullable Object value, Type columnType, String columnName, TypeManager typeManager)
    {
        this.value = value;
        this.columnType = requireNonNull(columnType, "columnType is null");
        this.columnName = requireNonNull(columnName, "columnName is null");
        this.jsonType = typeManager.getType(new TypeDescriptor(JSON));
    }

    @Override
    public boolean isNull()
    {
        return value == null;
    }

    @Override
    public double getDouble()
    {
        requireNonNull(value, "value is null");
        if (value instanceof Double || value instanceof Float) {
            return ((Number) value).doubleValue();
        }
        throw new TrinoException(DECODER_CONVERSION_NOT_SUPPORTED, format("cannot decode object of '%s' as '%s' for column '%s'", value.getClass(), columnType, columnName));
    }

    @Override
    public boolean getBoolean()
    {
        requireNonNull(value, "value is null");
        if (value instanceof Boolean booleanValue) {
            return booleanValue;
        }
        throw new TrinoException(DECODER_CONVERSION_NOT_SUPPORTED, format("cannot decode object of '%s' as '%s' for column '%s'", value.getClass(), columnType, columnName));
    }

    @Override
    public long getLong()
    {
        requireNonNull(value, "value is null");
        if (value instanceof Long longValue) {
            return longValue;
        }
        if (value instanceof Integer intValue) {
            return intValue.longValue();
        }
        if (value instanceof Float floatValue) {
            return Float.floatToIntBits(floatValue);
        }
        if (value instanceof DynamicMessage dynamicMessage) {
            checkArgument(columnType instanceof TimestampType, "type should be an instance of Timestamp");
            return parseTimestamp(((TimestampType) columnType).getPrecision(), dynamicMessage);
        }
        throw new TrinoException(DECODER_CONVERSION_NOT_SUPPORTED, format("cannot decode object of '%s' as '%s' for column '%s'", value.getClass(), columnType, columnName));
    }

    @Override
    public Slice getSlice()
    {
        return getSlice(value, columnType, columnName);
    }

    @Override
    public Object getObject()
    {
        return serializeObject(null, value, columnType, columnName);
    }

    private Slice getSlice(Object value, Type type, String columnName)
    {
        requireNonNull(value, "value is null");
        if ((type instanceof VarcharType && value instanceof CharSequence) || value instanceof EnumValueDescriptor) {
            return truncateToLength(utf8Slice(value.toString()), type);
        }

        if (type instanceof VarbinaryType && value instanceof ByteString byteString) {
            return Slices.wrappedBuffer(byteString.toByteArray());
        }

        if (type.equals(jsonType)) {
            return getJsonText(value, type, columnName);
        }

        throw new TrinoException(DECODER_CONVERSION_NOT_SUPPORTED, format("cannot decode object of '%s' as '%s' for column '%s'", value.getClass(), type, columnName));
    }

    private static Slice getJsonText(Object value, Type type, String columnName)
    {
        if (value instanceof Slice slice) {
            return slice;
        }
        // a Struct, Value or ListValue is a JSON value, which can be a field of a message, an element of a list or a value of a map
        if (value instanceof Message message && isJsonMessageType(message.getDescriptorForType())) {
            try {
                return utf8Slice(JSON_PRINTER.print(message));
            }
            catch (InvalidProtocolBufferException e) {
                throw new TrinoException(GENERIC_INTERNAL_ERROR, format("Failed to print JSON from '%s' message type", message.getDescriptorForType().getFullName()), e);
            }
            catch (IllegalArgumentException e) {
                // a Value must not hold these numbers, as JSON cannot represent them, but producers are not kept from writing them
                throw new TrinoException(DECODER_CONVERSION_NOT_SUPPORTED, format("cannot decode '%s' with a NaN or infinite number as '%s' for column '%s'", message.getDescriptorForType().getFullName(), type, columnName), e);
            }
        }
        throw new TrinoException(DECODER_CONVERSION_NOT_SUPPORTED, format("cannot decode object of '%s' as '%s' for column '%s'", value.getClass(), type, columnName));
    }

    @Nullable
    private Object serializeObject(BlockBuilder builder, Object value, Type type, String columnName)
    {
        if (type instanceof ArrayType arrayType) {
            return serializeList(builder, value, arrayType, columnName);
        }
        if (type instanceof MapType mapType) {
            return serializeMap(builder, value, mapType, columnName);
        }
        if (type instanceof RowType) {
            return serializeRow(builder, value, type, columnName);
        }

        if (type.equals(jsonType)) {
            return serializeJson(builder, value, type, columnName);
        }

        serializePrimitive(builder, value, type, columnName);
        return null;
    }

    @Nullable
    private Block serializeList(BlockBuilder parentBlockBuilder, @Nullable Object value, ArrayType type, String columnName)
    {
        if (value == null) {
            checkState(parentBlockBuilder != null, "parentBlockBuilder is null");
            parentBlockBuilder.appendNull();
            return null;
        }
        List<?> list = (List<?>) value;
        Type elementType = type.getElementType();

        BlockBuilder blockBuilder = elementType.createBlockBuilder(null, list.size());
        for (Object element : list) {
            serializeObject(blockBuilder, element, elementType, columnName);
        }
        if (parentBlockBuilder != null) {
            type.writeObject(parentBlockBuilder, blockBuilder.build());
            return null;
        }
        return blockBuilder.build();
    }

    private void serializePrimitive(BlockBuilder blockBuilder, @Nullable Object value, Type type, String columnName)
    {
        requireNonNull(blockBuilder, "parent blockBuilder is null");

        if (value == null) {
            blockBuilder.appendNull();
            return;
        }

        if (type instanceof BooleanType) {
            type.writeBoolean(blockBuilder, (Boolean) value);
            return;
        }

        if ((value instanceof Integer || value instanceof Long) && (type instanceof BigintType || type instanceof IntegerType || type instanceof SmallintType || type instanceof TinyintType)) {
            type.writeLong(blockBuilder, ((Number) value).longValue());
            return;
        }

        if (type instanceof DoubleType && value instanceof Double doubleValue) {
            type.writeDouble(blockBuilder, doubleValue);
            return;
        }

        if (type instanceof RealType && value instanceof Float floatValue) {
            type.writeLong(blockBuilder, floatToIntBits(floatValue));
            return;
        }

        if (type instanceof VarcharType || type instanceof VarbinaryType) {
            type.writeSlice(blockBuilder, getSlice(value, type, columnName));
            return;
        }

        if (type instanceof TimestampType timestampType && timestampType.isShort()) {
            checkArgument(value instanceof DynamicMessage, "value should be an instance of DynamicMessage");
            type.writeLong(blockBuilder, parseTimestamp(timestampType.getPrecision(), (DynamicMessage) value));
            return;
        }

        throw new TrinoException(DECODER_CONVERSION_NOT_SUPPORTED, format("cannot decode object of '%s' as '%s' for column '%s'", value.getClass(), type, columnName));
    }

    @Nullable
    private SqlMap serializeMap(BlockBuilder parentBlockBuilder, @Nullable Object value, MapType type, String columnName)
    {
        if (value == null) {
            checkState(parentBlockBuilder != null, "parentBlockBuilder is null");
            parentBlockBuilder.appendNull();
            return null;
        }

        Collection<DynamicMessage> dynamicMessages = ((Collection<?>) value).stream()
                .map(DynamicMessage.class::cast)
                .collect(toImmutableList());
        Type keyType = type.getKeyType();
        Type valueType = type.getValueType();

        if (parentBlockBuilder != null) {
            ((MapBlockBuilder) parentBlockBuilder).buildEntry((keyBuilder, valueBuilder) -> buildMap(columnName, dynamicMessages, keyType, valueType, keyBuilder, valueBuilder));
            return null;
        }
        return buildMapValue(type, dynamicMessages.size(), (keyBuilder, valueBuilder) -> buildMap(columnName, dynamicMessages, keyType, valueType, keyBuilder, valueBuilder));
    }

    private void buildMap(String columnName, Collection<DynamicMessage> dynamicMessages, Type keyType, Type valueType, BlockBuilder keyBuilder, BlockBuilder valueBuilder)
    {
        for (DynamicMessage dynamicMessage : dynamicMessages) {
            serializeObject(keyBuilder, dynamicMessage.getField(getFieldDescriptor(dynamicMessage, 1)), keyType, columnName);
            serializeObject(valueBuilder, dynamicMessage.getField(getFieldDescriptor(dynamicMessage, 2)), valueType, columnName);
        }
    }

    @Nullable
    private SqlRow serializeRow(BlockBuilder blockBuilder, @Nullable Object value, Type type, String columnName)
    {
        if (value == null) {
            checkState(blockBuilder != null, "parent block builder is null");
            blockBuilder.appendNull();
            return null;
        }

        RowType rowType = (RowType) type;
        if (blockBuilder == null) {
            return buildRowValue(rowType, fieldBuilders -> buildRow(rowType, columnName, (DynamicMessage) value, fieldBuilders));
        }
        ((RowBlockBuilder) blockBuilder).buildEntry(fieldBuilders -> buildRow(rowType, columnName, (DynamicMessage) value, fieldBuilders));
        return null;
    }

    private void buildRow(RowType rowType, String columnName, DynamicMessage record, List<BlockBuilder> fieldBuilders)
    {
        List<RowType.Field> fields = rowType.getFields();
        for (int i = 0; i < fields.size(); i++) {
            Field field = fields.get(i);
            checkState(field.getName().isPresent(), "field name not found");
            FieldDescriptor fieldDescriptor = getFieldDescriptor(record, field.getName().get());
            checkState(fieldDescriptor != null, "Unknown Field %s", field.getName().get());
            serializeObject(
                    fieldBuilders.get(i),
                    isUnsetJsonField(record, fieldDescriptor) ? null : record.getField(fieldDescriptor),
                    field.getType(),
                    columnName);
        }
    }

    @Nullable
    private static Object serializeJson(BlockBuilder builder, @Nullable Object value, Type type, String columnName)
    {
        if (value == null) {
            checkState(builder != null, "parent block builder is null");
            builder.appendNull();
            return null;
        }
        // The decoder carries the JSON value as its canonical text; JsonType's native value is Json.
        Json json = JsonItems.fromText(getJsonText(value, type, columnName));
        if (builder != null) {
            type.writeObject(builder, json);
            return null;
        }
        return json;
    }

    private static long parseTimestamp(int precision, DynamicMessage timestamp)
    {
        long seconds = (Long) timestamp.getField(timestamp.getDescriptorForType().findFieldByName("seconds"));
        int nanos = (Integer) timestamp.getField(timestamp.getDescriptorForType().findFieldByName("nanos"));
        long micros = seconds * MICROSECONDS_PER_SECOND;
        micros += roundDiv(nanos, NANOSECONDS_PER_MICROSECOND);
        checkArgument(precision <= MAX_SHORT_PRECISION, "precision must be less than max short timestamp precision (" + MAX_SHORT_PRECISION + ")");
        return round(micros, MAX_SHORT_PRECISION - precision);
    }

    private static FieldDescriptor getFieldDescriptor(DynamicMessage message, String name)
    {
        return message.getDescriptorForType().findFieldByName(name);
    }

    private static FieldDescriptor getFieldDescriptor(DynamicMessage message, int index)
    {
        return message.getDescriptorForType().findFieldByNumber(index);
    }
}
