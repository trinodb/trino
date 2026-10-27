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

import com.google.common.base.Splitter;
import com.google.common.collect.ImmutableSet;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Descriptors.OneofDescriptor;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import com.google.protobuf.util.JsonFormat;
import com.google.protobuf.util.JsonFormat.TypeRegistry;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.decoder.DecoderColumnHandle;
import io.trino.decoder.FieldValueProvider;
import io.trino.decoder.protobuf.ProtobufFieldMapping.MappedField;
import io.trino.decoder.protobuf.ProtobufFieldMapping.ReaderType;
import io.trino.spi.TrinoException;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.BooleanType;
import io.trino.spi.type.DoubleType;
import io.trino.spi.type.IntegerType;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RealType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.SmallintType;
import io.trino.spi.type.TimestampType;
import io.trino.spi.type.TinyintType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeDescriptor;
import io.trino.spi.type.TypeManager;
import io.trino.spi.type.VarbinaryType;
import io.trino.spi.type.VarcharType;
import jakarta.annotation.Nullable;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.Set;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.decoder.protobuf.ProtobufFieldMapping.findField;
import static io.trino.decoder.protobuf.ProtobufFieldMapping.getReaderType;
import static io.trino.decoder.protobuf.ProtobufValueProvider.isUnsetPresenceField;
import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static io.trino.spi.StandardErrorCode.GENERIC_USER_ERROR;
import static io.trino.spi.type.StandardTypes.JSON;
import static java.lang.String.format;
import static java.util.Objects.requireNonNull;
import static tools.jackson.databind.SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS;

public class ProtobufColumnDecoder
{
    // Trino JSON types are expected to be sorted by key
    private static final JsonMapper mapper = JsonMapper.builder().configure(ORDER_MAP_ENTRIES_BY_KEYS, true).build();
    private static final String ANY_TYPE_NAME = "google.protobuf.Any";
    private static final Slice EMPTY_JSON = Slices.utf8Slice("{}");

    private static final Set<Type> SUPPORTED_PRIMITIVE_TYPES = ImmutableSet.of(
            BooleanType.BOOLEAN,
            TinyintType.TINYINT,
            SmallintType.SMALLINT,
            IntegerType.INTEGER,
            BigintType.BIGINT,
            RealType.REAL,
            DoubleType.DOUBLE,
            VarbinaryType.VARBINARY);

    private final Type columnType;
    private final String columnMapping;
    private final String columnName;
    private final TypeManager typeManager;
    private final DescriptorProvider descriptorProvider;
    private final Optional<Descriptor> readerDescriptor;
    private final Type jsonType;

    public ProtobufColumnDecoder(DecoderColumnHandle columnHandle, TypeManager typeManager, DescriptorProvider descriptorProvider, Optional<Descriptor> readerDescriptor)
    {
        try {
            requireNonNull(columnHandle, "columnHandle is null");
            this.typeManager = requireNonNull(typeManager, "typeManager is null");
            this.descriptorProvider = requireNonNull(descriptorProvider, "descriptorProvider is null");
            this.readerDescriptor = requireNonNull(readerDescriptor, "readerDescriptor is null");
            this.jsonType = typeManager.getType(new TypeDescriptor(JSON));
            this.columnType = columnHandle.getType();
            this.columnMapping = columnHandle.getMapping();
            this.columnName = columnHandle.getName();
            checkArgument(!columnHandle.isInternal(), "unexpected internal column '%s'", columnName);
            checkArgument(columnHandle.getFormatHint() == null, "unexpected format hint '%s' defined for column '%s'", columnHandle.getFormatHint(), columnName);
            checkArgument(columnHandle.getDataFormat() == null, "unexpected data format '%s' defined for column '%s'", columnHandle.getDataFormat(), columnName);
            checkArgument(columnHandle.getMapping() != null, "mapping not defined for column '%s'", columnName);

            checkArgument(isSupportedType(columnType), "Unsupported column type '%s' for column '%s'", columnType, columnName);
        }
        catch (IllegalArgumentException e) {
            throw new TrinoException(GENERIC_USER_ERROR, e);
        }
    }

    private boolean isSupportedType(Type type)
    {
        if (isSupportedPrimitive(type)) {
            return true;
        }

        if (type instanceof ArrayType arrayType) {
            return isSupportedType(arrayType.getElementType());
        }

        if (type instanceof MapType mapType) {
            return isSupportedType(mapType.getKeyType()) && isSupportedType(mapType.getValueType());
        }

        if (type instanceof RowType rowType) {
            for (Type fieldType : rowType.getFieldTypes()) {
                if (!isSupportedType(fieldType)) {
                    return false;
                }
            }
            return true;
        }

        return type.equals(jsonType);
    }

    private static boolean isSupportedPrimitive(Type type)
    {
        return (type instanceof TimestampType timestampType && timestampType.isShort()) ||
                type instanceof VarcharType ||
                SUPPORTED_PRIMITIVE_TYPES.contains(type);
    }

    public FieldValueProvider decodeField(DynamicMessage dynamicMessage)
    {
        LocatedValue located = locateField(dynamicMessage);
        return new ProtobufValueProvider(located.value(), located.readerType(), columnType, columnName, typeManager);
    }

    private LocatedValue locateField(DynamicMessage message)
    {
        Object value = message;
        Optional<Descriptor> valueDescriptor = Optional.of(message.getDescriptorForType());
        Optional<ReaderType> readerType = getReaderType(readerDescriptor, message.getDescriptorForType());
        for (String pathElement : Splitter.on('/').omitEmptyStrings().split(columnMapping)) {
            Optional<MappedField> field = Optional.empty();
            if (valueDescriptor.isPresent()) {
                field = findField(readerType, valueDescriptor.get(), pathElement);
            }
            if (field.isEmpty()) {
                return new LocatedValue(createOneofJson(message), Optional.empty());
            }

            FieldDescriptor fieldDescriptor = field.get().writerField();
            if (isUnsetPresenceField((DynamicMessage) value, fieldDescriptor)) {
                return new LocatedValue(null, Optional.empty());
            }
            value = field.get().getValue((DynamicMessage) value);
            valueDescriptor = getDescriptor(fieldDescriptor);
            readerType = field.get().getMessageReaderType();
        }

        if (valueDescriptor.isPresent() && valueDescriptor.get().getFullName().equals(ANY_TYPE_NAME)) {
            return new LocatedValue(createAnyJson((Message) value, valueDescriptor.get()), Optional.empty());
        }

        return new LocatedValue(value, readerType);
    }

    /**
     * The value a column mapping selects in a message, with the reader type of the value when it is a message.
     */
    private record LocatedValue(@Nullable Object value, Optional<ReaderType> readerType)
    {
        private LocatedValue
        {
            requireNonNull(readerType, "readerType is null");
        }
    }

    private static Optional<Descriptor> getDescriptor(FieldDescriptor fieldDescriptor)
    {
        if (fieldDescriptor.getJavaType() == FieldDescriptor.JavaType.MESSAGE) {
            return Optional.of(fieldDescriptor.getMessageType());
        }
        return Optional.empty();
    }

    /**
     * The value of a column that is a {@code oneof} rather than a field, or {@code null} if the message has no such {@code oneof}.
     */
    @Nullable
    private Object createOneofJson(DynamicMessage message)
    {
        if (readerDescriptor.isPresent() && readerDescriptor.get().findFieldByName(columnMapping) != null) {
            // the column is a field, which the message does not have
            return null;
        }
        return message.getDescriptorForType().getOneofs().stream()
                .filter(descriptor -> descriptor.getName().equals(columnMapping))
                .findFirst()
                .map(descriptor -> createOneofJson(message, descriptor))
                .orElse(null);
    }

    private static Object createOneofJson(DynamicMessage message, OneofDescriptor descriptor)
    {
        // Collect all oneof field names from the descriptor
        Set<String> oneofColumns = descriptor.getFields().stream()
                .map(FieldDescriptor::getName)
                .collect(toImmutableSet());

        // Find the oneof field in the message; there will be at most one
        List<Entry<FieldDescriptor, Object>> oneofFields = message.getAllFields().entrySet().stream()
                .filter(entry -> oneofColumns.contains(entry.getKey().getName()))
                .collect(toImmutableList());

        if (oneofFields.size() > 1) {
            throw new TrinoException(GENERIC_INTERNAL_ERROR, format("Expected to find at most one 'oneof' field in message, found fields: %s", oneofFields));
        }

        // If found, map the field to a JSON string containing a single field:value pair, else return an empty JSON string {}
        if (!oneofFields.isEmpty()) {
            try {
                // Create a new DynamicMessage where the only set field is the oneof field, so we can use the protobuf-java-util to encode the message as JSON
                // If we encoded the entire input message, it would include all fields
                Entry<FieldDescriptor, Object> oneofField = oneofFields.get(0);
                DynamicMessage oneofMessage = DynamicMessage.newBuilder(oneofField.getKey().getContainingType())
                        .setField(oneofField.getKey(), oneofField.getValue())
                        .build();
                return Slices.utf8Slice(JsonFormat.printer()
                        .omittingInsignificantWhitespace()
                        .print(oneofMessage));
            }
            catch (Exception e) {
                throw new TrinoException(GENERIC_INTERNAL_ERROR, "Failed to convert oneof message to JSON", e);
            }
        }
        return EMPTY_JSON;
    }

    private Object createAnyJson(Message value, Descriptor valueDescriptor)
    {
        try {
            String typeUrl = (String) value.getField(valueDescriptor.findFieldByName("type_url"));
            Optional<Descriptor> descriptor = descriptorProvider.getDescriptorFromTypeUrl(typeUrl);
            if (descriptor.isPresent()) {
                return Slices.utf8Slice(sorted(JsonFormat.printer()
                        .usingTypeRegistry(TypeRegistry.newBuilder().add(descriptor.get()).build())
                        .omittingInsignificantWhitespace()
                        .print(value)));
            }
            return null;
        }
        catch (InvalidProtocolBufferException e) {
            throw new TrinoException(GENERIC_INTERNAL_ERROR, "Failed to print JSON from 'any' message type", e);
        }
    }

    private static String sorted(String json)
    {
        try {
            // Trino JSON types are expected to be sorted by key
            // This routine takes an input JSON string and sorts the entire tree by key, including nested maps
            return mapper.writeValueAsString(mapper.treeToValue(mapper.readTree(json), Map.class));
        }
        catch (JacksonException e) {
            throw new TrinoException(GENERIC_INTERNAL_ERROR, "Failed to process JSON", e);
        }
    }
}
