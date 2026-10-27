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

import com.google.common.collect.ImmutableSet;
import com.google.protobuf.ByteString;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.EnumValueDescriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Descriptors.FieldDescriptor.JavaType;
import com.google.protobuf.DynamicMessage;

import java.util.List;
import java.util.Optional;
import java.util.Set;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.protobuf.CodedInputStream.decodeZigZag32;
import static com.google.protobuf.CodedInputStream.decodeZigZag64;
import static com.google.protobuf.CodedOutputStream.encodeZigZag64;
import static java.util.Objects.requireNonNull;

/**
 * Maps the field a column names in the reader schema (the schema the table columns were derived
 * from) to the field of the schema a record was written with. A field is identified by its
 * number on the wire, so the writer field is the one with the reader field's number, provided
 * it is encoded the same way, and its value is read as the reader field's type would read it;
 * a renamed field keeps its column, and a column whose field the writer does not have, or has
 * reused for a different kind of value, is {@code NULL}.
 * <p>
 * Field numbers identify fields only within a message type. The fields of a record of another
 * message type are identified by their names, and their values are read as they were written,
 * provided the column can hold them.
 */
final class ProtobufFieldMapping
{
    // message types that are mapped to a column type of their own rather than to a ROW of their fields
    private static final Set<String> MAPPED_MESSAGE_TYPES = ImmutableSet.of("google.protobuf.Any", "google.protobuf.Timestamp");

    private ProtobufFieldMapping() {}

    /**
     * The type a message has in the reader schema.
     *
     * @param sameType whether the message has the same type in the writer schema, so that the numbers identify its fields
     */
    record ReaderType(Descriptor descriptor, boolean sameType)
    {
        ReaderType
        {
            requireNonNull(descriptor, "descriptor is null");
        }
    }

    static Optional<ReaderType> getReaderType(Optional<Descriptor> readerDescriptor, Descriptor writerType)
    {
        return readerDescriptor.map(reader -> new ReaderType(reader, reader.getFullName().equals(writerType.getFullName())));
    }

    /**
     * The writer field a column path element selects, or empty if the writer has no compatible
     * field for it. Without a reader type, the name identifies the field.
     */
    static Optional<MappedField> findField(Optional<ReaderType> readerType, Descriptor writerType, String name)
    {
        if (readerType.isEmpty()) {
            return Optional.ofNullable(writerType.findFieldByName(name))
                    .map(writerField -> new MappedField(Optional.empty(), writerField, false));
        }
        FieldDescriptor readerField = readerType.get().descriptor().findFieldByName(name);
        if (readerField == null) {
            return Optional.empty();
        }
        boolean sameField = readerType.get().sameType();
        FieldDescriptor writerField = sameField ? writerType.findFieldByNumber(readerField.getNumber()) : writerType.findFieldByName(name);
        if (writerField == null || !isCompatible(readerField, writerField, sameField)) {
            return Optional.empty();
        }
        return Optional.of(new MappedField(Optional.of(readerField), writerField, sameField));
    }

    /**
     * The writer field a column is read from, and the reader field the column was derived from, if there is a reader type.
     *
     * @param sameField whether these are versions of the same field, rather than fields of different message types
     */
    record MappedField(Optional<FieldDescriptor> readerField, FieldDescriptor writerField, boolean sameField)
    {
        MappedField
        {
            requireNonNull(readerField, "readerField is null");
            requireNonNull(writerField, "writerField is null");
        }

        /**
         * The value the column has for a message of the writer schema. A value that is a message is
         * not converted, as its fields are mapped when it is read, with {@link #getMessageReaderType()}.
         */
        Object getValue(DynamicMessage message)
        {
            Object value = message.getField(writerField);
            return sameField ? toReaderValue(readerField.orElseThrow(), writerField, value) : value;
        }

        /**
         * The reader type of the field's values, if they are messages.
         */
        Optional<ReaderType> getMessageReaderType()
        {
            return readerField
                    .filter(field -> field.getJavaType() == JavaType.MESSAGE)
                    .map(FieldDescriptor::getMessageType)
                    .map(type -> new ReaderType(type, sameField || type.getFullName().equals(writerField.getMessageType().getFullName())));
        }
    }

    /**
     * Converts the value of a writer field to the value the reader field reads from the same
     * bytes, following the conversions of the "Updating A Message Type" rules of the protobuf
     * language guide.
     */
    private static Object toReaderValue(FieldDescriptor reader, FieldDescriptor writer, Object value)
    {
        if (reader == writer || reader.getJavaType() == JavaType.MESSAGE || (reader.getType() == writer.getType() && reader.getJavaType() != JavaType.ENUM)) {
            return value;
        }
        if (value instanceof List<?> list) {
            return list.stream()
                    .map(element -> toReaderScalar(reader, writer, element))
                    .collect(toImmutableList());
        }
        return toReaderScalar(reader, writer, value);
    }

    private static Object toReaderScalar(FieldDescriptor reader, FieldDescriptor writer, Object value)
    {
        if (reader.getJavaType() == JavaType.ENUM && value instanceof EnumValueDescriptor writerValue) {
            EnumValueDescriptor readerValue = reader.getEnumType().findValueByNumber(writerValue.getNumber());
            // a value that the reader schema no longer declares keeps the name it was written with
            return readerValue == null ? writerValue : readerValue;
        }
        return switch (encoding(reader.getType())) {
            case VARINT, ZIGZAG_VARINT -> fromVarint(reader, toVarint(writer, value));
            case LENGTH_DELIMITED -> {
                if (value instanceof ByteString bytes && reader.getJavaType() == JavaType.STRING) {
                    yield bytes.toStringUtf8();
                }
                if (value instanceof String string && reader.getJavaType() == JavaType.BYTE_STRING) {
                    yield ByteString.copyFromUtf8(string);
                }
                yield value;
            }
            // the other types replace only types that are read into the same Java type
            case FIXED32, FIXED64, FLOAT, DOUBLE, MESSAGE, GROUP -> value;
        };
    }

    // the value of a varint field as the 64 bit integer on the wire
    private static long toVarint(FieldDescriptor field, Object value)
    {
        return switch (field.getType()) {
            case UINT32 -> Integer.toUnsignedLong((Integer) value);
            case BOOL -> ((Boolean) value) ? 1 : 0;
            case ENUM -> ((EnumValueDescriptor) value).getNumber();
            case SINT32, SINT64 -> encodeZigZag64(((Number) value).longValue());
            default -> ((Number) value).longValue();
        };
    }

    // the value a varint field reads from the 64 bit integer on the wire; 32 bit fields read its low 32 bits
    private static Object fromVarint(FieldDescriptor field, long value)
    {
        return switch (field.getType()) {
            case INT32, UINT32 -> (int) value;
            case BOOL -> value != 0;
            case ENUM -> field.getEnumType().findValueByNumberCreatingIfUnknown((int) value);
            case SINT32 -> decodeZigZag32((int) value);
            case SINT64 -> decodeZigZag64(value);
            default -> value;
        };
    }

    private static boolean isCompatible(FieldDescriptor readerField, FieldDescriptor writerField, boolean sameField)
    {
        if (readerField.isRepeated() != writerField.isRepeated() || readerField.isMapField() != writerField.isMapField()) {
            return false;
        }
        if (readerField.isMapField()) {
            // the key and value of a map are read like fields of their own
            Descriptor readerEntry = readerField.getMessageType();
            Descriptor writerEntry = writerField.getMessageType();
            return isCompatible(readerEntry.findFieldByNumber(1), writerEntry.findFieldByNumber(1), sameField)
                    && isCompatible(readerEntry.findFieldByNumber(2), writerEntry.findFieldByNumber(2), sameField);
        }
        if (sameField && encoding(readerField.getType()) != encoding(writerField.getType())) {
            return false;
        }
        if (!sameField && !canHold(readerField.getJavaType(), writerField.getJavaType())) {
            return false;
        }
        if (readerField.getJavaType() == JavaType.MESSAGE) {
            String readerTypeName = readerField.getMessageType().getFullName();
            String writerTypeName = writerField.getMessageType().getFullName();
            return readerTypeName.equals(writerTypeName)
                    || (!MAPPED_MESSAGE_TYPES.contains(readerTypeName) && !MAPPED_MESSAGE_TYPES.contains(writerTypeName));
        }
        return true;
    }

    /**
     * Whether a column derived from a field of the reader type can hold the values of a field of
     * the writer type as they were written. An enum value is read as its name.
     */
    private static boolean canHold(JavaType readerType, JavaType writerType)
    {
        return switch (readerType) {
            case INT, LONG -> writerType == JavaType.INT || writerType == JavaType.LONG;
            case DOUBLE -> writerType == JavaType.FLOAT || writerType == JavaType.DOUBLE;
            case STRING, ENUM -> writerType == JavaType.STRING || writerType == JavaType.ENUM;
            case FLOAT, BOOLEAN, BYTE_STRING, MESSAGE -> writerType == readerType;
        };
    }

    /**
     * Field types that can replace each other without changing how the field's values are encoded,
     * per the "Updating A Message Type" rules of the protobuf language guide.
     */
    private static Encoding encoding(FieldDescriptor.Type type)
    {
        return switch (type) {
            case INT32, INT64, UINT32, UINT64, BOOL, ENUM -> Encoding.VARINT;
            case SINT32, SINT64 -> Encoding.ZIGZAG_VARINT;
            case STRING, BYTES -> Encoding.LENGTH_DELIMITED;
            case FIXED32, SFIXED32 -> Encoding.FIXED32;
            case FIXED64, SFIXED64 -> Encoding.FIXED64;
            case FLOAT -> Encoding.FLOAT;
            case DOUBLE -> Encoding.DOUBLE;
            case MESSAGE -> Encoding.MESSAGE;
            case GROUP -> Encoding.GROUP;
        };
    }

    private enum Encoding
    {
        VARINT,
        ZIGZAG_VARINT,
        LENGTH_DELIMITED,
        FIXED32,
        FIXED64,
        FLOAT,
        DOUBLE,
        MESSAGE,
        GROUP,
    }
}
