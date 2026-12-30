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
package io.trino.spi.block;

import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.spi.block.ShreddedVariantNode.ArrayNode;
import io.trino.spi.block.ShreddedVariantNode.ObjectNode;
import io.trino.spi.block.ShreddedVariantNode.ObjectNode.FieldIds;
import io.trino.spi.block.ShreddedVariantNode.PrimitiveNode;
import io.trino.spi.block.ShreddedVariantNode.UntypedNode;
import io.trino.spi.block.VariantShreddingSchema.ArraySchema;
import io.trino.spi.block.VariantShreddingSchema.ObjectSchema;
import io.trino.spi.block.VariantShreddingSchema.PrimitiveSchema;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.BooleanType;
import io.trino.spi.type.DateType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.DoubleType;
import io.trino.spi.type.Int128;
import io.trino.spi.type.IntegerType;
import io.trino.spi.type.LongTimestamp;
import io.trino.spi.type.LongTimestampWithTimeZone;
import io.trino.spi.type.RealType;
import io.trino.spi.type.SmallintType;
import io.trino.spi.type.TimeType;
import io.trino.spi.type.TimestampType;
import io.trino.spi.type.TimestampWithTimeZoneType;
import io.trino.spi.type.TinyintType;
import io.trino.spi.type.Type;
import io.trino.spi.type.UuidType;
import io.trino.spi.type.VarbinaryType;
import io.trino.spi.type.VarcharType;
import io.trino.spi.variant.Header;
import io.trino.spi.variant.Metadata;
import io.trino.spi.variant.Variant;
import io.trino.spi.variant.VariantDecoder;
import jakarta.annotation.Nullable;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static io.trino.spi.block.BlockUtil.MAX_ARRAY_SIZE;
import static io.trino.spi.block.BlockUtil.calculateNewArraySize;
import static io.trino.spi.type.Decimals.MAX_SHORT_PRECISION;
import static io.trino.spi.type.Timestamps.MICROSECONDS_PER_MILLISECOND;
import static io.trino.spi.type.Timestamps.NANOSECONDS_PER_MICROSECOND;
import static io.trino.spi.type.Timestamps.NANOSECONDS_PER_MILLISECOND;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_MICROSECOND;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_NANOSECOND;
import static io.trino.spi.variant.Header.metadataHeader;
import static io.trino.spi.variant.Metadata.EMPTY_METADATA;
import static io.trino.spi.variant.VariantEncoder.ENCODED_BOOLEAN_SIZE;
import static io.trino.spi.variant.VariantEncoder.ENCODED_BYTE_SIZE;
import static io.trino.spi.variant.VariantEncoder.ENCODED_DATE_SIZE;
import static io.trino.spi.variant.VariantEncoder.ENCODED_DECIMAL16_SIZE;
import static io.trino.spi.variant.VariantEncoder.ENCODED_DECIMAL4_SIZE;
import static io.trino.spi.variant.VariantEncoder.ENCODED_DECIMAL8_SIZE;
import static io.trino.spi.variant.VariantEncoder.ENCODED_DOUBLE_SIZE;
import static io.trino.spi.variant.VariantEncoder.ENCODED_FLOAT_SIZE;
import static io.trino.spi.variant.VariantEncoder.ENCODED_INT_SIZE;
import static io.trino.spi.variant.VariantEncoder.ENCODED_LONG_SIZE;
import static io.trino.spi.variant.VariantEncoder.ENCODED_SHORT_SIZE;
import static io.trino.spi.variant.VariantEncoder.ENCODED_TIMESTAMP_SIZE;
import static io.trino.spi.variant.VariantEncoder.ENCODED_TIME_SIZE;
import static io.trino.spi.variant.VariantEncoder.ENCODED_UUID_SIZE;
import static io.trino.spi.variant.VariantEncoder.encodeArrayHeading;
import static io.trino.spi.variant.VariantEncoder.encodeBinary;
import static io.trino.spi.variant.VariantEncoder.encodeBoolean;
import static io.trino.spi.variant.VariantEncoder.encodeByte;
import static io.trino.spi.variant.VariantEncoder.encodeDate;
import static io.trino.spi.variant.VariantEncoder.encodeDecimal16;
import static io.trino.spi.variant.VariantEncoder.encodeDecimal4;
import static io.trino.spi.variant.VariantEncoder.encodeDecimal8;
import static io.trino.spi.variant.VariantEncoder.encodeDouble;
import static io.trino.spi.variant.VariantEncoder.encodeFloat;
import static io.trino.spi.variant.VariantEncoder.encodeInt;
import static io.trino.spi.variant.VariantEncoder.encodeLong;
import static io.trino.spi.variant.VariantEncoder.encodeObjectHeading;
import static io.trino.spi.variant.VariantEncoder.encodeShort;
import static io.trino.spi.variant.VariantEncoder.encodeString;
import static io.trino.spi.variant.VariantEncoder.encodeTimeMicrosNtz;
import static io.trino.spi.variant.VariantEncoder.encodeTimestampMicrosNtz;
import static io.trino.spi.variant.VariantEncoder.encodeTimestampMicrosUtc;
import static io.trino.spi.variant.VariantEncoder.encodeTimestampNanosNtz;
import static io.trino.spi.variant.VariantEncoder.encodeTimestampNanosUtc;
import static io.trino.spi.variant.VariantEncoder.encodeUuid;
import static io.trino.spi.variant.VariantEncoder.encodedArraySize;
import static io.trino.spi.variant.VariantEncoder.encodedBinarySize;
import static io.trino.spi.variant.VariantEncoder.encodedObjectSize;
import static io.trino.spi.variant.VariantEncoder.encodedStringSize;
import static io.trino.spi.variant.VariantUtils.getOffsetSize;
import static io.trino.spi.variant.VariantUtils.writeOffset;
import static java.lang.Math.addExact;
import static java.lang.Math.floorDiv;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.lang.Math.toIntExact;
import static java.util.Objects.checkIndex;
import static java.util.Objects.requireNonNull;

/// Builds the binary Variant form of one row of a shredded [VariantBlock].
///
/// The row's stored metadata must contain every field name, but not all writers follow this. Names it lacks are added
/// after the stored names, which keep their ids because the untyped values of the row refer to them.
final class ShreddedVariantReconstructor
{
    private static final int EXPECTED_BYTES_PER_ENTRY = 32;
    private static final int EXPECTED_BYTES_PER_FIELD = 16;
    private static final int MAX_DECIMAL4_PRECISION = 9;

    private final VariantMetadataCache metadataCache;
    private final int position;
    @Nullable
    private Metadata storedMetadata;
    @Nullable
    private Map<Slice, Integer> addedFieldIds;
    /// The value is encoded in the first `size` bytes. The other bytes are not zero if the buffer was used for another row.
    private Slice buffer = Slices.EMPTY_SLICE;
    private int size;

    private ShreddedVariantReconstructor(VariantMetadataCache metadataCache, int position)
    {
        this.metadataCache = requireNonNull(metadataCache, "metadataCache is null");
        this.position = position;
    }

    static Variant reconstruct(VariantMetadataCache metadataCache, VariantShreddingSchema schema, ShreddedVariantNode root, int position)
    {
        ShreddedVariantReconstructor reconstructor = new ShreddedVariantReconstructor(metadataCache, position);
        if (!root.hasTypedValue(position)) {
            return reconstructor.toVariant(untypedRoot(root, position));
        }
        return reconstructor.toVariant(reconstructor.encodeTypedValue(schema, root, position));
    }

    /// Returns a single field of a shredded object, or empty if the object does not have the field.
    static Optional<Variant> reconstructField(VariantMetadataCache metadataCache, ObjectSchema schema, ObjectNode node, int position, Slice fieldName)
    {
        ShreddedVariantReconstructor reconstructor = new ShreddedVariantReconstructor(metadataCache, position);
        int fieldIndex = schema.fieldIndex(fieldName);
        if (fieldIndex >= 0) {
            return Optional.ofNullable(reconstructor.encode(schema.fields().get(fieldIndex).schema(), node.getFieldNode(fieldIndex), position))
                    .map(reconstructor::toVariant);
        }
        Slice residual = node.getUntypedValue(position);
        if (residual == null) {
            return Optional.empty();
        }
        return Variant.from(reconstructor.storedMetadata(), checkComplete(residual)).getObjectField(fieldName);
    }

    /// Returns a single element of a shredded array.
    static Variant reconstructElement(VariantMetadataCache metadataCache, ArraySchema schema, ArrayNode node, int position, int index)
    {
        int start = node.getRawOffsets()[position];
        checkIndex(index, node.getRawOffsets()[position + 1] - start);
        ShreddedVariantReconstructor reconstructor = new ShreddedVariantReconstructor(metadataCache, position);
        Slice value = reconstructor.encode(schema.elementSchema(), node.getElementNode(), start + index);
        return value == null ? Variant.NULL_VALUE : reconstructor.toVariant(value);
    }

    /// Builds the unshredded equivalent of a shredded block. The stored metadata column is used as is, unless some row
    /// needs a field name it lacks.
    static VariantBlock reconstructAll(
            int positionCount,
            @Nullable long[] valueIsValid,
            Block storedMetadata,
            VariantMetadataCache metadataCache,
            VariantShreddingSchema schema,
            ShreddedVariantNode root)
    {
        VariableWidthBlockBuilder valuesBuilder = new VariableWidthBlockBuilder(null, positionCount, (int) min(MAX_ARRAY_SIZE, (long) positionCount * EXPECTED_BYTES_PER_ENTRY));
        Slice[] extendedMetadata = null;
        Slice buffer = Slices.EMPTY_SLICE;
        for (int position = 0; position < positionCount; position++) {
            if (valueIsValid != null && !Bitmap.isSet(valueIsValid, 0, position)) {
                valuesBuilder.appendNull();
                continue;
            }
            if (!root.hasTypedValue(position)) {
                valuesBuilder.writeEntry(untypedRoot(root, position));
                continue;
            }
            ShreddedVariantReconstructor reconstructor = new ShreddedVariantReconstructor(metadataCache, position);
            reconstructor.buffer = buffer;
            reconstructor.appendTypedValue(schema, root, position);
            buffer = reconstructor.buffer;
            valuesBuilder.writeEntry(buffer, 0, reconstructor.size);
            if (reconstructor.addedFieldIds != null) {
                if (extendedMetadata == null) {
                    extendedMetadata = new Slice[positionCount];
                }
                extendedMetadata[position] = reconstructor.metadata().toSlice();
            }
        }

        Block metadata = storedMetadata;
        if (extendedMetadata != null) {
            VariableWidthBlock storedEntries = (VariableWidthBlock) storedMetadata.getUnderlyingValueBlock();
            // Add the length at each position, because a dictionary can have a long entry that few rows use
            long metadataSize = 0;
            for (int position = 0; position < positionCount; position++) {
                if (extendedMetadata[position] != null) {
                    metadataSize += extendedMetadata[position].length();
                }
                else if (!storedMetadata.isNull(position)) {
                    metadataSize += storedEntries.getSliceLength(storedMetadata.getUnderlyingValuePosition(position));
                }
            }
            VariableWidthBlockBuilder metadataBuilder = new VariableWidthBlockBuilder(null, positionCount, (int) min(MAX_ARRAY_SIZE, metadataSize));
            for (int position = 0; position < positionCount; position++) {
                if (extendedMetadata[position] != null) {
                    metadataBuilder.writeEntry(extendedMetadata[position]);
                }
                else {
                    metadataBuilder.append(storedEntries, storedMetadata.getUnderlyingValuePosition(position));
                }
            }
            metadata = metadataBuilder.buildValueBlock();
        }
        return VariantBlock.createInternal(0, positionCount, valueIsValid, metadata, valuesBuilder.buildValueBlock());
    }

    private Variant toVariant(Slice value)
    {
        // An untyped row is returned unchecked, so reject an empty one as the read of an unshredded row does
        if (value.length() == 0) {
            throw new IllegalArgumentException("Empty variant value");
        }
        boolean container = Header.getBasicType(value.getByte(0)).isContainer();
        return Variant.from(container ? metadata() : EMPTY_METADATA, value);
    }

    /// Returns the value of a row that is entirely in binary form. Like the row of an unshredded block, it is checked by the code
    /// that reads it.
    private static Slice untypedRoot(ShreddedVariantNode root, int position)
    {
        Slice value = root.getUntypedValue(position);
        return value == null ? Variant.NULL_VALUE.data() : value;
    }

    /// Returns the value at the position, or null if it is missing.
    @Nullable
    private Slice encode(VariantShreddingSchema schema, ShreddedVariantNode node, int nodePosition)
    {
        if (!node.hasTypedValue(nodePosition)) {
            Slice value = node.getUntypedValue(nodePosition);
            return value == null ? null : checkComplete(value);
        }
        return encodeTypedValue(schema, node, nodePosition);
    }

    private Slice encodeTypedValue(VariantShreddingSchema schema, ShreddedVariantNode node, int nodePosition)
    {
        appendTypedValue(schema, node, nodePosition);
        // A single primitive value fills the buffer exactly
        return buffer.length() == size ? buffer : buffer.copy(0, size);
    }

    /// Appends the value at the position to the buffer, and returns false if it is missing.
    private boolean appendValue(VariantShreddingSchema schema, ShreddedVariantNode node, int nodePosition)
    {
        if (node.hasTypedValue(nodePosition)) {
            appendTypedValue(schema, node, nodePosition);
            return true;
        }
        Slice value = node.getUntypedValue(nodePosition);
        if (value == null) {
            return false;
        }
        appendBytes(checkComplete(value));
        return true;
    }

    private void appendTypedValue(VariantShreddingSchema schema, ShreddedVariantNode node, int nodePosition)
    {
        switch (node) {
            case UntypedNode _ -> throw new IllegalStateException("Untyped node has a typed value");
            case PrimitiveNode primitiveNode -> appendPrimitive(((PrimitiveSchema) schema).typedValueType(), primitiveNode.getTypedValues(), nodePosition);
            case ObjectNode objectNode -> appendObject((ObjectSchema) schema, objectNode, nodePosition);
            case ArrayNode arrayNode -> appendArray((ArraySchema) schema, arrayNode, nodePosition);
        }
    }

    private void appendBytes(Slice value)
    {
        reserve(value.length()).setBytes(size, value);
        size += value.length();
    }

    /// Returns the buffer with room for more bytes at the end of the value. The first buffer has exactly the requested size, and is
    /// not too large for a single primitive value.
    private Slice reserve(int length)
    {
        int requiredSize = addExact(size, length);
        if (buffer.length() < requiredSize) {
            Slice newBuffer = Slices.allocate(buffer.length() == 0 ? requiredSize : calculateNewArraySize(buffer.length(), requiredSize));
            newBuffer.setBytes(0, buffer, 0, size);
            buffer = newBuffer;
        }
        return buffer;
    }

    /// Verifies that an untyped value from the file does not end early, and returns it without any extra bytes that follow
    /// it. It must be checked before it is written next to other values, which would supply the bytes it lacks, and before the
    /// field count of an object is trusted. The extra bytes are allowed, but must not supply missing bytes of a nested value.
    ///
    /// Like the reads of an unshredded block, this checks only the outermost value, and not the values inside a container.
    private static Slice checkComplete(Slice value)
    {
        int size = VariantDecoder.valueSize(value, 0, value.length());
        return size == value.length() ? value : value.slice(0, size);
    }

    private void appendObject(ObjectSchema schema, ObjectNode node, int nodePosition)
    {
        List<ObjectSchema.Field> schemaFields = schema.fields();
        List<ResidualField> residualFields = residualFields(schema, node, nodePosition);
        // Find the present fields first, because an object can have only a few of many columns
        int[] presentFields = new int[schemaFields.size()];
        int presentCount = 0;
        for (int i = 0; i < presentFields.length; i++) {
            if (node.getFieldNode(i).hasValue(nodePosition)) {
                presentFields[presentCount] = i;
                presentCount++;
            }
        }
        int fieldCount = presentCount + residualFields.size();
        int[] ids = new int[fieldCount];
        int[] lengths = new int[fieldCount];
        int maxFieldId = 0;
        int start = size;
        reserve(fieldCount * EXPECTED_BYTES_PER_FIELD);

        // Both lists are sorted by name, and do not have a name in common
        FieldIds fieldIds = null;
        int presentIndex = 0;
        int residualIndex = 0;
        for (int i = 0; i < fieldCount; i++) {
            int valueStart = size;
            int id;
            if (presentIndex == presentCount ||
                    (residualIndex < residualFields.size() && residualFields.get(residualIndex).name().compareTo(schemaFields.get(presentFields[presentIndex]).name()) < 0)) {
                ResidualField field = residualFields.get(residualIndex);
                residualIndex++;
                appendBytes(field.value());
                id = field.id();
            }
            else {
                int fieldIndex = presentFields[presentIndex];
                presentIndex++;
                appendValue(schemaFields.get(fieldIndex).schema(), node.getFieldNode(fieldIndex), nodePosition);
                if (fieldIds == null) {
                    fieldIds = node.getFieldIds(schema, storedMetadata());
                }
                id = fieldIds.get(fieldIndex);
                if (id < 0) {
                    id = addedFieldId(schemaFields.get(fieldIndex).name());
                }
            }
            ids[i] = id;
            lengths[i] = size - valueStart;
            maxFieldId = max(maxFieldId, id);
        }

        makeRoomForHeading(start, encodedObjectSize(maxFieldId, fieldCount, size - start));
        encodeObjectHeading(fieldCount, i -> ids[i], i -> lengths[i], buffer, start);
    }

    private record ResidualField(Slice name, int id, Slice value) {}

    /// Returns the fields of the residual object that do not have their own column, sorted by name.
    private List<ResidualField> residualFields(ObjectSchema schema, ObjectNode node, int nodePosition)
    {
        Slice residual = node.getUntypedValue(nodePosition);
        if (residual == null) {
            return List.of();
        }
        List<ResidualField> fields = new ArrayList<>();
        Metadata metadata = storedMetadata();
        Variant.from(metadata, checkComplete(residual)).objectFields().forEach(field -> {
            // TODO: a malformed field id still fails here with IndexOutOfBoundsException
            Slice name = metadata.get(field.fieldId());
            // A residual object must not contain a field that has its own column. If it does anyway, the column wins,
            // which is also the rule for reading a single field.
            if (schema.fieldIndex(name) < 0) {
                fields.add(new ResidualField(name, field.fieldId(), checkComplete(field.value().data())));
            }
        });
        // The fields of a valid object are already sorted, but the file may be invalid
        fields.sort(Comparator.comparing(ResidualField::name));
        return fields;
    }

    private void appendArray(ArraySchema schema, ArrayNode node, int nodePosition)
    {
        int firstElement = node.getRawOffsets()[nodePosition];
        int elementCount = node.getRawOffsets()[nodePosition + 1] - firstElement;
        int[] lengths = new int[elementCount];
        int start = size;
        for (int i = 0; i < elementCount; i++) {
            int valueStart = size;
            if (!appendValue(schema.elementSchema(), node.getElementNode(), firstElement + i)) {
                appendBytes(Variant.NULL_VALUE.data());
            }
            lengths[i] = size - valueStart;
        }

        makeRoomForHeading(start, encodedArraySize(elementCount, size - start));
        encodeArrayHeading(elementCount, i -> lengths[i], buffer, start);
    }

    /// Moves the values of a container to the end of its encoded form. The size of the heading in front of them is only known once
    /// they are written.
    private void makeRoomForHeading(int start, int encodedSize)
    {
        int valuesSize = size - start;
        int headingSize = encodedSize - valuesSize;
        reserve(headingSize).setBytes(start + headingSize, buffer, start, valuesSize);
        size += headingSize;
    }

    private Metadata storedMetadata()
    {
        if (storedMetadata == null) {
            storedMetadata = metadataCache.getMetadata(position);
        }
        return storedMetadata;
    }

    /// Returns the id of a name that the stored metadata lacks.
    private int addedFieldId(Slice name)
    {
        if (addedFieldIds == null) {
            addedFieldIds = new LinkedHashMap<>();
        }
        return addedFieldIds.computeIfAbsent(name, _ -> storedMetadata().dictionarySize() + addedFieldIds.size());
    }

    /// Returns the stored metadata followed by the added names. The names are not checked, because a file with empty or
    /// duplicate names must stay readable.
    private Metadata metadata()
    {
        Metadata stored = storedMetadata();
        if (addedFieldIds == null) {
            return stored;
        }

        List<Slice> names = new ArrayList<>(stored.dictionarySize() + addedFieldIds.size());
        for (int id = 0; id < stored.dictionarySize(); id++) {
            names.add(stored.get(id));
        }
        names.addAll(addedFieldIds.keySet());
        int namesLength = 0;
        for (Slice name : names) {
            namesLength = addExact(namesLength, name.length());
        }

        int offsetSize = getOffsetSize(max(names.size(), namesLength));
        int offsetsStart = 1 + offsetSize;
        int namesStart = offsetsStart + (names.size() + 1) * offsetSize;
        Slice output = Slices.allocate(namesStart + namesLength);
        output.setByte(0, metadataHeader(false, offsetSize));
        writeOffset(output, 1, names.size(), offsetSize);
        int nameOffset = 0;
        for (int id = 0; id < names.size(); id++) {
            // The first offset is zero, which the output already contains
            output.setBytes(namesStart + nameOffset, names.get(id));
            nameOffset += names.get(id).length();
            writeOffset(output, offsetsStart + (id + 1) * offsetSize, nameOffset, offsetSize);
        }
        return Metadata.from(output);
    }

    private void appendPrimitive(Type type, Block block, int position)
    {
        size += switch (type) {
            case BooleanType booleanType -> encodeBoolean(booleanType.getBoolean(block, position), reserve(ENCODED_BOOLEAN_SIZE), size);
            case TinyintType tinyintType -> encodeByte(tinyintType.getByte(block, position), reserve(ENCODED_BYTE_SIZE), size);
            case SmallintType smallintType -> encodeShort(smallintType.getShort(block, position), reserve(ENCODED_SHORT_SIZE), size);
            case IntegerType integerType -> encodeInt(integerType.getInt(block, position), reserve(ENCODED_INT_SIZE), size);
            case BigintType bigintType -> encodeLong(bigintType.getLong(block, position), reserve(ENCODED_LONG_SIZE), size);
            case RealType realType -> encodeFloat(realType.getFloat(block, position), reserve(ENCODED_FLOAT_SIZE), size);
            case DoubleType doubleType -> encodeDouble(doubleType.getDouble(block, position), reserve(ENCODED_DOUBLE_SIZE), size);
            case DecimalType decimalType -> encodeDecimal(decimalType, block, position);
            case DateType dateType -> encodeDate(dateType.getInt(block, position), reserve(ENCODED_DATE_SIZE), size);
            case TimeType timeType -> encodeTimeMicrosNtz(timeType.getLong(block, position) / PICOSECONDS_PER_MICROSECOND, reserve(ENCODED_TIME_SIZE), size);
            case TimestampType timestampType -> encodeTimestamp(timestampType, block, position);
            case TimestampWithTimeZoneType timestampType -> encodeTimestampWithTimeZone(timestampType, block, position);
            case VarcharType varcharType -> {
                Slice value = varcharType.getSlice(block, position);
                yield encodeString(value, reserve(encodedStringSize(value.length())), size);
            }
            case VarbinaryType varbinaryType -> {
                Slice value = varbinaryType.getSlice(block, position);
                yield encodeBinary(value, reserve(encodedBinarySize(value.length())), size);
            }
            case UuidType uuidType -> encodeUuid(uuidType.getSlice(block, position), reserve(ENCODED_UUID_SIZE), size);
            default -> throw new IllegalArgumentException("Variant values cannot be shredded as " + type);
        };
    }

    /// The shredding specification ties the binary decimal width to the precision of the column, not of the value.
    private int encodeDecimal(DecimalType type, Block block, int position)
    {
        if (type.getPrecision() <= MAX_DECIMAL4_PRECISION) {
            return encodeDecimal4(toIntExact(type.getLong(block, position)), type.getScale(), reserve(ENCODED_DECIMAL4_SIZE), size);
        }
        if (type.getPrecision() <= MAX_SHORT_PRECISION) {
            return encodeDecimal8(type.getLong(block, position), type.getScale(), reserve(ENCODED_DECIMAL8_SIZE), size);
        }
        return encodeDecimal16((Int128) type.getObject(block, position), type.getScale(), reserve(ENCODED_DECIMAL16_SIZE), size);
    }

    private int encodeTimestamp(TimestampType type, Block block, int position)
    {
        if (type.isShort()) {
            return encodeTimestampMicrosNtz(type.getLong(block, position), reserve(ENCODED_TIMESTAMP_SIZE), size);
        }
        LongTimestamp timestamp = (LongTimestamp) type.getObject(block, position);
        long nanos = rescale(timestamp.getEpochMicros(), NANOSECONDS_PER_MICROSECOND, timestamp.getPicosOfMicro() / PICOSECONDS_PER_NANOSECOND);
        return encodeTimestampNanosNtz(nanos, reserve(ENCODED_TIMESTAMP_SIZE), size);
    }

    private int encodeTimestampWithTimeZone(TimestampWithTimeZoneType type, Block block, int position)
    {
        LongTimestampWithTimeZone timestamp = (LongTimestampWithTimeZone) type.getObject(block, position);
        if (type.getPrecision() == 6) {
            long micros = rescale(timestamp.getEpochMillis(), MICROSECONDS_PER_MILLISECOND, timestamp.getPicosOfMilli() / PICOSECONDS_PER_MICROSECOND);
            return encodeTimestampMicrosUtc(micros, reserve(ENCODED_TIMESTAMP_SIZE), size);
        }
        long nanos = rescale(timestamp.getEpochMillis(), NANOSECONDS_PER_MILLISECOND, timestamp.getPicosOfMilli() / PICOSECONDS_PER_NANOSECOND);
        return encodeTimestampNanosUtc(nanos, reserve(ENCODED_TIMESTAMP_SIZE), size);
    }

    private static long rescale(long value, int factor, long fraction)
    {
        // Near Long.MIN_VALUE the product can overflow even though the result fits, and then the wrapped sum is still exact
        long result = value * factor + fraction;
        if (floorDiv(result, factor) != value) {
            throw new ArithmeticException("Timestamp does not fit in a variant");
        }
        return result;
    }
}
