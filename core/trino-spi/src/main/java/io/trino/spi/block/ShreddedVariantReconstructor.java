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
import static io.trino.spi.type.Decimals.MAX_SHORT_PRECISION;
import static io.trino.spi.type.Timestamps.MICROSECONDS_PER_MILLISECOND;
import static io.trino.spi.type.Timestamps.NANOSECONDS_PER_MICROSECOND;
import static io.trino.spi.type.Timestamps.NANOSECONDS_PER_MILLISECOND;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_MICROSECOND;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_NANOSECOND;
import static io.trino.spi.variant.Header.metadataHeader;
import static io.trino.spi.variant.Metadata.EMPTY_METADATA;
import static io.trino.spi.variant.VariantEncoder.ENCODED_DECIMAL16_SIZE;
import static io.trino.spi.variant.VariantEncoder.ENCODED_DECIMAL4_SIZE;
import static io.trino.spi.variant.VariantEncoder.ENCODED_DECIMAL8_SIZE;
import static io.trino.spi.variant.VariantEncoder.encodeArray;
import static io.trino.spi.variant.VariantEncoder.encodeDecimal16;
import static io.trino.spi.variant.VariantEncoder.encodeDecimal4;
import static io.trino.spi.variant.VariantEncoder.encodeDecimal8;
import static io.trino.spi.variant.VariantEncoder.encodeObject;
import static io.trino.spi.variant.VariantEncoder.encodedArraySize;
import static io.trino.spi.variant.VariantEncoder.encodedObjectSize;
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
    private static final int MAX_DECIMAL4_PRECISION = 9;

    private final VariantMetadataCache metadataCache;
    private final int position;
    @Nullable
    private Metadata storedMetadata;
    @Nullable
    private Map<Slice, Integer> addedFieldIds;

    private ShreddedVariantReconstructor(VariantMetadataCache metadataCache, int position)
    {
        this.metadataCache = requireNonNull(metadataCache, "metadataCache is null");
        this.position = position;
    }

    static Variant reconstruct(VariantMetadataCache metadataCache, VariantShreddingSchema schema, ShreddedVariantNode root, int position)
    {
        ShreddedVariantReconstructor reconstructor = new ShreddedVariantReconstructor(metadataCache, position);
        return reconstructor.toVariant(reconstructor.encodeRoot(schema, root));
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
        return reconstructor.toVariant(reconstructor.encodeOrVariantNull(schema.elementSchema(), node.getElementNode(), start + index));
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
        for (int position = 0; position < positionCount; position++) {
            if (valueIsValid != null && !Bitmap.isSet(valueIsValid, 0, position)) {
                valuesBuilder.appendNull();
                continue;
            }
            ShreddedVariantReconstructor reconstructor = new ShreddedVariantReconstructor(metadataCache, position);
            valuesBuilder.writeEntry(reconstructor.encodeRoot(schema, root));
            if (reconstructor.addedFieldIds != null) {
                if (extendedMetadata == null) {
                    extendedMetadata = new Slice[positionCount];
                }
                extendedMetadata[position] = reconstructor.metadata().toSlice();
            }
        }

        Block metadata = storedMetadata;
        if (extendedMetadata != null) {
            VariableWidthBlockBuilder metadataBuilder = new VariableWidthBlockBuilder(null, positionCount, (int) min(MAX_ARRAY_SIZE, storedMetadata.getSizeInBytes()));
            for (int position = 0; position < positionCount; position++) {
                if (extendedMetadata[position] != null) {
                    metadataBuilder.writeEntry(extendedMetadata[position]);
                }
                else {
                    metadataBuilder.append(storedMetadata.getUnderlyingValueBlock(), storedMetadata.getUnderlyingValuePosition(position));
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

    private Slice encodeRoot(VariantShreddingSchema schema, ShreddedVariantNode root)
    {
        if (!root.hasTypedValue(position)) {
            // The whole row is in binary form, so like the row of an unshredded block, it is checked by the code that reads it
            Slice value = root.getUntypedValue(position);
            return value == null ? Variant.NULL_VALUE.data() : value;
        }
        return encode(schema, root, position);
    }

    private Slice encodeOrVariantNull(VariantShreddingSchema schema, ShreddedVariantNode node, int nodePosition)
    {
        Slice value = encode(schema, node, nodePosition);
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
        return switch (node) {
            case UntypedNode _ -> throw new IllegalStateException("Untyped node has a typed value");
            case PrimitiveNode primitiveNode -> encodePrimitive(((PrimitiveSchema) schema).typedValueType(), primitiveNode.getTypedValues(), nodePosition);
            case ObjectNode objectNode -> encodeShreddedObject((ObjectSchema) schema, objectNode, nodePosition);
            case ArrayNode arrayNode -> encodeShreddedArray((ArraySchema) schema, arrayNode, nodePosition);
        };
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

    private record ObjectField(Slice name, int id, Slice value) {}

    private Slice encodeShreddedObject(ObjectSchema schema, ObjectNode node, int nodePosition)
    {
        List<ObjectField> fields = new ArrayList<>(schema.fields().size());
        for (int i = 0; i < schema.fields().size(); i++) {
            ObjectSchema.Field field = schema.fields().get(i);
            Slice value = encode(field.schema(), node.getFieldNode(i), nodePosition);
            if (value != null) {
                fields.add(new ObjectField(field.name(), fieldId(field.name()), value));
            }
        }

        Slice residual = node.getUntypedValue(nodePosition);
        if (residual != null) {
            Metadata metadata = storedMetadata();
            Variant.from(metadata, checkComplete(residual)).objectFields().forEach(field -> {
                // TODO: a malformed field id still fails here with IndexOutOfBoundsException
                Slice name = metadata.get(field.fieldId());
                // A residual object must not contain a field that has its own column. If it does anyway, the column wins,
                // which is also the rule for reading a single field.
                if (schema.fieldIndex(name) < 0) {
                    fields.add(new ObjectField(name, field.fieldId(), checkComplete(field.value().data())));
                }
            });
            fields.sort(Comparator.comparing(ObjectField::name));
        }
        if (fields.isEmpty()) {
            return Variant.EMPTY_OBJECT.data();
        }

        int maxFieldId = 0;
        int totalValuesLength = 0;
        for (ObjectField field : fields) {
            maxFieldId = max(maxFieldId, field.id());
            totalValuesLength = addExact(totalValuesLength, field.value().length());
        }
        Slice output = Slices.allocate(encodedObjectSize(maxFieldId, fields.size(), totalValuesLength));
        encodeObject(fields.size(), i -> fields.get(i).id(), i -> fields.get(i).value(), output, 0);
        return output;
    }

    private Slice encodeShreddedArray(ArraySchema schema, ArrayNode node, int nodePosition)
    {
        int start = node.getRawOffsets()[nodePosition];
        int end = node.getRawOffsets()[nodePosition + 1];
        if (start == end) {
            return Variant.EMPTY_ARRAY.data();
        }
        List<Slice> elements = new ArrayList<>(end - start);
        int totalElementsLength = 0;
        for (int elementPosition = start; elementPosition < end; elementPosition++) {
            Slice element = encodeOrVariantNull(schema.elementSchema(), node.getElementNode(), elementPosition);
            elements.add(element);
            totalElementsLength = addExact(totalElementsLength, element.length());
        }
        Slice output = Slices.allocate(encodedArraySize(elements.size(), totalElementsLength));
        encodeArray(elements, output, 0);
        return output;
    }

    private Metadata storedMetadata()
    {
        if (storedMetadata == null) {
            storedMetadata = metadataCache.getMetadata(position);
        }
        return storedMetadata;
    }

    private int fieldId(Slice name)
    {
        int id = storedMetadata().id(name);
        if (id >= 0) {
            return id;
        }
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

    private static Slice encodePrimitive(Type type, Block block, int position)
    {
        return switch (type) {
            case BooleanType booleanType -> Variant.ofBoolean(booleanType.getBoolean(block, position)).data();
            case TinyintType tinyintType -> Variant.ofByte(tinyintType.getByte(block, position)).data();
            case SmallintType smallintType -> Variant.ofShort(smallintType.getShort(block, position)).data();
            case IntegerType integerType -> Variant.ofInt(integerType.getInt(block, position)).data();
            case BigintType bigintType -> Variant.ofLong(bigintType.getLong(block, position)).data();
            case RealType realType -> Variant.ofFloat(realType.getFloat(block, position)).data();
            case DoubleType doubleType -> Variant.ofDouble(doubleType.getDouble(block, position)).data();
            case DecimalType decimalType -> encodeDecimal(decimalType, block, position);
            case DateType dateType -> Variant.ofDate(dateType.getInt(block, position)).data();
            case TimeType timeType -> Variant.ofTimeMicrosNtz(timeType.getLong(block, position) / PICOSECONDS_PER_MICROSECOND).data();
            case TimestampType timestampType -> encodeTimestamp(timestampType, block, position);
            case TimestampWithTimeZoneType timestampType -> encodeTimestampWithTimeZone(timestampType, block, position);
            case VarcharType varcharType -> Variant.ofString(varcharType.getSlice(block, position)).data();
            case VarbinaryType varbinaryType -> Variant.ofBinary(varbinaryType.getSlice(block, position)).data();
            case UuidType uuidType -> Variant.ofUuid(uuidType.getSlice(block, position)).data();
            default -> throw new IllegalArgumentException("Variant values cannot be shredded as " + type);
        };
    }

    /// The shredding specification ties the binary decimal width to the precision of the column, not of the value.
    private static Slice encodeDecimal(DecimalType type, Block block, int position)
    {
        if (type.getPrecision() <= MAX_DECIMAL4_PRECISION) {
            Slice output = Slices.allocate(ENCODED_DECIMAL4_SIZE);
            encodeDecimal4(toIntExact(type.getLong(block, position)), type.getScale(), output, 0);
            return output;
        }
        if (type.getPrecision() <= MAX_SHORT_PRECISION) {
            Slice output = Slices.allocate(ENCODED_DECIMAL8_SIZE);
            encodeDecimal8(type.getLong(block, position), type.getScale(), output, 0);
            return output;
        }
        Slice output = Slices.allocate(ENCODED_DECIMAL16_SIZE);
        encodeDecimal16((Int128) type.getObject(block, position), type.getScale(), output, 0);
        return output;
    }

    private static Slice encodeTimestamp(TimestampType type, Block block, int position)
    {
        if (type.isShort()) {
            return Variant.ofTimestampMicrosNtz(type.getLong(block, position)).data();
        }
        LongTimestamp timestamp = (LongTimestamp) type.getObject(block, position);
        return Variant.ofTimestampNanosNtz(rescale(timestamp.getEpochMicros(), NANOSECONDS_PER_MICROSECOND, timestamp.getPicosOfMicro() / PICOSECONDS_PER_NANOSECOND)).data();
    }

    private static Slice encodeTimestampWithTimeZone(TimestampWithTimeZoneType type, Block block, int position)
    {
        LongTimestampWithTimeZone timestamp = (LongTimestampWithTimeZone) type.getObject(block, position);
        if (type.getPrecision() == 6) {
            return Variant.ofTimestampMicrosUtc(rescale(timestamp.getEpochMillis(), MICROSECONDS_PER_MILLISECOND, timestamp.getPicosOfMilli() / PICOSECONDS_PER_MICROSECOND)).data();
        }
        return Variant.ofTimestampNanosUtc(rescale(timestamp.getEpochMillis(), NANOSECONDS_PER_MILLISECOND, timestamp.getPicosOfMilli() / PICOSECONDS_PER_NANOSECOND)).data();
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
