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
import io.airlift.slice.Slices;
import io.trino.spi.block.ArrayBlock;
import io.trino.spi.block.Bitmap;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.RowBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.VariableWidthBlockBuilder;
import io.trino.spi.block.VariantBlock;
import io.trino.spi.block.VariantShreddingSchema;
import io.trino.spi.block.VariantShreddingSchema.ArraySchema;
import io.trino.spi.block.VariantShreddingSchema.ObjectSchema;
import io.trino.spi.block.VariantShreddingSchema.PrimitiveSchema;
import io.trino.spi.block.VariantShreddingSchema.UntypedSchema;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.BooleanType;
import io.trino.spi.type.DateType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.DoubleType;
import io.trino.spi.type.Int128;
import io.trino.spi.type.IntegerType;
import io.trino.spi.type.LongTimestamp;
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
import io.trino.spi.variant.Header.BasicType;
import io.trino.spi.variant.Header.PrimitiveType;
import io.trino.spi.variant.Metadata;
import io.trino.spi.variant.Variant;
import io.trino.spi.variant.VariantDecoder;
import io.trino.spi.variant.VariantDecoder.ArrayLayout;
import io.trino.spi.variant.VariantDecoder.ObjectHeader;
import jakarta.annotation.Nullable;

import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.primitives.Ints.ensureCapacity;
import static com.google.common.primitives.Longs.ensureCapacity;
import static io.trino.spi.block.Bitmap.hasUnsetBit;
import static io.trino.spi.block.Bitmap.isSet;
import static io.trino.spi.block.Bitmap.wordsForBits;
import static io.trino.spi.type.DateTimeEncoding.unpackMillisUtc;
import static io.trino.spi.type.Decimals.overflows;
import static io.trino.spi.type.LongTimestampWithTimeZone.fromEpochMillisAndFraction;
import static io.trino.spi.type.TimeZoneKey.UTC_KEY;
import static io.trino.spi.type.Timestamps.MICROSECONDS_PER_DAY;
import static io.trino.spi.type.Timestamps.MICROSECONDS_PER_MILLISECOND;
import static io.trino.spi.type.Timestamps.NANOSECONDS_PER_MICROSECOND;
import static io.trino.spi.type.Timestamps.NANOSECONDS_PER_MILLISECOND;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_MICROSECOND;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_NANOSECOND;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.variant.VariantEncoder.encodeObjectHeading;
import static io.trino.spi.variant.VariantEncoder.encodedObjectSize;
import static java.lang.Math.floorDiv;
import static java.lang.Math.floorMod;
import static java.lang.Math.max;
import static java.util.Objects.requireNonNull;

/// Splits variants in binary form into the columns of a shredding schema.
///
/// A value that does not have the type of its column stays in binary form, as do the fields of an object that do not have
/// their own column. These values refer to the names in the metadata of the row by id, so the metadata must be stored as is.
///
/// An integer is stored in a column of a larger integer type, because variants with the same integer value are equal. All
/// other values need the exact type, because the conversion would change the value or the way it is formatted. A few values
/// are outside the range of the Trino type, which stores a timestamp with time zone with fewer bits than a variant does.
/// They stay in binary form too, because the typed column could not be written or read.
///
/// An object can repeat a field, for example after a cast from a row with two fields of the same name. A column has only
/// one value, so the first one is written, whether or not the field has its own column. An object inside of a value that is
/// stored whole keeps its repeated fields.
final class VariantShredder
{
    // Every column below an array takes a slot for every element, even if the element does not have the field, so a small
    // array of nulls can take gigabytes. A page of 1 MB reaches this limit only when it has 16 columns for each byte of its
    // elements. A field takes at least 3 bytes and has two columns, so this needs objects with less than 5% of the fields.
    private static final int MAX_ELEMENT_SLOTS = 1 << 24;
    private static final int EXPECTED_BYTES_PER_ENTRY = 8;
    private static final int UUID_BYTES = 16;
    // A timestamp with time zone packs the milliseconds and the time zone into one long
    private static final long MIN_MILLIS_UTC = unpackMillisUtc(Long.MIN_VALUE);
    private static final long MAX_MILLIS_UTC = unpackMillisUtc(Long.MAX_VALUE);

    private final FieldNameCache fieldNames = new FieldNameCache();
    // Reused by all objects, because each one is written before the object around it uses the buffer
    private Slice residualObject = Slices.EMPTY_SLICE;
    private long remainingElementSlots = MAX_ELEMENT_SLOTS;

    private VariantShredder() {}

    /// Returns the metadata column, the untyped column of the root value, and its typed column. They are null where the
    /// variant is null.
    ///
    /// @param block a variant block or a dictionary of variants, where only the positions of the block are shredded
    /// @param variantIsPresent the positions that are not null, or null if there are no nulls
    public static List<Block> shred(Block block, VariantShreddingSchema schema, @Nullable long[] variantIsPresent)
    {
        VariantBlock variants = (VariantBlock) block.getUnderlyingValueBlock();
        // The names that a shredded block does not store are only added when a row is decoded
        MetadataColumnBuilder decodedMetadata = variants.isShredded() ? new MetadataColumnBuilder(block.getPositionCount()) : null;
        ValueShredder root = new VariantShredder().createShredder(schema, block.getPositionCount());
        for (int position = 0; position < block.getPositionCount(); position++) {
            if (variantIsPresent != null && !isSet(variantIsPresent, 0, position)) {
                if (decodedMetadata != null) {
                    decodedMetadata.appendNull();
                }
                continue;
            }
            Variant variant = variants.getVariant(block.getUnderlyingValuePosition(position));
            if (decodedMetadata != null) {
                decodedMetadata.append(variant.metadata());
            }
            root.append(position, variant.metadata(), variant.data(), 0);
        }
        return ImmutableList.<Block>builder()
                .add(decodedMetadata == null ? maskNullVariantMetadata(getMetadata(block), variantIsPresent) : decodedMetadata.build())
                .addAll(root.build(block.getPositionCount()))
                .build();
    }

    private static Block getMetadata(Block block)
    {
        return switch (block) {
            case VariantBlock variantBlock -> variantBlock.getMetadata();
            case DictionaryBlock dictionaryBlock -> dictionaryBlock.createProjection(((VariantBlock) dictionaryBlock.getDictionary()).getMetadata());
            default -> throw new IllegalArgumentException("Unexpected block type: " + block.getClass().getSimpleName());
        };
    }

    /// The metadata of a null variant is not defined, but the field of a null row must be null.
    static Block maskNullVariantMetadata(Block metadata, @Nullable long[] variantIsPresent)
    {
        if (variantIsPresent == null || !hasMetadataOfNullVariant(metadata, variantIsPresent)) {
            return metadata;
        }
        int nullPosition = metadata.getPositionCount();
        int[] positions = new int[metadata.getPositionCount()];
        for (int position = 0; position < positions.length; position++) {
            positions[position] = isSet(variantIsPresent, 0, position) ? position : nullPosition;
        }
        return DictionaryBlock.create(positions.length, metadata.copyWithAppendedNull(), positions);
    }

    private static boolean hasMetadataOfNullVariant(Block metadata, long[] variantIsPresent)
    {
        for (int position = 0; position < metadata.getPositionCount(); position++) {
            if (!isSet(variantIsPresent, 0, position) && !metadata.isNull(position)) {
                return true;
            }
        }
        return false;
    }

    static RowBlock toRowBlock(int positionCount, @Nullable long[] rowIsPresent, List<Block> columns)
    {
        return RowBlock.fromNotNullSuppressedFieldBlocks(positionCount, toValidity(positionCount, rowIsPresent), columns.toArray(Block[]::new));
    }

    /// Returns the validity for a block, which is empty when there are no nulls, because such a block is much faster to write.
    static Optional<long[]> toValidity(int positionCount, @Nullable long[] isPresent)
    {
        return Optional.ofNullable(isPresent).filter(bitmap -> hasUnsetBit(bitmap, 0, positionCount));
    }

    private ValueShredder createShredder(VariantShreddingSchema schema, int expectedPositions)
    {
        return switch (schema) {
            case UntypedSchema _ -> new ValueShredder(expectedPositions);
            case PrimitiveSchema(Type type, _) -> new PrimitiveShredder(type, expectedPositions);
            case ObjectSchema objectSchema -> new ObjectShredder(objectSchema, expectedPositions);
            case ArraySchema(VariantShreddingSchema elementSchema, _) -> new ArrayShredder(elementSchema, expectedPositions);
        };
    }

    /// Returns the number of columns that have a slot for every value. The columns below an array have a slot for every element.
    private static int columnCount(VariantShreddingSchema schema)
    {
        return switch (schema) {
            case UntypedSchema _ -> 1;
            case PrimitiveSchema _, ArraySchema _ -> 2;
            case ObjectSchema objectSchema -> 1 + objectSchema.fields().stream()
                    .mapToInt(field -> columnCount(field.schema()))
                    .sum();
        };
    }

    /// Collects the metadata of variants that are decoded row by row. Rows normally share a few values, which are stored once.
    private static final class MetadataColumnBuilder
    {
        private final VariableWidthBlockBuilder values;
        private final Map<Metadata, Integer> idsByMetadata = new HashMap<>();
        private final int[] ids;
        private int positionCount;
        private int nullId = -1;
        @Nullable
        private Metadata lastMetadata;
        private int lastId;

        public MetadataColumnBuilder(int positionCount)
        {
            values = new VariableWidthBlockBuilder(null, 1, 0);
            ids = new int[positionCount];
        }

        public void append(Metadata metadata)
        {
            if (metadata != lastMetadata) {
                lastMetadata = metadata;
                lastId = idsByMetadata.computeIfAbsent(metadata, _ -> {
                    values.writeEntry(metadata.toSlice());
                    return values.getPositionCount() - 1;
                });
            }
            ids[positionCount] = lastId;
            positionCount++;
        }

        public void appendNull()
        {
            if (nullId < 0) {
                nullId = values.getPositionCount();
                values.appendNull();
            }
            ids[positionCount] = nullId;
            positionCount++;
        }

        public Block build()
        {
            return DictionaryBlock.create(positionCount, values.build(), ids);
        }
    }

    /// Shreds the values for one position in the schema. Positions are added in ascending order, and a position that is
    /// left out has a missing value.
    private static class ValueShredder
    {
        private final ColumnBuilder untypedValues;
        private int nextPosition;

        public ValueShredder(int expectedPositions)
        {
            untypedValues = new ColumnBuilder(VARBINARY, expectedPositions);
        }

        public final void append(int position, Metadata metadata, Slice data, int offset)
        {
            if (position < nextPosition) {
                // The field is repeated
                return;
            }
            nextPosition = position + 1;
            if (!appendTyped(position, metadata, data, offset)) {
                appendUntyped(position, data, offset, VariantDecoder.valueSize(data, offset));
            }
        }

        /// Returns false if the value does not have the type of the column, and nothing was added.
        protected boolean appendTyped(int position, Metadata metadata, Slice data, int offset)
        {
            return false;
        }

        protected final void appendUntyped(int position, Slice data, int offset, int length)
        {
            VARBINARY.writeSlice(untypedValues.moveTo(position), data, offset, length);
        }

        public final List<Block> build(int positionCount)
        {
            return ImmutableList.<Block>builder()
                    .add(untypedValues.build(positionCount))
                    .addAll(buildTyped(positionCount).stream().iterator())
                    .build();
        }

        protected Optional<Block> buildTyped(int positionCount)
        {
            return Optional.empty();
        }
    }

    private static final class PrimitiveShredder
            extends ValueShredder
    {
        private final Type type;
        private final ColumnBuilder typedValues;

        public PrimitiveShredder(Type type, int expectedPositions)
        {
            super(expectedPositions);
            this.type = requireNonNull(type, "type is null");
            typedValues = new ColumnBuilder(type, expectedPositions);
        }

        @Override
        protected boolean appendTyped(int position, Metadata metadata, Slice data, int offset)
        {
            byte header = data.getByte(offset);
            PrimitiveType primitiveType = switch (Header.getBasicType(header)) {
                case PRIMITIVE -> Header.getPrimitiveType(header);
                case SHORT_STRING -> PrimitiveType.STRING;
                case OBJECT, ARRAY -> null;
            };
            if (primitiveType == null) {
                return false;
            }

            return switch (primitiveType) {
                case NULL -> false;
                case BOOLEAN_TRUE, BOOLEAN_FALSE -> {
                    if (!(type instanceof BooleanType booleanType)) {
                        yield false;
                    }
                    booleanType.writeBoolean(typedValues.moveTo(position), primitiveType == PrimitiveType.BOOLEAN_TRUE);
                    yield true;
                }
                case INT8 -> appendInteger(position, Byte.BYTES, VariantDecoder.getByte(data, offset));
                case INT16 -> appendInteger(position, Short.BYTES, VariantDecoder.getShort(data, offset));
                case INT32 -> appendInteger(position, Integer.BYTES, VariantDecoder.getInt(data, offset));
                case INT64 -> appendInteger(position, Long.BYTES, VariantDecoder.getLong(data, offset));
                case FLOAT -> {
                    if (!(type instanceof RealType realType)) {
                        yield false;
                    }
                    realType.writeFloat(typedValues.moveTo(position), VariantDecoder.getFloat(data, offset));
                    yield true;
                }
                case DOUBLE -> {
                    if (!(type instanceof DoubleType doubleType)) {
                        yield false;
                    }
                    doubleType.writeDouble(typedValues.moveTo(position), VariantDecoder.getDouble(data, offset));
                    yield true;
                }
                case DECIMAL4, DECIMAL8, DECIMAL16 -> appendDecimal(position, primitiveType, data, offset);
                case DATE -> {
                    if (!(type instanceof DateType dateType)) {
                        yield false;
                    }
                    dateType.writeInt(typedValues.moveTo(position), VariantDecoder.getDate(data, offset));
                    yield true;
                }
                case TIME_NTZ_MICROS -> {
                    if (!(type instanceof TimeType timeType)) {
                        yield false;
                    }
                    long micros = VariantDecoder.getTimeMicros(data, offset);
                    if (micros < 0 || micros >= MICROSECONDS_PER_DAY) {
                        yield false;
                    }
                    timeType.writeLong(typedValues.moveTo(position), micros * PICOSECONDS_PER_MICROSECOND);
                    yield true;
                }
                case TIMESTAMP_NTZ_MICROS -> {
                    if (!(type instanceof TimestampType timestampType) || timestampType.getPrecision() != 6) {
                        yield false;
                    }
                    timestampType.writeLong(typedValues.moveTo(position), VariantDecoder.getTimestampMicros(data, offset));
                    yield true;
                }
                case TIMESTAMP_NTZ_NANOS -> {
                    if (!(type instanceof TimestampType timestampType) || timestampType.getPrecision() != 9) {
                        yield false;
                    }
                    long nanos = VariantDecoder.getTimestampNanos(data, offset);
                    timestampType.writeObject(
                            typedValues.moveTo(position),
                            new LongTimestamp(floorDiv(nanos, NANOSECONDS_PER_MICROSECOND), floorMod(nanos, NANOSECONDS_PER_MICROSECOND) * PICOSECONDS_PER_NANOSECOND));
                    yield true;
                }
                case TIMESTAMP_UTC_MICROS -> {
                    if (!(type instanceof TimestampWithTimeZoneType timestampType) || timestampType.getPrecision() != 6) {
                        yield false;
                    }
                    long micros = VariantDecoder.getTimestampMicros(data, offset);
                    long millis = floorDiv(micros, MICROSECONDS_PER_MILLISECOND);
                    if (millis < MIN_MILLIS_UTC || millis > MAX_MILLIS_UTC) {
                        yield false;
                    }
                    timestampType.writeObject(
                            typedValues.moveTo(position),
                            fromEpochMillisAndFraction(millis, floorMod(micros, MICROSECONDS_PER_MILLISECOND) * PICOSECONDS_PER_MICROSECOND, UTC_KEY));
                    yield true;
                }
                case TIMESTAMP_UTC_NANOS -> {
                    if (!(type instanceof TimestampWithTimeZoneType timestampType) || timestampType.getPrecision() != 9) {
                        yield false;
                    }
                    long nanos = VariantDecoder.getTimestampNanos(data, offset);
                    timestampType.writeObject(
                            typedValues.moveTo(position),
                            fromEpochMillisAndFraction(floorDiv(nanos, NANOSECONDS_PER_MILLISECOND), floorMod(nanos, NANOSECONDS_PER_MILLISECOND) * PICOSECONDS_PER_NANOSECOND, UTC_KEY));
                    yield true;
                }
                case BINARY -> {
                    if (!(type instanceof VarbinaryType varbinaryType)) {
                        yield false;
                    }
                    varbinaryType.writeSlice(typedValues.moveTo(position), data, offset + 5, data.getInt(offset + 1));
                    yield true;
                }
                case STRING -> {
                    if (!(type instanceof VarcharType varcharType)) {
                        yield false;
                    }
                    varcharType.writeSlice(typedValues.moveTo(position), data, VariantDecoder.getStringOffset(data, offset), VariantDecoder.getStringLength(data, offset));
                    yield true;
                }
                case UUID -> {
                    if (!(type instanceof UuidType uuidType)) {
                        yield false;
                    }
                    uuidType.writeSlice(typedValues.moveTo(position), data, offset + 1, UUID_BYTES);
                    yield true;
                }
            };
        }

        private boolean appendInteger(int position, int size, long value)
        {
            int columnSize = switch (type) {
                case TinyintType _ -> Byte.BYTES;
                case SmallintType _ -> Short.BYTES;
                case IntegerType _ -> Integer.BYTES;
                case BigintType _ -> Long.BYTES;
                default -> 0;
            };
            if (size > columnSize) {
                return false;
            }
            type.writeLong(typedValues.moveTo(position), value);
            return true;
        }

        private boolean appendDecimal(int position, PrimitiveType primitiveType, Slice data, int offset)
        {
            // The scale is followed by the unscaled value in little-endian order
            if (!(type instanceof DecimalType decimalType) || data.getByte(offset + 1) != decimalType.getScale()) {
                return false;
            }
            int unscaledOffset = offset + 2;
            if (primitiveType == PrimitiveType.DECIMAL16) {
                return appendUnscaled(position, decimalType, Int128.valueOf(data.getLong(unscaledOffset + Long.BYTES), data.getLong(unscaledOffset)));
            }
            long unscaled = primitiveType == PrimitiveType.DECIMAL4 ? data.getInt(unscaledOffset) : data.getLong(unscaledOffset);
            if (!decimalType.isShort()) {
                return appendUnscaled(position, decimalType, Int128.valueOf(unscaled));
            }
            if (overflows(unscaled, decimalType.getPrecision())) {
                return false;
            }
            decimalType.writeLong(typedValues.moveTo(position), unscaled);
            return true;
        }

        private boolean appendUnscaled(int position, DecimalType decimalType, Int128 unscaled)
        {
            // The first check is needed because the smallest 128-bit value does not have an absolute value
            if (overflows(unscaled) || overflows(unscaled, decimalType.getPrecision())) {
                return false;
            }
            if (decimalType.isShort()) {
                decimalType.writeLong(typedValues.moveTo(position), unscaled.toLongExact());
            }
            else {
                decimalType.writeObject(typedValues.moveTo(position), unscaled);
            }
            return true;
        }

        @Override
        protected Optional<Block> buildTyped(int positionCount)
        {
            return Optional.of(typedValues.build(positionCount));
        }
    }

    private final class ObjectShredder
            extends ValueShredder
    {
        // Every object in the schema has its own array of indexes, so metadata with very many names does not get one
        private static final int MAX_CACHED_DICTIONARY_SIZE = 4096;
        // Every row can have its own metadata, so an array is only created after one field for this many names
        private static final int NAMES_PER_FIELD = 8;
        // An index of -1 means that the field does not have a column
        private static final int UNKNOWN = -2;

        private final ObjectSchema schema;
        private final List<ValueShredder> fields;
        private long[] objectIsPresent;

        @Nullable
        private Metadata lastMetadata;
        private long lastMetadataFieldCount;
        @Nullable
        private int[] fieldIndexes;

        private int[] residualIds = new int[0];
        private int[] residualOffsets = new int[0];
        private int[] residualLengths = new int[0];

        public ObjectShredder(ObjectSchema schema, int expectedPositions)
        {
            super(expectedPositions);
            this.schema = requireNonNull(schema, "schema is null");
            fields = schema.fields().stream()
                    .map(field -> createShredder(field.schema(), expectedPositions))
                    .collect(toImmutableList());
            objectIsPresent = new long[wordsForBits(expectedPositions)];
        }

        @Override
        protected boolean appendTyped(int position, Metadata metadata, Slice data, int offset)
        {
            if (Header.getBasicType(data.getByte(offset)) != BasicType.OBJECT) {
                return false;
            }
            objectIsPresent = ensureCapacity(objectIsPresent, wordsForBits(position + 1), wordsForBits(position));
            Bitmap.set(objectIsPresent, 0, position);

            ObjectHeader object = VariantDecoder.decodeObjectHeader(data, offset);
            if (residualIds.length < object.count()) {
                residualIds = new int[object.count()];
                residualOffsets = new int[object.count()];
                residualLengths = new int[object.count()];
            }
            int[] fieldIndexes = fieldIndexes(metadata, object.count());
            Slice lastResidualName = null;
            int residualCount = 0;
            int maxResidualId = 0;
            int residualValuesLength = 0;
            for (int i = 0; i < object.count(); i++) {
                int fieldId = object.fieldId(i);
                int valueOffset = object.valueOffset(i);
                int fieldIndex = fieldIndexes == null ? UNKNOWN : fieldIndexes[fieldId];
                if (fieldIndex == UNKNOWN) {
                    fieldIndex = schema.fieldIndex(fieldNames.getName(metadata, fieldId));
                    if (fieldIndexes != null) {
                        fieldIndexes[fieldId] = fieldIndex;
                    }
                }
                if (fieldIndex >= 0) {
                    fields.get(fieldIndex).append(position, metadata, data, valueOffset);
                    continue;
                }
                // Not read again if it was needed to find the index
                Slice name = fieldNames.getName(metadata, fieldId);
                if (name.equals(lastResidualName)) {
                    // The fields are sorted by name, so a repeated field follows the first one. Its id can be different, because
                    // metadata from other writers can have a name twice.
                    continue;
                }
                lastResidualName = name;
                int length = VariantDecoder.valueSize(data, valueOffset);
                residualIds[residualCount] = fieldId;
                residualOffsets[residualCount] = valueOffset;
                residualLengths[residualCount] = length;
                residualCount++;
                maxResidualId = max(maxResidualId, fieldId);
                residualValuesLength += length;
            }

            if (residualCount > 0) {
                residualObject = Slices.ensureSize(residualObject, encodedObjectSize(maxResidualId, residualCount, residualValuesLength));
                int residualLength = encodeObjectHeading(residualCount, i -> residualIds[i], i -> residualLengths[i], residualObject, 0);
                for (int i = 0; i < residualCount; i++) {
                    residualObject.setBytes(residualLength, data, residualOffsets[i], residualLengths[i]);
                    residualLength += residualLengths[i];
                }
                appendUntyped(position, residualObject, 0, residualLength);
            }
            return true;
        }

        /// Returns the index in the schema for every field id of the metadata, or null if the indexes are not remembered. The caller
        /// replaces the unknown ones when it finds them.
        @Nullable
        private int[] fieldIndexes(Metadata metadata, int fieldCount)
        {
            if (metadata != lastMetadata) {
                lastMetadata = metadata;
                lastMetadataFieldCount = 0;
                fieldIndexes = null;
            }
            int dictionarySize = metadata.dictionarySize();
            if (fieldIndexes == null && dictionarySize <= MAX_CACHED_DICTIONARY_SIZE && lastMetadataFieldCount * NAMES_PER_FIELD >= dictionarySize) {
                fieldIndexes = new int[dictionarySize];
                Arrays.fill(fieldIndexes, UNKNOWN);
            }
            lastMetadataFieldCount += fieldCount;
            return fieldIndexes;
        }

        @Override
        protected Optional<Block> buildTyped(int positionCount)
        {
            List<Block> columns = fields.stream()
                    .flatMap(field -> field.build(positionCount).stream())
                    .collect(toImmutableList());
            return Optional.of(toRowBlock(positionCount, ensureCapacity(objectIsPresent, wordsForBits(positionCount), 0), columns));
        }
    }

    private final class ArrayShredder
            extends ValueShredder
    {
        private final ValueShredder elements;
        private final int elementColumnCount;
        private long[] arrayIsPresent;
        private int[] offsets;
        private int filledPositions;

        public ArrayShredder(VariantShreddingSchema elementSchema, int expectedPositions)
        {
            super(expectedPositions);
            elements = createShredder(elementSchema, expectedPositions);
            elementColumnCount = columnCount(elementSchema);
            arrayIsPresent = new long[wordsForBits(expectedPositions)];
            offsets = new int[expectedPositions + 1];
        }

        @Override
        protected boolean appendTyped(int position, Metadata metadata, Slice data, int offset)
        {
            if (Header.getBasicType(data.getByte(offset)) != BasicType.ARRAY) {
                return false;
            }
            ArrayLayout array = VariantDecoder.decodeArray(data, offset);
            long slots = (long) array.count() * elementColumnCount;
            if (slots > remainingElementSlots) {
                return false;
            }
            remainingElementSlots -= slots;

            arrayIsPresent = ensureCapacity(arrayIsPresent, wordsForBits(position + 1), wordsForBits(position));
            Bitmap.set(arrayIsPresent, 0, position);
            offsets = ensureCapacity(offsets, position + 2, position);
            fillOffsets(position);

            int firstElement = offsets[position];
            for (int i = 0; i < array.count(); i++) {
                elements.append(firstElement + i, metadata, data, array.elementOffset(i));
            }
            offsets[position + 1] = firstElement + array.count();
            filledPositions = position + 1;
            return true;
        }

        private void fillOffsets(int positionCount)
        {
            Arrays.fill(offsets, filledPositions, positionCount + 1, offsets[filledPositions]);
            filledPositions = positionCount;
        }

        @Override
        protected Optional<Block> buildTyped(int positionCount)
        {
            offsets = ensureCapacity(offsets, positionCount + 1, 0);
            fillOffsets(positionCount);
            int elementCount = offsets[positionCount];
            return Optional.of(ArrayBlock.fromElementBlock(
                    positionCount,
                    toValidity(positionCount, ensureCapacity(arrayIsPresent, wordsForBits(positionCount), 0)),
                    offsets,
                    toRowBlock(elementCount, null, elements.build(elementCount))));
        }
    }

    /// Builds a column where most positions can be null, without any work for the positions that are left out.
    private static final class ColumnBuilder
    {
        private final Type type;
        private final int expectedPositions;
        @Nullable
        private BlockBuilder builder;

        public ColumnBuilder(Type type, int expectedPositions)
        {
            this.type = requireNonNull(type, "type is null");
            this.expectedPositions = expectedPositions;
        }

        /// Returns the builder to write the value for the position. All positions before it that are left out are null.
        public BlockBuilder moveTo(int position)
        {
            if (builder == null) {
                builder = type.createBlockBuilder(null, expectedPositions, EXPECTED_BYTES_PER_ENTRY);
            }
            while (builder.getPositionCount() < position) {
                builder.appendNull();
            }
            return builder;
        }

        public Block build(int positionCount)
        {
            if (builder == null) {
                return RunLengthEncodedBlock.create(type.createNullBlock(), positionCount);
            }
            return moveTo(positionCount).build();
        }
    }
}
