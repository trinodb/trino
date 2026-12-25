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
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Iterables;
import io.airlift.slice.Slice;
import io.trino.spi.block.Block;
import io.trino.spi.block.VariantBlock;
import io.trino.spi.block.VariantShreddingSchema;
import io.trino.spi.block.VariantShreddingSchema.ArraySchema;
import io.trino.spi.block.VariantShreddingSchema.ObjectSchema;
import io.trino.spi.block.VariantShreddingSchema.PrimitiveSchema;
import io.trino.spi.block.VariantShreddingSchema.UntypedSchema;
import io.trino.spi.type.Type;
import io.trino.spi.variant.Header;
import io.trino.spi.variant.Header.PrimitiveType;
import io.trino.spi.variant.Metadata;
import io.trino.spi.variant.Variant;
import io.trino.spi.variant.VariantDecoder;
import io.trino.spi.variant.VariantDecoder.ArrayLayout;
import io.trino.spi.variant.VariantDecoder.ObjectHeader;
import jakarta.annotation.Nullable;

import java.math.BigDecimal;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.PriorityQueue;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.Decimals.MAX_PRECISION;
import static io.trino.spi.type.Decimals.MAX_SHORT_PRECISION;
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
import static java.lang.Math.max;
import static java.util.Comparator.comparingInt;

/// Chooses a shredding schema from sample values.
///
/// A value gets a typed column if most of the sampled values have the same type. The columns are always a loss for values
/// that are rare, so a field must be present in enough of the objects, and the number of columns and the depth are limited.
/// Variant nulls take almost no space, and count neither as a value nor as a type.
final class VariantSchemaInferrer
{
    static final int MAX_SAMPLE_ROWS = 4096;

    /// Each of these is a value with an untyped column, and most have a typed column too.
    private static final int MAX_SHREDDED_VALUES = 256;
    private static final int MAX_DEPTH = 5;

    private static final int MIN_COMMON_TYPE_PERCENT = 80;
    private static final int MIN_FIELD_PRESENCE_PERCENT = 10;
    // Stops collecting names when they are clearly the keys of a map instead of a schema, because each name takes memory
    private static final int MAX_SAMPLE_FIELDS = 4096;
    // Limits the memory for variants that nest many small maps
    private static final int MAX_SAMPLE_PLACES = 32_768;
    // The sampled rows can repeat a large array, possibly of wide objects, for example after a join
    private static final int MAX_SAMPLE_VALUES = 1 << 22;
    private static final int MAX_INT32_DECIMAL_PRECISION = 9;

    private final FieldNameCache fieldNames = new FieldNameCache();
    private int placeCount;
    private int remainingValues = MAX_SAMPLE_VALUES;
    private final ValueSample root = new ValueSample();

    private VariantSchemaInferrer() {}

    /// Returns empty if the root values do not have a common type.
    public static Optional<VariantShreddingSchema> inferSchema(List<Block> blocks)
    {
        return new VariantSchemaInferrer().infer(blocks);
    }

    private Optional<VariantShreddingSchema> infer(List<Block> blocks)
    {
        int rows = 0;
        for (Block block : blocks) {
            VariantBlock variants = (VariantBlock) block.getUnderlyingValueBlock();
            for (int position = 0; position < block.getPositionCount() && rows < MAX_SAMPLE_ROWS; position++) {
                if (!block.isNull(position)) {
                    Variant variant = variants.getVariant(block.getUnderlyingValuePosition(position));
                    root.add(variant.metadata(), variant.data(), 0, 0);
                }
                rows++;
            }
        }
        selectValues(root);
        return Optional.of(root.createSchema())
                .filter(schema -> !(schema instanceof UntypedSchema));
    }

    /// Drops fields until half of the places are free.
    ///
    /// The number of rounds has a small limit. Each round frees about half of the places below the object it finds, and
    /// that object has at least 1/32 of all places, because each of the at most [#MAX_DEPTH] steps down keeps more than
    /// half of them. At least half of the limit must be sampled again before the next call.
    private void freePlaces()
    {
        while (placeCount > MAX_SAMPLE_PLACES / 2) {
            root.findLargestObject().dropRareFields();
        }
    }

    /// Selects the most common values up to the limit. A field or an element is only considered after its parent is selected.
    private static void selectValues(ValueSample root)
    {
        record Candidate(ValueSample value, int order) {}

        PriorityQueue<Candidate> candidates = new PriorityQueue<>(comparingInt((Candidate candidate) -> candidate.value().count).reversed()
                .thenComparingInt(Candidate::order));
        candidates.add(new Candidate(root, 0));
        int candidateCount = 1;
        for (int selected = 0; selected < MAX_SHREDDED_VALUES && !candidates.isEmpty(); selected++) {
            ValueSample value = candidates.remove().value();
            value.selected = true;
            for (ValueSample child : value.shreddableChildren()) {
                candidates.add(new Candidate(child, candidateCount));
                candidateCount++;
            }
        }
    }

    private enum ValueType
    {
        BOOLEAN,
        INTEGER,
        REAL,
        DOUBLE,
        DECIMAL,
        DATE,
        TIME,
        TIMESTAMP_MICROS,
        TIMESTAMP_NANOS,
        TIMESTAMP_TZ_MICROS,
        TIMESTAMP_TZ_NANOS,
        VARCHAR,
        VARBINARY,
        UUID,
        OBJECT,
        ARRAY,
    }

    /// The sampled decimals with the same scale.
    private record DecimalSample(int count, int digits)
    {
        public DecimalSample add(DecimalSample other)
        {
            return new DecimalSample(count + other.count, max(digits, other.digits));
        }

        /// Returns the largest precision that has the same size in the file, so that a later value with more digits still fits.
        public int columnPrecision()
        {
            if (digits <= MAX_INT32_DECIMAL_PRECISION) {
                return MAX_INT32_DECIMAL_PRECISION;
            }
            if (digits <= MAX_SHORT_PRECISION) {
                return MAX_SHORT_PRECISION;
            }
            return MAX_PRECISION;
        }
    }

    /// The sampled values at one place in the variants.
    private final class ValueSample
    {
        private int count;
        private boolean selected;
        private final int[] typeCounts = new int[ValueType.values().length];
        private Type widestInteger = TINYINT;
        // The maps stay unmodifiable until there is a value, because a sample can have many places and most hold neither
        private Map<Integer, DecimalSample> decimalsByScale = ImmutableMap.of();
        private Map<Slice, ValueSample> fields = ImmutableMap.of();
        private boolean tooManyFields;
        // Set when the place was dropped while a value is added to it
        private boolean dropped;
        @Nullable
        private ValueSample element;

        public ValueSample()
        {
            placeCount++;
        }

        public void add(Metadata metadata, Slice data, int offset, int depth)
        {
            if (dropped) {
                return;
            }
            byte header = data.getByte(offset);
            ValueType type = switch (Header.getBasicType(header)) {
                case PRIMITIVE -> addPrimitive(Header.getPrimitiveType(header), data, offset);
                case SHORT_STRING -> ValueType.VARCHAR;
                case OBJECT -> {
                    if (depth < MAX_DEPTH) {
                        addFields(metadata, data, offset, depth + 1);
                    }
                    yield ValueType.OBJECT;
                }
                case ARRAY -> {
                    if (depth < MAX_DEPTH) {
                        addElements(metadata, data, offset, depth + 1);
                    }
                    yield ValueType.ARRAY;
                }
            };
            if (type != null) {
                count++;
                typeCounts[type.ordinal()]++;
            }
        }

        /// Returns null for a Variant null.
        @Nullable
        private ValueType addPrimitive(PrimitiveType type, Slice data, int offset)
        {
            return switch (type) {
                case NULL -> null;
                case BOOLEAN_TRUE, BOOLEAN_FALSE -> ValueType.BOOLEAN;
                case INT8 -> ValueType.INTEGER;
                case INT16 -> {
                    if (widestInteger == TINYINT) {
                        widestInteger = SMALLINT;
                    }
                    yield ValueType.INTEGER;
                }
                case INT32 -> {
                    if (widestInteger != BIGINT) {
                        widestInteger = INTEGER;
                    }
                    yield ValueType.INTEGER;
                }
                case INT64 -> {
                    widestInteger = BIGINT;
                    yield ValueType.INTEGER;
                }
                case FLOAT -> ValueType.REAL;
                case DOUBLE -> ValueType.DOUBLE;
                case DECIMAL4, DECIMAL8, DECIMAL16 -> {
                    BigDecimal value = VariantDecoder.getDecimal(data, offset);
                    if (decimalsByScale.isEmpty()) {
                        decimalsByScale = new HashMap<>();
                    }
                    decimalsByScale.merge(value.scale(), new DecimalSample(1, max(value.precision(), value.scale())), DecimalSample::add);
                    yield ValueType.DECIMAL;
                }
                case DATE -> ValueType.DATE;
                case TIME_NTZ_MICROS -> ValueType.TIME;
                case TIMESTAMP_NTZ_MICROS -> ValueType.TIMESTAMP_MICROS;
                case TIMESTAMP_NTZ_NANOS -> ValueType.TIMESTAMP_NANOS;
                case TIMESTAMP_UTC_MICROS -> ValueType.TIMESTAMP_TZ_MICROS;
                case TIMESTAMP_UTC_NANOS -> ValueType.TIMESTAMP_TZ_NANOS;
                case BINARY -> ValueType.VARBINARY;
                case STRING -> ValueType.VARCHAR;
                case UUID -> ValueType.UUID;
            };
        }

        private void addFields(Metadata metadata, Slice data, int offset, int depth)
        {
            if (tooManyFields) {
                return;
            }
            ObjectHeader object = VariantDecoder.decodeObjectHeader(data, offset);
            // This never stops the fields of an object, because skipping some of them would make common fields look rare
            remainingValues -= object.count();
            if (fields.isEmpty() && object.count() > 0) {
                fields = new HashMap<>();
            }
            for (int i = 0; i < object.count(); i++) {
                fields.computeIfAbsent(fieldNames.getName(metadata, object.fieldId(i)), _ -> new ValueSample());
                if (fields.size() > MAX_SAMPLE_FIELDS) {
                    dropFields();
                    return;
                }
            }
            if (placeCount > MAX_SAMPLE_PLACES) {
                // This can drop the fields of this object too
                freePlaces();
            }
            for (int i = 0; i < object.count(); i++) {
                ValueSample field = fields.get(fieldNames.getName(metadata, object.fieldId(i)));
                if (field != null) {
                    field.add(metadata, data, object.valueOffset(i), depth);
                }
            }
        }

        /// Goes down while a single field or the element has most of the places. The object where this ends has many fields
        /// that together use up the places, while the objects above it can be ordinary.
        private ValueSample findLargestObject()
        {
            ValueSample largest = this;
            int places = countPlaces();
            while (true) {
                ValueSample next = null;
                for (ValueSample child : largest.children()) {
                    int childPlaces = child.countPlaces();
                    if (childPlaces > places / 2) {
                        next = child;
                        places = childPlaces;
                        break;
                    }
                }
                if (next == null) {
                    return largest;
                }
                largest = next;
            }
        }

        private Iterable<ValueSample> children()
        {
            return element == null ? fields.values() : Iterables.concat(fields.values(), ImmutableList.of(element));
        }

        /// Returns the number of samples for this place and all places below it.
        private int countPlaces()
        {
            int count = 1;
            for (ValueSample child : children()) {
                count += child.countPlaces();
            }
            return count;
        }

        /// Drops the fields that are too rare for a column, or all fields if that frees less than half of the places.
        private void dropRareFields()
        {
            int placesToFree = countPlaces() / 2;
            int previousPlaceCount = placeCount;
            fields.values().removeIf(field -> {
                // The object that is being added is not counted yet
                if (meetsMinFieldPresence(field.count + 1)) {
                    return false;
                }
                field.drop();
                return true;
            });
            if (previousPlaceCount - placeCount < placesToFree) {
                dropFields();
                // After a few objects every field looks common, so the fields of later objects are still sampled
                tooManyFields = !meetsMinFieldPresence(1);
            }
        }

        private void dropFields()
        {
            fields.values().forEach(ValueSample::drop);
            fields = ImmutableMap.of();
            tooManyFields = true;
        }

        private void drop()
        {
            dropped = true;
            placeCount--;
            dropFields();
            if (element != null) {
                element.drop();
            }
        }

        private void addElements(Metadata metadata, Slice data, int offset, int depth)
        {
            if (element == null) {
                element = new ValueSample();
            }
            ArrayLayout array = VariantDecoder.decodeArray(data, offset);
            for (int i = 0; i < array.count() && remainingValues > 0; i++) {
                remainingValues--;
                element.add(metadata, data, array.elementOffset(i), depth);
            }
        }

        /// Returns the fields or elements that are worth their own columns, in an order that depends only on the values.
        public List<ValueSample> shreddableChildren()
        {
            return switch (commonType()) {
                case OBJECT -> shreddableFields().stream()
                        .map(Map.Entry::getValue)
                        .collect(toImmutableList());
                // Splitting an array only helps if the elements have a type
                case ARRAY -> element != null && element.canHaveTypedColumn() ? ImmutableList.of(element) : ImmutableList.of();
                case null, default -> ImmutableList.of();
            };
        }

        private boolean canHaveTypedColumn()
        {
            ValueType type = commonType();
            if (type == ValueType.OBJECT || type == ValueType.ARRAY) {
                return !shreddableChildren().isEmpty();
            }
            if (type == ValueType.DECIMAL) {
                return !(createDecimalSchema() instanceof UntypedSchema);
            }
            return type != null;
        }

        private List<Map.Entry<Slice, ValueSample>> shreddableFields()
        {
            if (tooManyFields) {
                return ImmutableList.of();
            }
            return fields.entrySet().stream()
                    .filter(field -> meetsMinFieldPresence(field.getValue().count))
                    // The name of a Parquet column is a string
                    .filter(field -> utf8Slice(field.getKey().toStringUtf8()).equals(field.getKey()))
                    .sorted(Map.Entry.comparingByKey())
                    .collect(toImmutableList());
        }

        private boolean meetsMinFieldPresence(int fieldCount)
        {
            return fieldCount > 0 && fieldCount * 100L >= typeCounts[ValueType.OBJECT.ordinal()] * (long) MIN_FIELD_PRESENCE_PERCENT;
        }

        /// Returns the type of most values, or null if there is none.
        @Nullable
        private ValueType commonType()
        {
            for (ValueType type : ValueType.values()) {
                if (isCommon(typeCounts[type.ordinal()])) {
                    return type;
                }
            }
            return null;
        }

        private boolean isCommon(int typeCount)
        {
            return typeCount > 0 && typeCount * 100L >= count * (long) MIN_COMMON_TYPE_PERCENT;
        }

        public VariantShreddingSchema createSchema()
        {
            return switch (commonType()) {
                case null -> UntypedSchema.INSTANCE;
                case BOOLEAN -> new PrimitiveSchema(BOOLEAN, true);
                case INTEGER -> new PrimitiveSchema(widestInteger, true);
                case REAL -> new PrimitiveSchema(REAL, true);
                case DOUBLE -> new PrimitiveSchema(DOUBLE, true);
                case DECIMAL -> createDecimalSchema();
                case DATE -> new PrimitiveSchema(DATE, true);
                case TIME -> new PrimitiveSchema(TIME_MICROS, true);
                case TIMESTAMP_MICROS -> new PrimitiveSchema(TIMESTAMP_MICROS, true);
                case TIMESTAMP_NANOS -> new PrimitiveSchema(TIMESTAMP_NANOS, true);
                case TIMESTAMP_TZ_MICROS -> new PrimitiveSchema(TIMESTAMP_TZ_MICROS, true);
                case TIMESTAMP_TZ_NANOS -> new PrimitiveSchema(TIMESTAMP_TZ_NANOS, true);
                case VARCHAR -> new PrimitiveSchema(VARCHAR, true);
                case VARBINARY -> new PrimitiveSchema(VARBINARY, true);
                case UUID -> new PrimitiveSchema(UUID, true);
                case OBJECT -> createObjectSchema();
                case ARRAY -> createArraySchema();
            };
        }

        /// A decimal column has one scale, and changing the scale of a value would change the way it is formatted.
        private VariantShreddingSchema createDecimalSchema()
        {
            return decimalsByScale.entrySet().stream()
                    .filter(entry -> isCommon(entry.getValue().count()))
                    .findFirst()
                    .<VariantShreddingSchema>map(entry -> new PrimitiveSchema(createDecimalType(entry.getValue().columnPrecision(), entry.getKey()), true))
                    .orElse(UntypedSchema.INSTANCE);
        }

        private VariantShreddingSchema createObjectSchema()
        {
            List<ObjectSchema.Field> schemaFields = shreddableFields().stream()
                    .filter(field -> field.getValue().selected)
                    .map(field -> new ObjectSchema.Field(field.getKey(), field.getValue().createSchema()))
                    .collect(toImmutableList());
            if (schemaFields.isEmpty()) {
                return UntypedSchema.INSTANCE;
            }
            return new ObjectSchema(schemaFields, true);
        }

        private VariantShreddingSchema createArraySchema()
        {
            if (element == null || !element.selected) {
                return UntypedSchema.INSTANCE;
            }
            VariantShreddingSchema elementSchema = element.createSchema();
            if (elementSchema instanceof UntypedSchema) {
                // The array would be split without getting a typed column
                return UntypedSchema.INSTANCE;
            }
            return new ArraySchema(elementSchema, true);
        }
    }
}
