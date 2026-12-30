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
package io.trino.block;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.spi.block.Bitmap;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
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
import io.trino.spi.type.Int128;
import io.trino.spi.type.LongTimestamp;
import io.trino.spi.type.Type;
import io.trino.spi.variant.Header.BasicType;
import io.trino.spi.variant.Metadata;
import io.trino.spi.variant.ObjectFieldIdValue;
import io.trino.spi.variant.Variant;
import jakarta.annotation.Nullable;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.UUID;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DateTimeEncoding.unpackMillisUtc;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.LongTimestampWithTimeZone.fromEpochMillisAndFraction;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TimeType.TIME_MICROS;
import static io.trino.spi.type.TimeZoneKey.UTC_KEY;
import static io.trino.spi.type.TimestampType.TIMESTAMP_MICROS;
import static io.trino.spi.type.TimestampType.TIMESTAMP_NANOS;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_MICROS;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_NANOS;
import static io.trino.spi.type.Timestamps.MICROSECONDS_PER_DAY;
import static io.trino.spi.type.Timestamps.MICROSECONDS_PER_MILLISECOND;
import static io.trino.spi.type.Timestamps.NANOSECONDS_PER_MICROSECOND;
import static io.trino.spi.type.Timestamps.NANOSECONDS_PER_MILLISECOND;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_MICROSECOND;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_NANOSECOND;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.TypeUtils.writeNativeValue;
import static io.trino.spi.type.UuidType.UUID;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VariantType.VARIANT;
import static io.trino.spi.variant.VariantEncoder.encodeObject;
import static io.trino.spi.variant.VariantEncoder.encodedObjectSize;
import static java.lang.Float.floatToIntBits;
import static java.lang.Math.floorDiv;
import static java.lang.Math.floorMod;
import static java.lang.Math.max;
import static org.assertj.core.api.Assertions.assertThat;

/// Shreds variants the way a Parquet writer does, and generates random variants and shredding schemas.
public final class ShreddedVariantTesting
{
    /// The names of the fields in random schemas and values
    public static final List<Slice> FIELD_NAMES = ImmutableList.of(utf8Slice("a"), utf8Slice("ab"), utf8Slice("b"), utf8Slice("c d"), utf8Slice("z"), utf8Slice("\u00e9"));
    /// One type of every kind that a column of a shredded variant can have
    public static final List<Type> PRIMITIVE_TYPES = ImmutableList.of(
            BOOLEAN,
            TINYINT,
            SMALLINT,
            INTEGER,
            BIGINT,
            REAL,
            DOUBLE,
            createDecimalType(9, 2),
            createDecimalType(18, 4),
            createDecimalType(38, 10),
            DATE,
            TIME_MICROS,
            TIMESTAMP_MICROS,
            TIMESTAMP_NANOS,
            TIMESTAMP_TZ_MICROS,
            TIMESTAMP_TZ_NANOS,
            VARCHAR,
            VARBINARY,
            UUID);

    /// Valid values at the limits of a variant, which can be beyond the limits of the Trino type, and integers at the limits of the
    /// next narrower type.
    private static final Map<Type, List<Variant>> BOUNDARY_VALUES = ImmutableMap.<Type, List<Variant>>builder()
            .put(SMALLINT, IntStream.of(Short.MIN_VALUE, Short.MAX_VALUE, Byte.MIN_VALUE, Byte.MAX_VALUE, Byte.MIN_VALUE - 1, Byte.MAX_VALUE + 1).mapToObj(value -> Variant.ofShort((short) value)).collect(toImmutableList()))
            .put(INTEGER, IntStream.of(Integer.MIN_VALUE, Integer.MAX_VALUE, Short.MIN_VALUE, Short.MAX_VALUE, Short.MIN_VALUE - 1, Short.MAX_VALUE + 1).mapToObj(Variant::ofInt).collect(toImmutableList()))
            .put(BIGINT, LongStream.of(Long.MIN_VALUE, Long.MAX_VALUE, Integer.MIN_VALUE, Integer.MAX_VALUE, Integer.MIN_VALUE - 1L, Integer.MAX_VALUE + 1L).mapToObj(Variant::ofLong).collect(toImmutableList()))
            .put(REAL, ImmutableList.of(Variant.ofFloat(-0.0f), Variant.ofFloat(Float.NEGATIVE_INFINITY)))
            .put(DOUBLE, ImmutableList.of(Variant.ofDouble(-0.0), Variant.ofDouble(Double.NEGATIVE_INFINITY)))
            .put(DATE, ImmutableList.of(Variant.ofDate(Integer.MIN_VALUE), Variant.ofDate(Integer.MAX_VALUE)))
            .put(TIME_MICROS, ImmutableList.of(Variant.ofTimeMicrosNtz(0), Variant.ofTimeMicrosNtz(MICROSECONDS_PER_DAY - 1)))
            .put(TIMESTAMP_MICROS, ImmutableList.of(Variant.ofTimestampMicrosNtz(Long.MIN_VALUE), Variant.ofTimestampMicrosNtz(Long.MAX_VALUE)))
            .put(TIMESTAMP_NANOS, ImmutableList.of(Variant.ofTimestampNanosNtz(Long.MIN_VALUE), Variant.ofTimestampNanosNtz(Long.MAX_VALUE)))
            .put(TIMESTAMP_TZ_MICROS, ImmutableList.of(Variant.ofTimestampMicrosUtc(Long.MIN_VALUE), Variant.ofTimestampMicrosUtc(Long.MAX_VALUE)))
            .put(TIMESTAMP_TZ_NANOS, ImmutableList.of(Variant.ofTimestampNanosUtc(Long.MIN_VALUE), Variant.ofTimestampNanosUtc(Long.MAX_VALUE)))
            .buildOrThrow();

    private ShreddedVariantTesting() {}

    /// Creates a block that is not shredded, where a null element is a SQL null.
    public static VariantBlock createVariantBlock(List<Variant> values)
    {
        BlockBuilder builder = VARIANT.createBlockBuilder(null, values.size());
        for (Variant value : values) {
            if (value == null) {
                builder.appendNull();
            }
            else {
                VARIANT.writeObject(builder, value);
            }
        }
        return (VariantBlock) builder.buildValueBlock();
    }

    /// Replaces the integers in the result of [Variant#toObject()] with values of type long. An integer can be written to a
    /// column of a larger type, which does not change the value of a variant.
    public static Object widenIntegers(Object value)
    {
        return switch (value) {
            case Byte _, Short _, Integer _ -> ((Number) value).longValue();
            case List<?> list -> Lists.transform(list, ShreddedVariantTesting::widenIntegers);
            case Map<?, ?> map -> Maps.transformValues(map, ShreddedVariantTesting::widenIntegers);
            case null, default -> value;
        };
    }

    /// Shreds the values, where a null element is a SQL null.
    ///
    /// The stored metadata normally holds every field name of the row. Otherwise, it only holds the names needed by the
    /// untyped values, as written by engines that do not follow the specification.
    public static VariantBlock shred(List<Variant> values, VariantShreddingSchema schema, boolean completeMetadata)
    {
        int positionCount = values.size();
        Shredder shredder = new Shredder(positionCount);
        ShreddedVariantNode root = shredder.shred(schema, values, IntStream.range(0, positionCount).toArray());

        BlockBuilder metadataBuilder = VARBINARY.createBlockBuilder(null, positionCount);
        long[] valueIsValid = new long[Bitmap.wordsForBits(positionCount)];
        for (int position = 0; position < positionCount; position++) {
            Variant value = values.get(position);
            if (value == null) {
                metadataBuilder.appendNull();
                continue;
            }
            Bitmap.set(valueIsValid, 0, position);
            Metadata metadata = value.metadata();
            if (!completeMetadata) {
                // Dropping names from the end keeps the ids of the remaining names
                metadata = Metadata.of(IntStream.range(0, shredder.usedNameCounts[position])
                        .mapToObj(metadata::get)
                        .collect(toImmutableList()));
            }
            VARBINARY.writeSlice(metadataBuilder, metadata.toSlice());
        }
        return VariantBlock.createShredded(positionCount, metadataBuilder.build(), schema, root, Optional.of(valueIsValid));
    }

    /// Verifies that everything read from the block so far was read row by row, without converting the whole block to
    /// binary form, and then converts the block.
    public static void assertNotConvertedAndConvert(VariantBlock block)
    {
        assertThat(block.isShredded()).isTrue();
        long retainedSize = block.getRetainedSizeInBytes();
        Block values = block.getValues();
        assertThat(block.getRetainedSizeInBytes()).isGreaterThanOrEqualTo(retainedSize + values.getRetainedSizeInBytes());
    }

    private static class Shredder
    {
        /// Number of leading names of the row's metadata that are referenced by untyped values
        private final int[] usedNameCounts;

        public Shredder(int rowCount)
        {
            usedNameCounts = new int[rowCount];
        }

        /// @param values the values at this level, or null where the value is missing
        /// @param rows the row each value belongs to
        public ShreddedVariantNode shred(VariantShreddingSchema schema, List<Variant> values, int[] rows)
        {
            return switch (schema) {
                case UntypedSchema _ -> {
                    BlockBuilder untypedValues = VARBINARY.createBlockBuilder(null, values.size());
                    for (int position = 0; position < values.size(); position++) {
                        writeUntyped(untypedValues, values.get(position), rows[position]);
                    }
                    yield new UntypedNode(untypedValues.build());
                }
                case PrimitiveSchema(Type type, _) -> shredPrimitives(type, values, rows);
                case ObjectSchema objectSchema -> shredObjects(objectSchema, values, rows);
                case ArraySchema(VariantShreddingSchema elementSchema, _) -> shredArrays(elementSchema, values, rows);
            };
        }

        private PrimitiveNode shredPrimitives(Type type, List<Variant> values, int[] rows)
        {
            BlockBuilder untypedValues = VARBINARY.createBlockBuilder(null, values.size());
            BlockBuilder typedValues = type.createBlockBuilder(null, values.size());
            for (int position = 0; position < values.size(); position++) {
                Variant value = values.get(position);
                Object typedValue = value == null ? null : toTypedValue(type, value);
                writeNativeValue(type, typedValues, typedValue);
                writeUntyped(untypedValues, typedValue == null ? value : null, rows[position]);
            }
            return new PrimitiveNode(emptyIfAllNull(untypedValues.build()), typedValues.build());
        }

        private ObjectNode shredObjects(ObjectSchema schema, List<Variant> values, int[] rows)
        {
            List<List<Variant>> fieldValues = schema.fields().stream()
                    .<List<Variant>>map(_ -> new ArrayList<>(Collections.nCopies(values.size(), null)))
                    .toList();
            BlockBuilder untypedValues = VARBINARY.createBlockBuilder(null, values.size());
            long[] objectIsPresent = new long[Bitmap.wordsForBits(values.size())];
            for (int position = 0; position < values.size(); position++) {
                Variant value = values.get(position);
                if (value == null || value.basicType() != BasicType.OBJECT) {
                    writeUntyped(untypedValues, value, rows[position]);
                    continue;
                }

                Bitmap.set(objectIsPresent, 0, position);
                List<ObjectFieldIdValue> residualFields = new ArrayList<>();
                for (ObjectFieldIdValue field : value.objectFields().toList()) {
                    int fieldIndex = schema.fieldIndex(value.metadata().get(field.fieldId()));
                    if (fieldIndex >= 0) {
                        fieldValues.get(fieldIndex).set(position, field.value());
                    }
                    else {
                        residualFields.add(field);
                    }
                }
                writeUntyped(untypedValues, residualFields.isEmpty() ? null : createObject(value.metadata(), residualFields), rows[position]);
            }

            ShreddedVariantNode[] fieldNodes = new ShreddedVariantNode[fieldValues.size()];
            for (int i = 0; i < fieldNodes.length; i++) {
                fieldNodes[i] = shred(schema.fields().get(i).schema(), fieldValues.get(i), rows);
            }
            return new ObjectNode(values.size(), emptyIfAllNull(untypedValues.build()), Optional.of(objectIsPresent), fieldNodes);
        }

        private ArrayNode shredArrays(VariantShreddingSchema elementSchema, List<Variant> values, int[] rows)
        {
            BlockBuilder untypedValues = VARBINARY.createBlockBuilder(null, values.size());
            long[] arrayIsPresent = new long[Bitmap.wordsForBits(values.size())];
            int[] offsets = new int[values.size() + 1];
            List<Variant> elements = new ArrayList<>();
            List<Integer> elementRows = new ArrayList<>();
            for (int position = 0; position < values.size(); position++) {
                Variant value = values.get(position);
                if (value == null || value.basicType() != BasicType.ARRAY) {
                    writeUntyped(untypedValues, value, rows[position]);
                }
                else {
                    writeUntyped(untypedValues, null, rows[position]);
                    Bitmap.set(arrayIsPresent, 0, position);
                    value.arrayElements().forEach(elements::add);
                    elementRows.addAll(Collections.nCopies(value.getArrayLength(), rows[position]));
                }
                offsets[position + 1] = elements.size();
            }
            ShreddedVariantNode elementNode = shred(elementSchema, elements, elementRows.stream().mapToInt(Integer::intValue).toArray());
            return new ArrayNode(values.size(), emptyIfAllNull(untypedValues.build()), Optional.of(arrayIsPresent), offsets, elementNode);
        }

        private void writeUntyped(BlockBuilder blockBuilder, @Nullable Variant value, int row)
        {
            if (value == null) {
                blockBuilder.appendNull();
                return;
            }
            usedNameCounts[row] = max(usedNameCounts[row], usedNameCount(value));
            VARBINARY.writeSlice(blockBuilder, value.data());
        }

        private static int usedNameCount(Variant value)
        {
            return switch (value.basicType()) {
                case PRIMITIVE, SHORT_STRING -> 0;
                case ARRAY -> value.arrayElements().mapToInt(Shredder::usedNameCount).max().orElse(0);
                case OBJECT -> value.objectFields().mapToInt(field -> max(field.fieldId() + 1, usedNameCount(field.value()))).max().orElse(0);
            };
        }

        private static Variant createObject(Metadata metadata, List<ObjectFieldIdValue> fields)
        {
            int maxFieldId = fields.stream().mapToInt(ObjectFieldIdValue::fieldId).max().orElseThrow();
            int valuesLength = fields.stream().mapToInt(field -> field.value().data().length()).sum();
            Slice output = Slices.allocate(encodedObjectSize(maxFieldId, fields.size(), valuesLength));
            encodeObject(fields.size(), i -> fields.get(i).fieldId(), i -> fields.get(i).value().data(), output, 0);
            return Variant.from(metadata, output);
        }

        private static Optional<Block> emptyIfAllNull(Block block)
        {
            return IntStream.range(0, block.getPositionCount()).allMatch(block::isNull) ? Optional.empty() : Optional.of(block);
        }
    }

    /// Returns the value as a native value of the type, or null if the type would not preserve the exact variant type.
    @Nullable
    private static Object toTypedValue(Type type, Variant value)
    {
        if (value.basicType() == BasicType.SHORT_STRING) {
            return type == VARCHAR ? value.getString() : null;
        }
        if (value.basicType() != BasicType.PRIMITIVE) {
            return null;
        }
        return switch (value.primitiveType()) {
            case NULL -> null;
            case BOOLEAN_TRUE, BOOLEAN_FALSE -> type == BOOLEAN ? value.getBoolean() : null;
            case INT8 -> type == TINYINT ? (long) value.getByte() : null;
            case INT16 -> type == SMALLINT ? (long) value.getShort() : null;
            case INT32 -> type == INTEGER ? (long) value.getInt() : null;
            case INT64 -> type == BIGINT ? value.getLong() : null;
            case FLOAT -> type == REAL ? (long) floatToIntBits(value.getFloat()) : null;
            case DOUBLE -> type == DOUBLE ? value.getDouble() : null;
            case DECIMAL4 -> toTypedDecimal(type, 1, 9, value.getDecimal());
            case DECIMAL8 -> toTypedDecimal(type, 10, 18, value.getDecimal());
            case DECIMAL16 -> toTypedDecimal(type, 19, 38, value.getDecimal());
            case DATE -> type == DATE ? (long) value.getDate() : null;
            case TIME_NTZ_MICROS -> type == TIME_MICROS ? value.getTimeMicros() * PICOSECONDS_PER_MICROSECOND : null;
            case TIMESTAMP_NTZ_MICROS -> type == TIMESTAMP_MICROS ? value.getTimestampMicros() : null;
            case TIMESTAMP_NTZ_NANOS -> {
                if (type != TIMESTAMP_NANOS) {
                    yield null;
                }
                long nanos = value.getTimestampNanos();
                yield new LongTimestamp(floorDiv(nanos, NANOSECONDS_PER_MICROSECOND), floorMod(nanos, NANOSECONDS_PER_MICROSECOND) * PICOSECONDS_PER_NANOSECOND);
            }
            case TIMESTAMP_UTC_MICROS -> {
                if (type != TIMESTAMP_TZ_MICROS) {
                    yield null;
                }
                long micros = value.getTimestampMicros();
                long millis = floorDiv(micros, MICROSECONDS_PER_MILLISECOND);
                if (millis < unpackMillisUtc(Long.MIN_VALUE) || millis > unpackMillisUtc(Long.MAX_VALUE)) {
                    yield null;
                }
                yield fromEpochMillisAndFraction(millis, floorMod(micros, MICROSECONDS_PER_MILLISECOND) * PICOSECONDS_PER_MICROSECOND, UTC_KEY);
            }
            case TIMESTAMP_UTC_NANOS -> {
                if (type != TIMESTAMP_TZ_NANOS) {
                    yield null;
                }
                long nanos = value.getTimestampNanos();
                yield fromEpochMillisAndFraction(floorDiv(nanos, NANOSECONDS_PER_MILLISECOND), floorMod(nanos, NANOSECONDS_PER_MILLISECOND) * PICOSECONDS_PER_NANOSECOND, UTC_KEY);
            }
            case BINARY -> type == VARBINARY ? value.getBinary() : null;
            case STRING -> type == VARCHAR ? value.getString() : null;
            case UUID -> type == UUID ? value.getUuidSlice() : null;
        };
    }

    @Nullable
    private static Object toTypedDecimal(Type type, int minPrecision, int maxPrecision, BigDecimal value)
    {
        if (!(type instanceof DecimalType decimalType) ||
                decimalType.getPrecision() < minPrecision ||
                decimalType.getPrecision() > maxPrecision ||
                decimalType.getScale() != value.scale()) {
            return null;
        }
        checkArgument(value.precision() <= decimalType.getPrecision(), "Value %s does not fit in %s", value, decimalType);
        return decimalType.isShort() ? value.unscaledValue().longValueExact() : Int128.valueOf(value.unscaledValue());
    }

    /// Returns a schema with a typed root, whose containers are nested at most to the depth.
    public static VariantShreddingSchema randomShreddingSchema(Random random, int maxDepth)
    {
        if (maxDepth == 0 || random.nextInt(4) == 0) {
            // Variants made from BIGINT values are shredded to BIGINT columns
            Type type = random.nextInt(5) == 0 ? BIGINT : PRIMITIVE_TYPES.get(random.nextInt(PRIMITIVE_TYPES.size()));
            return new PrimitiveSchema(type, true);
        }
        if (random.nextInt(3) == 0) {
            return new ArraySchema(randomNestedSchema(random, maxDepth - 1), true);
        }
        List<ObjectSchema.Field> fields = new ArrayList<>();
        for (Slice name : FIELD_NAMES) {
            if (random.nextBoolean()) {
                fields.add(new ObjectSchema.Field(name, randomNestedSchema(random, maxDepth - 1)));
            }
        }
        return new ObjectSchema(fields, true);
    }

    /// Returns a random schema that can be stored in a Parquet file, which does not have groups without columns.
    public static VariantShreddingSchema randomFileSchema(Random random, int maxDepth)
    {
        while (true) {
            VariantShreddingSchema schema = randomShreddingSchema(random, maxDepth);
            if (!hasObjectWithoutFields(schema)) {
                return schema;
            }
        }
    }

    private static boolean hasObjectWithoutFields(VariantShreddingSchema schema)
    {
        return switch (schema) {
            case UntypedSchema _, PrimitiveSchema _ -> false;
            case ObjectSchema objectSchema -> objectSchema.fields().isEmpty() ||
                    objectSchema.fields().stream().anyMatch(field -> hasObjectWithoutFields(field.schema()));
            case ArraySchema(VariantShreddingSchema elementSchema, _) -> hasObjectWithoutFields(elementSchema);
        };
    }

    private static VariantShreddingSchema randomNestedSchema(Random random, int maxDepth)
    {
        return random.nextInt(6) == 0 ? UntypedSchema.INSTANCE : randomShreddingSchema(random, maxDepth);
    }

    /// Returns a value that mostly fits the schema, but at every level can also be null, have another type, or have
    /// missing or additional fields.
    public static Variant randomVariant(Random random, VariantShreddingSchema schema)
    {
        if (random.nextInt(10) == 0) {
            return Variant.NULL_VALUE;
        }
        if (schema instanceof UntypedSchema || random.nextInt(6) == 0) {
            return randomVariant(random, randomShreddingSchema(random, 1));
        }
        return switch (schema) {
            case UntypedSchema _ -> throw new IllegalStateException();
            case PrimitiveSchema(Type type, _) -> randomPrimitive(random, type);
            case ArraySchema(VariantShreddingSchema elementSchema, _) -> Variant.ofArray(IntStream.range(0, random.nextInt(4))
                    .mapToObj(_ -> randomVariant(random, elementSchema))
                    .collect(toImmutableList()));
            case ObjectSchema objectSchema -> {
                if (random.nextInt(8) == 0) {
                    yield Variant.EMPTY_OBJECT;
                }
                ImmutableMap.Builder<Slice, Variant> fields = ImmutableMap.builder();
                for (Slice name : FIELD_NAMES) {
                    int fieldIndex = objectSchema.fieldIndex(name);
                    if (fieldIndex >= 0 && random.nextInt(4) != 0) {
                        fields.put(name, randomVariant(random, objectSchema.fields().get(fieldIndex).schema()));
                    }
                    else if (fieldIndex < 0 && random.nextInt(6) == 0) {
                        fields.put(name, randomVariant(random, UntypedSchema.INSTANCE));
                    }
                }
                yield Variant.ofObject(fields.buildOrThrow());
            }
        };
    }

    private static Variant randomPrimitive(Random random, Type type)
    {
        List<Variant> boundaryValues = BOUNDARY_VALUES.getOrDefault(type, ImmutableList.of());
        if (!boundaryValues.isEmpty() && random.nextInt(8) == 0) {
            return boundaryValues.get(random.nextInt(boundaryValues.size()));
        }
        long maxEpochMicros = 200L * 365 * MICROSECONDS_PER_DAY;
        return switch (type) {
            case Type _ when type == BOOLEAN -> Variant.ofBoolean(random.nextBoolean());
            case Type _ when type == TINYINT -> Variant.ofByte((byte) random.nextInt());
            // Many of the integers also fit a narrower type
            case Type _ when type == SMALLINT -> Variant.ofShort((short) (random.nextInt() >> random.nextInt(Short.SIZE, Integer.SIZE)));
            case Type _ when type == INTEGER -> Variant.ofInt(random.nextInt() >> random.nextInt(Integer.SIZE));
            case Type _ when type == BIGINT -> Variant.ofLong(random.nextInt(16) == 0 ? random.nextLong() : random.nextInt() >> random.nextInt(Integer.SIZE));
            case Type _ when type == REAL -> Variant.ofFloat(random.nextInt(8) == 0 ? Float.NaN : random.nextFloat(-1000, 1000));
            case Type _ when type == DOUBLE -> Variant.ofDouble(random.nextInt(8) == 0 ? Double.NaN : random.nextDouble(-1000, 1000));
            case DecimalType decimalType -> {
                BigInteger bound = BigInteger.TEN.pow(random.nextInt(decimalType.getPrecision()) + 1);
                BigInteger unscaledValue = new BigInteger(bound.bitLength() - 1, random);
                yield Variant.ofDecimal(new BigDecimal(random.nextBoolean() ? unscaledValue : unscaledValue.negate(), decimalType.getScale()));
            }
            case Type _ when type == DATE -> Variant.ofDate(random.nextInt(-50_000, 50_000));
            case Type _ when type == TIME_MICROS -> Variant.ofTimeMicrosNtz(random.nextLong(MICROSECONDS_PER_DAY));
            case Type _ when type == TIMESTAMP_MICROS -> Variant.ofTimestampMicrosNtz(random.nextLong(-maxEpochMicros, maxEpochMicros));
            case Type _ when type == TIMESTAMP_NANOS -> Variant.ofTimestampNanosNtz(random.nextLong(-maxEpochMicros, maxEpochMicros) * NANOSECONDS_PER_MICROSECOND + random.nextInt(NANOSECONDS_PER_MICROSECOND));
            case Type _ when type == TIMESTAMP_TZ_MICROS -> Variant.ofTimestampMicrosUtc(random.nextLong(-maxEpochMicros, maxEpochMicros));
            case Type _ when type == TIMESTAMP_TZ_NANOS -> Variant.ofTimestampNanosUtc(random.nextLong(-maxEpochMicros, maxEpochMicros) * NANOSECONDS_PER_MICROSECOND + random.nextInt(NANOSECONDS_PER_MICROSECOND));
            case Type _ when type == VARCHAR -> Variant.ofString("\u00e9x".repeat(random.nextInt(40)));
            case Type _ when type == VARBINARY -> Variant.ofBinary(Slices.random(random.nextInt(20), random));
            case Type _ when type == UUID -> Variant.ofUuid(new UUID(random.nextLong(), random.nextLong()));
            default -> throw new IllegalArgumentException("Unsupported type: " + type);
        };
    }
}
